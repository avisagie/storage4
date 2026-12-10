package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"storage4/catalogue"
	"storage4/clock"
	"storage4/disk"
	"storage4/nameindex"
	"storage4/transport"
	"storage4/volume"
)

// Compatibility of this binary with the catalogue schema (docs/catalogue.md,
// "Versions: three different things").
const (
	requiresSchema = 1
	compatLevel    = 1
)

// bucketCacheTTL bounds how stale this node's view of a bucket's state may be.
const bucketCacheTTL = 5 * time.Second

var errTooManyOpen = errors.New("node: too many open volumes")

// ErrClusterMismatch: no disk belongs to the catalogue's cluster and node.
var ErrClusterMismatch = errors.New("node: disks do not belong to this cluster and node")

// Deps are the injected dependencies (design-notes §15).
type Deps struct {
	Clock     clock.Clock
	Rand      io.Reader
	Disks     []disk.FS // one FS per local disk; each holds its identity file
	Catalogue catalogue.Catalogue
	// Transport carries forwarded requests to peers. Nil: single-node mode,
	// every shard is served here.
	Transport transport.Transport
	// OwnerPolicy chooses the owner of a shard with no lease and no volumes.
	// Optional; defaults to PowerOfTwo.
	OwnerPolicy OwnerPolicy
	Alarms      Alarms       // optional; defaults to a no-op sink
	Logger      *slog.Logger // optional; defaults to a discarding logger
}

type bucketEntry struct {
	b       catalogue.Bucket
	fetched time.Time
}

// Node is one storage node: HTTP API, shard leases, volumes on local disks.
type Node struct {
	cfg Config
	d   Deps

	nodeID catalogue.NodeID
	meta   catalogue.Meta // as read at Start; immutable afterwards
	// incarnation is the catalogue incarnation last seen. Only heartbeat
	// touches it, and heartbeat never runs concurrently with itself.
	incarnation int64
	instance    [16]byte
	disks       []*localDisk
	byID        map[catalogue.DiskID]*localDisk
	ids         *idCounter
	routes      routeCache
	hosted      hostRegistry // open replicas this node writes for owners (replica service)
	suspects    suspectDisks // remote disks to avoid after a replica failure
	bad         badCopies    // replicas a read failed on: tried last
	emptyMu     sync.Mutex
	knownEmpty  map[catalogue.VolumeID]bool // unsealed volumes this process created but never appended to
	deferMu     sync.Mutex
	deferred    map[shardKey]bool // shards whose leftover volumes could not be recovered yet
	hostsMu     sync.Mutex
	hosts       map[catalogue.DiskID]catalogue.NodeID // disk -> node, from Disks()
	stopServe   func()                                // deregisters the internal handler from the transport

	rngMu sync.Mutex
	rng   *rand.Rand

	// tokenHash is sha256("Bearer "+Config.Token), compared in constant time
	// (see authorized). Nil when authentication is off.
	tokenHash *[32]byte

	budget *budget
	locks  nameLocks
	cnt    counters

	mu      sync.Mutex
	shards  map[shardKey]*shard
	buckets map[string]bucketEntry

	ovMu     sync.Mutex
	openVols map[*openVolume]struct{}

	reqMu    sync.RWMutex
	stopping bool
	inflight sync.WaitGroup
	// leaving: Stop has begun handing the shards over. The node takes no new
	// lease, opens no volume and is not chosen for new shards, but still
	// serves requests (docs/handover.md §12 item 8).
	leaving atomic.Bool
	leavers leaverSet // peers that said they are leaving
	// unreleased: leases this node forgot locally whose row in the catalogue
	// may still be ours. A heartbeat extends every lease of the node, so such
	// a row would never expire: tick keeps releasing it until the catalogue
	// says it is gone (docs/handover.md §7).
	lastSweep time.Time // tick only
	gc        gcState   // tick only, except gcStat
	gcStat    gcGauges
	// erasePending: unapplied erasure targets of this node's disks seen by
	// the last erase pass (a lower bound: the pass reads a bounded batch).
	erasePending atomic.Int64
	// Repair (repair.go). repairFailed belongs to the one running repair pass.
	// excludedAtStart: disks Start left out; their alarm stays until a restart.
	excludedAtStart int
	repairing       atomic.Bool
	repairPending   atomic.Int64
	repairFailed    map[repairKey]*repairFailure
	// copying is the repair copy in flight (zero: none), see repair.go.
	copyMu     sync.Mutex
	copying    repairKey
	relMu      sync.Mutex
	unreleased map[shardKey]catalogue.Lease

	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	srv     *http.Server
	stopMu  sync.Mutex
	stopped bool
}

// Start validates the configuration, checks the catalogue and the disks,
// seals the volumes a previous run left open, starts the background loop and
// the optional HTTP listener, and returns when the node is ready.
func Start(ctx context.Context, cfg Config, d Deps) (*Node, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if d.Clock == nil || d.Rand == nil || d.Catalogue == nil || len(d.Disks) == 0 {
		return nil, fmt.Errorf("%w: Clock, Rand, Catalogue and at least one disk are required", ErrConfig)
	}
	if d.Alarms == nil {
		d.Alarms = NopAlarms{}
	}
	if d.Logger == nil {
		d.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	n := &Node{cfg: cfg, d: d, byID: map[catalogue.DiskID]*localDisk{},
		budget: newBudget(cfg.MemoryBudget), shards: map[shardKey]*shard{},
		buckets: map[string]bucketEntry{}, openVols: map[*openVolume]struct{}{}}
	if cfg.Token != "" {
		h := sha256.Sum256([]byte("Bearer " + cfg.Token))
		n.tokenHash = &h
	}
	var seed [32]byte
	if _, err := io.ReadFull(d.Rand, seed[:]); err != nil {
		return nil, fmt.Errorf("node: random source: %w", err)
	}
	n.rng = rand.New(rand.NewChaCha8(seed))
	if _, err := io.ReadFull(d.Rand, n.instance[:]); err != nil {
		return nil, fmt.Errorf("node: random source: %w", err)
	}
	if err := n.checkCatalogue(ctx); err != nil {
		return nil, err
	}
	if err := n.openDisks(ctx); err != nil {
		return nil, err
	}
	n.removeRepairLeftovers()
	n.ids, err = loadCounter(ctx, n.nodeID, n.disks, d.Catalogue)
	if err != nil {
		n.closeStores()
		return nil, err
	}
	if err := n.recoverAll(ctx); err != nil {
		n.closeStores()
		return nil, fmt.Errorf("node start: %w", err)
	}
	n.ctx, n.cancel = context.WithCancel(context.WithoutCancel(ctx))
	if err := n.heartbeat(ctx); err != nil {
		n.cancel()
		n.closeStores()
		return nil, fmt.Errorf("node start: %w", err)
	}
	if d.Transport != nil {
		n.stopServe = d.Transport.Serve(n.internalHandler())
	}
	n.wg.Add(1)
	go n.maintain()
	if cfg.ListenAddr != "" {
		ln, err := net.Listen("tcp", cfg.ListenAddr)
		if err != nil {
			n.cancel()
			n.wg.Wait()
			n.closeStores()
			return nil, fmt.Errorf("node start: %w", err)
		}
		n.srv = &http.Server{Handler: n.Handler()}
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			_ = n.srv.Serve(ln)
		}()
	}
	return n, nil
}

// CheckCompat says whether this binary may work on a catalogue with the given
// meta. Nodes and tools call it before they touch anything.
func CheckCompat(m catalogue.Meta) error {
	if m.SchemaVersion < requiresSchema {
		return fmt.Errorf("catalogue schema %d is older than required %d: run `store db migrate`", m.SchemaVersion, requiresSchema)
	}
	if m.MinCompat > compatLevel {
		return fmt.Errorf("this binary (compat %d) is older than the catalogue requires (%d)", compatLevel, m.MinCompat)
	}
	return nil
}

func (n *Node) checkCatalogue(ctx context.Context) error {
	m, err := n.d.Catalogue.Meta(ctx)
	if err != nil {
		return fmt.Errorf("node start: catalogue: %w", err)
	}
	if err := CheckCompat(m); err != nil {
		return fmt.Errorf("node start: %w", err)
	}
	n.meta = m
	n.incarnation = m.Incarnation
	n.nodeID, err = n.d.Catalogue.AssignNodeID(ctx, n.cfg.NodeName)
	if err != nil {
		return fmt.Errorf("node start: %w", err)
	}
	return nil
}

// openDisks reads every disk's identity, excludes the ones that do not
// belong to this cluster and node, and registers the rest.
func (n *Node) openDisks(ctx context.Context) error {
	for i, fsys := range n.d.Disks {
		id, err := disk.ReadIdentity(fsys)
		if err != nil || id.ClusterID != n.meta.ClusterID {
			n.d.Alarms.Raise(AlarmDiskExcluded, Warning, fmt.Sprintf("disk %d has no valid identity for this cluster", i))
			n.excludedAtStart++
			continue
		}
		ld := &localDisk{fs: fsys, id: catalogue.DiskID(id.DiskID), state: catalogue.DiskActive}
		// A disk moved here is taken over, unless its old node still serves it.
		if err := n.d.Catalogue.RegisterDisk(ctx, ld.id, n.nodeID); errors.Is(err, catalogue.ErrDiskConflict) {
			n.d.Alarms.Raise(AlarmDiskExcluded, Warning, fmt.Sprintf("disk %d is in use by another node", i))
			n.excludedAtStart++
			continue
		} else if err != nil {
			return fmt.Errorf("node start: register disk: %w", err)
		}
		ld.store = nameindex.NewStore(fsys, nameindex.Options{
			MaxHandles: n.cfg.NidxHandles, IdleTimeout: n.cfg.NidxIdle, Clock: n.d.Clock})
		ld.measure()
		n.disks = append(n.disks, ld)
		n.byID[ld.id] = ld
	}
	if len(n.disks) == 0 {
		return ErrClusterMismatch
	}
	return n.refreshDiskStates(ctx)
}

func (n *Node) refreshDiskStates(ctx context.Context) error {
	all, err := n.d.Catalogue.Disks(ctx)
	if err != nil {
		return err
	}
	hosts := make(map[catalogue.DiskID]catalogue.NodeID, len(all))
	for _, cd := range all {
		hosts[cd.ID] = cd.Node
	}
	n.hostsMu.Lock()
	n.hosts = hosts
	n.hostsMu.Unlock()
	for _, cd := range all {
		if ld := n.byID[cd.ID]; ld != nil {
			ld.moved.Store(cd.Node != n.nodeID)
			ld.mu.Lock()
			ld.state = cd.State
			ld.mu.Unlock()
		}
	}
	return nil
}

func (n *Node) closeStores() {
	for _, d := range n.disks {
		d.store.Close()
	}
}

// recoverAll seals every volume a previous run left open or sealing, so a
// restarted owner never resumes a volume (CLAUDE.md invariant).
func (n *Node) recoverAll(ctx context.Context) error {
	// The volumes this node owns (node part of the volume ID) that are not
	// sealed. With replicas on other nodes' disks they need not have a
	// replica here, so they are found by owner, not by disk.
	pending := map[shardKey]bool{}
	vols, err := n.d.Catalogue.ListNodeUnsealedVolumes(ctx, n.nodeID)
	if err != nil {
		return err
	}
	for _, v := range vols {
		pending[shardKey{v.Bucket, v.Shard}] = true
	}
	keys := make([]shardKey, 0, len(pending))
	for k := range pending {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].bucket != keys[j].bucket {
			return keys[i].bucket < keys[j].bucket
		}
		return keys[i].shard < keys[j].shard
	})
	for _, k := range keys {
		b, err := n.d.Catalogue.GetBucket(ctx, k.bucket)
		if err != nil {
			return err
		}
		if b.State == catalogue.BucketDeleted {
			continue // pull-based GC removes its volumes
		}
		sh := n.shardOf(b, k.shard)
		sh.mu.Lock()
		err = sh.acquireLocked(ctx)
		if err == nil && sh.idleLocked() {
			err = sh.releaseLocked(ctx)
		}
		sh.mu.Unlock()
		if errors.Is(err, catalogue.ErrLeaseHeld) {
			// Another node took the shard over while we were down: its lease
			// holder recovers our leftover volumes (docs/handover.md §6). We
			// keep the shard deferred until they are sealed, by whoever, so
			// they cannot be forgotten if the holder's recovery fails and it
			// lets the lease go.
			n.deferRecovery(k)
			continue
		}
		if errors.Is(err, errReplicasUnreachable) || errors.Is(err, errNoReplicaSealed) {
			// No replica of a leftover volume could be reached, or none could
			// be sealed: do not fail the whole node for one volume (decided
			// 2026-12-03). The volume stays unsealed and is never resumed or
			// recorded empty; its shard keeps routing here (rule 2), lookups
			// that could reach it answer 503, the alarm stays raised, and tick
			// retries the recovery. The lease taken for the attempt is given
			// back.
			n.d.Logger.Warn("volume recovery deferred", "err", err.Error())
			sh.mu.Lock()
			if sh.idleLocked() {
				_ = sh.releaseLocked(ctx)
			}
			sh.mu.Unlock()
			n.deferRecovery(k)
			continue
		}
		if err != nil {
			return fmt.Errorf("shard recovery: %w", err)
		}
	}
	return nil
}

// releaseLocked gives the lease back (idle shard, Stop).
func (sh *shard) releaseLocked(ctx context.Context) error {
	if !sh.leased {
		return nil
	}
	l := sh.lease
	sh.unleasedLocked()
	err := sh.n.d.Catalogue.ReleaseShard(ctx, l)
	if err == nil {
		sh.n.clearUnreleased(shardKey{sh.bucket, sh.idx}, l)
	}
	return err
}

func (n *Node) noteUnreleased(k shardKey, l catalogue.Lease) {
	n.relMu.Lock()
	defer n.relMu.Unlock()
	if n.unreleased == nil {
		n.unreleased = map[shardKey]catalogue.Lease{}
	}
	n.unreleased[k] = l
}

func (n *Node) clearUnreleased(k shardKey, l catalogue.Lease) {
	n.relMu.Lock()
	defer n.relMu.Unlock()
	if n.unreleased[k] == l {
		delete(n.unreleased, k)
	}
}

// retryReleases releases leases the node forgot but may still hold in the
// catalogue. A release of a lease that is not current is a no-op that
// succeeds, so an entry goes away at the first answer.
func (n *Node) retryReleases(ctx context.Context) {
	n.relMu.Lock()
	todo := make(map[shardKey]catalogue.Lease, len(n.unreleased))
	for k, l := range n.unreleased {
		todo[k] = l
	}
	n.relMu.Unlock()
	keys := make([]shardKey, 0, len(todo))
	for k := range todo {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].bucket != keys[j].bucket {
			return keys[i].bucket < keys[j].bucket
		}
		return keys[i].shard < keys[j].shard
	})
	for _, k := range keys {
		l := todo[k]
		if err := n.d.Catalogue.ReleaseShard(ctx, l); err == nil || errors.Is(err, catalogue.ErrBucketDeleted) {
			n.clearUnreleased(k, l)
		}
	}
}

// shardOf returns the node's state for (bucket, shard index).
func (n *Node) shardOf(b catalogue.Bucket, idx int) *shard {
	n.mu.Lock()
	defer n.mu.Unlock()
	k := shardKey{b.Name, idx}
	sh := n.shards[k]
	if sh == nil {
		sh = &shard{n: n, bucket: b.Name, idx: idx, shards: b.Shards}
		n.shards[k] = sh
	}
	return sh
}

// bucket returns the bucket, from a short-lived cache. With create, an
// unknown bucket is created with the default shard count.
func (n *Node) bucket(ctx context.Context, name string, create bool) (catalogue.Bucket, error) {
	now := n.d.Clock.Now()
	n.mu.Lock()
	e, ok := n.buckets[name]
	n.mu.Unlock()
	if ok && now.Sub(e.fetched) < bucketCacheTTL {
		return e.b, nil
	}
	b, err := n.d.Catalogue.GetBucket(ctx, name)
	if errors.Is(err, catalogue.ErrBucketNotFound) && create {
		b, _, err = n.d.Catalogue.CreateBucket(ctx, name, n.cfg.DefaultShards)
	}
	if err != nil {
		return catalogue.Bucket{}, err
	}
	n.mu.Lock()
	if b.State == catalogue.BucketDeleted {
		delete(n.buckets, name)
	} else {
		n.buckets[name] = bucketEntry{b: b, fetched: now}
	}
	n.mu.Unlock()
	return b, nil
}

// abandonBucket stops writing a deleted bucket: open volumes are closed
// without sealing (the catalogue cleared the leases; pull-based GC removes
// the files).
func (n *Node) abandonBucket(name string) {
	for _, sh := range n.shardList() {
		if sh.bucket != name {
			continue
		}
		sh.mu.Lock()
		sh.abandonLocked()
		sh.pending = nil // the bucket is deleted: GC removes the files
		sh.mu.Unlock()
	}
}

func (n *Node) forgetBucket(name string) {
	n.mu.Lock()
	delete(n.buckets, name)
	n.mu.Unlock()
}

// placement picks the disks for a new volume: usable disks with the fewest
// open volumes first. With exactly three usable disks that is all of them.
func (n *Node) placement() []*localDisk {
	type cand struct {
		d    *localDisk
		open int
		i    int
	}
	var cs []cand
	for i, d := range n.disks {
		d.mu.Lock()
		open := d.open
		d.mu.Unlock()
		if d.placeable(n.d.Clock.Now()) {
			cs = append(cs, cand{d, open, i})
		}
	}
	sort.Slice(cs, func(a, b int) bool {
		if cs[a].open != cs[b].open {
			return cs[a].open < cs[b].open
		}
		return cs[a].i < cs[b].i
	})
	var out []*localDisk
	for _, c := range cs {
		if len(out) == ReplicaCount {
			break
		}
		out = append(out, c.d)
	}
	return out
}

func (n *Node) randPair() (uint64, uint64) {
	n.rngMu.Lock()
	defer n.rngMu.Unlock()
	return n.rng.Uint64(), n.rng.Uint64()
}

func (n *Node) randUint32() uint32 {
	n.rngMu.Lock()
	defer n.rngMu.Unlock()
	return n.rng.Uint32()
}

func (n *Node) volumeOpened(ov *openVolume) {
	n.ovMu.Lock()
	n.openVols[ov] = struct{}{}
	n.ovMu.Unlock()
}

func (n *Node) volumeClosed(ov *openVolume) {
	n.ovMu.Lock()
	delete(n.openVols, ov)
	n.ovMu.Unlock()
}

func (n *Node) openVolumes() []*openVolume {
	n.ovMu.Lock()
	defer n.ovMu.Unlock()
	out := make([]*openVolume, 0, len(n.openVols))
	for ov := range n.openVols {
		out = append(out, ov)
	}
	return out
}

// makeRoom seals the least recently written open volume when the cap is
// reached, before a shard opens another one.
func (n *Node) makeRoom(ctx context.Context) {
	ovs := n.openVolumes()
	if len(ovs) < n.cfg.MaxOpenVolumes {
		return
	}
	oldest := ovs[0]
	for _, ov := range ovs[1:] {
		if ov.lastWrite.Load() < oldest.lastWrite.Load() {
			oldest = ov
		}
	}
	if oldest.sh != nil {
		_ = oldest.sh.sealOpen(ctx, oldest, "open volume cap")
	}
}

// Metrics returns the node's metrics.
func (n *Node) Metrics() Metrics { return nodeMetrics{n} }

type nodeMetrics struct{ n *Node }

func (m nodeMetrics) Snapshot() Snapshot {
	n := m.n
	handles := 0
	for _, d := range n.disks {
		handles += d.store.OpenHandles()
	}
	n.mu.Lock()
	leases, pending := 0, 0
	for _, sh := range n.shards {
		sh.mu.Lock()
		if sh.leased {
			leases++
		}
		pending += len(sh.pending)
		sh.mu.Unlock()
	}
	n.mu.Unlock()
	return Snapshot{
		Counters: n.cnt.snapshot(),
		Gauges: map[string]int64{
			"open_volumes":     int64(len(n.openVolumes())),
			"buffer_bytes":     n.budget.inUse(),
			"buffer_budget":    n.cfg.MemoryBudget,
			"index_handles":    int64(handles),
			"leases_held":      int64(leases),
			"pending_seals":    int64(pending),
			"disks_usable":     int64(len(n.placement())),
			"unknown_buckets":  n.gcStat.unknownBuckets.Load(),
			"trash_entries":    n.gcStat.trashEntries.Load(),
			"trash_bytes":      n.gcStat.trashBytes.Load(),
			"trash_restored":   n.gcStat.restored.Load(),
			"unknown_volumes":  n.gcStat.unknownVolumes.Load(),
			"stray_replicas":   n.gcStat.strayReplicas.Load(),
			"under_replicated": n.gcStat.underReplicated.Load(),
			"repairs_pending":  n.repairPending.Load(),
		},
	}
}

// maintain is the node's only background goroutine: lease renewal, idle
// seals, idle lease release, handle cleanup and heartbeats, every TTL/3.
// shardList returns the node's shards in a fixed order (bucket, index): map
// order would make the order of lease renewals, seals and takeovers differ
// from run to run, and with it every trace of the simulator.
func (n *Node) shardList() []*shard {
	n.mu.Lock()
	out := make([]*shard, 0, len(n.shards))
	for _, sh := range n.shards {
		out = append(out, sh)
	}
	n.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].bucket != out[j].bucket {
			return out[i].bucket < out[j].bucket
		}
		return out[i].idx < out[j].idx
	})
	return out
}

func (n *Node) maintain() {
	defer n.wg.Done()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.d.Clock.After(n.cfg.LeaseTTL / 3):
		}
		n.tick(n.ctx)
	}
}

func (n *Node) tick(ctx context.Context) {
	n.retryReleases(ctx)
	// The heartbeat first: it extends the node's shard leases, so the
	// per-shard renewals below are due only when it did not (docs/handover.md §7).
	if err := n.heartbeat(ctx); err != nil {
		n.d.Logger.Warn("heartbeat failed", "err", err)
	}
	n.probeDisks()         // for the next beat
	if !n.leaving.Load() { // a leaving node takes no lease back
		n.retryDeferred(ctx)
		n.sweepOrphans(ctx)
		n.finishTakeovers(ctx)
	}
	now := n.d.Clock.Now()
	shards := n.shardList()
	for _, sh := range shards {
		sh.mu.Lock()
		sh.retryPendingLocked(ctx)
		if sh.leased {
			if ov := sh.open; ov != nil && now.Sub(time.Unix(0, ov.lastWrite.Load())) >= n.cfg.VolumeIdle {
				_ = sh.sealOpenLocked(ctx, ov, "idle")
			}
			switch {
			case sh.idleLocked():
				_ = sh.releaseLocked(ctx) // idle shards give their lease back
			case sh.leased && !now.Before(sh.renewedAt.Add(n.cfg.LeaseTTL/3)):
				if err := n.d.Catalogue.RenewShard(ctx, sh.lease); err == nil {
					sh.renewedLocked(now)
				} else if errors.Is(err, catalogue.ErrLeaseLost) || errors.Is(err, catalogue.ErrBucketDeleted) {
					sh.dropLeaseLocked()
				}
			}
			if sh.leased && !now.Before(sh.refreshedAt.Add(n.cfg.LeaseTTL)) {
				// Replica states set by others (a host marking a replica
				// lost) were otherwise read only at lease acquisition.
				_ = sh.refreshLocked(ctx)
			}
		}
		sh.mu.Unlock()
	}
	for _, d := range n.disks {
		d.store.CloseIdle()
	}
	_ = n.refreshDiskStates(ctx)
	n.erasePass(ctx)
	n.startRepair(ctx)
	n.gcPass(ctx)
}

func (n *Node) heartbeat(ctx context.Context) error {
	// A disk that failed its probe is left out, so that nothing new is aimed
	// at it (docs/tools.md §10); it comes back when a probe works. So is a
	// disk that moved to another node. The beat itself does no disk I/O.
	diskBeats := func() []catalogue.DiskBeat {
		beats := make([]catalogue.DiskBeat, 0, len(n.disks))
		failed := false
		for _, d := range n.disks {
			if d.moved.Load() {
				continue
			}
			d.mu.Lock()
			ok := !d.unserved
			if ok {
				beats = append(beats, catalogue.DiskBeat{ID: d.id, CapacityBytes: d.capacity, UsedBytes: d.used, OpenVolumes: d.open})
			}
			d.mu.Unlock()
			if !ok {
				failed = true
				n.d.Alarms.Raise(AlarmDiskExcluded, Warning, fmt.Sprintf("disk %s: identity probe failed or has not returned", d.id))
			}
		}
		if !failed && n.excludedAtStart == 0 {
			n.d.Alarms.Clear(AlarmDiskExcluded)
		}
		return beats
	}
	// The beat also extends every unexpired shard lease of this node in the
	// catalogue (NodeBeat.LeaseTTL), so the per-shard renewals are only the
	// fallback. The clock is read before the call, as for any renewal.
	t0 := n.d.Clock.Now()
	beat := func() (catalogue.Meta, error) {
		return n.d.Catalogue.Heartbeat(ctx, catalogue.NodeBeat{
			ID: n.nodeID, Instance: n.instance, Addr: n.advertisedAddr(),
			Version: n.cfg.Version, Compat: compatLevel, OwnedVolumes: len(n.openVolumes()),
			LeaseTTL: n.cfg.LeaseTTL}, diskBeats())
	}
	m, err := beat()
	if errors.Is(err, catalogue.ErrUnknownDisk) {
		// Another node took one of our disks: find out which and beat again,
		// or the whole node would fall silent over it.
		if err = n.refreshDiskStates(ctx); err == nil {
			m, err = beat()
		}
	}
	if err != nil {
		if errors.Is(err, catalogue.ErrUnavailable) {
			n.d.Alarms.Raise(AlarmCatalogueUnavailable, Critical, "catalogue unreachable")
		}
		return err
	}
	n.d.Alarms.Clear(AlarmCatalogueUnavailable)
	if m.ClusterID != n.meta.ClusterID || m.Incarnation != n.incarnation {
		// A failover changed the catalogue's incarnation: every lease and open
		// volume is suspect. Abandon them; the next lease holder seals.
		n.incarnation = m.Incarnation
		n.mu.Lock()
		for _, sh := range n.shards {
			sh.mu.Lock()
			if sh.leased {
				sh.dropLeaseLocked()
			}
			sh.mu.Unlock()
		}
		n.mu.Unlock()
		// Last: each dropped lease raises this ID too, and the operator
		// following docs/failover.md should see why.
		n.d.Alarms.Raise(AlarmShardLeaseLost, Critical, "catalogue incarnation changed")
		return nil
	}
	// Leases still valid by our clock when the beat started were unexpired in
	// the catalogue then (its expiry is at least as late as ours, margin
	// included) and so are extended now: no per-shard renewal is needed.
	// One that had already run out locally is not revived here; the shard's
	// own renewal path decides (and learns whether it was lost).
	n.mu.Lock()
	for _, sh := range n.shards {
		sh.mu.Lock()
		if sh.leased && sh.leaseValid(t0) {
			sh.renewedLocked(t0)
		}
		sh.mu.Unlock()
	}
	n.mu.Unlock()
	return nil
}

// Stop drains requests, seals every open volume, releases the leases, closes
// handles and joins every goroutine. Safe to call more than once.
func (n *Node) Stop(ctx context.Context) error {
	n.stopMu.Lock()
	defer n.stopMu.Unlock()
	if n.stopped {
		return nil
	}
	n.stopped = true
	var first error
	keep := func(err error) {
		if err != nil && first == nil {
			first = err
		}
	}
	// Hand the shards over first, drain after (docs/handover.md §12 item 8).
	// The node keeps serving while it does: a write to a shard whose turn has
	// come waits on the shard's lock, then goes to the next owner. The drain
	// below then does not hold up anyone's handover (one slow upload used to
	// delay every shard).
	n.leaving.Store(true)
	n.mu.Lock()
	handover := make([]*shard, 0, len(n.shards))
	for _, sh := range n.shards {
		handover = append(handover, sh)
	}
	n.mu.Unlock()
	sort.Slice(handover, func(i, j int) bool {
		a, b := handover[i], handover[j]
		if a.bucket != b.bucket {
			return a.bucket < b.bucket
		}
		return a.idx < b.idx
	})
	for _, sh := range handover {
		sh.mu.Lock()
		keep(sh.handOverLocked(ctx))
		sh.mu.Unlock()
	}
	n.reqMu.Lock()
	n.stopping = true
	n.reqMu.Unlock()
	if n.srv != nil {
		keep(n.srv.Shutdown(ctx))
	}
	idle := make(chan struct{})
	go func() { n.inflight.Wait(); close(idle) }()
	select {
	case <-idle:
	case <-ctx.Done():
		keep(ctx.Err())
	}
	// The internal handler stays registered until the leases are released:
	// meanwhile a forwarded request answers 421 (enter), so its forwarder
	// re-resolves at once; once the shards are free it finds the next owner
	// (clean handover, docs/handover.md §6).
	n.hosted.closeAll() // hosted replicas are not resumed by anyone; their owners seal
	n.cancel()
	n.wg.Wait()
	// Phase B of takeovers still waiting (fenced foreign volumes): seal and
	// index them now, so the shard is left whole for the next holder instead
	// of uncertain until it fences again. Best effort: what fails stays for
	// the next holder.
	n.finishTakeovers(ctx)
	shards := n.shardList()
	for _, sh := range shards {
		sh.mu.Lock()
		sh.handedOver = true
		sh.retryPendingLocked(ctx) // best effort: a restart seals what is left
		if sh.open != nil {
			// A lost lease or a deleted bucket leaves the volume for the
			// next lease holder (or GC) to seal; that is not a Stop failure.
			if err := sh.sealOpenLocked(ctx, sh.open, "stop"); err != nil && !errors.Is(err, catalogue.ErrLeaseLost) &&
				!errors.Is(err, catalogue.ErrBucketDeleted) && !errors.Is(err, errLeaseUnavailable) {
				keep(err)
			}
		}
		if err := sh.releaseLocked(ctx); err != nil && !errors.Is(err, catalogue.ErrBucketDeleted) {
			keep(err)
		}
		sh.mu.Unlock()
	}
	n.closeStores()
	// Last: tell the catalogue this instance is gone, so a restart does not
	// wait for NodeTTL.
	if err := n.d.Catalogue.Goodbye(ctx, n.nodeID, n.instance); err != nil {
		keep(err)
	}
	if n.stopServe != nil {
		n.stopServe() // from here peers see "not serving" (transport.ErrRefused)
	}
	return first
}

// recoverVolume seals a volume that has no live writer here: a leftover of a
// previous run, or a volume whose creation failed. Replicas are sealed at the
// minimum valid length over the replicas that answer (everything beyond is
// unacknowledged and discarded; every acknowledged record is on all replicas,
// docs/replication.md §4). Replicas that are missing or unusable are marked in
// the catalogue. A remote replica that cannot be reached is neither: it is
// left alone, and if no replica answers at all the volume stays unsealed
// (errReplicasUnreachable) rather than being recorded as empty.
func (n *Node) recoverVolume(ctx context.Context, l catalogue.Lease, v catalogue.Volume) error {
	epoch, err := n.d.Catalogue.BeginSeal(ctx, l, v.ID)
	if errors.Is(err, catalogue.ErrVolumeSealed) {
		return nil
	}
	if err != nil {
		return err
	}
	id := uint64(v.ID)
	type rep struct {
		disk catalogue.DiskID
		r    replica // sealer for this replica
		c    int64   // its valid length
	}
	var good []rep
	var unreachable []catalogue.DiskID
	markReplica := func(disk catalogue.DiskID, st catalogue.ReplicaState, detail string) {
		_ = n.d.Catalogue.SetReplicaState(ctx, v.ID, disk, st)
		n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, detail)
	}
	for _, cr := range v.Replicas {
		if cr.State != catalogue.ReplicaOK {
			continue
		}
		if d := n.local(cr.Disk); d != nil {
			f, err := d.fs.OpenFile(volume.Path(v.Bucket, id), 0)
			if err != nil {
				st := catalogue.ReplicaFailed
				if errors.Is(err, disk.ErrNotExist) {
					st = catalogue.ReplicaLost
				}
				markReplica(d.id, st, "a volume replica is missing or unreadable")
				continue
			}
			res, err := volume.Scan(f, nil)
			f.Close()
			if err != nil || res.Header.VolumeID != id {
				markReplica(d.id, catalogue.ReplicaFailed, "a volume replica is unreadable")
				continue
			}
			c := res.End
			if res.Sealed {
				c = int64(res.Seal.CommittedLength)
			}
			good = append(good, rep{d.id, &localReplica{d: d}, c})
			continue
		}
		host, ok := n.diskHost(ctx, cr.Disk)
		if !ok || n.d.Transport == nil {
			unreachable = append(unreachable, cr.Disk)
			continue
		}
		st, err := n.remoteStat(ctx, host, cr.Disk, v.Bucket, id)
		switch {
		case isRemoteStatus(err, http.StatusGone):
			markReplica(cr.Disk, catalogue.ReplicaLost, "a volume replica is missing")
			continue
		case err != nil:
			// The host may come back: never treat silence as loss. If another
			// replica seals, this one is a dud (failed, not lost) below.
			unreachable = append(unreachable, cr.Disk)
			continue
		}
		c := st.End
		if st.Sealed {
			c = int64(st.Seal.CommittedLength)
		}
		good = append(good, rep{cr.Disk, &remoteReplica{n: n, host: host, id: cr.Disk, bucket: v.Bucket, vol: id}, c})
	}
	if len(good) == 0 && len(unreachable) > 0 {
		n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "no replica of a volume is reachable")
		return fmt.Errorf("recover volume: %w", errReplicasUnreachable)
	}
	var committed int64
	var records uint32
	sealed := 0
	for i, r := range good {
		if i == 0 || r.c < committed {
			committed = r.c
		}
	}
	// One seal check for all replicas sealed in this pass.
	chk := n.randUint32()
	var unsealable []rep
	for _, r := range good {
		seal, err := r.r.sealFile(v.Bucket, id, committed, epoch, func() uint32 { return chk })
		if err != nil {
			unsealable = append(unsealable, r)
			continue
		}
		sealed++
		records = seal.RecordCount
		if lr, ok := r.r.(*localReplica); ok {
			if _, _, err := volume.EnsureIdx(lr.d.fs, v.Bucket, id); err != nil {
				return fmt.Errorf("index: %w", err)
			}
			rebuilt, err := lr.d.store.Ensure(v.Bucket, id)
			if err != nil {
				return fmt.Errorf("name index: %w", err)
			}
			if rebuilt {
				n.cnt.indexRebuilds.Add(1)
			}
		} // a remote host builds its indexes as part of the seal
	}
	if sealed == 0 && len(good) > 0 {
		// The replicas are readable but none could be sealed (e.g. IO errors
		// on the seal write): the data may be intact, so do not record the
		// volume as empty. It stays unsealed and the next recovery retries.
		n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "no replica of a volume could be sealed")
		return fmt.Errorf("recover volume: %w", errNoReplicaSealed)
	}
	for _, r := range unsealable {
		markReplica(r.disk, catalogue.ReplicaFailed, "a volume replica could not be sealed")
	}
	if sealed > 0 {
		// A replica that could not be reached was not sealed: it must not stay
		// "ok", or a reader could rebuild its index from an unsealed file with
		// unacknowledged records beyond the committed length.
		for _, d := range unreachable {
			markReplica(d, catalogue.ReplicaFailed, "a volume replica could not be reached to seal it")
		}
	}
	if sealed == 0 {
		committed, records = 0, 0 // no replica exists any more: the data is gone
	}
	if err := n.d.Catalogue.FinishSeal(ctx, l, v.ID, epoch, committed, records); err != nil {
		return err
	}
	n.cnt.volumesSealed.Add(1)
	return nil
}

// markKnownEmpty records that a volume's creation failed in this process
// before any append was sent: no replica can hold a record. In memory only;
// after a restart such a volume is unknown again (503 until recovered).
func (n *Node) markKnownEmpty(id catalogue.VolumeID) {
	n.emptyMu.Lock()
	defer n.emptyMu.Unlock()
	if n.knownEmpty == nil {
		n.knownEmpty = map[catalogue.VolumeID]bool{}
	}
	n.knownEmpty[id] = true
}

func (n *Node) isKnownEmpty(id catalogue.VolumeID) bool {
	n.emptyMu.Lock()
	defer n.emptyMu.Unlock()
	return n.knownEmpty[id]
}

func (n *Node) forgetKnownEmpty(id catalogue.VolumeID) {
	n.emptyMu.Lock()
	defer n.emptyMu.Unlock()
	delete(n.knownEmpty, id)
}

// unsealedIn reports whether this node owns an unsealed volume of shard k
// (true when the catalogue cannot say).
func (n *Node) unsealedIn(ctx context.Context, k shardKey) bool {
	vols, err := n.d.Catalogue.ListNodeUnsealedVolumes(ctx, n.nodeID)
	if err != nil {
		return true
	}
	for _, v := range vols {
		if v.Bucket == k.bucket && v.Shard == k.shard {
			return true
		}
	}
	return false
}

func (n *Node) deferRecovery(k shardKey) {
	n.deferMu.Lock()
	defer n.deferMu.Unlock()
	if n.deferred == nil {
		n.deferred = map[shardKey]bool{}
	}
	n.deferred[k] = true
}

// retryDeferred retries the recoveries Start could not finish because no
// replica of a volume was reachable.
func (n *Node) retryDeferred(ctx context.Context) {
	n.deferMu.Lock()
	keys := make([]shardKey, 0, len(n.deferred))
	for k := range n.deferred {
		keys = append(keys, k)
	}
	n.deferMu.Unlock()
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].bucket != keys[j].bucket {
			return keys[i].bucket < keys[j].bucket
		}
		return keys[i].shard < keys[j].shard
	})
	for _, k := range keys {
		b, err := n.d.Catalogue.GetBucket(ctx, k.bucket)
		done := errors.Is(err, catalogue.ErrBucketNotFound) || (err == nil && b.State == catalogue.BucketDeleted)
		if err == nil && !done {
			sh := n.shardOf(b, k.shard)
			sh.mu.Lock()
			if sh.leased {
				// We hold the lease (a create failed under it): recover the
				// leftovers again now.
				done = sh.recoverLeftoversLocked(ctx) == nil
			} else if err = sh.acquireLocked(ctx); err == nil {
				done = true
			} else if errors.Is(err, catalogue.ErrLeaseHeld) {
				// Another node holds the shard and recovers our leftovers;
				// done once none is left unsealed (docs/handover.md §6).
				done = !n.unsealedIn(ctx, k)
			}
			if sh.idleLocked() {
				_ = sh.releaseLocked(ctx)
			}
			sh.mu.Unlock()
		}
		if done {
			n.deferMu.Lock()
			delete(n.deferred, k)
			n.deferMu.Unlock()
		}
	}
}

// diskHost returns the node a disk belongs to, from a cache refreshed with
// the disk states (and on a miss).
func (n *Node) diskHost(ctx context.Context, id catalogue.DiskID) (catalogue.NodeID, bool) {
	n.hostsMu.Lock()
	h, ok := n.hosts[id]
	n.hostsMu.Unlock()
	if ok {
		return h, true
	}
	if err := n.refreshDiskStates(ctx); err != nil {
		return 0, false
	}
	n.hostsMu.Lock()
	defer n.hostsMu.Unlock()
	h, ok = n.hosts[id]
	return h, ok
}

func (n *Node) advertisedAddr() string {
	if n.cfg.Addr != "" {
		return n.cfg.Addr
	}
	return n.cfg.ListenAddr
}

// fenceVolume is phase A for one volume of another node (docs/handover.md
// §4): BeginSeal bumps the epoch under the lease, then every replica is
// closed: a hosted one on this node directly, a remote one with the close
// verb. A closed replica refuses every later append, cannot be re-created
// (create on an existing file fails) and is forgotten by a host restart, so
// the fence holds. It succeeds when at least one replica not on the previous
// owner's own disks confirmed;
// unreachable ones are left alone (whatever they take later was never
// acknowledged; phase B cuts it off or marks them failed). sealed reports a
// volume someone already sealed: nothing to fence or finish.
func (n *Node) fenceVolume(ctx context.Context, l catalogue.Lease, v catalogue.Volume) (sealed bool, err error) {
	if _, err := n.d.Catalogue.BeginSeal(ctx, l, v.ID); err != nil {
		if errors.Is(err, catalogue.ErrVolumeSealed) {
			return true, nil
		}
		return false, err
	}
	id := uint64(v.ID)
	fenced := 0
	for _, cr := range v.Replicas { // every state: a "failed" replica may still be open at its host
		if n.local(cr.Disk) != nil {
			n.hostClose(hostKey{cr.Disk, id})
			fenced++
			continue
		}
		host, ok := n.diskHost(ctx, cr.Disk)
		if !ok || n.d.Transport == nil {
			continue
		}
		// A replica on the previous owner's own disk is written by the owner
		// directly, not through its replica service: the host's "closed"
		// answer does not stop it, so it never counts as the fence (sim seed
		// 3036, 2026-12-04: every replica on a zombie owner's disks).
		if n.remoteClose(ctx, host, cr.Disk, v.Bucket, id) == nil && host != v.ID.Node() {
			fenced++
		}
	}
	if fenced == 0 {
		n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "no replica of a previous owner's volume could be fenced")
		return false, fmt.Errorf("fence: %w", errReplicasUnreachable)
	}
	n.cnt.volumesFenced.Add(1)
	return false, nil
}

// finishTakeovers is phase B (docs/handover.md §4): every fenced volume of a
// leased shard is sealed at the minimum over its replicas and indexed, outside
// the shard lock, so writes to the shard's new volume go on meanwhile. Every
// catalogue call in recoverVolume is lease-gated: if the lease moved, the next
// holder repeats both phases. Only tick calls it, so one phase B runs per
// volume at a time.
func (n *Node) finishTakeovers(ctx context.Context) {
	shards := n.shardList()
	for _, sh := range shards {
		sh.mu.Lock()
		if !sh.leased || len(sh.fenced) == 0 {
			sh.mu.Unlock()
			continue
		}
		l := sh.lease
		var todo []catalogue.Volume
		for _, v := range sh.foreign {
			if sh.fenced[v.ID] {
				todo = append(todo, v)
			}
		}
		sh.mu.Unlock()
		var done []catalogue.VolumeID
		for _, v := range todo {
			if err := n.recoverVolume(ctx, l, v); err != nil {
				n.d.Logger.Warn("takeover seal incomplete", "err", err.Error())
				continue
			}
			done = append(done, v.ID)
		}
		if len(done) == 0 {
			continue
		}
		sh.mu.Lock()
		if sh.leased && sh.lease == l {
			for _, id := range done {
				delete(sh.fenced, id)
			}
			_ = sh.refreshLocked(ctx)
		}
		sh.mu.Unlock()
	}
}
