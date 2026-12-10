package node

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"storage4/catalogue"
	"storage4/format"
	"storage4/nameindex"
	"storage4/volume"
)

var (
	// errHandedOver: this node is leaving and no longer writes the shard
	// (docs/handover.md §12 item 8). A client request is relayed to the next
	// owner, a forwarded one answers 421.
	errHandedOver = errors.New("node: shard handed over, node is leaving")
	// errNoSuchName: no version of the name exists (HTTP 404).
	errNoSuchName = errors.New("node: no such name")
	// errNoReplicaSet: fewer than ReplicaCount usable disks (503).
	errNoReplicaSet = errors.New("node: no healthy replica set")
	// errLeaseUnavailable: the shard lease cannot be held (503).
	errLeaseUnavailable = errors.New("node: shard lease unavailable")
	// errLeaseExpired: the lease ran out by this node's clock before a batch
	// could be acknowledged (docs/handover.md §5). Wraps errLeaseUnavailable.
	errLeaseExpired = fmt.Errorf("%w: lease expired before the acknowledgement", errLeaseUnavailable)
	// errLookupUncertain: a volume that may hold a newer version of the name
	// cannot be read, so no older version may answer (503).
	errLookupUncertain = errors.New("node: lookup uncertain, a volume is unreadable")
	// errNoReplicaSealed: the volume's replicas are readable but none could be
	// sealed; the volume is left unsealed (503).
	errNoReplicaSealed = errors.New("node: no replica could be sealed")
	// errReplicasUnreachable: no replica of a volume answered (hosts down or
	// partitioned); nothing is known, so nothing is recorded (503).
	errReplicasUnreachable = errors.New("node: no replica of a volume is reachable")
	// errNoIntactReplica: the record exists but every replica is corrupt (500).
	errNoIntactReplica = errors.New("node: no intact replica of a record")
)

// exclKey names one replica of one volume. A GET that found a corrupt copy
// excludes only that copy, never the disk's other volumes.
type exclKey struct {
	disk catalogue.DiskID
	vol  catalogue.VolumeID
}

type exclusions map[exclKey]bool

type shardKey struct {
	bucket string
	shard  int
}

// shard is the node's state for one (bucket, shard): its lease, its one open
// volume and its sealed volumes, newest volume number first.
type shard struct {
	n      *Node
	bucket string
	idx    int
	shards int // S of the bucket

	mu        sync.Mutex
	loaded    bool
	leased    bool
	lease     catalogue.Lease
	renewedAt time.Time
	// leaseUntil (Unix nanoseconds on this node's clock, 0 when not leased):
	// the node acts as owner (acknowledges, serves owner reads) only before
	// it. It is the clock reading taken before the last successful acquire or
	// renew, plus LeaseTTL minus a margin of LeaseTTL/3 (docs/handover.md §5).
	// Atomic so the committer can check it without the shard lock.
	leaseUntil atomic.Int64
	sealed     []catalogue.Volume
	open       *openVolume
	// pending: volumes closed for writes whose seal did not complete (catalogue
	// unreachable, no replica sealable). Their acknowledged records stay
	// visible to lookups through the in-memory name map until the seal is
	// retried (tick) or recovered (next lease acquisition). Reads only.
	pending []*openVolume
	// unknown: volume numbers of unsealed volumes without a name map here
	// (see refreshLocked); lookups that reach one are uncertain.
	unknown []int64
	// orphans: nodes other than this one that own an unsealed volume of the
	// shard (see refreshLocked). If one of them is not live, a node that
	// serves the shard without its lease takes the lease over and recovers
	// the volume (docs/handover.md §3).
	orphans []catalogue.NodeID
	// foreign: unsealed volumes of other nodes (see refreshLocked). While the
	// lease is held, the shard opens no volume of its own until each of them
	// is fenced (docs/handover.md §4, phase A).
	foreign []catalogue.Volume
	// fenced: foreign volumes fenced under the current lease and waiting for
	// phase B (seal and index, from tick). The shard keeps its lease while
	// any is left. Cleared when the lease goes: the next holder fences again.
	fenced map[catalogue.VolumeID]bool
	// refreshedAt: when the volume list was last read (refreshLocked). A
	// leased shard re-reads it from tick every LeaseTTL, to see replica
	// states others recorded (docs/handover.md §6).
	refreshedAt time.Time
	// handedOver: Stop handed the shard over; writes are refused.
	handedOver bool
}

// loadLocked reads the shard's volumes once.
func (sh *shard) loadLocked(ctx context.Context) error {
	if sh.loaded {
		return nil
	}
	return sh.refreshLocked(ctx)
}

// refreshLocked re-reads the sealed volumes. The erasure list is not read:
// the node never consults it (an erased name reads as 404; docs/node.md §9).
func (sh *shard) refreshLocked(ctx context.Context) error {
	vols, err := sh.n.d.Catalogue.ListShardVolumes(ctx, sh.bucket, sh.idx)
	if err != nil {
		return err
	}
	sh.sealed = sh.sealed[:0]
	isSealed := map[catalogue.VolumeID]bool{}
	for _, v := range vols {
		if v.State == catalogue.VolumeSealed {
			sh.sealed = append(sh.sealed, v)
			isSealed[v.ID] = true
		}
	}
	keep := sh.pending[:0]
	for _, p := range sh.pending {
		if !isSealed[p.vol.ID] {
			keep = append(keep, p)
		}
	}
	sh.pending = keep
	// Unsealed volumes this node has no name map for: a leftover whose
	// recovery was deferred, or another node's open volume seen by a node
	// that serves the shard without its lease. Nobody here can say what they
	// hold, so a lookup that reaches one is uncertain (an older version must
	// never stand in for the latest).
	ours := map[catalogue.VolumeID]bool{}
	if sh.open != nil {
		ours[sh.open.vol.ID] = true
	}
	for _, p := range sh.pending {
		ours[p.vol.ID] = true
	}
	sh.unknown = sh.unknown[:0]
	sh.orphans = sh.orphans[:0]
	sh.foreign = sh.foreign[:0]
	for _, v := range vols {
		switch {
		case v.State == catalogue.VolumeSealed:
			sh.n.forgetKnownEmpty(v.ID)
		case !ours[v.ID] && !sh.n.isKnownEmpty(v.ID):
			sh.unknown = append(sh.unknown, v.VolumeNumber)
		}
		if v.State != catalogue.VolumeSealed && v.ID.Node() != sh.n.nodeID {
			sh.orphans = append(sh.orphans, v.ID.Node())
			sh.foreign = append(sh.foreign, v)
		}
	}
	sh.loaded = true
	sh.refreshedAt = sh.n.d.Clock.Now()
	return nil
}

// acquireLocked makes sure the shard lease is held with enough validity left,
// recovering leftover volumes of this node when the lease is newly taken.
func (sh *shard) acquireLocked(ctx context.Context) error {
	n := sh.n
	now := n.d.Clock.Now()
	ttl := n.cfg.LeaseTTL
	if sh.leased {
		if now.Before(sh.renewedAt.Add(ttl - ttl/3)) {
			return nil
		}
		if err := n.d.Catalogue.RenewShard(ctx, sh.lease); err == nil {
			sh.renewedLocked(now)
			return nil
		} else if errors.Is(err, catalogue.ErrLeaseLost) || errors.Is(err, catalogue.ErrBucketDeleted) {
			sh.dropLeaseLocked()
		} else {
			return err
		}
	}
	if sh.handedOver || n.leaving.Load() {
		return errHandedOver // a leaving node takes no new lease
	}
	l, err := n.d.Catalogue.AcquireShard(ctx, sh.bucket, sh.idx, n.nodeID, ttl)
	if err != nil {
		return err
	}
	sh.lease, sh.leased = l, true
	sh.renewedLocked(now)
	err = sh.refreshLocked(ctx)
	if err == nil {
		err = sh.recoverLeftoversLocked(ctx)
	}
	if err != nil {
		// The lease is held, so the next acquire returns early: without this
		// nothing would retry the recovery (a takeover whose first attempt
		// failed left the dead owner's volume unsealed, sim seed 2742,
		// 2026-12-04). Tick retries it (retryDeferred).
		n.deferRecovery(shardKey{sh.bucket, sh.idx})
	}
	return err
}

// renewedLocked records a successful acquire or renew whose call started at
// now (the node's clock read before the call, so the catalogue's expiry is
// never earlier than what the node assumes).
func (sh *shard) renewedLocked(now time.Time) {
	sh.renewedAt = now
	ttl := sh.n.cfg.LeaseTTL
	sh.leaseUntil.Store(now.Add(ttl - ttl/3).UnixNano())
}

// unleasedLocked forgets the lease locally.
func (sh *shard) unleasedLocked() {
	if sh.leased {
		sh.n.noteUnreleased(shardKey{sh.bucket, sh.idx}, sh.lease)
	}
	sh.leased = false
	sh.leaseUntil.Store(0)
	sh.fenced = nil
}

// idleLocked reports whether a held lease can be given back: nothing open,
// nothing pending, no fenced volume waiting for phase B.
func (sh *shard) idleLocked() bool {
	return sh.leased && sh.open == nil && len(sh.pending) == 0 && len(sh.fenced) == 0
}

// leaseValid reports whether this node may act as the shard's owner at now:
// acknowledge appends and answer reads from its in-memory state.
func (sh *shard) leaseValid(now time.Time) bool {
	return now.UnixNano() < sh.leaseUntil.Load()
}

// confirmLeaseLocked makes sure a held lease is still valid before the node
// acts as owner: past leaseUntil it renews, drops the lease if the catalogue
// says it is lost, and fails (503) if the catalogue cannot say.
func (sh *shard) confirmLeaseLocked(ctx context.Context) error {
	if !sh.leased {
		return nil
	}
	now := sh.n.d.Clock.Now()
	if sh.leaseValid(now) {
		return nil
	}
	err := sh.n.d.Catalogue.RenewShard(ctx, sh.lease)
	switch {
	case err == nil:
		sh.renewedLocked(now)
		return nil
	case errors.Is(err, catalogue.ErrLeaseLost), errors.Is(err, catalogue.ErrBucketDeleted):
		sh.dropLeaseLocked()
		return nil
	default:
		return fmt.Errorf("%w: %w", errLeaseUnavailable, err)
	}
}

// dropLeaseLocked forgets the lease after it was lost: the open volume's
// writers are closed without sealing (the catalogue fence is gone); the next
// lease holder, possibly this node again, seals it.
func (sh *shard) dropLeaseLocked() {
	if sh.open != nil {
		// The abandoned volume stays unsealed. Another node may not be able
		// to fence it (every replica on this node's disks): this node retries
		// its recovery from tick, under a fresh lease, or waits while the
		// holder recovers it (sim seed 875, 2026-12-04).
		sh.n.deferRecovery(shardKey{sh.bucket, sh.idx})
	}
	sh.abandonLocked()
	sh.n.d.Alarms.Raise(AlarmShardLeaseLost, Warning, "shard lease lost; open volume abandoned until the next lease")
}

// abandonLocked closes the open volume's writers without sealing and forgets
// the lease.
func (sh *shard) abandonLocked() {
	if sh.open != nil {
		sh.open.close()
		for _, r := range sh.open.reps {
			r.close()
		}
		sh.open.released()
		sh.n.volumeClosed(sh.open)
		sh.open = nil
	}
	sh.unleasedLocked()
}

// recoverLeftoversLocked deals with every volume of this shard that is not
// sealed and has no live writer here. This node's own (a previous run, a
// failed seal or create) are recovered at once. Other nodes' volumes are
// fenced (phase A) and sealed later from tick (phase B; docs/handover.md §4).
func (sh *shard) recoverLeftoversLocked(ctx context.Context) error {
	vols, err := sh.n.d.Catalogue.ListShardVolumes(ctx, sh.bucket, sh.idx)
	if err != nil {
		return err
	}
	pending := map[catalogue.VolumeID]bool{}
	for _, p := range sh.pending {
		pending[p.vol.ID] = true // retried by retryPendingLocked from its acked length
	}
	// Every leftover is tried: one that cannot be recovered now (its only
	// usable replica on a node that is down) must not keep the others
	// unsealed (simulator seed 361, 2026-12-04). The first error is returned.
	var first error
	for _, v := range vols {
		if v.State == catalogue.VolumeSealed || (sh.open != nil && sh.open.vol.ID == v.ID) || pending[v.ID] ||
			v.ID.Node() != sh.n.nodeID {
			continue
		}
		if err := sh.n.recoverVolume(ctx, sh.lease, v); err != nil && first == nil {
			first = fmt.Errorf("recover volume: %w", err)
		}
	}
	if err := sh.refreshLocked(ctx); err != nil {
		if first == nil {
			first = err
		}
		return first
	}
	if err := sh.fenceForeignLocked(ctx); err != nil && first == nil {
		first = err
	}
	return first
}

// fenceForeignLocked is phase A of a takeover (docs/handover.md §4) for every
// unsealed volume of another node not yet fenced under this lease: bump its
// epoch and close every replica it reaches. Once one replica refuses appends
// the previous writer can never acknowledge again (all-replica ack), so the
// shard may write. Fenced volumes wait for phase B (tick). If a volume cannot
// be fenced (no replica reachable), the shard writes nothing: the error says
// so, and the caller answers 503.
func (sh *shard) fenceForeignLocked(ctx context.Context) error {
	var first error
	for _, v := range sh.foreign {
		if sh.fenced[v.ID] {
			continue
		}
		sealed, err := sh.n.fenceVolume(ctx, sh.lease, v)
		switch {
		case err != nil:
			if first == nil {
				first = fmt.Errorf("fence volume: %w", err)
			}
		case !sealed:
			if sh.fenced == nil {
				sh.fenced = map[catalogue.VolumeID]bool{}
			}
			sh.fenced[v.ID] = true
		}
	}
	return first
}

// takeOverOrphansLocked: a shard served here without its lease has unsealed
// volumes of a node that is no longer live (a dead owner). Take the lease,
// which recovers (fences and seals) every leftover volume of the shard,
// whoever wrote it (docs/handover.md §3). Best effort: if the lease is held
// elsewhere or the recovery cannot complete, the lookup stays uncertain and
// a later request tries again.
func (sh *shard) takeOverOrphansLocked(ctx context.Context) {
	n := sh.n
	if sh.leased || len(sh.orphans) == 0 || n.d.Transport == nil {
		return
	}
	live, err := n.d.Catalogue.LiveNodes(ctx)
	if err != nil {
		return
	}
	for _, o := range sh.orphans {
		if !isLive(live, o) {
			if err := sh.acquireLocked(ctx); err != nil && !errors.Is(err, catalogue.ErrLeaseHeld) {
				n.d.Logger.Warn("shard takeover incomplete", "err", err.Error())
			}
			return
		}
	}
}

// leaseOnly makes sure the lease is held without opening a volume.
func (sh *shard) leaseOnly(ctx context.Context) error {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.handedOver {
		return errHandedOver
	}
	return sh.acquireLocked(ctx)
}

// handOverLocked gives the shard up for a clean Stop: no more writes here,
// the open volume sealed (the lease is still held, so nobody else writes the
// shard before it is), the lease released. A shard with fenced foreign
// volumes keeps its lease for phase B (Stop finishes it, then releases).
// Idempotent. The shard's lock is what makes a request that arrives meanwhile
// wait, and then find the shard free.
func (sh *shard) handOverLocked(ctx context.Context) error {
	sh.handedOver = true
	sh.retryPendingLocked(ctx) // best effort: a restart seals what is left
	var first error
	if sh.open != nil {
		// A lost lease or a deleted bucket leaves the volume for the next
		// lease holder (or GC) to seal; that is not a Stop failure.
		if err := sh.sealOpenLocked(ctx, sh.open, "stop"); err != nil && !errors.Is(err, catalogue.ErrLeaseLost) &&
			!errors.Is(err, catalogue.ErrBucketDeleted) && !errors.Is(err, errLeaseUnavailable) {
			first = err
		}
	}
	if len(sh.fenced) == 0 {
		if err := sh.releaseLocked(ctx); err != nil && !errors.Is(err, catalogue.ErrBucketDeleted) && first == nil {
			first = err
		}
	}
	return first
}

// writable returns the shard's open volume, taking the lease and opening a
// volume if needed.
func (sh *shard) writable(ctx context.Context) (*openVolume, error) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.handedOver {
		return nil, errHandedOver
	}
	if err := sh.acquireLocked(ctx); err != nil {
		return nil, err
	}
	if sh.open == nil && sh.n.leaving.Load() {
		// The volume ended (full, replica failure) while the node is leaving:
		// no new one; hand the shard over now instead of waiting for Stop's turn.
		_ = sh.handOverLocked(ctx)
		return nil, errHandedOver
	}
	if sh.open == nil {
		// Fenced before the new owner writes (CLAUDE.md, handover): a fence
		// that failed when the lease was taken is retried here, and nothing
		// is opened while one is missing.
		if err := sh.fenceForeignLocked(ctx); err != nil {
			return nil, err
		}
		ov, err := sh.openNewLocked(ctx)
		if err != nil {
			return nil, err
		}
		sh.open = ov
	}
	return sh.open, nil
}

// openNewLocked picks three disks, registers the volume (which assigns its
// volume number under the lease), creates the three replicas and starts the
// committer.
func (sh *shard) openNewLocked(ctx context.Context) (*openVolume, error) {
	n := sh.n
	if len(sh.n.openVolumes()) >= n.cfg.MaxOpenVolumes {
		return nil, errTooManyOpen
	}
	id, err := n.ids.allocate()
	if err != nil {
		return nil, err
	}
	chosen, err := n.place(ctx, uint64(id))
	if err != nil {
		return nil, err
	}
	params := catalogue.OpenParams{ID: id, FormatMajor: format.Major, FormatMinor: format.Minor}
	for _, d := range chosen {
		params.Disks = append(params.Disks, d.ID)
	}
	vol, err := n.d.Catalogue.OpenVolume(ctx, sh.lease, params)
	if err != nil {
		return nil, err
	}
	hdr := format.VolumeHeader{
		VolumeID: uint64(vol.ID), ClusterID: n.meta.ClusterID, Shard: uint32(sh.idx),
		ShardCount: uint32(sh.shards), VolumeNumber: uint64(vol.VolumeNumber),
		CreatedUnixNano: n.d.Clock.Now().UnixNano(), Epoch: vol.Epoch, Bucket: sh.bucket,
	}
	// Every replica draws the same check sequence from these seeds, so the
	// replicas are byte-identical and one locator serves them all.
	seed1, seed2 := n.randPair()
	var reps []replica
	var createErr error
	for _, pd := range chosen {
		if d := n.local(pd.ID); d != nil {
			pcg := rand.New(rand.NewPCG(seed1, seed2))
			w, err := volume.Create(d.fs, hdr, volume.Options{MaxSize: n.cfg.VolumeMaxSize, Rand: pcg.Uint32})
			if err != nil {
				createErr = fmt.Errorf("%w: %w", errReplicaCreate, err)
				d.markSuspect(n.d.Clock.Now())
				break
			}
			reps = append(reps, &localReplica{d: d, w: w})
			continue
		}
		r, err := n.createRemoteReplica(ctx, pd.Node, pd.ID, hdr, seed1, seed2, n.cfg.VolumeMaxSize)
		if err != nil {
			createErr = fmt.Errorf("%w: %w", errReplicaCreate, err)
			n.suspects.mark(pd.ID, n.d.Clock.Now())
			break
		}
		reps = append(reps, r)
	}
	if createErr != nil {
		for _, r := range reps {
			r.close()
		}
		// No append was ever sent to this volume, so no replica can hold a
		// record: lookups need not wait for it (docs/replication.md §13).
		n.markKnownEmpty(vol.ID)
		// The volume is registered but unusable: seal what exists and move on.
		if err := n.recoverVolume(ctx, sh.lease, vol); err != nil {
			// Not sealable now (e.g. a replica host unreachable): tick retries
			// it under the lease (retryDeferred), so the shard does not stay
			// degraded until the lease happens to move (sim seed 5).
			n.deferRecovery(shardKey{sh.bucket, sh.idx})
			_ = sh.refreshLocked(ctx)
			return nil, fmt.Errorf("%w (and recovery: %w)", createErr, err)
		}
		n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "creating a volume replica failed")
		_ = sh.refreshLocked(ctx)
		return nil, createErr
	}
	ov := newOpenVolume(vol, reps, &n.cnt, n.d.Clock.Now, n.cfg.SerialReplicaCalls)
	ov.sh = sh
	for _, r := range reps {
		r.slot(+1)
	}
	n.volumeOpened(ov)
	ov.start()
	return ov, nil
}

// sealOpen seals ov if it is still the shard's open volume.
func (sh *shard) sealOpen(ctx context.Context, ov *openVolume, reason string) error {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.open != ov {
		return nil
	}
	return sh.sealOpenLocked(ctx, ov, reason)
}

// sealOpenLocked closes ov for writes and seals it. Whatever happens, the
// volume stops being the open volume and frees its slots at once (writes go
// on to a new volume). If the seal cannot complete, the volume becomes
// pending: its acknowledged records stay readable and the seal is retried.
func (sh *shard) sealOpenLocked(ctx context.Context, ov *openVolume, reason string) error {
	n := sh.n
	ov.close()
	ov.final = ov.acked
	sh.open = nil
	ov.released()
	n.volumeClosed(ov)
	err := sh.sealVolumeLocked(ctx, ov, reason, true)
	if err != nil {
		for _, r := range ov.reps {
			r.close()
		}
		sh.addPendingLocked(ov)
	}
	return err
}

func (sh *shard) addPendingLocked(ov *openVolume) {
	sh.pending = append(sh.pending, ov)
	sh.n.d.Alarms.Raise(AlarmSealPending, Warning, "a volume could not be sealed; its records stay readable and the seal is retried")
}

// retryPendingLocked tries to seal every pending volume again. Replica
// writers are gone by then, so replicas are sealed from their files.
func (sh *shard) retryPendingLocked(ctx context.Context) {
	if len(sh.pending) == 0 {
		return
	}
	if !sh.leased {
		if err := sh.acquireLocked(ctx); err != nil {
			return // acquiring recovers (seals) leftovers itself when it succeeds
		}
	}
	for _, ov := range append([]*openVolume(nil), sh.pending...) {
		if err := sh.sealVolumeLocked(ctx, ov, "retry", false); err != nil {
			continue
		}
		for i, p := range sh.pending {
			if p == ov {
				sh.pending = append(sh.pending[:i], sh.pending[i+1:]...)
				break
			}
		}
	}
	if len(sh.pending) == 0 {
		sh.n.d.Alarms.Clear(AlarmSealPending)
	}
}

// sealVolumeLocked runs the two-phase seal of ov at ov.final (the minimum
// committed length over its replicas, fixed once the committer stopped). The
// caller holds sh.mu and keeps the volume pending if this returns an error;
// every step below is safe to repeat.
//
// Steps:
//  1. Fence: BeginSeal (catalogue) bumps the epoch and marks the volume
//     sealing. Without the catalogue nothing can be sealed, so a failure here
//     leaves everything untouched.
//  2. Choose how to seal. live: the replica writers are still open, all clean
//     and at the committed length, so each writer seals itself and hands over
//     its in-memory index. Otherwise (a retry, a writer that failed, a replica
//     behind the others) every writer is closed and every replica is sealed
//     from its file by SealFile, with one seal check drawn for all so the
//     replicas stay byte-identical.
//  3. Seal each replica independently, then write its .idx and .nidx caches.
//     A replica that fails to seal goes on the dud list. An index file that
//     fails to write is only a cache miss (alarm, rebuilt on demand), not a
//     failed seal.
//  4. If no replica sealed, stop: return errNoReplicaSealed and leave the
//     volume unsealed in the catalogue. The data may be perfectly intact, and
//     recording the volume as empty would hide acknowledged records.
//  5. Otherwise mark the duds failed in the catalogue, now that at least one
//     good replica proves the committed prefix can be sealed.
//  6. FinishSeal records the committed length and record count; the volume
//     joins sh.sealed.
//
// A dud is a replica that failed to seal in an attempt where at least one
// other replica did seal: an IO error on the seal write or fsync, a missing
// file, or a file shorter than the committed length. The catalogue marks it
// failed, reads stop using it, and it is repaired by copying from a good
// replica (milestone 8; "seal, don't repair" here). The definition is relative
// on purpose: if every replica fails, nobody is known to be a dud (the cause
// may be the catalogue, a full disk or a bug), so none is marked. See
// docs/node.md, "Seals that cannot complete".
func (sh *shard) sealVolumeLocked(ctx context.Context, ov *openVolume, reason string, live bool) error {
	n := sh.n
	if !sh.leased {
		return errLeaseUnavailable
	}
	// Step 1: fence.
	epoch, err := n.d.Catalogue.BeginSeal(ctx, sh.lease, ov.vol.ID)
	if errors.Is(err, catalogue.ErrVolumeSealed) {
		// Already sealed: an earlier attempt of ours whose FinishSeal
		// committed but whose answer was lost, or another seal pass. Nothing
		// is left to do but to learn the result.
		v, gerr := n.d.Catalogue.GetVolume(ctx, ov.vol.ID)
		if gerr != nil {
			return fmt.Errorf("seal (%s): %w", reason, gerr)
		}
		sh.addSealedLocked(v)
		return nil
	}
	if err != nil {
		if errors.Is(err, catalogue.ErrLeaseLost) {
			// The lease is gone: so is the right to hold any open volume of
			// the shard, not only this one.
			sh.dropLeaseLocked()
		}
		return fmt.Errorf("seal (%s): %w", reason, err)
	}
	// Step 2: live or from files.
	committed := ov.final
	if live {
		for _, r := range ov.reps {
			if r.failed() != nil || r.committed() != committed {
				live = false
			}
		}
	}
	rnd := n.randUint32
	if !live {
		for _, r := range ov.reps {
			r.close()
		}
		chk := n.randUint32()
		rnd = func() uint32 { return chk }
	}
	// Step 3: seal every replica independently; collect the duds.
	var records uint32
	var failed []replica
	sealedAny := false
	builder := ov.omap.Builder()
	for _, r := range ov.reps {
		var seal format.Seal
		var idx *volume.Idx
		var err error
		if live {
			seal, idx, err = r.sealLive(epoch)
		} else {
			seal, err = r.sealFile(sh.bucket, ov.id, committed, epoch, rnd)
		}
		if err != nil {
			failed = append(failed, r)
			continue
		}
		sealedAny = true
		records = seal.RecordCount
		if err := r.writeIndexes(sh.bucket, ov.id, idx, builder); err != nil {
			// Index files are caches: rebuilt on demand. Not a failed seal.
			n.d.Alarms.Raise(AlarmIndexRebuilt, Info, "an index file could not be written at seal")
		}
	}
	// Step 4: nobody sealed, so nobody is known to be a dud.
	if !sealedAny {
		n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "no replica of a volume could be sealed")
		return fmt.Errorf("seal (%s): %w", reason, errNoReplicaSealed)
	}
	// Step 5: mark the duds, now that a good replica exists.
	for _, r := range failed {
		n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "a replica could not be sealed")
		if err := n.d.Catalogue.SetReplicaState(ctx, ov.vol.ID, r.disk(), catalogue.ReplicaFailed); err != nil {
			return fmt.Errorf("seal (%s): mark replica: %w", reason, err)
		}
	}
	// Step 6: publish the result.
	if err := n.d.Catalogue.FinishSeal(ctx, sh.lease, ov.vol.ID, epoch, committed, records); err != nil {
		return fmt.Errorf("seal (%s): %w", reason, err)
	}
	n.cnt.volumesSealed.Add(1)
	if v, err := n.d.Catalogue.GetVolume(ctx, ov.vol.ID); err == nil {
		sh.addSealedLocked(v)
	}
	return nil
}

// addSealedLocked adds a sealed volume to the shard's list (newest first),
// once.
func (sh *shard) addSealedLocked(v catalogue.Volume) {
	for _, have := range sh.sealed {
		if have.ID == v.ID {
			return
		}
	}
	sh.sealed = append([]catalogue.Volume{v}, sh.sealed...)
	sort.SliceStable(sh.sealed, func(i, j int) bool { return sh.sealed[i].VolumeNumber > sh.sealed[j].VolumeNumber })
}

// found is the latest version of a name with its verified record head. The
// caller must call release.
type found struct {
	disk        catalogue.DiskID // the replica that served the record
	vol         catalogue.VolumeID
	head        *volume.Head
	release     func()
	volumeNum   int64
	fromOpenVol bool
	// stale: served by a replica that still has erasures to apply. Fine for a
	// read (last resort), but a write must not dedup against it: the version
	// may be erased a moment later and the client's write would be lost
	// (approved 2026-12-09).
	stale bool
}

// lookup finds the latest version of name (docs/node.md §5): open, pending
// and sealed volumes are visited newest volume number first and the first
// verified hit wins. See lookupExcluding for the results.
func (sh *shard) lookup(ctx context.Context, name string) (f *found, uncertain bool, err error) {
	return sh.lookupExcluding(ctx, name, nil)
}

// lookupExcluding is lookup that skips the replicas in excl: a GET that found
// a corrupt copy asks again for another one.
//
// Exactly one of these outcomes:
//
//	hit            f != nil, uncertain == false, err == nil
//	               The latest version. The caller must call f.release().
//	not found      f == nil, uncertain == false, err == errNoSuchName
//	               No volume holds the name (or it was erased: an erased name
//	               reads as 404, never 410, so erasure leaks nothing).
//	uncertain      f == nil, uncertain == true,  err == nil
//	               Some volume that may hold a newer version than anything we
//	               could read has no replica that can answer (all failed, lost
//	               or unreadable). We cannot say what the latest version is, and
//	               an older version must never stand in for it. Readers answer
//	               503; an unconditional write goes on and stores a new version
//	               (always the highest); a conditional write answers 503. The
//	               replica-unavailable alarm is raised.
//	no intact copy f == nil, uncertain == false, err == errNoIntactReplica
//	               The record exists but every replica of it is in excl
//	               (corrupt). Never wrong bytes: the caller answers 500.
//	failure        f == nil, uncertain == false, err is any other error
//	               (catalogue unreachable while loading the shard, ...).
//
// A volume with no records is skipped, never uncertain.
func (sh *shard) lookupExcluding(ctx context.Context, name string, excl exclusions) (f *found, uncertain bool, err error) {
	sh.mu.Lock()
	// An owner whose lease ran out by its own clock must not answer from its
	// in-memory state before it knows the lease is still its own: a new owner
	// may have written newer versions (zombie reads, docs/handover.md §5).
	if err := sh.confirmLeaseLocked(ctx); err != nil {
		sh.mu.Unlock()
		return nil, false, err
	}
	load := sh.loadLocked
	if !sh.leased && sh.n.d.Transport != nil {
		// Serving a shard we do not hold (all its volumes sealed, or a read
		// of a shard with no lease): other nodes may have written and sealed
		// volumes since we last looked, so read the list now. A holder needs
		// no refresh: nobody else writes while it holds the lease, and
		// acquiring the lease refreshes.
		load = sh.refreshLocked
	}
	if err := load(ctx); err != nil {
		sh.mu.Unlock()
		return nil, false, err
	}
	sh.takeOverOrphansLocked(ctx)
	ov := sh.open
	pend := append([]*openVolume(nil), sh.pending...)
	sealed := append([]catalogue.Volume(nil), sh.sealed...)
	unknown := append([]int64(nil), sh.unknown...)
	sh.mu.Unlock()

	// Newest volume first by volume number: the open volume, pending (unsealed)
	// ones and sealed ones, so a version in a newer volume always wins.
	type cand struct {
		vn      int64
		ov      *openVolume
		sealed  *catalogue.Volume
		unknown bool
	}
	cands := make([]cand, 0, 1+len(pend)+len(sealed))
	if ov != nil {
		cands = append(cands, cand{vn: ov.vol.VolumeNumber, ov: ov})
	}
	for _, p := range pend {
		cands = append(cands, cand{vn: p.vol.VolumeNumber, ov: p})
	}
	for i := range sealed {
		cands = append(cands, cand{vn: sealed[i].VolumeNumber, sealed: &sealed[i]})
	}
	for _, vn := range unknown {
		cands = append(cands, cand{vn: vn, unknown: true})
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].vn > cands[j].vn })

	for _, c := range cands {
		if c.unknown {
			// Newer than anything found so far, and nobody here can read it.
			sh.unreadable()
			return nil, true, nil
		}
		if c.ov != nil {
			e, ok := c.ov.omap.Get(name)
			if !ok {
				continue
			}
			f, err := sh.readOpen(c.ov, e.Loc, name, excl)
			switch {
			case err == nil:
				return f, false, nil
			case errors.Is(err, errNoIntactReplica), errors.Is(err, errBudget):
				return nil, false, err
			}
			sh.unreadable()
			return nil, true, nil
		}
		f, unreadable, err := sh.lookupSealed(*c.sealed, name, excl)
		if err != nil {
			return nil, false, err
		}
		if unreadable {
			sh.unreadable()
			return nil, true, nil
		}
		if f != nil {
			return f, false, nil
		}
	}
	return nil, false, errNoSuchName
}

// unreadable raises the alarm for a volume nobody can read. The node keeps
// serving everything it can: writes continue, reads that this volume cannot
// influence still answer.
func (sh *shard) unreadable() {
	sh.n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "a volume has no readable replica; lookups for names it may hold are refused")
}

// readOpen reads the record of an open volume's name-map entry from the first
// replica that serves it. errNoIntactReplica: every replica holding it was
// excluded as corrupt.
func (sh *shard) readOpen(ov *openVolume, loc volume.Locator, name string, excl exclusions) (*found, error) {
	var lastErr error
	sawExcluded := false
	for _, r := range sh.n.openOrder(ov) {
		if excl[exclKey{r.disk(), ov.vol.ID}] {
			sawExcluded = true
			continue
		}
		h, release, err := r.readHead(sh.bucket, ov.id, loc, name)
		if errors.Is(err, errBudget) {
			return nil, err // busy, not unreadable
		}
		if err != nil {
			lastErr = err
			continue
		}
		return &found{disk: r.disk(), vol: ov.vol.ID, head: h, release: release, volumeNum: ov.vol.VolumeNumber, fromOpenVol: true}, nil
	}
	if sawExcluded {
		return nil, errNoIntactReplica
	}
	return nil, fmt.Errorf("read open volume: %w", lastErr)
}

// lookupSealed returns the name's record in a sealed volume, or nil if the
// volume has none. Replicas are tried in turn when one fails. unreadable: no
// replica could answer (all failed, lost or not usable), so the volume may
// hold the name without anyone being able to say.
func (sh *shard) lookupSealed(v catalogue.Volume, name string, excl exclusions) (f *found, unreadable bool, err error) {
	if v.RecordCount == 0 {
		// Sealed with nothing in it, e.g. a volume whose creation crashed
		// between registration and its files (recovery seals it at length 0).
		return nil, false, nil
	}
	n := sh.n
	sawExcluded := false
	// Local replicas first, then remote ones (docs/replication.md §6); replicas
	// that still have erasures to apply come last (erase-stale), so a stale
	// copy is the last resort and never the first answer. A "not found" from
	// any replica is authoritative for the volume: replicas are identical up
	// to the committed length. An erased record ends the search for the name:
	// it reads as absent and no older version stands in for it.
	ctx := context.Background()
	for _, rep := range n.replicaOrder(v) {
		if excl[exclKey{rep.Disk, v.ID}] {
			sawExcluded = true
			continue
		}
		if d := n.local(rep.Disk); d != nil {
			hit, err := d.store.Lookup(sh.bucket, uint64(v.ID), name)
			if errors.Is(err, nameindex.ErrNotFound) {
				return nil, false, nil
			}
			if errors.Is(err, nameindex.ErrErased) {
				return nil, false, errNoSuchName
			}
			if err != nil {
				continue
			}
			return &found{disk: d.id, vol: v.ID, head: hit.Head, release: hit.Release, volumeNum: v.VolumeNumber, stale: rep.ErasePending}, false, nil
		}
		if n.d.Transport == nil {
			continue
		}
		host, ok := n.diskHost(ctx, rep.Disk)
		if !ok {
			continue
		}
		loc, err := n.remoteLookup(ctx, host, rep.Disk, sh.bucket, uint64(v.ID), name)
		if errors.Is(err, nameindex.ErrNotFound) {
			return nil, false, nil
		}
		if errors.Is(err, nameindex.ErrErased) {
			return nil, false, errNoSuchName
		}
		if err != nil {
			continue
		}
		h, release, err := n.remoteReadHead(ctx, host, rep.Disk, sh.bucket, uint64(v.ID), loc, name)
		if errors.Is(err, errBudget) {
			return nil, false, err // busy, not unreadable
		}
		if errors.Is(err, volume.ErrErased) {
			return nil, false, errNoSuchName // erased between the lookup and the read
		}
		if err != nil {
			continue
		}
		return &found{disk: rep.Disk, vol: v.ID, head: h, release: release, volumeNum: v.VolumeNumber, stale: rep.ErasePending}, false, nil
	}
	if sawExcluded {
		return nil, false, errNoIntactReplica
	}
	return nil, true, nil
}
