package sim

import (
	"bytes"
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"storage4/catalogue"
	"storage4/catalogue/mem"
	"storage4/clock"
	"storage4/disk"
	"storage4/node"
	tmem "storage4/transport/mem"
)

// Config describes one simulated run.
type Config struct {
	Seed    uint64
	Nodes   int // default 3
	Disks   int // per node, default 4
	Steps   int // default 150
	Buckets int // default 4 (bucket i lives on node i mod Nodes)
	Names   int // name pool per bucket, default 4
	// Races adds race steps (concurrent requests). Such runs are not
	// reproducible beyond the barrier and are not hash-checked (docs/sim.md).
	Races bool
	// Failovers adds catalogue failover events (docs/sim.md). A separate
	// switch, so that the traces of the regression seeds stay what they were.
	Failovers bool
}

func (c Config) withDefaults() Config {
	if c.Nodes == 0 {
		c.Nodes = 3
	}
	if c.Disks == 0 {
		c.Disks = 4
	}
	if c.Steps == 0 {
		c.Steps = 150
	}
	if c.Buckets == 0 {
		c.Buckets = 4
	}
	if c.Names == 0 {
		c.Names = 4
	}
	return c
}

var simMeta = catalogue.Meta{ClusterID: [16]byte{7, 7}, ClusterName: "sim", SchemaVersion: 1, MinCompat: 1, Incarnation: 1}

const nodeTTL = 10 * time.Second

// GC settings of the simulated nodes: short, so that trashing and purging
// both happen within a run (docs/reconcile.md §6).
const (
	simGCEvery        = time.Minute
	simTrashRetention = 3 * time.Minute
)

// ghostDir is a directory no bucket of the catalogue has: planted on one
// disk of every node, GC must never touch it (invariant 8).
const ghostDir = "ghost"

// nodeCat is one node's view of the shared catalogue. Mutating calls fail
// with ErrUnavailable while the node is killed (a dead process talks to
// nobody) or while the world has a catalogue outage.
type nodeCat struct {
	catalogue.Catalogue
	w    *World
	dead atomic.Bool
	// cut: this node cannot reach the catalogue but still reaches its peers
	// (a one-node catalogue partition; the zombie-owner case, docs/handover.md §5).
	cut atomic.Bool
}

func (c *nodeCat) down() error {
	if c.dead.Load() || c.cut.Load() || c.w.outage.Load() {
		return catalogue.ErrUnavailable
	}
	return nil
}

func (c *nodeCat) CreateBucket(ctx context.Context, name string, shards int) (catalogue.Bucket, bool, error) {
	if err := c.down(); err != nil {
		return catalogue.Bucket{}, false, err
	}
	return c.Catalogue.CreateBucket(ctx, name, shards)
}

func (c *nodeCat) GetBucket(ctx context.Context, name string) (catalogue.Bucket, error) {
	if err := c.down(); err != nil {
		return catalogue.Bucket{}, err
	}
	return c.Catalogue.GetBucket(ctx, name)
}

func (c *nodeCat) AcquireShard(ctx context.Context, b string, s int, n catalogue.NodeID, ttl time.Duration) (catalogue.Lease, error) {
	if err := c.down(); err != nil {
		return catalogue.Lease{}, err
	}
	return c.Catalogue.AcquireShard(ctx, b, s, n, ttl)
}

func (c *nodeCat) RenewShard(ctx context.Context, l catalogue.Lease) error {
	if err := c.down(); err != nil {
		return err
	}
	return c.Catalogue.RenewShard(ctx, l)
}

func (c *nodeCat) ReleaseShard(ctx context.Context, l catalogue.Lease) error {
	if err := c.down(); err != nil {
		return err
	}
	return c.Catalogue.ReleaseShard(ctx, l)
}

func (c *nodeCat) OpenVolume(ctx context.Context, l catalogue.Lease, p catalogue.OpenParams) (catalogue.Volume, error) {
	if err := c.down(); err != nil {
		return catalogue.Volume{}, err
	}
	return c.Catalogue.OpenVolume(ctx, l, p)
}

func (c *nodeCat) BeginSeal(ctx context.Context, l catalogue.Lease, id catalogue.VolumeID) (uint32, error) {
	if err := c.down(); err != nil {
		return 0, err
	}
	return c.Catalogue.BeginSeal(ctx, l, id)
}

func (c *nodeCat) FinishSeal(ctx context.Context, l catalogue.Lease, id catalogue.VolumeID, epoch uint32, committed int64, records uint32) error {
	if err := c.down(); err != nil {
		return err
	}
	return c.Catalogue.FinishSeal(ctx, l, id, epoch, committed, records)
}

func (c *nodeCat) ListShardVolumes(ctx context.Context, b string, s int) ([]catalogue.Volume, error) {
	if err := c.down(); err != nil {
		return nil, err
	}
	return c.Catalogue.ListShardVolumes(ctx, b, s)
}

func (c *nodeCat) SetReplicaState(ctx context.Context, id catalogue.VolumeID, d catalogue.DiskID, s catalogue.ReplicaState) error {
	if err := c.down(); err != nil {
		return err
	}
	return c.Catalogue.SetReplicaState(ctx, id, d, s)
}

func (c *nodeCat) AddReplica(ctx context.Context, id catalogue.VolumeID, d catalogue.DiskID) error {
	if err := c.down(); err != nil {
		return err
	}
	return c.Catalogue.AddReplica(ctx, id, d)
}

func (c *nodeCat) AddRepairTarget(ctx context.Context, id catalogue.VolumeID, d catalogue.DiskID) error {
	if err := c.down(); err != nil {
		return err
	}
	return c.Catalogue.AddRepairTarget(ctx, id, d)
}

func (c *nodeCat) PendingRepairs(ctx context.Context, d catalogue.DiskID) ([]catalogue.Volume, error) {
	if err := c.down(); err != nil {
		return nil, err
	}
	return c.Catalogue.PendingRepairs(ctx, d)
}

func (c *nodeCat) Heartbeat(ctx context.Context, n catalogue.NodeBeat, d []catalogue.DiskBeat) (catalogue.Meta, error) {
	if err := c.down(); err != nil {
		return catalogue.Meta{}, err
	}
	return c.Catalogue.Heartbeat(ctx, n, d)
}

func (c *nodeCat) Goodbye(ctx context.Context, n catalogue.NodeID, inst [16]byte) error {
	if c.dead.Load() {
		return catalogue.ErrUnavailable
	}
	return c.Catalogue.Goodbye(ctx, n, inst)
}

// logSink collects the nodes' log output for failure reports.
type logSink struct {
	mu sync.Mutex
	b  []byte
}

func (l *logSink) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.b = append(l.b, p...)
	return len(p), nil
}

// Logs returns what the nodes logged at warning level or above.
func (w *World) Logs() string {
	w.logs.mu.Lock()
	defer w.logs.mu.Unlock()
	return string(w.logs.b)
}

// simAlarms counts every raise per alarm ID, across restarts of the node.
type simAlarms struct {
	mu     sync.Mutex
	raised map[node.AlarmID]int
	// incarnations counts the times the node saw a new catalogue incarnation.
	incarnations int
}

func (a *simAlarms) Raise(id node.AlarmID, _ node.Severity, detail string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if detail == "catalogue incarnation changed" {
		a.incarnations++
	}
	if a.raised == nil {
		a.raised = map[node.AlarmID]int{}
	}
	a.raised[id]++
}

func (a *simAlarms) Clear(node.AlarmID) {}

func (a *simAlarms) count(id node.AlarmID) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.raised[id]
}

// offsetClock is one node's view of the shared virtual clock: shifted by a
// fixed offset, running at the same rate (docs/handover.md §9).
type offsetClock struct {
	base *clock.Fake
	off  time.Duration
	mu   sync.Mutex
	last <-chan time.Time // the node's most recent After: its maintenance loop's pending wait
}

func (c *offsetClock) Now() time.Time { return c.base.Now().Add(c.off) }
func (c *offsetClock) After(d time.Duration) <-chan time.Time {
	ch := c.base.After(d)
	c.mu.Lock()
	c.last = ch
	c.mu.Unlock()
	return ch
}

// cancelPending removes the wait a stopped node's maintenance loop left on
// the clock, so it is neither counted as a waiter nor fired later.
func (c *offsetClock) cancelPending() {
	c.mu.Lock()
	ch := c.last
	c.last = nil
	c.mu.Unlock()
	if ch != nil {
		c.base.Cancel(ch)
	}
}

// maxClockOffset bounds the per-node clock offsets: below the lease margin
// (docs/handover.md §5), so offsets alone may hasten a handover but never let
// an old owner act on a lease it should know has run out.
const maxClockOffset = 1500 * time.Millisecond

type simNode struct {
	idx   int
	name  string
	id    catalogue.NodeID
	mems  []*disk.Mem
	flts  []*disk.Faulty
	cat   *nodeCat
	clk   *offsetClock
	alarm simAlarms
	n     *node.Node
	start int // number of Starts so far, seeds the node's random source
	// downOpen: while the node stays down (downNode), the volumes it had
	// open when it died, for the restart check.
	downOpen map[uint64]bool
}

// World is one simulated cluster plus the client oracle.
type World struct {
	cfg    Config
	rng    *rand.Rand
	clk    *clock.Fake
	cat    *mem.Catalogue
	net    *tmem.Network
	outage atomic.Bool
	// incarnation is the last one a failover event gave the catalogue.
	incarnation int64
	nodes       []*simNode

	diskMem   map[catalogue.DiskID]*disk.Mem
	unmounted unmounted

	buckets []string
	deleted map[string]deletion   // buckets deleted so far (docs/reconcile.md §6)
	model   map[string]*nameModel // "bucket/name"
	counter int
	bodies  map[sha][]byte

	sealedHash map[string]sealedSnap // "vol/disk" -> what a sealed replica file looked like
	sealedLen  map[catalogue.VolumeID]int64

	logs          logSink
	lastUncertain bool // the last request's owner could not read the latest version
	stepNo        int
	unleased      map[uint64]int64 // open volumes seen without a lease, with their committed length
	sealedChecked map[catalogue.VolumeID]int
	placeChecked  map[catalogue.VolumeID]bool
	full          bool // check every sealed volume now
	trace         []string
	hash          uint64
}

// Hash is the FNV-1a hash of the trace so far.
func (w *World) Hash() uint64 { return w.hash }

// Trace returns the recorded steps.
func (w *World) Trace() []string { return w.trace }

func (w *World) note(format string, a ...any) {
	s := fmt.Sprintf(format, a...)
	w.trace = append(w.trace, fmt.Sprintf("%d: %s", w.stepNo, s))
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, "%d|%s", w.hash, s)
	w.hash = h.Sum64()
}

// New builds the cluster and starts all nodes.
func New(cfg Config) (*World, error) {
	cfg = cfg.withDefaults()
	w := &World{cfg: cfg, rng: rand.New(rand.NewPCG(cfg.Seed, 0x5eed)),
		clk:           clock.NewFake(time.Date(2026, 11, 19, 8, 0, 0, 0, time.UTC)),
		diskMem:       map[catalogue.DiskID]*disk.Mem{},
		model:         map[string]*nameModel{},
		deleted:       map[string]deletion{},
		bodies:        map[sha][]byte{},
		sealedHash:    map[string]sealedSnap{},
		sealedChecked: map[catalogue.VolumeID]int{},
		placeChecked:  map[catalogue.VolumeID]bool{},
		sealedLen:     map[catalogue.VolumeID]int64{}}
	w.net = tmem.New()
	w.cat = mem.New(w.clk, simMeta, catalogue.Options{NodeTTL: nodeTTL})
	w.incarnation = simMeta.Incarnation
	ctx := context.Background()
	for i := range cfg.Nodes {
		sn := &simNode{idx: i, name: fmt.Sprintf("n%d", i+1)}
		sn.clk = &offsetClock{base: w.clk}
		sn.cat = &nodeCat{Catalogue: w.cat.WithClock(sn.clk), w: w}
		id, err := w.cat.AssignNodeID(ctx, sn.name)
		if err != nil {
			return nil, err
		}
		sn.id = id
		for d := range cfg.Disks {
			m := disk.NewMem(disk.MemOptions{})
			ident := disk.Identity{ClusterID: simMeta.ClusterID, DiskID: [16]byte{byte(i + 1), byte(d + 1)}}
			if err := disk.WriteIdentity(m, ident); err != nil {
				return nil, err
			}
			if d == 0 {
				if err := m.MkdirAll(ghostDir); err != nil {
					return nil, err
				}
				if err := disk.WriteFileAtomic(m, ghostDir+"/0000000000000001.vol", []byte("not a volume of any bucket")); err != nil {
					return nil, err
				}
			}
			rg := rand.New(rand.NewPCG(cfg.Seed, uint64(i*100+d+1)))
			sn.mems = append(sn.mems, m)
			sn.flts = append(sn.flts, disk.NewFaulty(m, func() { m.Crash(rg, disk.CrashAny) }, nil))
			w.diskMem[catalogue.DiskID(ident.DiskID)] = m
		}
		w.nodes = append(w.nodes, sn)
	}
	for _, sn := range w.nodes {
		if err := w.startNode(sn); err != nil {
			return nil, err
		}
	}
	for i := range cfg.Buckets {
		w.buckets = append(w.buckets, fmt.Sprintf("bk%d", i))
	}
	w.quiesce()
	return w, nil
}

func (w *World) nodeConfig(sn *simNode) node.Config {
	return node.Config{NodeName: sn.name, DefaultShards: 2, LeaseTTL: nodeTTL,
		MinReplicaNodes: 1, // writes go on while the sim has nodes down
		// Below the larger workload files, so remote reads also stream.
		RemoteReadChunk: 4 << 10,
		VolumeMaxSize:   48 << 10, AllowSmallVolumes: true, VolumeIdle: 3 * time.Minute,
		GCEvery: simGCEvery, TrashRetention: simTrashRetention,
		// Parallel replica calls make the order of messages, and so of every
		// injected fault, depend on goroutine scheduling. Race steps keep them
		// parallel (they are not reproducible anyway).
		SerialReplicaCalls: !w.cfg.Races,
		// A repair or probe goroutine would be work quiesce cannot see.
		InlineRepair: true, InlineProbe: true}
}

func (w *World) startNode(sn *simNode) error {
	if err := w.remountDisk(); err != nil {
		return err
	}
	sn.start++
	sn.cat.dead.Store(false)
	sn.cat.cut.Store(false)
	// A new clock offset per process start, from its own stream so the
	// workload's random choices do not shift with it.
	or := rand.New(rand.NewPCG(w.cfg.Seed, 0xc10c+uint64(sn.idx)<<16+uint64(sn.start)))
	sn.clk.off = time.Duration(or.Int64N(int64(2*maxClockOffset+1))) - maxClockOffset
	fss := make([]disk.FS, len(sn.flts))
	for i, f := range sn.flts {
		fss[i] = f
	}
	seed := [32]byte{byte(sn.idx), byte(sn.start)}
	for i := 0; i < 8; i++ {
		seed[8+i] = byte(w.cfg.Seed >> (8 * i))
	}
	n, err := node.Start(context.Background(), w.nodeConfig(sn), node.Deps{
		Clock: sn.clk, Rand: rand.NewChaCha8(seed), Disks: fss, Catalogue: sn.cat, Transport: w.net.Endpoint(sn.id), Alarms: &sn.alarm,
		Logger: slog.New(slog.NewTextHandler(&w.logs, &slog.HandlerOptions{Level: slog.LevelWarn}))})
	if err != nil {
		return fmt.Errorf("start %s: %w", sn.name, err)
	}
	sn.n = n
	// The node's maintenance loop registers its timer on its own goroutine;
	// wait for it, so the order of timers (the order ticks run in) is the
	// order nodes started in.
	w.quiesce()
	return nil
}

func (w *World) live() int {
	c := 0
	for _, sn := range w.nodes {
		if sn.n != nil {
			c++
		}
	}
	return c
}

// quiesce waits until no goroutine of any live node is doing work: every
// maintenance loop is blocked on the fake clock. Requests are synchronous,
// so nothing else can be running between steps.
func (w *World) quiesce() {
	want := w.live()
	for i := 0; i < 50_000_000; i++ {
		if w.clk.Waiters() == want {
			return
		}
		runtime.Gosched()
	}
	panic(fmt.Sprintf("sim: no quiescence: %d waiters, want %d", w.clk.Waiters(), want))
}

// advance moves the clock in chunks of at most a third of the lease TTL, so
// every maintenance loop ticks at least once per chunk.
func (w *World) advance(d time.Duration) {
	for d > 0 {
		c := min(d, nodeTTL/3)
		w.clk.AdvanceEach(c, w.quiesce)
		w.quiesce()
		d -= c
	}
}

type response struct {
	code int
	body []byte
}

func (w *World) call(sn *simNode, method, bucket, name string, body []byte) response {
	path := "/b/" + bucket
	if name != "" {
		path += "/" + name
	}
	var rd *bytes.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	} else {
		rd = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rd)
	rec := httptest.NewRecorder()
	sn.n.Handler().ServeHTTP(rec, req)
	return response{code: rec.Code, body: rec.Body.Bytes()}
}

// entry picks the node a client request enters at: any node, at random.
// Requests for shards owned elsewhere are forwarded (docs/transport.md).
func (w *World) entry() *simNode { return w.pickLive() }

// pickLive returns a random running node. With every node running it draws
// exactly as picking from all nodes did, so existing seeds keep their traces.
func (w *World) pickLive() *simNode {
	live := make([]*simNode, 0, len(w.nodes))
	for _, sn := range w.nodes {
		if sn.n != nil {
			live = append(live, sn)
		}
	}
	return live[w.rng.IntN(len(live))]
}

// downNode returns the node that is staying down, or nil.
func (w *World) downNode() *simNode {
	for _, sn := range w.nodes {
		if sn.n == nil {
			return sn
		}
	}
	return nil
}
