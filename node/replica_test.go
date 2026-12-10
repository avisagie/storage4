package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/format"
	"storage4/nameindex"
	tmem "storage4/transport/mem"
	"storage4/volume"
)

func entry(name, payload string) volume.Entry {
	return volume.Entry{Name: name, SHA256: sha256.Sum256([]byte(payload)), Payload: []byte(payload)}
}

func testHeader(id uint64) format.VolumeHeader {
	return format.VolumeHeader{VolumeID: id, ClusterID: testMeta.ClusterID, ShardCount: 4, VolumeNumber: 1, Epoch: 1, Bucket: "bk"}
}

// remote creates a replica of volume id on host's first disk, owned by node 0.
func (c *cluster) remote(t *testing.T, host int, id uint64) *remoteReplica {
	t.Helper()
	r, err := c.nodes[0].createRemoteReplica(context.Background(), c.ids[host], c.nodes[host].disks[0].id, testHeader(id), 11, 22, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func payloadOf(t *testing.T, h *volume.Head) string {
	t.Helper()
	b, err := io.ReadAll(h.Payload())
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestRemoteReplicaRoundTrip(t *testing.T) {
	c := newCluster(t, 3)
	r := c.remote(t, 1, 0x0001000000000099)
	locs, err := r.append([]volume.Entry{entry("dir/a", "alpha"), entry("dir/b", "beta")})
	if err != nil || len(locs) != 2 {
		t.Fatalf("append: %v %v", locs, err)
	}
	h, release, err := r.readHead("bk", r.vol, locs[1], "dir/b")
	if err != nil {
		t.Fatal(err)
	}
	if got := payloadOf(t, h); got != "beta" {
		t.Fatalf("payload %q", got)
	}
	release()
	// The owner verifies the name itself: a locator for another name fails.
	if _, _, err := r.readHead("bk", r.vol, locs[1], "dir/a"); !errors.Is(err, volume.ErrNameMismatch) {
		t.Fatalf("name mismatch not detected: %v", err)
	}
	seal, _, err := r.sealLive(2)
	if err != nil || seal.RecordCount != 2 || int64(seal.CommittedLength) != r.committed() {
		t.Fatalf("seal %+v %v", seal, err)
	}
	// Sealed: the host built .nidx from its file; lookups work, appends do not.
	ctx := context.Background()
	loc, err := c.nodes[0].remoteLookup(ctx, r.host, r.id, "bk", r.vol, "dir/a")
	if err != nil || loc != locs[0] {
		t.Fatalf("lookup: %+v %v (want %+v)", loc, err, locs[0])
	}
	if _, err := c.nodes[0].remoteLookup(ctx, r.host, r.id, "bk", r.vol, "dir/zz"); !errors.Is(err, nameindex.ErrNotFound) {
		t.Fatalf("missing name: %v", err)
	}
	if _, err := r.append([]volume.Entry{entry("dir/c", "x")}); err == nil {
		t.Fatal("append to a sealed replica succeeded")
	}
	st, err := c.nodes[0].remoteStat(ctx, r.host, r.id, "bk", r.vol)
	if err != nil || !st.Sealed || st.Seal.RecordCount != 2 || st.Seal.Epoch != 2 {
		t.Fatalf("stat %+v %v", st, err)
	}
	// Sealing again is a no-op that reports the same seal.
	again, err := r.sealFile("bk", r.vol, int64(seal.CommittedLength), 3, func() uint32 { return 5 })
	if err != nil || again != seal {
		t.Fatalf("idempotent seal: %+v %v", again, err)
	}
}

// Replicas created with the same seeds draw the same record checks, so the
// owner can use one locator for all of them (byte-identical replicas).
func TestRemoteReplicasAgreeOnLocators(t *testing.T) {
	c := newCluster(t, 3)
	a, b := c.remote(t, 1, 0x00010000000000a1), c.remote(t, 2, 0x00010000000000a1)
	es := []volume.Entry{entry("x/1", "one"), entry("x/2", "two")}
	la, err := a.append(es)
	if err != nil {
		t.Fatal(err)
	}
	lb, err := b.append(es)
	if err != nil {
		t.Fatal(err)
	}
	for i := range la {
		if la[i] != lb[i] {
			t.Fatalf("locator %d: %+v vs %+v", i, la[i], lb[i])
		}
	}
}

// A duplicated append (the network delivered it twice) is refused by the
// host, so the replica holds the batch once.
func TestRemoteAppendDuplicateIsRefused(t *testing.T) {
	c := newCluster(t, 3)
	r := c.remote(t, 1, 0x00010000000000b1)
	c.net.Inject(c.ids[0], c.ids[1], tmem.Duplicate)
	if _, err := r.append([]volume.Entry{entry("d/1", "once")}); err != nil {
		t.Fatalf("first answer of a duplicated append: %v", err)
	}
	seal, _, err := r.sealLive(2)
	if err != nil || seal.RecordCount != 1 {
		t.Fatalf("replica holds %d records (want 1): %v", seal.RecordCount, err)
	}
}

// A restarted host has no open replicas: appends are refused (it never
// resumes a volume), but the file can still be sealed and read.
func TestRemoteHostRestartRefusesAppend(t *testing.T) {
	c := newCluster(t, 3)
	r := c.remote(t, 1, 0x00010000000000c1)
	locs, err := r.append([]volume.Entry{entry("r/1", "before")})
	if err != nil {
		t.Fatal(err)
	}
	committed := r.committed()
	c.stop(1)
	c.start(1)
	if _, err := r.append([]volume.Entry{entry("r/2", "after")}); err == nil {
		t.Fatal("append after the host restarted succeeded")
	}
	if r.failed() == nil {
		t.Fatal("the replica must be dead to the owner after a refused append")
	}
	seal, err := r.sealFile("bk", r.vol, committed, 2, func() uint32 { return 9 })
	if err != nil || seal.RecordCount != 1 {
		t.Fatalf("seal from the file: %+v %v", seal, err)
	}
	h, _, err := r.readHead("bk", r.vol, locs[0], "r/1")
	if err != nil || payloadOf(t, h) != "before" {
		t.Fatalf("read after seal: %v", err)
	}
}

func TestReplicaServiceRefusals(t *testing.T) {
	c := newCluster(t, 3)
	ctx := context.Background()
	// A disk the host does not have.
	if _, err := c.nodes[0].createRemoteReplica(ctx, c.ids[1], catalogue.DiskID{0xee}, testHeader(0x00010000000000d1), 1, 2, 1<<20); err == nil {
		t.Fatal("create on an unknown disk succeeded")
	}
	// A replica that was never created.
	ghost := &remoteReplica{n: c.nodes[0], host: c.ids[1], id: c.nodes[1].disks[0].id, bucket: "bk", vol: 0x00010000000000d2}
	if _, err := ghost.append([]volume.Entry{entry("g/1", "x")}); err == nil {
		t.Fatal("append without create succeeded")
	}
	// Wrong internal token.
	c.nodes[0].cfg.InternalToken = "wrong"
	if _, err := c.nodes[0].createRemoteReplica(ctx, c.ids[1], c.nodes[1].disks[0].id, testHeader(0x00010000000000d3), 1, 2, 1<<20); err == nil {
		t.Fatal("create with a wrong internal token succeeded")
	}
}

// "Name not in this volume" (404) is the only answer a lookup may take as
// authoritative. A disk the host does not serve (503) or a missing volume
// file (410) must not read as "absent", and only a missing file marks a
// replica lost (simulator seed 95, 2026-12-04: a disk the restarted host had
// left out after a read error made an acknowledged name read as 404).
func TestReplicaAnswersKeepAbsentApartFromUnavailable(t *testing.T) {
	c := newCluster(t, 3)
	ctx := context.Background()
	r := c.remote(t, 1, 0x00010000000000a1)
	if _, err := r.append([]volume.Entry{entry("dir/a", "alpha")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.sealLive(2); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodes[0].remoteLookup(ctx, r.host, r.id, "bk", r.vol, "dir/zz"); !errors.Is(err, nameindex.ErrNotFound) {
		t.Fatalf("absent name: %v, want ErrNotFound", err)
	}
	// A disk the host does not serve.
	if _, err := c.nodes[0].remoteLookup(ctx, r.host, catalogue.DiskID{0xee}, "bk", r.vol, "dir/a"); err == nil || errors.Is(err, nameindex.ErrNotFound) {
		t.Fatalf("unserved disk: %v, must be an error other than ErrNotFound", err)
	}
	if _, err := c.nodes[0].remoteStat(ctx, r.host, catalogue.DiskID{0xee}, "bk", r.vol); !isRemoteStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("stat on an unserved disk: %v, want 503", err)
	}
	// A volume file that does not exist on a served disk.
	if _, err := c.nodes[0].remoteLookup(ctx, r.host, r.id, "bk", 0x00010000000000a2, "dir/a"); err == nil || errors.Is(err, nameindex.ErrNotFound) {
		t.Fatalf("missing volume: %v, must be an error other than ErrNotFound", err)
	}
	if _, err := c.nodes[0].remoteStat(ctx, r.host, r.id, "bk", 0x00010000000000a2); !isRemoteStatus(err, http.StatusGone) {
		t.Fatalf("stat of a missing volume: %v, want 410", err)
	}
}

func TestReplicaWireRoundTripAndGarbage(t *testing.T) {
	es := []volume.Entry{entry("a", "1"), {Name: "b/c", Metadata: []byte("m"), Payload: nil}}
	got, err := decodeEntries(encodeEntries(es))
	if err != nil || len(got) != 2 || got[0].Name != "a" || string(got[1].Metadata) != "m" || got[0].SHA256 != es[0].SHA256 {
		t.Fatalf("entries: %+v %v", got, err)
	}
	locs := []volume.Locator{{Seq: 1, Check: 2, Off: 64, Len: 80}}
	cl, gl, err := decodeAppendResult(encodeAppendResult(144, locs))
	if err != nil || cl != 144 || len(gl) != 1 || gl[0] != locs[0] {
		t.Fatalf("append result: %v %v %v", cl, gl, err)
	}
	st := replicaStat{Size: 9, End: 8, Sealed: true, Seal: format.Seal{CommittedLength: 8, Epoch: 2, RecordCount: 1, LastSeq: 1}}
	if s, err := decodeStat(encodeStat(st)); err != nil || s != st {
		t.Fatalf("stat: %+v %v", s, err)
	}
	// Decoders never panic on arbitrary bytes.
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		b := make([]byte, rng.IntN(64))
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
		_, _ = decodeEntries(b)
		_, _, _ = decodeAppendResult(b)
		_, _ = decodeSeal(b)
		_, _ = decodeStat(b)
		_, _ = decodeLocator(b)
	}
	if _, err := decodeEntries(append(encodeEntries(es), 0)); err == nil {
		t.Fatal("trailing bytes accepted")
	}
}

// An fsync failure on the host's disk fails the append, and the replica is
// dead to the owner from then on; the file can still be sealed at the length
// that was acknowledged before.
func TestRemoteAppendFsyncFailure(t *testing.T) {
	c := newCluster(t, 3)
	r := c.remote(t, 1, 0x00010000000000e1)
	if _, err := r.append([]volume.Entry{entry("f/1", "ok")}); err != nil {
		t.Fatal(err)
	}
	acked := r.committed()
	c.flts[1][0].SetInjector(func(op disk.Op) disk.Decision {
		if op.Kind == disk.OpSync {
			return disk.Decision{Err: errors.New("injected fsync failure"), DropUnsynced: true}
		}
		return disk.Decision{}
	})
	if _, err := r.append([]volume.Entry{entry("f/2", "lost")}); err == nil {
		t.Fatal("append succeeded despite the fsync failure")
	}
	if _, err := r.append([]volume.Entry{entry("f/3", "x")}); err == nil || r.failed() == nil {
		t.Fatal("a failed replica must stay failed")
	}
	c.flts[1][0].SetInjector(nil)
	seal, err := r.sealFile("bk", r.vol, acked, 2, func() uint32 { return 1 })
	if err != nil || seal.RecordCount != 1 || int64(seal.CommittedLength) != acked {
		t.Fatalf("seal at the acknowledged length: %+v %v", seal, err)
	}
}

// A volume whose creation failed while every replica was unreachable stays
// unsealed under the owner's lease. Once the network heals, tick must recover
// it without waiting for the lease to move (sim seed 5).
func TestFailedCreateIsRecoveredByTickUnderTheLease(t *testing.T) {
	c := newCluster(t, 3)
	o := 0
	c.nodes[o].d.OwnerPolicy = fixedOwner{c.ids[o]}
	// The owner cannot reach the other nodes, and its own disks refuse the
	// bucket's files, so no replica of the new volume can be created or read.
	c.net.Cut(c.ids[o], c.ids[1])
	c.net.Cut(c.ids[o], c.ids[2])
	for _, f := range c.flts[o] {
		f.SetInjector(func(op disk.Op) disk.Decision {
			if op.Kind == disk.OpOpen && len(op.Path) > 3 && op.Path[:3] == "bk/" {
				return disk.Decision{Err: disk.ErrIO}
			}
			return disk.Decision{}
		})
	}
	if code, _ := c.do(o, "PUT", "/b/bk/dir/a", []byte("x")); code != 503 {
		t.Fatalf("put with no reachable replica: %d", code)
	}
	unsealed := func() int {
		b, _ := c.cat.GetBucket(context.Background(), "bk")
		k := 0
		for s := range b.Shards {
			vs, _ := c.cat.ListShardVolumes(context.Background(), "bk", s)
			for _, v := range vs {
				if v.State != catalogue.VolumeSealed {
					k++
				}
			}
		}
		return k
	}
	if unsealed() == 0 {
		t.Fatal("expected the failed volume to be left unsealed")
	}
	if d := c.nodes[o].DebugState().DeferredShards; len(d) != 1 {
		t.Fatalf("deferred = %v", d)
	}
	c.net.Heal()
	for _, f := range c.flts[o] {
		f.SetInjector(nil)
	}
	// Only time passes: no request, so no lease acquisition triggers recovery.
	for range 3 {
		eventually(t, "maintenance loops waiting", func() bool { return c.clk.Waiters() >= 3 })
		c.clk.Advance(10 * time.Second)
	}
	eventually(t, "the failed volume to be recovered", func() bool { return unsealed() == 0 })
	if code, _ := c.do(o, "PUT", "/b/bk/dir/a", []byte("x")); code != 201 {
		t.Fatalf("put after recovery: %d", code)
	}
}

// A volume whose creation failed before any append holds no record anywhere,
// so while it waits to be recovered it must not make lookups uncertain: reads
// of names in older volumes still answer.
func TestKnownEmptyFailedCreateDoesNotBlockReads(t *testing.T) {
	c := newCluster(t, 3)
	o := 0
	c.nodes[o].d.OwnerPolicy = fixedOwner{c.ids[o]}
	if code, _ := c.do(o, "PUT", "/b/bk/dir/a", []byte("old")); code != 201 {
		t.Fatal(code)
	}
	// A clean restart seals volume 1 and releases the lease; the next write
	// opens a new volume.
	c.stop(o)
	c.start(o)
	c.nodes[o].d.OwnerPolicy = fixedOwner{c.ids[o]}
	// New volume files cannot be created anywhere: the owner's own disks
	// refuse the rename that publishes a new volume file, the others are cut.
	c.net.Cut(c.ids[o], c.ids[1])
	c.net.Cut(c.ids[o], c.ids[2])
	for _, f := range c.flts[o] {
		f.SetInjector(func(op disk.Op) disk.Decision {
			if op.Kind == disk.OpRename && len(op.Path) > 3 && op.Path[:3] == "bk/" {
				return disk.Decision{Err: disk.ErrIO}
			}
			return disk.Decision{}
		})
	}
	if code, _ := c.do(o, "PUT", "/b/bk/dir/a", []byte("new")); code != 503 {
		t.Fatalf("put without a replica set: %d", code)
	}
	if d := c.nodes[o].DebugState().DeferredShards; len(d) != 1 {
		t.Fatalf("expected the failed volume to wait for recovery: deferred=%v", d)
	}
	// Volume 1 has a replica on the owner's own disk, readable as before.
	if code, got := c.do(o, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "old" {
		t.Fatalf("read past a known-empty unsealed volume: %d %q", code, got)
	}
}

// A remote read holds the start of the record in memory (all of this small
// one), so that is reserved from the request memory budget and given back on
// release.
func TestRemoteReadUsesTheMemoryBudget(t *testing.T) {
	c := newCluster(t, 3)
	r := c.remote(t, 1, 0x00010000000000f1)
	locs, err := r.append([]volume.Entry{entry("m/1", "payload")})
	if err != nil {
		t.Fatal(err)
	}
	n := c.nodes[0]
	ctx := context.Background()
	h, release, err := n.remoteReadHead(ctx, r.host, r.id, "bk", r.vol, locs[0], "m/1")
	if err != nil || payloadOf(t, h) != "payload" {
		t.Fatalf("read: %v", err)
	}
	if got := n.budget.inUse(); got != int64(locs[0].Len) {
		t.Fatalf("budget in use %d while the record is held, want %d", got, locs[0].Len)
	}
	release()
	release() // idempotent
	if got := n.budget.inUse(); got != 0 {
		t.Fatalf("budget not given back: %d", got)
	}
	// A full budget refuses the read (503 upstream) without fetching it.
	if !n.budget.tryAcquire(n.cfg.MemoryBudget) {
		t.Fatal("could not fill the budget")
	}
	if _, _, err := n.remoteReadHead(ctx, r.host, r.id, "bk", r.vol, locs[0], "m/1"); !errors.Is(err, errBudget) {
		t.Fatalf("full budget: %v", err)
	}
	n.budget.release(n.cfg.MemoryBudget)
	// A failed read gives the reservation back.
	if _, _, err := n.remoteReadHead(ctx, r.host, r.id, "bk", r.vol, locs[0], "m/other"); err == nil {
		t.Fatal("wrong name accepted")
	}
	if got := n.budget.inUse(); got != 0 {
		t.Fatalf("budget leaked on a failed read: %d", got)
	}
}
