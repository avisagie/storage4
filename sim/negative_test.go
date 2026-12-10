package sim

import (
	"context"
	"crypto/sha256"
	"net/http"
	"strings"
	"testing"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/node"
	"storage4/volume"
)

// Negative tests: every check must be able to fail. Each breaks the system
// on purpose and asserts the matching check fires.

func newWorld(t *testing.T) *World {
	t.Helper()
	w, err := New(Config{Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	return w
}

// fill writes enough to bk0 to rotate volumes, so that sealed ones exist.
func fill(t *testing.T, w *World) {
	t.Helper()
	for i := range 14 {
		if err := w.put("bk0", "dir/f"+string(rune('0'+i%4)), []byte(strings.Repeat("x", 6000)+string(rune('a'+i)))); err != nil {
			t.Fatal(err)
		}
	}
	w.quiesce()
}

func sealedVolume(t *testing.T, w *World) (catalogue.Volume, string) {
	t.Helper()
	for s := range 2 {
		vols, err := w.cat.ListShardVolumes(context.Background(), "bk0", s)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range vols {
			if v.State == catalogue.VolumeSealed && v.RecordCount > 0 {
				return v, volume.Path("bk0", uint64(v.ID))
			}
		}
	}
	t.Fatal("no sealed volume")
	return catalogue.Volume{}, ""
}

func poke(t *testing.T, m *disk.Mem, path string, off int64) {
	t.Helper()
	f, err := m.OpenFile(path, disk.Write)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], off); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], off); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
}

func wantErr(t *testing.T, err error, substr string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), substr) {
		t.Fatalf("want an error containing %q, got %v", substr, err)
	}
}

func TestCleanWorldPasses(t *testing.T) {
	w := newWorld(t)
	fill(t, w)
	w.full = true
	if err := w.CheckAll(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckFiresOnReplicaDivergence(t *testing.T) {
	w := newWorld(t)
	fill(t, w)
	v, path := sealedVolume(t, w)
	poke(t, w.diskMem[v.Replicas[1].Disk], path, 100) // inside the committed part
	w.full = true
	wantErr(t, w.checkVolumes(), "invariant 7") // the scan of the damaged replica no longer ends in its seal
}

func TestCheckFiresOnSealedVolumeChange(t *testing.T) {
	w := newWorld(t)
	fill(t, w)
	w.full = true
	if err := w.CheckAll(); err != nil {
		t.Fatal(err)
	}
	// A sealed replica whose bytes differ from what was seen when it was
	// first checked (the check records a hash per sealed replica).
	for k := range w.sealedHash {
		w.sealedHash[k] = sealedSnap{rest: [32]byte{1}}
	}
	wantErr(t, w.checkVolumes(), "changed after sealing")
}

func TestCheckFiresOnSeqReuse(t *testing.T) {
	w := newWorld(t)
	fill(t, w)
	v, path := sealedVolume(t, w)
	data, err := readFile(w.diskMem[v.Replicas[0].Disk], path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := checkSeqs(data); err != nil {
		t.Fatalf("intact file: %v", err)
	}
	// A volume whose seal does not match the catalogue is reported (the scan
	// itself already refuses non-increasing seqs, so the file's valid prefix
	// ends there and the seal check fires).
	poke(t, w.diskMem[v.Replicas[0].Disk], path, 150)
	for _, r := range v.Replicas[1:] {
		poke(t, w.diskMem[r.Disk], path, 150)
	}
	w.full = true
	wantErr(t, w.checkVolumes(), "invariant")
}

func TestCheckFiresOnForeignLeaseHolder(t *testing.T) {
	w := newWorld(t)
	if err := w.put("bk0", "dir/f0", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	sn := w.nodes[w.ownerOf("bk0", "dir/f0")]
	st := sn.n.DebugState()
	if len(st.OpenVolumes) == 0 {
		t.Fatal("no open volume")
	}
	v := st.OpenVolumes[0]
	ctx := context.Background()
	o, ok, err := w.cat.ShardOwner(ctx, v.Bucket, v.Shard)
	if err != nil || !ok {
		t.Fatalf("owner: %v %v", ok, err)
	}
	l := catalogue.Lease{Bucket: v.Bucket, Shard: v.Shard, Node: o.Node, Generation: o.Generation}
	if err := w.cat.ReleaseShard(ctx, l); err != nil {
		t.Fatal(err)
	}
	other := w.nodes[1]
	if other == sn {
		other = w.nodes[2]
	}
	if _, err := w.cat.AcquireShard(ctx, v.Bucket, v.Shard, other.id, nodeTTL); err != nil {
		t.Fatal(err)
	}
	wantErr(t, w.checkLeases(), "invariant 4")
}

func TestCheckFiresOnResumedVolume(t *testing.T) {
	w := newWorld(t)
	if err := w.put("bk0", "dir/f0", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	sn := w.nodes[w.ownerOf("bk0", "dir/f0")]
	had := map[uint64]bool{}
	for _, v := range sn.n.DebugState().OpenVolumes {
		had[v.ID] = true
	}
	// "Restart" without sealing: the same volume is still open.
	wantErr(t, w.checkRestarted(sn, had), "invariant 6")
}

func TestOracleFires(t *testing.T) {
	w := newWorld(t)
	if err := w.put("bk0", "dir/f0", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	m := w.nm("bk0", "dir/f0")
	good := *m.latest

	// Invariant 3: 201 for content identical to the latest, with the owner
	// able to read it. (When the owner reports it could not, the amended
	// invariant allows the duplicate.)
	w.lastUncertain = false
	wantErr(t, w.applyPut(m, good, true, http.StatusCreated), "invariant 3")
	w.lastUncertain = true
	if err := w.applyPut(m, good, true, http.StatusCreated); err != nil {
		t.Fatalf("a degraded owner may store a duplicate: %v", err)
	}
	w.lastUncertain = false
	// 200 for content that is not the latest.
	other := sha256.Sum256([]byte("other"))
	wantErr(t, w.applyPut(m, other, false, http.StatusOK), "invariant 3")

	// Invariant 1: an acknowledged name that reads as 404.
	wantErr(t, w.applyGet("bk0", "dir/f0", m, response{code: http.StatusNotFound}), "invariant 1")
	// Invariant 2: a GET that returns something never written.
	wantErr(t, w.applyGet("bk0", "dir/f0", m, response{code: http.StatusOK, body: []byte("garbage")}), "invariants 1/2")
	// And the live node still agrees with the oracle.
	if err := w.get("bk0", "dir/f0"); err != nil {
		t.Fatal(err)
	}
	m.latest = &other // the oracle is now wrong about the latest version
	wantErr(t, w.sweep(), "invariants 1/2")
}

func TestRoutingChecksFire(t *testing.T) {
	names := []string{"a", "b", "c"}
	mk := func() routeCounters { return routeCounters{make([]uint64, 3), make([]uint64, 3), make([]uint64, 3)} }

	ok := mk()
	ok.forwards[0], ok.owned[1] = 1, 1
	if err := checkRouting(0, ok, func(int) int { return 1 }, names); err != nil {
		t.Fatalf("a normal forward is fine: %v", err)
	}

	// Invariant 10: a node other than the entry node relays (a forwarded
	// request was forwarded again).
	chain := mk()
	chain.forwards[0], chain.forwards[1] = 1, 1
	wantErr(t, checkRouting(0, chain, func(int) int { return 2 }, names), "invariant 10")

	// Invariant 10: more than two relays for one client request.
	loop := mk()
	loop.forwards[0] = 3
	wantErr(t, checkRouting(0, loop, func(int) int { return 1 }, names), "invariant 10")

	// Invariant 11: a node executes as owner while another holds the lease.
	wrong := mk()
	wrong.owned[2] = 1
	wantErr(t, checkRouting(0, wrong, func(int) int { return 1 }, names), "invariant 11")

	// No lease holder after the request (a read of an empty shard): allowed anywhere.
	none := mk()
	none.owned[2] = 1
	if err := checkRouting(0, none, func(int) int { return -1 }, names); err != nil {
		t.Fatalf("unowned shard: %v", err)
	}
}

func TestPlacementCheckFires(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	if _, _, err := w.cat.CreateBucket(ctx, "bk0", 2); err != nil {
		t.Fatal(err)
	}
	if err := w.checkPlacement(); err != nil {
		t.Fatalf("clean world: %v", err)
	}
	// A volume on three disks of one node, while all three nodes were fine
	// and the owner raised nothing.
	sn := w.nodes[0]
	l, err := w.cat.AcquireShard(ctx, "bk0", 0, sn.id, nodeTTL)
	if err != nil {
		t.Fatal(err)
	}
	var disks []catalogue.DiskID
	for d := range 3 {
		disks = append(disks, catalogue.DiskID{1, byte(d + 1)})
	}
	if _, err := w.cat.OpenVolume(ctx, l, catalogue.OpenParams{ID: catalogue.VolumeID(uint64(sn.id)<<48 | 0xfff0), Disks: disks, FormatMajor: 1}); err != nil {
		t.Fatal(err)
	}
	wantErr(t, w.checkPlacement(), "placement")
}

// Invariant 14 (fenced before the new owner writes). A missing fence cannot
// be produced from outside the node, so the decision is fed a shard directly:
// node 1's volume still open on all its replicas next to node 2's new one
// fires; one closed replica (the fence) passes. Checked against the node with
// the fence disabled: seed 3 fails with invariant 14 (2026-12-04).
func TestFenceCheckFires(t *testing.T) {
	d := func(n, i byte) catalogue.DiskID { return catalogue.DiskID{n, i} }
	old := catalogue.Volume{ID: catalogue.VolumeID(1<<48 | 1), State: catalogue.VolumeOpen,
		Replicas: []catalogue.Replica{{Disk: d(1, 1)}, {Disk: d(2, 1)}, {Disk: d(3, 1)}}}
	newer := catalogue.Volume{ID: catalogue.VolumeID(2<<48 | 1), State: catalogue.VolumeOpen,
		Replicas: []catalogue.Replica{{Disk: d(2, 2)}, {Disk: d(1, 2)}, {Disk: d(3, 2)}}}
	vols := []catalogue.Volume{newer, old}
	open := map[uint64]bool{uint64(old.ID): true, uint64(newer.ID): true}
	hosted := map[node.DebugReplica]bool{
		{Volume: uint64(old.ID), Disk: d(2, 1)}: true, {Volume: uint64(old.ID), Disk: d(3, 1)}: true,
		{Volume: uint64(newer.ID), Disk: d(1, 2)}: true, {Volume: uint64(newer.ID), Disk: d(3, 2)}: true,
	}
	hostOf := func(d catalogue.DiskID) catalogue.NodeID { return catalogue.NodeID(d[0]) }
	wantErr(t, unfenced("bk0", 0, vols, open, hosted, hostOf), "invariant 14")
	delete(hosted, node.DebugReplica{Volume: uint64(old.ID), Disk: d(3, 1)}) // the fence
	if err := unfenced("bk0", 0, vols, open, hosted, hostOf); err != nil {
		t.Fatal(err)
	}
}

// Invariant 8: after the delete window a deleted bucket must not answer 2xx
// or 404, and must not get a new volume.
func TestNegativeDeletedBucketServes(t *testing.T) {
	w := newWorld(t)
	if err := w.put("bk0", "dir/f0", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	sn := w.entry()
	if r := w.call(sn, http.MethodDelete, "bk0", "", nil); r.code != http.StatusAccepted {
		t.Fatal(r.code)
	}
	w.deleted["bk0"] = deletion{at: w.clk.Now(), volumes: map[int]int{}}
	for _, code := range []int{http.StatusCreated, http.StatusOK, http.StatusNotFound} {
		if err := w.checkDeletedAnswer(http.MethodPut, "bk0", code); err != nil {
			t.Fatalf("code %d inside the window: %v", code, err)
		}
	}
	w.advance(nodeTTL)
	for _, code := range []int{http.StatusCreated, http.StatusOK, http.StatusNotFound} {
		if err := w.checkDeletedAnswer(http.MethodGet, "bk0", code); err == nil || !strings.Contains(err.Error(), "invariant 8") {
			t.Fatalf("code %d after the window: %v", code, err)
		}
	}
	for _, code := range []int{http.StatusGone, http.StatusServiceUnavailable} {
		if err := w.checkDeletedAnswer(http.MethodGet, "bk0", code); err != nil {
			t.Fatalf("code %d: %v", code, err)
		}
	}
	// The recorded volume count (zero per shard) is lower than the real one:
	// as if a volume was opened after the delete.
	w.deleted["bk0"] = deletion{at: w.clk.Now(), volumes: map[int]int{0: 0, 1: 0}}
	if err := w.checkDeleted(); err == nil || !strings.Contains(err.Error(), "invariant 8") {
		t.Fatalf("new volume after delete not caught: %v", err)
	}
}

// Invariant 8 (GC side) and 15: a trash entry of a live bucket, a touched
// unknown directory, and the leftovers of a deleted bucket must all be seen.
func TestNegativeGCChecks(t *testing.T) {
	w := newWorld(t)
	if err := w.put("bk0", "dir/f0", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := w.checkGC(); err != nil {
		t.Fatal(err)
	}
	m := w.nodes[0].mems[1]
	// GC moved a live bucket.
	if err := m.MkdirAll(".trash/bk0.20260101T000000Z"); err != nil {
		t.Fatal(err)
	}
	if err := w.checkGC(); err == nil || !strings.Contains(err.Error(), "invariant 8") {
		t.Fatalf("live bucket in the trash not caught: %v", err)
	}
	if err := m.Remove(".trash/bk0.20260101T000000Z"); err != nil {
		t.Fatal(err)
	}
	// The unknown directory was changed.
	d := w.nodes[0].mems[0]
	if err := disk.WriteFileAtomic(d, ghostDir+"/0000000000000001.vol", []byte("changed")); err != nil {
		t.Fatal(err)
	}
	if err := w.checkGC(); err == nil || !strings.Contains(err.Error(), "invariant 8") {
		t.Fatalf("touched unknown directory not caught: %v", err)
	}
	if err := disk.WriteFileAtomic(d, ghostDir+"/0000000000000001.vol", []byte("not a volume of any bucket")); err != nil {
		t.Fatal(err)
	}
	// Liveness: a deleted bucket whose files are still in place.
	if r := w.call(w.entry(), http.MethodDelete, "bk0", "", nil); r.code != http.StatusAccepted {
		t.Fatal(r.code)
	}
	w.deleted["bk0"] = deletion{at: w.clk.Now(), volumes: map[int]int{}}
	if err := w.checkGCSettled(); err == nil || !strings.Contains(err.Error(), "invariant 15") {
		t.Fatalf("leftover files of a deleted bucket not caught: %v", err)
	}
}

// A GET that returns content which was neither acknowledged, unacknowledged
// nor readable when an erasure was acknowledged (an older version showing
// through) is a violation.
func TestCheckFiresOnResurfacedVersion(t *testing.T) {
	w := newWorld(t)
	m := w.nm("bk0", "dir/f0")
	body := []byte("older version")
	h := sha256.Sum256(body)
	w.bodies[h] = body
	err := w.applyGet("bk0", "dir/f0", m, response{code: http.StatusOK, body: body})
	wantErr(t, err, "invariants 1/2")
	// Content that was readable at the erasure may still be served until it
	// is applied.
	m.dying[h] = true
	if err := w.applyGet("bk0", "dir/f0", m, response{code: http.StatusOK, body: body}); err != nil {
		t.Fatal(err)
	}
}

// Invariant 16: a name whose last event was an acknowledged erasure must
// have no live record left once everything settled.
func TestCheckFiresOnSurvivingErasedRecord(t *testing.T) {
	w := newWorld(t)
	fill(t, w)
	m := w.nm("bk0", "dir/f0")
	m.latest, m.erasedClean = nil, true
	wantErr(t, w.checkErasedSettled(), "invariant 16")
}

// A failed replica with nothing pending must not hold the record either.
func TestCheckFiresOnErasedRecordOnFailedReplica(t *testing.T) {
	w := newWorld(t)
	fill(t, w)
	m := w.nm("bk0", "dir/f0")
	m.latest, m.erasedClean = nil, true
	ctx := context.Background()
	for s := range 8 {
		vols, err := w.cat.ListShardVolumes(ctx, "bk0", s)
		if err != nil {
			continue
		}
		for _, v := range vols {
			for _, r := range v.Replicas {
				if err := w.cat.SetReplicaState(ctx, v.ID, r.Disk, catalogue.ReplicaFailed); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	n, _, err := w.liveCommittedRecords("bk0", "dir/f0")
	if err != nil || n == 0 {
		t.Fatalf("records on failed replicas not seen: %d %v", n, err)
	}
}

// Invariant 16, liveness: an erasure still pending on a live node's disk
// after the settle.
func TestCheckFiresOnPendingErasure(t *testing.T) {
	w := newWorld(t)
	fill(t, w)
	// Record an erasure the nodes never get to apply: add it to the list
	// under the lease of a shard that holds a sealed volume.
	v, _ := sealedVolume(t, w)
	ctx := context.Background()
	l, err := w.cat.AcquireShard(ctx, v.Bucket, v.Shard, v.ID.Node(), nodeTTL)
	if err != nil {
		t.Skip("shard lease is held by its node; cannot add an erasure from here")
	}
	if err := w.cat.AddErasures(ctx, l, []catalogue.Locator{{Volume: v.ID, Seq: 99, Check: 1}}); err != nil {
		t.Fatal(err)
	}
	wantErr(t, w.checkErasedSettled(), "invariant 16")
}

// The repair settle check notices a volume that is short of a replica.
func TestCheckFiresOnMissingReplica(t *testing.T) {
	w, err := New(Config{Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for range w.cfg.Steps {
		if err := w.Step(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.settleRepair(); err != nil {
		t.Fatal(err)
	}
	vols, err := w.sealedVolumes()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vols {
		var good []catalogue.DiskID
		for _, r := range v.Replicas {
			if r.State == catalogue.ReplicaOK && w.intact(r.Disk, v) {
				good = append(good, r.Disk)
			}
		}
		if len(good) != 3 {
			continue
		}
		if err := w.cat.SetReplicaState(context.Background(), v.ID, good[0], catalogue.ReplicaLost); err != nil {
			t.Fatal(err)
		}
		if missing, err := w.repairDone(); err != nil || missing == nil {
			t.Fatalf("the check did not fire: %v %v", missing, err)
		}
		return
	}
	t.Fatal("no healthy sealed volume to damage")
}

// The final scan accepts not-sealed only where an erasure is pending.
func TestCheckFiresOnUnsealedReplica(t *testing.T) {
	w, err := New(Config{Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for range w.cfg.Steps {
		if err := w.Step(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.settleRepair(); err != nil {
		t.Fatal(err)
	}
	vols, err := w.sealedVolumes()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vols {
		for _, r := range v.Replicas {
			if r.State != catalogue.ReplicaOK || r.ErasePending || !w.intact(r.Disk, v) {
				continue
			}
			f, err := w.diskMem[r.Disk].OpenFile(volume.Path(v.Bucket, uint64(v.ID)), disk.Write)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if err := f.Truncate(v.CommittedLength); err != nil { // the seal is gone
				t.Fatal(err)
			}
			if err := w.checkScan(); err == nil || !strings.Contains(err.Error(), "not-sealed") {
				t.Fatalf("the check did not fire: %v", err)
			}
			return
		}
	}
	t.Fatal("no healthy sealed replica to damage")
}
