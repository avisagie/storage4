package node

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/format"
	"storage4/volume"
)

// liveRecords counts the records of name (type file, not erased) in every
// volume file of the bucket on the disks.
func liveRecords(t *testing.T, fss []disk.FS, bucket, name string) int {
	t.Helper()
	n := 0
	for _, fsys := range fss {
		files, err := fsys.ReadDir(bucket)
		if err != nil {
			continue
		}
		for _, fn := range files {
			if !strings.HasSuffix(fn, ".vol") {
				continue
			}
			f, err := fsys.OpenFile(bucket+"/"+fn, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = volume.Scan(f, func(r volume.Rec) error {
				if r.Type == format.TypeFile && string(r.Name) == name {
					n++
				}
				return nil
			})
			f.Close()
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	return n
}

func (r *rig) disks() []disk.FS {
	out := make([]disk.FS, len(r.fs))
	for i, m := range r.fs {
		out[i] = m
	}
	return out
}

func pendingErasures(t *testing.T, r *rig) int {
	t.Helper()
	total := 0
	for _, d := range r.n.disks {
		p, err := r.cat.PendingErasures(context.Background(), d.id, 1000)
		if err != nil {
			t.Fatal(err)
		}
		total += len(p)
	}
	return total
}

func TestEraseName(t *testing.T) { eachBackend(t, testEraseName) }

func testEraseName(t *testing.T) {
	r := newRig(t, 3)
	r.want(r.put("/b/a/x", []byte("one")), 201)
	r.want(r.put("/b/a/x", []byte("two")), 201) // a second version in the same open volume
	r.want(r.put("/b/a/y", []byte("keep")), 201)
	if got := liveRecords(t, r.disks(), "a", "x"); got != 6 {
		t.Fatalf("live records before: %d", got)
	}
	// The name is in the open volume: the erase seals it first.
	r.want(r.do("DELETE", "/b/a/x", nil), 202)
	if got := liveRecords(t, r.disks(), "a", "x"); got != 0 {
		t.Fatalf("live records after: %d", got)
	}
	r.want(r.do("GET", "/b/a/x", nil), 404)
	r.want(r.do("HEAD", "/b/a/x", nil), 404)
	if g := r.do("GET", "/b/a/y", nil); g.code != 200 || string(g.body) != "keep" {
		t.Fatalf("other name: %d %q", g.code, g.body)
	}
	if p := pendingErasures(t, r); p != 0 {
		t.Fatalf("pending after the push: %d", p)
	}
	ers, err := r.cat.ListErasures(context.Background(), catalogue.Locator{}, 100)
	if err != nil || len(ers) != 2 {
		t.Fatalf("erasure list: %v %v", ers, err)
	}
	// Idempotent; a name nobody wrote answers the same.
	r.want(r.do("DELETE", "/b/a/x", nil), 202)
	r.want(r.do("DELETE", "/b/a/never-written", nil), 202)
	if ers, _ = r.cat.ListErasures(context.Background(), catalogue.Locator{}, 100); len(ers) != 2 {
		t.Fatalf("erasure list grew: %v", ers)
	}
	// A later write stores a new version normally, and survives a restart.
	r.want(r.put("/b/a/x", []byte("three")), 201)
	if g := r.do("GET", "/b/a/x", nil); g.code != 200 || string(g.body) != "three" {
		t.Fatalf("rewritten: %d %q", g.code, g.body)
	}
	r.restart()
	r.want(r.do("GET", "/b/a/x", nil), 200)
	r.want(r.do("DELETE", "/b/a/x", nil), 202) // sealed by the restart: no seal needed
	r.want(r.do("GET", "/b/a/x", nil), 404)
	if got := liveRecords(t, r.disks(), "a", "x"); got != 0 {
		t.Fatalf("live records at the end: %d", got)
	}
	r.want(r.do("DELETE", "/b/nobucket/x", nil), 404)
}

// An erase must never let an older version show through, also after the
// indexes were rebuilt from the volumes.
func TestEraseAcrossVolumesSurvivesIndexRebuild(t *testing.T) {
	r := newRig(t, 3)
	for _, v := range []string{"v1", "v2", "v3"} {
		r.want(r.put("/b/a/x", []byte(v)), 201)
		r.restart() // seals the volume; the next write opens a new one
	}
	r.want(r.do("DELETE", "/b/a/x", nil), 202)
	r.want(r.do("GET", "/b/a/x", nil), 404)
	if got := liveRecords(t, r.disks(), "a", "x"); got != 0 {
		t.Fatalf("live: %d", got)
	}
	// Drop every index: they are rebuilt from the (erased) volumes.
	for _, m := range r.fs {
		files, _ := m.ReadDir("a")
		for _, f := range files {
			if strings.HasSuffix(f, ".nidx") || strings.HasSuffix(f, ".idx") {
				if err := m.Remove("a/" + f); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	r.restart()
	r.want(r.do("GET", "/b/a/x", nil), 404)
}

func TestEraseInDeletedBucketIsGone(t *testing.T) {
	r := newRig(t, 3)
	r.want(r.put("/b/a/x", []byte("v")), 201)
	r.want(r.do("DELETE", "/b/a", nil), 202)
	r.want(r.do("DELETE", "/b/a/x", nil), 410)
}

// writeFault fails writes to volume files of one disk while armed.
type writeFault struct {
	on   [3]atomic.Bool
	only atomic.Pointer[string] // if set, only this volume file fails
}

func (f *writeFault) wrap(i int, m *disk.Mem) disk.FS {
	return disk.NewFaulty(m, func() {}, func(op disk.Op) disk.Decision {
		if o := f.only.Load(); op.Kind == disk.OpWrite && f.on[i].Load() && strings.HasSuffix(op.Path, ".vol") && (o == nil || strings.HasSuffix(op.Path, *o)) {
			return disk.Decision{Err: disk.ErrIO}
		}
		return disk.Decision{}
	})
}

// A replica that cannot apply the erasure now stays pending (and is marked
// erase-pending in the catalogue) and the erase pass finishes it later.
func TestErasePassCatchesUpAReplica(t *testing.T) {
	var wf writeFault
	r := newRigWith(t, 3, Config{}, wf.wrap)
	r.want(r.put("/b/a/x", []byte("v")), 201)
	r.restart() // sealed
	wf.on[2].Store(true)
	r.want(r.do("DELETE", "/b/a/x", nil), 202)
	if got := liveRecords(t, r.disks(), "a", "x"); got != 1 {
		t.Fatalf("one replica should still hold the record: %d", got)
	}
	if p := pendingErasures(t, r); p != 1 {
		t.Fatalf("pending: %d", p)
	}
	vols, err := r.cat.ListShardVolumes(context.Background(), "a", eraseShard(t, r, "a", "x"))
	if err != nil {
		t.Fatal(err)
	}
	flagged := 0
	for _, v := range vols {
		for _, rep := range v.Replicas {
			if rep.ErasePending {
				flagged++
			}
		}
	}
	if flagged != 1 {
		t.Fatalf("erase-pending replicas: %d", flagged)
	}
	r.want(r.do("GET", "/b/a/x", nil), 404) // the other replicas answer first
	r.n.erasePass(context.Background())
	if p := pendingErasures(t, r); p != 1 {
		t.Fatalf("still failing, pending: %d", p)
	}
	if r.n.cnt.eraseFailures.Load() == 0 {
		t.Fatal("failure not counted")
	}
	wf.on[2].Store(false)
	r.n.erasePass(context.Background())
	if p := pendingErasures(t, r); p != 0 {
		t.Fatalf("pending after catch-up: %d", p)
	}
	if got := liveRecords(t, r.disks(), "a", "x"); got != 0 {
		t.Fatalf("live after catch-up: %d", got)
	}
}

func eraseShard(t *testing.T, r *rig, bucket, name string) int {
	t.Helper()
	i, err := shardIndexOf(r, bucket, name)
	if err != nil {
		t.Fatal(err)
	}
	return i
}

// A half-applied erasure (the newest record erased, an older one not yet)
// reads as 404, never as the older version.
func TestHalfAppliedEraseNeverShowsOlderVersion(t *testing.T) {
	r := newRig(t, 3)
	r.want(r.put("/b/a/x", []byte("old")), 201)
	r.want(r.put("/b/a/x", []byte("new")), 201)
	r.restart()
	// Erase only the newest record, on every disk, by hand.
	vols, _ := r.cat.ListShardVolumes(context.Background(), "a", eraseShard(t, r, "a", "x"))
	if len(vols) != 1 {
		t.Fatalf("volumes: %d", len(vols))
	}
	for _, d := range r.n.disks {
		f, _ := d.fs.OpenFile(volume.Path("a", uint64(vols[0].ID)), disk.Write)
		var newest volume.Rec
		_, err := volume.Scan(f, func(rec volume.Rec) error {
			if string(rec.Name) == "x" {
				newest = rec
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := volume.Erase(f, []volume.EraseItem{{Loc: newest.Locator, Name: "x"}}); err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	// The index written at the seal lists the newest version of the name: it
	// is erased, so the lookup says erased and no older version stands in.
	r.restart()
	r.want(r.do("GET", "/b/a/x", nil), 404)
	if got := liveRecords(t, r.disks(), "a", "x"); got != 3 {
		t.Fatalf("live: %d", got)
	}
}

// Erasure across nodes: the replicas are on other nodes, reached through the
// replica verbs; a replica host that was down catches up through its own
// erase pass.
func TestEraseAcrossNodesAndCatchUp(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(2, "PUT", "/b/bk/x", []byte("v1")); code != 201 {
		t.Fatalf("put: %d", code)
	}
	if code, _ := c.do(2, "PUT", "/b/bk/x", []byte("v2")); code != 201 {
		t.Fatalf("put: %d", code)
	}
	if code, _ := c.do(2, "PUT", "/b/bk/y", []byte("keep")); code != 201 {
		t.Fatalf("put: %d", code)
	}
	live := func(name string) int {
		n := 0
		for _, fss := range c.fss {
			n += liveRecords(t, fss, "bk", name)
		}
		return n
	}
	if live("x") != 6 {
		t.Fatalf("live before: %d", live("x"))
	}
	own := c.owner("bk", "x")
	other := (own + 1) % 3
	c.stop(other) // a replica host is down during the erase
	if code, _ := c.do(own, "DELETE", "/b/bk/x", nil); code != 202 {
		t.Fatalf("delete: %d", code)
	}
	if got := live("x"); got != 2 {
		t.Fatalf("the down host's replica (two records) should be left: %d", got)
	}
	if code, _ := c.do(own, "GET", "/b/bk/x", nil); code != 404 {
		t.Fatalf("get: %d", code)
	}
	c.start(other)
	eventually(t, "the restarted host to apply the erasure", func() bool {
		c.tickAll(c.nodes[own].cfg.LeaseTTL / 3)
		return live("x") == 0
	})
	for i := range 3 {
		if code, _ := c.do(i, "GET", "/b/bk/x", nil); code != 404 {
			t.Fatalf("get via %d: %d", i, code)
		}
		if code, body := c.do(i, "GET", "/b/bk/y", nil); code != 200 || string(body) != "keep" {
			t.Fatalf("other name via %d: %d %q", i, code, body)
		}
	}
	// A DELETE sent to a node that does not own the shard is forwarded.
	if code, _ := c.do(2, "PUT", "/b/bk/x", []byte("again")); code != 201 {
		t.Fatalf("rewrite: %d", code)
	}
	if code, _ := c.do((c.owner("bk", "x")+1)%3, "DELETE", "/b/bk/x", nil); code != 202 {
		t.Fatalf("forwarded delete: %d", code)
	}
	if code, _ := c.do(0, "GET", "/b/bk/x", nil); code != 404 {
		t.Fatalf("get after forwarded delete: %d", code)
	}
}

// An identical PUT right after a DELETE must not dedup against a copy that is
// about to be erased: it stores a new version (201), which survives the erase.
func TestPutDoesNotDedupAgainstAnErasePendingCopy(t *testing.T) {
	var wf writeFault
	r := newRigWith(t, 3, Config{}, wf.wrap)
	r.want(r.put("/b/a/x", []byte("v")), 201)
	r.restart() // sealed
	files, _ := r.fs[0].ReadDir("a")
	for _, f := range files {
		if strings.HasSuffix(f, ".vol") {
			wf.only.Store(&f) // the sealed volume: new volumes can still be written
		}
	}
	for i := range wf.on {
		wf.on[i].Store(true) // no replica can apply the erasure yet
	}
	r.want(r.do("DELETE", "/b/a/x", nil), 202)
	if got := liveRecords(t, r.disks(), "a", "x"); got != 3 {
		t.Fatalf("nothing should be erased yet: %d", got)
	}
	r.want(r.put("/b/a/x", []byte("v")), 201) // not 200
	for i := range wf.on {
		wf.on[i].Store(false)
	}
	r.n.erasePass(context.Background())
	if g := r.do("GET", "/b/a/x", nil); g.code != 200 || string(g.body) != "v" {
		t.Fatalf("the rewritten version was lost: %d %q", g.code, g.body)
	}
}

// A replica with an invalid record scans only up to it. The erasure's search
// for versions must not take that for the whole volume.
func TestEraseSearchesPastADamagedReplica(t *testing.T) {
	r := newRigWith(t, 3, Config{DefaultShards: 1}, nil)
	r.want(r.put("/b/a/y", []byte("other")), 201)
	r.want(r.put("/b/a/x", []byte("secret")), 201)
	r.restart() // sealed, indexes written
	vols, err := r.cat.ListShardVolumes(context.Background(), "a", 0)
	if err != nil || len(vols) != 1 {
		t.Fatalf("volumes: %d %v", len(vols), err)
	}
	path := volume.Path("a", uint64(vols[0].ID))
	var x, y volume.Rec
	first := r.n.local(vols[0].Replicas[0].Disk) // the replica asked first
	f, err := first.fs.OpenFile(path, disk.Write)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := volume.Scan(f, func(rec volume.Rec) error {
		switch string(rec.Name) {
		case "x":
			x = rec
		case "y":
			y = rec
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// One flipped byte in the earlier record's name.
	b := make([]byte, 64)
	if _, err := f.ReadAt(b, y.Off); err != nil {
		t.Fatal(err)
	}
	b[40] ^= 0xff
	if _, err := f.WriteAt(b, y.Off); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	f.Close()

	r.want(r.do("DELETE", "/b/a/x", nil), 202)
	for i, d := range r.n.disks {
		f, err := d.fs.OpenFile(path, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := volume.ReadHead(f, x.Locator, "x"); !errors.Is(err, volume.ErrErased) {
			t.Errorf("disk %d: the record is not erased after a 202: %v", i, err)
		}
		f.Close()
	}
}

// On a failed replica an erasure counts as applied only when the record is
// zeroed or was provably never there (docs/tools.md §3.1).
func TestEraseOnADamagedFailedReplica(t *testing.T) {
	headLen := int64(format.RecordHeaderLen + 1 + 32 + 4) // names x, y; no metadata
	for _, tc := range []struct {
		name    string
		damage  func(x, y volume.Rec) int64 // offset of the byte to flip
		pending int
	}{
		{"earlier record body", func(_, y volume.Rec) int64 { return y.Off + headLen }, 0},
		{"torn erase head", func(x, _ volume.Rec) int64 { return x.Off + format.RecordHeaderLen }, 0},
		{"record header", func(x, _ volume.Rec) int64 { return x.Off }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			r := newRigWith(t, 3, Config{DefaultShards: 1}, nil)
			r.want(r.put("/b/a/y", []byte("other")), 201)
			r.want(r.put("/b/a/x", []byte("secret-payload")), 201)
			r.restart()
			vols, err := r.cat.ListShardVolumes(ctx, "a", 0)
			if err != nil || len(vols) != 1 {
				t.Fatalf("volumes: %d %v", len(vols), err)
			}
			id, bad := vols[0].ID, vols[0].Replicas[2].Disk
			path := volume.Path("a", uint64(id))
			d := r.n.local(bad)
			f, err := d.fs.OpenFile(path, disk.Write)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			var x, y volume.Rec
			if _, err := volume.Scan(f, func(rec volume.Rec) error {
				switch string(rec.Name) {
				case "x":
					x = rec
				case "y":
					y = rec
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			off := tc.damage(x, y)
			b := []byte{0}
			if _, err := f.ReadAt(b, off); err != nil {
				t.Fatal(err)
			}
			b[0] ^= 0xff
			if _, err := f.WriteAt(b, off); err != nil {
				t.Fatal(err)
			}
			// A replica that failed never got an index.
			if err := d.fs.Remove(volume.IdxPath("a", uint64(id))); err != nil {
				t.Fatal(err)
			}
			if err := r.cat.SetReplicaState(ctx, id, bad, catalogue.ReplicaFailed); err != nil {
				t.Fatal(err)
			}

			r.want(r.do("DELETE", "/b/a/x", nil), 202)
			r.n.erasePass(ctx)
			if p := pendingErasures(t, r); p != tc.pending {
				t.Fatalf("pending: %d, want %d", p, tc.pending)
			}
			data := make([]byte, x.Len)
			if _, err := f.ReadAt(data, x.Off); err != nil {
				t.Fatal(err)
			}
			if left := bytes.Contains(data, []byte("secret-payload")); left != (tc.pending > 0) {
				t.Fatalf("payload left on the failed replica: %v", left)
			}
		})
	}
}
