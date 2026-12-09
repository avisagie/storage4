package node

import (
	"context"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/disk"
)

// gcRig is a one-node rig with three disks and short GC settings.
func gcRig(t *testing.T, retention time.Duration) *rig {
	t.Helper()
	return newRigWith(t, 3, Config{GCEvery: time.Minute, TrashRetention: retention, DefaultShards: 1}, nil)
}

// gcTicks runs maintenance ticks until pred holds (the clock advances by
// the tick period each time).
func (r *rig) gcTicks(t *testing.T, what string, pred func() bool) {
	t.Helper()
	for range 400 {
		if pred() {
			return
		}
		r.ticks(t, 1)
	}
	if !pred() {
		t.Fatalf("timed out waiting for %s", what)
	}
}

func exists(fsys disk.FS, name string) bool {
	_, err := fsys.Stat(name)
	return err == nil
}

// trashEntries lists .trash on fsys.
func trashEntries(fsys disk.FS) []string {
	ents, err := fsys.ReadDir(".trash")
	if err != nil {
		return nil
	}
	return ents
}

func (r *rig) deleteBucket(t *testing.T, bucket string) {
	t.Helper()
	if res := r.do("DELETE", "/b/"+bucket, nil); res.code != http.StatusAccepted {
		t.Fatalf("DELETE %s: %d", bucket, res.code)
	}
}

// filesOn counts the files under dir of every disk that has it.
func (r *rig) hasDirOnDisks(dir string) int {
	n := 0
	for _, m := range r.fs {
		if exists(m, dir) {
			n++
		}
	}
	return n
}

func TestGCMovesDeletedBucketToTrashAndPurgesAfterRetention(t *testing.T) {
	r := gcRig(t, time.Hour)
	r.want(r.put("/b/gone/a", []byte("x")), 201)
	r.want(r.put("/b/keep/a", []byte("y")), 201)
	if r.hasDirOnDisks("gone") != 3 || r.hasDirOnDisks("keep") != 3 {
		t.Fatalf("setup: gone on %d disks, keep on %d", r.hasDirOnDisks("gone"), r.hasDirOnDisks("keep"))
	}
	r.deleteBucket(t, "gone")
	stamp := ""
	r.gcTicks(t, "the bucket directory to move to the trash", func() bool { return r.hasDirOnDisks("gone") == 0 })
	for i, m := range r.fs {
		ents := trashEntries(m)
		if len(ents) != 1 || !strings.HasPrefix(ents[0], "gone.") {
			t.Fatalf("disk %d trash = %v", i, ents)
		}
		stamp = strings.TrimPrefix(ents[0], "gone.")
		files, _ := m.ReadDir(".trash/" + ents[0])
		if len(files) == 0 {
			t.Fatalf("disk %d: trash entry empty", i)
		}
	}
	// The timestamp in the name is the clock of the pass, ISO 8601 basic UTC.
	at, err := time.Parse("20060102T150405Z", stamp)
	if err != nil || at.After(r.clk.Now()) || r.clk.Now().Sub(at) > time.Hour {
		t.Fatalf("timestamp %q (now %v): %v", stamp, r.clk.Now(), err)
	}
	if r.hasDirOnDisks("keep") != 3 {
		t.Fatal("a live bucket was touched")
	}
	if got := r.n.Metrics().Snapshot().Counters["gc_buckets_trashed"]; got != 3 {
		t.Fatalf("gc_buckets_trashed = %d", got)
	}
	// Before the retention is over nothing is purged.
	r.clk.Advance(30 * time.Minute)
	r.ticks(t, 4)
	for i, m := range r.fs {
		if len(trashEntries(m)) != 1 {
			t.Fatalf("disk %d: purged before the retention: %v", i, trashEntries(m))
		}
	}
	// After it, the entry is gone, the live bucket is not.
	r.clk.Advance(time.Hour)
	r.gcTicks(t, "the purge", func() bool {
		for _, m := range r.fs {
			if len(trashEntries(m)) != 0 {
				return false
			}
		}
		return true
	})
	if r.hasDirOnDisks("keep") != 3 {
		t.Fatal("a live bucket was touched")
	}
	snap := r.n.Metrics().Snapshot()
	if snap.Counters["gc_entries_purged"] != 3 || snap.Counters["gc_bytes_freed"] == 0 {
		t.Fatalf("counters %+v", snap.Counters)
	}
	if snap.Gauges["trash_entries"] != 0 {
		t.Fatalf("trash_entries = %d", snap.Gauges["trash_entries"])
	}
	if code := r.do("GET", "/b/gone/a", nil).code; code != http.StatusGone {
		t.Fatalf("GET after GC: %d, want 410", code)
	}
}

// Invariant: GC deletes only what the catalogue records as deleted. Unknown
// and invalid directories are counted and left alone; the node still runs.
func TestGCNeverTouchesUnknownOrLiveDirectories(t *testing.T) {
	r := gcRig(t, -1) // purge at once: nothing may be moved that should not
	r.want(r.put("/b/live/a", []byte("x")), 201)
	m := r.fs[0]
	for _, d := range []string{"ghost", "Not A Bucket", "-dash"} {
		if err := m.MkdirAll(d); err != nil {
			t.Fatal(err)
		}
		if err := disk.WriteFileAtomic(m, d+"/0000000000000001.vol", []byte("data")); err != nil {
			t.Fatal(err)
		}
	}
	before := snapshotFiles(m)
	r.gcTicks(t, "a pass to count the unknowns", func() bool {
		return r.n.Metrics().Snapshot().Gauges["unknown_buckets"] == 3
	})
	r.ticks(t, 8)
	after := snapshotFiles(m)
	for f, sz := range before {
		if after[f] != sz {
			t.Fatalf("%s changed: %d -> %d", f, sz, after[f])
		}
	}
	if len(trashEntries(m)) != 0 {
		t.Fatalf("something was trashed: %v", trashEntries(m))
	}
	if !r.alarmActive(AlarmUnknownVolumes) {
		t.Fatal("no unknown-volumes alarm")
	}
	if r.do("GET", "/b/live/a", nil).code != 200 {
		t.Fatal("node does not serve")
	}
}

func snapshotFiles(m *disk.Mem) map[string]int64 {
	out := map[string]int64{}
	var walk func(dir string)
	walk = func(dir string) {
		ents, _ := m.ReadDir(dir)
		for _, e := range ents {
			p := e
			if dir != "." {
				p = dir + "/" + e
			}
			info, err := m.Stat(p)
			if err != nil {
				continue
			}
			if info.IsDir {
				walk(p)
			} else {
				out[p] = info.Size
			}
		}
	}
	walk(".")
	return out
}

// A trash entry whose bucket is no longer deleted (an operator restored it)
// is never purged; the alarm says so. Unparsable names are left alone too.
func TestGCLeavesRestoredAndForeignTrashEntriesAlone(t *testing.T) {
	r := gcRig(t, -1)
	r.want(r.put("/b/back/a", []byte("x")), 201)
	m := r.fs[0]
	for _, d := range []string{".trash/back.20200101T000000Z", ".trash/nobody.20200101T000000Z", ".trash/garbage", ".trash/back.notatime"} {
		if err := m.MkdirAll(d); err != nil {
			t.Fatal(err)
		}
		if err := disk.WriteFileAtomic(m, d+"/0000000000000001.vol", []byte("data")); err != nil {
			t.Fatal(err)
		}
	}
	before := snapshotFiles(m)
	r.gcTicks(t, "the restored alarm", func() bool { return r.alarmActive(AlarmTrashRestored) })
	r.ticks(t, 8)
	after := snapshotFiles(m)
	if len(after) != len(before) {
		t.Fatalf("files changed: %v -> %v", before, after)
	}
	if got := r.n.Metrics().Snapshot().Gauges["trash_restored"]; got != 2 {
		t.Fatalf("trash_restored = %d, want 2 (back and nobody)", got)
	}
}

// A node that was down (or a disk that was offline) when the bucket was
// deleted catches up at its first pass.
func TestGCCatchesUpAfterOfflineDelete(t *testing.T) {
	r := gcRig(t, time.Hour)
	r.want(r.put("/b/gone/a", []byte("x")), 201)
	r.stop()
	if err := r.cat.DeleteBucket(context.Background(), "gone"); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.gcTicks(t, "the first passes to trash the directory", func() bool { return r.hasDirOnDisks("gone") == 0 })
	for i, m := range r.fs {
		if e := trashEntries(m); len(e) != 1 {
			t.Fatalf("disk %d trash %v", i, e)
		}
	}
}

// The move is durable once the pass is over: a crash then finds it done.
func TestGCMoveSurvivesCrash(t *testing.T) {
	r := gcRig(t, time.Hour)
	r.want(r.put("/b/gone/a", []byte("x")), 201)
	r.deleteBucket(t, "gone")
	r.gcTicks(t, "the move", func() bool { return r.hasDirOnDisks("gone") == 0 })
	r.stop()
	for seed, m := range r.fs {
		m.Crash(rand.New(rand.NewPCG(uint64(seed), 1)), disk.CrashDropAll)
		if exists(m, "gone") || len(trashEntries(m)) != 1 {
			t.Fatalf("disk %d after a crash: gone=%v trash=%v", seed, exists(m, "gone"), trashEntries(m))
		}
		files, _ := m.ReadDir(".trash/" + trashEntries(m)[0])
		if len(files) == 0 {
			t.Fatalf("disk %d: trash entry lost its files in the crash", seed)
		}
	}
}

// A node that still has the bucket's volume open (it has not heard of the
// delete: only the catalogue was told) abandons it and moves the directory.
func TestGCAbandonsOpenVolumeOfDeletedBucket(t *testing.T) {
	r := gcRig(t, time.Hour)
	r.want(r.put("/b/gone/a", []byte("x")), 201)
	if r.n.Metrics().Snapshot().Gauges["open_volumes"] != 1 {
		t.Fatal("setup: want one open volume")
	}
	if err := r.cat.DeleteBucket(context.Background(), "gone"); err != nil {
		t.Fatal(err)
	}
	r.gcTicks(t, "the move", func() bool { return r.hasDirOnDisks("gone") == 0 })
	if got := r.n.Metrics().Snapshot().Gauges["open_volumes"]; got != 0 {
		t.Fatalf("open_volumes = %d after the abandon", got)
	}
}

// With GCDisabled nothing is moved.
func TestGCDisabled(t *testing.T) {
	r := newRigWith(t, 3, Config{GCDisabled: true, GCEvery: time.Minute, DefaultShards: 1}, nil)
	r.want(r.put("/b/gone/a", []byte("x")), 201)
	r.deleteBucket(t, "gone")
	r.ticks(t, 12)
	if r.hasDirOnDisks("gone") != 3 {
		t.Fatal("moved with GC disabled")
	}
}

// Disks the catalogue calls gone are not touched.
func TestGCSkipsGoneDisks(t *testing.T) {
	r := gcRig(t, time.Hour)
	r.want(r.put("/b/gone/a", []byte("x")), 201)
	r.deleteBucket(t, "gone")
	ctx := context.Background()
	disks, err := r.cat.Disks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(disks, func(a, b catalogue.Disk) int { return strings.Compare(a.ID.String(), b.ID.String()) })
	if err := r.cat.SetDiskState(ctx, disks[0].ID, catalogue.DiskGone); err != nil {
		t.Fatal(err)
	}
	r.gcTicks(t, "two disks moved", func() bool { return r.hasDirOnDisks("gone") == 1 })
	r.ticks(t, 6)
	if r.hasDirOnDisks("gone") != 1 {
		t.Fatalf("directory on %d disks, want 1 (the gone disk)", r.hasDirOnDisks("gone"))
	}
}
