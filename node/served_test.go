package node

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/place"
)

// unmount takes the identity file of a disk away, as an empty mount point
// would, and returns what puts it back (docs/tools.md §10).
func unmount(t *testing.T, fsys disk.FS) (remount func()) {
	t.Helper()
	id, err := disk.ReadIdentity(fsys)
	if err != nil {
		t.Fatal(err)
	}
	if err := fsys.Remove(disk.IdentityFile); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := disk.WriteIdentity(fsys, id); err != nil {
			t.Fatal(err)
		}
	}
}

// served reads the catalogue the way placement does.
func served(t *testing.T, c *cluster, id catalogue.DiskID) bool {
	t.Helper()
	live, err := c.cat.LiveNodes(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	disks, err := c.cat.Disks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(place.Eligible(disks, live, 0.85, nil), func(d place.Disk) bool { return d.ID == id })
}

func TestUnreadableDiskIsLeftOutAndComesBack(t *testing.T) {
	c := newCluster(t, 3)
	d := c.nodes[1].disks[0]
	c.ticksAll(t, 1)
	if !served(t, c, d.id) {
		t.Fatal("a healthy disk is not eligible")
	}
	remount := unmount(t, c.fss[1][0])
	eventually(t, "the disk to be left out", func() bool {
		c.ticksAll(t, 1)
		return !served(t, c, d.id) && !d.placeable(c.clk.Now())
	})
	if !slices.Contains(c.alarms[1].Active(), AlarmDiskExcluded) {
		t.Fatalf("alarms %v", c.alarms[1].Active())
	}
	// Writes go on, elsewhere.
	if code, body := c.do(0, http.MethodPut, "/b/a/x", []byte("x")); code != http.StatusCreated {
		t.Fatalf("put: %d %s", code, body)
	}
	if vs, err := c.cat.ListDiskVolumes(context.Background(), d.id); err != nil || len(vs) != 0 {
		t.Fatalf("volumes on the unmounted disk: %v %v", vs, err)
	}
	remount()
	eventually(t, "the disk to come back", func() bool {
		c.ticksAll(t, 1)
		return served(t, c, d.id) && d.placeable(c.clk.Now())
	})
	if slices.Contains(c.alarms[1].Active(), AlarmDiskExcluded) {
		t.Fatalf("alarms %v", c.alarms[1].Active())
	}
}

// hungDisk is a disk whose probe blocks while hang is set.
type hungDisk struct {
	disk.FS
	hang    atomic.Bool
	release chan struct{}
}

func (h *hungDisk) ReadFileUncached(name string) ([]byte, error) {
	if h.hang.Load() {
		<-h.release
	}
	return disk.ReadFile(h.FS, name)
}

// A probe that never returns takes its disk out, not the node: the heartbeats
// go on, and Stop does not wait for it.
func TestHungDiskDoesNotStopTheHeartbeat(t *testing.T) {
	c := newCluster(t, 3)
	c.stop(1)
	h := &hungDisk{FS: c.fss[1][0], release: make(chan struct{})}
	defer close(h.release)
	c.fss[1][0] = h
	c.start(1)
	d := c.nodes[1].disks[0]
	h.hang.Store(true)
	eventually(t, "the disk to be left out", func() bool { c.ticksAll(t, 1); return !served(t, c, d.id) })
	c.ticksAll(t, 6) // well past the node TTL
	live, err := c.cat.LiveNodes(context.Background())
	if err != nil || len(live) != 3 {
		t.Fatalf("live nodes %v %v", live, err)
	}
	if !served(t, c, c.nodes[1].disks[1].id) {
		t.Fatal("the node's other disks are gone too")
	}
	c.stop(1)
}

// No copy is written to a disk without an identity, and an erasure on it is
// not counted as done because its file is out of sight.
func TestUnmountedDiskGetsNoCopyAndKeepsItsErasures(t *testing.T) {
	r := newRepairCluster(t)
	ctx := context.Background()
	lost, target := r.lose(t, 0)
	remountTarget := unmount(t, r.fsOf(target))
	remountLost := unmount(t, r.fsOf(lost))
	// The erasure arrives while the replica is still listed ok.
	if err := r.cat.SetReplicaState(ctx, r.v.ID, lost, catalogue.ReplicaOK); err != nil {
		t.Fatal(err)
	}
	if code, body := r.do(0, http.MethodDelete, "/b/a/small", nil); code != http.StatusAccepted {
		t.Fatalf("erase: %d %s", code, body)
	}
	pending := func() int {
		p, err := r.cat.PendingErasures(ctx, lost, 10)
		if err != nil {
			t.Fatal(err)
		}
		return len(p)
	}
	if err := r.cat.SetReplicaState(ctx, r.v.ID, lost, catalogue.ReplicaLost); err != nil {
		t.Fatal(err)
	}
	r.ticksAll(t, 3)
	if _, err := r.fsOf(target).Stat(r.path()); err == nil || r.pending(t, target) != 1 {
		t.Fatal("a copy was made onto the disk without an identity")
	}
	if pending() != 1 {
		t.Fatalf("erasure pending %d on the unmounted disk, want 1", pending())
	}
	remountTarget()
	remountLost()
	eventually(t, "repair and erasure", func() bool { r.ticksAll(t, 1); return pending() == 0 && r.pending(t, target) == 0 })
}

// A repair that stopped after the copy got its name, and whose target was then
// withdrawn, leaves a file the planner gave up on. Erasures still reach it.
func TestErasureReachesAWithdrawnCopy(t *testing.T) {
	r := newRepairCluster(t)
	ctx := context.Background()
	_, target := r.lose(t, 0)
	// The copy as such a repair leaves it, before any node tick.
	if err := r.fsOf(target).MkdirAll("a"); err != nil {
		t.Fatal(err)
	}
	if err := disk.WriteFileAtomic(r.fsOf(target), r.path(), r.file(t, r.v.Replicas[1].Disk)); err != nil {
		t.Fatal(err)
	}
	if err := r.cat.CancelRepairTarget(ctx, r.v.ID, target); err != nil {
		t.Fatal(err)
	}
	if code, body := r.do(0, http.MethodDelete, "/b/a/small", nil); code != http.StatusAccepted {
		t.Fatalf("erase: %d %s", code, body)
	}
	eventually(t, "the erasure", func() bool {
		r.ticksAll(t, 1)
		return liveRecords(t, []disk.FS{r.fsOf(target)}, "a", "small") == 0
	})
}

// While a copy is in flight nothing is marked erased on its disk: the file may
// not have its name yet.
func TestNoErasureMarkWhileCopying(t *testing.T) {
	r := newRepairCluster(t)
	ctx := context.Background()
	lost := r.v.Replicas[0].Disk
	n := r.nodes[r.nodeOf(lost)]
	if err := r.fsOf(lost).Remove(r.path()); err != nil {
		t.Fatal(err)
	}
	if code, body := r.do(0, http.MethodDelete, "/b/a/small", nil); code != http.StatusAccepted {
		t.Fatalf("erase: %d %s", code, body)
	}
	n.setCopying(repairKey{lost, r.v.ID})
	if err := r.cat.SetReplicaState(ctx, r.v.ID, lost, catalogue.ReplicaFailed); err != nil {
		t.Fatal(err)
	}
	pending := func() int {
		p, err := r.cat.PendingErasures(ctx, lost, 10)
		if err != nil {
			t.Fatal(err)
		}
		return len(p)
	}
	r.ticksAll(t, 3)
	if pending() != 1 {
		t.Fatalf("pending %d while copying, want 1", pending())
	}
	n.setCopying(repairKey{})
	eventually(t, "the mark", func() bool { r.ticksAll(t, 1); return pending() == 0 })
}
