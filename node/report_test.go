package node

import (
	"context"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/disk"
)

func gauge(r *rig, name string) int64 { return r.n.Metrics().Snapshot().Gauges[name] }

// A healthy node reports nothing.
func TestReportCleanNodeFindsNothing(t *testing.T) {
	r := newRigWith(t, 3, Config{GCEvery: time.Minute, DefaultShards: 1}, nil)
	r.want(r.put("/b/c/a", []byte("x")), 201)
	r.ticks(t, 12)
	if gauge(r, "unknown_volumes") != 0 || gauge(r, "stray_replicas") != 0 || r.alarmActive(AlarmUnknownVolumes) {
		t.Fatalf("unknown=%d stray=%d alarm=%v", gauge(r, "unknown_volumes"), gauge(r, "stray_replicas"), r.alarmActive(AlarmUnknownVolumes))
	}
}

// A volume file the catalogue has no volume for, and one whose volume has no
// replica on this disk, are counted and left exactly where they are.
func TestReportCountsUnknownVolumeFilesAndTouchesNothing(t *testing.T) {
	r := newRigWith(t, 4, Config{GCEvery: time.Minute, DefaultShards: 1}, nil)
	r.want(r.put("/b/c/a", []byte("x")), 201)
	vols := r.volumes(t)
	if len(vols) != 1 {
		t.Fatalf("setup: %d volumes", len(vols))
	}
	on := map[catalogue.DiskID]bool{}
	for _, rp := range vols[0].Replicas {
		on[rp.Disk] = true
	}
	var spare *disk.Mem
	for i, m := range r.fs {
		id := catalogue.DiskID(disk.Identity{DiskID: [16]byte{byte(i + 1)}}.DiskID)
		if !on[id] {
			spare = m
		}
	}
	if spare == nil {
		t.Fatal("setup: every disk holds a replica")
	}
	// 1. no volume at all; 2. a real volume's id on a disk that is no replica.
	if err := disk.WriteFileAtomic(r.fs[0], "c/00000000deadbeef.vol", []byte("leftover")); err != nil {
		t.Fatal(err)
	}
	if err := spare.MkdirAll("c"); err != nil {
		t.Fatal(err)
	}
	if err := disk.WriteFileAtomic(spare, "c/"+hex16(uint64(vols[0].ID))+".vol", []byte("copy")); err != nil {
		t.Fatal(err)
	}
	before := []map[string]int64{snapshotFiles(r.fs[0]), snapshotFiles(spare)}
	r.gcTicks(t, "the report", func() bool { return gauge(r, "unknown_volumes") == 2 })
	if !r.alarmActive(AlarmUnknownVolumes) {
		t.Fatal("no unknown-volumes alarm")
	}
	r.ticks(t, 6)
	for i, m := range []*disk.Mem{r.fs[0], spare} {
		after := snapshotFiles(m)
		for f, sz := range before[i] {
			if i == 0 && f == "c/"+hex16(uint64(vols[0].ID))+".vol" {
				continue // the live volume itself may grow
			}
			if after[f] != sz {
				t.Fatalf("disk %d: %s changed", i, f)
			}
		}
	}
}

func hex16(v uint64) string {
	const h = "0123456789abcdef"
	b := make([]byte, 16)
	for i := 15; i >= 0; i-- {
		b[i] = h[v&15]
		v >>= 4
	}
	return string(b)
}

// A replica the catalogue calls lost whose file is still there is a stray;
// the report only counts it.
func TestReportCountsStrayReplicas(t *testing.T) {
	r := newRigWith(t, 3, Config{GCEvery: time.Minute, DefaultShards: 1}, nil)
	r.want(r.put("/b/c/a", []byte("x")), 201)
	v := r.volumes(t)[0]
	if err := r.cat.SetReplicaState(context.Background(), v.ID, v.Replicas[0].Disk, catalogue.ReplicaLost); err != nil {
		t.Fatal(err)
	}
	r.gcTicks(t, "the stray to be counted", func() bool { return gauge(r, "stray_replicas") == 1 })
	if gauge(r, "unknown_volumes") != 0 {
		t.Fatal("a stray replica was counted as unknown")
	}
}

// The report also runs with GC switched off, and never counts a deleted
// bucket's files (GC's business).
func TestReportRunsWithGCDisabledAndIgnoresDeletedBuckets(t *testing.T) {
	r := newRigWith(t, 3, Config{GCDisabled: true, GCEvery: time.Minute, DefaultShards: 1}, nil)
	r.want(r.put("/b/c/a", []byte("x")), 201)
	r.want(r.put("/b/gone/a", []byte("x")), 201)
	r.deleteBucket(t, "gone")
	if err := disk.WriteFileAtomic(r.fs[0], "c/00000000deadbeef.vol", []byte("leftover")); err != nil {
		t.Fatal(err)
	}
	r.gcTicks(t, "the report", func() bool { return gauge(r, "unknown_volumes") == 1 })
	if r.hasDirOnDisks("gone") != 3 {
		t.Fatal("GC ran although disabled")
	}
}

// A sealed volume short of good replicas raises under-replicated, and a new
// copy on another disk clears it, although the failed one stays listed.
func TestReportUnderReplicated(t *testing.T) {
	r := newRigWith(t, 4, Config{GCEvery: time.Minute, DefaultShards: 1}, nil)
	r.want(r.put("/b/c/a", []byte("x")), 201)
	r.ticks(t, 12)
	if gauge(r, "under_replicated") != 0 || r.alarmActive(AlarmUnderReplicated) {
		t.Fatal("alarm for an open volume with all replicas")
	}
	r.stop() // seals
	r.start()
	ctx := context.Background()
	v := r.volumes(t)[0]
	on := map[catalogue.DiskID]bool{}
	for _, rp := range v.Replicas {
		on[rp.Disk] = true
	}
	all, err := r.cat.Disks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var spare catalogue.DiskID
	for _, d := range all {
		if !on[d.ID] {
			spare = d.ID
		}
	}
	if err := r.cat.SetReplicaState(ctx, v.ID, v.Replicas[0].Disk, catalogue.ReplicaFailed); err != nil {
		t.Fatal(err)
	}
	r.gcTicks(t, "the alarm", func() bool { return r.alarmActive(AlarmUnderReplicated) })
	if got := gauge(r, "under_replicated"); got != 1 {
		t.Fatalf("gauge %d, want the volume counted once", got)
	}
	if err := r.cat.AddReplica(ctx, v.ID, spare); err != nil {
		t.Fatal(err)
	}
	r.gcTicks(t, "the alarm to clear", func() bool { return !r.alarmActive(AlarmUnderReplicated) })
	// A gone disk's replica does not count as good, whatever its state says.
	if err := r.cat.SetDiskState(ctx, v.Replicas[1].Disk, catalogue.DiskGone); err != nil {
		t.Fatal(err)
	}
	r.gcTicks(t, "the alarm for a gone disk", func() bool { return r.alarmActive(AlarmUnderReplicated) })
}
