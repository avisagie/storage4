package node

import (
	"bytes"
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/volume"
)

// repairCluster is four nodes with one sealed volume that holds a file larger
// than a copy chunk and a small one.
type repairCluster struct {
	*cluster
	v     catalogue.Volume
	big   []byte
	spare int // the node that holds no replica
}

func newRepairCluster(t *testing.T) *repairCluster {
	t.Helper()
	c := newClusterWith(t, 4, func(cfg *Config) {
		cfg.SweepDisabled = true
		cfg.VolumeIdle = 10 * time.Second
		cfg.DefaultShards = 1
	})
	r := &repairCluster{cluster: c, big: bytes.Repeat([]byte("0123456789abcdef"), (repairChunk+repairChunk/2)/16)}
	for _, put := range []struct {
		path string
		body []byte
	}{{"/b/a/big", r.big}, {"/b/a/small", []byte("small")}} {
		if code, _ := c.do(0, http.MethodPut, put.path, put.body); code != http.StatusCreated {
			t.Fatalf("put %s: %d", put.path, code)
		}
	}
	eventually(t, "the volume to be sealed", func() bool {
		c.ticksAll(t, 1)
		vs, err := c.cat.ListShardVolumes(context.Background(), "a", 0)
		if err != nil || len(vs) != 1 || vs[0].State != catalogue.VolumeSealed {
			return false
		}
		r.v = vs[0]
		return true
	})
	for i := range c.nodes {
		if !slices.ContainsFunc(r.v.Replicas, func(rp catalogue.Replica) bool { return r.nodeOf(rp.Disk) == i }) {
			r.spare = i
		}
	}
	return r
}

func (r *repairCluster) nodeOf(d catalogue.DiskID) int { return int(d[0]) - 1 }

func (r *repairCluster) fsOf(d catalogue.DiskID) disk.FS {
	return r.fss[r.nodeOf(d)][int(d[1])-1]
}

func (r *repairCluster) path() string { return volume.Path("a", uint64(r.v.ID)) }

func (r *repairCluster) file(t *testing.T, d catalogue.DiskID) []byte {
	t.Helper()
	b, err := disk.ReadFile(r.fsOf(d), r.path())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// lose removes the volume from a disk and asks for a replacement on a disk of
// the spare node.
func (r *repairCluster) lose(t *testing.T, i int) (lost, target catalogue.DiskID) {
	t.Helper()
	ctx := context.Background()
	lost = r.v.Replicas[i].Disk
	if err := r.fsOf(lost).Remove(r.path()); err != nil {
		t.Fatal(err)
	}
	if err := r.cat.SetReplicaState(ctx, r.v.ID, lost, catalogue.ReplicaLost); err != nil {
		t.Fatal(err)
	}
	target = r.nodes[r.spare].disks[0].id
	if err := r.cat.AddRepairTarget(ctx, r.v.ID, target); err != nil {
		t.Fatal(err)
	}
	return lost, target
}

func (r *repairCluster) pending(t *testing.T, d catalogue.DiskID) int {
	t.Helper()
	vs, err := r.cat.PendingRepairs(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	return len(vs)
}

// corrupt flips a payload byte of the large record on a disk.
func (r *repairCluster) corrupt(t *testing.T, d catalogue.DiskID) {
	t.Helper()
	f, err := r.fsOf(d).OpenFile(r.path(), disk.Write)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte{0xff}, int64(len(r.big)/2)); err != nil {
		t.Fatal(err)
	}
}

func TestRepairCopiesToAnotherNode(t *testing.T) {
	r := newRepairCluster(t)
	_, target := r.lose(t, 0)
	want := r.file(t, r.v.Replicas[1].Disk)
	eventually(t, "the repair", func() bool { r.ticksAll(t, 1); return r.pending(t, target) == 0 })
	v, err := r.cat.GetVolume(context.Background(), r.v.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(v.Replicas, func(rp catalogue.Replica) bool { return rp.Disk == target && rp.State == catalogue.ReplicaOK }) {
		t.Fatalf("replicas %+v", v.Replicas)
	}
	if got := r.file(t, target); !bytes.Equal(got, want) {
		t.Fatalf("copy differs: %d bytes, source %d", len(got), len(want))
	}
	if _, err := r.fsOf(target).Stat(r.path() + repairSuffix); err == nil {
		t.Fatal("temporary file left behind")
	}
	for _, p := range []string{volume.IdxPath("a", uint64(v.ID)), volume.NidxPath("a", uint64(v.ID))} {
		if _, err := r.fsOf(target).Stat(p); err != nil {
			t.Fatalf("index not built: %v", err)
		}
	}
	if n := r.nodes[r.spare].Metrics().Snapshot().Counters["repairs_done"]; n != 1 {
		t.Fatalf("repairs_done %d", n)
	}
}

// A damaged source is rejected by verification; the next one is used.
func TestRepairSkipsDamagedSource(t *testing.T) {
	r := newRepairCluster(t)
	good := r.file(t, r.v.Replicas[2].Disk)
	r.corrupt(t, r.v.Replicas[1].Disk)
	_, target := r.lose(t, 0)
	eventually(t, "the repair", func() bool { r.ticksAll(t, 1); return r.pending(t, target) == 0 })
	if !bytes.Equal(r.file(t, target), good) {
		t.Fatal("the copy is not of the good replica")
	}
}

// With no good source nothing gets the volume's name, the target stays, and an
// alarm is raised after repeated failure.
func TestRepairWithoutGoodSource(t *testing.T) {
	r := newRepairCluster(t)
	alarms := &RecordingAlarms{}
	r.nodes[r.spare].d.Alarms = alarms
	r.corrupt(t, r.v.Replicas[1].Disk)
	r.corrupt(t, r.v.Replicas[2].Disk)
	_, target := r.lose(t, 0)
	eventually(t, "the alarm", func() bool {
		r.ticksAll(t, 1)
		return slices.Contains(alarms.Active(), AlarmRepairFailed)
	})
	if r.pending(t, target) != 1 {
		t.Fatal("the target must stay")
	}
	for _, p := range []string{r.path(), r.path() + repairSuffix} {
		if _, err := r.fsOf(target).Stat(p); err == nil {
			t.Fatalf("%s must not exist", p)
		}
	}
}

func TestReadFileOnlyServesSealedVolumes(t *testing.T) {
	r := newRepairCluster(t)
	ctx := context.Background()
	if code, _ := r.do(0, http.MethodPut, "/b/a/open", []byte("x")); code != http.StatusCreated {
		t.Fatal("put")
	}
	vs, err := r.cat.ListShardVolumes(ctx, "a", 0)
	if err != nil || vs[0].State != catalogue.VolumeOpen {
		t.Fatalf("%v %+v", err, vs)
	}
	d := vs[0].Replicas[0].Disk
	status, _, err := r.nodes[r.spare].replicaCall(ctx, r.ids[r.nodeOf(d)], "readfile", d, "a", uint64(vs[0].ID),
		map[string]string{hdrOffset: "0", hdrLength: "100"}, nil)
	if err != nil || status != http.StatusConflict {
		t.Fatalf("status %d err %v", status, err)
	}
}

// An erasure still pending on a replica that lost its file, and was replaced
// elsewhere, is done: there is nothing left on that disk. An interrupted copy
// is removed at start.
func TestRepairLostReplicaClearsItsPendingErasure(t *testing.T) {
	r := newRepairCluster(t)
	ctx := context.Background()
	lost, target := r.lose(t, 0)
	// The erasure arrives while the lost replica is still listed ok.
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
	r.ticksAll(t, 3)
	if pending() != 1 {
		t.Fatal("an ok replica without its file must stay pending")
	}
	if err := r.cat.SetReplicaState(ctx, r.v.ID, lost, catalogue.ReplicaLost); err != nil {
		t.Fatal(err)
	}
	eventually(t, "repair and erasure", func() bool { r.ticksAll(t, 1); return pending() == 0 && r.pending(t, target) == 0 })
	if n := liveRecords(t, []disk.FS{r.fsOf(target)}, "a", "small"); n != 0 {
		t.Fatalf("%d live records of the erased name on the new replica", n)
	}
}

func TestStartRemovesInterruptedCopies(t *testing.T) {
	r := newRepairCluster(t)
	d := r.v.Replicas[0].Disk
	i := r.nodeOf(d)
	tmp := r.path() + repairSuffix
	r.stop(i)
	if err := disk.WriteFileAtomic(r.fsOf(d), tmp, []byte("half a copy")); err != nil {
		t.Fatal(err)
	}
	r.start(i)
	if _, err := r.fsOf(d).Stat(tmp); err == nil {
		t.Fatal("leftover still there")
	}
	if _, err := r.fsOf(d).Stat(r.path()); err != nil {
		t.Fatal(err)
	}
}
