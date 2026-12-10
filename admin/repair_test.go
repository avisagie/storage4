package admin_test

import (
	"context"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"storage4/admin"
	"storage4/catalogue"
	"storage4/catalogue/mem"
	"storage4/clock"
	"storage4/scan"
)

type env struct {
	t   *testing.T
	ctx context.Context
	clk *clock.Fake
	cat *mem.Catalogue
}

// disk d of node n.
func did(n, d int) catalogue.DiskID { return catalogue.DiskID{byte(n), byte(d)} }

// newEnv is a cluster of live nodes with two disks each and sealed volumes on
// the first disk of nodes 1, 2 and 3.
func newEnv(t *testing.T, nodes, volumes int) (*env, []catalogue.VolumeID) {
	t.Helper()
	e := &env{t: t, ctx: context.Background(), clk: clock.NewFake(time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC))}
	e.cat = mem.New(e.clk, catalogue.Meta{ClusterName: "t", SchemaVersion: 1, MinCompat: 1, Incarnation: 1}, catalogue.Options{})
	for n := 1; n <= nodes; n++ {
		id, err := e.cat.AssignNodeID(e.ctx, string(rune('a'+n)))
		e.must(err)
		beats := []catalogue.DiskBeat{{ID: did(n, 1)}, {ID: did(n, 2)}}
		for _, b := range beats {
			e.must(e.cat.RegisterDisk(e.ctx, b.ID, id))
		}
		_, err = e.cat.Heartbeat(e.ctx, catalogue.NodeBeat{ID: id, Instance: [16]byte{byte(n)}, Version: "v", Compat: 1}, beats)
		e.must(err)
	}
	_, _, err := e.cat.CreateBucket(e.ctx, "b", 1)
	e.must(err)
	l, err := e.cat.AcquireShard(e.ctx, "b", 0, 1, time.Hour)
	e.must(err)
	var ids []catalogue.VolumeID
	for i := range volumes {
		v, err := e.cat.OpenVolume(e.ctx, l, catalogue.OpenParams{
			ID: catalogue.VolumeID(1<<48 | uint64(i+1)), Disks: []catalogue.DiskID{did(1, 1), did(2, 1), did(3, 1)}, FormatMajor: 1})
		e.must(err)
		ep, err := e.cat.BeginSeal(e.ctx, l, v.ID)
		e.must(err)
		e.must(e.cat.FinishSeal(e.ctx, l, v.ID, ep, 1000, 1))
		ids = append(ids, v.ID)
	}
	return e, ids
}

func (e *env) must(err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) plan(apply bool, findings ...scan.Finding) []admin.VolumeRepair {
	e.t.Helper()
	p, err := admin.PlanRepair(e.ctx, e.cat, admin.RepairOptions{
		Apply: apply, Rand: rand.New(rand.NewPCG(1, 2)).Uint32,
		Reports: []*scan.Report{{Findings: findings}},
	})
	e.must(err)
	return p.Volumes
}

func (e *env) state(v catalogue.VolumeID, d catalogue.DiskID) catalogue.ReplicaState {
	e.t.Helper()
	g, err := e.cat.GetVolume(e.ctx, v)
	e.must(err)
	for _, r := range g.Replicas {
		if r.Disk == d {
			return r.State
		}
	}
	return ""
}

func (e *env) targets(d catalogue.DiskID) int {
	e.t.Helper()
	vs, err := e.cat.PendingRepairs(e.ctx, d)
	e.must(err)
	return len(vs)
}

func finding(k scan.Kind, d catalogue.DiskID, v catalogue.VolumeID) scan.Finding {
	return scan.Finding{Kind: k, Disk: d, Bucket: "b", Volume: uint64(v)}
}

func TestPlanHealthyClusterDoesNothing(t *testing.T) {
	e, _ := newEnv(t, 4, 3)
	if p := e.plan(true); len(p) != 0 {
		t.Fatalf("%+v", p)
	}
}

func TestPlanGoneDisk(t *testing.T) {
	e, vols := newEnv(t, 6, 30)
	e.must(e.cat.SetDiskState(e.ctx, did(1, 1), catalogue.DiskGone))
	dry := e.plan(false)
	if len(dry) != 30 || e.state(vols[0], did(1, 1)) != catalogue.ReplicaOK {
		t.Fatalf("a dry run changes nothing: %d volumes", len(dry))
	}
	got := e.plan(true)
	if len(got) != 30 {
		t.Fatalf("%d volumes", len(got))
	}
	perNode := map[byte]int{}
	for _, r := range got {
		if len(r.Lose) != 1 || len(r.Add) != 1 || r.Problem != "" {
			t.Fatalf("%+v", r)
		}
		// Onto a node that holds no replica of the volume.
		if n := r.Add[0][0]; n == 2 || n == 3 {
			t.Fatalf("target on a node with a replica: %+v", r)
		}
		perNode[r.Add[0][0]]++
	}
	// Pending targets count as load, so the work spreads over the free nodes.
	for n := byte(4); n <= 6; n++ {
		if perNode[n] < 4 {
			t.Fatalf("targets per node: %v", perNode)
		}
	}
	// Planning again adds nothing: the targets count as replicas to come.
	if again := e.plan(true); len(again) != 0 {
		t.Fatalf("%+v", again)
	}
}

func TestPlanFromReports(t *testing.T) {
	e, vols := newEnv(t, 4, 3)
	got := e.plan(true,
		finding(scan.KindMissingFile, did(1, 1), vols[0]),
		finding(scan.KindNotSealed, did(2, 1), vols[1]),
		finding(scan.KindIdxStale, did(3, 1), vols[2]), // not a reason to replace a replica
		finding(scan.KindUnknownVolume, did(3, 1), vols[2]),
	)
	if len(got) != 2 || e.state(vols[0], did(1, 1)) != catalogue.ReplicaLost || e.state(vols[1], did(2, 1)) != catalogue.ReplicaFailed ||
		e.state(vols[2], did(3, 1)) != catalogue.ReplicaOK {
		t.Fatalf("%+v", got)
	}
}

func TestPlanNeverMarksTheLastReplicas(t *testing.T) {
	e, vols := newEnv(t, 4, 1)
	v := vols[0]
	got := e.plan(true, finding(scan.KindNotSealed, did(1, 1), v), finding(scan.KindMissingFile, did(2, 1), v),
		finding(scan.KindBadHeader, did(3, 1), v))
	if len(got) != 1 || got[0].Problem == "" || len(got[0].Add)+len(got[0].Fail)+len(got[0].Lose) != 0 {
		t.Fatalf("%+v", got)
	}
	for n := 1; n <= 3; n++ {
		if e.state(v, did(n, 1)) != catalogue.ReplicaOK {
			t.Fatal("marked")
		}
	}
}

// Which of two differing replicas is wrong cannot be told from the finding.
func TestPlanDoesNotGuessBetweenDifferingReplicas(t *testing.T) {
	e, vols := newEnv(t, 4, 1)
	got := e.plan(true, finding(scan.KindReplicaDiffer, did(2, 1), vols[0]))
	if len(got) != 1 || got[0].Problem == "" || len(got[0].Add)+len(got[0].Fail)+len(got[0].Lose) != 0 {
		t.Fatalf("%+v", got)
	}
}

// A target on a disk that went away is replaced by another.
func TestPlanReplacesDeadTarget(t *testing.T) {
	e, vols := newEnv(t, 5, 1)
	e.must(e.cat.SetReplicaState(e.ctx, vols[0], did(1, 1), catalogue.ReplicaLost))
	first := e.plan(true)[0].Add[0]
	e.must(e.cat.SetDiskState(e.ctx, first, catalogue.DiskGone))
	got := e.plan(true)
	if len(got) != 1 || !slices.Equal(got[0].Cancel, []catalogue.DiskID{first}) || len(got[0].Add) != 1 || got[0].Add[0] == first {
		t.Fatalf("%+v", got)
	}
	if e.targets(first) != 0 || e.targets(got[0].Add[0]) != 1 {
		t.Fatal("targets not moved")
	}
}

// A node that stops reporting a disk gets no target there, and a pending one
// moves (docs/tools.md §10).
func TestPlanAvoidsUnservedDisks(t *testing.T) {
	e, vols := newEnv(t, 5, 1)
	e.must(e.cat.SetReplicaState(e.ctx, vols[0], did(1, 1), catalogue.ReplicaLost))
	first := e.plan(true)[0].Add[0]
	// The next beats: every node reports both disks, except the target's node.
	e.clk.Advance(time.Second)
	for n := 1; n <= 5; n++ {
		var beats []catalogue.DiskBeat
		for d := 1; d <= 2; d++ {
			if did(n, d) != first {
				beats = append(beats, catalogue.DiskBeat{ID: did(n, d)})
			}
		}
		_, err := e.cat.Heartbeat(e.ctx, catalogue.NodeBeat{ID: catalogue.NodeID(n), Instance: [16]byte{byte(n)}, Version: "v", Compat: 1}, beats)
		e.must(err)
	}
	got := e.plan(true)
	if len(got) != 1 || !slices.Equal(got[0].Cancel, []catalogue.DiskID{first}) || len(got[0].Add) != 1 || got[0].Add[0] == first {
		t.Fatalf("%+v", got)
	}
	if len(got[0].Lose)+len(got[0].Fail) != 0 {
		t.Fatalf("an unreported disk is not evidence against a replica: %+v", got)
	}
}
