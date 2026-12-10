package place

import (
	"math/rand/v2"
	"testing"
	"time"

	"storage4/catalogue"
)

func rndFrom(seed uint64) func() uint32 {
	return rand.New(rand.NewPCG(seed, seed)).Uint32
}

// choose places k replicas of a new volume.
func choose(cands []Disk, k, minNodes int, vol uint64, rnd func() uint32) ([]Disk, bool, bool) {
	return Choose(Request{Candidates: cands, Want: k, MinNodes: minNodes, Volume: vol}, rnd)
}

func pd(node, disk int, fill float64) Disk {
	return Disk{ID: catalogue.DiskID{byte(node), byte(disk)}, Node: catalogue.NodeID(node), Fill: fill}
}

func nodesOf(ds []Disk) map[catalogue.NodeID]int {
	m := map[catalogue.NodeID]int{}
	for _, d := range ds {
		m[d.Node]++
	}
	return m
}

func TestPlaceThreeNodesWhenPossible(t *testing.T) {
	var cands []Disk
	for n := 1; n <= 5; n++ {
		for d := 1; d <= 4; d++ {
			cands = append(cands, pd(n, d, 0.1))
		}
	}
	for s := range 200 {
		got, degraded, ok := choose(cands, 3, 1, uint64(s), rndFrom(uint64(s)))
		if !ok || degraded || len(nodesOf(got)) != 3 {
			t.Fatalf("seed %d: %v degraded=%v ok=%v", s, got, degraded, ok)
		}
	}
}

func TestPlacePrefersEmptierDisks(t *testing.T) {
	// Three nodes; on each, one nearly empty and one fuller disk.
	var cands []Disk
	for n := 1; n <= 3; n++ {
		cands = append(cands, pd(n, 1, 0.05), pd(n, 2, 0.7))
	}
	empty := 0
	for s := range 300 {
		got, _, ok := choose(cands, 3, 1, uint64(s), rndFrom(uint64(s)))
		if !ok {
			t.Fatal("no placement")
		}
		for _, d := range got {
			if d.Fill < 0.5 {
				empty++
			}
		}
	}
	// Two samples from all disks of unused nodes: a blind choice would pick
	// the emptier half 50% of the time; two choices should do clearly better
	// (expected about 75% on average over the three replicas).
	if empty < 650 {
		t.Fatalf("emptier disks chosen only %d of 900 times", empty)
	}
}

func TestPlaceFallbackAndMinimum(t *testing.T) {
	two := []Disk{pd(1, 1, 0), pd(1, 2, 0), pd(2, 1, 0), pd(2, 2, 0)}
	got, degraded, ok := choose(two, 3, 1, 7, rndFrom(7))
	if !ok || !degraded || len(nodesOf(got)) != 2 || len(got) != 3 {
		t.Fatalf("two nodes: %v degraded=%v ok=%v", got, degraded, ok)
	}
	one := []Disk{pd(1, 1, 0), pd(1, 2, 0), pd(1, 3, 0)}
	if got, degraded, ok := choose(one, 3, 1, 7, rndFrom(7)); !ok || !degraded || len(nodesOf(got)) != 1 {
		t.Fatalf("one node: %v degraded=%v ok=%v", got, degraded, ok)
	}
	if _, _, ok := choose(one, 3, 2, 7, rndFrom(7)); ok {
		t.Fatal("MinReplicaNodes=2 must refuse a single-node placement")
	}
	if _, _, ok := choose(two[:2], 3, 1, 7, rndFrom(7)); ok {
		t.Fatal("fewer than three disks must fail")
	}
}

func TestPlaceIgnoresCandidateOrder(t *testing.T) {
	var cands []Disk
	for n := 1; n <= 4; n++ {
		for d := 1; d <= 3; d++ {
			cands = append(cands, pd(n, d, float64(n*d)/20))
		}
	}
	rev := make([]Disk, len(cands))
	for i := range cands {
		rev[len(cands)-1-i] = cands[i]
	}
	for s := range 50 {
		a, _, _ := choose(cands, 3, 1, uint64(s), rndFrom(uint64(s)))
		b, _, _ := choose(rev, 3, 1, uint64(s), rndFrom(uint64(s)))
		for i := range a {
			if a[i].ID != b[i].ID {
				t.Fatalf("seed %d: order changed the placement", s)
			}
		}
	}
}

func TestEligibleDisks(t *testing.T) {
	disks := []catalogue.Disk{
		{ID: catalogue.DiskID{1}, Node: 1, State: catalogue.DiskActive, CapacityBytes: 100, UsedBytes: 10},
		{ID: catalogue.DiskID{2}, Node: 1, State: catalogue.DiskActive, CapacityBytes: 100, UsedBytes: 90}, // over the cutoff
		{ID: catalogue.DiskID{3}, Node: 1, State: catalogue.DiskReadOnly},
		{ID: catalogue.DiskID{4}, Node: 2, State: catalogue.DiskActive}, // node not live
		{ID: catalogue.DiskID{5}, Node: 1, State: catalogue.DiskActive}, // never reported: fill 0
		{ID: catalogue.DiskID{6}, Node: 1, State: catalogue.DiskActive}, // suspect
	}
	live := []catalogue.NodeInfo{{ID: 1}}
	got := Eligible(disks, live, 0.85, func(id catalogue.DiskID) bool { return id == catalogue.DiskID{6} })
	if len(got) != 2 || got[0].ID != (catalogue.DiskID{1}) || got[1].ID != (catalogue.DiskID{5}) || got[0].Fill != 0.1 {
		t.Fatalf("eligible: %+v", got)
	}
}

// A disk its node left out of the last heartbeat takes nothing new.
func TestEligibleOnlyServedDisks(t *testing.T) {
	beat := time.Unix(1000, 0)
	active := func(id byte, seen time.Time) catalogue.Disk {
		return catalogue.Disk{ID: catalogue.DiskID{id}, Node: 1, State: catalogue.DiskActive, LastSeen: seen}
	}
	disks := []catalogue.Disk{
		active(1, beat),
		active(2, beat.Add(-time.Millisecond)), // left out
		active(3, time.Time{}),                 // registered, never reported
		active(4, beat.Add(time.Second)),       // beat again after the nodes were read
	}
	got := Eligible(disks, []catalogue.NodeInfo{{ID: 1, LastSeen: beat}}, 0.85, nil)
	if len(got) != 2 || got[0].ID != (catalogue.DiskID{1}) || got[1].ID != (catalogue.DiskID{4}) {
		t.Fatalf("eligible: %+v", got)
	}
}

// A repair places the missing replicas around the ones the volume has.
func TestChooseAroundExisting(t *testing.T) {
	var cands []Disk
	for n := 1; n <= 4; n++ {
		cands = append(cands, pd(n, 1, 0.1), pd(n, 2, 0.1))
	}
	existing := []Disk{pd(1, 1, 0), pd(2, 1, 0)}
	for s := range 200 {
		got, degraded, ok := Choose(Request{Candidates: cands, Existing: existing, Want: 1, Volume: uint64(s)}, rndFrom(uint64(s)))
		if !ok || degraded || len(got) != 1 || got[0].Node == 1 || got[0].Node == 2 {
			t.Fatalf("seed %d: %v degraded=%v ok=%v", s, got, degraded, ok)
		}
	}
	// Only the existing nodes have disks left: a shared node, never a held disk.
	got, degraded, ok := Choose(Request{Candidates: cands[:4], Existing: existing, Want: 1}, rndFrom(1))
	if !ok || !degraded || got[0].ID == existing[0].ID || got[0].ID == existing[1].ID {
		t.Fatalf("fallback: %v degraded=%v ok=%v", got, degraded, ok)
	}
	if _, _, ok := Choose(Request{Candidates: cands[:4], Existing: existing, Want: 1, MinNodes: 3}, rndFrom(1)); ok {
		t.Fatal("MinNodes counts the existing replicas' nodes")
	}
}
