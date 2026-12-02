package node

import (
	"testing"
	"time"

	"storage4/catalogue"
)

func pd(node, disk int, fill float64) placeDisk {
	return placeDisk{ID: catalogue.DiskID{byte(node), byte(disk)}, Node: catalogue.NodeID(node), Fill: fill}
}

func nodesOf(ds []placeDisk) map[catalogue.NodeID]int {
	m := map[catalogue.NodeID]int{}
	for _, d := range ds {
		m[d.Node]++
	}
	return m
}

func TestPlaceThreeNodesWhenPossible(t *testing.T) {
	var cands []placeDisk
	for n := 1; n <= 5; n++ {
		for d := 1; d <= 4; d++ {
			cands = append(cands, pd(n, d, 0.1))
		}
	}
	for s := range 200 {
		got, degraded, ok := placeReplicas(cands, 3, 1, uint64(s), rndFrom(uint64(s)))
		if !ok || degraded || len(nodesOf(got)) != 3 {
			t.Fatalf("seed %d: %v degraded=%v ok=%v", s, got, degraded, ok)
		}
	}
}

func TestPlacePrefersEmptierDisks(t *testing.T) {
	// Three nodes; on each, one nearly empty and one fuller disk.
	var cands []placeDisk
	for n := 1; n <= 3; n++ {
		cands = append(cands, pd(n, 1, 0.05), pd(n, 2, 0.7))
	}
	empty := 0
	for s := range 300 {
		got, _, ok := placeReplicas(cands, 3, 1, uint64(s), rndFrom(uint64(s)))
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
	two := []placeDisk{pd(1, 1, 0), pd(1, 2, 0), pd(2, 1, 0), pd(2, 2, 0)}
	got, degraded, ok := placeReplicas(two, 3, 1, 7, rndFrom(7))
	if !ok || !degraded || len(nodesOf(got)) != 2 || len(got) != 3 {
		t.Fatalf("two nodes: %v degraded=%v ok=%v", got, degraded, ok)
	}
	one := []placeDisk{pd(1, 1, 0), pd(1, 2, 0), pd(1, 3, 0)}
	if got, degraded, ok := placeReplicas(one, 3, 1, 7, rndFrom(7)); !ok || !degraded || len(nodesOf(got)) != 1 {
		t.Fatalf("one node: %v degraded=%v ok=%v", got, degraded, ok)
	}
	if _, _, ok := placeReplicas(one, 3, 2, 7, rndFrom(7)); ok {
		t.Fatal("MinReplicaNodes=2 must refuse a single-node placement")
	}
	if _, _, ok := placeReplicas(two[:2], 3, 1, 7, rndFrom(7)); ok {
		t.Fatal("fewer than three disks must fail")
	}
}

func TestPlaceIgnoresCandidateOrder(t *testing.T) {
	var cands []placeDisk
	for n := 1; n <= 4; n++ {
		for d := 1; d <= 3; d++ {
			cands = append(cands, pd(n, d, float64(n*d)/20))
		}
	}
	rev := make([]placeDisk, len(cands))
	for i := range cands {
		rev[len(cands)-1-i] = cands[i]
	}
	for s := range 50 {
		a, _, _ := placeReplicas(cands, 3, 1, uint64(s), rndFrom(uint64(s)))
		b, _, _ := placeReplicas(rev, 3, 1, uint64(s), rndFrom(uint64(s)))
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
	got := eligibleDisks(disks, live, 0.85, func(id catalogue.DiskID) bool { return id == catalogue.DiskID{6} })
	if len(got) != 2 || got[0].ID != (catalogue.DiskID{1}) || got[1].ID != (catalogue.DiskID{5}) || got[0].Fill != 0.1 {
		t.Fatalf("eligible: %+v", got)
	}
}

func TestPlacementSuspectLocalAndRemote(t *testing.T) {
	c := newCluster(t, 2)
	n := c.nodes[0]
	now := c.clk.Now()
	local, remote := n.disks[0].id, c.nodes[1].disks[0].id
	isSuspect := n.placementSuspect(now)
	if isSuspect(local) || isSuspect(remote) {
		t.Fatal("fresh disks are not suspect")
	}
	n.disks[0].markSuspect(now)
	n.suspects.mark(remote, now)
	isSuspect = n.placementSuspect(now)
	if !isSuspect(local) || !isSuspect(remote) {
		t.Fatal("marked disks must be suspect")
	}
	if n.placementSuspect(now.Add(suspectFor + time.Second))(remote) {
		t.Fatal("suspicion must expire")
	}
}
