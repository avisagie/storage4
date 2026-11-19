package node

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"storage4/catalogue"
)

func rndFrom(seed uint64) func() uint32 {
	r := rand.New(rand.NewPCG(seed, 1))
	return func() uint32 { return r.Uint32() }
}

func TestPowerOfTwoEdgeCases(t *testing.T) {
	p := PowerOfTwo{}
	if _, ok := p.Choose("b", 0, nil, rndFrom(1)); ok {
		t.Fatal("no candidates must give ok=false")
	}
	if n, ok := p.Choose("b", 0, []OwnerCandidate{{Node: 7, Load: 99}}, rndFrom(1)); !ok || n != 7 {
		t.Fatalf("single candidate: %v %v", n, ok)
	}
}

func TestPowerOfTwoPrefersLowerLoadAndIsDeterministic(t *testing.T) {
	p := PowerOfTwo{}
	cands := []OwnerCandidate{{1, 10}, {2, 0}}
	for s := range 20 {
		if n, _ := p.Choose("b", s, cands, rndFrom(uint64(s))); n != 2 {
			t.Fatalf("two candidates are always both sampled; chose the loaded node %d", n)
		}
	}
	// Equal loads: the rendezvous tie-break gives the same answer whichever
	// order the candidates arrive in.
	eq := []OwnerCandidate{{1, 3}, {2, 3}, {3, 3}}
	rev := []OwnerCandidate{eq[2], eq[1], eq[0]}
	for s := range 50 {
		a, _ := p.Choose("bk", s, eq, rndFrom(uint64(s)))
		b, _ := p.Choose("bk", s, rev, rndFrom(uint64(s)))
		if a != b {
			t.Fatalf("shard %d: %d vs %d for the same samples", s, a, b)
		}
	}
}

// The policy spreads new shards evenly and steers away from a loaded node.
func TestPowerOfTwoBalances(t *testing.T) {
	p := PowerOfTwo{}
	load := map[catalogue.NodeID]int{1: 0, 2: 0, 3: 0, 4: 0, 5: 40}
	rnd := rndFrom(99)
	for s := range 400 {
		var cands []OwnerCandidate
		for id := catalogue.NodeID(1); id <= 5; id++ {
			cands = append(cands, OwnerCandidate{id, load[id]})
		}
		n, ok := p.Choose(fmt.Sprintf("bk%d", s/4), s%4, cands, rnd)
		if !ok {
			t.Fatal("no owner")
		}
		load[n]++
	}
	lo, hi := 1<<30, 0
	for id := catalogue.NodeID(1); id <= 4; id++ {
		lo, hi = min(lo, load[id]), max(hi, load[id])
	}
	if hi-lo > 12 {
		t.Fatalf("unbalanced across the empty nodes: %v", load)
	}
	// The preloaded node levels out with the others instead of staying
	// ahead: it took clearly fewer new shards than they did.
	if took := load[5] - 40; took > lo/2+10 {
		t.Fatalf("the preloaded node took %d new shards, the others at least %d: %v", took, lo, load)
	}
}
