package node

import (
	"context"
	"testing"
	"time"

	"storage4/catalogue"
)

// unsealedOf counts the unsealed volumes of node id in bucket bk.
func (c *cluster) unsealedOf(id catalogue.NodeID) int {
	vols, err := c.cat.ListNodeUnsealedVolumes(context.Background(), id)
	if err != nil {
		c.t.Fatal(err)
	}
	return len(vols)
}

// crash makes node i vanish without sealing or saying goodbye.
func (c *cluster) crash(i int) {
	c.t.Helper()
	c.nodes[i].d.Catalogue = &deadCat{c.cat}
	_ = c.nodes[i].Stop(context.Background())
	c.nodes[i] = nil
}

// The sweep takes over a dead owner's shard although nobody reads or writes
// it (docs/reconcile.md §3 A): the volume is sealed and readable later.
func TestSweepTakesOverDeadOwnersShard(t *testing.T) {
	c := newClusterWith(t, 3, nil)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	if c.unsealedOf(c.ids[o]) != 1 {
		t.Fatal("setup: want one open volume")
	}
	c.crash(o)
	c.clk.Advance(31 * time.Second) // lease and node liveness expire
	eventually(t, "the sweep to take the shard over and seal the volume", func() bool {
		c.clk.Advance(time.Second)
		return c.unsealedOf(c.ids[o]) == 0
	})
	took := uint64(0)
	for i, n := range c.nodes {
		if n != nil && i != o {
			took += n.Metrics().Snapshot().Counters["sweep_takeovers"]
		}
	}
	if took == 0 {
		t.Fatal("sweep_takeovers = 0")
	}
	other := (o + 1) % 3
	if code, got := c.do(other, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "data" {
		t.Fatalf("read after the sweep: %d %q", code, got)
	}
}

// With the sweep switched off nothing happens until a request arrives.
func TestSweepDisabledLeavesShardUntilRequested(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	c.crash(o)
	c.clk.Advance(31 * time.Second)
	for range 60 {
		c.clk.Advance(time.Second)
	}
	if c.unsealedOf(c.ids[o]) != 1 {
		t.Fatal("the volume was recovered without a request and without the sweep")
	}
}

// A node takes at most SweepMaxShards shards per sweep.
func TestSweepMaxShardsPerSweep(t *testing.T) {
	c := newClusterWith(t, 2, func(cfg *Config) { cfg.SweepMaxShards = 1; cfg.DefaultShards = 8 })
	// Write many names so that several shards of the bucket get a volume on
	// node 0 (the only live node that writes: node 1 is never the entry).
	for i := range 40 {
		name := "dir/f" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		if code, _ := c.do(0, "PUT", "/b/bk/"+name, []byte("x")); code != 201 {
			t.Fatal(code)
		}
	}
	// Whoever owns what: crash the node that owns more unsealed volumes.
	o := 0
	if c.unsealedOf(c.ids[1]) > c.unsealedOf(c.ids[0]) {
		o = 1
	}
	before := c.unsealedOf(c.ids[o])
	if before < 2 {
		t.Skipf("only %d shards owned by one node", before)
	}
	c.crash(o)
	c.clk.Advance(31 * time.Second)
	survivor := 1 - o
	// The first sweep that finds work takes exactly one shard.
	first := uint64(0)
	eventually(t, "the first sweep", func() bool {
		c.clk.Advance(time.Second)
		first = c.nodes[survivor].Metrics().Snapshot().Counters["sweep_takeovers"]
		return first > 0
	})
	if first != 1 {
		t.Fatalf("takeovers in the first sweep: %d, want 1", first)
	}
	eventually(t, "all shards taken over, one per sweep", func() bool {
		c.clk.Advance(time.Second)
		return c.unsealedOf(c.ids[o]) == 0
	})
}
