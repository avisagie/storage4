package node

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/names"
)

// failRenewCat can also make RenewShard fail (a catalogue the node cannot
// reach for renewals), on top of flakyCat's failing BeginSeal.
type failRenewCat struct {
	*flakyCat
	failRenew atomic.Bool
}

func (f *failRenewCat) RenewShard(ctx context.Context, l catalogue.Lease) error {
	if f.failRenew.Load() {
		return catalogue.ErrUnavailable
	}
	return f.flakyCat.RenewShard(ctx, l)
}

// A seal that was pending when the lease was lost: its retry finds the lease
// gone (ErrLeaseLost). The node must give up the shard completely, including
// a newer open volume it opened meanwhile. Found by racy sim seed 46 (invariant
// 4, an unleased node with an open volume next to the new holder's).
func TestLostLeaseOnPendingSealAbandonsTheOpenVolume(t *testing.T) {
	c := newCluster(t, 3)
	fc := &failRenewCat{flakyCat: &flakyCat{Catalogue: c.cat}}
	for i := range 3 {
		c.stop(i)
	}
	c.catFor = map[int]catalogue.Catalogue{0: fc, 1: fc, 2: fc}
	for i := range 3 {
		c.start(i)
	}
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("a")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other := (o + 1) % 3
	ctx := context.Background()
	b, _ := c.cat.GetBucket(ctx, "bk")
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	n := c.nodes[o]
	n.mu.Lock()
	sh := n.shards[shardKey{"bk", int(s)}]
	n.mu.Unlock()

	// The seal cannot be recorded: the volume becomes pending, then a write
	// opens a newer volume under the same (still valid) lease.
	fc.failBegin.Store(true)
	sh.mu.Lock()
	old := sh.open
	sh.mu.Unlock()
	if err := sh.sealOpen(ctx, old, "test"); err == nil {
		t.Fatal("seal succeeded")
	}
	if code, body := c.do(o, "PUT", "/b/bk/dir/b", []byte("b")); code != 201 {
		t.Fatalf("write after the failed seal: %d %q", code, body)
	}
	// The node cannot renew: its lease expires and another node takes it.
	fc.failRenew.Store(true)
	c.clk.Advance(31 * time.Second)
	if _, err := c.cat.AcquireShard(ctx, "bk", int(s), c.ids[other], 30*time.Second); err != nil {
		t.Fatalf("other node takes the shard: %v", err)
	}
	// The catalogue is reachable again; the pending seal's retry learns that
	// the lease is gone.
	fc.failBegin.Store(false)
	fc.failRenew.Store(false)
	eventually(t, "the node to give the shard up", func() bool {
		c.clk.Advance(time.Second)
		sh.mu.Lock()
		defer sh.mu.Unlock()
		return !sh.leased
	})
	sh.mu.Lock()
	open := sh.open != nil
	sh.mu.Unlock()
	if open {
		t.Fatal("unleased node still has an open volume")
	}
	if len(n.DebugState().OpenVolumes) != 0 {
		t.Fatalf("open volumes registered on the unleased node: %v", n.DebugState().OpenVolumes)
	}
}
