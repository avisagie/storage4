package node

import (
	"context"
	"sync/atomic"
	"testing"

	"storage4/catalogue"
	"storage4/names"
)

// leaseCat counts RenewShard calls and can make ReleaseShard fail.
type leaseCat struct {
	catalogue.Catalogue
	renews      atomic.Int64
	failRelease atomic.Bool
}

func (l *leaseCat) RenewShard(ctx context.Context, ls catalogue.Lease) error {
	l.renews.Add(1)
	return l.Catalogue.RenewShard(ctx, ls)
}

func (l *leaseCat) ReleaseShard(ctx context.Context, ls catalogue.Lease) error {
	if l.failRelease.Load() {
		return catalogue.ErrUnavailable
	}
	return l.Catalogue.ReleaseShard(ctx, ls)
}

// ticksAll advances the shared clock by n maintenance periods, letting every
// node's maintenance loop finish a tick before the next advance.
func (c *cluster) ticksAll(t *testing.T, n int) {
	t.Helper()
	live := 0
	for _, nd := range c.nodes {
		if nd != nil {
			live++
		}
	}
	for range n {
		eventually(t, "maintenance loops waiting", func() bool { return c.clk.Waiters() >= live })
		c.clk.Advance(c.nodes[0].cfg.LeaseTTL / 3)
	}
	eventually(t, "maintenance loops waiting", func() bool { return c.clk.Waiters() >= live })
}

func newLeaseCluster(t *testing.T) (*cluster, *leaseCat) {
	t.Helper()
	c := newCluster(t, 3)
	lc := &leaseCat{Catalogue: c.cat}
	for i := range 3 {
		c.stop(i)
	}
	c.catFor = map[int]catalogue.Catalogue{0: lc, 1: lc, 2: lc}
	for i := range 3 {
		c.start(i)
	}
	return c, lc
}

// The heartbeat renews the node's shard leases (docs/handover.md §7): a
// shard stays leased and writable over many lease periods without a single
// per-shard RenewShard call. Before, every leased shard cost one catalogue
// write per renewal period.
func TestHeartbeatKeepsLeasesAlive(t *testing.T) {
	c, lc := newLeaseCluster(t)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("a")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	lc.renews.Store(0)
	c.ticksAll(t, 30) // ten lease periods
	if h := c.owner("bk", "dir/a"); h != o {
		t.Fatalf("lease moved from %d to %d", o, h)
	}
	if n := lc.renews.Load(); n != 0 {
		t.Fatalf("%d per-shard renewals while heartbeats were working", n)
	}
	if code, body := c.do(o, "PUT", "/b/bk/dir/b", []byte("b")); code != 201 {
		t.Fatalf("write on the long-held lease: %d %q", code, body)
	}
	if n := lc.renews.Load(); n != 0 {
		t.Fatalf("%d per-shard renewals on the write path", n)
	}
}

// A lease the node forgot (its release failed) must not be kept alive by its
// heartbeats: tick releases it as soon as the catalogue answers. Without that
// the shard would stay owned by a node that does not use it, for ever.
func TestForgottenLeaseIsReleasedNotRenewedForever(t *testing.T) {
	c, lc := newLeaseCluster(t)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("a")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	ctx := context.Background()
	b, _ := c.cat.GetBucket(ctx, "bk")
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	n := c.nodes[o]
	n.mu.Lock()
	sh := n.shards[shardKey{"bk", int(s)}]
	n.mu.Unlock()
	lc.failRelease.Store(true)
	sh.mu.Lock()
	ov := sh.open
	sh.mu.Unlock()
	if err := sh.sealOpen(ctx, ov, "test"); err != nil {
		t.Fatal(err)
	}
	// The shard is idle: tick gives the lease back, but the release fails.
	c.ticksAll(t, 12)
	sh.mu.Lock()
	leased := sh.leased
	sh.mu.Unlock()
	if leased {
		t.Fatal("idle shard kept its lease")
	}
	if _, held, _ := c.cat.ShardOwner(ctx, "bk", int(s)); !held {
		t.Fatal("the row expired although the node still beats: the test premise is gone")
	}
	lc.failRelease.Store(false)
	c.ticksAll(t, 3)
	if _, held, _ := c.cat.ShardOwner(ctx, "bk", int(s)); held {
		t.Fatal("the forgotten lease is still held in the catalogue")
	}
}
