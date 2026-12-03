package node

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/names"
)

// cutCatalogue makes the catalogue unreachable for one node while cut is set
// (a catalogue partition of that node; docs/handover.md §5).
type cutCatalogue struct {
	catalogue.Catalogue
	cut atomic.Bool
}

func (c *cutCatalogue) down() error {
	if c.cut.Load() {
		return catalogue.ErrUnavailable
	}
	return nil
}

func (c *cutCatalogue) AcquireShard(ctx context.Context, b string, s int, n catalogue.NodeID, ttl time.Duration) (catalogue.Lease, error) {
	if err := c.down(); err != nil {
		return catalogue.Lease{}, err
	}
	return c.Catalogue.AcquireShard(ctx, b, s, n, ttl)
}

func (c *cutCatalogue) RenewShard(ctx context.Context, l catalogue.Lease) error {
	if err := c.down(); err != nil {
		return err
	}
	return c.Catalogue.RenewShard(ctx, l)
}

func (c *cutCatalogue) BeginSeal(ctx context.Context, l catalogue.Lease, id catalogue.VolumeID) (uint32, error) {
	if err := c.down(); err != nil {
		return 0, err
	}
	return c.Catalogue.BeginSeal(ctx, l, id)
}

func (c *cutCatalogue) ListShardVolumes(ctx context.Context, b string, s int) ([]catalogue.Volume, error) {
	if err := c.down(); err != nil {
		return nil, err
	}
	return c.Catalogue.ListShardVolumes(ctx, b, s)
}

func (c *cutCatalogue) Heartbeat(ctx context.Context, n catalogue.NodeBeat, d []catalogue.DiskBeat) (catalogue.Meta, error) {
	if err := c.down(); err != nil {
		return catalogue.Meta{}, err
	}
	return c.Catalogue.Heartbeat(ctx, n, d)
}

// newCutRig is a single node on three fault-injecting disks whose catalogue
// can be cut.
func newCutRig(t *testing.T) (*rig, *cutCatalogue, []*disk.Faulty) {
	t.Helper()
	var flts []*disk.Faulty
	r := newRigWith(t, 3, Config{}, func(_ int, m *disk.Mem) disk.FS {
		f := disk.NewFaulty(m, func() {}, nil)
		flts = append(flts, f)
		return f
	})
	r.stop()
	cc := &cutCatalogue{Catalogue: r.cat}
	r.cat = cc
	r.start()
	return r, cc, flts
}

// An owner whose lease runs out while a batch is being fsynced must not
// acknowledge it: a new owner may already have fenced the volume and written
// newer versions. The batch is answered 503, never becomes visible, and the
// seal cuts it off (docs/handover.md §5).
func TestExpiredLeaseIsNotAcknowledged(t *testing.T) {
	r, cc, flts := newCutRig(t)
	r.want(r.do("PUT", "/b/bk", nil), 201)
	r.want(r.put("/b/bk/a", []byte("acknowledged")), 201)

	// The next fsync takes longer than the lease, and the catalogue is
	// unreachable, so nothing can renew it meanwhile.
	var armed atomic.Bool
	armed.Store(true)
	flts[0].SetInjector(func(op disk.Op) disk.Decision {
		if op.Kind == disk.OpSync && armed.CompareAndSwap(true, false) {
			r.clk.Advance(r.n.cfg.LeaseTTL)
		}
		return disk.Decision{}
	})
	cc.cut.Store(true)
	r.want(r.put("/b/bk/b", []byte("never acknowledged")), 503)
	if got := r.n.cnt.leaseExpiredAcks.Load(); got != 1 {
		t.Fatalf("lease_expired_acks = %d, want 1", got)
	}
	flts[0].SetInjector(nil)

	// Reachable again: the lease is renewed (nobody took it) and the volume
	// is sealed at the acknowledged length; b is not there.
	cc.cut.Store(false)
	r.want(r.do("GET", "/b/bk/b", nil), 404)
	r.want(r.do("GET", "/b/bk/a", nil), 200)
	r.clk.Advance(r.n.cfg.LeaseTTL / 3)
	eventually(t, "pending seal retried", func() bool {
		vols, err := r.cat.ListShardVolumes(context.Background(), "bk", shardOf(t, r, "bk", "b"))
		if err != nil || len(vols) == 0 {
			return false
		}
		for _, v := range vols {
			if v.State != catalogue.VolumeSealed {
				return false
			}
		}
		return true
	})
	r.want(r.do("GET", "/b/bk/b", nil), 404)
	r.want(r.do("GET", "/b/bk/a", nil), 200)
}

// Past leaseUntil an owner does not answer reads from its in-memory state
// until the catalogue confirms the lease (zombie reads, docs/handover.md §5).
func TestExpiredLeaseDoesNotServeOwnerReads(t *testing.T) {
	r, cc, _ := newCutRig(t)
	r.want(r.do("PUT", "/b/bk", nil), 201)
	r.want(r.put("/b/bk/a", []byte("v1")), 201) // in the open volume: only the owner's name map knows it
	cc.cut.Store(true)
	r.clk.Advance(r.n.cfg.LeaseTTL - r.n.cfg.LeaseTTL/3)
	r.want(r.do("GET", "/b/bk/a", nil), 503)
	cc.cut.Store(false)
	res := r.do("GET", "/b/bk/a", nil)
	r.want(res, 200)
	if string(res.body) != "v1" {
		t.Fatalf("got %q", res.body)
	}
}

func shardOf(t *testing.T, r *rig, bucket, name string) int {
	t.Helper()
	b, err := r.cat.GetBucket(context.Background(), bucket)
	if err != nil {
		t.Fatal(err)
	}
	s, err := names.Shard(name, uint32(b.Shards))
	if err != nil {
		t.Fatal(err)
	}
	return int(s)
}
