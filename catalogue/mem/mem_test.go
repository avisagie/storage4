package mem_test

import (
	"context"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/catalogue/cattest"
	"storage4/catalogue/mem"
	"storage4/clock"
)

func TestContract(t *testing.T) {
	cattest.Run(t, func(t *testing.T, clk clock.Clock, meta catalogue.Meta, o catalogue.Options) catalogue.Catalogue {
		return mem.New(clk, meta, o)
	})
}

// A handle with another clock shares the data but judges expiry by its own
// clock, as two nodes with skewed clocks do against one PostgreSQL.
func TestWithClockSharesStateJudgesByOwnClock(t *testing.T) {
	ctx := context.Background()
	base := clock.NewFake(time.Unix(1_000_000, 0))
	meta := catalogue.Meta{ClusterID: [16]byte{1}, ClusterName: "t", SchemaVersion: 1, MinCompat: 1, Incarnation: 1}
	a := mem.New(base, meta, catalogue.Options{})
	ahead := clock.NewFake(time.Unix(1_000_000, 0).Add(20 * time.Second))
	b := a.WithClock(ahead)
	if _, _, err := a.CreateBucket(ctx, "bk", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := b.GetBucket(ctx, "bk"); err != nil {
		t.Fatalf("handle does not share state: %v", err)
	}
	if _, err := a.AcquireShard(ctx, "bk", 0, 1, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := a.ShardOwner(ctx, "bk", 0); !ok {
		t.Fatal("holder's clock: lease should be valid")
	}
	ahead.Advance(11 * time.Second) // 31 s after the grant on b's clock
	if _, ok, _ := b.ShardOwner(ctx, "bk", 0); ok {
		t.Fatal("clock ahead: lease should look expired")
	}
	if _, err := b.AcquireShard(ctx, "bk", 0, 2, 30*time.Second); err != nil {
		t.Fatalf("clock ahead takes the lease early: %v", err)
	}
}
