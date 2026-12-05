package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/names"
	"storage4/transport"
)

// Clean-Stop handover (docs/handover.md §6, 7d step 5).

// A stopping node answers a forwarded object request 421, so its forwarder
// re-resolves instead of failing the client; replica traffic gets 503
// (replica unavailable), as before.
func TestStoppingNodeMisdirectsForwardedRequests(t *testing.T) {
	c := newCluster(t, 2)
	n := c.nodes[0]
	n.reqMu.Lock()
	n.stopping = true
	n.reqMu.Unlock()
	defer func() {
		n.reqMu.Lock()
		n.stopping = false
		n.reqMu.Unlock()
	}()
	h := n.internalHandler()
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/b/bk/dir/a", http.StatusMisdirectedRequest},
		{replicaPrefix + "lookup", http.StatusServiceUnavailable},
	} {
		req := httptest.NewRequest("GET", tc.path, nil)
		req.Header.Set("Authorization", "Bearer peer")
		req.Header.Set(transport.ForwardedHeader, "2")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s while stopping: %d, want %d", tc.path, rec.Code, tc.want)
		}
	}
}

// Deploy-style stop: a node that cached the stopped owner's route does not
// fail the client. The stopped node is not serving (transport.ErrRefused: the
// request never arrived), so the forwarder re-resolves, finds the shard free
// (sealed, lease released) and writes through the next owner. Without the
// re-resolve the first request after the stop answered 503.
func TestCleanStopHandsOverWithout503(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("v1")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other := (o + 1) % 3
	// Through other, which caches the owner's route (rule 1).
	if code, _ := c.do(other, "PUT", "/b/bk/dir/a", []byte("v2")); code != 201 {
		t.Fatal(code)
	}
	c.stop(o)
	if code, body := c.do(other, "PUT", "/b/bk/dir/a", []byte("v3")); code != 201 {
		t.Fatalf("write after the owner's clean stop: %d %q", code, body)
	}
	if code, got := c.do(other, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "v3" {
		t.Fatalf("read after the handover: %d %q", code, got)
	}
	c.start(o)
	if code, got := c.do(o, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "v3" {
		t.Fatalf("read via the restarted node: %d %q", code, got)
	}
}

// A holder that stops while a takeover waits for phase B runs it in Stop: the
// dead owner's volume is left sealed and the shard readable, not uncertain
// until the next holder fences it again.
func TestStopFinishesPendingTakeover(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other, third := (o+1)%3, (o+2)%3
	ctx := context.Background()
	b, _ := c.cat.GetBucket(ctx, "bk")
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	c.nodes[o].d.Catalogue = &deadCat{c.cat} // crash: nothing sealed, no goodbye
	_ = c.nodes[o].Stop(ctx)
	c.nodes[o] = nil
	c.clk.Advance(31 * time.Second)
	eventually(t, "survivors live again", func() bool {
		live, err := c.cat.LiveNodes(ctx)
		return err == nil && len(live) == 2
	})
	if code, _ := c.do(other, "GET", "/b/bk/dir/a", nil); code != 503 {
		t.Fatalf("read before phase B: %d, want 503", code)
	}
	c.stop(other) // no tick ran since phase A
	vols, err := c.cat.ListShardVolumes(ctx, "bk", int(s))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vols {
		if v.State != catalogue.VolumeSealed {
			t.Fatalf("volume %d left unsealed by Stop", v.VolumeNumber)
		}
	}
	if code, got := c.do(third, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "data" {
		t.Fatalf("read after the holder stopped: %d %q", code, got)
	}
}

// A leased shard re-reads its volume list every LeaseTTL (docs/handover.md
// §6): a replica state another node recorded reaches the holder's cached
// list. Before, the list was read only when the lease was taken.
func TestLeasedShardRefreshesVolumeList(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("v1")); code != 201 {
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
	sh.mu.Lock()
	ov := sh.open
	sh.mu.Unlock()
	if err := sh.sealOpen(ctx, ov, "test"); err != nil {
		t.Fatal(err)
	}
	// A second write keeps the shard leased with a new open volume.
	if code, _ := c.do(o, "PUT", "/b/bk/dir/a", []byte("v2")); code != 201 {
		t.Fatal(code)
	}
	if c.owner("bk", "dir/a") != o {
		t.Fatal("lease moved")
	}
	lost := ov.vol.Replicas[0].Disk
	if err := c.cat.SetReplicaState(ctx, ov.vol.ID, lost, catalogue.ReplicaLost); err != nil {
		t.Fatal(err)
	}
	seen := func() bool {
		sh.mu.Lock()
		defer sh.mu.Unlock()
		for _, v := range sh.sealed {
			if v.ID != ov.vol.ID {
				continue
			}
			for _, r := range v.Replicas {
				if r.Disk == lost {
					return r.State == catalogue.ReplicaLost
				}
			}
		}
		return false
	}
	if seen() {
		t.Fatal("seen before any refresh")
	}
	start := c.clk.Now()
	eventually(t, "the holder to refresh its volume list", func() bool {
		if seen() {
			return true
		}
		if c.clk.Now().Sub(start) < 2*n.cfg.LeaseTTL {
			c.clk.Advance(time.Second)
		}
		return false
	})
	sh.mu.Lock()
	leased := sh.leased
	sh.mu.Unlock()
	if !leased {
		t.Fatal("lease dropped: the test needs a held lease")
	}
}
