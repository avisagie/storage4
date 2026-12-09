package node

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"sync"
	"sync/atomic"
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
	// One maintenance period at a time, each after every node's loop is
	// waiting on the clock: spinning the clock faster than the loops run
	// lets leases expire meanwhile and the test then waits for nothing.
	for range 12 {
		if seen() {
			break
		}
		c.tickAll(n.cfg.LeaseTTL / 3)
		eventually(t, "the tick to finish", func() bool { return c.clk.Waiters() >= len(c.nodes) })
	}
	if !seen() {
		t.Fatal("the holder did not refresh its volume list within 12 maintenance periods")
	}
	sh.mu.Lock()
	leased := sh.leased
	sh.mu.Unlock()
	if !leased {
		t.Fatal("lease dropped: the test needs a held lease")
	}
}

// tickAll lets every node's maintenance loop run one period: it waits until
// all of them wait on the clock, then advances it by one period.
func (c *cluster) tickAll(period time.Duration) {
	c.t.Helper()
	live := 0
	for _, n := range c.nodes {
		if n != nil {
			live++
		}
	}
	eventually(c.t, "the maintenance loops to wait", func() bool { return c.clk.Waiters() >= live })
	c.clk.Advance(period)
}

// nameIn returns a name (prefix + number) that falls in shard s of b.
func nameIn(t *testing.T, b catalogue.Bucket, s uint32, prefix string, from int) string {
	t.Helper()
	for i := from; i < from+100000; i++ {
		nm := fmt.Sprintf("%s%d", prefix, i)
		if got, _ := names.Shard(nm, uint32(b.Shards)); got == s {
			return nm
		}
	}
	t.Fatal("no name in shard")
	return ""
}

// gateReader blocks the first Read until released: a client that is slow to
// send its body, so the request is in flight (and holds up Stop's drain).
type gateReader struct {
	started chan struct{}
	release chan struct{}
	r       io.Reader
	once    sync.Once
}

func (g *gateReader) Read(p []byte) (int, error) {
	g.once.Do(func() { close(g.started) })
	<-g.release
	return g.r.Read(p)
}

// Hand over first, drain after (docs/handover.md §12 item 8): a slow upload
// in flight does not keep the stopping node's shards from moving. New writes
// succeed through the other nodes while the drain is still waiting, and the
// slow upload itself, when it finishes, is relayed to the next owner with its
// metadata intact. Before the change the lease was released only after the
// drain, so every write to the shard failed until the slow client was done.
func TestSlowUploadDoesNotHoldUpHandover(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("a")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other := (o + 1) % 3
	ctx := context.Background()
	b, _ := c.cat.GetBucket(ctx, "bk")
	s, _ := names.Shard("dir/a", uint32(b.Shards))

	// The slow upload: multipart with metadata, straight to the owner.
	var mp bytes.Buffer
	mw := multipart.NewWriter(&mp)
	_ = mw.SetBoundary("slowboundary")
	pw, _ := mw.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="metadata"`}})
	_, _ = pw.Write([]byte(`{"k":"v"}`))
	pw, _ = mw.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="file"`}})
	_, _ = pw.Write([]byte("slow payload"))
	_ = mw.Close()
	g := &gateReader{started: make(chan struct{}), release: make(chan struct{}), r: bytes.NewReader(mp.Bytes())}
	slow := nameIn(t, b, s, "dir/slow", 0)
	req := httptest.NewRequest("PUT", "/b/bk/"+slow, g)
	req.ContentLength = int64(mp.Len())
	req.Header.Set("Content-Type", "multipart/form-data; boundary=slowboundary")
	rec := httptest.NewRecorder()
	slowDone := make(chan struct{})
	go func() { c.nodes[o].Handler().ServeHTTP(rec, req); close(slowDone) }()
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(g.release) }) }
	t.Cleanup(releaseGate) // runs before the cluster's: a failed test must not hang in Stop
	<-g.started

	stopped := make(chan error, 1)
	go func() { stopped <- c.nodes[o].Stop(ctx) }()
	n := c.nodes[o]
	n.mu.Lock()
	sh := n.shards[shardKey{"bk", int(s)}]
	n.mu.Unlock()
	eventually(t, "the shard to be handed over", func() bool {
		sh.mu.Lock()
		defer sh.mu.Unlock()
		return sh.handedOver && !sh.leased
	})
	select {
	case err := <-stopped:
		t.Fatalf("Stop finished while an upload is in flight: %v", err)
	default:
	}
	// The shard is writable through the others now, though Stop is still draining.
	var first string
	for i, v := range []string{"b1", "b2", "b3"} {
		nm := nameIn(t, b, s, "dir/b", i*1000)
		if first == "" {
			first = nm
		}
		if code, body := c.do(other, "PUT", "/b/bk/"+nm, []byte(v)); code != 201 {
			t.Fatalf("write %d while the owner drains: %d %q fwd=%v mis=%v", i, code, body, c.nodes[other].Metrics().Snapshot().Counters["forwards"], c.nodes[other].Metrics().Snapshot().Counters["misdirected"])
		}
	}
	if h := c.owner("bk", first); h == o {
		t.Fatal("the leaving node still owns the shard")
	}

	releaseGate() // the slow client finishes
	<-slowDone
	if rec.Code != 201 {
		t.Fatalf("slow upload: %d %q", rec.Code, rec.Body.String())
	}
	if err := <-stopped; err != nil {
		t.Fatalf("stop: %v", err)
	}
	if code, got := c.do(other, "GET", "/b/bk/"+slow, nil); code != 200 || string(got) != "slow payload" {
		t.Fatalf("slow upload read back: %d %q", code, got)
	}
	if code, got := c.do(other, "GET", "/m/bk/"+slow, nil); code != 200 || !strings.Contains(string(got), `"k":"v"`) {
		t.Fatalf("slow upload metadata: %d %q", code, got)
	}
}

// Writers that never stop do not see the owner leave: every write through
// another node is stored (201) while the owner stops, whichever shard step
// it is in. No 503 and so no retry herd.
func TestWritesDuringCleanStopNeverFail(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("a")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other := (o + 1) % 3
	var wg sync.WaitGroup
	var bad atomic.Int32
	started := make(chan struct{})
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 60 {
				if i == 5 && w == 0 {
					close(started)
				}
				rec := httptest.NewRecorder()
				c.nodes[other].Handler().ServeHTTP(rec, httptest.NewRequest("PUT", fmt.Sprintf("/b/bk/dir/w%d-%d", w, i), strings.NewReader("x")))
				if rec.Code != 201 {
					t.Errorf("write w%d-%d: %d %q", w, i, rec.Code, rec.Body.String())
					bad.Add(1)
				}
			}
		}()
	}
	<-started
	if err := c.nodes[o].Stop(context.Background()); err != nil {
		t.Errorf("stop: %v", err)
	}
	wg.Wait()
	if bad.Load() > 0 {
		t.Fatalf("%d writes failed", bad.Load())
	}
}
