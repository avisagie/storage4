package node

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/catalogue/mem"
	"storage4/clock"
	"storage4/disk"
	"storage4/names"
	"storage4/transport"
	tmem "storage4/transport/mem"
)

// cluster is n nodes with three disks each, one catalogue, one in-memory
// network.
type cluster struct {
	t     *testing.T
	clk   *clock.Fake
	cat   *mem.Catalogue
	net   *tmem.Network
	nodes []*Node
	ids   []catalogue.NodeID
	fss   [][]disk.FS
	flts  [][]*disk.Faulty // every disk is wrapped; injectors are nil unless a test sets one
	// catFor overrides the catalogue node i starts with (a wrapper around
	// cat); swapping it on a running node would race its goroutines.
	catFor map[int]catalogue.Catalogue
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, clk: clock.NewFake(time.Date(2026, 11, 19, 8, 0, 0, 0, time.UTC)), net: tmem.New()}
	c.cat = mem.New(c.clk, testMeta, catalogue.Options{NodeTTL: 30 * time.Second})
	for i := range n {
		name := string(rune('a' + i))
		id, err := c.cat.AssignNodeID(context.Background(), name)
		if err != nil {
			t.Fatal(err)
		}
		c.ids = append(c.ids, id)
		var fss []disk.FS
		var flts []*disk.Faulty
		for d := range 3 {
			m := disk.NewMem(disk.MemOptions{})
			if err := disk.WriteIdentity(m, disk.Identity{ClusterID: testMeta.ClusterID, NodeID: uint16(id), DiskID: [16]byte{byte(i + 1), byte(d + 1)}}); err != nil {
				t.Fatal(err)
			}
			f := disk.NewFaulty(m, func() {}, nil)
			fss, flts = append(fss, f), append(flts, f)
		}
		c.fss = append(c.fss, fss)
		c.flts = append(c.flts, flts)
		c.nodes = append(c.nodes, nil)
	}
	for i := range n {
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
	})
	return c
}

func (c *cluster) start(i int) {
	c.t.Helper()
	cfg := Config{NodeName: string(rune('a' + i)), InternalToken: "peer", AllowSmallVolumes: true}
	var cat catalogue.Catalogue = c.cat
	if o := c.catFor[i]; o != nil {
		cat = o
	}
	n, err := Start(context.Background(), cfg, Deps{Clock: c.clk, Rand: rand.NewChaCha8([32]byte{byte(i), 7}),
		Disks: c.fss[i], Catalogue: cat, Transport: c.net.Endpoint(c.ids[i])})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[i] = n
}

func (c *cluster) stop(i int) {
	if c.nodes[i] == nil {
		return
	}
	if err := c.nodes[i].Stop(context.Background()); err != nil {
		c.t.Errorf("stop: %v", err)
	}
	c.nodes[i] = nil
}

func (c *cluster) do(i int, method, path string, body []byte) (int, []byte) {
	c.t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	rec := httptest.NewRecorder()
	c.nodes[i].Handler().ServeHTTP(rec, httptest.NewRequest(method, path, rd))
	return rec.Code, rec.Body.Bytes()
}

// owner returns the index of the node holding the lease of the name's shard.
func (c *cluster) owner(bucket, name string) int {
	c.t.Helper()
	b, err := c.cat.GetBucket(context.Background(), bucket)
	if err != nil {
		c.t.Fatal(err)
	}
	s, _ := names.Shard(name, uint32(b.Shards))
	o, ok, err := c.cat.ShardOwner(context.Background(), bucket, int(s))
	if err != nil || !ok {
		c.t.Fatalf("no lease holder for %s/%s: %v", bucket, name, err)
	}
	for i, id := range c.ids {
		if id == o.Node {
			return i
		}
	}
	c.t.Fatal("unknown owner")
	return -1
}

func TestForwardingAnyNodeServesAnyShard(t *testing.T) {
	c := newCluster(t, 3)
	body := []byte("hello forwarding")
	// Send everything to node 2 only: the owner must still be chosen by the
	// allocation policy, and every node must serve the result.
	if code, _ := c.do(2, "PUT", "/b/bk/dir/a", body); code != 201 {
		t.Fatalf("put: %d", code)
	}
	for i := range 3 {
		code, got := c.do(i, "GET", "/b/bk/dir/a", nil)
		if code != 200 || !bytes.Equal(got, body) {
			t.Fatalf("get via node %d: %d %q", i, code, got)
		}
	}
	if code, _ := c.do(1, "PUT", "/b/bk/dir/a", body); code != 200 {
		t.Fatalf("identical put via another node must dedup: %d", code)
	}
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("v2")); code != 201 {
		t.Fatalf("overwrite: %d", code)
	}
	if _, got := c.do(2, "GET", "/b/bk/dir/a", nil); string(got) != "v2" {
		t.Fatalf("latest: %q", got)
	}
}

// A client that sends everything to one node does not make it the owner of
// everything: new shards are allocated by the policy.
func TestNewShardsAreSpreadByPolicy(t *testing.T) {
	c := newCluster(t, 3)
	owners := map[int]int{}
	for i := range 24 {
		b := "bk" + string(rune('a'+i))
		if code, _ := c.do(0, "PUT", "/b/"+b+"/dir/x", []byte("x")); code != 201 {
			t.Fatalf("put %s: %d", b, code)
		}
		owners[c.owner(b, "dir/x")]++
	}
	for i := range 3 {
		if owners[i] == 0 {
			t.Fatalf("node %d never became an owner: %v", i, owners)
		}
	}
}

// 7c: a cleanly stopped owner sealed its volumes, whose replicas live on other
// nodes, so the shard stays readable and writable through the others.
func TestStoppedOwnerShardMovesOn(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other := (o + 1) % 3
	c.stop(o) // clean stop: seals and releases the lease
	if code, got := c.do(other, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "data" {
		t.Fatalf("read with the owner stopped: %d %q", code, got)
	}
	if code, _ := c.do(other, "PUT", "/b/bk/dir/a", []byte("v2")); code != 201 {
		t.Fatalf("write with the owner stopped: %d", code)
	}
	c.start(o)
	if code, got := c.do(o, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "v2" {
		t.Fatalf("after the old owner returned: %d %q", code, got)
	}
}

// A dead owner's shard is taken over (docs/handover.md §3): once its lease
// and its node liveness ran out, the next node that serves the shard takes
// the lease, seals the dead owner's open volume at the minimum over the
// replicas it reaches, and serves reads and writes. Replaces the 7c test
// "dead owner with an open volume is unavailable until it returns" (approved
// design change, 2026-12-03).
func TestDeadOwnerShardIsTakenOver(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other, third := (o+1)%3, (o+2)%3
	ctx := context.Background()
	b, _ := c.cat.GetBucket(ctx, "bk")
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	// "Crash": the owner can no longer reach the catalogue, so its shutdown
	// seals nothing and says no goodbye; its volume stays open.
	c.nodes[o].d.Catalogue = &deadCat{c.cat}
	_ = c.nodes[o].Stop(context.Background())
	c.nodes[o] = nil
	c.clk.Advance(31 * time.Second) // lease and node liveness expire

	if code, got := c.do(other, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "data" {
		t.Fatalf("read after takeover: %d %q", code, got)
	}
	vols, err := c.cat.ListShardVolumes(ctx, "bk", int(s))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vols {
		if v.State != catalogue.VolumeSealed {
			t.Fatalf("dead owner's volume %v is %s after the takeover", v.ID, v.State)
		}
	}
	// The clock jumped past NodeTTL at once: wait for the surviving nodes'
	// next heartbeats (they run on their own tick) before placing replicas.
	eventually(t, "survivors live again", func() bool {
		live, err := c.cat.LiveNodes(ctx)
		return err == nil && len(live) == 2
	})
	if code, body := c.do(third, "PUT", "/b/bk/dir/a", []byte("newer")); code != 201 {
		t.Fatalf("write after takeover: %d %q", code, body)
	}
	if h := c.owner("bk", "dir/a"); h == o {
		t.Fatal("the dead node still holds the lease")
	}
	// The old owner returns: it does not resume anything and serves the
	// newest version through the new holder.
	c.start(o)
	if code, got := c.do(o, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "newer" {
		t.Fatalf("read via the returned owner: %d %q", code, got)
	}
}

// A takeover whose recovery fails keeps the lease, so the next acquire would
// return early: the shard is deferred and tick retries the recovery without
// waiting for another request (sim seed 2742, 2026-12-04).
func TestFailedTakeoverRecoveryIsRetriedByTick(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other := (o + 1) % 3
	ctx := context.Background()
	b, _ := c.cat.GetBucket(ctx, "bk")
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	fc := &flakyCat{Catalogue: c.cat}
	c.stop(other)
	c.catFor = map[int]catalogue.Catalogue{other: fc}
	c.start(other)
	c.nodes[o].d.Catalogue = &deadCat{c.cat}
	_ = c.nodes[o].Stop(context.Background())
	c.nodes[o] = nil
	c.clk.Advance(31 * time.Second)

	fc.failBegin.Store(true) // the takeover cannot seal now
	if code, _ := c.do(other, "GET", "/b/bk/dir/a", nil); code != 503 {
		t.Fatalf("read during a failed takeover: %d, want 503", code)
	}
	if h := c.owner("bk", "dir/a"); h != other {
		t.Fatalf("lease holder %d, want %d", h, other)
	}
	fc.failBegin.Store(false)
	eventually(t, "tick to finish the takeover", func() bool {
		c.clk.Advance(time.Second)
		vols, err := c.cat.ListShardVolumes(ctx, "bk", int(s))
		if err != nil {
			return false
		}
		for _, v := range vols {
			if v.State != catalogue.VolumeSealed {
				return false
			}
		}
		return true
	})
	if code, got := c.do(other, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "data" {
		t.Fatalf("read after the retried takeover: %d %q", code, got)
	}
}

// A restarted node whose leftover volume's shard another node holds leaves
// the volume to that holder instead of failing Start (docs/handover.md §6).
func TestRestartLeavesTakenShardToItsHolder(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	other := (o + 1) % 3
	ctx := context.Background()
	b, _ := c.cat.GetBucket(ctx, "bk")
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	c.nodes[o].d.Catalogue = &deadCat{c.cat}
	_ = c.nodes[o].Stop(context.Background())
	c.nodes[o] = nil
	c.clk.Advance(31 * time.Second)
	// Another node holds the shard (it has not recovered the volume yet).
	l, err := c.cat.AcquireShard(ctx, "bk", int(s), c.ids[other], 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.start(o) // fails the test if Start fails
	vols, _ := c.cat.ListNodeUnsealedVolumes(ctx, c.ids[o])
	if len(vols) != 1 {
		t.Fatalf("the restarted node should have left its volume to the holder: %d unsealed", len(vols))
	}
	want := fmt.Sprintf("bk/%d", s)
	if !slices.Contains(c.nodes[o].DebugState().DeferredShards, want) {
		t.Fatalf("the taken shard must stay deferred: %v", c.nodes[o].DebugState().DeferredShards)
	}
	// A retry while the other node holds the shard keeps it deferred.
	c.nodes[o].retryDeferred(ctx)
	if !slices.Contains(c.nodes[o].DebugState().DeferredShards, want) {
		t.Fatalf("a retry while the shard is held elsewhere dropped it: %v", c.nodes[o].DebugState().DeferredShards)
	}
	// The holder gives the lease up without recovering anything: the
	// restarted node's retry takes the shard and seals its leftover itself.
	if err := c.cat.ReleaseShard(ctx, l); err != nil {
		t.Fatal(err)
	}
	eventually(t, "leftover recovered by the restarted node", func() bool {
		// Keep time moving: the maintenance loop's timer may be registered
		// after any single advance.
		c.clk.Advance(time.Second)
		vols, err := c.cat.ListNodeUnsealedVolumes(ctx, c.ids[o])
		return err == nil && len(vols) == 0 && len(c.nodes[o].DebugState().DeferredShards) == 0
	})
}

// deadCat refuses every call that changes state: a node that lost the catalogue.
type deadCat struct{ catalogue.Catalogue }

func (deadCat) BeginSeal(context.Context, catalogue.Lease, catalogue.VolumeID) (uint32, error) {
	return 0, catalogue.ErrUnavailable
}
func (deadCat) RenewShard(context.Context, catalogue.Lease) error   { return catalogue.ErrUnavailable }
func (deadCat) ReleaseShard(context.Context, catalogue.Lease) error { return catalogue.ErrUnavailable }
func (deadCat) Goodbye(context.Context, catalogue.NodeID, [16]byte) error {
	return catalogue.ErrUnavailable
}
func (deadCat) Heartbeat(context.Context, catalogue.NodeBeat, []catalogue.DiskBeat) (catalogue.Meta, error) {
	return catalogue.Meta{}, catalogue.ErrUnavailable
}

func TestLostResponseThenRetryDedups(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("one")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	from := (o + 1) % 3
	c.net.Inject(c.ids[from], c.ids[o], tmem.DropResponse)
	if code, _ := c.do(from, "PUT", "/b/bk/dir/a", []byte("two")); code != 503 {
		t.Fatalf("lost answer must be 503, got %d", code)
	}
	// The owner stored it; the client's retry finds it already latest.
	if code, _ := c.do(from, "PUT", "/b/bk/dir/a", []byte("two")); code != 200 {
		t.Fatalf("retry after a lost answer: %d, want 200 (dedup)", code)
	}
	c.net.Inject(c.ids[from], c.ids[o], tmem.Duplicate)
	if code, _ := c.do(from, "PUT", "/b/bk/dir/a", []byte("three")); code != 201 {
		t.Fatalf("duplicated request: %d", code)
	}
	if _, got := c.do(from, "GET", "/b/bk/dir/a", nil); string(got) != "three" {
		t.Fatalf("latest %q", got)
	}
}

func TestMisdirectedIsRetriedOnceAndNeverLoops(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	recv, wrong := (o+1)%3, (o+2)%3
	b, _ := c.cat.GetBucket(context.Background(), "bk")
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	// The receiver believes the wrong node owns the shard.
	c.nodes[recv].routes.put(shardKey{"bk", int(s)}, c.ids[wrong], c.clk.Now().Add(time.Hour))
	if code, got := c.do(recv, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "data" {
		t.Fatalf("stale route: %d %q", code, got)
	}
	if m := c.nodes[wrong].Metrics().Snapshot().Counters["misdirected"]; m != 1 {
		t.Fatalf("the wrong node should have answered 421 once, counter=%d", m)
	}
	// A forwarded request that reaches a non-owner is answered 421, not forwarded on.
	resp, err := c.net.Endpoint(c.ids[recv]).Forward(context.Background(), c.ids[wrong], &transport.Request{
		Method: "GET", Path: "/b/bk/dir/a", Header: http.Header{"Authorization": {"Bearer peer"}}})
	if err != nil || resp.Status != http.StatusMisdirectedRequest {
		t.Fatalf("non-owner must answer 421: %v %v", resp, err)
	}
	resp, err = c.net.Endpoint(c.ids[recv]).Forward(context.Background(), c.ids[wrong], &transport.Request{
		Method: "GET", Path: "/b/bk/dir/a", Header: http.Header{"Authorization": {"Bearer wrong"}}})
	if err != nil || resp.Status != http.StatusUnauthorized {
		t.Fatalf("wrong internal token: %v %v", resp, err)
	}
}

func TestPartitionGives503NotWrongAnswers(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	from := (o + 1) % 3
	c.net.Cut(c.ids[from], c.ids[o])
	if code, _ := c.do(from, "GET", "/b/bk/dir/a", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("partitioned: %d", code)
	}
	if code, _ := c.do(from, "PUT", "/b/bk/dir/a", []byte("x")); code != http.StatusServiceUnavailable {
		t.Fatalf("partitioned put: %d", code)
	}
	c.net.Heal()
	if code, got := c.do(from, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "data" {
		t.Fatalf("healed: %d %q (the partitioned put must not have been applied)", code, got)
	}
}

// With the catalogue down the router cannot tell who owns a shard; it must
// answer 503 and not serve the request itself.
func TestCatalogueDownIsUnavailableNotServedLocally(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("data")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	from := (o + 1) % 3
	c.clk.Advance(10 * time.Second) // the receiver's cached bucket entry expires
	down := &downCat{Catalogue: c.cat}
	down.off = true
	c.nodes[from].d.Catalogue = down
	before := c.nodes[from].Metrics().Snapshot().Counters["owner_requests"]
	if code, _ := c.do(from, "GET", "/b/bk/dir/a", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("catalogue down: %d, want 503", code)
	}
	if after := c.nodes[from].Metrics().Snapshot().Counters["owner_requests"]; after != before {
		t.Fatal("the receiver executed the request itself without knowing the owner")
	}
}

type downCat struct {
	catalogue.Catalogue
	off bool
}

func (d *downCat) GetBucket(ctx context.Context, name string) (catalogue.Bucket, error) {
	if d.off {
		return catalogue.Bucket{}, catalogue.ErrUnavailable
	}
	return d.Catalogue.GetBucket(ctx, name)
}

// hideOwner makes ShardOwner report "no lease" while hide is set, which is
// what a node sees when a lease is granted just after it looked.
type hideOwner struct {
	catalogue.Catalogue
	hide atomic.Bool
}

func (h *hideOwner) ShardOwner(ctx context.Context, b string, s int) (catalogue.Owner, bool, error) {
	if h.hide.Load() {
		return catalogue.Owner{}, false, nil
	}
	return h.Catalogue.ShardOwner(ctx, b, s)
}

type fixedOwner struct{ id catalogue.NodeID }

func (f fixedOwner) Choose(string, int, []OwnerCandidate, func() uint32) (catalogue.NodeID, bool) {
	return f.id, true
}

// Two first writes race for a new shard: the receiver chose node X, but node
// Y took the lease before X looked. X must tell the receiver to resolve
// again, and the receiver forwards to Y; the client sees a normal 201.
func TestLeaseRaceOnNewShardIsRetriedByTheRouter(t *testing.T) {
	c := newCluster(t, 3)
	ctx := context.Background()
	b, _, err := c.cat.CreateBucket(ctx, "bk", 4)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	recv, chosen, winner := 0, 1, 2
	// The winner already holds the lease (granted straight in the catalogue).
	if _, err := c.cat.AcquireShard(ctx, "bk", int(s), c.ids[winner], 30*time.Second); err != nil {
		t.Fatal(err)
	}
	// The receiver and the chosen node both fail to see it at first.
	hr := &hideOwner{Catalogue: c.cat}
	hc := &hideOwner{Catalogue: c.cat}
	hr.hide.Store(true)
	hc.hide.Store(true)
	c.nodes[recv].d.Catalogue, c.nodes[chosen].d.Catalogue = hr, hc
	c.nodes[recv].d.OwnerPolicy = fixedOwner{c.ids[chosen]}
	// After the first forward the receiver sees the truth.
	c.net.OnDeliver(func() { hr.hide.Store(false) })

	if code, _ := c.do(recv, "PUT", "/b/bk/dir/a", []byte("raced")); code != 201 {
		t.Fatalf("raced first write: %d, want 201 via the router's retry", code)
	}
	if m := c.nodes[chosen].Metrics().Snapshot().Counters["misdirected"]; m != 1 {
		t.Fatalf("the chosen node should have answered 421 once, got %d", m)
	}
	hc.hide.Store(false)
	if code, got := c.do(1, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "raced" {
		t.Fatalf("read back %d %q", code, got)
	}
}

// As above, but the receiver itself won the race: after the 421 the retry
// resolves to the receiver, which must handle the PUT with the body it
// already read for the forward, not the consumed request body (found by the
// simulator's race steps, 2026-12-03: a 0-byte version was stored and
// acknowledged).
func TestRetryResolvingToSelfKeepsTheBody(t *testing.T) {
	c := newCluster(t, 3)
	ctx := context.Background()
	b, _, err := c.cat.CreateBucket(ctx, "bk", 4)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := names.Shard("dir/a", uint32(b.Shards))
	recv, chosen := 0, 1
	if _, err := c.cat.AcquireShard(ctx, "bk", int(s), c.ids[recv], 30*time.Second); err != nil {
		t.Fatal(err)
	}
	hr := &hideOwner{Catalogue: c.cat}
	hc := &hideOwner{Catalogue: c.cat}
	hr.hide.Store(true)
	hc.hide.Store(true)
	c.nodes[recv].d.Catalogue, c.nodes[chosen].d.Catalogue = hr, hc
	c.nodes[recv].d.OwnerPolicy = fixedOwner{c.ids[chosen]}
	c.net.OnDeliver(func() { hr.hide.Store(false); hc.hide.Store(false) })

	if code, body := c.do(recv, "PUT", "/b/bk/dir/a", []byte("raced to myself")); code != 201 {
		t.Fatalf("raced first write: %d %q, want 201", code, body)
	}
	if code, got := c.do(2, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "raced to myself" {
		t.Fatalf("read back %d %q", code, got)
	}
}

// A forwarded client request that reaches the owner after the forwarder gave
// up is refused: executing it could make an old version the latest after the
// client saw a newer one acknowledged (docs/handover.md §12 item 6).
func TestLateForwardedRequestIsRefused(t *testing.T) {
	c := newCluster(t, 3)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", []byte("one")); code != 201 {
		t.Fatal(code)
	}
	o := c.owner("bk", "dir/a")
	from := (o + 1) % 3
	c.net.Delay(c.ids[from], c.ids[o], "/b/")
	if code, _ := c.do(from, "PUT", "/b/bk/dir/a", []byte("two")); code != 503 {
		t.Fatalf("timed-out forward: %d, want 503", code)
	}
	if code, _ := c.do(from, "PUT", "/b/bk/dir/a", []byte("three")); code != 201 {
		t.Fatalf("newer write: %d", code)
	}
	c.clk.Advance(31 * time.Second) // past the forward deadline
	if st, err := c.net.DeliverParked(0); err != nil || st != 503 {
		t.Fatalf("late delivery: %d %v, want 503", st, err)
	}
	if code, got := c.do(from, "GET", "/b/bk/dir/a", nil); code != 200 || string(got) != "three" {
		t.Fatalf("latest after the late delivery: %d %q, want three", code, got)
	}
	if n := c.nodes[o].Metrics().Snapshot().Counters["forward_expired"]; n != 1 {
		t.Fatalf("forward_expired = %d", n)
	}
}
