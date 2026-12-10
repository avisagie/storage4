package node

import (
	"bytes"
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"storage4/disk"
	"storage4/volume"
)

// The start of a record is fetched (in more than one piece if the head is
// longer than the chunk), the rest is streamed by one request made only when
// the payload is read, and only the chunk is charged to the memory budget.
func TestRemoteReadStreamsTheRest(t *testing.T) {
	const chunk = 1024
	c := newClusterWith(t, 3, func(cfg *Config) { cfg.SweepDisabled, cfg.RemoteReadChunk = true, chunk })
	r := c.remote(t, 1, 0x00010000000000f2)
	e := entry("m/big", strings.Repeat("0123456789", 30_000))
	e.Metadata = bytes.Repeat([]byte("M"), 4000)
	locs, err := r.append([]volume.Entry{e})
	if err != nil {
		t.Fatal(err)
	}
	n := c.nodes[0]
	sent := func() int { return c.net.Delivered(c.ids[0], c.ids[1]) }
	h, release, err := n.remoteReadHead(context.Background(), r.host, r.id, "bk", r.vol, locs[0], "m/big")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if !bytes.Equal(h.Metadata, e.Metadata) {
		t.Fatal("metadata differs")
	}
	if got := n.budget.inUse(); got != chunk {
		t.Fatalf("budget in use %d, want the chunk %d", got, chunk)
	}
	before := sent()
	if got := payloadOf(t, h); got != string(e.Payload) {
		t.Fatalf("payload differs (%d bytes)", len(got))
	}
	if got := sent() - before; got != 1 {
		t.Fatalf("%d requests for the rest of the record, want 1", got)
	}
}

// When the rest of a record cannot be fetched from one replica, nothing has
// been sent yet and the next replica serves the GET. HEAD never asks for it.
func TestRemoteReadFallsBackWhenTheRestFails(t *testing.T) {
	const chunk = 1024
	c := newClusterWith(t, 4, func(cfg *Config) { cfg.SweepDisabled, cfg.RemoteReadChunk = true, chunk })
	body := bytes.Repeat([]byte("abcdefgh"), 40_000)
	if code, _ := c.do(0, "PUT", "/b/bk/dir/a", body); code != 201 {
		t.Fatalf("put: %d", code)
	}
	o := c.owner("bk", "dir/a")
	c.stop(o) // seals
	c.start(o)
	// The node without a replica reads from the other three.
	vols, err := c.cat.ListShardVolumes(context.Background(), "bk", shardIndex(t, c, "bk", "dir/a"))
	if err != nil || len(vols) != 1 {
		t.Fatalf("volumes: %d %v", len(vols), err)
	}
	reader, holders := -1, []int{}
	for i, nd := range c.nodes {
		holds := false
		for _, rp := range vols[0].Replicas {
			holds = holds || nd.local(rp.Disk) != nil
		}
		if holds {
			holders = append(holders, i)
		} else {
			reader = i
		}
	}
	if reader < 0 || len(holders) != 3 {
		t.Fatalf("setup: reader %d, holders %v", reader, holders)
	}
	// A disk that answers for the head and fails beyond it.
	var tails atomic.Int64
	breakRest := func(i int) {
		for _, f := range c.flts[i] {
			f.SetInjector(func(op disk.Op) disk.Decision {
				if op.Kind == disk.OpRead && strings.HasSuffix(op.Path, ".vol") && op.Off > chunk && op.Len > chunk {
					tails.Add(1)
					return disk.Decision{Err: disk.ErrIO}
				}
				return disk.Decision{}
			})
		}
	}
	for _, i := range holders {
		breakRest(i)
	}
	if code, _ := c.do(reader, "HEAD", "/b/bk/dir/a", nil); code != 200 || tails.Load() != 0 {
		t.Fatalf("HEAD: %d, %d reads of the rest", code, tails.Load())
	}
	if code, _ := c.do(reader, "GET", "/b/bk/dir/a", nil); code == 200 {
		t.Fatal("GET succeeded with every replica broken")
	}
	if tails.Load() != 3 {
		t.Fatalf("%d replicas tried, want 3", tails.Load())
	}
	c.flts[holders[2]][0].SetInjector(nil)
	c.flts[holders[2]][1].SetInjector(nil)
	c.flts[holders[2]][2].SetInjector(nil)
	if code, got := c.do(reader, "GET", "/b/bk/dir/a", nil); code != 200 || !bytes.Equal(got, body) {
		t.Fatalf("GET with one good replica: %d, %d bytes", code, len(got))
	}
}
