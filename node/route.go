package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"storage4/catalogue"
	"storage4/names"
	"storage4/transport"
)

// Forwarding (docs/transport.md). A node that receives an object request for
// a shard owned elsewhere relays it to the owner, one hop at most. Nothing
// here appends or looks anything up: the owner's handler does that.

// errOwnerUnreachable: the node that must serve the shard is not live.
var errOwnerUnreachable = errors.New("node: shard owner unreachable")

type routeEntry struct {
	target catalogue.NodeID
	until  time.Time
}

type routeCache struct {
	mu sync.Mutex
	m  map[shardKey]routeEntry
}

func (c *routeCache) get(k shardKey, now time.Time) (catalogue.NodeID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[k]
	if !ok || !now.Before(e.until) {
		return 0, false
	}
	return e.target, true
}

func (c *routeCache) put(k shardKey, t catalogue.NodeID, until time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[shardKey]routeEntry{}
	}
	c.m[k] = routeEntry{t, until}
}

func (c *routeCache) drop(k shardKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.m, k)
}

// leaverSet remembers peers that answered 421 "leaving": new shards are not
// allocated to them for a while, so the retry of a write does not land on the
// same node again (and many writers do not all pick it in turn).
type leaverSet struct {
	mu    sync.Mutex
	until map[catalogue.NodeID]time.Time
}

func (s *leaverSet) mark(id catalogue.NodeID, until time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.until == nil {
		s.until = map[catalogue.NodeID]time.Time{}
	}
	s.until[id] = until
}

func (s *leaverSet) is(id catalogue.NodeID, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.until[id]
	if ok && !now.Before(u) {
		delete(s.until, id)
		return false
	}
	return ok
}

// internalHandler is what the transport delivers forwarded requests to.
func (n *Node) internalHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Replica traffic of a stopping node answers 503 (replica
		// unavailable); a forwarded object request 421.
		if !n.enter(w, !strings.HasPrefix(r.URL.Path, replicaPrefix)) {
			return
		}
		defer n.inflight.Done()
		if n.cfg.InternalToken != "" {
			want := sha256.Sum256([]byte("Bearer " + n.cfg.InternalToken))
			got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
			if subtle.ConstantTimeCompare(want[:], got[:]) != 1 {
				plain(w, http.StatusUnauthorized, "unauthorized")
				return
			}
		}
		if strings.HasPrefix(r.URL.Path, replicaPrefix) {
			n.serveReplica(w, r)
			return
		}
		if expired(r, n.d.Clock.Now()) {
			// The forwarder gave up on this request: executing it now could
			// store a version after a newer one the client already saw
			// acknowledged. Nobody reads this answer.
			n.cnt.forwardExpired.Add(1)
			plain(w, http.StatusServiceUnavailable, "forward deadline passed")
			return
		}
		n.dispatch(&internalWriter{w}, r, true)
	})
}

// internalWriter marks the response writer of a forwarded request, so that
// fail can answer differently to a peer than to a client.
type internalWriter struct{ http.ResponseWriter }

// Unwrap lets http.ResponseController reach the underlying writer.
// expired reports whether a forwarded request's deadline (DeadlineHeader)
// has passed at now. A request without the header has no deadline.
func expired(r *http.Request, now time.Time) bool {
	v := r.Header.Get(transport.DeadlineHeader)
	if v == "" {
		return false
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return true // malformed: refuse rather than guess
	}
	return now.UnixMilli() > ms
}

func (w *internalWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// peerOnly reports whether w answers a forwarding peer.
func peerOnly(w http.ResponseWriter) bool { _, ok := w.(*internalWriter); return ok }

// resolve returns the node that must serve (bucket, shard). Rules, in order
// (docs/transport.md §2): the lease holder; the node that wrote the shard's
// volumes; for a shard with neither, the allocation policy's choice. On the
// owner side (forwarded) the last rule is "me": the sender already chose.
// Only PUT triggers the allocation decision.
func (n *Node) resolve(ctx context.Context, b catalogue.Bucket, idx int, write, forwarded, fresh bool) (catalogue.NodeID, error) {
	key := shardKey{b.Name, idx}
	now := n.d.Clock.Now()
	// We hold the lease: we are the owner, no catalogue read needed.
	if n.holdsLease(key) {
		return n.nodeID, nil
	}
	if !forwarded && !fresh {
		if t, ok := n.routes.get(key, now); ok {
			return t, nil
		}
	}
	cat := n.d.Catalogue
	// Only other nodes are cached. "Myself" is never cached: after we give
	// the lease up, another node may take the shard, and a cached "me" would
	// make us serve it from stale state (found by the simulator, seed 1920).
	remember := func(t catalogue.NodeID) (catalogue.NodeID, error) {
		if t != n.nodeID {
			n.routes.put(key, t, now.Add(n.cfg.LeaseTTL/3))
		}
		return t, nil
	}
	o, held, err := cat.ShardOwner(ctx, b.Name, idx)
	if err != nil {
		return 0, err
	}
	if held {
		return remember(o.Node)
	}
	vols, err := cat.ListShardVolumes(ctx, b.Name, idx)
	if err != nil {
		return 0, err
	}
	live, err := cat.LiveNodes(ctx)
	if err != nil {
		return 0, err
	}
	// Rule 2 applies while the shard has a volume that is not sealed: its
	// owner finishes it, as long as that owner is live. Once every volume is
	// sealed its replicas are readable from any node, so with a transport the
	// shard is free like a new one (docs/replication.md §7). A dead owner's
	// shard is free as well: whoever serves it next takes the lease and
	// recovers the dead owner's volumes (takeover, docs/handover.md §3).
	if len(vols) > 0 && (n.d.Transport == nil || !allSealed(vols)) {
		t := catalogue.NodeID(uint64(vols[0].ID) >> 48) // newest volume first; the node part of its ID
		switch {
		case t == n.nodeID || isLive(live, t):
			return remember(t)
		case n.d.Transport == nil:
			return 0, errOwnerUnreachable
		}
	}
	// A shard with no lease and no volume a live node is writing. The answer
	// is not cached: it is only a decision for the next write, and once that
	// write has created the lease or a volume, rules 1 and 2 take over. A read
	// stays here: it finds sealed volumes from any node, and takes the shard
	// over if a dead owner left a volume unsealed (shard.takeOverOrphansLocked).
	if forwarded || !write {
		return n.nodeID, nil
	}
	disks, err := cat.Disks(ctx)
	if err != nil {
		return 0, err
	}
	usable := map[catalogue.NodeID]int{}
	for _, d := range disks {
		if d.State == catalogue.DiskActive {
			usable[d.Node]++
		}
	}
	// Load is the number of open volumes the node writes as owner, from its
	// last heartbeat (not the volumes its disks host: replica hosting is a
	// different resource, docs/transport.md §8).
	var cands []OwnerCandidate
	leaving := n.leaving.Load()
	for _, ni := range live {
		if ni.ID == n.nodeID && leaving || n.leavers.is(ni.ID, now) {
			continue // a node that is shutting down gets no new shard
		}
		if usable[ni.ID] >= ReplicaCount {
			cands = append(cands, OwnerCandidate{Node: ni.ID, Load: ni.OwnedVolumes})
		}
	}
	policy := n.d.OwnerPolicy
	if policy == nil {
		policy = PowerOfTwo{}
	}
	t, ok := policy.Choose(b.Name, idx, cands, n.randUint32)
	if !ok {
		t = n.nodeID // nobody eligible: our own handler reports the shortage
	}
	return t, nil
}

// holdsLease reports whether this node holds the shard's lease.
func (n *Node) holdsLease(k shardKey) bool {
	n.mu.Lock()
	sh := n.shards[k]
	n.mu.Unlock()
	if sh == nil {
		return false
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	// Past leaseUntil the lease may be another node's by now: resolve through
	// the catalogue like any other node (docs/handover.md §5).
	return sh.leased && sh.leaseValid(n.d.Clock.Now())
}

func allSealed(vols []catalogue.Volume) bool {
	for _, v := range vols {
		if v.State != catalogue.VolumeSealed {
			return false
		}
	}
	return true
}

func isLive(live []catalogue.NodeInfo, id catalogue.NodeID) bool {
	for _, ni := range live {
		if ni.ID == id {
			return true
		}
	}
	return false
}

// routeObject sends an object request to its owner if that is another node.
// It reports whether it answered the request; false means "serve it here".
func (n *Node) routeObject(w http.ResponseWriter, r *http.Request, bucket, name string, forwarded bool) bool {
	return n.route(w, r, bucket, name, forwarded, nil)
}

// route is routeObject; a non-nil pre carries a PUT body already buffered by
// the local handler, which found the shard handed over and wants the request
// served elsewhere: it is never served here (docs/handover.md §12 item 8).
func (n *Node) route(w http.ResponseWriter, r *http.Request, bucket, name string, forwarded bool, pre *pendingBody) bool {
	if n.d.Transport == nil {
		if pre != nil {
			retryLater(w, http.StatusServiceUnavailable, "unavailable")
			return true
		}
		return false
	}
	ctx := r.Context()
	b, err := n.bucket(ctx, bucket, r.Method == http.MethodPut)
	switch {
	case errors.Is(err, catalogue.ErrBucketNotFound), err == nil && b.State == catalogue.BucketDeleted:
		return false // the local handler reports the bucket's state (404, 410)
	case err != nil:
		// Without the bucket we cannot tell who owns the shard; do not
		// guess and serve it here.
		n.fail(w, err)
		return true
	}
	si, err := names.Shard(name, uint32(b.Shards))
	if err != nil {
		return false
	}
	idx := int(si)
	pb := pre // a PUT body is read once, however many attempts follow
	if pb == nil {
		pb = &pendingBody{}
	}
	defer pb.free(n)
	for attempt := range 2 {
		target, err := n.resolve(ctx, b, idx, r.Method == http.MethodPut || r.Method == http.MethodDelete, forwarded, attempt > 0 || pre != nil)
		if err != nil {
			n.fail(w, err)
			return true
		}
		if target == n.nodeID {
			if pre != nil {
				retryLater(w, http.StatusServiceUnavailable, "unavailable") // nobody else can take it
				return true
			}
			if pb.loaded {
				// A retry that resolved to us after the first attempt was
				// relayed: the request body was consumed into pb, so the
				// local handler reads the buffered copy (simulator race
				// steps, 2026-12-03: a 0-byte version was acknowledged).
				r.Body = io.NopCloser(bytes.NewReader(pb.data))
			}
			return false
		}
		if forwarded {
			n.cnt.misdirected.Add(1)
			plain(w, http.StatusMisdirectedRequest, "misdirected")
			return true
		}
		switch n.relay(w, r, target, b.Name, idx, pb) {
		case relayDone:
			return true
		case relayMisdirected:
			continue
		}
	}
	retryLater(w, http.StatusServiceUnavailable, "unavailable")
	return true
}

// pendingBody holds a PUT body that was read for forwarding and the memory
// budget reserved for it, until the request ends.
type pendingBody struct {
	data     []byte
	loaded   bool
	reserved int64
}

func (p *pendingBody) free(n *Node) {
	if p.reserved > 0 {
		n.budget.release(p.reserved)
		p.reserved = 0
	}
}

type relayResult int

const (
	relayDone relayResult = iota
	relayMisdirected
)

var hopByHop = []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"}

// relay forwards r to target and copies the answer to w.
func (n *Node) relay(w http.ResponseWriter, r *http.Request, target catalogue.NodeID, bucket string, idx int, pb *pendingBody) relayResult {
	req := &transport.Request{Method: r.Method, Path: r.URL.EscapedPath(), Header: r.Header.Clone()}
	for _, h := range hopByHop {
		req.Header.Del(h)
	}
	req.Header.Del("Authorization")
	req.Header.Del(transport.ForwardedHeader)
	req.Header.Del("Content-Length") // the transport sets it from the body (a rebuilt multipart body differs)
	req.Header.Set(transport.DeadlineHeader, strconv.FormatInt(n.d.Clock.Now().Add(n.cfg.ForwardTimeout).UnixMilli(), 10))
	if n.cfg.InternalToken != "" {
		req.Header.Set("Authorization", "Bearer "+n.cfg.InternalToken)
	}
	if r.Method == http.MethodPut && pb.loaded {
		req.Body = pb.data // a retry after 421: the client's body is already consumed
	} else if r.Method == http.MethodPut {
		// Buffer the body under the memory budget, as the owner will again
		// under its own (the body crosses the network twice, design-notes §9).
		// The owner enforces the exact limits and validates Content-Digest.
		limit := int64(maxRequestBytes)
		reserve := limit
		if cl := r.ContentLength; cl > limit {
			n.cnt.putsRejected.Add(1)
			n.fail(w, errTooLarge)
			return relayDone
		} else if cl >= 0 {
			reserve = cl
		}
		if !n.budget.tryAcquire(reserve) {
			n.cnt.putsRejected.Add(1)
			n.fail(w, errBudget)
			return relayDone
		}
		pb.reserved = reserve
		body, err := readBody(r.Body, limit, reserve)
		if err == nil && r.ContentLength >= 0 && int64(len(body)) != r.ContentLength {
			err = errBadRequest // truncated body
		}
		if err != nil {
			n.cnt.putsRejected.Add(1)
			n.fail(w, err)
			return relayDone
		}
		pb.data, pb.loaded = body, true
		req.Body = body
	}
	n.cnt.forwards.Add(1)
	resp, err := n.d.Transport.Forward(r.Context(), target, req)
	if errors.Is(err, transport.ErrRefused) {
		// The target never saw the request (it stopped, so a cached route
		// is stale): safe to re-resolve, as after a 421 (docs/transport.md §3).
		n.cnt.forwardErrors.Add(1)
		n.routes.drop(shardKey{bucket, idx})
		return relayMisdirected
	}
	if err != nil {
		// The outcome is unknown: for a PUT the owner may have stored it.
		// The client retries; dedup answers 200 if it landed.
		n.cnt.forwardErrors.Add(1)
		n.routes.drop(shardKey{bucket, idx})
		n.d.Logger.Warn("forward failed", "to", int(target), "err", err.Error())
		retryLater(w, http.StatusServiceUnavailable, "unavailable")
		return relayDone
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.Status == http.StatusMisdirectedRequest {
		if resp.Header.Get(transport.LeavingHeader) != "" {
			n.leavers.mark(target, n.d.Clock.Now().Add(n.cfg.LeaseTTL))
		}
		n.cnt.misdirected.Add(1)
		n.routes.drop(shardKey{bucket, idx})
		return relayMisdirected
	}
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	for _, h := range hopByHop {
		w.Header().Del(h)
	}
	w.WriteHeader(resp.Status)
	if r.Method != http.MethodHead {
		if _, err := io.Copy(w, resp.Body); err != nil {
			// The owner aborted or the link broke after we started
			// answering: do not let the client believe the body is whole.
			panic(http.ErrAbortHandler)
		}
	}
	return relayDone
}
