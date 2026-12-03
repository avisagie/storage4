package sim

import (
	"context"
	"fmt"

	"storage4/catalogue"

	"storage4/names"
)

// ownerOf returns the index of the node holding the lease of the name's
// shard, or -1 (bucket unknown, or nobody holds it), by the sim's base clock.
func (w *World) ownerOf(bucket, name string) int { return w.ownerSeen(w.cat, bucket, name) }

// ownerSeenBy is ownerOf judged by node i's own clock: lease expiry depends on
// the caller's clock (docs/catalogue.md rule 2), so with clock offsets nodes
// may disagree near an expiry. Equal to ownerOf when the offsets are zero
// (approved 2026-12-03).
func (w *World) ownerSeenBy(i int, bucket, name string) int {
	return w.ownerSeen(w.nodes[i].cat.Catalogue, bucket, name)
}

func (w *World) ownerSeen(cat catalogue.Catalogue, bucket, name string) int {
	ctx := context.Background()
	b, err := cat.GetBucket(ctx, bucket)
	if err != nil {
		return -1
	}
	s, err := names.Shard(name, uint32(b.Shards))
	if err != nil {
		return -1
	}
	o, ok, err := cat.ShardOwner(ctx, bucket, int(s))
	if err != nil || !ok {
		return -1
	}
	for i, sn := range w.nodes {
		if sn.id == o.Node {
			return i
		}
	}
	return -1
}

type routeCounters struct{ forwards, owned, uncertain []uint64 }

func (w *World) routeSnapshot() routeCounters {
	rc := routeCounters{make([]uint64, len(w.nodes)), make([]uint64, len(w.nodes)), make([]uint64, len(w.nodes))}
	for i, sn := range w.nodes {
		if sn.n != nil {
			st := sn.n.DebugState()
			rc.forwards[i], rc.owned[i], rc.uncertain[i] = st.Forwards, st.OwnerRequests, st.UncertainWrites
		}
	}
	return rc
}

// routed sends one client request at an entry node and checks the routing
// invariants of that single request (10, 11).
func (w *World) routed(sn *simNode, method, bucket, name string, body []byte) (response, error) {
	before := w.routeSnapshot()
	r := w.call(sn, method, bucket, name, body)
	after := w.routeSnapshot()
	d := routeCounters{make([]uint64, len(w.nodes)), make([]uint64, len(w.nodes)), make([]uint64, len(w.nodes))}
	w.lastUncertain = false
	for i := range w.nodes {
		d.forwards[i] = after.forwards[i] - before.forwards[i]
		d.owned[i] = after.owned[i] - before.owned[i]
		d.uncertain[i] = after.uncertain[i] - before.uncertain[i]
		if d.uncertain[i] > 0 {
			w.lastUncertain = true
		}
	}
	holder := func(i int) int { return w.ownerSeenBy(i, bucket, name) }
	return r, checkRouting(sn.idx, d, holder, w.nodeNames())
}

func (w *World) nodeNames() []string {
	out := make([]string, len(w.nodes))
	for i, sn := range w.nodes {
		out[i] = sn.name
	}
	return out
}

// checkRouting: invariant 10, a client request is relayed at most once per
// attempt (two attempts at most) and only by the node it entered at; and
// invariant 11, a node executes an object request itself only if it is the
// shard's lease holder (holder(i) is the holder's index as node i sees it by
// its own clock; -1 when nobody holds the lease after the request, e.g. a
// read of a shard with no lease).
func checkRouting(entry int, d routeCounters, holder func(i int) int, names []string) error {
	var total uint64
	for i, f := range d.forwards {
		total += f
		if f > 0 && i != entry {
			return fmt.Errorf("invariant 10: %s relayed a request it did not receive from a client (a forwarded request was forwarded again)", names[i])
		}
	}
	if total > 2 {
		return fmt.Errorf("invariant 10: one client request was relayed %d times (at most 2: first attempt and one retry after a 421)", total)
	}
	for i, o := range d.owned {
		if h := holder(i); o > 0 && h != -1 && h != i {
			return fmt.Errorf("invariant 11: %s executed an object request as owner but the lease holder is %s", names[i], names[h])
		}
	}
	return nil
}
