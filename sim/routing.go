package sim

import (
	"context"
	"fmt"

	"storage4/names"
)

// ownerOf returns the index of the node holding the lease of the name's
// shard, or -1 (bucket unknown, or nobody holds it).
func (w *World) ownerOf(bucket, name string) int {
	ctx := context.Background()
	b, err := w.cat.GetBucket(ctx, bucket)
	if err != nil {
		return -1
	}
	s, err := names.Shard(name, uint32(b.Shards))
	if err != nil {
		return -1
	}
	o, ok, err := w.cat.ShardOwner(ctx, bucket, int(s))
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
	return r, checkRouting(sn.idx, d, w.ownerOf(bucket, name), w.nodeNames())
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
// shard's lease holder (holder is its index; -1 when nobody holds the lease
// after the request, e.g. a read of a shard with no lease).
func checkRouting(entry int, d routeCounters, holder int, names []string) error {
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
		if o > 0 && holder != -1 && holder != i {
			return fmt.Errorf("invariant 11: %s executed an object request as owner but the lease holder is %s", names[i], names[holder])
		}
	}
	return nil
}
