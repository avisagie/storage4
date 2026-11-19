package node

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strconv"

	"storage4/catalogue"
)

// OwnerCandidate is a node that may take a new shard, with its current load
// (leased shards plus open volumes, as last reported by heartbeat).
type OwnerCandidate struct {
	Node catalogue.NodeID
	Load int
}

// OwnerPolicy decides which node owns a shard that has no lease and no
// volumes yet (docs/transport.md §2, rule 3). It is the one place where
// ownership of a new shard is chosen, so load balancing and placement are
// controlled by the cluster rather than by how clients spread their requests.
// Implementations must be pure given their inputs: rnd is the only source of
// randomness. cands holds only eligible nodes; ok is false when it is empty.
type OwnerPolicy interface {
	Choose(bucket string, shard int, cands []OwnerCandidate, rnd func() uint32) (node catalogue.NodeID, ok bool)
}

// PowerOfTwo is the default policy: sample two distinct candidates and take
// the less loaded; equal loads are broken by a rendezvous hash of (bucket,
// shard, node), so the answer is deterministic for given samples.
type PowerOfTwo struct{}

// Choose implements OwnerPolicy.
func (PowerOfTwo) Choose(bucket string, shard int, cands []OwnerCandidate, rnd func() uint32) (catalogue.NodeID, bool) {
	switch len(cands) {
	case 0:
		return 0, false
	case 1:
		return cands[0].Node, true
	}
	cs := slices.Clone(cands)
	slices.SortFunc(cs, func(a, b OwnerCandidate) int { return int(a.Node) - int(b.Node) })
	i := int(rnd() % uint32(len(cs)))
	j := int(rnd() % uint32(len(cs)-1))
	if j >= i {
		j++
	}
	a, b := cs[i], cs[j]
	switch {
	case a.Load < b.Load:
		return a.Node, true
	case b.Load < a.Load:
		return b.Node, true
	case rendezvous(bucket, shard, a.Node) >= rendezvous(bucket, shard, b.Node):
		return a.Node, true
	}
	return b.Node, true
}

func rendezvous(bucket string, shard int, n catalogue.NodeID) uint64 {
	h := sha256.Sum256([]byte(bucket + "\x00" + strconv.Itoa(shard) + "\x00" + strconv.Itoa(int(n))))
	return binary.BigEndian.Uint64(h[:8])
}
