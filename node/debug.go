package node

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"
	"storage4/catalogue"
)

// DebugVolume describes one open volume for tests and the simulator.
type DebugVolume struct {
	ID        uint64
	Bucket    string
	Shard     int
	Number    int64
	Committed []int64 // committed length per replica
}

// DebugState is a read-only snapshot of in-memory state, for the simulator
// and tests. It carries IDs and counters only, never file names, metadata or
// keys, and its shape is not stable. Call it while the node is quiescent.
type DebugState struct {
	NodeID      uint16
	OpenVolumes []DebugVolume // sorted by volume ID
	// Forwards counts requests this node relayed to a peer; OwnerRequests
	// counts object requests it executed itself (as the shard owner).
	Forwards, OwnerRequests uint64
	// UncertainWrites counts PUTs that could not read the latest version and
	// stored without dedup (degraded state; design-notes §14, invariant 3).
	UncertainWrites uint64
	// DeferredShards are "bucket/shard" keys whose leftover volumes could
	// not be recovered at Start (replicas unreachable); tick retries them.
	DeferredShards []string
	// Hosted are the replicas this node's replica service holds open for
	// appends on behalf of an owner (closed, sealed or forgotten ones refuse
	// appends: the fence of docs/handover.md §4). Sorted.
	Hosted []DebugReplica
}

// DebugReplica names one replica: a volume on a disk.
type DebugReplica struct {
	Volume uint64
	Disk   catalogue.DiskID
}

// DebugState returns the snapshot.
func (n *Node) DebugState() DebugState {
	st := DebugState{NodeID: uint16(n.nodeID), Forwards: n.cnt.forwards.Load(), OwnerRequests: n.cnt.ownerRequests.Load(), UncertainWrites: n.cnt.uncertainWrites.Load()}
	for _, ov := range n.openVolumes() {
		dv := DebugVolume{ID: ov.id, Bucket: ov.vol.Bucket, Shard: ov.vol.Shard, Number: ov.vol.VolumeNumber}
		for _, r := range ov.reps {
			dv.Committed = append(dv.Committed, r.committed())
		}
		st.OpenVolumes = append(st.OpenVolumes, dv)
	}
	n.deferMu.Lock()
	for k := range n.deferred {
		st.DeferredShards = append(st.DeferredShards, fmt.Sprintf("%s/%d", k.bucket, k.shard))
	}
	n.deferMu.Unlock()
	slices.Sort(st.DeferredShards)
	for _, k := range n.hosted.keys() {
		st.Hosted = append(st.Hosted, DebugReplica{Volume: k.vol, Disk: k.disk})
	}
	slices.SortFunc(st.Hosted, func(a, b DebugReplica) int {
		if c := cmp.Compare(a.Volume, b.Volume); c != 0 {
			return c
		}
		return bytes.Compare(a.Disk[:], b.Disk[:])
	})
	slices.SortFunc(st.OpenVolumes, func(a, b DebugVolume) int {
		switch {
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		}
		return 0
	})
	return st
}
