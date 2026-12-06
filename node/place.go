package node

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"time"

	"storage4/catalogue"
)

// Placement across nodes (docs/replication.md §8): three disks on three
// different nodes when possible, chosen by power of two choices on fill
// ratio; fewer nodes only as a fallback, never fewer than MinReplicaNodes.

// placeDisk is a disk that may take a new replica.
type placeDisk struct {
	ID   catalogue.DiskID
	Node catalogue.NodeID
	Fill float64 // used / capacity; 0 when the disk never reported capacity
	Open int     // open volumes with a replica on it
}

// eligibleDisks selects the disks that may take a new replica now: active,
// on a live node, not suspect, and below the fill cutoff.
func eligibleDisks(disks []catalogue.Disk, live []catalogue.NodeInfo, cutoff float64, suspect func(catalogue.DiskID) bool) []placeDisk {
	alive := map[catalogue.NodeID]bool{}
	for _, ni := range live {
		alive[ni.ID] = true
	}
	var out []placeDisk
	for _, d := range disks {
		if d.State != catalogue.DiskActive || !alive[d.Node] || suspect(d.ID) {
			continue
		}
		fill := 0.0
		if d.CapacityBytes > 0 {
			fill = float64(d.UsedBytes) / float64(d.CapacityBytes)
		}
		if fill >= cutoff {
			continue
		}
		out = append(out, placeDisk{ID: d.ID, Node: d.Node, Fill: fill, Open: d.OpenVolumes})
	}
	return out
}

// placeReplicas chooses k disks. Each replica prefers a node not chosen yet;
// among those it samples two disks and takes the lower fill ratio, then fewer
// open volumes, then a rendezvous hash of (volume, disk). Only when no unused
// node has an eligible disk does it fall back to another disk of a chosen
// node. It fails when fewer than k disks are eligible or the choice would use
// fewer than minNodes nodes. degraded reports that fewer than k nodes are
// used. The result depends only on the candidate set and rnd, not on the
// order of cands.
func placeReplicas(cands []placeDisk, k, minNodes int, vol uint64, rnd func() uint32) (chosen []placeDisk, degraded, ok bool) {
	cs := slices.Clone(cands)
	slices.SortFunc(cs, func(a, b placeDisk) int { return bytesCompare(a.ID[:], b.ID[:]) })
	usedDisk := map[catalogue.DiskID]bool{}
	usedNode := map[catalogue.NodeID]bool{}
	for range k {
		var fresh, any []placeDisk
		for _, d := range cs {
			if usedDisk[d.ID] {
				continue
			}
			any = append(any, d)
			if !usedNode[d.Node] {
				fresh = append(fresh, d)
			}
		}
		pool := fresh
		if len(pool) == 0 {
			pool = any
		}
		if len(pool) == 0 {
			return nil, false, false
		}
		d := pickTwo(pool, vol, rnd)
		chosen = append(chosen, d)
		usedDisk[d.ID], usedNode[d.Node] = true, true
	}
	if len(usedNode) < minNodes {
		return nil, false, false
	}
	return chosen, len(usedNode) < k, true
}

func pickTwo(pool []placeDisk, vol uint64, rnd func() uint32) placeDisk {
	if len(pool) == 1 {
		return pool[0]
	}
	i := int(rnd() % uint32(len(pool)))
	j := int(rnd() % uint32(len(pool)-1))
	if j >= i {
		j++
	}
	a, b := pool[i], pool[j]
	switch {
	case a.Fill < b.Fill:
		return a
	case b.Fill < a.Fill:
		return b
	case a.Open < b.Open:
		return a
	case b.Open < a.Open:
		return b
	case diskHash(vol, a.ID) >= diskHash(vol, b.ID):
		return a
	}
	return b
}

func diskHash(vol uint64, id catalogue.DiskID) uint64 {
	var buf [8 + 16]byte
	binary.BigEndian.PutUint64(buf[:8], vol)
	copy(buf[8:], id[:])
	h := sha256.Sum256(buf[:])
	return binary.BigEndian.Uint64(h[:8])
}

func bytesCompare(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return int(a[i]) - int(b[i])
		}
	}
	return len(a) - len(b)
}

// placementSuspect reports whether a disk is avoided for now: a local disk
// by its own suspectUntil or catalogue state, a remote one by suspects.
func (n *Node) placementSuspect(now time.Time) func(catalogue.DiskID) bool {
	return func(id catalogue.DiskID) bool {
		if d := n.byID[id]; d != nil {
			return !d.placeable(now)
		}
		return n.suspects.suspect(id, now)
	}
}

// place chooses the disks of a new volume (docs/replication.md §8). Without a
// transport only this node's disks are candidates (single-node mode).
func (n *Node) place(ctx context.Context, vol uint64) ([]placeDisk, error) {
	now := n.d.Clock.Now()
	var cands []placeDisk
	if n.d.Transport == nil {
		for _, d := range n.disks {
			if d.placeable(now) {
				d.mu.Lock()
				cands = append(cands, placeDisk{ID: d.id, Node: n.nodeID, Open: d.open})
				d.mu.Unlock()
			}
		}
	} else {
		disks, err := n.d.Catalogue.Disks(ctx)
		if err != nil {
			return nil, err
		}
		live, err := n.d.Catalogue.LiveNodes(ctx)
		if err != nil {
			return nil, err
		}
		// A node that is shutting down takes no new replica (its owners would
		// only have to seal the volume again).
		stay := live[:0:0]
		for _, ni := range live {
			if !(ni.ID == n.nodeID && n.leaving.Load()) && !n.leavers.is(ni.ID, now) {
				stay = append(stay, ni)
			}
		}
		cands = eligibleDisks(disks, stay, n.cfg.PlaceCutoff, n.placementSuspect(now))
		for i := range cands {
			if d := n.byID[cands[i].ID]; d != nil { // our own disks: the live count, not the last heartbeat
				d.mu.Lock()
				cands[i].Open = d.open
				d.mu.Unlock()
			}
		}
	}
	chosen, degraded, ok := placeReplicas(cands, ReplicaCount, n.cfg.MinReplicaNodes, vol, n.randUint32)
	if !ok {
		n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "not enough eligible disks or nodes for a new volume")
		return nil, errNoReplicaSet
	}
	if n.d.Transport != nil {
		if degraded {
			n.d.Alarms.Raise(AlarmDegradedPlacement, Warning, "a new volume's replicas span fewer than three nodes")
		} else {
			n.d.Alarms.Clear(AlarmDegradedPlacement)
		}
	}
	return chosen, nil
}
