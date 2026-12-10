// Package place chooses the disks that take new replicas of a volume
// (docs/replication.md §8). It is pure and is the one rule for both a new
// volume (the node) and a replacement replica (the repair planner, admin/):
// three disks on three different nodes when possible, chosen by power of two
// choices on fill ratio; fewer nodes only as a fallback.
package place

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"

	"storage4/catalogue"
)

// Replicas is the MVP replication factor: every volume lives on this many
// distinct disks.
const Replicas = 3

// Disk is a disk that holds or may take a replica.
type Disk struct {
	ID   catalogue.DiskID
	Node catalogue.NodeID
	Fill float64 // used / capacity; 0 when the disk never reported capacity
	Open int     // open volumes (and pending repairs) with a replica on it
}

// Served reports whether the node includes the disk in its heartbeats: a beat
// stamps the node and the disks it reports with the same time, so a disk it
// leaves out falls behind (docs/tools.md §10). Read the nodes before the
// disks: the other way round, a beat between the two reads would make every
// disk of that node look left behind.
func Served(d catalogue.Disk, n catalogue.NodeInfo) bool {
	return !d.LastSeen.Before(n.LastSeen)
}

// Eligible selects the disks that may take a new replica now: active, served
// by a live node, not suspect, and below the fill cutoff. A nil suspect means
// no disk is suspect.
func Eligible(disks []catalogue.Disk, live []catalogue.NodeInfo, cutoff float64, suspect func(catalogue.DiskID) bool) []Disk {
	alive := map[catalogue.NodeID]catalogue.NodeInfo{}
	for _, ni := range live {
		alive[ni.ID] = ni
	}
	var out []Disk
	for _, d := range disks {
		ni, up := alive[d.Node]
		if d.State != catalogue.DiskActive || !up || !Served(d, ni) || (suspect != nil && suspect(d.ID)) {
			continue
		}
		fill := 0.0
		if d.CapacityBytes > 0 {
			fill = float64(d.UsedBytes) / float64(d.CapacityBytes)
		}
		if fill >= cutoff {
			continue
		}
		out = append(out, Disk{ID: d.ID, Node: d.Node, Fill: fill, Open: d.OpenVolumes})
	}
	return out
}

// Request is one placement.
type Request struct {
	Candidates []Disk
	Existing   []Disk // replicas the volume already has; only ID and Node are used
	Want       int    // replicas to add
	MinNodes   int    // refuse a result whose replicas (old and new) span fewer nodes
	Volume     uint64 // breaks ties
}

// Choose picks req.Want disks. Each replica prefers a node that holds none
// yet; among those it samples two disks and takes the lower fill ratio, then
// fewer open volumes, then a rendezvous hash of (volume, disk). Only when no
// unused node has a candidate does it fall back to another disk of a used
// node. A disk the volume already has is never chosen. It fails when fewer
// than req.Want disks can be chosen or the replicas would span fewer than
// req.MinNodes nodes. degraded reports that two replicas share a node. The
// result depends only on the request's sets and rnd, not on the order of
// the candidates.
func Choose(req Request, rnd func() uint32) (chosen []Disk, degraded, ok bool) {
	cs := slices.Clone(req.Candidates)
	slices.SortFunc(cs, func(a, b Disk) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	usedDisk := map[catalogue.DiskID]bool{}
	usedNode := map[catalogue.NodeID]bool{}
	for _, d := range req.Existing {
		usedDisk[d.ID], usedNode[d.Node] = true, true
	}
	for range req.Want {
		var fresh, other []Disk
		for _, d := range cs {
			if usedDisk[d.ID] {
				continue
			}
			other = append(other, d)
			if !usedNode[d.Node] {
				fresh = append(fresh, d)
			}
		}
		pool := fresh
		if len(pool) == 0 {
			pool = other
		}
		if len(pool) == 0 {
			return nil, false, false
		}
		d := pickTwo(pool, req.Volume, rnd)
		chosen = append(chosen, d)
		usedDisk[d.ID], usedNode[d.Node] = true, true
	}
	if len(usedNode) < req.MinNodes {
		return nil, false, false
	}
	return chosen, len(usedNode) < len(req.Existing)+req.Want, true
}

func pickTwo(pool []Disk, vol uint64, rnd func() uint32) Disk {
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
