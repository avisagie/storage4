package node

import (
	"context"
	"time"

	"storage4/catalogue"
	"storage4/place"
)

// placementSuspect reports whether a disk is avoided for now: a local disk
// by its own suspectUntil or catalogue state, a remote one by suspects.
func (n *Node) placementSuspect(now time.Time) func(catalogue.DiskID) bool {
	return func(id catalogue.DiskID) bool {
		if d := n.local(id); d != nil {
			return !d.placeable(now)
		}
		return n.suspects.suspect(id, now)
	}
}

// place chooses the disks of a new volume (docs/replication.md §8). Without a
// transport only this node's disks are candidates (single-node mode).
func (n *Node) place(ctx context.Context, vol uint64) ([]place.Disk, error) {
	now := n.d.Clock.Now()
	var cands []place.Disk
	if n.d.Transport == nil {
		for _, d := range n.disks {
			if d.placeable(now) {
				d.mu.Lock()
				cands = append(cands, place.Disk{ID: d.id, Node: n.nodeID, Open: d.open})
				d.mu.Unlock()
			}
		}
	} else {
		// Nodes before disks (place.Served).
		live, err := n.d.Catalogue.LiveNodes(ctx)
		if err != nil {
			return nil, err
		}
		disks, err := n.d.Catalogue.Disks(ctx)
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
		cands = place.Eligible(disks, stay, n.cfg.PlaceCutoff, n.placementSuspect(now))
		for i := range cands {
			if d := n.local(cands[i].ID); d != nil { // our own disks: the live count, not the last heartbeat
				d.mu.Lock()
				cands[i].Open = d.open
				d.mu.Unlock()
			}
		}
	}
	chosen, degraded, ok := place.Choose(place.Request{
		Candidates: cands, Want: ReplicaCount, MinNodes: n.cfg.MinReplicaNodes, Volume: vol,
	}, n.randUint32)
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
