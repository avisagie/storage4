package node

import (
	"testing"
	"time"
)

func TestPlacementSuspectLocalAndRemote(t *testing.T) {
	c := newCluster(t, 2)
	n := c.nodes[0]
	now := c.clk.Now()
	local, remote := n.disks[0].id, c.nodes[1].disks[0].id
	isSuspect := n.placementSuspect(now)
	if isSuspect(local) || isSuspect(remote) {
		t.Fatal("fresh disks are not suspect")
	}
	n.disks[0].markSuspect(now)
	n.suspects.mark(remote, now)
	isSuspect = n.placementSuspect(now)
	if !isSuspect(local) || !isSuspect(remote) {
		t.Fatal("marked disks must be suspect")
	}
	if n.placementSuspect(now.Add(suspectFor + time.Second))(remote) {
		t.Fatal("suspicion must expire")
	}
}
