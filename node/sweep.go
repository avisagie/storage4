package node

import (
	"context"
	"errors"
	"sort"

	"storage4/catalogue"
)

// sweepOrphans is the background takeover sweep (docs/reconcile.md §3 A). A
// shard nobody asks for keeps its dead owner's unsealed volume for ever, so
// every SweepEvery each node looks for the unsealed volumes of dead nodes
// and takes over a few of the shards, exactly as a request would
// (shard.takeOverOrphansLocked: acquire, fence, phase B from tick). Called
// from tick only.
//
// No herd: at most SweepMaxShards shards per sweep and node, preferring the
// shards where this node ranks highest by rendezvous hash, so different
// nodes prefer different shards. Losing the lease race is normal. Which
// shards a node picks never matters for correctness, only for the spread.
func (n *Node) sweepOrphans(ctx context.Context) {
	if n.cfg.SweepDisabled || n.leaving.Load() || n.d.Transport == nil {
		return
	}
	now := n.d.Clock.Now()
	if !n.lastSweep.IsZero() && now.Sub(n.lastSweep) < n.cfg.SweepEvery {
		return
	}
	n.lastSweep = now
	live, err := n.d.Catalogue.LiveNodes(ctx)
	if err != nil {
		return
	}
	disks, err := n.d.Catalogue.Disks(ctx)
	if err != nil {
		return
	}
	dead := map[catalogue.NodeID]bool{}
	for _, d := range disks {
		if d.Node != n.nodeID && !isLive(live, d.Node) {
			dead[d.Node] = true
		}
	}
	deadIDs := make([]catalogue.NodeID, 0, len(dead))
	for id := range dead {
		deadIDs = append(deadIDs, id)
	}
	sort.Slice(deadIDs, func(i, j int) bool { return deadIDs[i] < deadIDs[j] })
	todo := map[shardKey]bool{}
	for _, id := range deadIDs {
		vols, err := n.d.Catalogue.ListNodeUnsealedVolumes(ctx, id)
		if err != nil {
			return
		}
		for _, v := range vols {
			todo[shardKey{v.Bucket, v.Shard}] = true
		}
	}
	keys := make([]shardKey, 0, len(todo))
	for k := range todo {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := rendezvous(keys[i].bucket, keys[i].shard, n.nodeID), rendezvous(keys[j].bucket, keys[j].shard, n.nodeID)
		if a != b {
			return a > b
		}
		if keys[i].bucket != keys[j].bucket {
			return keys[i].bucket < keys[j].bucket
		}
		return keys[i].shard < keys[j].shard
	})
	taken := 0
	for _, k := range keys {
		if taken >= n.cfg.SweepMaxShards {
			return
		}
		if n.takeOverShard(ctx, k) {
			taken++
		}
	}
}

// takeOverShard takes one shard over if it has an unsealed volume of a dead
// node and no live holder. It reports whether it tried (the shard counts
// against the sweep's budget).
func (n *Node) takeOverShard(ctx context.Context, k shardKey) bool {
	b, err := n.bucket(ctx, k.bucket, false)
	if err != nil || b.State == catalogue.BucketDeleted {
		return false // pull-based GC removes the volumes of a deleted bucket
	}
	sh := n.shardOf(b, k.shard)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.leased || sh.handedOver {
		return false
	}
	if err := sh.refreshLocked(ctx); err != nil {
		return false
	}
	if len(sh.orphans) == 0 {
		return false
	}
	n.cnt.sweepTakeovers.Add(1)
	sh.takeOverOrphansLocked(ctx)
	if sh.leased && sh.idleLocked() {
		if err := sh.releaseLocked(ctx); err != nil && !errors.Is(err, catalogue.ErrBucketDeleted) {
			n.d.Logger.Warn("sweep release failed", "err", err.Error())
		}
	}
	return true
}
