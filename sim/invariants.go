package sim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"slices"
	"strings"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/node"
	"storage4/volume"
)

// CheckAll runs every invariant check. It must be called at quiescence.
func (w *World) CheckAll() error {
	if err := w.checkLeases(); err != nil {
		return err
	}
	if err := w.checkVolumes(); err != nil {
		return err
	}
	if err := w.checkPlacement(); err != nil {
		return err
	}
	if err := w.checkFenced(); err != nil {
		return err
	}
	if err := w.checkDeleted(); err != nil {
		return err
	}
	if err := w.checkGC(); err != nil {
		return err
	}
	if w.full || w.stepNo%sweepEvery == 0 {
		return w.sweep()
	}
	return nil
}

// checkLeases: invariant 4. Every open volume is held by the node that holds
// the shard's lease, and no shard or volume has two writers.
func (w *World) checkLeases() error {
	ctx := context.Background()
	byShard := map[string]string{}
	byVol := map[uint64]string{}
	seen := map[uint64]int64{}
	defer func() { w.unleased = seen }()
	for _, sn := range w.nodes {
		if sn.n == nil {
			continue
		}
		for _, v := range sn.n.DebugState().OpenVolumes {
			if prev, dup := byVol[v.ID]; dup {
				return fmt.Errorf("invariant 5: volume %016x has two active writers (%s, %s)", v.ID, prev, sn.name)
			}
			byVol[v.ID] = sn.name
			sk := fmt.Sprintf("%s/%d", v.Bucket, v.Shard)
			if prev, dup := byShard[sk]; dup {
				return fmt.Errorf("invariant 4: shard %s has open volumes on two nodes (%s, %s)", sk, prev, sn.name)
			}
			byShard[sk] = sn.name
			o, ok, err := w.cat.ShardOwner(ctx, v.Bucket, v.Shard)
			if err != nil {
				return err
			}
			switch {
			case ok && o.Node != sn.id:
				return fmt.Errorf("invariant 4: %s has volume %016x open on shard %s but node %v holds the lease", sn.name, v.ID, sk, o.Node)
			case !ok && w.inDeleteWindow(v.Bucket):
				// Deleted a moment ago: the catalogue cleared the lease at once,
				// the owner's local lease and bucket cache run out within one
				// lease TTL (docs/reconcile.md §6). Not a violation yet.
			case !ok:
				// Nobody holds the lease (expired during an outage). The
				// volume may stay open, but must not grow: no append without
				// a valid lease. Lease loss with an open volume is
				// milestone 7d; until then this is the property that holds.
				tot := slices.Max(v.Committed)
				if prev, was := w.unleased[v.ID]; was && tot > prev {
					return fmt.Errorf("invariant 4: %s appended to volume %016x on shard %s while nobody held the lease", sn.name, v.ID, sk)
				}
				seen[v.ID] = tot
			}
		}
	}
	return nil
}

type replicaFile struct {
	disk catalogue.DiskID
	data []byte
}

// readFile reads a whole file straight from the disk, bypassing fault injection.
func readFile(m *disk.Mem, path string) ([]byte, error) {
	f, err := m.OpenFile(path, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if size > 0 {
		if _, err := f.ReadAt(buf, 0); err != nil && err != io.EOF {
			return nil, err
		}
	}
	return buf, nil
}

// checkVolumes: invariants 5 and 7 plus immutability of sealed volumes.
func (w *World) checkVolumes() error {
	ctx := context.Background()
	open := map[uint64]debugVol{}
	for _, sn := range w.nodes {
		if sn.n == nil {
			continue
		}
		for _, v := range sn.n.DebugState().OpenVolumes {
			open[v.ID] = debugVol{min: slices.Min(v.Committed)}
		}
	}
	for _, b := range w.buckets {
		bk, err := w.cat.GetBucket(ctx, b)
		if err != nil || bk.State == catalogue.BucketDeleted {
			continue // not created yet
		}
		for s := range bk.Shards {
			vols, err := w.cat.ListShardVolumes(ctx, b, s)
			if err != nil {
				return err
			}
			for _, v := range vols {
				if err := w.checkVolume(b, v, open); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// sweepEvery: reading every acknowledged name back costs most of a step, so
// it runs every few steps (and always at the end of a run, and after every
// restart through the GETs of the workload itself).
const sweepEvery = 4

const recheckEvery = 25

type debugVol struct{ min int64 }

func (w *World) checkVolume(bucket string, v catalogue.Volume, open map[uint64]debugVol) error {
	// A sealed volume is immutable: after a full check it is re-read only
	// every recheckEvery steps (and in the final full check).
	if v.State == catalogue.VolumeSealed && !w.full {
		if last, ok := w.sealedChecked[v.ID]; ok && w.stepNo-last < recheckEvery {
			return nil
		}
	}
	if v.State == catalogue.VolumeSealed {
		w.sealedChecked[v.ID] = w.stepNo
	}
	var files []replicaFile
	for _, r := range v.Replicas {
		if r.State != catalogue.ReplicaOK {
			continue
		}
		m := w.diskMem[r.Disk]
		data, err := readFile(m, volume.Path(bucket, uint64(v.ID)))
		if err != nil {
			// A sealed volume with records must have every ok replica. An
			// unsealed one may list a replica that was never created (its
			// creation failed while the host was unreachable); recovery marks
			// it once the host answers.
			if v.State != catalogue.VolumeSealed || v.RecordCount == 0 {
				continue
			}
			return fmt.Errorf("volume %016x: replica on %x unreadable: %w", v.ID, r.Disk[:2], err)
		}
		files = append(files, replicaFile{r.Disk, data})
	}
	for _, f := range files {
		res, err := checkSeqs(f.data)
		if err != nil {
			return fmt.Errorf("invariant 5: volume %016x replica %x: %w", v.ID, f.disk[:2], err)
		}
		if v.State == catalogue.VolumeSealed && v.RecordCount > 0 {
			if !res.Sealed || res.Seal == nil || int64(res.Seal.CommittedLength) != v.CommittedLength || res.Seal.RecordCount != v.RecordCount {
				return fmt.Errorf("invariant 7: sealed volume %016x replica %x does not end in the seal the catalogue recorded (scan sealed=%v end=%d size=%d, catalogue committed=%d records=%d epoch=%d)",
					uint64(v.ID), f.disk[:2], res.Sealed, res.End, len(f.data), v.CommittedLength, v.RecordCount, v.Epoch)
			}
		}
	}
	switch v.State {
	case catalogue.VolumeSealed:
		for _, f := range files {
			// CLAUDE.md: replicas agree up to the committed length. The seal
			// record that follows is compared by SealRecordsAgree (reported,
			// not asserted: see docs/sim.md "Findings").
			cl := int(v.CommittedLength)
			if v.RecordCount == 0 || len(f.data) < cl || len(files[0].data) < cl {
				continue
			}
			if !bytes.Equal(f.data[:cl], files[0].data[:cl]) {
				return fmt.Errorf("invariant 7: sealed volume %016x (epoch %d, %d records, committed %d): replicas %x and %x differ below the committed length (%s)", v.ID, v.Epoch, v.RecordCount, v.CommittedLength, files[0].disk[:2], f.disk[:2], describeDiff(files[0].data, f.data))
			}
			key := fmt.Sprintf("%x/%x", v.ID, f.disk)
			h := sha256.Sum256(f.data)
			if prev, seen := w.sealedHash[key]; seen && prev != h {
				return fmt.Errorf("sealed volume %016x replica %x changed after sealing (restarted owner appended or wrote)", v.ID, f.disk[:2])
			}
			w.sealedHash[key] = h
		}
	case catalogue.VolumeOpen:
		if ov, ok := open[uint64(v.ID)]; ok {
			for _, f := range files {
				if int64(len(f.data)) < ov.min {
					return fmt.Errorf("invariant 7: open volume %016x replica %x shorter (%d) than committed length %d", v.ID, f.disk[:2], len(f.data), ov.min)
				}
				if !bytes.Equal(f.data[:ov.min], files[0].data[:ov.min]) {
					return fmt.Errorf("invariant 7: open volume %016x: replicas %x and %x differ below the committed length", v.ID, files[0].disk[:2], f.disk[:2])
				}
			}
		}
	}
	return nil
}

// checkSeqs scans a volume file's valid prefix and checks that seqs strictly
// increase (a seq is never reused; nonce = volume ID || seq).
func checkSeqs(data []byte) (volume.ScanResult, error) {
	m := disk.NewMem(disk.MemOptions{})
	f, err := m.OpenFile("v", disk.Write|disk.Create)
	if err != nil {
		return volume.ScanResult{}, err
	}
	if _, err := f.WriteAt(data, 0); err != nil {
		return volume.ScanResult{}, err
	}
	if len(data) < 64 {
		return volume.ScanResult{}, nil // header not complete: nothing to check yet
	}
	last := uint32(0)
	first := true
	return volume.Scan(f, func(r volume.Rec) error {
		if !first && r.Seq <= last {
			return fmt.Errorf("seq %d follows %d", r.Seq, last)
		}
		first, last = false, r.Seq
		return nil
	})
}

// checkRestarted: invariant 6. Right after a node restart, no volume it
// owned may still be open or sealing, and the volumes it had open are sealed
// (it sealed them rather than resuming).
func (w *World) checkRestarted(sn *simNode, hadOpen map[uint64]bool) error {
	ctx := context.Background()
	ds := sn.n.DebugState()
	// A volume whose replicas were all unreachable stays unsealed (it is never
	// resumed); the node must know and retry it (DeferredShards).
	deferred := ds.DeferredShards
	for _, st := range ds.OpenVolumes {
		if hadOpen[st.ID] {
			return fmt.Errorf("invariant 6: %s resumed volume %016x after a restart", sn.name, st.ID)
		}
	}
	for _, b := range w.buckets {
		bk, err := w.cat.GetBucket(ctx, b)
		if err != nil || bk.State == catalogue.BucketDeleted {
			continue
		}
		for s := range bk.Shards {
			vols, err := w.cat.ListShardVolumes(ctx, b, s)
			if err != nil {
				return err
			}
			for _, v := range vols {
				if catalogue.NodeID(uint64(v.ID)>>48) == sn.id && v.State != catalogue.VolumeSealed &&
					!slices.Contains(deferred, fmt.Sprintf("%s/%d", v.Bucket, v.Shard)) {
					return fmt.Errorf("invariant 6: after restart %s left volume %016x in state %s without deferring its recovery", sn.name, uint64(v.ID), v.State)
				}
			}
		}
	}
	return nil
}

// describeDiff says where and how two replica files differ.
func describeDiff(a, b []byte) string {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return fmt.Sprintf("lengths %d and %d, first difference at offset %d", len(a), len(b), i)
}

// checkSettled: after faults stop, every unsealed volume is an open volume of
// a live node (its owner is writing it); leftovers were recovered.
func (w *World) checkSettled() error {
	ctx := context.Background()
	open := map[uint64]bool{}
	for _, sn := range w.nodes {
		if sn.n == nil {
			continue
		}
		for _, v := range sn.n.DebugState().OpenVolumes {
			open[v.ID] = true
		}
	}
	for _, b := range w.buckets {
		bk, err := w.cat.GetBucket(ctx, b)
		if err != nil || bk.State == catalogue.BucketDeleted {
			continue
		}
		for s := range bk.Shards {
			vols, err := w.cat.ListShardVolumes(ctx, b, s)
			if err != nil {
				return err
			}
			for _, v := range vols {
				if v.State == catalogue.VolumeSealed || open[uint64(v.ID)] {
					continue
				}
				if d := w.downNode(); d != nil && v.ID.Node() == d.id {
					// Invariant 13: a dead owner's volume is taken over by the
					// nodes' own sweep, with no request touching the shard
					// (docs/reconcile.md §3 A).
					if !w.hasLiveReplica(v) {
						// No usable replica is on a live node: nobody can take
						// the volume over until the dead node returns (approved
						// 2026-12-04; seed 801, all replicas on the owner's
						// own disks after degraded placement).
						continue
					}
					return fmt.Errorf("invariant 13: volume %016x of %s/%d of dead node %s is still %s after its shard was served (no takeover)", uint64(v.ID), b, s, d.name, v.State)
				}
				if w.waitsForDownNode(v) {
					continue
				}
				return fmt.Errorf("liveness: volume %016x of %s/%d is still %s after the faults stopped", uint64(v.ID), b, s, v.State)
			}
		}
	}
	return nil
}

// checkPlacement: a volume's replicas span three nodes, unless its owner raised
// degraded-placement (fewer than three nodes had eligible disks when it was
// opened, e.g. one was being killed). Each volume is checked once.
func (w *World) checkPlacement() error {
	ctx := context.Background()
	for _, b := range w.buckets {
		bk, err := w.cat.GetBucket(ctx, b)
		if err != nil || bk.State == catalogue.BucketDeleted {
			continue
		}
		for s := range bk.Shards {
			vols, err := w.cat.ListShardVolumes(ctx, b, s)
			if err != nil {
				return err
			}
			for _, v := range vols {
				if w.placeChecked[v.ID] {
					continue
				}
				w.placeChecked[v.ID] = true
				nodes := map[byte]bool{}
				for _, r := range v.Replicas {
					nodes[r.Disk[0]] = true // sim disk IDs start with the node index + 1
				}
				if len(nodes) >= 3 {
					continue
				}
				owner := w.nodeByID(v.ID.Node())
				if owner == nil || owner.alarm.count(node.AlarmDegradedPlacement) == 0 {
					return fmt.Errorf("placement: volume %016x spans %d node(s) and its owner never raised degraded-placement", uint64(v.ID), len(nodes))
				}
			}
		}
	}
	return nil
}

func (w *World) nodeByID(id catalogue.NodeID) *simNode {
	for _, sn := range w.nodes {
		if sn.id == id {
			return sn
		}
	}
	return nil
}

// waitsForDownNode: every usable replica of v is on the node that stays
// down, and v's (live) owner has deferred its recovery. The volume cannot be
// sealed until that node returns and must not be recorded empty, so it
// legitimately stays unsealed (approved 2026-12-04).
func (w *World) waitsForDownNode(v catalogue.Volume) bool {
	d := w.downNode()
	if d == nil {
		return false
	}
	onDown := false
	for _, r := range v.Replicas {
		host := w.nodes[int(r.Disk[0])-1] // sim disk IDs start with node index + 1
		switch {
		case host == d && r.State == catalogue.ReplicaOK:
			onDown = true
		case r.State == catalogue.ReplicaOK:
			return false // a reachable usable replica: it should have been sealed
		}
	}
	owner := w.nodeByID(v.ID.Node())
	if !onDown || owner == nil || owner.n == nil {
		return false
	}
	return slices.Contains(owner.n.DebugState().DeferredShards, fmt.Sprintf("%s/%d", v.Bucket, v.Shard))
}

// hasLiveReplica reports whether v has a usable replica on a running node.
func (w *World) hasLiveReplica(v catalogue.Volume) bool {
	for _, r := range v.Replicas {
		if r.State == catalogue.ReplicaOK && w.nodes[int(r.Disk[0])-1].n != nil {
			return true
		}
	}
	return false
}

// checkFenced: invariant 14, "fenced before the new owner writes" (CLAUDE.md;
// docs/handover.md §4). In one shard, no two volumes of different nodes may
// both be writable: every replica open for appends (the owner's process has
// the volume open, and every replica on another node is open in that host's
// replica service). A fenced volume has at least one replica that refuses.
// Two volumes of one node are the single-writer rule's concern (a pending
// volume next to the open one), not handover's.
func (w *World) checkFenced() error {
	ctx := context.Background()
	ownerOpen := map[uint64]bool{}
	hosted := map[node.DebugReplica]bool{}
	for _, sn := range w.nodes {
		if sn.n == nil {
			continue
		}
		st := sn.n.DebugState()
		for _, v := range st.OpenVolumes {
			ownerOpen[v.ID] = true
		}
		for _, r := range st.Hosted {
			hosted[r] = true
		}
	}
	for _, b := range w.buckets {
		bk, err := w.cat.GetBucket(ctx, b)
		if err != nil || bk.State == catalogue.BucketDeleted {
			continue
		}
		for s := range bk.Shards {
			vols, err := w.cat.ListShardVolumes(ctx, b, s)
			if err != nil {
				return err
			}
			if err := unfenced(b, s, vols, ownerOpen, hosted); err != nil {
				return err
			}
		}
	}
	return nil
}

// unfenced is the decision of checkFenced for one shard (pure, so the
// negative test can feed it a missing fence directly).
func unfenced(bucket string, shard int, vols []catalogue.Volume, ownerOpen map[uint64]bool, hosted map[node.DebugReplica]bool) error {
	writable := map[catalogue.NodeID]uint64{}
	for _, v := range vols {
		if v.State == catalogue.VolumeSealed || !ownerOpen[uint64(v.ID)] {
			continue
		}
		all := true
		for _, r := range v.Replicas {
			if int(r.Disk[0]) == int(v.ID.Node()) {
				continue // on the owner's own disk: open while the owner has it open
			}
			if !hosted[node.DebugReplica{Volume: uint64(v.ID), Disk: r.Disk}] {
				all = false
			}
		}
		if all {
			writable[v.ID.Node()] = uint64(v.ID)
		}
	}
	if len(writable) > 1 {
		return fmt.Errorf("invariant 14: %s/%d has writable volumes of %d nodes %v (not fenced before the new owner wrote)", bucket, shard, len(writable), writable)
	}
	return nil
}

// checkDeleted: invariant 8 (docs/reconcile.md §6). A deleted bucket gets no
// new volume: the catalogue cleared its leases, so no node can open one.
func (w *World) checkDeleted() error {
	ctx := context.Background()
	for b, d := range w.deleted {
		for s, want := range d.volumes {
			vols, err := w.cat.ListShardVolumes(ctx, b, s)
			if err != nil {
				return err
			}
			if len(vols) != want {
				return fmt.Errorf("invariant 8: deleted bucket %s shard %d has %d volumes, %d at the delete (a volume was opened after it)", b, s, len(vols), want)
			}
		}
	}
	return nil
}

// checkGC: invariant 8, GC side (docs/reconcile.md §6). Nothing but the
// files of a bucket the catalogue records as deleted ever lands in a disk's
// trash, and a directory the catalogue does not know stays exactly as it
// was. (The existing volume checks see a live bucket's files vanish.)
func (w *World) checkGC() error {
	ctx := context.Background()
	// The read-only report (docs/reconcile.md §3 C) finds no volume file the
	// catalogue does not know: an owner registers a volume before its
	// replicas are created, and nothing in the sim plants one.
	for _, sn := range w.nodes {
		if sn.n == nil {
			continue
		}
		if g := sn.n.Metrics().Snapshot().Gauges["unknown_volumes"]; g != 0 {
			return fmt.Errorf("reconcile report: %s found %d volume files unknown to the catalogue", sn.name, g)
		}
	}
	for id, m := range w.diskMem {
		ents, err := m.ReadDir(".trash")
		if err == nil {
			for _, e := range ents {
				i := strings.LastIndexByte(e, '.')
				if i <= 0 {
					return fmt.Errorf("invariant 8: unparsable trash entry %q on a disk", e)
				}
				b, err := w.cat.GetBucket(ctx, e[:i])
				if err != nil || b.State != catalogue.BucketDeleted {
					return fmt.Errorf("invariant 8: GC moved the files of bucket %q, which the catalogue does not record as deleted, to the trash of disk %x", e[:i], id[:2])
				}
			}
		}
		if _, err := m.Stat(ghostDir); err == nil {
			data, err := readFile(m, ghostDir+"/0000000000000001.vol")
			if err != nil || string(data) != "not a volume of any bucket" {
				return fmt.Errorf("invariant 8: the unknown directory %q was touched (err %v)", ghostDir, err)
			}
		}
	}
	return nil
}

// checkGCSettled: invariant 15, GC liveness. After the faults stopped and a
// retention plus a few passes went by, no directory of a deleted bucket and
// no trash entry of one is left on any disk of a live node.
func (w *World) checkGCSettled() error {
	ctx := context.Background()
	for _, sn := range w.nodes {
		if sn.n == nil {
			continue // a node that is down cannot run its GC
		}
		for d, m := range sn.mems {
			for b := range w.deleted {
				if bk, err := w.cat.GetBucket(ctx, b); err != nil || bk.State != catalogue.BucketDeleted {
					continue
				}
				if _, err := m.Stat(b); err == nil {
					return fmt.Errorf("invariant 15: the files of deleted bucket %s are still on %s disk %d after the settle", b, sn.name, d)
				}
			}
			if ents, err := m.ReadDir(".trash"); err == nil && len(ents) > 0 {
				return fmt.Errorf("invariant 15: trash entries %v are still on %s disk %d after the retention", ents, sn.name, d)
			}
		}
	}
	return nil
}
