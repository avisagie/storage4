package sim

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"storage4/admin"
	"storage4/catalogue"
	"storage4/disk"
	"storage4/format"
	"storage4/scan"
	"storage4/volume"
)

// Repair in the simulator (docs/tools.md §5.6): a replica of a sealed volume
// is lost or damaged, the scan tool and the planner run as an operator would,
// and the nodes' repair passes (inline in the sim) copy the replacements under
// the same network, disk and node faults as everything else.

// sealedVolumes lists the sealed volumes of the live buckets.
func (w *World) sealedVolumes() ([]catalogue.Volume, error) {
	ctx := context.Background()
	var out []catalogue.Volume
	for _, b := range w.buckets {
		bk, err := w.cat.GetBucket(ctx, b)
		if err != nil || bk.State == catalogue.BucketDeleted {
			continue
		}
		for s := range bk.Shards {
			vols, err := w.cat.ListShardVolumes(ctx, b, s)
			if err != nil {
				return nil, err
			}
			for _, v := range vols {
				if v.State == catalogue.VolumeSealed {
					out = append(out, v)
				}
			}
		}
	}
	return out, nil
}

// intact reports whether the disk holds the whole sealed volume.
func (w *World) intact(d catalogue.DiskID, v catalogue.Volume) bool {
	f, err := w.diskMem[d].OpenFile(volume.Path(v.Bucket, uint64(v.ID)), 0)
	if err != nil {
		return false
	}
	defer f.Close()
	res, err := volume.Scan(f, nil)
	return err == nil && res.Sealed && res.Seal.CommittedLength == uint64(v.CommittedLength) && res.Seal.RecordCount == v.RecordCount
}

// loseReplica removes or corrupts one replica of a sealed volume that has two
// other intact ones, then has the operator notice (runRepair) before any check
// looks at it.
func (w *World) loseReplica() error {
	rg := w.subRng(0x4e0)
	vols, err := w.sealedVolumes()
	if err != nil {
		return err
	}
	type victim struct {
		v catalogue.Volume
		d catalogue.DiskID
	}
	var victims []victim
	for _, v := range vols {
		var good []catalogue.DiskID
		for _, r := range v.Replicas {
			// On a live node: the operator's scan only sees those.
			if r.State == catalogue.ReplicaOK && w.nodeOfDisk(w.diskMem[r.Disk]).n != nil && r.Disk != w.unmounted.disk && w.intact(r.Disk, v) {
				good = append(good, r.Disk)
			}
		}
		if len(good) >= 3 && v.RecordCount > 0 {
			for _, d := range good {
				victims = append(victims, victim{v, d})
			}
		}
	}
	if len(victims) == 0 {
		return nil
	}
	x := victims[rg.IntN(len(victims))]
	m := w.diskMem[x.d]
	path := volume.Path(x.v.Bucket, uint64(x.v.ID))
	if rg.IntN(2) == 0 {
		if err := m.Remove(path); err != nil {
			return err
		}
		w.note("DISK LOSS remove disk=%x volume=%016x", x.d[:4], uint64(x.v.ID))
	} else {
		// Flip a byte in the seal record: found by any scan of the file.
		f, err := m.OpenFile(path, disk.Write)
		if err != nil {
			return err
		}
		defer f.Close()
		var b [1]byte
		off := x.v.CommittedLength + int64(format.RecordHeaderLen)/2
		if _, err := f.ReadAt(b[:], off); err != nil {
			return err
		}
		if _, err := f.WriteAt([]byte{^b[0]}, off); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		w.note("DISK LOSS corrupt disk=%x volume=%016x", x.d[:4], uint64(x.v.ID))
	}
	// A later copy onto this disk is a new file: its seal record may differ
	// from the one that was here.
	delete(w.sealedHash, fmt.Sprintf("%x/%x", x.v.ID, x.d))
	if err := w.runRepair(); err != nil {
		return err
	}
	after, err := w.cat.GetVolume(context.Background(), x.v.ID)
	if err != nil {
		return err
	}
	for _, r := range after.Replicas {
		if r.Disk == x.d && r.State == catalogue.ReplicaOK {
			return fmt.Errorf("repair: the planner left the lost replica %x of volume %016x ok", x.d[:4], uint64(x.v.ID))
		}
	}
	return nil
}

// runRepair is the operator: scan the disks of the live nodes, hand the report
// to the planner and apply the plan.
func (w *World) runRepair() error {
	ctx := context.Background()
	ids := slices.SortedFunc(maps.Keys(w.diskMem), func(a, b catalogue.DiskID) int { return slices.Compare(a[:], b[:]) })
	var disks []scan.Disk
	for _, id := range ids {
		if w.nodeOfDisk(w.diskMem[id]).n != nil {
			disks = append(disks, scan.Disk{ID: id, FS: w.diskMem[id]})
		}
	}
	rep, err := scan.Verify(ctx, w.cat, disks)
	if err != nil {
		return fmt.Errorf("repair: scan: %w", err)
	}
	plan, err := admin.PlanRepair(ctx, w.cat, admin.RepairOptions{Reports: []*scan.Report{rep}, Apply: true, Rand: w.subRng(0x4e1).Uint32})
	if err != nil {
		return fmt.Errorf("repair: %w", err)
	}
	var added, failed, lost int
	for _, r := range plan.Volumes {
		added, failed, lost = added+len(r.Add), failed+len(r.Fail), lost+len(r.Lose)
		// A damaged replica that was replaced is a new file, see loseReplica.
		for _, d := range append(slices.Clone(r.Fail), r.Lose...) {
			delete(w.sealedHash, fmt.Sprintf("%x/%x", r.Volume, d))
		}
	}
	if added+failed+lost > 0 {
		w.note("REPAIR plan targets=%d failed=%d lost=%d", added, failed, lost)
	}
	return nil
}

// repairDone reports what is still missing: every sealed volume of a live
// bucket that has a good source on a live node must reach three ok replicas.
func (w *World) repairDone() (error, error) {
	vols, err := w.sealedVolumes()
	if err != nil {
		return nil, err
	}
	sort.Slice(vols, func(i, j int) bool { return vols[i].ID < vols[j].ID })
	for _, v := range vols {
		ok, source := 0, false
		for _, r := range v.Replicas {
			if r.State != catalogue.ReplicaOK {
				continue
			}
			ok++
			source = source || w.nodeOfDisk(w.diskMem[r.Disk]).n != nil && w.intact(r.Disk, v)
		}
		if ok < 3 && source {
			return fmt.Errorf("volume %016x has %d ok replicas and a good source", uint64(v.ID), ok), nil
		}
	}
	return nil, nil
}

// settleRepair: with the faults over, one more operator run and enough time
// must bring every volume back to three replicas.
func (w *World) settleRepair() error {
	if err := w.runRepair(); err != nil {
		return err
	}
	var missing error
	for round := range 400 {
		m, err := w.repairDone()
		if err != nil {
			return err
		}
		if missing = m; missing == nil {
			return nil
		}
		w.advance(nodeTTL)
		if round%20 == 19 {
			if err := w.runRepair(); err != nil {
				return err
			}
		}
	}
	return errors.New("repair: not finished after the settle: " + missing.Error())
}

// unmounted is the one disk whose identity file is gone, as when its mount
// disappears under a running node (docs/tools.md §10).
type unmounted struct {
	disk  catalogue.DiskID
	ident disk.Identity
}

// unmountDisk takes the identity file of a live node's disk away, or puts back
// the one that is away.
func (w *World) unmountDisk() error {
	if w.unmounted.disk != (catalogue.DiskID{}) {
		return w.remountDisk()
	}
	rg := w.subRng(0x4d1)
	sn := w.nodes[rg.IntN(len(w.nodes))]
	if sn.n == nil {
		return nil
	}
	m := sn.mems[rg.IntN(len(sn.mems))]
	ident, err := disk.ReadIdentity(m)
	if err != nil {
		return err
	}
	if err := m.Remove(disk.IdentityFile); err != nil {
		return err
	}
	if err := m.SyncDir("."); err != nil {
		return err
	}
	w.unmounted = unmounted{catalogue.DiskID(ident.DiskID), ident}
	w.note("DISK UNMOUNT disk=%x", ident.DiskID[:4])
	return nil
}

// remountDisk puts the identity file back. It is done before any node starts:
// a disk missing at start stays out until the next one.
func (w *World) remountDisk() error {
	if w.unmounted.disk == (catalogue.DiskID{}) {
		return nil
	}
	if err := disk.WriteIdentity(w.diskMem[w.unmounted.disk], w.unmounted.ident); err != nil {
		return err
	}
	w.note("DISK REMOUNT disk=%x", w.unmounted.disk[:4])
	w.unmounted = unmounted{}
	return nil
}

// moveDisk is the operator moving a disk to another node: both are stopped
// cleanly, the disk changes hosts, both start again.
func (w *World) moveDisk() error {
	rg := w.subRng(0x4d3)
	from, to := w.nodes[rg.IntN(len(w.nodes))], w.nodes[rg.IntN(len(w.nodes))]
	if from == to || from.n == nil || to.n == nil || len(from.mems) < 2 {
		return nil
	}
	i := rg.IntN(len(from.mems))
	ident, err := w.identOf(from.mems[i])
	if err != nil {
		return err
	}
	w.note("DISK MOVE disk=%x %s->%s", ident.DiskID[:4], from.name, to.name)
	for _, sn := range []*simNode{from, to} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		if err := sn.n.Stop(ctx); err != nil {
			w.note("  stop error: %v", err)
		}
		cancel()
		sn.n = nil
		w.drainStale(sn)
		for _, f := range sn.flts {
			f.SetInjector(nil)
		}
	}
	to.mems, to.flts = append(to.mems, from.mems[i]), append(to.flts, from.flts[i])
	from.mems, from.flts = slices.Delete(from.mems, i, i+1), slices.Delete(from.flts, i, i+1)
	for _, sn := range []*simNode{from, to} {
		if err := w.restart(sn, false); err != nil {
			return err
		}
		w.quiesce()
	}
	disks, err := w.cat.Disks(context.Background())
	if err != nil {
		return err
	}
	for _, d := range disks {
		if d.ID == catalogue.DiskID(ident.DiskID) && d.Node != to.id {
			return fmt.Errorf("disk move: %x is still on node %d", ident.DiskID[:4], d.Node)
		}
	}
	return nil
}

// identOf reads a disk's identity, putting it back first if it is the one
// that is unmounted.
func (w *World) identOf(m *disk.Mem) (disk.Identity, error) {
	if w.unmounted.disk != (catalogue.DiskID{}) && w.diskMem[w.unmounted.disk] == m {
		if err := w.remountDisk(); err != nil {
			return disk.Identity{}, err
		}
	}
	return disk.ReadIdentity(m)
}
