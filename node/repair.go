package node

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/names"
	"storage4/volume"
)

// Repair (docs/tools.md §5): the node that has the target disk pulls a whole
// sealed volume file from a node that holds an ok replica, verifies it, gives
// it its name and records it. One copy at a time per node, outside the tick.
// It needs no lease and no epoch: a sealed volume changes only by erasure.

const (
	repairChunk  = 4 << 20
	repairSuffix = ".repair"
	// sealSlack bounds what follows the committed length: the seal record.
	sealSlack = 256
	// A target that failed is tried again after LeaseTTL, doubling per
	// failure up to repairRetryMax; after repairAlarmAfter failures an alarm.
	repairRetryMax   = time.Hour
	repairAlarmAfter = 3
)

type repairKey struct {
	disk catalogue.DiskID
	vol  catalogue.VolumeID
}

type repairFailure struct {
	count int
	retry time.Time
}

// removeRepairLeftovers deletes the temporary files of copies a previous run
// did not finish: nothing would erase records in them. Called at Start, before
// any copy runs.
func (n *Node) removeRepairLeftovers() {
	for _, d := range n.disks {
		root, err := d.fs.ReadDir(".")
		if err != nil {
			continue
		}
		for _, b := range root {
			if names.ValidateBucket(b) != nil {
				continue
			}
			ents, err := d.fs.ReadDir(b)
			if err != nil {
				continue
			}
			for _, e := range ents {
				if !strings.HasSuffix(e, ".vol"+repairSuffix) {
					continue
				}
				if err := d.fs.Remove(b + "/" + e); err != nil {
					n.d.Logger.Warn("repair: leftover not removed", "err", err.Error())
					continue
				}
				_ = d.fs.SyncDir(b)
			}
		}
	}
}

// startRepair hands the pending repair targets to the repair goroutine unless
// one is already working. Only tick calls it. A copy can take long; inside the
// tick it would stall heartbeats and lease renewal.
func (n *Node) startRepair(ctx context.Context) {
	if n.d.Transport == nil || n.leaving.Load() {
		return
	}
	if n.cfg.InlineRepair {
		n.repairPass(ctx)
		return
	}
	if !n.repairing.CompareAndSwap(false, true) {
		return
	}
	n.wg.Add(1) // from the maintenance loop, which Stop has not joined yet
	go func() {
		defer n.wg.Done()
		defer n.repairing.Store(false)
		n.repairPass(n.ctx)
	}()
}

// repairPass works through the repair targets of this node's disks, one at a
// time. Only one runs at a time, so it owns n.repairFailed.
func (n *Node) repairPass(ctx context.Context) {
	var pending int64
	failing := map[repairKey]*repairFailure{}
	for _, d := range n.disks {
		if d.moved.Load() {
			continue
		}
		vols, err := n.d.Catalogue.PendingRepairs(ctx, d.id)
		if err != nil {
			return
		}
		pending += int64(len(vols))
		n.repairPending.Store(pending)
		for _, v := range vols {
			if ctx.Err() != nil || n.leaving.Load() {
				return
			}
			k := repairKey{d.id, v.ID}
			f := n.repairFailed[k]
			if f != nil && n.d.Clock.Now().Before(f.retry) {
				failing[k] = f
				continue
			}
			err := n.repairOne(ctx, d, v)
			if err == nil || ctx.Err() != nil {
				continue
			}
			if f == nil {
				f = &repairFailure{}
			}
			f.count++
			wait := n.cfg.LeaseTTL
			for i := 1; i < f.count && wait < repairRetryMax; i++ {
				wait *= 2
			}
			f.retry = n.d.Clock.Now().Add(min(wait, repairRetryMax))
			failing[k] = f
			n.cnt.repairFailures.Add(1)
			n.d.Logger.Warn("repair failed", "volume", v.ID.String(), "err", err.Error())
		}
	}
	n.repairFailed = failing
	n.repairPending.Store(pending)
	stuck := false
	for _, f := range failing {
		stuck = stuck || f.count >= repairAlarmAfter
	}
	if stuck {
		n.d.Alarms.Raise(AlarmRepairFailed, Warning, "a volume replica cannot be rebuilt")
	} else {
		n.d.Alarms.Clear(AlarmRepairFailed)
	}
}

// repairOne builds the replica of v on d. A nil return means done or nothing
// to do now; an error means try again later.
func (n *Node) repairOne(ctx context.Context, d *localDisk, v catalogue.Volume) error {
	d.mu.Lock()
	state := d.state
	d.mu.Unlock()
	// An empty mount point must not receive the copy.
	if state != catalogue.DiskActive || v.State != catalogue.VolumeSealed || !n.serves(d) {
		return nil
	}
	// From here the erase pass marks nothing done for this volume on this
	// disk: it could be looking before the copy has its name. And the target
	// is read again: the list we were given may be old, and copying for a
	// withdrawn target, or from a source with a new erasure, must not happen.
	n.setCopying(repairKey{d.id, v.ID})
	defer n.setCopying(repairKey{})
	targets, err := n.d.Catalogue.PendingRepairs(ctx, d.id)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(targets, func(t catalogue.Volume) bool { return t.ID == v.ID })
	if i < 0 {
		return nil
	}
	v = targets[i]
	b, err := n.d.Catalogue.GetBucket(ctx, v.Bucket)
	if err != nil {
		return err
	}
	if b.State == catalogue.BucketDeleted {
		return nil // GC removes the files; the target stays, harmless
	}
	for _, r := range v.Replicas {
		if r.Disk == d.id && r.State == catalogue.ReplicaOK {
			return n.d.Catalogue.CancelRepairTarget(ctx, v.ID, d.id)
		}
	}
	if err := d.fs.MkdirAll(v.Bucket); err != nil {
		return err
	}
	if err := d.fs.SyncDir("."); err != nil {
		return err
	}
	path := volume.Path(v.Bucket, uint64(v.ID))
	tmp := path + repairSuffix
	var last error = errNoRepairSource
	for _, src := range n.replicaOrder(v) {
		// A source that still has erasures to apply would bring erased data
		// back for a while.
		if src.Disk == d.id || src.ErasePending {
			continue
		}
		host, ok := n.diskHost(ctx, src.Disk)
		if !ok {
			continue
		}
		if err := n.fetchVolume(ctx, d, tmp, host, src.Disk, v); err != nil {
			last = err
			_ = d.fs.Remove(tmp)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		err := n.publishRepair(ctx, d, tmp, v)
		if err != nil {
			_ = d.fs.Remove(tmp) // gone already if it was renamed
		}
		return err
	}
	return last
}

func (n *Node) setCopying(k repairKey) {
	n.copyMu.Lock()
	n.copying = k
	n.copyMu.Unlock()
}

var errNoRepairSource = errors.New("node: no usable source replica")

// fetchVolume copies the source replica's file to tmp and verifies it.
func (n *Node) fetchVolume(ctx context.Context, d *localDisk, tmp string, host catalogue.NodeID,
	src catalogue.DiskID, v catalogue.Volume) error {
	f, err := d.fs.OpenFile(tmp, disk.Create)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(0); err != nil {
		return err
	}
	var off int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		status, chunk, err := n.replicaCall(ctx, host, "readfile", src, v.Bucket, uint64(v.ID), map[string]string{
			hdrOffset: strconv.FormatInt(off, 10),
			hdrLength: strconv.Itoa(repairChunk),
		}, nil)
		if err != nil {
			return err
		}
		if status != http.StatusOK {
			return statusErr("readfile", status)
		}
		if len(chunk) > repairChunk || off+int64(len(chunk)) > v.CommittedLength+sealSlack {
			return fmt.Errorf("%w: source file is longer than the sealed volume", volume.ErrMismatch)
		}
		if len(chunk) > 0 {
			if _, err := f.WriteAt(chunk, off); err != nil {
				return err
			}
		}
		off += int64(len(chunk))
		n.cnt.repairBytes.Add(uint64(len(chunk)))
		if len(chunk) < repairChunk {
			break
		}
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return verifyCopy(f, v)
}

// verifyCopy checks every record of the copied file and that it is exactly the
// sealed volume the catalogue describes.
func verifyCopy(f disk.File, v catalogue.Volume) error {
	res, err := volume.Scan(f, nil)
	if err != nil {
		return err
	}
	h := res.Header
	if h.VolumeID != uint64(v.ID) || h.Bucket != v.Bucket || int(h.Shard) != v.Shard || int64(h.VolumeNumber) != v.VolumeNumber {
		return fmt.Errorf("%w: header of the copy names another volume", volume.ErrMismatch)
	}
	if !res.Sealed || res.Seal.CommittedLength != uint64(v.CommittedLength) || res.Seal.RecordCount != v.RecordCount {
		return fmt.Errorf("%w: copy is damaged or not the sealed volume (valid to %d of %d bytes)",
			volume.ErrMismatch, res.End, res.Size)
	}
	return nil
}

// publishRepair gives the verified copy its name, builds the indexes, records
// the replica and applies the volume's erasures to it.
func (n *Node) publishRepair(ctx context.Context, d *localDisk, tmp string, v catalogue.Volume) error {
	id := uint64(v.ID)
	n.hostClose(hostKey{d.id, id})
	// Indexes of a previous file must not describe the new one.
	for _, p := range []string{volume.IdxPath(v.Bucket, id), volume.NidxPath(v.Bucket, id)} {
		if err := d.fs.Remove(p); err != nil && !errors.Is(err, disk.ErrNotExist) {
			return err
		}
	}
	if err := d.fs.Rename(tmp, volume.Path(v.Bucket, id)); err != nil {
		return err
	}
	if err := d.fs.SyncDir(v.Bucket); err != nil {
		return err
	}
	d.store.ForgetVolume(v.Bucket, id) // cached handles are of the old file
	if _, err := volume.RebuildIdx(d.fs, v.Bucket, id); err != nil {
		return err
	}
	if err := d.store.Rebuild(v.Bucket, id); err != nil {
		return err
	}
	if err := n.d.Catalogue.AddReplica(ctx, v.ID, d.id); err != nil {
		return err
	}
	n.bad.clear(d.id, v.ID)
	n.cnt.repairsDone.Add(1)
	// The copy may hold records erased while it was made. AddReplica made
	// them pending, but an "applied" mark for the old file can still arrive
	// afterwards, so apply the whole list here. What fails stays pending.
	all, err := n.d.Catalogue.ShardErasures(ctx, v.Bucket, v.Shard)
	if err != nil {
		return nil
	}
	var locs []catalogue.Locator
	for _, l := range all {
		if l.Volume == v.ID {
			locs = append(locs, l)
		}
	}
	if len(locs) == 0 {
		return nil
	}
	if err := n.applyErasures(d, v.Bucket, id, locs, false); err != nil {
		n.cnt.eraseFailures.Add(1)
		n.d.Logger.Warn("repair: erasure not applied", "volume", v.ID.String(), "err", err.Error())
		return nil
	}
	if err := n.d.Catalogue.MarkErasureApplied(ctx, d.id, locs); err == nil {
		n.cnt.erasuresApplied.Add(uint64(len(locs)))
	}
	return nil
}

// hostReadFile serves a piece of a sealed volume file to a repairing node.
// Read only; a short answer means the end of the file.
func (n *Node) hostReadFile(r *http.Request, d *localDisk, k hostKey, bucket string) ([]byte, error) {
	off, err := headerInt(r, hdrOffset)
	if err != nil {
		return nil, err
	}
	length, err := headerInt(r, hdrLength)
	if err != nil || off < 0 || length < 1 || length > repairChunk {
		return nil, errHostBadRequest
	}
	v, err := n.d.Catalogue.GetVolume(r.Context(), catalogue.VolumeID(k.vol))
	if err != nil {
		return nil, &replicaError{http.StatusServiceUnavailable, "cannot confirm the volume"}
	}
	if v.State != catalogue.VolumeSealed || v.Bucket != bucket {
		return nil, errHostNotSealed
	}
	f, err := d.fs.OpenFile(volume.Path(bucket, k.vol), 0)
	if err != nil {
		if errors.Is(err, disk.ErrNotExist) {
			return nil, errHostNoVolume
		}
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	out := make([]byte, max(0, min(length, size-off)))
	if len(out) > 0 {
		if _, err := f.ReadAt(out, off); err != nil {
			return nil, err
		}
	}
	return out, nil
}
