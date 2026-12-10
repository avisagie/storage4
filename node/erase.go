package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/format"
	"storage4/nameindex"
	"storage4/names"
	"storage4/volume"
)

// Name erasure (docs/tools.md §3; design-notes §11): DELETE /b/{bucket}/{name}
// zeroes every version of the name, best effort, in place on every replica.
//
// The shard owner records the locators of all versions in the catalogue's
// erasure list first (durable; the list is the work queue), answers 202, and
// pushes the erase to the replicas. Every node's tick also applies the
// pending erasures of its own disks (erasePass), so a replica that was down
// catches up. Both paths are idempotent and may overlap.

// eraseBatch bounds how many pending erasures one pass reads per disk.
const eraseBatch = 500

// handleErase serves DELETE /b/{bucket}/{name} on the shard owner.
func (n *Node) handleErase(ctx context.Context, w http.ResponseWriter, bucket, name string) {
	n.cnt.ownerRequests.Add(1)
	b, err := n.bucket(ctx, bucket, false)
	if err == nil && b.State == catalogue.BucketDeleted {
		err = catalogue.ErrBucketDeleted // a restored bucket still allows erasure
	}
	if err == nil {
		err = n.erase(ctx, b, name)
	}
	if err != nil {
		n.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// erase records and starts the erasure of every version of name. It answers
// nil (202) when the erasure is recorded, also for a name that has no
// versions, so the answer never reveals whether the name existed.
//
// Under the name's lock (a PUT of the same name cannot interleave) and the
// shard's lease. Uncertain cases (a volume nobody here can read, or an
// unsealed volume whose seal is pending) answer 503: an erasure that might
// miss a version must not be acknowledged.
func (n *Node) erase(ctx context.Context, b catalogue.Bucket, name string) error {
	idx, err := names.Shard(name, uint32(b.Shards))
	if err != nil {
		return err
	}
	sh := n.shardOf(b, int(idx))
	unlock := n.locks.lock(b.Name, name)
	defer unlock()

	if err := sh.leaseOnly(ctx); err != nil {
		return err
	}
	sealed, lease, err := sh.eraseView(ctx, name)
	if err != nil {
		return err
	}
	var locs []catalogue.Locator
	for _, v := range sealed {
		got, err := n.versionsIn(ctx, sh.bucket, v, name)
		if err != nil {
			return err
		}
		locs = append(locs, got...)
	}
	if len(locs) == 0 {
		return nil
	}
	if err := n.d.Catalogue.AddErasures(ctx, lease, locs); err != nil {
		if errors.Is(err, catalogue.ErrLeaseLost) {
			sh.mu.Lock()
			sh.dropLeaseLocked()
			sh.mu.Unlock()
		}
		return err
	}
	n.cnt.erasuresRecorded.Add(uint64(len(locs)))
	// The replica states the catalogue now reports (erase-pending) steer
	// reads away from replicas that still hold the data.
	sh.mu.Lock()
	_ = sh.refreshLocked(ctx)
	vols := append([]catalogue.Volume(nil), sh.sealed...)
	sh.mu.Unlock()
	n.pushErasures(ctx, sh.bucket, vols, locs)
	return nil
}

// eraseView returns the shard's sealed volumes and lease for an erasure of
// name. A name in the open volume seals it first (an erase is meant for
// sealed volumes; docs/tools.md §3.3), so the open volume is never erased in
// place.
func (sh *shard) eraseView(ctx context.Context, name string) ([]catalogue.Volume, catalogue.Lease, error) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if err := sh.confirmLeaseLocked(ctx); err != nil {
		return nil, catalogue.Lease{}, err
	}
	if !sh.leased {
		return nil, catalogue.Lease{}, errLeaseUnavailable
	}
	if err := sh.loadLocked(ctx); err != nil {
		return nil, catalogue.Lease{}, err
	}
	sh.retryPendingLocked(ctx)
	if len(sh.unknown) > 0 {
		sh.unreadable()
		return nil, catalogue.Lease{}, errLookupUncertain
	}
	for _, p := range sh.pending {
		if _, ok := p.omap.Get(name); ok {
			return nil, catalogue.Lease{}, errLookupUncertain // seal retried by tick
		}
	}
	if ov := sh.open; ov != nil {
		if _, ok := ov.omap.Get(name); ok {
			if err := sh.sealOpenLocked(ctx, ov, "erase"); err != nil {
				return nil, catalogue.Lease{}, err
			}
		}
	}
	return append([]catalogue.Volume(nil), sh.sealed...), sh.lease, nil
}

// replicaOrder lists the replicas worth asking: ok ones, replicas that still
// have erasures to apply last, local ones before remote ones.
func (n *Node) replicaOrder(v catalogue.Volume) []catalogue.Replica {
	var reps []catalogue.Replica
	for _, r := range v.Replicas {
		if r.State == catalogue.ReplicaOK {
			reps = append(reps, r)
		}
	}
	sort.SliceStable(reps, func(i, j int) bool {
		a, b := reps[i], reps[j]
		if a.ErasePending != b.ErasePending {
			return !a.ErasePending
		}
		// Then copies a read failed on (badCopies). Erase-stale stays the
		// stronger reason: a copy that may hold erased data is the last resort.
		if ab, bb := n.bad.has(a.Disk, v.ID), n.bad.has(b.Disk, v.ID); ab != bb {
			return bb
		}
		return n.local(a.Disk) != nil && n.local(b.Disk) == nil
	})
	return reps
}

// versionsIn returns the locators of every live version of name in the sealed
// volume v: nothing if the volume holds none. A volume no ok replica can
// answer for is errLookupUncertain.
//
// Only the committed records of ok replicas are covered. A replica that
// failed may hold records the owner never acknowledged (cut off at the seal);
// their seqs can collide with the seal record's on the other replicas, so the
// erasure list cannot name them. They are garbage no read can reach; a repair
// replaces the replica, and deleting the bucket removes the file
// (docs/tools.md, open issues).
func (n *Node) versionsIn(ctx context.Context, bucket string, v catalogue.Volume, name string) ([]catalogue.Locator, error) {
	if v.RecordCount == 0 {
		return nil, nil
	}
	for _, rep := range n.replicaOrder(v) {
		if d := n.local(rep.Disk); d != nil {
			// The index says whether the volume has the name at all; only a
			// volume that has (or had) it is scanned.
			hit, err := d.store.Lookup(bucket, uint64(v.ID), name)
			switch {
			case err == nil:
				hit.Release()
			case errors.Is(err, nameindex.ErrNotFound):
				return nil, nil
			case errors.Is(err, nameindex.ErrErased):
			default:
				continue
			}
			locs, err := n.scanVersions(d, bucket, uint64(v.ID), name)
			if err != nil {
				continue
			}
			return locs, nil
		}
		if n.d.Transport == nil {
			continue
		}
		host, ok := n.diskHost(ctx, rep.Disk)
		if !ok {
			continue
		}
		_, err := n.remoteLookup(ctx, host, rep.Disk, bucket, uint64(v.ID), name)
		switch {
		case err == nil, errors.Is(err, nameindex.ErrErased):
		case errors.Is(err, nameindex.ErrNotFound):
			return nil, nil
		default:
			continue
		}
		locs, err := n.remoteVersions(ctx, host, rep.Disk, bucket, uint64(v.ID), name)
		if err != nil {
			continue
		}
		return locs, nil
	}
	n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "a volume has no readable replica; an erasure cannot be completed")
	return nil, errLookupUncertain
}

// scanVersions reads the volume file of a local replica and returns the
// locators of the records of name that are not erased yet.
func (n *Node) scanVersions(d *localDisk, bucket string, vol uint64, name string) ([]catalogue.Locator, error) {
	f, err := d.fs.OpenFile(volume.Path(bucket, vol), 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []catalogue.Locator
	want := []byte(name)
	res, err := volume.Scan(f, func(r volume.Rec) error {
		if r.Type == format.TypeFile && bytes.Equal(r.Name, want) {
			out = append(out, catalogue.Locator{Volume: catalogue.VolumeID(vol), Seq: r.Seq, Check: r.Check})
		}
		return nil
	})
	if err == nil && !res.Sealed {
		// The scan stopped before the seal: records may follow, so this
		// replica cannot say what the volume holds.
		err = volume.ErrNotSealed
	}
	return out, err
}

// pushErasures sends the erasure to every replica of the affected volumes,
// best effort, and records the ones that applied it. What fails here is left
// to the nodes' erase passes.
func (n *Node) pushErasures(ctx context.Context, bucket string, vols []catalogue.Volume, locs []catalogue.Locator) {
	byVol := map[catalogue.VolumeID][]catalogue.Locator{}
	for _, l := range locs {
		byVol[l.Volume] = append(byVol[l.Volume], l)
	}
	for _, v := range vols {
		vl := byVol[v.ID]
		if len(vl) == 0 {
			continue
		}
		for _, rep := range v.Replicas {
			if rep.State == catalogue.ReplicaLost {
				continue // no target was created for it
			}
			var err error
			if d := n.local(rep.Disk); d != nil {
				err = n.applyErasures(d, bucket, uint64(v.ID), vl, rep.State != catalogue.ReplicaOK)
			} else if host, ok := n.diskHost(ctx, rep.Disk); ok && n.d.Transport != nil {
				err = n.remoteErase(ctx, host, rep.Disk, bucket, uint64(v.ID), vl, rep.State != catalogue.ReplicaOK)
			} else {
				continue
			}
			if err != nil {
				continue
			}
			if err := n.d.Catalogue.MarkErasureApplied(ctx, rep.Disk, vl); err == nil {
				n.cnt.erasuresApplied.Add(uint64(len(vl)))
			}
		}
	}
}

// applyErasures erases the records in place on this node's replica of the
// volume. The locators come from the erasure list, so the record is found
// through the volume's .idx and verified by header CRC, seq, check and length
// (volume.Erase). Idempotent. An open (hosted) replica is refused: erasure is
// for sealed volumes.
//
// lenient is for a replica that failed: it may be shorter than the others or
// hold other records at a seq (unacknowledged ones, cut off at the seal), so a
// record that does not match its locator is skipped instead of failing the
// batch. Ok replicas must match.
//
// The caller says the volume is sealed in the catalogue (every erasure is
// recorded for a sealed volume only). Then the owner can never append again,
// so a replica this host still holds open (it missed the seal while it was
// unreachable) is closed first: a fence, which the replica service may always
// apply.
func (n *Node) applyErasures(d *localDisk, bucket string, vol uint64, locs []catalogue.Locator, lenient bool) error {
	n.hostClose(hostKey{d.id, vol})
	idx, _, err := volume.EnsureIdx(d.fs, bucket, vol)
	if errors.Is(err, volume.ErrNotSealed) {
		// A replica that failed, or was left behind when the volume was
		// sealed elsewhere, is still unsealed: it is never written again, so
		// erasing in it is safe, and its data must go too. No .idx exists
		// for it; find the records by scanning.
		idx, err = d.scanIdx(bucket, vol)
	}
	if err != nil {
		return err
	}
	items := make([]volume.EraseItem, 0, len(locs))
	for _, l := range locs {
		e, ok := idx.Lookup(l.Seq)
		if !ok {
			if lenient {
				continue
			}
			return fmt.Errorf("erase seq %d: %w", l.Seq, volume.ErrMismatch)
		}
		items = append(items, volume.EraseItem{Loc: volume.Locator{Seq: l.Seq, Check: l.Check, Off: e.Off, Len: e.Len}, SkipName: true})
	}
	if len(items) == 0 {
		return nil
	}
	f, err := d.fs.OpenFile(volume.Path(bucket, vol), disk.Write)
	if err != nil {
		return err
	}
	defer f.Close()
	if !lenient {
		return volume.Erase(f, items)
	}
	var first error
	for _, it := range items {
		// One at a time: a record that does not match is skipped, the rest
		// of the batch still goes through.
		if err := volume.Erase(f, []volume.EraseItem{it}); err != nil && !errors.Is(err, volume.ErrMismatch) {
			first = err
			break
		}
	}
	return first
}

// scanIdx builds an in-memory seq index of a volume file by scanning it.
func (d *localDisk) scanIdx(bucket string, vol uint64) (*volume.Idx, error) {
	f, err := d.fs.OpenFile(volume.Path(bucket, vol), 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var ents []volume.IdxEntry
	if _, err := volume.Scan(f, func(r volume.Rec) error {
		for uint32(len(ents)) < r.Seq {
			ents = append(ents, volume.IdxEntry{})
		}
		ents[r.Seq-1] = volume.IdxEntry{Off: r.Off, Len: r.Len}
		return nil
	}); err != nil {
		return nil, err
	}
	return &volume.Idx{VolumeID: vol, Entries: ents}, nil
}

// erasePass applies the pending erasures of this node's disks (the pull path)
// and records them as applied. A disk that cannot apply an entry (a read
// error, or the file of an ok replica is gone) keeps it pending and the
// failure is counted.
func (n *Node) erasePass(ctx context.Context) {
	var pending int64
	buckets := map[catalogue.VolumeID]string{}
	for _, d := range n.disks {
		if d.moved.Load() {
			continue // its new node's work
		}
		lenient := map[catalogue.VolumeID]bool{}
		locs, err := n.d.Catalogue.PendingErasures(ctx, d.id, eraseBatch)
		if err != nil {
			return
		}
		pending += int64(len(locs))
		byVol := map[catalogue.VolumeID][]catalogue.Locator{}
		var order []catalogue.VolumeID
		for _, l := range locs {
			if _, ok := byVol[l.Volume]; !ok {
				order = append(order, l.Volume)
			}
			byVol[l.Volume] = append(byVol[l.Volume], l)
		}
		for _, vid := range order {
			bucket, ok := buckets[vid]
			if !ok {
				v, err := n.d.Catalogue.GetVolume(ctx, vid)
				if err != nil || v.State != catalogue.VolumeSealed {
					continue // erase only volumes the owner has sealed
				}
				bucket = v.Bucket
				buckets[vid] = bucket
			}
			if v, err := n.d.Catalogue.GetVolume(ctx, vid); err == nil {
				for _, r := range v.Replicas {
					if r.Disk == d.id {
						lenient[vid] = r.State != catalogue.ReplicaOK
					}
				}
			}
			vl := byVol[vid]
			if n.eraseOnDisk(ctx, d, bucket, vid, vl, lenient[vid]) {
				pending -= int64(len(vl))
			}
		}
	}
	n.erasePending.Store(pending)
}

// eraseOnDisk applies erasures to one replica and reports whether they are
// marked done. lenient: the replica is failed or lost.
func (n *Node) eraseOnDisk(ctx context.Context, d *localDisk, bucket string, vid catalogue.VolumeID, locs []catalogue.Locator, lenient bool) bool {
	if lenient {
		// Held until the mark is written, so that no copy starts in between.
		n.copyMu.Lock()
		defer n.copyMu.Unlock()
		if n.copying == (repairKey{d.id, vid}) {
			return false // see repairOne
		}
	}
	err := n.applyErasures(d, bucket, uint64(vid), locs, lenient)
	// A failed or lost replica without a file has nothing left to erase (a
	// repair put the replacement elsewhere). If the disk is refilled,
	// AddReplica makes the erasure pending again. On an unmounted disk the
	// file is only out of sight: it stays pending.
	if err != nil && !(lenient && errors.Is(err, disk.ErrNotExist) && n.serves(d)) {
		n.cnt.eraseFailures.Add(1)
		n.d.Logger.Warn("erase pass: erasure not applied", "volume", fmt.Sprintf("%016x", uint64(vid)), "err", err.Error())
		return false
	}
	if err := n.d.Catalogue.MarkErasureApplied(ctx, d.id, locs); err != nil {
		return false
	}
	n.cnt.erasuresApplied.Add(uint64(len(locs)))
	return true
}

// ---- replica verbs ----

// hostVersions: the not yet erased records of a name in a replica (body: the
// name; answer: seq, check pairs).
func (n *Node) hostVersions(d *localDisk, k hostKey, bucket string, body []byte) ([]byte, error) {
	name := string(body)
	if names.ValidateName(name) != nil {
		return nil, errHostBadRequest
	}
	locs, err := n.scanVersions(d, bucket, k.vol, name)
	if err != nil {
		if errors.Is(err, disk.ErrNotExist) {
			return nil, errHostNoVolume
		}
		return nil, err
	}
	return encodeSeqChecks(locs), nil
}

// hostErase applies erasure-list entries to a replica (body: seq, check pairs).
func (n *Node) hostErase(d *localDisk, k hostKey, bucket string, body []byte, lenient bool) error {
	locs, err := decodeSeqChecks(body, catalogue.VolumeID(k.vol))
	if err != nil || len(locs) == 0 {
		return errHostBadRequest
	}
	err = n.applyErasures(d, bucket, k.vol, locs, lenient)
	if errors.Is(err, disk.ErrNotExist) {
		return errHostNoVolume
	}
	return err
}

func (n *Node) remoteVersions(ctx context.Context, host catalogue.NodeID, id catalogue.DiskID, bucket string, vol uint64, name string) ([]catalogue.Locator, error) {
	status, out, err := n.replicaCall(ctx, host, "versions", id, bucket, vol, nil, []byte(name))
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusErr("versions", status)
	}
	return decodeSeqChecks(out, catalogue.VolumeID(vol))
}

func (n *Node) remoteErase(ctx context.Context, host catalogue.NodeID, id catalogue.DiskID, bucket string, vol uint64, locs []catalogue.Locator, lenient bool) error {
	var hdr map[string]string
	if lenient {
		hdr = map[string]string{hdrLenient: "1"}
	}
	status, _, err := n.replicaCall(ctx, host, "erase", id, bucket, vol, hdr, encodeSeqChecks(locs))
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return statusErr("erase", status)
	}
	return nil
}

// encodeSeqChecks: count, then seq and check per locator (the volume is in
// the request headers).
func encodeSeqChecks(locs []catalogue.Locator) []byte {
	b := putU32(make([]byte, 0, 4+8*len(locs)), uint32(len(locs)))
	for _, l := range locs {
		b = putU32(b, l.Seq)
		b = putU32(b, l.Check)
	}
	return b
}

func decodeSeqChecks(b []byte, vol catalogue.VolumeID) ([]catalogue.Locator, error) {
	r := &wireReader{b: b}
	n := r.u32()
	if r.err != nil || int(n) > len(b)/8 {
		return nil, errWire
	}
	out := make([]catalogue.Locator, 0, n)
	for range n {
		out = append(out, catalogue.Locator{Volume: vol, Seq: r.u32(), Check: r.u32()})
	}
	return out, r.done()
}
