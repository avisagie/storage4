package node

import (
	"time"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/format"
	"storage4/nameindex"
	"storage4/volume"
)

// replica is one replica of one open volume (docs/replication.md §2). The
// committer, the sealer and the open-volume reader use only this interface;
// milestone 7c adds a remote implementation next to localReplica.
type replica interface {
	// disk is the disk the replica lives on.
	disk() catalogue.DiskID
	// append writes entries and returns when they are durable.
	append(entries []volume.Entry) ([]volume.Locator, error)
	// committed is the replica's durable length.
	committed() int64
	// failed is the writer's sticky error, nil while it is healthy.
	failed() error
	// close drops the writer without sealing.
	close()
	// sealLive seals through the still-open writer at its own committed
	// length and returns the in-memory sequence index.
	sealLive(epoch uint32) (format.Seal, *volume.Idx, error)
	// sealFile seals the file at committed (idempotent; volume.SealFile).
	sealFile(bucket string, id uint64, committed int64, epoch uint32, rnd func() uint32) (format.Seal, error)
	// writeIndexes writes .idx (from idx, or rebuilt from the file when nil)
	// and .nidx (from b). Index files are caches: an error is not a failed seal.
	writeIndexes(bucket string, id uint64, idx *volume.Idx, b *nameindex.Builder) error
	// readHead reads and verifies the record at loc; release frees it.
	readHead(bucket string, id uint64, loc volume.Locator, name string) (h *volume.Head, release func(), err error)
	// slot takes (+1) or gives back (-1) an open-volume slot on the disk.
	slot(delta int)
	// suspect keeps new volumes off the disk for a while after a failure.
	suspect(now time.Time)
}

// localReplica is a replica on one of this node's disks.
type localReplica struct {
	d *localDisk
	w *volume.Writer
}

var _ replica = (*localReplica)(nil)

func (r *localReplica) disk() catalogue.DiskID { return r.d.id }

func (r *localReplica) append(entries []volume.Entry) ([]volume.Locator, error) {
	return r.w.Append(entries)
}

func (r *localReplica) committed() int64 { return r.w.Committed() }

func (r *localReplica) failed() error { return r.w.Err() }

func (r *localReplica) close() { r.w.Close() }

func (r *localReplica) sealLive(epoch uint32) (format.Seal, *volume.Idx, error) {
	seal, err := r.w.Seal(epoch)
	if err != nil {
		return seal, nil, err
	}
	idx, err := r.w.Idx()
	return seal, idx, err
}

func (r *localReplica) sealFile(bucket string, id uint64, committed int64, epoch uint32, rnd func() uint32) (format.Seal, error) {
	return volume.SealFile(r.d.fs, volume.Path(bucket, id), committed, epoch, rnd)
}

func (r *localReplica) writeIndexes(bucket string, id uint64, idx *volume.Idx, b *nameindex.Builder) error {
	var err error
	if idx != nil {
		err = volume.WriteIdx(r.d.fs, bucket, idx)
	} else {
		_, _, err = ensureIdx(r.d.fs, bucket, id)
	}
	if err != nil {
		return err
	}
	return r.d.store.Write(bucket, id, b)
}

func (r *localReplica) readHead(bucket string, id uint64, loc volume.Locator, name string) (*volume.Head, func(), error) {
	f, err := r.d.fs.OpenFile(volume.Path(bucket, id), 0)
	if err != nil {
		return nil, nil, err
	}
	h, err := volume.ReadHead(f, loc, name)
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	return h, func() { f.Close() }, nil
}

func (r *localReplica) slot(delta int) {
	r.d.mu.Lock()
	r.d.open += delta
	r.d.mu.Unlock()
}

func (r *localReplica) suspect(now time.Time) { r.d.markSuspect(now) }

// ensureIdx is volume.EnsureIdx; kept as a seam for the local replica.
func ensureIdx(fsys disk.FS, bucket string, id uint64) (*volume.Idx, bool, error) {
	return volume.EnsureIdx(fsys, bucket, id)
}
