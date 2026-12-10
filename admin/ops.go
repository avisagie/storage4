package admin

import (
	"context"
	"errors"
	"fmt"

	"storage4/catalogue"
)

// Confirm asks the operator a yes/no question before something that cannot be
// undone. The command line prompts, or answers yes with --yes. A nil Confirm
// refuses.
type Confirm func(question string) (bool, error)

// ErrNotConfirmed: the operator did not say yes; nothing was changed.
var ErrNotConfirmed = errors.New("not confirmed")

func confirm(c Confirm, question string) error {
	if c == nil {
		return ErrNotConfirmed
	}
	ok, err := c(question)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNotConfirmed
	}
	return nil
}

// AssignNodeID gives the node called name its ID, or returns the one it has.
func AssignNodeID(ctx context.Context, cat catalogue.Catalogue, name string) (catalogue.NodeID, error) {
	id, err := cat.AssignNodeID(ctx, name)
	if err != nil {
		return 0, fmt.Errorf("assign node id: %w", err)
	}
	return id, nil
}

// DiskUse is what depends on a disk, in buckets that are not deleted.
type DiskUse struct {
	Volumes int // volumes with an ok replica on the disk
	Alone   int // of those, volumes with no other ok replica on a disk that is not gone
}

func diskUse(ctx context.Context, cat catalogue.Catalogue, id catalogue.DiskID) (DiskUse, error) {
	var u DiskUse
	disks, err := cat.Disks(ctx)
	if err != nil {
		return u, err
	}
	gone := map[catalogue.DiskID]bool{}
	for _, d := range disks {
		gone[d.ID] = d.State == catalogue.DiskGone
	}
	buckets, err := cat.ListBuckets(ctx)
	if err != nil {
		return u, err
	}
	deleted := map[string]bool{}
	for _, b := range buckets {
		deleted[b.Name] = b.State == catalogue.BucketDeleted
	}
	vols, err := cat.ListDiskVolumes(ctx, id)
	if err != nil {
		return u, err
	}
	for _, v := range vols {
		here, others := false, false
		for _, r := range v.Replicas {
			switch {
			case r.State != catalogue.ReplicaOK:
			case r.Disk == id:
				here = true
			case !gone[r.Disk]:
				others = true
			}
		}
		if here && !deleted[v.Bucket] {
			u.Volumes++
			if !others {
				u.Alone++
			}
		}
	}
	return u, nil
}

// SetDiskState changes a disk's state and reports what depends on the disk.
// gone cannot be undone and needs confirmation; PlanRepair then replaces the
// disk's replicas. Setting the state a disk already has does nothing.
func SetDiskState(ctx context.Context, cat catalogue.Catalogue, id catalogue.DiskID, s catalogue.DiskState, c Confirm) (DiskUse, error) {
	use, err := setDiskState(ctx, cat, id, s, c)
	if err != nil {
		return use, fmt.Errorf("set state of disk %s to %q: %w", id, s, err)
	}
	return use, nil
}

func setDiskState(ctx context.Context, cat catalogue.Catalogue, id catalogue.DiskID, s catalogue.DiskState, c Confirm) (DiskUse, error) {
	switch s {
	case catalogue.DiskActive, catalogue.DiskReadOnly, catalogue.DiskGone:
	default:
		return DiskUse{}, catalogue.ErrInvalidArgument
	}
	disks, err := cat.Disks(ctx)
	if err != nil {
		return DiskUse{}, err
	}
	var cur catalogue.DiskState
	for _, d := range disks {
		if d.ID == id {
			cur = d.State
		}
	}
	if cur == "" {
		return DiskUse{}, catalogue.ErrUnknownDisk
	}
	use, err := diskUse(ctx, cat, id)
	if err != nil || cur == s {
		return use, err
	}
	if s == catalogue.DiskGone {
		q := fmt.Sprintf("Mark disk %s gone? This cannot be undone. It holds good replicas of %d volumes", id, use.Volumes)
		if use.Alone > 0 {
			q += fmt.Sprintf(", and for %d of them the only good one: their data will be unreadable", use.Alone)
		}
		if err := confirm(c, q+"."); err != nil {
			return use, err
		}
	}
	return use, cat.SetDiskState(ctx, id, s)
}

// DeleteBucket marks a bucket deleted, the same catalogue call as
// DELETE /b/{bucket}: no node accepts writes to it again and its volumes are
// removed by GC. It needs confirmation. A deleted bucket is left as it is.
func DeleteBucket(ctx context.Context, cat catalogue.Catalogue, name string, c Confirm) error {
	b, err := cat.GetBucket(ctx, name)
	if err == nil && b.State != catalogue.BucketDeleted {
		err = confirm(c, fmt.Sprintf("Delete bucket %q and everything in it? The name can never be used again.", name))
		if err == nil {
			err = cat.DeleteBucket(ctx, name)
		}
	}
	if err != nil {
		return fmt.Errorf("delete bucket %q: %w", name, err)
	}
	return nil
}
