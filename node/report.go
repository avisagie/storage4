package node

import (
	"context"
	"strconv"
	"strings"

	"storage4/catalogue"
	"storage4/names"
)

// reportLogMax caps the findings logged per disk and pass.
const reportLogMax = 20

// reportDisk is the read-only reconcile report for one disk (docs/reconcile.md
// §3 C): it compares the volume files of the live buckets with the
// catalogue's volumes that have a replica on the disk. It changes nothing.
//
//	unknown  a .vol file (one disk's copy of a volume) that the catalogue does
//	         not list this disk as a replica of: its volume ID is unknown to
//	         the catalogue, or known but placed on other disks (a leftover;
//	         input for `scan rebuild`)
//	stray    a .vol file whose replica the catalogue calls failed or lost
//
// A file the disk is a pending repair target for is neither: a repair that
// was interrupted before it was recorded leaves one, and redoes it.
//
// Replicas the catalogue lists as ok whose file is missing are not examined
// here; the repair step finds them (milestone 8).
//
// It also notes in short the sealed volumes with a good replica on this disk
// but fewer than three in all (replicas failed, lost or on a gone disk). Only
// volumes this disk holds well count, so the finding goes away when repair
// has made new copies, wherever it put them.
//
// The directory is read before the catalogue: an owner registers a volume
// before its replicas are created, so a file seen first has its row in the
// listing taken after it, and a volume being created is never reported.
// Deleted buckets are GC's, unknown directories are counted by GC.
func (n *Node) reportDisk(ctx context.Context, d *localDisk, state map[string]catalogue.BucketState,
	short *shortVolumes) (unknown, stray int64) {
	root, err := d.fs.ReadDir(".")
	if err != nil {
		short.incomplete = true
		return 0, 0
	}
	type file struct {
		bucket string
		id     uint64
	}
	var files []file
	for _, name := range root {
		if st, known := state[name]; !known || st == catalogue.BucketDeleted || names.ValidateBucket(name) != nil {
			continue
		}
		ents, err := d.fs.ReadDir(name)
		if err != nil {
			continue
		}
		for _, e := range ents {
			hex, ok := strings.CutSuffix(e, ".vol")
			if !ok || len(hex) != 16 {
				continue
			}
			id, err := strconv.ParseUint(hex, 16, 64)
			if err != nil {
				continue
			}
			files = append(files, file{name, id})
		}
	}
	// Targets before replicas: AddReplica turns one into the other.
	targets, err := n.d.Catalogue.PendingRepairs(ctx, d.id)
	if err != nil {
		short.incomplete = true
		return 0, 0
	}
	vols, err := n.d.Catalogue.ListDiskVolumes(ctx, d.id)
	if err != nil {
		short.incomplete = true
		return 0, 0
	}
	type key struct {
		bucket string
		id     uint64
	}
	rep := make(map[key]catalogue.ReplicaState, len(vols))
	for _, v := range vols {
		for _, r := range v.Replicas {
			if r.Disk == d.id {
				rep[key{v.Bucket, uint64(v.ID)}] = r.State
			}
		}
	}
	for _, v := range vols {
		if st, known := state[v.Bucket]; known && st != catalogue.BucketDeleted {
			short.note(v, d.id)
		}
	}
	repairing := make(map[key]bool, len(targets))
	for _, v := range targets {
		repairing[key{v.Bucket, uint64(v.ID)}] = true
	}
	logged := 0
	for _, f := range files {
		st, ok := rep[key(f)]
		switch {
		case repairing[key(f)]:
		case !ok:
			unknown++
			if logged < reportLogMax {
				logged++
				n.d.Logger.Warn("reconcile: volume file unknown to the catalogue", "bucket", f.bucket, "volume", strconv.FormatUint(f.id, 16))
			}
		case st == catalogue.ReplicaFailed || st == catalogue.ReplicaLost:
			stray++
		}
	}
	return unknown, stray
}

// shortVolumes collects, over a node's disks, the volumes that need repair.
type shortVolumes struct {
	gone       map[catalogue.DiskID]bool
	found      map[catalogue.VolumeID]bool
	incomplete bool // a disk could not be examined
}

// note records v, listed for disk here, if it is sealed, good here and short
// of good replicas.
func (s *shortVolumes) note(v catalogue.Volume, here catalogue.DiskID) {
	if v.State != catalogue.VolumeSealed {
		return // its owner still seals it; repair acts on sealed volumes only
	}
	good, goodHere := 0, false
	for _, r := range v.Replicas {
		if r.State == catalogue.ReplicaOK && !s.gone[r.Disk] {
			good++
			goodHere = goodHere || r.Disk == here
		}
	}
	if goodHere && good < ReplicaCount {
		s.found[v.ID] = true
	}
}
