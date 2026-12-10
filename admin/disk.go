package admin

import (
	"errors"
	"fmt"
	"io"
	"slices"

	"storage4/catalogue"
	"storage4/disk"
)

// ErrNotEmpty: the directory holds something and has no identity file, so it
// is not a new disk.
var ErrNotEmpty = errors.New("not an empty disk")

// ignoredOnNewDisk are root entries a freshly made file system may have.
var ignoredOnNewDisk = []string{"lost+found", disk.IdentityFile + ".tmp"}

// AddDisk makes the empty directory behind fsys a disk of the cluster by
// writing its identity file. The node that is given the disk registers it in
// the catalogue when it starts. A disk that already belongs to the cluster is
// left as it is (added false).
//
// A directory with data but no identity file is refused: a new identity would
// give old volumes a disk ID the catalogue does not know.
func AddDisk(fsys disk.FS, cluster [16]byte, random io.Reader, createdUnixNano int64) (id catalogue.DiskID, added bool, err error) {
	have, err := disk.ReadIdentity(fsys)
	switch {
	case err == nil && have.ClusterID == cluster:
		return catalogue.DiskID(have.DiskID), false, nil
	case err == nil:
		return id, false, fmt.Errorf("add disk: %w: the disk belongs to cluster %x", catalogue.ErrInvalidArgument, have.ClusterID)
	case !errors.Is(err, disk.ErrNotExist):
		return id, false, fmt.Errorf("add disk: %w", err)
	}
	entries, err := fsys.ReadDir(".")
	if err != nil {
		return id, false, fmt.Errorf("add disk: %w", err)
	}
	for _, e := range entries {
		if !slices.Contains(ignoredOnNewDisk, e) {
			return id, false, fmt.Errorf("add disk: %w: it has no identity file but holds %q", ErrNotEmpty, e)
		}
	}
	if _, err := io.ReadFull(random, id[:]); err != nil {
		return id, false, fmt.Errorf("add disk: random source: %w", err)
	}
	if err := disk.WriteIdentity(fsys, disk.Identity{ClusterID: cluster, DiskID: id, CreatedUnixNano: createdUnixNano}); err != nil {
		return id, false, fmt.Errorf("add disk: %w", err)
	}
	return id, true, nil
}
