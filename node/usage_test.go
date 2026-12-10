package node

import (
	"testing"

	"storage4/disk"
)

type usageFS struct {
	disk.FS
	capacity, used int64
}

func (u *usageFS) Usage() (int64, int64, error) { return u.capacity, u.used, nil }

// A node reports how full its disks are, which is what placement judges by.
func TestDiskMeasure(t *testing.T) {
	u := &usageFS{FS: disk.NewMem(disk.MemOptions{}), capacity: 1000, used: 900}
	d := &localDisk{fs: u}
	d.measure()
	if d.capacity != 1000 || d.used != 900 {
		t.Fatalf("got %d/%d", d.used, d.capacity)
	}
	plain := &localDisk{fs: disk.NewMem(disk.MemOptions{})}
	plain.measure()
	if plain.capacity != 0 {
		t.Fatalf("capacity %d from an FS that cannot tell", plain.capacity)
	}
}
