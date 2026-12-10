package admin

import (
	"bytes"
	"errors"
	"testing"

	"storage4/catalogue"
	"storage4/disk"
)

func TestAddDisk(t *testing.T) {
	cluster := [16]byte{1}
	random := bytes.NewReader(bytes.Repeat([]byte{7}, 64))
	fsys := disk.NewMem(disk.MemOptions{})
	if err := fsys.MkdirAll("lost+found"); err != nil {
		t.Fatal(err)
	}

	id, added, err := AddDisk(fsys, cluster, random, 42)
	if err != nil || !added {
		t.Fatalf("new disk: added=%v err=%v", added, err)
	}
	got, err := disk.ReadIdentity(fsys)
	if err != nil || catalogue.DiskID(got.DiskID) != id || got.ClusterID != cluster || got.CreatedUnixNano != 42 {
		t.Fatalf("identity %+v, err %v", got, err)
	}

	again, added, err := AddDisk(fsys, cluster, random, 43)
	if err != nil || added || again != id {
		t.Fatalf("repeat: id=%v added=%v err=%v", again, added, err)
	}
	if _, _, err := AddDisk(fsys, [16]byte{2}, random, 43); !errors.Is(err, catalogue.ErrInvalidArgument) {
		t.Fatalf("other cluster: %v", err)
	}

	used := disk.NewMem(disk.MemOptions{})
	if err := used.MkdirAll("b-photos"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := AddDisk(used, cluster, random, 43); !errors.Is(err, ErrNotEmpty) {
		t.Fatalf("disk with data: %v", err)
	}
	if _, err := disk.ReadIdentity(used); !errors.Is(err, disk.ErrNotExist) {
		t.Fatalf("identity written on a disk with data: %v", err)
	}
}
