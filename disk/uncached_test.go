package disk

import (
	"errors"
	"testing"
)

// ProbeIdentity agrees with ReadIdentity on a real directory (through
// O_DIRECT where the file system has it) and on one that cannot bypass a cache.
func TestProbeIdentity(t *testing.T) {
	osfs, err := NewOS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for name, fsys := range map[string]FS{"os": osfs, "mem": NewMem(MemOptions{})} {
		if _, err := ProbeIdentity(fsys); !errors.Is(err, ErrNotExist) {
			t.Fatalf("%s without identity: %v", name, err)
		}
		want := Identity{ClusterID: [16]byte{1}, NodeID: 2, DiskID: [16]byte{3}, CreatedUnixNano: 4}
		if err := WriteIdentity(fsys, want); err != nil {
			t.Fatal(err)
		}
		if got, err := ProbeIdentity(fsys); err != nil || got != want {
			t.Fatalf("%s: %+v %v", name, got, err)
		}
	}
}
