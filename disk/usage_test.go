//go:build linux

package disk

import "testing"

func TestOSUsage(t *testing.T) {
	o, err := NewOS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	capacity, used, err := o.Usage()
	if err != nil || capacity <= 0 || used < 0 || used > capacity {
		t.Fatalf("capacity %d used %d err %v", capacity, used, err)
	}
}
