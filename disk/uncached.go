package disk

import "fmt"

// UncachedReader is an FS that can read a small file from the device instead
// of from the page cache. OS does on Linux.
type UncachedReader interface {
	ReadFileUncached(name string) ([]byte, error)
}

// ProbeIdentity is ReadIdentity for the question "is the disk still there":
// a cached copy would answer for a device that has since failed. An FS that
// cannot bypass its cache is read normally.
func ProbeIdentity(fsys FS) (Identity, error) {
	read := func(name string) ([]byte, error) { return ReadFile(fsys, name) }
	if u, ok := fsys.(UncachedReader); ok {
		read = u.ReadFileUncached
	}
	data, err := read(IdentityFile)
	if err != nil {
		return Identity{}, fmt.Errorf("probe identity: %w", err)
	}
	id, err := DecodeIdentity(data)
	if err != nil {
		return Identity{}, fmt.Errorf("probe identity: %w", err)
	}
	return id, nil
}
