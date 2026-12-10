package disk

import (
	"fmt"
	"syscall"
)

var _ UsageReader = (*OS)(nil)

// Usage asks the file system (statfs). Blocks reserved for root count as used.
func (o *OS) Usage() (capacity, used int64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(o.root, &st); err != nil {
		return 0, 0, fmt.Errorf("disk usage: %w", err)
	}
	size := int64(st.Bsize)
	return int64(st.Blocks) * size, int64(st.Blocks-st.Bavail) * size, nil
}
