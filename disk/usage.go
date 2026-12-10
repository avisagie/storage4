package disk

// UsageReader is an FS that knows how full its device is. OS does on Linux.
type UsageReader interface {
	// Usage returns the size of the file system and how much of it is not
	// available to the node, in bytes.
	Usage() (capacity, used int64, err error)
}
