package disk

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"unsafe"
)

// directAlign covers the buffer, offset and length alignment O_DIRECT asks
// for on 512-byte and 4 KiB sector devices.
const directAlign = 4096

// ReadFileUncached reads a file of less than directAlign bytes with O_DIRECT.
//
// Why the trouble: after the first read the identity file sits in the page
// cache, and an ordinary read keeps succeeding when the device underneath is
// dead. O_DIRECT makes the kernel fetch the data from the device. The price
// is that the buffer must be aligned in memory (Go gives no such guarantee,
// hence the over-allocation and the address arithmetic) and that there must
// be exactly one read call: a second one would start at an unaligned offset.
// Directory and inode lookups may still come from cache, as may the drive's
// own cache, so this catches more failures, not all of them.
//
// A file system without O_DIRECT answers EINVAL; it is read normally.
func (o *OS) ReadFileUncached(name string) ([]byte, error) {
	p, err := o.path(name)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_DIRECT, 0)
	if errors.Is(err, syscall.EINVAL) {
		return ReadFile(o, name)
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw := make([]byte, 2*directAlign)
	skip := (directAlign - int(uintptr(unsafe.Pointer(&raw[0]))%directAlign)) % directAlign
	buf := raw[skip : skip+directAlign]
	n, err := f.Read(buf)
	if errors.Is(err, syscall.EINVAL) {
		return ReadFile(o, name)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if n == len(buf) {
		return nil, fmt.Errorf("read %s: longer than %d bytes", name, directAlign-1)
	}
	return buf[:n], nil
}
