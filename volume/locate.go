package volume

import (
	"fmt"

	"storage4/disk"
	"storage4/format"
)

// RecordID identifies a record within a volume as the erasure list does.
type RecordID struct{ Seq, Check uint32 }

// Located is what Locate found in a volume file.
type Located struct {
	Records map[RecordID]Locator
	// Complete: every record the file holds was accounted for, so one that
	// is not in Records was never there. False if some bytes could not be
	// attributed to a record.
	Complete bool
}

// maxHeadLen bounds the fixed header, region A and header_CRC of a record.
const maxHeadLen = format.RecordHeaderLen + format.MaxNameLen + 32 + format.MaxMetaLen + 4

// Locate finds the records of a damaged or unfinished volume file, for
// erasure only (docs/tools.md §3.1). Unlike Scan it does not require a record
// to be valid: it walks by the lengths of the fixed header, so that a torn
// erase head or a damaged body hides neither that record nor those behind it.
//
// Lengths from a header whose CRC does not verify are trusted only if another
// record, or the end of the data, is where they say: erasing by a damaged
// length could zero a neighbour. Where the walk cannot continue it resyncs
// (format-v1 §5). A record cut off by the end of the file is included, with
// its full length.
func Locate(f disk.File) (Located, error) {
	res := Located{Records: map[RecordID]Locator{}, Complete: true}
	fail := func(err error) (Located, error) { return Located{}, fmt.Errorf("volume locate: %w", err) }
	size, err := f.Size()
	if err != nil {
		return fail(err)
	}
	w := &window{f: f, size: size}
	_, first, err := w.volumeHeader()
	if err != nil {
		return Located{}, err
	}
	var lastSeq uint32 // of headers that verified
	for off := int64(first); size-off >= format.RecordHeaderLen; {
		b, err := w.peek(off, format.RecordHeaderLen)
		if err != nil {
			return fail(err)
		}
		fh, perr := format.ParseFixedHeader(b)
		var next int64
		verified, trusted := false, false
		if perr == nil {
			next = off + int64(fh.Len(0))
			if hl := fh.HeadLen(0); off+int64(hl) <= size {
				if b, err = w.peek(off, hl); err != nil {
					return fail(err)
				}
				_, _, _, derr := format.DecodeHead(b, 0)
				verified = derr == nil
			}
			switch {
			case verified && next <= size:
				trusted, lastSeq = true, fh.Seq
			case next == size:
				trusted = true
			case next < size:
				if trusted, err = recordOrEnd(w, next, fh.Seq); err != nil {
					return fail(err)
				}
			}
		} else if zero, err := zeroFrom(f, off, size); err != nil {
			return fail(err)
		} else if zero {
			break // nothing there
		}
		loc := Locator{Seq: fh.Seq, Check: fh.Check, Off: off}
		if perr == nil {
			loc.Len = uint32(fh.Len(0))
		}
		if trusted {
			res.Records[RecordID{fh.Seq, fh.Check}] = loc
			off = next
			continue
		}
		at, found, err := resync(f, off+8, size, lastSeq)
		if err != nil {
			return fail(err)
		}
		if perr == nil && next > size && !found {
			// Cut off by the end of the file. It is the last record if its
			// header verifies or the file ends inside its head.
			res.Records[RecordID{fh.Seq, fh.Check}] = loc
			if !verified && off+int64(fh.HeadLen(0)) <= size {
				res.Complete = false
			}
			break
		}
		res.Complete = false
		if !found {
			break
		}
		off = at
	}
	return res, nil
}

// recordOrEnd reports whether a record with a higher seq, or only zeros or
// less than a header, is at off.
func recordOrEnd(w *window, off int64, seq uint32) (bool, error) {
	if w.size-off < format.RecordHeaderLen {
		return true, nil
	}
	b, err := w.peek(off, format.RecordHeaderLen)
	if err != nil {
		return false, err
	}
	if fh, err := format.ParseFixedHeader(b); err == nil {
		return fh.Seq > seq, nil
	}
	return zeroFrom(w.f, off, w.size)
}

func zeroFrom(f disk.File, off, size int64) (bool, error) {
	buf := make([]byte, min(size-off, chunk))
	for off < size {
		b := buf[:min(size-off, int64(len(buf)))]
		if err := readFull(f, b, off); err != nil {
			return false, err
		}
		for _, c := range b {
			if c != 0 {
				return false, nil
			}
		}
		off += int64(len(b))
	}
	return true, nil
}

// resync is format.Resync over the file, a chunk at a time. Chunks overlap by
// the largest head, so that none is missed at a boundary.
func resync(f disk.File, from, size int64, lastSeq uint32) (int64, bool, error) {
	buf := make([]byte, min(max(size-from, 0), chunk+maxHeadLen))
	for from < size {
		b := buf[:min(size-from, int64(len(buf)))]
		if err := readFull(f, b, from); err != nil {
			return 0, false, err
		}
		if at, ok := format.Resync(b, 0, lastSeq, 0); ok {
			return from + int64(at), true, nil
		}
		from += chunk
	}
	return 0, false, nil
}
