package node

import (
	"encoding/binary"
	"errors"
	"fmt"

	"storage4/format"
	"storage4/volume"
)

// Wire encodings of the replica service bodies (docs/replication.md §3).
// Little-endian, length-prefixed; decoders never panic and reject trailing
// bytes. These are internal to one cluster version, not a permanent format.

var errWire = errors.New("node: malformed replica message")

type wireReader struct {
	b   []byte
	err error
}

func (r *wireReader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > len(r.b) {
		r.err = errWire
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

func (r *wireReader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (r *wireReader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

func (r *wireReader) done() error {
	if r.err == nil && len(r.b) != 0 {
		r.err = errWire
	}
	return r.err
}

func putU32(dst []byte, v uint32) []byte { return binary.LittleEndian.AppendUint32(dst, v) }
func putU64(dst []byte, v uint64) []byte { return binary.LittleEndian.AppendUint64(dst, v) }

// encodeEntries: count, then per entry name, sha256, metadata, payload.
func encodeEntries(es []volume.Entry) []byte {
	n := 4
	for _, e := range es {
		n += 4 + len(e.Name) + 32 + 4 + len(e.Metadata) + 4 + len(e.Payload)
	}
	b := make([]byte, 0, n)
	b = putU32(b, uint32(len(es)))
	for _, e := range es {
		b = putU32(b, uint32(len(e.Name)))
		b = append(b, e.Name...)
		b = append(b, e.SHA256[:]...)
		b = putU32(b, uint32(len(e.Metadata)))
		b = append(b, e.Metadata...)
		b = putU32(b, uint32(len(e.Payload)))
		b = append(b, e.Payload...)
	}
	return b
}

func decodeEntries(b []byte) ([]volume.Entry, error) {
	r := &wireReader{b: b}
	n := r.u32()
	if r.err != nil || int(n) > len(b)/44 { // every entry takes at least 44 bytes
		return nil, errWire
	}
	es := make([]volume.Entry, 0, n)
	for range n {
		var e volume.Entry
		e.Name = string(r.take(int(r.u32())))
		copy(e.SHA256[:], r.take(32))
		if m := r.take(int(r.u32())); len(m) > 0 {
			e.Metadata = append([]byte(nil), m...)
		}
		e.Payload = r.take(int(r.u32()))
		if r.err != nil {
			return nil, r.err
		}
		es = append(es, e)
	}
	return es, r.done()
}

const locatorWireLen = 4 + 4 + 8 + 4

func appendLocator(b []byte, l volume.Locator) []byte {
	b = putU32(b, l.Seq)
	b = putU32(b, l.Check)
	b = putU64(b, uint64(l.Off))
	return putU32(b, l.Len)
}

func readLocator(r *wireReader) volume.Locator {
	return volume.Locator{Seq: r.u32(), Check: r.u32(), Off: int64(r.u64()), Len: r.u32()}
}

func decodeLocator(b []byte) (volume.Locator, error) {
	r := &wireReader{b: b}
	l := readLocator(r)
	return l, r.done()
}

// encodeAppendResult: committed length, count, locators.
func encodeAppendResult(committed int64, locs []volume.Locator) []byte {
	b := make([]byte, 0, 12+len(locs)*locatorWireLen)
	b = putU64(b, uint64(committed))
	b = putU32(b, uint32(len(locs)))
	for _, l := range locs {
		b = appendLocator(b, l)
	}
	return b
}

func decodeAppendResult(b []byte) (int64, []volume.Locator, error) {
	r := &wireReader{b: b}
	committed := int64(r.u64())
	n := r.u32()
	if r.err != nil || int(n) > len(b)/locatorWireLen {
		return 0, nil, errWire
	}
	locs := make([]volume.Locator, n)
	for i := range locs {
		locs[i] = readLocator(r)
	}
	return committed, locs, r.done()
}

func encodeSeal(s format.Seal) []byte {
	b := putU64(nil, s.CommittedLength)
	b = putU32(b, s.Epoch)
	b = putU32(b, s.RecordCount)
	return putU32(b, s.LastSeq)
}

func decodeSeal(b []byte) (format.Seal, error) {
	r := &wireReader{b: b}
	s := format.Seal{CommittedLength: r.u64(), Epoch: r.u32(), RecordCount: r.u32(), LastSeq: r.u32()}
	return s, r.done()
}

// replicaStat is what the stat verb reports about a replica file.
type replicaStat struct {
	Size   int64 // file size
	End    int64 // end of the valid prefix
	Sealed bool
	Seal   format.Seal // valid when Sealed
}

func encodeStat(s replicaStat) []byte {
	b := putU64(nil, uint64(s.Size))
	b = putU64(b, uint64(s.End))
	sealed := uint32(0)
	if s.Sealed {
		sealed = 1
	}
	b = putU32(b, sealed)
	return append(b, encodeSeal(s.Seal)...)
}

func decodeStat(b []byte) (replicaStat, error) {
	r := &wireReader{b: b}
	s := replicaStat{Size: int64(r.u64()), End: int64(r.u64())}
	switch r.u32() {
	case 0:
	case 1:
		s.Sealed = true
	default:
		return s, errWire
	}
	s.Seal = format.Seal{CommittedLength: r.u64(), Epoch: r.u32(), RecordCount: r.u32(), LastSeq: r.u32()}
	if err := r.done(); err != nil {
		return s, fmt.Errorf("stat: %w", err)
	}
	return s, nil
}
