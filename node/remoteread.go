package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/volume"
)

// A remote read takes two requests at most (docs/replication.md §6). The
// first fetches the start of the record: the header, the name and the
// metadata, and for a small file the whole payload. The rest of a larger one
// is streamed by a second request, made only when the payload is read, so a
// HEAD or a dedup comparison never moves it. Neither node holds more than a
// buffer's worth of a large record.
//
// The serving node only hands over bytes. All verification is done here, by
// the same code that verifies a local read.

// remoteReadHead fetches the record's start and verifies it here exactly as a
// local read is verified (header, seq, check, name; payload CRC while
// streaming). release ends the stream and gives the memory back.
func (n *Node) remoteReadHead(ctx context.Context, host catalogue.NodeID, id catalogue.DiskID, bucket string, vol uint64,
	loc volume.Locator, name string) (*volume.Head, func(), error) {
	// The start of the record is held in memory until the caller releases
	// it, so it is reserved from the request memory budget first (503 when
	// full).
	reserve := min(int64(loc.Len), n.cfg.RemoteReadChunk)
	if !n.budget.tryAcquire(reserve) {
		return nil, nil, errBudget
	}
	v := &remoteRecord{n: n, ctx: ctx, host: host, disk: id, bucket: bucket, vol: vol, loc: loc}
	ok := false
	defer func() {
		if !ok {
			_ = v.Close()
			n.budget.release(reserve)
		}
	}()
	if err := v.extend(reserve); err != nil {
		return nil, nil, err
	}
	h, err := volume.ReadHead(v, loc, name)
	if err != nil {
		return nil, nil, err
	}
	v.payload = true
	ok = true
	var once sync.Once
	return h, func() {
		once.Do(func() {
			_ = v.Close()
			n.budget.release(reserve)
		})
	}, nil
}

// remoteRange asks the host for n bytes of the volume file at off.
func (v *remoteRecord) remoteRange(off, n int64) (io.ReadCloser, error) {
	at := v.loc
	at.Off, at.Len = off, uint32(n)
	resp, err := v.n.replicaStream(v.ctx, v.host, "readhead", v.disk, v.bucket, v.vol, nil, appendLocator(nil, at))
	if err != nil {
		return nil, err
	}
	if resp.Status != http.StatusOK {
		_ = resp.Body.Close()
		return nil, statusErr("readhead", resp.Status)
	}
	return resp.Body, nil
}

// remoteRecord is a read-only disk.File over one record on another node, so
// volume.ReadHead and the payload reader run unchanged on it. Offsets are
// those of the volume file. While the head is read, anything asked for is
// fetched and kept; the payload is then read once, in order.
type remoteRecord struct {
	n      *Node
	ctx    context.Context
	host   catalogue.NodeID
	disk   catalogue.DiskID
	bucket string
	vol    uint64
	loc    volume.Locator

	prefix  []byte        // the record from its start
	payload bool          // the head is verified: no more is kept
	rest    io.ReadCloser // the record from len(prefix), opened on first use
	pos     int64         // bytes of the record rest has delivered up to
}

// extend grows the kept prefix to size bytes of the record.
func (v *remoteRecord) extend(size int64) error {
	have := int64(len(v.prefix))
	if size <= have {
		return nil
	}
	body, err := v.remoteRange(v.loc.Off+have, size-have)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	b := make([]byte, size)
	copy(b, v.prefix)
	if _, err := io.ReadFull(body, b[have:]); err != nil {
		return fmt.Errorf("%w: readhead: short record: %w", errReplicaRemote, err)
	}
	v.prefix = b
	return nil
}

func (v *remoteRecord) ReadAt(p []byte, off int64) (int, error) {
	at := off - v.loc.Off
	if at < 0 || at+int64(len(p)) > int64(v.loc.Len) {
		return 0, io.ErrUnexpectedEOF // nothing outside the record is asked for
	}
	if !v.payload {
		if err := v.extend(at + int64(len(p))); err != nil {
			return 0, err
		}
		return copy(p, v.prefix[at:]), nil
	}
	k := 0
	if at < int64(len(v.prefix)) {
		k = copy(p, v.prefix[at:])
	}
	if k == len(p) {
		return k, nil
	}
	if v.rest == nil {
		v.pos = int64(len(v.prefix))
		body, err := v.remoteRange(v.loc.Off+v.pos, int64(v.loc.Len)-v.pos)
		if err != nil {
			return k, err
		}
		v.rest = body
	}
	if at+int64(k) != v.pos {
		return k, fmt.Errorf("%w: readhead: payload read out of order", errReplicaRemote)
	}
	m, err := io.ReadFull(v.rest, p[k:])
	v.pos += int64(m)
	if err != nil {
		return k + m, fmt.Errorf("%w: readhead: %w", errReplicaRemote, err)
	}
	return k + m, nil
}

var errReadOnly = errors.New("node: read-only remote record")

func (v *remoteRecord) WriteAt([]byte, int64) (int, error) { return 0, errReadOnly }
func (v *remoteRecord) Truncate(int64) error               { return errReadOnly }
func (v *remoteRecord) Size() (int64, error)               { return v.loc.Off + int64(v.loc.Len), nil }
func (v *remoteRecord) Sync() error                        { return nil }

func (v *remoteRecord) Close() error {
	if v.rest == nil {
		return nil
	}
	return v.rest.Close()
}

var _ disk.File = (*remoteRecord)(nil)
