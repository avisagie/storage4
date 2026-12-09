package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/format"
	"storage4/nameindex"
	"storage4/transport"
	"storage4/volume"
)

// errReplicaRemote: a replica on another node refused or failed a verb.
var errReplicaRemote = errors.New("node: remote replica failed")

// replicaCall sends one replica verb to the node hosting disk.
func (n *Node) replicaCall(ctx context.Context, host catalogue.NodeID, verb string, disk catalogue.DiskID,
	bucket string, vol uint64, hdr map[string]string, body []byte) (int, []byte, error) {
	if n.d.Transport == nil {
		return 0, nil, fmt.Errorf("%w: no transport", errReplicaRemote)
	}
	h := http.Header{}
	h.Set(hdrDisk, disk.String())
	h.Set(hdrBucket, bucket)
	h.Set(hdrVolume, strconv.FormatUint(vol, 16))
	for k, v := range hdr {
		h.Set(k, v)
	}
	if n.cfg.InternalToken != "" {
		h.Set("Authorization", "Bearer "+n.cfg.InternalToken)
	}
	resp, err := n.d.Transport.Forward(ctx, host, &transport.Request{Method: http.MethodPost, Path: replicaPrefix + verb, Header: h, Body: body})
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %s: %w", errReplicaRemote, verb, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.Header.Get(transport.LeavingHeader) != "" {
		// The host is shutting down: place no new volume on it for a while.
		n.leavers.mark(host, n.d.Clock.Now().Add(n.cfg.LeaseTTL))
	}
	out, err := io.ReadAll(io.LimitReader(resp.Body, maxRequestBytes*2+1))
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %s: %w", errReplicaRemote, verb, err)
	}
	return resp.Status, out, nil
}

// remoteStatusError is a replica verb answered with a non-200 status.
type remoteStatusError struct {
	verb   string
	status int
}

func (e *remoteStatusError) Error() string {
	return fmt.Sprintf("%v: %s: status %d", errReplicaRemote, e.verb, e.status)
}

func (e *remoteStatusError) Unwrap() error { return errReplicaRemote }

func statusErr(verb string, status int) error {
	switch status {
	case http.StatusInsufficientStorage:
		return volume.ErrFull
	case http.StatusUnprocessableEntity:
		return fmt.Errorf("%w: %s: %w", errReplicaRemote, verb, volume.ErrShortReplica)
	}
	return &remoteStatusError{verb, status}
}

// isRemoteStatus reports whether err is a replica verb answered with status.
func isRemoteStatus(err error, status int) bool {
	var e *remoteStatusError
	return errors.As(err, &e) && e.status == status
}

// remoteReplica is a replica on a disk of another node, written through that
// node's replica service.
type remoteReplica struct {
	n      *Node
	host   catalogue.NodeID
	id     catalogue.DiskID
	bucket string
	vol    uint64
	length int64 // committed length after the last successful append
	err    error // sticky: after any failure the replica is dead to this owner
}

var _ replica = (*remoteReplica)(nil)

// createRemoteReplica creates the replica file on the host's disk. The seeds
// make every replica of the volume draw the same record checks.
func (n *Node) createRemoteReplica(ctx context.Context, host catalogue.NodeID, id catalogue.DiskID,
	hdr format.VolumeHeader, seed1, seed2 uint64, maxSize int64) (*remoteReplica, error) {
	body, err := format.AppendVolumeHeader(nil, hdr)
	if err != nil {
		return nil, err
	}
	status, out, err := n.replicaCall(ctx, host, "create", id, hdr.Bucket, hdr.VolumeID, map[string]string{
		hdrSeed:    strconv.FormatUint(seed1, 10) + "," + strconv.FormatUint(seed2, 10),
		hdrMaxSize: strconv.FormatInt(maxSize, 10),
	}, body)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusErr("create", status)
	}
	r := &wireReader{b: out}
	length := int64(r.u64())
	if err := r.done(); err != nil {
		return nil, fmt.Errorf("%w: create: %w", errReplicaRemote, err)
	}
	return &remoteReplica{n: n, host: host, id: id, bucket: hdr.Bucket, vol: hdr.VolumeID, length: length}, nil
}

func (r *remoteReplica) disk() catalogue.DiskID { return r.id }
func (r *remoteReplica) committed() int64       { return r.length }
func (r *remoteReplica) failed() error          { return r.err }

func (r *remoteReplica) fail(err error) error {
	if r.err == nil {
		r.err = err
	}
	return err
}

func (r *remoteReplica) append(entries []volume.Entry) ([]volume.Locator, error) {
	if r.err != nil {
		return nil, r.err
	}
	status, out, err := r.n.replicaCall(context.Background(), r.host, "append", r.id, r.bucket, r.vol,
		map[string]string{hdrBase: strconv.FormatInt(r.length, 10)}, encodeEntries(entries))
	if err != nil {
		return nil, r.fail(err)
	}
	if status != http.StatusOK {
		err := statusErr("append", status)
		if errors.Is(err, volume.ErrFull) {
			return nil, err // not a failure: every replica is full in lockstep
		}
		return nil, r.fail(err)
	}
	committed, locs, err := decodeAppendResult(out)
	if err != nil || len(locs) != len(entries) || committed < r.length {
		return nil, r.fail(fmt.Errorf("%w: append: bad answer", errReplicaRemote))
	}
	r.length = committed
	return locs, nil
}

// close tells the host to drop its writer (best effort; the volume is being
// sealed or abandoned anyway).
func (r *remoteReplica) close() {
	_, _, _ = r.n.replicaCall(context.Background(), r.host, "close", r.id, r.bucket, r.vol, nil, nil)
	if r.err == nil {
		r.err = errVolumeClosed
	}
}

func (r *remoteReplica) seal(mode string, committed int64, epoch, check uint32) (format.Seal, error) {
	status, out, err := r.n.replicaCall(context.Background(), r.host, "seal", r.id, r.bucket, r.vol, map[string]string{
		hdrMode:      mode,
		hdrCommitted: strconv.FormatInt(committed, 10),
		hdrEpoch:     strconv.FormatUint(uint64(epoch), 10),
		hdrCheck:     strconv.FormatUint(uint64(check), 10),
	}, nil)
	if err != nil {
		return format.Seal{}, err
	}
	if status != http.StatusOK {
		return format.Seal{}, statusErr("seal", status)
	}
	s, err := decodeSeal(out)
	if err != nil {
		return format.Seal{}, fmt.Errorf("%w: seal: %w", errReplicaRemote, err)
	}
	return s, nil
}

// sealLive asks the host's writer to seal itself (same seal check on every
// replica); a host that lost its writer seals from the file instead. The
// host builds the indexes, so no in-memory index comes back.
func (r *remoteReplica) sealLive(epoch uint32) (format.Seal, *volume.Idx, error) {
	s, err := r.seal("live", r.length, epoch, r.n.randUint32())
	return s, nil, err
}

func (r *remoteReplica) sealFile(_ string, _ uint64, committed int64, epoch uint32, rnd func() uint32) (format.Seal, error) {
	return r.seal("file", committed, epoch, rnd())
}

// writeIndexes is done by the host as part of the seal (docs/replication.md §3).
func (r *remoteReplica) writeIndexes(string, uint64, *volume.Idx, *nameindex.Builder) error {
	return nil
}

func (r *remoteReplica) readHead(bucket string, id uint64, loc volume.Locator, name string) (*volume.Head, func(), error) {
	return r.n.remoteReadHead(context.Background(), r.host, r.id, bucket, id, loc, name)
}

func (r *remoteReplica) slot(int) {} // the host counts its own open replicas

func (r *remoteReplica) suspect(now time.Time) { r.n.suspects.mark(r.id, now) }

// remoteReadHead fetches the raw record and verifies it here exactly as a
// local read is verified (header, seq, check, name; payload CRC while
// streaming).
func (n *Node) remoteReadHead(ctx context.Context, host catalogue.NodeID, id catalogue.DiskID, bucket string, vol uint64,
	loc volume.Locator, name string) (*volume.Head, func(), error) {
	// The whole record is held in memory until the caller releases it, so it
	// is reserved from the request memory budget first (503 when full).
	reserve := int64(loc.Len)
	if !n.budget.tryAcquire(reserve) {
		return nil, nil, errBudget
	}
	ok := false
	defer func() {
		if !ok {
			n.budget.release(reserve)
		}
	}()
	status, out, err := n.replicaCall(ctx, host, "readhead", id, bucket, vol, nil, appendLocator(nil, loc))
	if err != nil {
		return nil, nil, err
	}
	if status != http.StatusOK {
		return nil, nil, statusErr("readhead", status)
	}
	if int64(len(out)) != int64(loc.Len) {
		return nil, nil, fmt.Errorf("%w: readhead: short record", errReplicaRemote)
	}
	h, err := volume.ReadHead(&recordView{off: loc.Off, b: out}, loc, name)
	if err != nil {
		return nil, nil, err
	}
	ok = true
	var once sync.Once
	return h, func() { once.Do(func() { n.budget.release(reserve) }) }, nil
}

// remoteLookup finds name in a sealed replica on another node through its
// .nidx; nameindex.ErrNotFound if the volume holds no such record.
func (n *Node) remoteLookup(ctx context.Context, host catalogue.NodeID, id catalogue.DiskID, bucket string, vol uint64, name string) (volume.Locator, error) {
	status, out, err := n.replicaCall(ctx, host, "lookup", id, bucket, vol, nil, []byte(name))
	if err != nil {
		return volume.Locator{}, err
	}
	switch status {
	case http.StatusOK:
	case http.StatusNotFound:
		return volume.Locator{}, nameindex.ErrNotFound
	case http.StatusUnavailableForLegalReasons:
		return volume.Locator{}, nameindex.ErrErased
	default:
		return volume.Locator{}, statusErr("lookup", status)
	}
	loc, err := decodeLocator(out)
	if err != nil {
		return volume.Locator{}, fmt.Errorf("%w: lookup: %w", errReplicaRemote, err)
	}
	return loc, nil
}

// remoteStat reports the length and seal state of a replica file.
func (n *Node) remoteStat(ctx context.Context, host catalogue.NodeID, id catalogue.DiskID, bucket string, vol uint64) (replicaStat, error) {
	status, out, err := n.replicaCall(ctx, host, "stat", id, bucket, vol, nil, nil)
	if err != nil {
		return replicaStat{}, err
	}
	if status != http.StatusOK {
		return replicaStat{}, statusErr("stat", status)
	}
	s, err := decodeStat(out)
	if err != nil {
		return replicaStat{}, fmt.Errorf("%w: %w", errReplicaRemote, err)
	}
	return s, nil
}

// recordView is a read-only disk.File holding one record at its offset, so the
// local verification code (volume.ReadHead) runs unchanged on remote bytes.
type recordView struct {
	off int64
	b   []byte
}

func (v *recordView) ReadAt(p []byte, off int64) (int, error) {
	if off < v.off || off > v.off+int64(len(v.b)) {
		return 0, io.EOF
	}
	k := copy(p, v.b[off-v.off:])
	if k < len(p) {
		return k, io.EOF
	}
	return k, nil
}

var errReadOnly = errors.New("node: read-only record view")

func (v *recordView) WriteAt([]byte, int64) (int, error) { return 0, errReadOnly }
func (v *recordView) Truncate(int64) error               { return errReadOnly }
func (v *recordView) Size() (int64, error)               { return v.off + int64(len(v.b)), nil }
func (v *recordView) Sync() error                        { return nil }
func (v *recordView) Close() error                       { return nil }

var _ disk.File = (*recordView)(nil)

// suspectDisks remembers remote disks whose replica failed, so placement
// avoids them for a while (local disks keep their own suspectUntil).
type suspectDisks struct {
	mu sync.Mutex
	m  map[catalogue.DiskID]time.Time
}

func (s *suspectDisks) mark(id catalogue.DiskID, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = map[catalogue.DiskID]time.Time{}
	}
	s.m[id] = now.Add(suspectFor)
}

func (s *suspectDisks) suspect(id catalogue.DiskID, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return now.Before(s.m[id])
}

// remoteClose closes a replica at its host (the fence of a takeover,
// docs/handover.md §4). nil means the host answered: the replica refuses
// appends from now on (closed now, or already unknown to its host).
func (n *Node) remoteClose(ctx context.Context, host catalogue.NodeID, id catalogue.DiskID, bucket string, vol uint64) error {
	status, _, err := n.replicaCall(ctx, host, "close", id, bucket, vol, nil, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return statusErr("close", status)
	}
	return nil
}
