package node

import (
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/format"
	"storage4/nameindex"
	"storage4/names"
	"storage4/transport"
	"storage4/volume"
)

// The replica service (docs/replication.md §3): every node serves replica
// verbs for its own disks to the owners of the volumes, on the internal
// handler only. It never decides anything itself: no seal of its own accord,
// no repair, no catalogue writes.

const replicaPrefix = "/internal/replica/"

// Request headers of the replica verbs.
const (
	hdrDisk      = "X-S4-Disk"
	hdrBucket    = "X-S4-Bucket"
	hdrVolume    = "X-S4-Volume"
	hdrBase      = "X-S4-Base"      // append: the committed length the batch starts at
	hdrSeed      = "X-S4-Seed"      // create: "seed1,seed2" of the check generator
	hdrMaxSize   = "X-S4-Max-Size"  // create
	hdrMode      = "X-S4-Mode"      // seal: "live" or "file"
	hdrCommitted = "X-S4-Committed" // seal
	hdrEpoch     = "X-S4-Epoch"     // seal
	hdrCheck     = "X-S4-Check"     // seal, file mode
	hdrLenient   = "X-S4-Lenient"   // erase: the replica failed; skip records that do not match
	hdrOffset    = "X-S4-Offset"    // readfile
	hdrLength    = "X-S4-Length"    // readfile
)

type hostKey struct {
	disk catalogue.DiskID
	vol  uint64
}

// hosted is an open replica this node writes on behalf of an owner. It lives
// in memory only: after a restart the registry is empty and the owner's next
// append is refused (a restarted replica host never resumes a volume).
type hosted struct {
	mu sync.Mutex
	d  *localDisk
	w  *volume.Writer
}

type hostRegistry struct {
	mu sync.Mutex
	m  map[hostKey]*hosted
}

func (h *hostRegistry) get(k hostKey) *hosted {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.m[k]
}

func (h *hostRegistry) put(k hostKey, r *hosted) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.m == nil {
		h.m = map[hostKey]*hosted{}
	}
	if h.m[k] != nil {
		return false
	}
	h.m[k] = r
	return true
}

// take removes and returns the entry.
func (h *hostRegistry) take(k hostKey) *hosted {
	h.mu.Lock()
	defer h.mu.Unlock()
	r := h.m[k]
	delete(h.m, k)
	return r
}

// closeBucket closes every hosted replica of bucket on disk d (its files are
// being moved to the trash) and reports how many.
func (h *hostRegistry) closeBucket(d *localDisk, bucket string) int {
	h.mu.Lock()
	var take []*hosted
	for k, r := range h.m {
		if r.d == d && r.w.Header().Bucket == bucket {
			take = append(take, r)
			delete(h.m, k)
		}
	}
	h.mu.Unlock()
	for _, r := range take {
		r.mu.Lock()
		r.w.Close()
		r.mu.Unlock()
		r.d.mu.Lock()
		r.d.open--
		r.d.mu.Unlock()
	}
	return len(take)
}

// keys lists the open entries (DebugState).
func (h *hostRegistry) keys() []hostKey {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]hostKey, 0, len(h.m))
	for k := range h.m {
		out = append(out, k)
	}
	return out
}

// closeAll drops every hosted writer (Stop).
func (h *hostRegistry) closeAll() {
	h.mu.Lock()
	m := h.m
	h.m = nil
	h.mu.Unlock()
	for _, r := range m {
		r.mu.Lock()
		r.w.Close()
		r.d.mu.Lock()
		r.d.open--
		r.d.mu.Unlock()
		r.mu.Unlock()
	}
}

// replicaError is a refusal with its status.
type replicaError struct {
	code int
	msg  string
}

func (e *replicaError) Error() string { return e.msg }

var (
	// Status codes of the replica service (internal wire protocol): 404 only
	// means "name not in this volume" (lookup); 410 means the volume file does
	// not exist on this disk (the replica is gone: recovery marks it lost);
	// 503 means the disk is not served here now (it may be later: never lost).
	// Mixing these made a disk the host had left out read as "name absent"
	// (simulator, 2026-12-04).
	errHostUnknownDisk = &replicaError{http.StatusServiceUnavailable, "disk not served by this node"}
	errHostNoVolume    = &replicaError{http.StatusGone, "no such volume"}
	errHostNoReplica   = &replicaError{http.StatusConflict, "no open replica (sealed, closed or host restarted)"}
	errHostNotSealed   = &replicaError{http.StatusConflict, "volume not sealed"}
	errHostBadRequest  = &replicaError{http.StatusBadRequest, "bad request"}
	errHostOutOfStep   = &replicaError{http.StatusConflict, "append does not start at the replica's committed length"}
)

func (n *Node) serveReplica(w http.ResponseWriter, r *http.Request) {
	verb := strings.TrimPrefix(r.URL.Path, replicaPrefix)
	if n.leaving.Load() {
		// Owners avoid this node for new replicas while it shuts down
		// (docs/handover.md §12 item 8).
		w.Header().Set(transport.LeavingHeader, "1")
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBytes*4+1))
	if err != nil {
		replicaFail(w, err)
		return
	}
	d, k, bucket, err := n.replicaTarget(r)
	if err != nil {
		replicaFail(w, err)
		return
	}
	if verb == "readhead" && r.Method == http.MethodPost {
		n.serveRange(w, d, k, bucket, body)
		return
	}
	var out []byte
	switch {
	case verb == "create" && r.Method == http.MethodPost:
		out, err = n.hostCreate(r, d, k, body)
	case verb == "append" && r.Method == http.MethodPost:
		out, err = n.hostAppend(r, k, body)
	case verb == "seal" && r.Method == http.MethodPost:
		out, err = n.hostSeal(r, d, k, bucket)
	case verb == "close" && r.Method == http.MethodPost:
		n.hostClose(k)
	case verb == "lookup" && r.Method == http.MethodPost:
		out, err = n.hostLookup(d, k, bucket, body)
	case verb == "stat" && r.Method == http.MethodPost:
		out, err = n.hostStat(d, k, bucket)
	case verb == "versions" && r.Method == http.MethodPost:
		out, err = n.hostVersions(d, k, bucket, body)
	case verb == "erase" && r.Method == http.MethodPost:
		err = n.hostErase(d, k, bucket, body, r.Header.Get(hdrLenient) == "1")
	case verb == "readfile" && r.Method == http.MethodPost:
		out, err = n.hostReadFile(r, d, k, bucket)
	default:
		err = &replicaError{http.StatusBadRequest, "unknown replica verb"}
	}
	if err != nil {
		replicaFail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(out)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}

func replicaFail(w http.ResponseWriter, err error) {
	var re *replicaError
	switch {
	case errors.As(err, &re):
		plain(w, re.code, re.msg)
	case errors.Is(err, volume.ErrFull):
		plain(w, http.StatusInsufficientStorage, "volume full")
	case errors.Is(err, nameindex.ErrNotFound):
		plain(w, http.StatusNotFound, "not found")
	case errors.Is(err, nameindex.ErrErased):
		plain(w, http.StatusUnavailableForLegalReasons, "erased")
	case errors.Is(err, volume.ErrNotSealed):
		plain(w, http.StatusConflict, "volume not sealed")
	case errors.Is(err, disk.ErrNotExist):
		plain(w, http.StatusGone, "no such volume")
	case errors.Is(err, volume.ErrShortReplica):
		plain(w, http.StatusUnprocessableEntity, "replica shorter than committed length")
	case errors.Is(err, volume.ErrSealMismatch):
		plain(w, http.StatusUnprocessableEntity, "sealed at another length")
	default:
		plain(w, http.StatusInternalServerError, "replica error")
	}
}

// replicaTarget parses the disk, bucket and volume every verb carries.
func (n *Node) replicaTarget(r *http.Request) (*localDisk, hostKey, string, error) {
	id, err := catalogue.ParseDiskID(r.Header.Get(hdrDisk))
	if err != nil {
		return nil, hostKey{}, "", errHostBadRequest
	}
	d := n.local(id)
	if d == nil {
		return nil, hostKey{}, "", errHostUnknownDisk
	}
	bucket := r.Header.Get(hdrBucket)
	if names.ValidateBucket(bucket) != nil {
		return nil, hostKey{}, "", errHostBadRequest
	}
	vol, err := strconv.ParseUint(r.Header.Get(hdrVolume), 16, 64)
	if err != nil {
		return nil, hostKey{}, "", errHostBadRequest
	}
	return d, hostKey{id, vol}, bucket, nil
}

func headerInt(r *http.Request, name string) (int64, error) {
	v, err := strconv.ParseInt(r.Header.Get(name), 10, 64)
	if err != nil {
		return 0, errHostBadRequest
	}
	return v, nil
}

func (n *Node) hostCreate(r *http.Request, d *localDisk, k hostKey, body []byte) ([]byte, error) {
	hdr, _, err := format.DecodeVolumeHeader(body)
	if err != nil || hdr.VolumeID != k.vol || hdr.ClusterID != n.meta.ClusterID {
		return nil, errHostBadRequest
	}
	s1, s2, ok := strings.Cut(r.Header.Get(hdrSeed), ",")
	seed1, err1 := strconv.ParseUint(s1, 10, 64)
	seed2, err2 := strconv.ParseUint(s2, 10, 64)
	maxSize, err3 := headerInt(r, hdrMaxSize)
	if !ok || err1 != nil || err2 != nil || err3 != nil {
		return nil, errHostBadRequest
	}
	if n.leaving.Load() {
		return nil, &replicaError{http.StatusServiceUnavailable, "node is leaving"}
	}
	if !d.placeable(n.d.Clock.Now()) {
		return nil, &replicaError{http.StatusServiceUnavailable, "disk takes no new volumes"}
	}
	pcg := rand.New(rand.NewPCG(seed1, seed2))
	wr, err := volume.Create(d.fs, hdr, volume.Options{MaxSize: maxSize, Rand: pcg.Uint32})
	if err != nil {
		d.markSuspect(n.d.Clock.Now())
		return nil, err
	}
	if !n.hosted.put(k, &hosted{d: d, w: wr}) {
		wr.Close()
		return nil, &replicaError{http.StatusConflict, "replica already open"}
	}
	d.mu.Lock()
	d.open++
	d.mu.Unlock()
	return putU64(nil, uint64(wr.Committed())), nil
}

func (n *Node) hostAppend(r *http.Request, k hostKey, body []byte) ([]byte, error) {
	base, err := headerInt(r, hdrBase)
	if err != nil {
		return nil, err
	}
	entries, err := decodeEntries(body)
	if err != nil {
		return nil, errHostBadRequest
	}
	h := n.hosted.get(k)
	if h == nil {
		return nil, errHostNoReplica
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.w.Err() != nil {
		return nil, errHostNoReplica
	}
	// A duplicated or replayed batch does not start at the end: refuse it,
	// so a replica never holds a batch twice.
	if h.w.Committed() != base {
		return nil, errHostOutOfStep
	}
	locs, err := h.w.Append(entries)
	if err != nil {
		return nil, err
	}
	return encodeAppendResult(h.w.Committed(), locs), nil
}

func (n *Node) hostSeal(r *http.Request, d *localDisk, k hostKey, bucket string) ([]byte, error) {
	committed, err1 := headerInt(r, hdrCommitted)
	epoch, err2 := headerInt(r, hdrEpoch)
	check, err3 := headerInt(r, hdrCheck)
	if err1 != nil || err2 != nil || err3 != nil || epoch < 0 || epoch > 1<<32-1 || check < 0 || check > 1<<32-1 {
		return nil, errHostBadRequest
	}
	var seal format.Seal
	var idx *volume.Idx
	var err error
	sealed := false
	if h := n.hosted.take(k); h != nil {
		h.mu.Lock()
		// Live seal: the writer is healthy and exactly at the owner's length,
		// so it seals itself and every replica draws the same seal check.
		if r.Header.Get(hdrMode) == "live" && h.w.Err() == nil && h.w.Committed() == committed {
			if s, err := h.w.Seal(uint32(epoch)); err == nil {
				if x, err := h.w.Idx(); err == nil {
					seal, idx, sealed = s, x, true
				}
			}
		}
		h.w.Close()
		h.mu.Unlock()
		d.mu.Lock()
		d.open--
		d.mu.Unlock()
	}
	if !sealed {
		chk := uint32(check)
		seal, err = volume.SealFile(d.fs, volume.Path(bucket, k.vol), committed, uint32(epoch), func() uint32 { return chk })
		if err != nil {
			return nil, err
		}
	}
	// Indexes are caches built from this replica's own file (docs/replication.md
	// §3); failing to write them is not a failed seal.
	if idx != nil {
		err = volume.WriteIdx(d.fs, bucket, idx)
	} else {
		_, _, err = volume.EnsureIdx(d.fs, bucket, k.vol)
	}
	if err == nil {
		_, err = d.store.Ensure(bucket, k.vol)
	}
	if err != nil {
		n.d.Alarms.Raise(AlarmIndexRebuilt, Info, "an index file could not be written at seal")
	}
	return encodeSeal(seal), nil
}

func (n *Node) hostClose(k hostKey) {
	if h := n.hosted.take(k); h != nil {
		h.mu.Lock()
		h.w.Close()
		h.mu.Unlock()
		h.d.mu.Lock()
		h.d.open--
		h.d.mu.Unlock()
	}
}

func (n *Node) hostLookup(d *localDisk, k hostKey, bucket string, body []byte) ([]byte, error) {
	name := string(body)
	if names.ValidateName(name) != nil {
		return nil, errHostBadRequest
	}
	hit, err := d.store.Lookup(bucket, k.vol, name)
	if err != nil {
		return nil, err
	}
	loc := hit.Loc
	hit.Release()
	return appendLocator(nil, loc), nil
}

// serveRange is the readhead verb: it streams the bytes of the volume file a
// locator names (a record, or a part of one) through a small buffer. It
// verifies nothing; the reader does.
func (n *Node) serveRange(w http.ResponseWriter, d *localDisk, k hostKey, bucket string, body []byte) {
	loc, err := decodeLocator(body)
	if err != nil || loc.Off < 0 || loc.Len == 0 || loc.Len > maxRequestBytes*2 {
		replicaFail(w, errHostBadRequest)
		return
	}
	f, err := d.fs.OpenFile(volume.Path(bucket, k.vol), 0)
	if err != nil {
		if errors.Is(err, disk.ErrNotExist) {
			err = errHostNoVolume
		}
		replicaFail(w, err)
		return
	}
	defer f.Close()
	if size, err := f.Size(); err != nil || size < loc.Off+int64(loc.Len) {
		replicaFail(w, io.ErrUnexpectedEOF)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatUint(uint64(loc.Len), 10))
	w.WriteHeader(http.StatusOK)
	src := io.NewSectionReader(f, loc.Off, int64(loc.Len))
	if k, err := io.CopyBuffer(w, src, make([]byte, 64<<10)); err != nil || k != int64(loc.Len) {
		panic(http.ErrAbortHandler) // the reader must see a broken transfer
	}
}

func (n *Node) hostStat(d *localDisk, k hostKey, bucket string) ([]byte, error) {
	f, err := d.fs.OpenFile(volume.Path(bucket, k.vol), 0)
	if err != nil {
		if errors.Is(err, disk.ErrNotExist) {
			return nil, errHostNoVolume
		}
		return nil, err
	}
	defer f.Close()
	res, err := volume.Scan(f, nil)
	if err != nil {
		return nil, err
	}
	st := replicaStat{Size: res.Size, End: res.End, Sealed: res.Sealed}
	if res.Sealed && res.Seal != nil {
		st.Seal = *res.Seal
	}
	return encodeStat(st), nil
}
