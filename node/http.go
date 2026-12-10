package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"syscall"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/format"
	"storage4/names"
	"storage4/transport"
)

// maxRequestBytes bounds one buffered request (file, metadata, multipart
// framing).
const maxRequestBytes = MaxFileSize + MaxMetadataSize + 1<<20

var (
	errBadRequest  = errors.New("bad request")
	errTooLarge    = errors.New("too large")
	errUnsupported = errors.New("unsupported media type")
	errBudget      = errors.New("memory budget full")
)

// Handler returns the node's HTTP API (docs/api.md). The host may mount it,
// or Config.ListenAddr makes the node serve it.
func (n *Node) Handler() http.Handler { return http.HandlerFunc(n.serve) }

// enter registers an in-flight request; false means the node is stopping and
// the answer has been written: 503, or with misdirect (a request a peer
// forwarded to us as the shard owner) 421, so the forwarder re-resolves at
// once instead of failing the client (docs/handover.md §6). Callers defer
// n.inflight.Done() on true.
func (n *Node) enter(w http.ResponseWriter, misdirect bool) bool {
	n.reqMu.RLock()
	defer n.reqMu.RUnlock()
	if n.stopping {
		w.Header().Set(transport.LeavingHeader, "1")
		if misdirect {
			n.cnt.misdirected.Add(1)
			plain(w, http.StatusMisdirectedRequest, "stopping")
			return false
		}
		retryLater(w, http.StatusServiceUnavailable, "shutting down")
		return false
	}
	n.inflight.Add(1)
	return true
}

func (n *Node) serve(w http.ResponseWriter, r *http.Request) {
	if !n.enter(w, false) {
		return
	}
	defer n.inflight.Done()

	if !n.authorized(r) {
		plain(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	// Only the internal listener honours the forwarding marker.
	r.Header.Del(transport.ForwardedHeader)
	n.dispatch(w, r, false)
}

// dispatch handles a validated-by-auth request. forwarded is true only for
// requests that arrived through the internal transport handler.
func (n *Node) dispatch(w http.ResponseWriter, r *http.Request, forwarded bool) {
	if r.URL.RawQuery != "" {
		plain(w, http.StatusBadRequest, "query strings are not accepted")
		return
	}
	kind, bucket, name, hasName, ok := parsePath(r.URL.EscapedPath())
	if !ok {
		plain(w, http.StatusBadRequest, "invalid path")
		return
	}
	if err := names.ValidateBucket(bucket); err != nil {
		plain(w, http.StatusBadRequest, "invalid bucket name")
		return
	}
	if hasName {
		if err := names.ValidateName(name); err != nil {
			plain(w, http.StatusBadRequest, "invalid name")
			return
		}
	}
	ctx := r.Context()
	switch {
	case kind == 'b' && !hasName:
		switch r.Method {
		case http.MethodPut:
			n.createBucket(ctx, w, r, bucket)
		case http.MethodDelete:
			n.deleteBucket(ctx, w, bucket)
		default:
			plain(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	case kind == 'b':
		switch r.Method {
		case http.MethodPut:
			if !n.routeObject(w, r, bucket, name, forwarded) {
				n.handlePut(ctx, w, r, bucket, name)
			}
		case http.MethodGet, http.MethodHead:
			if !n.routeObject(w, r, bucket, name, forwarded) {
				n.handleGet(ctx, w, r, bucket, name)
			}
		case http.MethodDelete:
			if !n.routeObject(w, r, bucket, name, forwarded) {
				n.handleErase(ctx, w, bucket, name)
			}
		default:
			plain(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	default: // 'm'
		if !hasName {
			plain(w, http.StatusBadRequest, "invalid path")
			return
		}
		if r.Method != http.MethodGet {
			plain(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		if !n.routeObject(w, r, bucket, name, forwarded) {
			n.handleMeta(ctx, w, bucket, name)
		}
	}
}

// authorized checks the bearer token. Both sides are hashed first so the
// comparison takes the same time whatever the header holds, token length
// included.
func (n *Node) authorized(r *http.Request) bool {
	if n.tokenHash == nil {
		return true
	}
	got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
	return subtle.ConstantTimeCompare(got[:], n.tokenHash[:]) == 1
}

// parsePath splits /b/{bucket}[/{name...}] and /m/{bucket}/{name...}.
// Percent-escapes are decoded; an escaped "/" (%2F) is refused so a name's
// segments are unambiguous.
func parsePath(esc string) (kind byte, bucket, name string, hasName, ok bool) {
	if len(esc) < 4 || esc[0] != '/' || (esc[1] != 'b' && esc[1] != 'm') || esc[2] != '/' {
		return 0, "", "", false, false
	}
	kind = esc[1]
	rest := esc[3:]
	if strings.Contains(strings.ToLower(rest), "%2f") {
		return 0, "", "", false, false
	}
	b, nm, has := strings.Cut(rest, "/")
	bu, err1 := url.PathUnescape(b)
	na, err2 := url.PathUnescape(nm)
	if err1 != nil || err2 != nil {
		return 0, "", "", false, false
	}
	if has && nm == "" {
		return 0, "", "", false, false // trailing slash
	}
	return kind, bu, na, has, true
}

func plain(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(code)
	io.WriteString(w, msg+"\n")
}

func retryLater(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Retry-After", "1")
	plain(w, code, msg)
}

// fail maps an error to a status. Messages never carry names, metadata or
// internal identifiers.
func (n *Node) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, catalogue.ErrLeaseHeld) && peerOnly(w):
		// Another node took the shard's lease between the sender's choice
		// and our attempt (two first writes raced). Tell the sender to
		// resolve again instead of failing the client's request.
		n.cnt.misdirected.Add(1)
		plain(w, http.StatusMisdirectedRequest, "misdirected")
	case errors.Is(err, errHandedOver) && peerOnly(w):
		// This node is leaving: the sender resolves again (the shard's lease
		// is already released) and avoids us for a while.
		n.cnt.misdirected.Add(1)
		w.Header().Set(transport.LeavingHeader, "1")
		plain(w, http.StatusMisdirectedRequest, "leaving")
	case errors.Is(err, errHandedOver):
		retryLater(w, http.StatusServiceUnavailable, "unavailable") // nobody else to take it
	case errors.Is(err, errBadRequest):
		plain(w, http.StatusBadRequest, "bad request")
	case errors.Is(err, errTooLarge):
		plain(w, http.StatusRequestEntityTooLarge, "file or metadata too large")
	case errors.Is(err, errUnsupported):
		plain(w, http.StatusUnsupportedMediaType, "unsupported content type")
	case errors.Is(err, errPrecondition):
		plain(w, http.StatusPreconditionFailed, "precondition failed")
	case errors.Is(err, catalogue.ErrBucketDeleted):
		plain(w, http.StatusGone, "gone")
	case errors.Is(err, catalogue.ErrBucketNotFound), errors.Is(err, errNoSuchName):
		plain(w, http.StatusNotFound, "not found")
	case errors.Is(err, catalogue.ErrBucketConflict):
		plain(w, http.StatusConflict, "bucket exists with different options")
	case errors.Is(err, errBudget):
		n.d.Alarms.Raise(AlarmMemoryBudget, Warning, "request buffer budget exhausted")
		retryLater(w, http.StatusServiceUnavailable, "busy")
	case errors.Is(err, catalogue.ErrUnavailable), errors.Is(err, catalogue.ErrLeaseHeld),
		errors.Is(err, catalogue.ErrLeaseLost), errors.Is(err, errNoReplicaSet),
		errors.Is(err, errLeaseUnavailable), errors.Is(err, errTooManyOpen),
		errors.Is(err, errRetriesExhausted), errors.Is(err, errLookupUncertain), errors.Is(err, errNoReplicaSealed), errors.Is(err, errReplicasUnreachable),
		errors.Is(err, errCounterUnavailable), errors.Is(err, errReplicaCreate), errors.Is(err, errOwnerUnreachable), errors.Is(err, context.Canceled):
		retryLater(w, http.StatusServiceUnavailable, "unavailable")
	case isDiskError(err):
		// A disk that is full or failing (for example while rebuilding an
		// index during shard recovery) is a condition to retry, not a bug.
		n.d.Logger.Warn("request failed on a disk error", "err", err.Error())
		retryLater(w, http.StatusServiceUnavailable, "unavailable")
	default:
		n.d.Logger.Error("request failed", "err", err.Error())
		plain(w, http.StatusInternalServerError, "internal error")
	}
}

// isDiskError reports whether err is a disk-level failure: no space, an I/O
// error (injected or real), or a disk that went away.
func isDiskError(err error) bool {
	return errors.Is(err, disk.ErrNoSpace) || errors.Is(err, disk.ErrIO) ||
		errors.Is(err, syscall.EIO) || errors.Is(err, disk.ErrCrashed)
}

func etagOf(sha [32]byte) string { return `"` + hex.EncodeToString(sha[:]) + `"` }

func setDigestHeaders(h http.Header, sha [32]byte) {
	h.Set("ETag", etagOf(sha))
	h.Set("Repr-Digest", "sha-256=:"+base64.StdEncoding.EncodeToString(sha[:])+":")
}

// ---- buckets ----

func (n *Node) createBucket(ctx context.Context, w http.ResponseWriter, r *http.Request, bucket string) {
	shards := n.cfg.DefaultShards
	body, err := io.ReadAll(io.LimitReader(r.Body, 4097))
	if err != nil || len(body) > 4096 {
		n.fail(w, errBadRequest)
		return
	}
	if len(bytes.TrimSpace(body)) > 0 {
		var opt struct {
			Shards *int `json:"shards"`
		}
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&opt); err != nil || dec.More() {
			n.fail(w, errBadRequest)
			return
		}
		if opt.Shards != nil {
			shards = *opt.Shards
		}
	}
	if err := names.ValidateShardCount(uint32(max(shards, 0))); err != nil {
		n.fail(w, errBadRequest)
		return
	}
	_, created, err := n.d.Catalogue.CreateBucket(ctx, bucket, shards)
	if err != nil {
		n.fail(w, err)
		return
	}
	if created {
		w.WriteHeader(http.StatusCreated)
	} else {
		w.WriteHeader(http.StatusOK)
	}
}

func (n *Node) deleteBucket(ctx context.Context, w http.ResponseWriter, bucket string) {
	err := n.d.Catalogue.DeleteBucket(ctx, bucket)
	n.forgetBucket(bucket)
	n.abandonBucket(bucket)
	if err != nil {
		n.fail(w, err)
		return
	}
	n.cnt.bucketDeletes.Add(1)
	w.WriteHeader(http.StatusAccepted)
}

// ---- PUT ----

func (n *Node) handlePut(ctx context.Context, w http.ResponseWriter, r *http.Request, bucket, name string) {
	n.cnt.ownerRequests.Add(1)
	var req putRequest
	if err := parseConditions(r, &req); err != nil {
		n.cnt.putsRejected.Add(1)
		n.fail(w, err)
		return
	}
	wantDigest, err := parseContentDigest(r.Header.Get("Content-Digest"))
	if err != nil {
		n.cnt.putsRejected.Add(1)
		n.fail(w, err)
		return
	}
	mt, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	multipartBody := false
	switch {
	case r.Header.Get("Content-Type") == "" || (err == nil && mt == "application/octet-stream"):
	case err == nil && mt == "multipart/form-data" && params["boundary"] != "":
		multipartBody = true
	default:
		n.cnt.putsRejected.Add(1)
		n.fail(w, errUnsupported)
		return
	}
	// Reserve buffer space before reading the body; never queue.
	limit := int64(MaxFileSize)
	if multipartBody {
		limit = maxRequestBytes
	}
	reserve := limit
	if cl := r.ContentLength; cl > limit {
		n.cnt.putsRejected.Add(1)
		n.fail(w, errTooLarge)
		return
	} else if cl >= 0 {
		reserve = cl
		if multipartBody {
			// The metadata part is buffered apart from the file part; its
			// slack (buffers are sized max+1) stays inside the reservation.
			reserve += MaxMetadataSize + 1
		}
	}
	if !n.budget.tryAcquire(reserve) {
		n.cnt.putsRejected.Add(1)
		n.fail(w, errBudget)
		return
	}
	defer n.budget.release(reserve)
	n.d.Alarms.Clear(AlarmMemoryBudget)

	if multipartBody {
		req.meta, req.payload, err = readMultipart(r.Body, params["boundary"], reserve)
	} else {
		req.payload, err = readBody(r.Body, MaxFileSize, reserve)
		// readBody takes an early end of the stream as the end of the body,
		// so a body shorter than its Content-Length (a client gone mid-upload,
		// or a consumed body) must be refused here, never stored.
		if err == nil && r.ContentLength >= 0 && int64(len(req.payload)) != r.ContentLength {
			err = errBadRequest
		}
	}
	if err != nil {
		n.cnt.putsRejected.Add(1)
		n.fail(w, err)
		return
	}
	req.sha = sha256.Sum256(req.payload)
	if wantDigest != nil && *wantDigest != req.sha {
		n.cnt.putsRejected.Add(1)
		n.fail(w, errBadRequest)
		return
	}
	b, err := n.bucket(ctx, bucket, true)
	if err == nil && b.State == catalogue.BucketDeleted {
		err = catalogue.ErrBucketDeleted
	}
	if err != nil {
		n.cnt.putsRejected.Add(1)
		n.fail(w, err)
		return
	}
	n.cnt.bytesIn.Add(uint64(len(req.payload)))
	stored, err := n.put(ctx, b, name, req)
	if errors.Is(err, errHandedOver) && !peerOnly(w) && n.relayHandedOver(w, r, bucket, name, &req, multipartBody, params["boundary"]) {
		return
	}
	if err != nil {
		n.cnt.putsRejected.Add(1)
		n.fail(w, err)
		return
	}
	setDigestHeaders(w.Header(), req.sha)
	if stored {
		n.cnt.putsStored.Add(1)
		w.WriteHeader(http.StatusCreated)
	} else {
		n.cnt.putsDeduplicated.Add(1)
		w.WriteHeader(http.StatusOK)
	}
}

// relayHandedOver serves a client PUT the local handler could not store
// because this node is leaving: the request, whose body is already buffered
// and validated, goes to the next owner (one hop, as for any request).
// Multipart bodies are rebuilt from metadata and file under the memory budget.
// It reports whether it answered; false leaves the answer to the caller (503).
func (n *Node) relayHandedOver(w http.ResponseWriter, r *http.Request, bucket, name string, req *putRequest, multipartBody bool, boundary string) bool {
	pb := &pendingBody{loaded: true}
	if multipartBody {
		extra := int64(len(req.payload)+len(req.meta)) + 1024
		if !n.budget.tryAcquire(extra) {
			return false
		}
		pb.reserved = extra
		var buf bytes.Buffer
		buf.Grow(int(extra))
		mw := multipart.NewWriter(&buf)
		if err := mw.SetBoundary(boundary); err != nil {
			pb.free(n)
			return false
		}
		part := func(field string, data []byte) error {
			h := textproto.MIMEHeader{}
			h.Set("Content-Disposition", `form-data; name="`+field+`"`)
			pw, err := mw.CreatePart(h)
			if err == nil {
				_, err = pw.Write(data)
			}
			return err
		}
		var err error
		if len(req.meta) > 0 {
			err = part("metadata", req.meta)
		}
		if err == nil {
			err = part("file", req.payload)
		}
		if err == nil {
			err = mw.Close()
		}
		if err != nil {
			pb.free(n)
			return false
		}
		pb.data = buf.Bytes()
	} else {
		pb.data = req.payload
	}
	defer pb.free(n)
	return n.route(w, r, bucket, name, false, pb)
}

// readBody reads a body of at most limit bytes into one buffer of hint+1 bytes
// (capped at limit+1), allocated once and never grown, so the memory a request
// holds is what the budget reserved for it. A body longer than limit is
// errTooLarge; a body longer than a hint below limit is errBadRequest (it
// contradicts its declared length).
func readBody(body io.Reader, limit, hint int64) ([]byte, error) {
	buf := make([]byte, min(max(hint, 0), limit)+1)
	n, err := io.ReadFull(body, buf)
	switch {
	case err == nil: // buffer full: more bytes than expected
		if int64(len(buf)) > limit {
			return nil, errTooLarge
		}
		return nil, errBadRequest
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return buf[:n], nil
	default:
		return nil, errBadRequest
	}
}

// readMultipart parses a multipart PUT: an optional "metadata" part first,
// then exactly one "file" part, nothing else.
//
// budget is the reservation of the whole request: the metadata buffer takes
// at most MaxMetadataSize+1 of it and the file buffer gets the rest.
func readMultipart(body io.Reader, boundary string, budget int64) (meta, file []byte, err error) {
	mr := multipart.NewReader(body, boundary)
	haveFile := false
	for first := true; ; first = false {
		p, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, nil, errBadRequest
		}
		switch p.FormName() {
		case "metadata":
			if !first {
				return nil, nil, errBadRequest // after the file, or repeated
			}
			if meta, err = readBody(p, MaxMetadataSize, MaxMetadataSize); err != nil {
				return nil, nil, err
			}
		case "file":
			if haveFile {
				return nil, nil, errBadRequest
			}
			haveFile = true
			if file, err = readBody(p, MaxFileSize, budget-int64(cap(meta))); err != nil {
				return nil, nil, err
			}
		default:
			return nil, nil, errBadRequest
		}
	}
	if !haveFile {
		return nil, nil, errBadRequest
	}
	if len(meta) == 0 {
		meta = nil
	}
	return meta, file, nil
}

// parseConditions reads If-None-Match: * and If-Match.
func parseConditions(r *http.Request, req *putRequest) error {
	inm, im := r.Header.Get("If-None-Match"), r.Header.Get("If-Match")
	if inm != "" && im != "" {
		return errBadRequest
	}
	if inm != "" {
		if strings.TrimSpace(inm) != "*" {
			return errBadRequest
		}
		req.ifNoneMatchA = true
	}
	if im != "" {
		if strings.TrimSpace(im) == "*" {
			req.ifMatchAny = true
			return nil
		}
		hexs, ok := parseETag(im)
		if !ok {
			return errBadRequest
		}
		req.ifMatch = hexs
	}
	return nil
}

// parseETag accepts one strong ETag "<64 hex>".
func parseETag(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if len(s) != 66 || s[0] != '"' || s[65] != '"' {
		return "", false
	}
	h := s[1:65]
	if b, err := hex.DecodeString(h); err != nil || len(b) != 32 || strings.ToLower(h) != h {
		return "", false
	}
	return h, true
}

// parseContentDigest reads the sha-256 member of Content-Digest (RFC 9530);
// other algorithms are ignored. nil means none was sent.
func parseContentDigest(v string) (*[32]byte, error) {
	for _, item := range strings.Split(v, ",") {
		item = strings.TrimSpace(item)
		val, ok := strings.CutPrefix(item, "sha-256=")
		if !ok {
			continue
		}
		if len(val) < 2 || val[0] != ':' || val[len(val)-1] != ':' {
			return nil, errBadRequest
		}
		raw, err := base64.StdEncoding.DecodeString(val[1 : len(val)-1])
		if err != nil || len(raw) != 32 {
			return nil, errBadRequest
		}
		return (*[32]byte)(raw), nil
	}
	return nil, nil
}

// ---- GET, HEAD, metadata ----

// lookupName finds the latest version of a name on its shard.
func (n *Node) lookupName(ctx context.Context, bucket, name string, excl exclusions) (*found, error) {
	b, err := n.bucket(ctx, bucket, false)
	if err != nil {
		return nil, err
	}
	if b.State == catalogue.BucketDeleted {
		return nil, catalogue.ErrBucketDeleted
	}
	idx, err := names.Shard(name, uint32(b.Shards))
	if err != nil {
		return nil, err
	}
	f, uncertain, err := n.shardOf(b, int(idx)).lookupExcluding(ctx, name, excl)
	if uncertain {
		return nil, errLookupUncertain
	}
	return f, err
}

func (n *Node) handleGet(ctx context.Context, w http.ResponseWriter, r *http.Request, bucket, name string) {
	n.cnt.ownerRequests.Add(1)
	excl := exclusions{}
	for {
		f, err := n.lookupName(ctx, bucket, name, excl)
		if err != nil {
			n.fail(w, err)
			return
		}
		done, bad := n.serveGetReleasing(w, r, f)
		if done {
			return
		}
		// The copy failed verification before any byte was sent: try another
		// replica (docs/api.md §2.2).
		n.readFailed(f)
		excl[exclKey{bad, f.vol}] = true
	}
}

// serveGetReleasing is serveGet that releases the record even when the
// transfer aborts by panicking with http.ErrAbortHandler.
func (n *Node) serveGetReleasing(w http.ResponseWriter, r *http.Request, f *found) (bool, catalogue.DiskID) {
	defer f.release()
	return n.serveGet(w, r, f)
}

// serveGet sends the record. done is false if the payload failed verification
// before anything was sent; bad is then the disk to avoid.
func (n *Node) serveGet(w http.ResponseWriter, r *http.Request, f *found) (done bool, bad catalogue.DiskID) {
	h := f.head
	setDigestHeaders(w.Header(), h.SHA256)
	if inm := r.Header.Get("If-None-Match"); inm != "" {
		for _, c := range strings.Split(inm, ",") {
			if c = strings.TrimSpace(c); c == "*" || c == etagOf(h.SHA256) {
				w.WriteHeader(http.StatusNotModified)
				return true, catalogue.DiskID{}
			}
		}
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(h.PayloadLen))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return true, catalogue.DiskID{}
	}
	body := h.Payload()
	// The payload CRC is only known after the last byte is read. Every chunk
	// is therefore sent only after the read that follows it has succeeded, so
	// the final chunk leaves after the CRC verified; aborting before it is
	// sent leaves the client with a short body it can detect. A small file
	// (one chunk) is verified completely before the first byte leaves.
	cur, nxt := make([]byte, 64<<10), make([]byte, 64<<10)
	k, err := io.ReadFull(body, cur)
	if !readOK(err) {
		if errors.Is(err, format.ErrCorrupt) || errors.Is(err, errReplicaRemote) {
			return false, f.disk // another replica may serve it
		}
		n.readFailed(f)
		n.d.Logger.Error("reading a payload failed before sending")
		plain(w, http.StatusInternalServerError, "internal error")
		return true, catalogue.DiskID{}
	}
	n.cnt.gets.Add(1)
	w.WriteHeader(http.StatusOK)
	for err == nil { // cur is a full chunk; more may follow
		k2, err2 := io.ReadFull(body, nxt)
		if !readOK(err2) {
			n.readFailed(f)             // the client's retry reads another replica
			panic(http.ErrAbortHandler) // cur is unsent: the body stays short
		}
		if _, werr := w.Write(cur[:k]); werr != nil {
			return true, catalogue.DiskID{}
		}
		n.cnt.bytesOut.Add(uint64(k))
		cur, nxt, k, err = nxt, cur, k2, err2
	}
	if _, werr := w.Write(cur[:k]); werr == nil {
		n.cnt.bytesOut.Add(uint64(k))
	}
	return true, catalogue.DiskID{}
}

// readOK reports whether an io.ReadFull result is a clean read: a full
// buffer, or the verified end of the payload.
func readOK(err error) bool {
	return err == nil || err == io.ErrUnexpectedEOF || err == io.EOF
}

func (n *Node) handleMeta(ctx context.Context, w http.ResponseWriter, bucket, name string) {
	n.cnt.ownerRequests.Add(1)
	f, err := n.lookupName(ctx, bucket, name, nil)
	if err != nil {
		n.fail(w, err)
		return
	}
	defer f.release()
	if len(f.head.Metadata) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(f.head.Metadata)))
	w.WriteHeader(http.StatusOK)
	w.Write(f.head.Metadata)
}
