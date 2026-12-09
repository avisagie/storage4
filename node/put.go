package node

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	"storage4/catalogue"
	"storage4/nameindex"
	"storage4/names"
	"storage4/volume"
)

var (
	// errPrecondition: If-None-Match / If-Match failed (412).
	errPrecondition = errors.New("node: precondition failed")
	// errRetriesExhausted: the volume kept failing under this request (503).
	errRetriesExhausted = errors.New("node: append retries exhausted")
	// errReplicaCreate: creating a replica of a new volume failed; the disk is
	// marked suspect and the volume sealed, so a retry places it elsewhere.
	errReplicaCreate = errors.New("node: create replica failed")
)

// putRequest is a validated PUT: buffered file, optional metadata, its
// SHA-256 and the conditions.
type putRequest struct {
	sha          [32]byte
	payload      []byte
	meta         []byte
	ifNoneMatchA bool   // If-None-Match: *
	ifMatch      string // If-Match: lower-case hex etag, "" if absent
	ifMatchAny   bool   // If-Match: *
}

// put stores a version of (bucket, name) on the shard owner, or reports that
// the latest version is identical (docs/node.md §5). stored is true for a new
// version (HTTP 201), false for a duplicate (200).
func (n *Node) put(ctx context.Context, b catalogue.Bucket, name string, r putRequest) (stored bool, err error) {
	idx, err := names.Shard(name, uint32(b.Shards))
	if err != nil {
		return false, err
	}
	sh := n.shardOf(b, int(idx))
	unlock := n.locks.lock(b.Name, name)
	defer unlock()

	if err := sh.leaseOnly(ctx); err != nil {
		return false, err
	}
	f, uncertain, err := sh.lookup(ctx, name)
	if err == nil && !uncertain && f.stale {
		// The only copy we could read still has an erasure to apply: not a
		// safe thing to dedup against (docs/tools.md §3). Treat the latest
		// version as unreadable: the degraded path below.
		f.release()
		f, uncertain = nil, true
	}
	if uncertain {
		n.cnt.uncertainWrites.Add(1)
	}
	exists := err == nil && !uncertain
	switch {
	case err == nil:
		if uncertain && (r.ifNoneMatchA || r.ifMatch != "" || r.ifMatchAny) {
			// A condition cannot be judged against an unreadable volume.
			return false, errLookupUncertain
		}
		// Unconditional: skip dedup and store a new version, which is
		// always the highest. Write availability over a saved duplicate.
	case errors.Is(err, errNoSuchName):
		// Includes erased names, which store a new version normally (api.md §2.4).
	default:
		return false, err
	}
	if r.ifNoneMatchA && exists || (r.ifMatch != "" || r.ifMatchAny) && !exists ||
		r.ifMatch != "" && exists && hex.EncodeToString(f.head.SHA256[:]) != r.ifMatch {
		if exists {
			f.release()
		}
		return false, errPrecondition
	}
	if exists {
		same := f.head.SHA256 == r.sha && bytes.Equal(f.head.Metadata, r.meta)
		f.release()
		if same {
			return false, nil
		}
	}
	entry := volume.Entry{Name: name, SHA256: r.sha, Metadata: r.meta, Payload: r.payload}
	// Three failed attempts of its own end the request. A volume another
	// request just closed is not a failure of this one (several writers on a
	// shard whose replica host is leaving all see it): it costs a pass, not an
	// attempt; maxPasses bounds the passes.
	const maxAttempts, maxPasses = 3, 12
	for attempt, pass := 0, 0; attempt < maxAttempts && pass < maxPasses; pass++ {
		n.makeRoom(ctx)
		ov, err := sh.writable(ctx)
		if errors.Is(err, errReplicaCreate) {
			n.cnt.appendRetries.Add(1)
			attempt++
			continue // the failing disk is suspect now; place on other disks
		}
		if err != nil {
			return false, err
		}
		loc, err := ov.submit(entry)
		switch {
		case err == nil:
			// Only now, after every replica fsynced, may the name map learn
			// the record: an entry for an unacked record would make a retry
			// dedup against data that is not durable.
			ov.omap.Put(name, nameindex.OpenEntry{Loc: loc, SHA256: r.sha})
			return true, nil
		case errors.Is(err, errVolumeFull):
			attempt++
			if err := sh.sealOpen(ctx, ov, "full"); err != nil {
				return false, err
			}
		case errors.Is(err, errReplicaFailed):
			attempt++
			n.d.Alarms.Raise(AlarmReplicaUnavailable, Critical, "append failed on a replica; volume sealed")
			n.cnt.appendRetries.Add(1)
			for _, r := range ov.bad {
				r.suspect(n.d.Clock.Now())
			}
			if err := sh.sealOpen(ctx, ov, "replica failure"); err != nil {
				return false, err
			}
		case errors.Is(err, errLeaseExpired):
			// Not acknowledged: seal at the acked length if the catalogue
			// still says the lease is ours (that cuts the batch off);
			// otherwise the volume is left to the next holder. No retry here:
			// the client's retry finds the current owner.
			_ = sh.sealOpen(ctx, ov, "lease expired")
			return false, err
		case errors.Is(err, errVolumeClosed):
			// Another request is sealing it. Queue on the shard's lock the same
			// way (sealOpen does nothing if that request got there first), so
			// the next pass finds the next volume instead of spinning on this
			// one; no attempt of ours is used.
			if err := sh.sealOpen(ctx, ov, "closed"); err != nil {
				return false, err
			}
		default:
			return false, fmt.Errorf("append: %w", err)
		}
	}
	return false, errRetriesExhausted
}
