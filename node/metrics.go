package node

import "sync/atomic"

// Metrics is polled by the host. Names carry no bucket, name or metadata.
type Metrics interface {
	// Snapshot returns named counters (monotonic) and gauges (point in time).
	Snapshot() Snapshot
}

// Snapshot is a point-in-time copy of all metrics.
type Snapshot struct {
	Counters map[string]uint64
	Gauges   map[string]int64
}

// counters are the node's monotonic counters.
type counters struct {
	putsStored, putsDeduplicated, putsRejected                  atomic.Uint64
	gets, bytesIn, bytesOut                                     atomic.Uint64
	volumesSealed, fsyncs, fsyncNanos                           atomic.Uint64
	indexRebuilds, appendRetries, bucketDeletes, sweepTakeovers atomic.Uint64
	gcBucketsTrashed, gcEntriesPurged, gcBytesFreed             atomic.Uint64
	forwards, forwardErrors, misdirected                        atomic.Uint64
	ownerRequests                                               atomic.Uint64 // object requests executed here, as the shard owner
	uncertainWrites                                             atomic.Uint64 // PUTs whose latest version could not be read (stored without dedup)
	leaseExpiredAcks                                            atomic.Uint64 // batches not acknowledged because the lease ran out (docs/handover.md §5)
	forwardExpired                                              atomic.Uint64 // forwarded requests refused because their deadline passed
	volumesFenced                                               atomic.Uint64 // other nodes' volumes fenced by a takeover (docs/handover.md §4)
	erasuresRecorded, erasuresApplied, eraseFailures            atomic.Uint64 // docs/tools.md §3
	repairsDone, repairFailures, repairBytes                    atomic.Uint64 // docs/tools.md §5
}

func (c *counters) snapshot() map[string]uint64 {
	return map[string]uint64{
		"puts_stored":        c.putsStored.Load(),
		"puts_deduplicated":  c.putsDeduplicated.Load(),
		"puts_rejected":      c.putsRejected.Load(),
		"gets":               c.gets.Load(),
		"bytes_in":           c.bytesIn.Load(),
		"bytes_out":          c.bytesOut.Load(),
		"volumes_sealed":     c.volumesSealed.Load(),
		"fsyncs":             c.fsyncs.Load(),
		"fsync_nanos":        c.fsyncNanos.Load(),
		"index_rebuilds":     c.indexRebuilds.Load(),
		"append_retries":     c.appendRetries.Load(),
		"bucket_deletes":     c.bucketDeletes.Load(),
		"sweep_takeovers":    c.sweepTakeovers.Load(),
		"gc_buckets_trashed": c.gcBucketsTrashed.Load(),
		"gc_entries_purged":  c.gcEntriesPurged.Load(),
		"gc_bytes_freed":     c.gcBytesFreed.Load(),
		"forwards":           c.forwards.Load(),
		"forward_errors":     c.forwardErrors.Load(),
		"misdirected":        c.misdirected.Load(),
		"owner_requests":     c.ownerRequests.Load(),
		"uncertain_writes":   c.uncertainWrites.Load(),
		"lease_expired_acks": c.leaseExpiredAcks.Load(),
		"forward_expired":    c.forwardExpired.Load(),
		"volumes_fenced":     c.volumesFenced.Load(),
		"erasures_recorded":  c.erasuresRecorded.Load(),
		"erasures_applied":   c.erasuresApplied.Load(),
		"erase_failures":     c.eraseFailures.Load(),
		"repairs_done":       c.repairsDone.Load(),
		"repair_failures":    c.repairFailures.Load(),
		"repair_bytes":       c.repairBytes.Load(),
	}
}
