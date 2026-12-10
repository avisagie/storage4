# Node (`node/`), single-node

Status: milestone 6, design approved 2026-11-05 (human gate: "Dedup and version ordering", §5); **implemented 2026-11-05, awaiting code review** (see "Implementation notes" at the end). Sources: design-notes §6, §9, §15; `docs/api.md`; `docs/volume.md`; `docs/nameindex.md`; `docs/catalogue.md`.

Scope of milestone 6: one node, several local disks, real catalogue (mem, SQLite or PostgreSQL), HTTP API, no transport (no forwarding, no remote replicas). The node's shape (`Deps`, replica seam, goroutine ownership) is what `sim/` will drive in milestone 7, so it is fixed here.

## 1. Invariants touched

- Only the shard-lease holder opens or appends to a shard's volumes; the lease is held **before** the first write.
- Latest version = highest (volume number, seq). Dedup compares only with the latest version.
- Ack only after **all** replicas fsync. Replica failure: seal, don't repair, retry on a new volume.
- A restarted owner never resumes an open volume: it seals it and opens a new one. Clean `Stop` and crash recover identically.
- Every read verifies the record header, including the name. Indexes are caches.
- Metadata is opaque, never parsed, never logged. Alarms and metrics never carry names, metadata or keys.
- No `time.Now`, `time.Sleep`, global rand or direct `os` use. Nodes never run DDL; refuse to start on an uninitialised catalogue or cluster-ID mismatch.

Tests: L1 (component, with `disk.Mem`/faulty FS and `catalogue/mem`) and in-process e2e over HTTP against mem, SQLite and PostgreSQL (the same suite).

## 2. Embedding API

```go
type Config struct {
    NodeName     string        // operator-chosen; AssignNodeID(name) is idempotent
    ListenAddr   string        // "" = host mounts Handler()
    Token        string        // shared bearer token (api.md §4); compared in constant time (both sides hashed)
    DefaultShards int          // implicit bucket creation (default 4)
    MemoryBudget int64         // bytes of buffered request bodies (default 256 MiB, must be >= 100 MiB + metadata)
    LeaseTTL     time.Duration // 10 s; renewed every TTL/3 and by every heartbeat
    VolumeMaxSize int64        // open-volume size cap (default 1 GiB)
    VolumeIdle   time.Duration // seal after this long without a write (default 1 h)
    MaxOpenVolumes int         // 64; LRU seal beyond it
    NidxHandles  int; NidxIdle time.Duration
}
type Deps struct {
    Clock clock.Clock; Rand io.Reader
    Disks []disk.FS            // one FS per local disk (each has its identity file)
    Catalogue catalogue.Catalogue
    Alarms Alarms; Logger *slog.Logger
    Transport transport.Transport // 7b: forwarding; 7c: remote replicas (nil = single-node mode)
    OwnerPolicy OwnerPolicy       // 7b: who owns a new shard (default PowerOfTwo)
}
```

Deviation from design-notes §15: `FS` is `Disks []disk.FS` because a node manages many disks and every disk is its own filesystem root (identity file per disk). `Start` validates the config, checks the catalogue (initialised, cluster ID equals the disks' identity files), assigns/loads the node ID, registers the disks, seals leftovers (§7), starts goroutines and returns when ready. `Handler()`, `Metrics()`, `Stop(ctx)` as in §15. No package-level state; several nodes per process.

**Clock.** Background work needs waiting. `clock.Clock` gets `After(d) <-chan time.Time` (and `Fake` fires it from `Advance`). No other timer API; no `time.Sleep` anywhere.

**Listener.** `Handler()` always exists; `ListenAddr` is optional and, if set, the node runs an `http.Server` on it and joins it in `Stop`. Node-to-node transport gets its own listener in milestone 7.

## 3. Disks, identity, volume IDs

- At `Start` each disk's identity file is read (`disk.ReadIdentity`); cluster ID must match the catalogue; disks missing from the catalogue are registered; a disk whose catalogue state is `gone`, `readonly` or unhealthy takes no new volumes. A disk that fails to read its identity is excluded and an alarm is raised; fewer than 3 usable disks means writes return `503` (replication factor is 3, no degraded mode).
- Node ID: `AssignNodeID(NodeName)`.
- **Volume ID counter** (48 bit, never goes back): a small file `node-counter` is written atomically (`WriteFileAtomic`) to every disk, **best effort**; the value is the highest ID block reserved. Blocks of 256 are reserved by writing `max over readable disks + 256`; the reserve is usable once it is on at least one disk, and only a write failing on every disk refuses an ID (`503`). Startup takes the maximum over all readable disks and the catalogue's highest volume ID for this node (`LastVolumeID`: wherever the replicas are, so also after disks moved away, 2026-12-10), so an ID handed out but never registered (no file exists for it) may be reused harmlessly (decided 2026-11-06). It is lost only if all disks lose it (then the node must get a new node ID: operator action, documented). 

## 4. Replica seam

`volume.Writer` is one replica of one volume on one disk. The node wraps replicas behind an internal interface so milestone 7 can add remote ones:

```go
type replica interface {            // one replica of one volume
    Append(entries []volume.Entry) ([]volume.Locator, error) // durable on return
    Committed() int64
    Seal(epoch uint32) error         // at its own committed length, or SealFile at a given one
    ReadHead(loc volume.Locator, name string) (*volume.Head, error)
    Close() error
}
```

Milestone 6 had only `localReplica` (a `volume.Writer` plus the disk's `FS`). Since milestone 7c the interface is concrete (`node/replica.go`) with a second implementation, `remoteReplica`, and placement spreads the three replicas over three nodes by power of two choices on fill ratio, falling back to fewer nodes with an alarm; see `docs/replication.md` §2, §8, §13. Without a transport (single-node mode) the three replicas go to three of this node's disks.

## 5. Lookup and dedup (human gate)

### What "latest" is and how it is found

For (bucket, name) the owner computes `shard = names.Shard(name, S)`, then searches **newest first**:

1. The shard's open volume's `OpenMap`, and the `OpenMap`s of **pending** volumes (closed for writes, seal not completed; see "Seals that cannot complete").
2. The shard's sealed volumes (from the catalogue, cached), through `nameindex.Store.Lookup`, which verifies magic, CRC, seq and name in the record.

Open, pending and sealed volumes are visited as one list ordered by volume number descending. A volume that no replica can read makes the lookup *uncertain* (see "Unreadable volumes"); it never falls through to an older version.

The first verified hit is the latest version: volume numbers only grow and `.nidx` keeps only the highest seq per name per volume. Clocks are never consulted.

The result is `{locator, sha256, volume number}`; metadata is read from the record only when needed (below).

### The PUT sequence on the owner

1. `lockName(bucket, name)`: striped mutex, 256 stripes keyed by a hash of (bucket, name). Held until the append is acked and the `OpenMap` is updated, or until the request returns without writing. Different names proceed in parallel and still share group commits. Needed because lookup-then-append is not atomic: a client retry can overlap its first request, and two identical PUTs (or two `If-Match` writers) could otherwise both pass the check.
2. Look up the latest version. An erased name does not exist as far as the node is concerned (§9).
3. Conditions, against the latest version: `If-None-Match: *` and a version exists → `412`; `If-Match` and the ETag differs (or no version) → `412`.
4. **Dedup**: if the latest version's sha256 equals the new file's sha256, read region A of that record (`ReadHead`) and compare the metadata bytes (absent = empty). Both equal → `200`, nothing stored. Otherwise continue. (Metadata is compared only after a sha256 match; decided 2026-11-05: a metadata change with identical content is a new version.)
5. Append to the shard's open volume (§6), wait for all replicas to fsync.
6. Only **after** the ack: add the record to the volume's `OpenMap`; unlock; respond `201` with `ETag` and `Repr-Digest`.

### Rules the code must keep

- The `OpenMap` is updated after the ack, never before. A phantom entry for a record that was not durably stored would make a retry dedup to `200` for data that does not exist.
- A failed append disables the volume: the node seals it (§6) and **discards its `OpenMap` entries that are beyond the sealed committed length**; the retry goes to a new volume. Since any entry is added only after the ack, the map never holds unacked records.
- A → B → A, and metadata M1 → M2 → M1, store the second A / M1 again. Intended: "latest" must be rebuildable from disk alone.
- After handover or restart an unacked record can be the latest version (design-notes §6, "indeterminate outcomes"); a retry dedups against it and returns `200`. Intended.
- Version order is the pair (volume number, seq), never a timestamp.

## 6. Open volumes

- One open volume per (bucket, shard) that is being written; `OpenVolume` (catalogue, lease-checked) assigns the volume number and volume ID, three replicas are created on three distinct disks (`volume.Create`), the volume gets a committer goroutine.
- **Group commit without a timer**: the committer takes every append queued since it last started, writes them as one `Append` to each of the three replicas in parallel, waits for all three, acks each caller. Batching happens naturally while the previous fsync runs. No window, so no timers in the hot path; a window can be added later with `Clock.After` if measurements ask for it. (Deviation from the default list in the review conversation: that was "2 ms window".)
- Seal triggers: size cap, idle timeout, replica failure or ENOSPC, lease loss, `Stop`, the open-volume cap (least recently written first).
- **Seal procedure** (epoch bump, owner's acked length since 7c; the minimum committed length when recovering without a live writer): `BeginSeal` (catalogue, epoch bump, state `sealing`) → `SealFile` on every replica at that length → `.idx` and `.nidx` written on every replica from the in-memory data → `FinishSeal`. A failure part-way leaves the volume `sealing` and the volume **pending**: `tick` retries, and so do `Stop`, a restart and the next lease acquisition. The volume is finished only if at least one replica really sealed; with none sealed it is left unsealed (never recorded as 0 records), and replicas are marked `failed` only after another replica sealed. All replicas sealed from their files in one pass share one seal check (replicas are byte-identical up to the committed length; the seal record may differ after a retried seal). Details: "Seals that cannot complete". `ErrShortReplica` (a replica is shorter than the minimum we computed) marks that replica lost in the catalogue; the volume is under-replicated, which is a milestone-7/8 concern (alarm only here).
- **Replica failure on append**: the volume's writers are dead (`ErrFailed`); the node seals at the minimum committed length, raises `replica-unavailable`, opens a new volume and retries (up to three attempts per request, each on a fresh volume). Unacked entries in the failed batch were never acked, so retrying them is safe. If every attempt fails the request returns `503`.
- No healthy 3-disk set for a new volume → `503` + `Retry-After`.

## 7. Shard leases, restart, Stop

(Milestone 7c changes recovery for replicas on other nodes: unreachable replicas, deferred recovery retried from `tick`; see `docs/replication.md` §13, step 4.)

- First write to (bucket, shard): `AcquireShard` (TTL 10 s since 7d step 6); every heartbeat extends all of the node's leases, and a per-shard renewal at TTL/3 is the fallback. A renewal failure raises `shard-lease-lost`, stops accepting writes for the shard (`503`), seals its open volumes as far as the fence allows, and drops the lease. Before each append batch the committer checks that the lease has at least TTL/3 left on the injected clock; otherwise `503`. Idle shards (no open and no pending volume) release their lease.
- **Start**: find the volumes this node owns (node part of the volume ID) that are open or sealing (since 7c by listing every shard, as an owned volume may have no replica on this node's disks), acquire the shard lease, seal as in §6 (minimum committed length over the replicas that answer, local or remote), write indexes, `FinishSeal`, release leases. Only then does `Start` return. If no replica of a leftover answers, or replicas are readable but none can be sealed, the volume is **not** recorded as empty and `Start` does **not** fail: the shard is deferred, `tick` retries, lookups that could reach the volume answer `503` (decided 2026-12-03; `docs/replication.md` §13). Cost is bounded by the open-volume cap and size cap. Leftover empty files from a crash before registration are ignored.
- **Stop(ctx)**: first hand the shards over (the node is *leaving*: seal each open volume, release its lease; writes to a handed-over shard go to the next owner, `docs/handover.md` §12 item 8), then refuse new requests (forwarded object requests with `421`), drain in-flight ones, finish pending takeovers (phase B), seal what is left (same procedure as a crash recovery would do), release leases, close handles, say `Goodbye`, deregister from the transport last, join every goroutine. A leak test checks it.
- Reads of sealed volumes need no lease. Zombie-owner reads after a lost lease stay an accepted open thread.

## 8. HTTP handlers

Per `docs/api.md`. Order of checks for a PUT: auth (`401`) → query string (`400`) → bucket/name validation (`400`) → bucket state (`410` deleted; implicit create with `DefaultShards`) → `Content-Length` over cap (`413`) → memory budget reservation (`503` + `Retry-After` immediately, never queues) → multipart parse (metadata part first, size checks before the file is buffered) → buffer and sha256 → `Content-Digest` (`400`) → §5. `GET` streams from the verified head and aborts the connection if the payload CRC fails after bytes were sent. `GET /m/` returns the latest version's metadata (`204` if none). `HEAD` needs only region A plus lengths. `DELETE /b/{bucket}` marks the bucket deleted in the catalogue (`DeleteBucket`) and returns `202`; GC of the volume files is milestone 8. `DELETE /b/{bucket}/{name}` returns `501` until milestone 8 (decided 2026-11-05). Errors are one-line `text/plain` without names or internals.

**Memory budget**: a byte-counting semaphore (`TryAcquire(n)`). A request reserves `Content-Length` (or the 100 MiB cap + 16 KiB when unknown, shrinking after the body is read), releases when the response is complete. The body is read into one buffer allocated once at the reserved size and never grown (multipart: a metadata buffer of at most 16 KiB + 1 plus a file buffer for the rest, both inside the reservation). `MemoryBudget` must be at least that cap, enforced in `Start`.

## 9. Erasure (nothing on the read path; decided 2026-11-07)

The node does not read the erasure list: it is a durable work queue for the erase worker, scan/rebuild and restore (milestone 8), not part of lookup. An erased name reads as `404`, like a name that never existed (`410` would reveal that it existed; `410` stays for deleted buckets). Erasure is regulatory deletion, not a transaction: the operator confirms that the replicas applied it before deleting the referencing records, so reads in the short window after the `202` are not a requirement.

Rules for milestone 8 to keep:

- `nameindex.Store.Lookup` must report an **erased candidate** (the `.nidx` entry points at a record of type `erased-file`) and the node must stop there with `404`. Today an erased-in-place candidate is skipped like a fingerprint collision and the search goes on to older volumes; while an erasure is half applied (it zeroes version by version) that could surface an older live version.
- A rebuilt `.nidx` has no entry for an erased record (its name is zeroed), so rebuild must re-apply the erasure list before indexing (design-notes §11).
- A replica that has not applied all erasures of its volume should be marked in the catalogue and used last, so reads prefer replicas that have (`mvp-plan.md`, "erase-stale").
- An erase and a write of the same name take the same per-name lock.

## 10. Alarms and metrics

Alarms (idempotent per ID, no names): `catalogue-unavailable`, `replica-unavailable`, `disk-excluded`, `shard-lease-lost`, `index-rebuilt`, `memory-budget-exhausted`, `seal-pending`, and from 7e `unknown-volumes`, `trash-restored`, `gc-stuck` (cleared when their condition ends). Only `catalogue-unavailable`, `memory-budget-exhausted` and `seal-pending` are cleared by the node today; the others stay raised until the operator acts or the node restarts. Retrofit (clear points, split IDs, events, rate-based severity) is an open issue in `mvp-plan.md`. Metrics: counters (puts stored, deduplicated, rejected, gets, bytes in/out, seals, fsync count and nanoseconds, index rebuilds) and gauges (open and sealed volumes, buffered bytes vs budget, index handles, leases held, pending seals), with `Snapshot()`. The catalogue calls a heartbeat per TTL/3 from the same loop as lease renewal.

## 11. Goroutines (all joined in `Stop`)

Per open volume: one committer. Per node: one maintenance loop (lease renewals, heartbeat, `nameindex.CloseIdle`, idle-seal checks, via `Clock.After`), the optional `http.Server`. Request goroutines belong to `net/http`; `Stop` waits for in-flight requests.

## 12. Tests

- L1: PUT/GET/HEAD/metadata round trips; dedup (same bytes, same metadata → `200`; same bytes, new metadata → `201`; A→B→A); conditions; concurrent identical PUTs of one name store one version; concurrent different names share a group commit; replica failure (faulty FS: fsync error, ENOSPC, torn write) seals and retries on a new volume; a replica that cannot be created marks its disk suspect and the PUT retries on other disks (`503` when none is left, never `500`), no ack without all three fsyncs, no seq reuse; crash at any write (`Mem.Crash`) then `Start` seals leftovers and every acked PUT is readable; memory budget `503`; `Stop`/`Start` in one process, several nodes in one process, goroutine leak check; reads verify names (collision via injected fingerprint); `DELETE` bucket then `410`.
- In-process e2e: the same HTTP suite against `catalogue/mem`, SQLite and PostgreSQL (`STORAGE4_TEST_PG_DSN` or testcontainers once added).

## Open items for review

1. `node-counter` is best effort: one disk suffices, `503` only if none takes it (§3, decided 2026-11-06).
2. `Clock.After` added (§2); group commit without a window (§6).
3. Fewer than three usable disks → `503`, no degraded mode (§3).
4. `Lookup` change for erased candidates (stop with `404`), scheduled in milestone 8 (§9).

## Implementation notes (2026-11-05)

Where the code settled details this document left open:

- **Replicas are byte-identical up to the committed length** (the seal record behind it may differ after a retried seal; decided 2026-11-19, see "Seals that cannot complete"). Each replica's `volume.Writer` draws record `check` values from its own PCG, all seeded identically per volume from the node's random source, so every replica gets the same check and one locator serves all three. `commit` verifies that the replicas return equal locators. The seal record's check is shared within one seal pass (replicas sealed by their writers share the sequence; replicas sealed from their files get one check drawn per pass, 2026-11-06). A retry does not reuse the check or epoch of a replica sealed in an earlier pass.
- **Registration order.** `OpenVolume` (catalogue) runs before the replica files are created, because the header needs the volume number the catalogue assigns. A crash in between leaves a registered volume with no files; recovery marks the replicas lost and finishes the seal with length 0. A sealed volume with zero records is skipped by lookups; one with records but no usable replica is *unreadable* (see GET below).
- **Suspect disks.** A replica that fails an append marks its disk suspect for 10 minutes (injected clock): no new volume is placed there. Operators decide "gone"; the catalogue's replica state `failed` records the replica.
- **Bucket cache.** Bucket state is cached for 5 s (injected clock). `DELETE /b/{bucket}` clears this node's cache and abandons the bucket's open volumes at once (writers closed, no seal: the catalogue cleared the leases; pull-based GC removes the files).
- **Idle and lease ticks.** One maintenance goroutine ticks every TTL/3: renews leases that are due, seals idle volumes, retries pending seals, releases the lease of a shard with no open and no pending volume, closes idle index handles, refreshes disk states and heartbeats. A changed catalogue incarnation abandons all leases and raises `shard-lease-lost`.
- **GET.** The first 64 KiB are read and CRC-verified before headers go out, so small files are fully verified before the first byte. Larger payloads stream with a one-chunk lag: a chunk is sent only after the read that follows it succeeded, so the last chunk leaves only after the payload CRC verified and an abort leaves the client with a short body it can detect (an abort after the full `Content-Length` was written would look like success; fixed 2026-11-06). The record is released even when the transfer aborts. A corrupt copy found before any byte is sent is skipped within the same request (§ "Replica fallback" below).
- **`Config.AllowSmallVolumes`** exists for tests only.
- **Tests run on three catalogues**: `catalogue/mem`, SQLite and PostgreSQL (`db/dbtest.Catalogue`, shared with the contract suite). The PostgreSQL runs skip without `STORAGE4_TEST_PG_DSN`.

Resolved the same day:

- **Restart within `NodeTTL`**: `Cluster.Goodbye(node, instance)` added to the catalogue (interface, mem, SQL, contract test). `Stop` calls it last, so a restart does not wait out the heartbeat TTL. A crash still holds the node ID until `NodeTTL` has passed, by design.
- **Fake vs SQL**: the only CHECK reachable through the interface that the fake did not mirror was the heartbeat's binary version (1..128 bytes); both now return `ErrInvalidArgument`, and the contract suite tests it. Rule going forward: every CHECK reachable through the interface gets a contract test.
- **Replica fallback on a corrupt read**: the owner reads from its replicas (all local in milestone 6, remote through the transport in milestone 7). If a copy fails verification before any byte is sent (first 64 KiB, including the payload CRC), `GET` retries with another replica and raises a warning alarm; if none is intact it returns `500`, never wrong bytes. A failure after streaming has started aborts the connection; since each chunk is sent only after the next read succeeded, the final chunk never leaves before the payload CRC verified, so the client sees a short body. **Bad copies are remembered (2026-12-10):** any failed read of a GET, before or after streaming started, raises the alarm and puts that (disk, volume) last in the node's read order (`badCopies`), so a client's retry of a large file reads another replica. In memory only: the catalogue is not touched, the copy is still used if nothing else answers, a restart forgets; erase-stale outranks it. A corrupt record *header* is still skipped silently (the lookup moves to the next replica). Only `scan verify` and repair fix the copy. Forwarding adds no second fallback: the receiving node simply relays what the owner returns.

Still open:

1. **testcontainers fallback** for `db/dbtest.OpenPostgres`: deferred (decided 2026-11-05); the local DSN is the default.
2. **Single-node load tests** before milestone 6 closes (mvp-plan.md).
3. **Zombie-owner reads** stay an accepted open thread (design-notes).

## Future: disk management

Today a failed append suspects the disk for 10 minutes (no new volumes there) and the replica is marked `failed`. Intended later, not built: a disk that fails an append or a verified read goes read-only in the catalogue automatically and raises an alarm to the operator; recovery and "gone" stay manual commands (design-notes §6, failure policy).

## Unreadable volumes (decided 2026-11-06)

Write availability comes first and reads tolerate errors, but an older version never stands in for the latest. If the newest volume that may hold a name has no replica any lookup can use (all failed, lost or unreadable), the lookup is *uncertain* and the node raises `replica-unavailable` (critical) and goes on:

- `GET`, `HEAD`, `GET /m/`: `503` + `Retry-After` for names the volume may hold (any name not found in a newer volume).
- `PUT` without conditions: proceeds and stores a new version (dedup is skipped; a new version is always the highest).
- `PUT` with `If-Match` / `If-None-Match`: `503` (the condition cannot be judged).
- Names found in the open volume or a newer sealed volume answer normally.

Recovery is operator-level (milestone 8: repair from another replica, or declare the volume lost). Corrupt copies found by a GET are excluded per (disk, volume), not per disk.

## Seals that cannot complete (decided 2026-11-06)

The owner is the only writer, and replicas never need to agree on anything to be sealed: everything acknowledged is on all replicas' stable storage, so the prefix up to the minimum committed length is byte-identical everywhere, and `SealFile` is idempotent (same length: no-op that makes the seal durable; other length: `ErrSealMismatch`). Anyone holding the lease can therefore finish a seal later, from the files, and nothing is copied between replicas except by repair (milestone 8).

- **Catalogue unreachable (one node or all)**: `BeginSeal` or `FinishSeal` fails. The volume stops being the open volume at once (slots freed, writes go on to a new volume) and becomes **pending**: its name map stays in the shard and lookups merge pending, open and sealed volumes by volume number, so acknowledged records stay readable and dedupable. `tick` retries the seal (from files, one seal check for all replicas), the shard keeps its lease while anything is pending, alarm `seal-pending`, gauge `pending_seals`. Stop retries once; a restart seals leftovers from the catalogue as always. Lease loss and bucket deletion are not covered: the pending list is dropped with a deleted bucket; after a lost lease the next acquisition seals the volume.
- **Dud** (definition): a replica that failed to seal in an attempt where at least one other replica did seal (IO error on the seal write or fsync, missing file, or shorter than the committed length). It is marked `failed` in the catalogue, reads stop using it, and repair from a good replica is milestone 8. A replica is never called a dud when every replica failed: the cause may be elsewhere, so nothing is marked. A failed `.idx` or `.nidx` write does not make a dud; those are caches.
- **Already sealed**: if `BeginSeal` answers `ErrVolumeSealed` (our own `FinishSeal` committed but its answer was lost, or another seal pass finished the volume), the seal is done: the node reads the volume back and adds it to the sealed list. Without this a pending volume would stay pending forever, with the alarm on and the lease held.
- **Replica IO error while sealing**: the other replicas seal, the volume is finished with its real length and count, and only the failing replicas are marked `failed` (after the fact, never before we know someone sealed).
- **No replica can be sealed but they are readable**: the volume is *not* recorded as empty (0/0); it stays unsealed and pending, no replica is marked failed, the seal is retried. At restart (`recoverVolume`) the same condition defers the shard (retried from `tick`; `Start` succeeds) rather than hiding the volume or failing the node (changed 2026-12-03). A volume recorded with 0 records is only written when no replica is readable at all.
- **Byte-identical replicas** (up to the committed length; see the 2026-11-19 decision above): one seal check is drawn per seal and used for every replica sealed from its file (replicas sealed by their writers already share the random sequence); `SealFile` on an already-sealed replica now fsyncs before returning.

## Background takeover sweep (7e)

Every `SweepEvery` (default `LeaseTTL`) tick looks up the dead nodes (nodes of `Disks()` not in `LiveNodes()`), their unsealed volumes (`ListNodeUnsealedVolumes`) and takes over at most `SweepMaxShards` (default 4) of the shards per sweep, preferring those where this node ranks highest by rendezvous hash. A takeover is the one a request does (`takeOverOrphansLocked`: lease, fence, phase B from tick), so a shard nobody asks for no longer keeps a dead owner's volume unsealed. Losing the lease race is normal. A leaving node, a deleted bucket and `SweepDisabled` skip it. Metric `sweep_takeovers`. See `docs/reconcile.md` §3 A.

## GC of deleted buckets (7e)

Every `GCEvery` (default 10 min, once at the first tick) the maintenance loop reads `ListBuckets` and, for each local disk that is `active` or `readonly`, does two things (`docs/reconcile.md` §3 B):

1. A root directory named like a bucket the catalogue records as `deleted` is renamed whole to `.trash/{bucket}.{timestamp}` (ISO 8601 basic UTC, `20261209T081500Z`, from the injected clock; the name is the record of when it was trashed). The node first abandons what it still has open for the bucket. Unknown or invalid directory names are counted (`unknown_buckets`, alarm `unknown-volumes`) and never touched.
2. A trash entry older than `TrashRetention` (default 24 h) is removed, but only if the catalogue still says `deleted`; an entry whose bucket is live or unknown stays (`trash_restored`, alarm `trash-restored`), as does a name that does not parse. At most 200 files go per tick; a failing move or purge raises `gc-stuck` after three passes.

Config `GCEvery`, `TrashRetention` (negative: purge at the next pass), `GCDisabled`. Metrics: counters `gc_buckets_trashed`, `gc_entries_purged`, `gc_bytes_freed`; gauges `unknown_buckets`, `trash_entries`, `trash_bytes`, `trash_restored`.

## Reconcile report (7e)

With each GC pass (also with `GCDisabled`) every local disk's volume files of the live buckets are compared with `ListDiskVolumes`: a `.vol` file that the catalogue does not list this disk as a replica of (unknown volume ID, or a known volume whose replicas are on other disks) is *unknown* (gauge `unknown_volumes`, alarm `unknown-volumes`, one log line per file, capped), one whose replica is `failed` or `lost` is a *stray* (gauge `stray_replicas`). Nothing is moved or deleted; missing replicas are left to repair (milestone 8). The alarms `unknown-volumes`, `trash-restored` and `gc-stuck` join the list in section 10.
