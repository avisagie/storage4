# Reconcile and GC (`node/`, `sim/`), milestone 7e

Status: **design, awaiting review** (2026-12-08). Human gate: **GC deletion** (CLAUDE.md: "GC deletes only volumes of buckets recorded as deleted — never volumes merely unknown to the catalogue"). Sources: design-notes §6 ("Edge cases": bucket deleted while a disk is offline, returning disk, GC never deletes unknown volumes), §7; `docs/api.md` §2.6; `docs/handover.md` §3, §12 item 5 (background takeover sweep); `docs/sim.md` §7 invariant 8, §9; `docs/catalogue.md`. Scope of 7e: **(A) a background sweep that takes over the unsealed volumes of dead owners without waiting for a request, (B) pull-based GC of the files of deleted buckets, (C) a read-only reconcile report (what is on the disks against what the catalogue says).** Out of scope: erasure and its list (8), repair and `lost` handling (8), tier migration, restore tooling, `admin`/`scan` (8), the HTTP transport (9).

## 1. Invariants touched

- **GC deletes only volumes of buckets recorded as deleted** (CLAUDE.md, permanent). Everything in §3 is built around this one sentence: the only deletion trigger is the catalogue saying `deleted` for the bucket the directory belongs to. A bucket the catalogue does not know, a volume the catalogue does not know in a live bucket, a replica in state `failed` or `lost` — none of these is ever deleted in 7e. They are counted and reported (§4).
- **Deleted buckets never accept writes again; restore is an explicit state.** Unchanged. GC makes deletion physical, so after it nothing local can resurrect the data; restore from old disks or tape is the operator's import path (design-notes §6), not this.
- **Only the lease holder opens or appends; a replica host appends only for an owner that holds the lease.** The sweep (A) takes leases through the existing path (`takeOverOrphansLocked` → fence → phase B, `docs/handover.md` §4); it adds a trigger, not a new way to write.
- **No per-file rows in PostgreSQL; nodes never run DDL.** No catalogue change at all in 7e (§2): every query needed exists.

Test layers: L1/component and `node/` cluster tests for the mechanics; **L3 simulation for everything with more than one node** (§6). No contract-test change (no `Catalogue` change).

## 2. What exists

- `DeleteBucket` marks the bucket `deleted` with `DeletedAt` and clears its shard leases; it never removes volume rows. The node that handled it abandons its own open volumes of the bucket; other nodes learn within the 5 s bucket cache and when their lease renewal fails.
- Files per replica: `{bucket}/{volume:016x}.vol`, `.idx`, `.nidx` on the replica's disk (`volume/paths.go`). Per-disk files at the root: identity file and `node-counter`. `disk.FS` has `ReadDir`, `Remove`, `SyncDir`.
- Catalogue queries: `ListBuckets` (every state), `ListDiskVolumes(disk)` (volumes with a replica on the disk, any state), `ListNodeUnsealedVolumes(node)`, `Disks()` (every disk with its node), `LiveNodes()`. The set of dead nodes is `{disk.Node} \ live`, so **no new query is needed** for the sweep.
- Takeover today is request-triggered (a read or write that reaches the shard). A shard nobody asks for keeps its dead owner's volume unsealed. The sim covers this by reading every name at SETTLE when a node is down (invariant 13).
- The sim has no bucket deletion at all (`node.deleteBucket` is covered by node tests only).

## 3. Proposal

### A. Background takeover sweep

- Every `SweepEvery` (default `NodeTTL`, 10 s), from `tick`: `Disks()` and `LiveNodes()` give the dead nodes; for each, `ListNodeUnsealedVolumes`. For each shard that has such a volume and whose lease is not held (`ShardOwner`), the node takes it over exactly as a request would (`takeOverOrphansLocked`: acquire, fence, phase B from tick).
- **No herd:** at most `SweepMaxShards` (default 4) shards per sweep and node, picked by rendezvous rank of (bucket, shard, node) among the live nodes so that different nodes prefer different shards; losing a lease race (`ErrLeaseHeld`) is normal and ignored. Correctness never depends on the choice, only the spread does.
- A leaving node (§12 item 8 of the handover note) sweeps nothing. A node that is itself the dead owner's restart takes its own leftovers as today (`recoverAll`).
- Sim: the SETTLE read trigger for invariant 13 goes away; the invariant must hold with no request touching the shard.

### B. GC of the files of deleted buckets (the gated part)

Pull-based, per local disk, per node (design-notes §6):

1. Every `GCEvery` (default 10 min, plus once shortly after start): for each local disk that is `active` or `readonly` in the catalogue (never `gone`; a disk that cannot be read is skipped and retried), `ReadDir(root)` gives the entries; the identity file and `node-counter` are skipped by name. Every other entry is a candidate bucket directory.
2. One `ListBuckets` per pass gives the catalogue's view. A directory is **eligible** only if the catalogue has a bucket of that name in state `deleted` and `DeletedAt + GCGrace <= now`. In every other case nothing is touched:
   - bucket unknown to the catalogue: counted (`gc_unknown_buckets`), alarm `unknown-volumes` (Warning, count only), never deleted;
   - bucket live: nothing.
3. Before deleting in an eligible directory: close and forget anything this node has open there (hosted replicas of the bucket, index handles in the LRU); skip the directory this pass if the node still has an **owner-side open volume** of the bucket (it will be abandoned by the lease loss shortly; the next pass takes it).
4. Delete per volume, in this order: `.nidx`, `.idx`, `.vol`, then the directory when empty, then `SyncDir` on the parent. Each step is idempotent; a crash part-way is finished by the next pass. A `Remove` error leaves the rest for the next pass, and a directory that stays undeletable for several passes raises an alarm (`gc-stuck`, Warning).
5. The catalogue is not written: volume and replica rows of a deleted bucket stay (history; nothing reads them for a deleted bucket). No "applied" marker is needed because the pass is derived from the disk's contents.
6. Offline disks and nodes catch up by themselves when they return: the first pass after start sees the directory and the `deleted` state. This is the "bucket deleted while a disk is offline" case.
7. Everything is a pure function of (catalogue state, directory contents, injected clock): no timers outside `Clock`, no goroutine of its own beyond the maintenance loop, listing and removal through the injected `disk.FS`.

Safety argument for "never delete what must stay": the deletion predicate is `catalogue.bucket(name).state == deleted`, a state that is terminal in the catalogue (`DeleteBucket` is never undone by the API; restore is an operator action that would first change that state, and the grace period of Q1 is the window for it). The directory name is the bucket name by construction of `volume.Path`; a directory that does not parse as a valid bucket name is treated as unknown, never deleted.

### C. Reconcile report (read-only)

At start and with each GC pass, per local disk, compare the files with `ListDiskVolumes(disk)`:

- **unknown**: a `.vol` file of a live bucket that the catalogue has no volume for, or for which this disk is not a replica (leftover of a failed create): counted, alarm `unknown-volumes`; never deleted. Input for `scan rebuild` (8).
- **missing**: the catalogue says replica `ok` on this disk and the file is absent: counted (`reconcile_missing_replicas`), alarm `replica-unavailable` (Critical, count only). **Not** marked `lost` in 7e (that is repair, 8; today it is marked when a read or a recovery finds out).
- **stray**: replica `failed` or `lost` here and the file still present: counted only.

Metrics are gauges per node (`unknown_volumes`, `missing_replicas`, `stray_replicas`, `gc_pending_buckets`) and counters (`gc_volumes_deleted`, `gc_bytes_freed`). No names, metadata or bucket names in alarms or metrics.

## 4. Config

`GCEvery` (10 min), `GCGrace` (see Q1), `SweepEvery` (`NodeTTL`), `SweepMaxShards` (4). Zero values get these defaults; negative is `ErrConfig`; `GCEvery` < 0 is not a switch-off — a separate `GCDisabled bool` exists for tests and emergencies.

## 5. What this does not change

`Catalogue` interface, schema, on-disk format, replica verbs, the HTTP API (`DELETE /b/{bucket}` stays `202`, `410` afterwards), handover and lease logic (the sweep reuses the takeover path; no change to it), erasure (8).

## 6. Simulator (written first)

New events, with oracle support:

- **DELETE bucket** (rare): `DELETE /b/{bucket}` through a random node. The oracle marks the bucket deleted: from then on every request on it must answer `410`, any `PUT` included; reads of its names are no longer required to succeed.
- **Disk offline across the delete:** the existing node-down event, so a disk misses the delete and must catch up on return (design-notes §6).
- **GC runs** from the nodes' own ticks. A very short `GCGrace` (a few virtual seconds) in the sim, tested separately with the production default for the "grace respected" check at the node level.

Checks:

- **Invariant 8 (extended, was "applies when GC exists"):** deleted buckets never accept writes (no request answers `2xx`, no volume of a deleted bucket opens after the delete: `OpenVolume` refuses, and the oracle sees `410`); **GC never deletes what is not of a deleted bucket:** across every GC pass (compare the file set of live-bucket directories before and after, per disk) no file of a live or unknown bucket disappears. Negative test: a GC that deletes by "not in the catalogue" fails it.
- **Invariant 13 without the read trigger:** no unsealed volume of a down node in a shard anyone touched, with the two exceptions already approved (docs/handover.md §13).
- **Invariant 15, GC liveness:** at SETTLE, after `GCGrace`, no file of a deleted bucket remains on any disk of a live node.
- Existing invariants 1–14 unchanged. A GC that races a late replica append (an owner that has not noticed the deletion) must leave every acknowledged name of **live** buckets readable: the oracle sweep already checks it.

Node-level tests: eligibility table (live, deleted within grace, deleted past grace, unknown, invalid directory name) against files on a `disk.Mem`; crash part-way through a deletion (`Mem.Crash`) then the next pass finishes; open owner volume defers the directory; hosted replica is closed first; `gone` and unreadable disks skipped; a deleted bucket's `.vol` is not deleted while the grace has not passed (injected clock); reconcile counts.

## 7. Order of work

1. Sim first: bucket deletion event and oracle, `410` checks, invariant 8 extension, negative test, invariant 15 (it fails until step 3).
2. Takeover sweep (A) and removal of the SETTLE read trigger.
3. GC (B) with its node tests.
4. Reconcile report (C).

Each step: tests in the same change, `make check`, 4000-seed sweep (plain and racy), `mvp-plan.md`, commit. Step 3 is the gated change and waits for your approval of this note.

## 8. Questions for you

- **Q1. Grace before deleting files** (`GCGrace`). `DELETE /b/{bucket}` is a destructive call and the files are then physically gone for good. Recommendation: default **24 h**, configurable, `0` allowed (delete at the next pass). Within the grace an operator who deleted the wrong bucket can still restore it (an operator action on the catalogue, to be provided with `admin` in milestone 8). The cost is the disk space for a day.
- **Q2. Delete or rename first?** Deleting files in place is simplest. Alternative: first rename the directory to a trash name and delete it a pass later, a second safety against a wrong deletion decision; it costs complexity and a second state to reason about, and the grace already covers the same ground. Recommendation: delete in place.
- **Q3. Sweep policy.** Sweep every `NodeTTL` with at most four shards per node and rendezvous preference (A) — or only on request, as now, with the sweep deferred to a later milestone? Recommendation: build it; a dead owner's shard then recovers in about `NodeTTL` plus a sweep period without any request.
- **Q4. `missing` replicas** (C): report only (recommended), or mark `lost` right away so that reads skip the replica? Marking is repair territory (8), and a wrong mark (a disk temporarily unreadable, reported as missing files) would be an under-replication nobody asked for.
- **Q5. Unknown directories and volumes** are never deleted (CLAUDE.md). Is a Warning alarm with a count enough, or should unknown data on a disk stop the node from starting?
