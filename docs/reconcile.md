# Reconcile and GC (`node/`, `sim/`), milestone 7e

Status: **implemented 2026-12-09** (steps 0–4: FS directory rename, sim, takeover sweep, GC with the human's go-ahead on the gated part, read-only report). Review answers in section 8. Human gate was **GC deletion** (CLAUDE.md: "GC deletes only volumes of buckets recorded as deleted").

## 1. Invariants touched

- **GC deletes only volumes of buckets recorded as deleted** (CLAUDE.md, permanent). Everything in §3 is built around this one sentence: the only trigger that moves anything to the trash is the catalogue saying `deleted` for the bucket the directory belongs to, and the purge touches nothing but the trash. A bucket the catalogue does not know, a volume the catalogue does not know in a live bucket, a replica in state `failed` or `lost` — none of these is ever moved or deleted in 7e. They are counted and reported (§4).
- **Deleted buckets never accept writes again; restore is an explicit state.** Unchanged. GC makes deletion physical, so after it nothing local can resurrect the data; restore from old disks or tape is the operator's import path (design-notes §6), not this.
- **Only the lease holder opens or appends; a replica host appends only for an owner that holds the lease.** The sweep (A) takes leases through the existing path (`takeOverOrphansLocked` → fence → phase B, `docs/handover.md` §4); it adds a trigger, not a new way to write.
- **No per-file rows in PostgreSQL; nodes never run DDL.** No catalogue change at all in 7e (§2): every query needed exists.

Test layers: L1/component and `node/` cluster tests for the mechanics; **L3 simulation for everything with more than one node** (§6). No contract-test change (no `Catalogue` change).

## 2. What exists

- `DeleteBucket` marks the bucket `deleted` with `DeletedAt` and clears its shard leases; it never removes volume rows. The node that handled it abandons its own open volumes of the bucket; other nodes learn within the 5 s bucket cache and when their lease renewal fails.
- Files per replica: `{bucket}/{volume:016x}.vol`, `.idx`, `.nidx` on the replica's disk (`volume/paths.go`). Per-disk files at the root: identity file and `node-counter`. `disk.FS` has `ReadDir`, `MkdirAll`, `Rename`, `Remove`, `SyncDir`, and no modification times (`Info` is size and `IsDir`). `Rename` is restricted to files since the first commit of `disk/` (only index files needed it); that is a choice, not a limit (`os.Rename` handles directories). §3 B needs directory rename, so 7e extends the FS first (step 0 of §7).
- Catalogue queries: `ListBuckets` (every state), `ListDiskVolumes(disk)` (volumes with a replica on the disk, any state), `ListNodeUnsealedVolumes(node)`, `Disks()` (every disk with its node), `LiveNodes()`. The set of dead nodes is `{disk.Node} \ live`, so **no new query is needed** for the sweep.
- Takeover was request-triggered until 7e step 2 (a read or write that reaches the shard); the sweep (§3 A) now also does it unasked. A shard nobody asks for keeps its dead owner's volume unsealed. The sim covers this by reading every name at SETTLE when a node is down (invariant 13).
- The sim has no bucket deletion at all (`node.deleteBucket` is covered by node tests only).

## 3. Proposal

### A. Background takeover sweep

- Every `SweepEvery` (default `NodeTTL`, 10 s), from `tick`: `Disks()` and `LiveNodes()` give the dead nodes; for each, `ListNodeUnsealedVolumes`. For each shard that has such a volume and whose lease is not held (`ShardOwner`), the node takes it over exactly as a request would (`takeOverOrphansLocked`: acquire, fence, phase B from tick).
- **No herd:** at most `SweepMaxShards` (default 4) shards per sweep and node, picked by rendezvous rank of (bucket, shard, node) among the live nodes so that different nodes prefer different shards; losing a lease race (`ErrLeaseHeld`) is normal and ignored. Correctness never depends on the choice, only the spread does.
- A leaving node (§12 item 8 of the handover note) sweeps nothing. A node that is itself the dead owner's restart takes its own leftovers as today (`recoverAll`).
- Sim: the SETTLE read trigger for invariant 13 goes away; the invariant must hold with no request touching the shard.

### B. GC of the files of deleted buckets (the gated part): trash, then purge

Pull-based, per local disk, per node (design-notes §6). Two steps, both idempotent and derived from the disk's contents and the catalogue, never from remembered state.

**Step 1, move to trash (immediately, no grace).** Every `GCEvery` (default 10 min, plus once shortly after start), for each local disk that is `active` or `readonly` in the catalogue (never `gone`; a disk that cannot be read is skipped and retried):

1. `ReadDir(root)` gives the entries. The identity file, `node-counter` and `.trash` are skipped by name. Every other entry is a candidate bucket directory. A name that is not a valid bucket name is *unknown*, never moved.
2. One `ListBuckets` per pass gives the catalogue's view. A directory is **eligible** only if the catalogue has a bucket of that name in state `deleted`. Otherwise nothing is touched: a live bucket is left alone; a bucket the catalogue does not know is counted (`unknown_buckets`) and raises the Warning alarm `unknown-volumes` (count only), the node still runs.
3. Before moving: the node abandons what it still has open for the bucket (`forgetBucket`, `abandonBucket`: owner-side open volumes are closed without sealing, as on the node that handled the `DELETE`) and closes the hosted replicas of the bucket on the disk and its index handles in the LRU. This is needed because a node that has not heard of the delete keeps extending its lease through the heartbeat (which cannot tell it the bucket's leases were cleared) and would otherwise hold the volume open until the idle seal. (Implementation note 2026-12-09: the first draft skipped such a directory until the lease loss; abandoning is what the handler already does and makes the pass independent of timing. If an owner-side volume is still open after the abandon, the directory is skipped as a safeguard.)
4. Move: `MkdirAll(".trash")`, then **one `Rename` of the bucket directory** to `.trash/{bucket}.{timestamp}`, then `SyncDir` on the root and on `.trash`. The timestamp is `Clock.Now()` of this pass in UTC, ISO 8601 basic form to the second, `20261209T081500Z` (no colons, so it is a valid file name everywhere and sorts in time order); the directory name is the record of *when it was trashed*, no file or directory modification time is used. The move is atomic: after a crash the bucket directory is either still in place (the next pass moves it) or in the trash. A target that already exists (the same bucket trashed twice within one second) fails the rename and is retried next pass.
5. A `Rename` error leaves the directory for the next pass; one that stays unmovable for several passes raises `gc-stuck` (Warning).

**Step 2, purge the trash.** Every pass, `ReadDir(".trash")`. An entry `{bucket}.{timestamp}` is purged when `now - timestamp >= TrashRetention` (default 24 h) **and** the catalogue still says that bucket is `deleted` (the name is split at its last `.`; bucket names may contain dots, the timestamp does not):

- Still `deleted` and old enough: remove its files (`.nidx`, `.idx`, `.vol`), then the entry directory, then `SyncDir`. Removal is idempotent; an error leaves the rest for the next pass.
- The bucket is no longer `deleted` (an operator restored it in the catalogue) or is unknown: the entry is **left alone** and counted, alarm `trash-restored` (Warning, count only). The operator moves the files back or removes the entry by hand; the node never decides to destroy data the catalogue no longer calls deleted.
- A name that does not parse as `{bucket}.{timestamp}`: left alone, counted as unknown.
- A negative `TrashRetention` purges at the next pass (tests, emergencies; zero means the 24 h default). "Purge now" under disk pressure is an `admin` action in milestone 8.

**What stays the same for both steps.**

- The catalogue is not written: volume and replica rows of a deleted bucket stay (history; nothing reads them for a deleted bucket). No "applied" marker is needed.
- Offline disks and nodes catch up by themselves: the first pass after start sees the directory and the `deleted` state and moves it; its retention starts then (design-notes §6, "bucket deleted while a disk is offline").
- The trash lives on the same disk (a rename cannot cross file systems), so it counts in the disk's used bytes, and placement sees a fuller disk until the purge.
- Undo is the operator's: while an entry is in the trash its files can be renamed back (and the bucket restored in the catalogue). That is the whole purpose of the retention; it replaces the grace of the first draft.
- Everything is a pure function of (catalogue state, directory contents, injected clock): no timer outside `Clock`, no goroutine beyond the maintenance loop, listing, rename and removal through the injected `disk.FS`.

Safety argument for "never delete what must stay": a file is moved only because the catalogue recorded its bucket `deleted` (terminal in the catalogue; restore is an operator action that changes that state first), and is destroyed only after a retention in which the catalogue must still say `deleted`. `.trash` cannot collide with a bucket directory (bucket names cannot start with `.`). The purge reads and removes only inside `.trash`, so a bug in bucket-directory handling cannot reach live data through it.

### C. Reconcile report (read-only)

At start and with each GC pass, per local disk, compare the files with `ListDiskVolumes(disk)`:

- **unknown**: a `.vol` file (this disk's copy of a volume) of a live bucket that the catalogue does not list this disk as a replica of: either its volume ID is unknown to the catalogue, or the volume is known but its three replicas are on other disks (leftover of a failed create): counted (`unknown_volumes`), alarm `unknown-volumes` (Warning, count only); never moved or deleted. Input for `scan rebuild` (8).
- **stray**: replica `failed` or `lost` here and the file still present: counted only (`stray_replicas`).
- **Replicas the catalogue lists as `ok` whose file is missing are not examined in 7e.** Finding and handling them is the repair step (8); today they are found when a read or a recovery meets them.

**Where the report goes, how an admin sees it (implemented 2026-12-09, `node/report.go`):** it is the node's alarms and metrics, nothing else, because the node is embedded and the host decides how to show them (design-notes §15). `unknown_volumes` and `stray_replicas` are gauges in `Metrics().Snapshot()`, from the last pass; the `unknown-volumes` alarm (Warning, counts only) is raised when any directory or volume file is unknown and cleared when none is. For the detail the node logs one Warn line per unknown file (bucket and volume ID, at most 20 per disk and pass; never names or metadata). The directory is read before the catalogue, so a volume being created is never reported. Today `cmd/store` is empty wiring, so only the log is visible in a deployment; the status endpoint (milestone 9, with `cmd/store`) is where these gauges and alarms become visible, and `admin` / `scan` (milestone 8) are what act on them (`scan rebuild` for unknown files, repair for strays). The report runs also with `GCDisabled`.

**Under-replicated (added 2026-12-10).** The same pass raises the Warning alarm `under-replicated` (count only; gauge `under_replicated`) when a sealed volume of a live bucket has a good replica on this node's disks but fewer than three in all (replicas `failed`, `lost` or on a `gone` disk): run `store admin repair`. Only holders of a good copy count it, so it clears when repair has made new copies, wherever they went; every holder raises it. It does not see damage the catalogue does not know of (that is `scan verify`), nor replicas on a node that is merely down, and a volume with no good copy at all is the business of `replica-unavailable`. It follows the pass period (`GCEvery`, 10 min; the first pass is right after start).

Metrics: gauges `unknown_volumes`, `unknown_buckets`, `stray_replicas`, `under_replicated`, `trash_entries`, `trash_bytes` (best effort, per pass); counters `gc_buckets_trashed`, `gc_entries_purged`, `gc_bytes_freed`. No names, metadata or bucket names in alarms or metrics.

## 4. Config

`GCEvery` (10 min), `TrashRetention` (24 h; negative = purge at the next pass, since zero means the default), `SweepEvery` (`NodeTTL`), `SweepMaxShards` (4). Zero values get the defaults except where stated; negative is `ErrConfig`; a separate `GCDisabled bool` switches both GC steps off (tests, emergencies), and `SweepDisabled` the sweep.

## 5. What this does not change

`Catalogue` interface, schema, on-disk format, replica verbs, the HTTP API (`DELETE /b/{bucket}` stays `202`, `410` afterwards), handover and lease logic (the sweep reuses the takeover path; no change to it), erasure (8).

## 6. Simulator (written first)

New events, with oracle support:

- **DELETE bucket** (rare): `DELETE /b/{bucket}` through a random node. The oracle marks the bucket deleted: from then on every request on it must answer `410`, any `PUT` included; reads of its names are no longer required to succeed.
- **Disk offline across the delete:** the existing node-down event, so a disk misses the delete and must catch up on return (design-notes §6).
- **GC runs** from the nodes' own ticks. A short `TrashRetention` (a few virtual minutes) in the sim; the production default is exercised in node tests with the fake clock.

Checks:

- **Delete window (approved 2026-12-09):** `DELETE /b/{bucket}` clears the shard leases in the catalogue at once, but the previous owner on another node keeps its local lease (up to `LeaseTTL`) and every node its bucket cache (`bucketCacheTTL`, 5 s). For up to one `LeaseTTL` after the delete a node may therefore still ack a PUT to the deleted bucket. The delete wins: the data lands in a volume of a deleted bucket, no new volume or lease can be opened, and GC trashes and purges it (the purge rechecks the catalogue). The sim accepts any answer within one `nodeTTL` of the delete and exempts invariant 4's "unleased volumes must not grow" for that bucket and window only; after the window only `410` or a transient `5xx` is allowed. Closing the window (the owner learning of the delete before it acks) would be a lease-logic change and is an open item, not part of 7e.
- **Invariant 8 (extended, was "applies when GC exists"):** deleted buckets never accept writes (no request answers `2xx`, no volume of a deleted bucket opens after the delete: `OpenVolume` refuses, and the oracle sees `410`); **GC never touches what is not of a deleted bucket:** across every GC pass (compare the file set of live-bucket and unknown directories before and after, per disk) no file of a live or unknown bucket disappears or moves. Negative test: a GC that moves by "not in the catalogue" fails it.
- **Invariant 13 without the read trigger:** no unsealed volume of a down node in a shard anyone touched, with the two exceptions already approved (docs/handover.md §13).
- **Invariant 15, GC liveness:** at SETTLE, after one GC pass, no file of a deleted bucket remains outside `.trash` on any disk of a live node; after `TrashRetention` and a pass, none remains at all. A restored bucket's trash entry is never purged (negative test).
- Existing invariants 1–14 unchanged. A GC that races a late replica append (an owner that has not noticed the deletion) must leave every acknowledged name of **live** buckets readable: the oracle sweep already checks it.

Node-level tests: eligibility table (live, deleted, unknown, invalid directory name) against files on a `disk.Mem`; the move into `.trash/{bucket}.{timestamp}` and the purge before and after `TrashRetention` (injected clock); crash around the move and part-way through a purge (`Mem.Crash`, crash-at-any-write) then the next pass finishes; a restored bucket's entry is left alone with the alarm; unparsable trash names left alone; open owner volume defers the directory; hosted replica is closed first; `gone` and unreadable disks skipped; reconcile counts.

## 7. Order of work

0. **FS extension** (`disk/`, not gated, L1): `Rename` accepts directories in `OS`, `Mem` (the descendants are re-keyed, in the live and in the durable namespace) and `Faulty`; durable after `SyncDir` of both parents, like any rename. Tests in the crash model: crash at every point around a directory rename gives the old or the new name with all contents, never a mix; renaming onto an existing non-empty directory fails; `OS` and `Mem` agree.
1. Sim first: bucket deletion event and oracle, `410` checks, invariant 8 extension, negative test, invariant 15 (it fails until step 3).
2. Takeover sweep (A) and removal of the SETTLE read trigger.
3. GC (B), move and purge, with its node tests. **Gated; the human gave the go-ahead on 2026-12-09. Done 2026-12-09.** One tick removes at most 200 files (`gcBudget`), so a big purge never delays the heartbeat and lease renewals that share the tick; the rest follows on the next tick.
4. Reconcile report (C).

Each step: tests in the same change, `make check`, 4000-seed sweep (plain and racy), `mvp-plan.md`, commit. Step 3 is the gated change and waits for your approval of this note.

## 8. Review answers (2026-12-08)

1. **Grace: dropped; trash instead.** Deleted buckets' files are moved to the disk's `.trash` at once; the trash is purged after `TrashRetention`. The first draft's `GCGrace` is gone; the retention plays its role on the disk (§3 B). Default retention 24 h is my proposal (the answer did not name one; change it here if you want another).
2. **Rename to trash, not delete in place: approved.** The trash timestamp is **in the directory name** (`{bucket}.{timestamp}`, ISO 8601 basic UTC to the second, from the injected `Clock`), not the file or directory modification time: the `FS` has no mtimes, file mtimes survive renames, and a name cannot be changed by a backup or `touch`.
   - **Directory rename (asked 2026-12-09):** `disk.FS` could not rename directories only by an early choice; it is extended in step 0 (§7), which makes the move atomic (one rename) and removes the half-moved states of the first version of this design.
3. **Background takeover sweep: build it now (§3 A).**
4. **Missing replicas: nothing in 7e, left to the repair step (8).** The `missing` item is removed from the report.
5. **Unknown buckets and volumes: Warning alarm with a count only; the node still starts.** Never moved, never deleted.
