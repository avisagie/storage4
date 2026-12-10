# Milestone 8: erasure, scan, repair, admin (design note)

Status: **design reviewed, decisions D1-D5 made (2026-12-09).** 8a (name erasure) implemented 2026-12-09; 8b (scan verify, index rebuild) implemented 2026-12-09; 8c implemented 2026-12-10; 8d implemented 2026-12-10 except `restore` (§6). Human gates (CLAUDE.md, `mvp-plan.md`): **erasure** (8a) and anything that deletes data. Sources: design-notes §11 (erasure), §9 (scan realities), `docs/format-v1.md` §7 (erase in place), `docs/volume.md` (`volume.Erase` exists), `docs/catalogue.md` (`Erasures`, `AddReplica` exist), the milestone-6 requirements in `mvp-plan.md`.

## 1. What exists

- **Format and volume layer:** `erased-file` record type, `volume.Erase(file, items)` (head first, one fsync per batch, idempotent), golden file `record-erased.bin`.
- **Catalogue:** `Erasures` (`AddErasures` under the lease, `ShardErasures`, `PendingErasures(disk)`, `MarkErasureApplied`, `ListErasures` export), `AddReplica`, `SetReplicaState`, `SetDiskState`, `ListDiskVolumes`. Contract-tested on mem, SQLite and PostgreSQL.
- **Node:** `DELETE /b/{bucket}/{name}` answers `501`; an erased name is meant to read as `404` (decided 2026-11-07). No erase RPC on the replica service. `scan/` and `admin/` are empty packages. The reconcile report (7e) already counts unknown and stray volume files; repair of *missing* replicas was left to this milestone.

## 2. Order of work

| Step | What | Gate |
|---|---|---|
| 8a | Name erasure: owner path, replica `erase` verb, erase worker, lookup rule, erase-stale | **Erasure** |
| 8b | `scan verify` / `scan rebuild` (a tool over `disk.FS` and the catalogue) | rebuild writes the catalogue: review |
| 8c | Repair: re-replicate a sealed volume to a healthy disk by a node-to-node pull (§5), find missing and stale replicas | catalogue `Repairs`, `readfile` verb: review |
| 8d | `admin` commands | delete bucket and erase confirmed by the operator |

Each step starts with the simulator (new fault or event, oracle, invariant), then the code, then `make check`, the 4000-seed plain and racy sweeps, `mvp-plan.md`, a commit.

## 3. 8a Name erasure (gated)

1. **Owner path.** `DELETE /b/{bucket}/{name}` is routed like a PUT (to the shard owner, under the lease and the per-name lock that PUT also takes, so an erase and a write of one name never interleave). The owner finds every version of the name in the shard's volumes (open ones through the name map, sealed ones through `.nidx` and `.idx`), inserts their locators with `AddErasures` (durable first), then answers `202`. Idempotent; a name with no versions is `202` as well (it must not reveal whether the name existed).
2. **Applying.** Fast path: after `AddErasures` the owner sends the `erase` verb (volume, offset, seq, check, name; never the zeros) to every replica holder of each affected volume and calls `MarkErasureApplied` per acknowledging disk. Slow path, pull-based: each node's tick takes `PendingErasures(disk)` for its disks in batches, applies them with `volume.Erase`, marks them applied. Offline disks catch up when they return. Both paths are idempotent, so they may overlap.
3. **Open volumes.** `volume.Erase` is meant for sealed volumes (a crash inside the head write of an open volume could tear the tail). If a version of the name is in the *open* volume, the owner seals that volume first (`sealOpen`, existing path), then erases. Most erasures touch old data and cost no seal.
4. **Read rule (milestone 6 requirement 1).** `nameindex.Store.Lookup` reports a candidate whose record is `erased-file`; the node then answers `404` for the name and does **not** fall through to an older version (a half-applied erasure must not surface an older live version). The erasure list is still never read on the read path.
5. **Rebuild rule (requirement 2).** `.nidx` and `.idx` rebuilds (node and `scan rebuild`) apply the erasure list for the volume first, then index; an erased record has no name left to index.
6. **Erase-stale (requirement 4).** A replica that has pending erasures for a volume is *stale* for that volume; replica selection reads non-stale replicas first and stale ones only as a last resort (availability first, never excluded). The flag lives next to the replica state, not in it. Decided (D1): a catalogue column `erase_stale` on the replica row. There are no deployments, so it can go into `0001_initial.sql` (as the `shards_by_lease_node` index did) or a new `0002`. Recommendation: into `0001`, with the contract test.
7. **Sim:** DELETE-name event, oracle (a name erased and not written since reads `404` once all replicas applied, in the window before either its latest or `404`, never an older version; invariant: no acknowledged version resurfaces after erasure applied), disk-offline-across-erase, kill between `AddErasures` and the apply. Negative tests for each new check.
8. **Tests:** node tests for the verb, the worker, the open-volume seal, a half-applied erasure (one replica erased, the read still `404` or the latest, never older), rebuild applying the list; `volume` tests exist.

**Implementation notes (8a, 2026-12-09).**

- **Erase-stale is derived, not stored (deviation from D1, same intent).** `catalogue.Replica.ErasePending` is true while the disk has an unapplied erasure target for the volume (an `EXISTS` over `erasure_targets`; mem and SQL, contract test `ErasePendingFlag`). No column, no migration, nothing to drift. `lookupSealed` and the erase paths order replicas with pending ones last (`replicaOrder`).
- **`erase` and `versions` replica verbs** (`node/erase.go`). `erase` takes (seq, check) pairs; the host finds the records through its own `.idx` (or a scan for an unsealed failed replica) and calls `volume.Erase` with `SkipName` (the list carries no names; header CRC, seq, check and length are still verified). `versions` returns the not yet erased records of a name by scanning the file, and fails if the scan does not reach the seal: an invalid record (damage, or an erasure half-applied) would otherwise hide what follows it, and the erasure would be acknowledged without those versions (fixed 2026-12-10; the owner then asks the next replica, and answers `503` if none can say). A replica host that still holds the volume open (it missed the seal) closes it first: every erasure is recorded for a sealed volume, so no owner appends again.
- **Owner path.** `eraseView` (under the shard lock): uncertain shard (unknown volume) or a pending-seal volume holding the name gives `503`; an open volume holding the name is sealed first (D4). Per sealed volume the owner asks the index (`nameindex` lookup, hit or erased) and only then scans for all versions. `AddErasures`, refresh of the volume list, push to every non-lost replica, `MarkErasureApplied` for each that acknowledged.
- **Pull path.** `erasePass` (every tick, `eraseBatch` 500 per disk) applies pending targets of the node's own disks for volumes the catalogue says are sealed.
- **Read rule.** `nameindex.Lookup` returns `ErrErased` when the newest candidate is an erased record; `lookupSealed` turns it into "no such name" (404) without looking at older volumes. After an index rebuild the erased record has no name left to index, so the answer is `ErrNotFound` and an older, not yet erased version could show until the erase pass finishes (**known residual**, bounded by the pass). A fingerprint collision with another name's erased record gives the same 404 for a name that is absent in that volume (about 2^-64 per pair).
- **PUT never dedups against an erase-pending copy** (approved 2026-12-09): the lookup marks such a result `stale` and `put` treats the latest version as unreadable (the degraded path: unconditional PUT stores a new version, conditional answers 503), so a write acknowledged right after a DELETE is not erased with the copy.
- **Lenient erase for failed replicas.** Records that do not match a locator on a replica that failed are skipped (they may be unacknowledged tail records whose seq collides with the seal's on the other replicas).
- **DELETE** is routed like a PUT (a write: an owner may be allocated); `410` for a deleted bucket, `404` for an unknown bucket, `202` otherwise, also for unknown names.

**Open issues (8a).**

- Unacknowledged records of a name on a failed replica, and an unacknowledged record of a name in the current open volume (not in its name map), are not found by an erasure. They are unreachable garbage until the replica is repaired or the bucket deleted. A scrub that zeroes the unacknowledged tail of failed replicas would close this.
- D4: erasing a name that has a version in the open volume seals that volume early; frequent erasures mean many small volumes.
- A target of an `ok` replica whose volume file is gone stays pending (gauge `erase_pending`, counter `erase_failures`); for a `failed` or `lost` replica without a file it counts as applied, there being nothing left to erase (changed 2026-12-10, §9); a disk with more than `eraseBatch` stuck targets would starve later ones.
- The torn erase head (format-v1 §7): a replica with unapplied erasures may not scan up to its seal until the retry; the sim exempts exactly those replicas from the "ends in its seal" check (approved 2026-12-09) and checks them again at the settle.

Not changed: on-disk format, HTTP API (`DELETE` was specified), the erasure semantics in design-notes §11 ("best effort, in place").

### 3.1 Erasures on a damaged `failed` replica (approved and implemented 2026-12-10)

**Gap** (confirmed by test). A failed replica usually has no `.idx`, so its records were found by `volume.Scan`, which stops at the first invalid one. The lenient rule then skipped every listed record it did not find and counted it **applied**: payload stayed on the disk and nothing showed as pending. Two ways to get there: damage in an earlier record; or a crash during the erase itself (torn head write, format-v1 §7), where the retry no longer finds the very record it was erasing.

**Rule.**

1. **Find records by their headers, not by validity.** For erasure only: walk the file by the 24-byte fixed header's lengths, without checking either CRC; where no header parses, resync as format-v1 §5 describes (`volume.Locate`). Lengths from a header whose CRC fails are trusted only if a record, or the end of the data, is where they say: a corrupted length must not zero a neighbour. A failed replica is always located this way, even if it still has an `.idx`. `volume.Erase` still writes only where seq, check and length match the locator, and already finishes a torn head. This alone fixes both cases above, and an `ok` replica without a usable `.idx` after a torn erase no longer stays pending for ever.
2. **Count "applied" only on evidence.** On a failed replica a listed record that was not erased counts as applied only if the replica never held it: the walk accounted for the whole file (records up to its end, which may be zeros, less than a header, or a cut-off record) and did not meet its (seq, check). Otherwise it stays pending, the node logs bucket and volume ID, and `store admin pending-erasures` shows the disk.
3. **A record cut off by the end of the file** is erased as far as the file goes (the file is not extended).
4. **What stays pending** (a header too damaged to find or trust the record) is cleared by repair putting a new copy on that disk, or by the operator removing the stray file (a failed replica without a file counts as applied, as today).

Rejected: zeroing a damaged failed replica wholesale (it may be the last readable copy of its other records), and removing it automatically (GC deletes only for deleted buckets).

Unchanged: on-disk format, erasure list, behaviour for healthy replicas. If one record of a volume cannot be settled, the volume's whole batch stays pending (the rest is erased; retrying is harmless). Tests: L1 in `volume/` (including a crash at every step of an erase) and `node/`; sim invariant 16 also covers the committed part of failed replicas with nothing pending, and INDEX DAMAGE no longer spares the `.idx` of a volume with pending erasures (§8). Not covered: unacknowledged records the list does not name (first open issue above); and `lost` replicas, which get no erasure targets: if the file of one still exists (a disk that returns), erased content stays on it until the file is replaced or removed.

## 4. 8b scan (no node needed)

`scan verify` reads volume files straight from the disks (`disk.FS`) and compares them with the catalogue and the index files; no keys needed for v1. It reports, per disk: structural errors (CRC, framing, seq gaps beyond erased records), replica differences (a difference only in `erased-file` records is an erasure not yet applied: finish it, do not report corruption), files the catalogue does not know (the 7e `unknown` finding, now with detail), missing files for `ok` replicas, stale index files. Read-only.

`scan rebuild` (after `store db init --cluster-id` on an empty database, design-notes §13, or per volume): dedupe volumes by ID preferring a valid seal and the highest epoch, refuse buckets on the deletion list unless restored, **re-apply the erasure list first**, insert buckets, shards, volume numbers and replica locations from the volume headers, rewrite index files. It writes the catalogue, so it needs an `--apply` flag; the default is a dry run. **Decision needed (D2):** is the first version limited to *index* rebuild and verify (no catalogue insertion), with catalogue reconstruction a later step? Recommendation: yes, split: 8b = verify + index rebuild; catalogue reconstruction after review, because it writes the source of truth.

## 5. 8c Repair (design revised 2026-12-09, implemented 2026-12-10; differences in §9)

One path only: **node to node, pulled by the target.** There is no special case for replicas that happen to be local, and no tool that copies between disks it can reach (that was option A, dropped). The replacement goes to a healthy disk, possibly on another host; the broken replica is never repaired in place on a disk that cannot be trusted.

### 5.0 First step: one placement package (`place/`, done 2026-12-10)

Placement lived in `node/place.go`: `eligibleDisks` (active, on a live node, not suspect, below the fill cutoff) and `placeReplicas` (spread over distinct nodes, power of two choices on fill ratio, then open volumes, then a hash). Both are pure. Before any repair code they moved to a new package `place/` that the node and the repair planner both call, so there is one rule and one place to extend it.

- **Request:** the candidate disks, the replicas the volume **already has**, and how many more are wanted. A new volume has none and wants three; a repair has the surviving `ok` replicas and wants the rest, so node spreading works the same way for both.
- **Filters stay inputs:** the caller says which disks are suspect and which nodes are leaving (the node knows; the planner does not).
- **Pending repair targets:** the planner adds them to each disk's load (fill and open count) before calling.
- **Disk or node classes (later, not now):** a field on the candidate disk and a constraint in the request, changed in this package only.

The move changes no behaviour: the random source is consumed in the same order, so the deterministic sim's trace hashes must stay identical (check a set of seeds before and after). `place/` is added to the package layout in `CLAUDE.md`.

### 5.1 Inputs

A sealed volume needs repair when the catalogue lists fewer than three `ok` replicas, or an `ok` replica is known to be bad. Sources of that knowledge: replicas in state `failed` or `lost` (seal on failure, disk gone), and findings of `scan.Verify` (`missing-file`, `replica-differ`, `bad-header`, `not-sealed`, `seal-mismatch`, `tail` on a sealed volume). Open and sealing volumes are never repaired (CLAUDE.md: seal on failure, never repair).

### 5.2 Catalogue: durable repair targets

New table `repair_targets (volume_id, disk_id, created_ms, PRIMARY KEY (volume_id, disk_id))` in `0001_initial.sql` (no deployments, so no new migration), and a new interface `Repairs`, like the erasure list:

- `AddRepairTarget(ctx, volume, disk)`: the volume must be sealed (`ErrVolumeNotSealed`), the disk active (`ErrDiskUnavailable`), and must not already hold an `ok` replica of it (`ErrReplicaExists`). Idempotent. A `lost` or `failed` row of the same disk is allowed (see 5.5).
- `PendingRepairs(ctx, disk)`: the targets the node owning the disk must work on, with the volume's bucket, shard, volume number, committed length and record count.
- `CancelRepairTarget(ctx, volume, disk)`: operator or planner withdraws it.
- Completion is `AddReplica` (exists): in one transaction it records the replica as `ok`, records pending erasure targets for every erasure of the volume (covering erasures recorded while the copy ran) and deletes the repair target. A volume whose bucket is deleted, or that has no good source, leaves the target pending and harmless.

Contract test `RepairTargets` runs on mem, SQLite and PostgreSQL.

### 5.3 Planner (library, `admin/`, no network)

Reads the catalogue only (plus an optional `scan.Report`): for every sealed volume that needs repair it (a) sets the broken replicas to `lost` (`SetReplicaState`, not lease-gated), (b) chooses a target disk and records it with `AddRepairTarget`. Target choice: `place/` (5.0), given the volume's surviving `ok` replicas: active disk on a live node, below the fill cutoff, no `ok` replica of the volume, preferring a node that holds none, then power of two choices on fill ratio. **Pending repair targets count** towards a disk's load and used space, so the work of a lost disk spreads over many target nodes instead of piling onto the emptiest one (parallelism comes only from distinct target nodes). Dry run by default; `--apply` writes. One repair target per missing replica; never more targets than needed to reach three.

### 5.4 Worker (the target node's tick, pull, like the erase pass)

**Copies run outside the tick (required).** The tick only notices pending targets and hands one to a separate repair goroutine; a copy can take hours, and one inside the tick would stall heartbeats, lease renewal and the erase pass, costing the node its shards. The goroutine is joined by `Stop` (the copy is cancelled between chunks and restarts later). The sim needs it to be steppable and deterministic (`docs/sim.md` "Determinism"): quiescence must include it, or the sim runs it inline.

**Limits (decided 2026-12-10):** one copy at a time per node; no bytes-per-second cap. Aggregate repair speed is therefore about the number of target nodes times one sequential copy.

For each pending repair target on a disk of this node, one at a time:

1. **Preconditions.** The disk is active and has the free space (committed length plus a margin); otherwise skip, the target stays recorded. The bucket is not deleted. The volume is still sealed and still needs the replica.
2. **Source.** An `ok` replica, on a live disk, not erase-pending (a copy of a replica that has not applied erasures would restore erased data to an `ok` replica; `AddReplica` would then record the pending erasures, but we avoid creating the work). Order: the usual replica order, then retry on the next source on failure.
3. **Transfer.** New internal replica verb `readfile` on the source node: `{disk, bucket, volume, off, len}` returns bytes (chunks up to 4 MiB). The source serves only a file it knows is sealed (not a hosted open writer) and never a path outside the volume layout. The target writes to a temporary name in the bucket directory (`<id>.vol.repair`), fsyncs.
4. **Verification, before the file gets its name.** Full `volume.Scan`: header names this volume, bucket, shard and number as the catalogue says; the prefix ends in a seal whose committed length and record count equal the catalogue's; every CRC valid; file size equals the end of the seal. Any failure: delete the temporary file, try the next source, count a metric, raise an alarm after repeated failure.
5. **Publish.** Rename to `<id>.vol`, `SyncDir`, build `.idx` and `.nidx` (`volume.RebuildIdx`, `nameindex.Store.Rebuild`), then `AddReplica`. Crash anywhere before `AddReplica` leaves at worst a complete file the catalogue does not list (the 7e `unknown-volume` finding) or a temporary file; the next attempt starts over and overwrites. Crash after the rename is the same: the volume file is idempotently re-verified, not trusted.
6. **Erasures during and after.** The source may be erased while the copy streams: the target's CRC check fails (record changed under the read), the copy is retried. Erasures recorded before `AddReplica` become pending targets of the new replica, and the target's own erase pass applies them. An erase-pending replica is last in read order until then (`ErasePending`).

Repair never writes to, closes or fences the source replica and never touches open volumes. It needs no lease and no epoch: the volume is sealed, its content immutable except for erasure.

### 5.5 Refilling a disk (settled 2026-12-10)

`AddReplica` already sets a `lost` or `failed` row of the same disk back to `ok`, so a healthy disk that lost one file can be refilled. If the disk itself is bad, the planner picks another disk.

It did keep the disk's old *applied* erasure marks. A failed replica can be marked applied only because its short file never had the record, also while a repair onto the same disk is running, and the refilled copy would then keep erased data. **Changed (human-approved):** `AddReplica` makes every erasure of the volume pending again. Because a mark made just before can still arrive just after, the worker also applies the volume's whole erasure list to the new file itself, after `AddReplica`.

### 5.6 Sim

New event `DISK LOSS`: a volume file of a sealed volume vanishes from one disk (and its index files), with the node up. New step `REPAIR`: run the planner, then let ticks run. Checks: (a) at the settle, every sealed volume of a live bucket has three `ok` replicas on distinct disks whose files `scan.Verify` finds intact (extends `checkScan`: no `missing-file`, no `replica-differ`); (b) reads of acknowledged names stay correct while repair is in flight (existing oracle); (c) a repaired replica never serves an erased record after the settle (invariant 16 covers it, because `AddReplica` records the targets); (d) no repair target stays pending for a sealed, undeleted volume with a good source. Faults also on the repair path: network faults on `readfile` (existing transport faults), disk faults on the target's temporary file (existing fault FS), a node killed mid-copy.

### 5.7 Out of scope

Automatic detection and scheduling (a coordinator is post-MVP, design-notes §9); repair of open volumes; bandwidth shaping beyond the per-node concurrency limit; moving a volume off a healthy disk (rebalancing); repair after a lost *catalogue* (that is D2's later step).

### 5.8 Gates and open questions

- **Review needed before code:** the new `Repairs` interface and table (catalogue contract), the `readfile` internal verb, and 5.5 if `AddReplica` has to change. None touches lease, handover, epoch, seal, version-ordering, dedup or GC-deletion logic, nor a Permanent item (the on-disk volume format is read, never written differently; the HTTP API of clients is unchanged; the internal verb is not part of it).
- **Q1 (decided 2026-12-10):** one concurrent copy per node, no bandwidth cap, copies outside the tick.
- **Q2 (decided 2026-12-10: yes):** the planner also repairs a replica that `Verify` calls bad while the catalogue calls it `ok`: it sets it `lost` first, which stops reads from it, so only with `--apply`.

## 6. 8d admin (implemented 2026-12-10, except `restore`)

Library functions in `admin/`; the binary wiring and flags belong to milestone 9. Nothing new in the catalogue interface or the schema. What cannot be undone takes a `Confirm` callback (the command line prompts, or answers yes with `--yes`); without one it is refused.

| Command | Function | Notes |
|---|---|---|
| `disk set-state` | `SetDiskState` | reports the volumes with a good replica on the disk, and how many of them have no other. `gone` needs confirmation and the question says so |
| `node assign-id` | `AssignNodeID` | |
| `bucket delete` | `DeleteBucket` | the catalogue call behind `DELETE /b/{bucket}`; confirmation |
| `erase` | `Erase` | `DELETE /b/{bucket}/{name}` against any node, because erasure needs the shard owner's lease; confirmation. Errors never contain the name |
| (after `erase`) | `PendingErasures` | disks that have not applied every erasure; gone disks stay listed |
| `repair` | `PlanRepair` | §5, §9 |
| export lists | `ExportLists`, `ReadLists` | below |

**Export.** A full snapshot of the buckets that are not active and of the erasure list, as JSON lines: a header (`"format":"storage4-lists","version":1`, cluster ID), one line per bucket, one per locator, and a closing line with the counts, so a cut-off file is refused. No file names. Meant to be backed up apart from the catalogue (design-notes §11); how often and where is the operator's runbook.

**`restore` is not implemented.** The state `restored` exists in the schema, but no catalogue call sets it, and the node only refuses `deleted`, so a restored bucket would accept writes, against design-notes §6 ("accepts volume imports, no new writes"). There is also no volume import yet (D2). It needs a design: the catalogue call, refusing writes and new shard leases for writing while still allowing erasure (D5), and what GC does with disks that already trashed the bucket.

## 7. Open questions for the human

- **D1 (decided 2026-12-09):** `erase_stale` column goes into `0001_initial.sql` (no deployments), with a contract test.
- **D2 (decided 2026-12-09):** 8b is verify + index rebuild only. Catalogue reconstruction is a later, separately reviewed step.
- **D3 (decided 2026-12-09):** both. The shard owner pushes the `erase` verb to the three replicas, and the pull worker catches up the rest.
- **D4 (decided 2026-12-09):** an erase of a name with a version in the open volume seals that volume first. **Open issue:** a workload that erases often can cause many early seals (small volumes). The current use case should not need it. Revisit if erasures become frequent (alternative: erase in an open volume, which needs a format-crash analysis).
- **D5 (decided 2026-12-09):** `DELETE` of a name answers `410` in a deleted bucket and is allowed in a `restored` bucket.

## 8. 8b as implemented (2026-12-09)

Package `scan`, library only (flags are milestone 9). `Verify(ctx, cat, []Disk{ID, FS})` is read-only; `Rebuild(report, disks, apply)` rewrites `.idx` and `.nidx` of the replicas the report names and lists them without `apply` (dry run). Volume files and the catalogue are never written (D2).

**Contract.** The tool sees exactly the disks it is given and compares replicas only among them, with no node-to-node traffic and no node running. It reads the catalogue (`ListBuckets`, `ListDiskVolumes`) for what should exist. Replicas on disks not passed in are not examined at all (neither compared nor reported missing), so running it per host on that host's disks is clean; it then compares only replicas that share the host. Cross-node comparison therefore means giving it every disk (mounts, or one run per host and merging reports later).

**Findings.** Damage: `missing-file` (ok replica of a sealed volume, file absent), `bad-header`, `not-sealed` (catalogue says sealed, file does not end in its seal), `seal-mismatch` (length or count differs from the catalogue), `tail` (bytes after the seal), `replica-differ` (two sealed replicas differ in a record or in the seal's length, count or last seq), `read-error` (a replica file or bucket directory cannot be read; the run goes on), `bad-disk` (the disk was not examined: its identity file is missing or names another disk or cluster, or its root cannot be read). The identity check (added 2026-12-10) keeps an empty mount point from reading as a disk that lost every file. Repairable by `Rebuild`: `idx-stale`, `nidx-stale` (missing, undecodable, damaged, disagreeing with the volume, or lacking the newest record of a name). Informational: `unknown-volume`, `stray` (replica failed or lost), `erase-pending` (replicas differ only in erased records: the node's erase pass finishes it; scan does not), `unsealed-missing` (an ok replica of an open or sealing volume has no file: nothing was acknowledged there, since an ack needs every replica).

Not checked: seq gaps (a seq is never reused after a failed append, so gaps are legal); unsealed volumes' contents (recovery owns torn tails); payload bytes against their hash (the record CRC covers them; no keys needed). Seal records carry a per-replica random check value, so only the seal's content is compared.

**Sim.** Event `INDEX DAMAGE` (remove or garble a random `.idx`/`.nidx`, own random stream); at the settle `checkScan`: no damage findings, a dry-run rebuild changes nothing, a real rebuild leaves no repairable finding. Reads under damage are covered by the existing oracle.

**Closed 2026-12-10 by §3.1 for erasure (found by the sim, 2026-12-09): lost `.idx` plus a torn erase.** Erasing a record needs its offset, found through the volume's `.idx` (or a scan). A replica whose erase was torn (header CRC broken, format-v1 §7) stops a scan at that record, so if its `.idx` is also lost, a rebuilt index no longer contains the record and the erase can never complete (`record does not match locator`, retried every pass). Only repair from another replica (8c) fixes it. The sim does not combine the two faults (INDEX DAMAGE skips the `.idx` of volumes with pending erasures on that disk). Related: `scan rebuild` of an `.idx` of a replica with a torn erase head would likewise lose entries past the tear, so run `Verify` and repair first.

## 9. 8c as implemented (2026-12-10)

`place/`, catalogue `Repairs`, planner `admin.PlanRepair`, worker `node/repair.go`, verb `readfile`, report file `scan.Report.Encode` / `scan.DecodeReport` (JSON, `"format": "storage4-scan-report", "version": 1`). Library only: `cmd/store` is still empty, so there is no command to run any of it yet (milestone 9).

**Planner.** `ok` replicas on a disk in state `gone`, or reported `missing-file`, are marked `lost`. Those reported `bad-header`, `not-sealed`, `seal-mismatch`, `tail` or `read-error` are marked **`failed`, not `lost`** as §5.3 said: both stop reads, but a `failed` replica still gets erasure targets, and its file still holds records. It never marks a volume's last `ok` replicas. A replica on a node that is only down is left alone; mark the disk `gone` to replace it. A target on a disk that is not active or whose node is not live is withdrawn and replaced. `bad-disk` is not acted on (it may be an operator's wrong path; mark a dead disk `gone`). `replica-differ` is **reported, not acted on**: the finding cannot say which of the two is wrong. A report is a point in time; use fresh ones.

**Worker.** As §5.4, with: no free-space precondition (the node does not know a disk's capacity; a full disk fails the copy); a failed target is retried after `LeaseTTL`, doubling to at most an hour, with alarm `repair-failed` after three failures; temporary files of interrupted copies (`<id>.vol.repair`) are deleted at node start; old indexes are removed before the rename. After `AddReplica` the volume's erasure list is applied to the new file (§5.5). `Config.InlineRepair` runs it in the tick, for the sim only. Counters `repairs_done`, `repair_failures`, `repair_bytes`; gauge `repairs_pending`. Without a transport (single-node mode) nothing is repaired: there is one path.

**Two node changes the sim forced.** The reconcile report does not count a file as unknown if the disk is a repair target for it. The erase pass marks an erasure applied on a `failed` or `lost` replica that has no file; before, a replica replaced elsewhere kept its erasure pending forever.

**Sim.** Event `DISK LOSS` (remove a sealed replica's file, or corrupt its seal, while two others are intact) followed at once by the operator (`scan.Verify` on the live nodes' disks, then the planner), so no existing check sees a broken `ok` replica and none had to be relaxed. Operator runs also happen on their own. At the settle, every sealed volume of a live bucket with a good source on a live node must be back to three `ok` replicas; `checkScan` then verifies the files. Not covered: a repair goroutine running beside requests (unit tests only), and payload corruption found by a read rather than a scan.

**Left open.** A copy interrupted between the rename and `AddReplica` whose target is then withdrawn leaves a file the catalogue does not list (reported as `unknown-volume`); nothing deletes it, and later erasures do not reach it. Findings could later go into the catalogue instead of a file.

## 10. Target only disks a node serves (implemented 2026-12-10)

**Problem.** A node leaves out a disk whose identity file it cannot read at start. The catalogue still says `active` (state is the operator's), so the planner, and the node's placement of new volumes, can pick it. A repair target there is never worked on and never withdrawn until someone marks the disk `gone`.

**The catalogue already knows.** A heartbeat carries one `DiskBeat` per disk the node serves, and sets those disks' `LastSeen` in the same transaction and with the same time as the node's. A disk left out keeps an older value. So: **no schema or interface change.**

**Rule.** In `place.Eligible`: a disk is served if its `LastSeen` is not older than its node's `LastSeen` (`NodeInfo`, already passed in). Not served: not a candidate, for repair and for new volumes alike. The planner also withdraws a pending target on such a disk and places it elsewhere (today it checks only `active` and node live).

**Disks that fail while running.** Each tick the node probes each disk: it reads the identity file from the device (O_DIRECT on Linux, `disk.ProbeIdentity`; no write). While the probe fails, names another disk, or has not returned by the next tick, the disk is left out of the beat and `disk-excluded` is raised; it comes back by itself. Probes run outside the heartbeat, so a hung disk does not silence the node; the beat uses the previous tick's results. Writes and reads there keep failing as they do now (suspect marks, bad copies); this only stops new data being aimed at it. A disk that reads but cannot write is not caught; suspicion covers new volumes, and a repair target there fails with `repair-failed` until the operator marks the disk `readonly` or `gone`.

**A withdrawn target (decided 2026-12-10).** A repair can stop after the copy has its file name and before the catalogue lists it; if the target is then withdrawn, no erasure would ever reach that file (found by sim seed 1591). So `CancelRepairTarget` also records the disk as a `failed` replica (never read) and makes every erasure of the volume pending on it, in the same transaction; not on a `gone` disk, not over an `ok` replica. With no file there, the erase pass marks them done. While a node has a copy in flight it marks nothing done for that volume on that disk, and it reads its target again before copying.

**Not changed.** Nothing is marked `lost` on this evidence, and existing replicas are untouched: a disk left out for a moment must not start a repair. Replacing them stays the operator's `gone`.

**Read order.** Callers read the nodes before the disks: a heartbeat between the two reads then only makes disks look newer, never left behind.

**On the node itself**, which in single-node mode places without the catalogue and must not wait for a planner run:
- a disk left out takes no new volume (local flag; its host refuses `create`);
- no repair copy is written to it (an empty mount point would put it on the parent filesystem);
- the erase pass no longer counts a `failed` or `lost` replica without a file as applied there: on an unmounted disk the file is only out of sight (a hole in §9).

**Limits.** Filesystem metadata and the drive's own cache may still answer, and a filesystem without O_DIRECT is read through the page cache. Other work in the tick (erase and GC passes) still does disk I/O there and can still be held up by a hung disk. The `disk-excluded` alarm clears when every disk reads again, except for disks left out at start, which need a restart.

**Tests.** Contract `Heartbeat` (one timestamp; a left-out disk falls behind), `place`, `admin`, `node/served_test.go`, sim events `DISK UNMOUNT` / `REMOUNT` (remounted before any node start and at the settle).

**Decided 2026-12-10:** (a) include the per-tick identity read; (b) the rule applies to new volumes too.
