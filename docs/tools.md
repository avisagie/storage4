# Milestone 8: erasure, scan, repair, admin (design note)

Status: **design reviewed, decisions D1-D5 made (2026-12-09).** 8a (name erasure) implemented 2026-12-09; 8b (scan verify, index rebuild) implemented 2026-12-09; 8c-8d open. Human gates (CLAUDE.md, `mvp-plan.md`): **erasure** (8a) and anything that deletes data. Sources: design-notes §11 (erasure), §9 (scan realities), `docs/format-v1.md` §7 (erase in place), `docs/volume.md` (`volume.Erase` exists), `docs/catalogue.md` (`Erasures`, `AddReplica` exist), the milestone-6 requirements in `mvp-plan.md`.

## 1. What exists

- **Format and volume layer:** `erased-file` record type, `volume.Erase(file, items)` (head first, one fsync per batch, idempotent), golden file `record-erased.bin`.
- **Catalogue:** `Erasures` (`AddErasures` under the lease, `ShardErasures`, `PendingErasures(disk)`, `MarkErasureApplied`, `ListErasures` export), `AddReplica`, `SetReplicaState`, `SetDiskState`, `ListDiskVolumes`. Contract-tested on mem, SQLite and PostgreSQL.
- **Node:** `DELETE /b/{bucket}/{name}` answers `501`; an erased name is meant to read as `404` (decided 2026-11-07). No erase RPC on the replica service. `scan/` and `admin/` are empty packages. The reconcile report (7e) already counts unknown and stray volume files; repair of *missing* replicas was left to this milestone.

## 2. Order of work

| Step | What | Gate |
|---|---|---|
| 8a | Name erasure: owner path, replica `erase` verb, erase worker, lookup rule, erase-stale | **Erasure** |
| 8b | `scan verify` / `scan rebuild` (a tool over `disk.FS` and the catalogue) | rebuild writes the catalogue: review |
| 8c | Repair: re-replicate a volume to a new disk (`AddReplica`), find missing and stale replicas | — |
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
- **`erase` and `versions` replica verbs** (`node/erase.go`). `erase` takes (seq, check) pairs; the host finds the records through its own `.idx` (or a scan for an unsealed failed replica) and calls `volume.Erase` with `SkipName` (the list carries no names; header CRC, seq, check and length are still verified). `versions` returns the not yet erased records of a name by scanning the file. A replica host that still holds the volume open (it missed the seal) closes it first: every erasure is recorded for a sealed volume, so no owner appends again.
- **Owner path.** `eraseView` (under the shard lock): uncertain shard (unknown volume) or a pending-seal volume holding the name gives `503`; an open volume holding the name is sealed first (D4). Per sealed volume the owner asks the index (`nameindex` lookup, hit or erased) and only then scans for all versions. `AddErasures`, refresh of the volume list, push to every non-lost replica, `MarkErasureApplied` for each that acknowledged.
- **Pull path.** `erasePass` (every tick, `eraseBatch` 500 per disk) applies pending targets of the node's own disks for volumes the catalogue says are sealed.
- **Read rule.** `nameindex.Lookup` returns `ErrErased` when the newest candidate is an erased record; `lookupSealed` turns it into "no such name" (404) without looking at older volumes. After an index rebuild the erased record has no name left to index, so the answer is `ErrNotFound` and an older, not yet erased version could show until the erase pass finishes (**known residual**, bounded by the pass). A fingerprint collision with another name's erased record gives the same 404 for a name that is absent in that volume (about 2^-64 per pair).
- **PUT never dedups against an erase-pending copy** (approved 2026-12-09): the lookup marks such a result `stale` and `put` treats the latest version as unreadable (the degraded path: unconditional PUT stores a new version, conditional answers 503), so a write acknowledged right after a DELETE is not erased with the copy.
- **Lenient erase for failed replicas.** Records that do not match a locator on a replica that failed are skipped (they may be unacknowledged tail records whose seq collides with the seal's on the other replicas).
- **DELETE** is routed like a PUT (a write: an owner may be allocated); `410` for a deleted bucket, `404` for an unknown bucket, `202` otherwise, also for unknown names.

**Open issues (8a).**

- Unacknowledged records of a name on a failed replica, and an unacknowledged record of a name in the current open volume (not in its name map), are not found by an erasure. They are unreachable garbage until the replica is repaired or the bucket deleted. A scrub that zeroes the unacknowledged tail of failed replicas would close this.
- D4: erasing a name that has a version in the open volume seals that volume early; frequent erasures mean many small volumes.
- A target whose volume file is gone stays pending (gauge `erase_pending`, counter `erase_failures`); a disk with more than `eraseBatch` stuck targets would starve later ones.
- The torn erase head (format-v1 §7): a replica with unapplied erasures may not scan up to its seal until the retry; the sim exempts exactly those replicas from the "ends in its seal" check (approved 2026-12-09) and checks them again at the settle.

Not changed: on-disk format, HTTP API (`DELETE` was specified), the erasure semantics in design-notes §11 ("best effort, in place").

## 4. 8b scan (no node needed)

`scan verify` reads volume files straight from the disks (`disk.FS`) and compares them with the catalogue and the index files; no keys needed for v1. It reports, per disk: structural errors (CRC, framing, seq gaps beyond erased records), replica differences (a difference only in `erased-file` records is an erasure not yet applied: finish it, do not report corruption), files the catalogue does not know (the 7e `unknown` finding, now with detail), missing files for `ok` replicas, stale index files. Read-only.

`scan rebuild` (after `store db init --cluster-id` on an empty database, design-notes §13, or per volume): dedupe volumes by ID preferring a valid seal and the highest epoch, refuse buckets on the deletion list unless restored, **re-apply the erasure list first**, insert buckets, shards, volume numbers and replica locations from the volume headers, rewrite index files. It writes the catalogue, so it needs an `--apply` flag; the default is a dry run. **Decision needed (D2):** is the first version limited to *index* rebuild and verify (no catalogue insertion), with catalogue reconstruction a later step? Recommendation: yes, split: 8b = verify + index rebuild; catalogue reconstruction after review, because it writes the source of truth.

## 5. 8c Repair

- **Re-replication:** copy a sealed volume's `.vol` from a good replica to a new active disk (not a node that already has a replica), verify the seal and the CRCs, then `AddReplica` (it records pending erasures for the new replica). Copy source: a non-stale replica. Replicas in state `failed` or `lost` and *missing* `ok` files (found by `scan verify`) are the inputs.
- **Trigger:** an `admin repair` command first (no coordinator in the MVP, design-notes §9: coordinator post-MVP). Not automatic in 8.
- **Open volumes** are never repaired (seal on failure, never repair: CLAUDE.md invariant).
- Sim event: a disk loses a volume file; repair restores three replicas; reads stay correct throughout.

## 6. 8d admin

`store admin` over the catalogue and, where files are involved, the disks: `disk set-state` (active, readonly, gone), `node assign-id`, `bucket delete` (calls the same catalogue path as `DELETE /b/{bucket}`), `erase` (name; same path as the API, with an operator confirmation prompt, `--yes`), `repair`, `restore` (bucket state `restored`, an explicit operator action, design-notes §6), export of the deletion and erasure lists (`ListErasures`). The binary wiring itself belongs to milestone 9; here the commands are library functions in `admin/` with tests, and `cmd/store` only maps flags.

## 7. Open questions for the human

- **D1 (decided 2026-12-09):** `erase_stale` column goes into `0001_initial.sql` (no deployments), with a contract test.
- **D2 (decided 2026-12-09):** 8b is verify + index rebuild only. Catalogue reconstruction is a later, separately reviewed step.
- **D3 (decided 2026-12-09):** both. The shard owner pushes the `erase` verb to the three replicas, and the pull worker catches up the rest.
- **D4 (decided 2026-12-09):** an erase of a name with a version in the open volume seals that volume first. **Open issue:** a workload that erases often can cause many early seals (small volumes). The current use case should not need it. Revisit if erasures become frequent (alternative: erase in an open volume, which needs a format-crash analysis).
- **D5 (decided 2026-12-09):** `DELETE` of a name answers `410` in a deleted bucket and is allowed in a `restored` bucket.

## 8. 8b as implemented (2026-12-09)

Package `scan`, library only (flags are milestone 9). `Verify(ctx, cat, []Disk{ID, FS})` is read-only; `Rebuild(report, disks, apply)` rewrites `.idx` and `.nidx` of the replicas the report names and lists them without `apply` (dry run). Volume files and the catalogue are never written (D2).

**Contract.** The tool sees exactly the disks it is given and compares replicas only among them, with no node-to-node traffic and no node running. It reads the catalogue (`ListBuckets`, `ListDiskVolumes`) for what should exist. A replica on a disk not passed in is reported as a missing file, not compared. Cross-node comparison therefore means giving it every disk (mounts, or one run per host and merging reports later).

**Findings.** Damage: `missing-file` (ok replica of a sealed volume, file absent), `bad-header`, `not-sealed` (catalogue says sealed, file does not end in its seal), `seal-mismatch` (length or count differs from the catalogue), `tail` (bytes after the seal), `replica-differ` (two sealed replicas differ in a record or in the seal's length, count or last seq). Repairable by `Rebuild`: `idx-stale`, `nidx-stale` (missing, undecodable, damaged, disagreeing with the volume, or lacking the newest record of a name). Informational: `unknown-volume`, `stray` (replica failed or lost), `erase-pending` (replicas differ only in erased records: the node's erase pass finishes it; scan does not), `unsealed-missing` (an ok replica of an open or sealing volume has no file: nothing was acknowledged there, since an ack needs every replica).

Not checked: seq gaps (a seq is never reused after a failed append, so gaps are legal); unsealed volumes' contents (recovery owns torn tails); payload bytes against their hash (the record CRC covers them; no keys needed). Seal records carry a per-replica random check value, so only the seal's content is compared.

**Sim.** Event `INDEX DAMAGE` (remove or garble a random `.idx`/`.nidx`, own random stream); at the settle `checkScan`: no damage findings, a dry-run rebuild changes nothing, a real rebuild leaves no repairable finding. Reads under damage are covered by the existing oracle.

**Open issue (found by the sim, 2026-12-09): lost `.idx` plus a torn erase.** Erasing a record needs its offset, found through the volume's `.idx` (or a scan). A replica whose erase was torn (header CRC broken, format-v1 §7) stops a scan at that record, so if its `.idx` is also lost, a rebuilt index no longer contains the record and the erase can never complete (`record does not match locator`, retried every pass). Only repair from another replica (8c) fixes it. The sim does not combine the two faults (INDEX DAMAGE skips the `.idx` of volumes with pending erasures on that disk). Related: `scan rebuild` of an `.idx` of a replica with a torn erase head would likewise lose entries past the tear, so run `Verify` and repair first.
