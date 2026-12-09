# Milestone 8: erasure, scan, repair, admin (design note)

Status: **design reviewed, decisions D1-D5 made (2026-12-09).** Implementation in progress, 8a first. Human gates (CLAUDE.md, `mvp-plan.md`): **erasure** (8a) and anything that deletes data. Sources: design-notes §11 (erasure), §9 (scan realities), `docs/format-v1.md` §7 (erase in place), `docs/volume.md` (`volume.Erase` exists), `docs/catalogue.md` (`Erasures`, `AddReplica` exist), the milestone-6 requirements in `mvp-plan.md`.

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
