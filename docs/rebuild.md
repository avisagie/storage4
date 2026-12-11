# Rebuilding the catalogue from the disks

Status: **proposal, 2026-12-11, not implemented.** It touches version ordering, ID spaces and erasure, so it needs approval (CLAUDE.md). Decisions to make are in §6.

## 1. Today

There is no way to do it. `scan` reads volumes but never writes the catalogue (D2, `docs/tools.md` §7).

design-notes §13 describes `store db init --cluster-id` followed by `store scan rebuild`. Only the first half exists, and **running it alone is dangerous**: nodes started on that empty catalogue number new volumes from 1 again, below or equal to the old ones, so the order of versions is broken for good.

## 2. What the disks know

| Catalogue content | On the disks? | Where, or what is lost |
|---|---|---|
| Cluster ID | yes | disk identity file, volume headers |
| Disks | yes | identity file |
| Buckets with data, shard count, cipher | yes | volume headers |
| Volumes: ID, bucket, shard, volume number | yes | volume headers |
| Replica locations | yes | which disk holds the file |
| Sealed or open, committed length, record count, epoch | yes | seal record |
| Which replicas are good | derived | compare the copies (§4) |
| Erasures applied on at least one copy | yes | erased records keep their seq and check |
| Erasures no copy has applied | **no** | only the exported lists (`admin export-lists`) |
| **Bucket deletions** | **no** | only the exported lists; a `.trash` entry for 24 h |
| Node names and IDs | **no** | IDs appear inside volume IDs, but not whose they were |
| Buckets that never got a write | no | nothing is lost with them |
| Disk states (read-only, gone), pending repairs | no | the operator sets them again; `admin repair` plans anew |
| Leases | no | not wanted |

Names, content, metadata and the order of versions are all recoverable. The gap that matters is **deletion**: without a list, a deleted bucket comes back from any disk that had not purged it.

## 3. Shape of the tool

Disks are spread over hosts, so two steps, the same for one host or many:

1. On each host: `store scan inventory --out HOST.jsonl DIR...`. Reads identity files, volume headers and records. Needs no catalogue and writes nothing to the disks.
2. Once: `store db rebuild --cluster-name X --lists FILE HOST.jsonl...`. A dry run that reports what it would create and what is doubtful; `--apply` creates the schema **and** fills it **in one transaction**, on an empty database only.

There is then never an initialised but empty catalogue that a node could start on. All nodes are stopped throughout.

## 4. Rules

**Never hand out a number again.** Disks may be missing, and the newest volume may be on exactly those. So do not continue from the highest number seen, but jump well past it: each shard's next volume number is highest + 1,000,000, and the same for the node-local part of volume IDs and for node IDs (smaller gap, they are 16 bits). Gaps are harmless: only the order matters. This is what makes a rebuild with disks missing safe for ordering. It does not make it complete: data only on missing disks is not there.

**Replicas of one volume.**
- Some are sealed: the highest seal epoch wins. Copies that match it are `ok`; shorter, longer or damaged ones are `failed`.
- None is sealed: import the volume as `sealing`. The nodes' normal recovery seals it. No second seal path in the tool.
- Headers that disagree on bucket, shard or number: report, import neither.
- Two volumes with one (bucket, shard, number): stop and report.

**Erasures.** The list is the union of the exported list and every record that is erased on any copy. It is recorded as pending for every copy, so nodes finish what was not applied.

**Deletions.** A bucket on the exported list, or found in a `.trash` entry, is created as `deleted`. `--lists` is required; leaving it out needs an explicit flag that says deleted data may come back.

**Out of scope.** Adding a disk that turns up after the rebuild (its volumes are reported as unknown and kept, as today); encrypted volumes, which also need the keys.

## 5. Tests

- L1: the inventory of damaged, torn and half-erased volumes.
- Contract: the bulk import, on all three catalogues.
- L3: a sim event that throws the catalogue away, rebuilds from the disks and carries on, with the existing invariants (above all: acknowledged data readable, latest version unchanged, erased content stays erased). This is the real proof, with a variant that loses one or two disks at the same time.

## 6. To decide

1. **Record bucket deletions on the disks?** A small marker per deleted bucket on each disk, written by the GC pass and never removed. A rebuild then needs the exported lists only for erasures no node had applied and for deletions made while no disk's node was running. Recommended. It adds to the disk layout, not to the volume format.
2. **Record the node on its disks?** A file with name and ID, rewritten when a node takes the disk. The rebuild then restores the same names and IDs, and the nodes' normal recovery finds their open volumes. Recommended. Without it the operator supplies them (nodes log `name=… id=…` at start), or the takeover sweep has to change to find volumes of nodes that no longer exist.
3. **Jump past the numbers rather than demand every disk?** Recommended: a rebuild is likely to happen on a bad day.

Both markers only help for what is written after they exist, so they are worth adding early, before there are deployments with disks that lack them.
