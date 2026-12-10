# Remote replicas and cross-node placement (`node/`, `transport/`), milestone 7c

Status: **design approved 2026-12-02** (answers in section 12). Human gate: seal and epoch logic, replica fencing, placement. Sources: design-notes §6, §9; `docs/node.md` §4, §6, §7 and "Seals that cannot complete"; `docs/transport.md`; `docs/volume.md`; `docs/nameindex.md`; `docs/sim.md`. Scope: **a volume's three replicas live on disks of different nodes**; the owner writes and reads them over the internal transport. Out of scope (7d): lease loss, handover, taking over a shard that has an open volume of a dead owner. Out of scope (8): repair, erasure.

## 1. Invariants touched

- **Ack only after all replicas fsync; never on quorum.** Unchanged, now across nodes. This is also what makes fencing work (§4).
- **One writer per open volume; replicas reject stale epochs.** The replica service rejects appends to a replica that is sealed, closed or unknown to it (§4).
- **A restarted owner never resumes an open volume; on replica failure seal, don't repair.** Unchanged. New: a **restarted replica host** does not resume either (§4).
- **Only the lease holder opens or appends.** The replica service accepts replica verbs only from nodes the catalogue lists as live, with the internal token; the lease check stays at the owner and in the catalogue (`OpenVolume`, `BeginSeal`, `FinishSeal` are lease-gated).
- **A seq is never reused in a volume.** Unchanged: the owner's writer logic decides seqs; a failed replica kills the volume.
- Every read verifies the record header (magic, header CRC, seq, check, **name**) against the locator. The replica verifies; the owner **verifies again** on what it receives (§6).
- Index files stay caches, never trusted without the header check.
- No names, metadata or keys in alarms and metrics.

Test layers: L1 (replica service on in-memory disks, fault FS), contract (no catalogue change), **L3 for everything across nodes** (§9).

## 2. The replica seam, made concrete

`docs/node.md` §4 sketched `replica`. It becomes the one interface the committer, sealer and reader use; there are two implementations.

```go
type replica interface {
    ID() catalogue.DiskID                                   // the disk this replica is on
    Append(ctx, entries []volume.Entry) ([]volume.Locator, error) // durable on return
    Seal(ctx, epoch uint32, committed int64) (format.Seal, error) // idempotent; builds .idx/.nidx
    Lookup(ctx, name string) (volume.Locator, bool, error)  // sealed volumes: via .nidx, name verified
    ReadHead(ctx, loc volume.Locator, name string) (*head, error) // record header + payload stream
    Close() error                                           // forget the handle; does not seal
}
```

- `localReplica` wraps today's `volume.Writer` / `nameindex.Store` on a local disk (behaviour unchanged).
- `remoteReplica` calls the replica service of the node that hosts the disk, through `transport.Forward` on internal paths (§3). No transport interface change: the verbs are HTTP-shaped requests on the internal handler, like forwarded client requests.
- The owner holds one `replica` per disk of an open volume; sealed volumes are read through whichever replicas the catalogue lists as `ok`.

## 3. Replica service (every node, internal handler only)

Paths under `/internal/replica/…` on the internal listener, authenticated by the internal token like forwarding. A node serves them for **its own disks only** (`byID`); a disk it does not serve (unknown, non-local, or left out at start-up) is `503`. Statuses are kept apart (2026-12-04): `404` only means "name not in this volume" (lookup), `410` means the volume file does not exist on the disk, `400` an unknown verb or bad request. All requests carry the volume ID and the disk ID; bodies are binary, small framing defined next to the code.

| Verb | Meaning | Server action |
|---|---|---|
| `create` | open a new replica | `volume.Create` with the header the owner built and the owner's check-generator seeds; register an in-memory writer in the **open-replica registry** keyed by (disk, volume) |
| `append` | batch of entries, with the base length it must start at | refused unless the replica is open and exactly at the base length (duplicate/replay guard); `Writer.Append(entries)`; returns locators and committed length; fsync before answering |
| `seal` | mode `live` or `file`, at `(epoch, committed)` | `live`: a healthy writer exactly at `committed` seals itself; otherwise (or mode `file`) `volume.SealFile(path, committed, epoch, check)`; then build `.idx` and `.nidx` from the file; idempotent |
| `close` | drop the writer | the owner abandons or closes the volume (best effort) |
| `lookup` | sealed volume, by name | `Store.Lookup(bucket, volume, name)`; returns the locator or "not found"; the server has verified the name in the record |
| `versions` | list a name's not yet erased records | scan of the replica file; answer (seq, check) pairs (milestone 8a, `docs/tools.md` §3) |
| `erase` | apply erasure-list entries | body (seq, check) pairs; sealed (or failed) replicas only; the host closes a still-open hosted replica first; `X-S4-Lenient: 1` for a failed replica; idempotent |
| `readhead` | read a record or a part of one | streams the volume file's bytes at the locator (offset, length) through a small buffer, uninterpreted; the owner verifies them (§6) |
| `stat` | committed length and sealed flag | for recovery decisions |
| `readfile` | a piece of a sealed volume file, for repair | `X-S4-Offset`, `X-S4-Length` (at most 4 MiB); read only; refused (`409`) unless the catalogue says the volume is sealed; a short answer is the end of the file (added 2026-12-10, human-approved; `docs/tools.md` §5) |

- **Indexes are built by each replica from its own sealed file**, not shipped by the owner. Today the owner hands the in-memory name map to every local disk's store at seal (`d.store.Write(..., builder)`); remote replicas cannot use that. A scan of a ≤1 GiB volume at seal costs one sequential read. The owner keeps using its in-memory map for local replicas as now (fast path), so single-node behaviour and speed do not change.
- **Open-replica registry** is in memory only. After a restart of the hosting node it is empty: `append` for an unknown open replica answers `409`, the owner treats the replica as failed and seals (§5). `seal` and `stat` work on files regardless of the registry (recovery).
- A replica host never decides anything: no seal on its own, no repair, no catalogue writes (except through the owner/recovery paths that exist today).

## 4. Fencing and why all-replica ack is enough (gate)

Claim: **a stale or zombie owner can never get an acknowledgement for a write that the new owner then fails to see.**

Argument. An acknowledgement requires an fsync on **all three** replicas (invariant). Take a new owner (after lease loss/handover, 7d; or this node after restart) that finishes a seal as follows: `BeginSeal` bumps the catalogue epoch; then `seal` is issued to the replicas; the committed length used is the length of the longest prefix **every reachable replica holds** (minimum over replies), with at least one replica answering. Every acknowledged record is on all three replicas, so it is on every replica that answers, so it lies within that minimum. Records beyond the minimum were never acknowledged and are cut off (`SealFile` truncates). A sealed replica rejects every later `append` (`409`). So once the new owner has sealed even **one** replica, the old owner cannot complete an all-replica append any more and cannot acknowledge; a replica the new owner could not reach may still accept the old owner's bytes, but those can never be acknowledged and are dropped when that replica is sealed or marked failed later.

What the replica service enforces: `append` only on an open replica registered by `create` in this process and not sealed; a sealed file answers `409`. This needs no epoch value on `append` and no new persistent state. (Considered and rejected for now: carrying the lease generation on every `append` and remembering the highest seen per shard in each replica service. It would also fence a zombie that had not yet been sealed against, but it adds state and a persistence question; all-replica ack already makes it unnecessary. Reopen if single-replica acks ever appear.)

Corollary: this relies on the owner using its **own acked length**, not replica-reported lengths, as the committed length when it seals its own open volume (§5), and on recovery using the minimum over reachable replicas (§7).

## 5. Write path

1. `openNewLocked`: choose three disks (§8), `OpenVolume` in the catalogue (lease-gated), then `create` on each replica **in parallel**; if any create fails, mark that disk suspect and choose again (as today for local disks); if none can be completed, `503`.
2. Committer: as today, but `Append` goes to the three `replica`s in parallel. A remote call that does not answer within **`ReplicaTimeout`** (default 10 s) fails; the timeout is enforced by the HTTP transport (milestone 9), not by a timer in the node (§13, step 4). A failed call counts as a replica failure.
3. Any failure (error, timeout, `409`, short reply, replicas disagree on locators) kills the volume as today: the batch is not acked, the volume is sealed and the request retries on a new volume (up to three attempts).
4. `ov.final`, the length the owner seals at, is the **owner's acked length**: the committed length after the last batch that was acknowledged. Today it is the minimum of the writers' lengths; with remote replicas the owner cannot read a failed or silent replica's length, and does not need to: everything acked is on all replicas, and everything beyond was never acked.
5. Seal: `BeginSeal` → `seal(epoch, acked)` on every replica in parallel → replicas that answered build indexes locally → `FinishSeal`. A replica that fails is a dud (marked `failed` in the catalogue) **only after at least one other replica sealed** (existing rule). Pending seals, retry from `tick` and `Stop`, `errNoReplicaSealed`: unchanged; the retry now issues `seal` to remote replicas again, and the replica service treats `seal` on an already sealed file as a no-op that fsyncs (idempotent, as `SealFile` is).
6. Seal-record differences between replicas after a retried seal remain as decided (identical up to the committed length).

## 6. Read path

- **Open volume** (owner's in-memory map): `readhead` on a replica, local first, else any `ok` replica; on error or corrupt header try the next (existing fallback and exclusions per (replica, volume)).
- **Sealed volume**: the owner walks the volumes newest first as today. For each, `lookup` on an `ok` replica (local first, then others by lowest load, then by order); `not found` from one replica is authoritative for that volume (replicas are identical up to the committed length), an error tries the next replica; if none answers, the volume is *unreadable* and the lookup is *uncertain* (existing rule: `503`, never an older version).
- **Streaming and verification** (streams since 2026-12-10; before, the whole record travelled in one piece and was held on both nodes). The owner's first `readhead` fetches the first `RemoteReadChunk` bytes (default 64 KiB): header, region A and, for a small file, everything. The rest of a longer record is one more request, made only when the payload is read (never for `HEAD` or a dedup comparison), and streamed. If it fails before anything was sent to the client, the next replica is tried; later, the response is aborted as for a local read. Only the chunk is charged to the memory budget. A slow client now keeps the request open on the serving node as well. The owner **re-verifies** the header (magic, header CRC, seq, check, name against its locator) with the same decoder as for local reads, and checks the payload CRC on the stream exactly as the local path does (the last chunk is held back until the CRC is verified, the abort-on-failure behaviour from milestone 6). A byte-flipping network or a lying replica service can therefore not return wrong data; at worst it causes a retry on another replica and an alarm.
- **Owner vs receiving node.** Unchanged from 7b: GET goes to the owner and is streamed back. (Possible later optimisation, not in 7c: a receiving node reads sealed volumes of a shard with no lease directly from replicas.)

## 7. Recovery and takeover

- **Start** (existing `recoverAll`): the node seals the volumes **it owns** (node part of the volume ID equals its own ID) that are `open` or `sealing` in the catalogue, now by `stat` + `seal` on the remote replicas too: committed length = the minimum over replicas that answer (at least one must), `BeginSeal`, `seal` everywhere reachable, indexes, `FinishSeal`; unreachable replicas become duds (`failed`) only if another replica sealed. If no replica answers, or none can be sealed, the shard is deferred and retried from `tick`; `Start` does not fail (§13). It no longer iterates "volumes on my disks" (`ListDiskVolumes`), which would include other nodes' replicas; owned volumes are found by listing the shard volumes of the buckets (or `ListDiskVolumes` filtered by owner node part).
- A node that merely **hosts** replicas of other nodes' volumes does nothing at start: its registry is empty, so those owners' next `append` fails and they seal.
- **Takeover of a shard by another node while its owner is alive or dead** (an open volume exists, the lease is free or expired): this is **7d**. In 7c the 7b routing rule 2 is relaxed only to: *a shard whose volumes are all sealed may be owned by any node* (a new owner needs no data on its own disks any more). A shard whose newest volume is still `open`/`sealing` stays with the node that owns that volume (rule 2 as now, `503` while that node is down) until 7d.

## 8. Placement across nodes (gate)

Replaces `placement()` (open-volume count order over local disks).

- **Failure domain = node.** Pick three disks on **three different nodes** when at least three live nodes have eligible disks.
- **Eligible disk:** catalogue state `active`, node live and reporting the disk in its heartbeat (`docs/tools.md` §10), not suspect (existing `suspectUntil`), and `used/capacity` below the cutoff (default 85%, `Config.PlaceCutoff`); disks that never reported capacity are eligible with fill 0.
- **Power of two choices per replica:** sample two eligible disks on nodes not yet chosen, take the lower fill ratio, tie-break on fewer open volumes, then on a rendezvous hash for determinism. Inputs are the heartbeat figures (`Disks()`), seconds-stale. Owner locality is not special: the owner's own disks are candidates like any other (design-notes §9).
- **Fewer than three nodes with eligible disks (decision for you).** Options: (a) `503`, strict; (b) fall back to several disks on one node, in this order of preference: 3 nodes, then 2 nodes with one hosting two, then 1 node with three disks, with an alarm `degraded-placement`. Single-node deployments and today's behaviour need (b). I recommend (b) with the alarm, plus `Config.MinReplicaNodes` (default 1) so an operator can demand more.
- **Fill ratio vs owner load** stay separate measures (docs/transport.md §8): placement uses disk fill; owner choice uses `OwnedVolumes`.

## 9. Simulator (written first)

The sim already has N nodes with 4 disks each, forwarding and network faults. Changes: placement now spans nodes, so a PUT touches remote replicas. New events and checks:

| Event | Effect | Exposes |
|---|---|---|
| Replica host killed during an append | `append` to it fails/hangs; its disk crashes | volume sealed at the acked length, retry on a new volume, no ack without the third fsync |
| Partition owner→one replica host | `append`/`seal` to it fail | seal with a dud, volume sealed and readable from the others |
| Dropped response on `append` | replica wrote, owner saw an error | volume killed, replica holds extra bytes beyond the acked length; seal truncates them |
| Dropped response on `seal` | replica sealed, owner retries | idempotent `seal`, `FinishSeal` once |
| Replica host restarted | registry empty | next `append` is `409`, owner seals and moves on |
| Slow replica (timeout) | delayed answer past `ReplicaTimeout` | failure path, no hang (needs delay support: parked delivery, planned for 7d; a drop is the 7c stand-in) |
| Owner killed between replica appends | some replicas have the batch, none was acked | restart seals at the minimum; unacked bytes cut |

New/extended checks: replicas of every volume are on distinct nodes whenever three nodes had eligible disks at open time (placement); "acked record on all three replicas" is the existing committed-prefix byte comparison, now across nodes; an acked PUT is readable after any single node or replica host loss while the others live (invariant 1 with failures injected).

## 10. Code shape and order of work

1. `replica` interface; `localReplica` extracted from today's code with **no behaviour change**; all existing tests green (including the sim).
2. Replica service (`node/replicasvc.go`) and `remoteReplica` (`node/replicaclient.go`) on `transport/mem`, verbs in §3, L1 tests on in-memory and fault disks (restart empties the registry; sealed replica rejects append; idempotent seal; lookup/readhead verify names).
3. Placement (`node/place.go`), replacing `placement()`; tests including the fallback rules and fill-ratio balance.
4. Wire the committer, sealer, reader and recovery to `replica`; remove the local-only assumptions (`byID` lookups, `localDisk` in `found`).
5. Sim events and checks above, **with negative tests** (e.g. an append accepted by a sealed replica must trip the checks).
6. Docs: node.md §4, §6, §7 and design-notes §9 updated; api.md untouched.

## 11. Open questions for you

1. **Fencing argument (§4):** is "all-replica ack + sealed replicas reject appends" enough, without carrying the lease generation on `append`? This is the core safety claim of 7c.
2. **Placement fallback (§8):** (a) strict `503` or (b) degrade to fewer nodes with an alarm. Recommend (b); default `MinReplicaNodes = 1`.
3. **Indexes built by each replica from its file (§3)**, rather than shipped by the owner. One extra sequential read per sealed volume per remote replica; simpler and keeps indexes pure caches. OK?
4. **Seal at the owner's acked length (§5.4)** instead of the minimum of writer-reported lengths.
5. **Rule 2 relaxed only for fully sealed shards (§7).** Takeover of open volumes waits for 7d.
6. **`ReplicaTimeout` 10 s** on the injected clock; a timed-out replica fails the volume.
7. `PlaceCutoff` 85% default (design-notes says ~85–90%).

## 12. Review answers (2026-12-02)

1. Fencing by all-replica ack plus sealed replicas rejecting appends, without the lease generation on `append`: **approved**.
2. Placement with fewer than three eligible nodes: **fallback** (3 nodes, then 2, then 1, alarm `degraded-placement`; `Config.MinReplicaNodes`, default 1). **Changed 2026-12-10 (human): the default is 3**; setups with fewer nodes set 1 explicitly.
3. Indexes built by each replica from its own sealed file: approved. Clarified in review: a record is readable from any replica as soon as it is acknowledged, before the volume is sealed; while a volume is open the owner finds records through its in-memory name map and reads them with `readhead`. Replica indexes are only for sealed volumes.
4. Seal at the owner's acked length: approved. Raised in review: an acknowledged tail that later disappears from one replica (disk failure, lying firmware). `seal` on that replica fails with `ErrShortReplica` and it becomes a dud while the others seal; after sealing, damage is caught by the header and payload CRCs on read, which fall back to another replica (existing exclusions), and by scrub (milestone 8). Only losing the tail on all three replicas loses acknowledged data.
5. Rule 2 relaxed only for fully sealed shards: approved.
6. `ReplicaTimeout` 10 s: approved.
7. Placement cutoff 85%: approved, **configurable** (`Config.PlaceCutoff`).

**Later optimisation (decided 2026-12-02: not in 7c).** Replicas could keep an in-memory name map per open replica, filled from the names that every `append` already carries. It would let a replica write `.nidx` at seal without scanning the file, and let a new owner (7d) look names up in a dead owner's open volume before it is sealed. Caveats recorded for when it is picked up: a replica's map may hold unacknowledged records (clamp to a committed length given by the caller, or an ack watermark sent with each `append`); a restarted replica host loses its maps, so the scan path stays; hosted-replica map memory has no direct cap and needs a gauge. 7c keeps the simpler design: scan on seal.

## 13. As built

**Step 1 (2026-12-02).** `replica` interface (`node/replica.go`) with `localReplica`; committer, sealer, open-volume reader, `DebugState` and suspect marking go through it; exclusions and `found` are keyed by disk ID. No behaviour change.

**Step 2 (2026-12-02).** Replica service (`node/replicasvc.go`), client (`node/replicaclient.go`), wire encodings (`node/replicawire.go`), tests (`node/replica_test.go`). Differences from §3, for review:

- `create` carries the two seeds of the record-check generator, so every replica of a volume draws the same checks (byte-identical replicas, one locator for all).
- `append` carries the **base length** (the committed length the batch must start at). A duplicated or replayed batch does not start there and is refused, so a replica never holds a batch twice (test with a duplicating network).
- `seal` has two modes: `live` (the host's writer is healthy and exactly at the owner's length: it seals itself, so the seal check comes from the shared generator) and `file` (`SealFile` with a check the owner gives). A host that lost its writer falls back to `file`. Either way the host then builds `.idx` and `.nidx` from its own file.
- `close` verb added: the owner tells the host to drop its writer when it abandons or closes a volume (best effort).
- `readhead` returns the record's **raw bytes**; the host does not interpret them. The owner verifies header, seq, check, name and (while streaming) the payload CRC with the same code as a local read, by viewing the bytes as a one-record file. §3 said the host verifies too; one verification at the owner is the one that matters and avoids doing it twice.
- Open items: (a) a remote read holds the whole record (up to 100 MiB) in memory on the owner, outside the request memory budget; to be bounded (budget reservation or streaming) before milestone 9's HTTP transport. (b) No `ReplicaTimeout` yet: calls use a background context; the timeout comes with the committer wiring (step 4). (c) Remote disks that failed are remembered as suspect (`suspectDisks`); placement (step 3) uses it.

**Step 3 (2026-12-02; moved to package `place/` as `Eligible` and `Choose` on 2026-12-10).** `node/place.go`: `eligibleDisks` (active, node live, not suspect, fill below `PlaceCutoff`; a disk that never reported capacity counts as empty) and `placeReplicas` (per replica: prefer nodes not chosen yet, two random samples, lower fill ratio, then fewer open volumes, then a rendezvous hash of volume and disk; fall back to another disk of a chosen node only when no unused node has an eligible disk; fail below three disks or below `MinReplicaNodes` nodes; report `degraded` when fewer than three nodes are used). Pure and independent of candidate order. `Config.MinReplicaNodes` (1..3, default 1; 3 since 2026-12-10), `Config.PlaceCutoff` (default 0.85). `placementSuspect` combines a local disk's own state with the owner's list of remote disks that failed. Not wired yet: `openNewLocked` still uses the local-only `placement()`; step 4 switches it, creates remote replicas and raises `degraded-placement`.

**Step 4 (2026-12-02): wiring.** For review; items marked (gate) touch seal or recovery logic.

- `openNewLocked` places with `place()` (step 3 rules; single-node mode without a transport uses this node's disks) and creates local or remote replicas with the shared check seeds; a failed create marks the disk suspect (local or remote list) and the PUT retries as before. `degraded-placement` (Warning) is raised when a volume spans fewer than three nodes, cleared by the next full placement.
- The owner seals at its **acked length** (`openVolume.acked`, updated only after a batch succeeded on all replicas), not at the replicas' minimum (§5.4).
- `lookupSealed` asks local replicas first, then remote ones (`lookup` + `readhead`, verified by the owner); "not found" from any replica is authoritative.
- Rule 2 applies only while the shard has an unsealed volume; a fully sealed shard is free like a new one (§7).
- **Recovery (gate).** `recoverVolume` works on local and remote replicas: committed length = minimum over replicas that answer. A replica that answers `410` (no such volume file) is `lost`; one that cannot be reached is not lost. If another replica sealed, an unreachable or unsealable one is marked `failed` (the existing dud rule, extended to "could not be reached"): it must not stay `ok` unsealed, or a reader could rebuild its index from a file with unacknowledged records beyond the committed length (found by the simulator, seed 1). If no replica answers, the volume stays unsealed (`errReplicasUnreachable`, 503) and is never recorded as empty.
- **Deferred recovery (gate).** `Start` no longer fails when the replicas of one of its leftover volumes are unreachable: the volume is never resumed, the shard is remembered (`DebugState.DeferredShards`) and `tick` retries the recovery until it succeeds. Start still fails when replicas are readable but none can be sealed (`errNoReplicaSealed`, milestone 6 rule).
- `recoverAll` finds the node's own unsealed volumes by listing every shard of every bucket (an owned volume may have no replica on the node's own disks). Start-time only; open item: a catalogue query "unsealed volumes of node X" would make it cheap (interface change, gate).
- **Fixes found by the simulator once replicas spanned nodes:** (1) a node serving a shard it does not hold (a fully sealed shard, or a read without a lease) re-reads the shard's volume list on every lookup; it was cached since its first use and missed volumes sealed later (acknowledged write read as 404; seed 1). (2) The route cache never stores "myself": after giving a lease up, a cached "me" made a node serve the shard from stale state while another held it (seed 1920; latent since 7b). A node holding the lease answers "me" from its own state without a catalogue read.
- **Deviation: `ReplicaTimeout` is not in the node.** A timer per replica call on the injected clock would leave abandoned waiters on the fake clock and break the simulator's quiescence; and the in-memory transport cannot hang. The timeout belongs to the HTTP transport (milestone 9, real clock in `cmd/`), which must fail a call after `ReplicaTimeout` (default 10 s); the node treats that error as a replica failure like any other.
- Simulator: replicas now span nodes, so network faults and kills hit replica traffic. Invariant 6 allows an unsealed volume after a restart only if the node lists its shard as deferred; invariant 7 requires replica files only for sealed volumes (an unsealed volume may list a replica whose creation never happened on an unreachable host). Not added: a check that replicas are on distinct nodes when three nodes were eligible (needs the placement inputs recorded per volume), and the dedicated replica events of §9 beyond what kills, partitions and dropped/duplicated messages already cover. `make check` now takes about 40 s (sim 200 seeds with `-race`), over the ~30 s target.

**Follow-up (2026-12-03, human decisions).**
- A leftover volume that is readable but cannot be sealed at `Start` (`errNoReplicaSealed`) no longer fails `Start`: it is deferred like an unreachable one (never resumed, never recorded empty, alarm raised, lease released, retried from `tick`). Test `TestUnsealableLeftoverDefersInsteadOfFailingStart`.
- Lookups treat an unsealed volume this node has no name map for (a deferred leftover; a failed create) as **uncertain** when it could hold something newer than what was found: `503` for reads, never an older version. The same test fails with a stale 404 without this rule.
- `retryDeferred` also retries leftover recovery for shards this node **holds**, and a create whose recovery fails defers its shard. Without it a failed create under the lease kept the shard degraded until the lease moved (sim seed 5). Tests: `TestFailedCreateIsRecoveredByTickUnderTheLease` (fails without the fix), `TestRegressionSeed5StuckFailedCreate`. `recoverLeftoversLocked` skips the shard's pending volumes (they are retried from their acked length by `retryPendingLocked`).
- Invariant 3 amended (design-notes §14): an identical PUT may store a duplicate when the owner could not read the latest version. The node counts these (`uncertain_writes`, `DebugState.UncertainWrites`); the simulator allows the duplicate only when the owner reports it, and logs it in the trace. This is also what the 7d write-availability plan (write before the old volume is indexed) relies on.
- Simulator: end-of-run liveness check (`checkSettled`): after the network, catalogue and disks are healthy again and a lease TTL passes, every unsealed volume must be open on its owner.
- Not done: skipping volumes known to be empty (creation failed before any append) in lookups, which would remove the 503 window after a failed create (optional, gated: version ordering).
- Done 2026-12-03 (human request): lookups skip unsealed volumes known to be empty: a volume whose creation failed in this process before any append was sent cannot hold a record on any replica. Kept in memory (`knownEmpty`), dropped when the volume is seen sealed; after a restart such a volume is unknown again and makes lookups uncertain until recovered. Test `TestKnownEmptyFailedCreateDoesNotBlockReads` (fails with 503 without the skip).
- Approved 2026-12-03 (human): the gated `recoverAll` change (find owned unsealed volumes by listing every shard of every bucket; a catalogue query to make it cheap stays an open item).
- Approved 2026-12-03 (human): all gated items of step 4 (unreachable replica marked failed when another sealed; deferred recovery; `ReplicaTimeout` in the HTTP transport). 7c is reviewed.

**7c open items closed (2026-12-03).**
- `Catalogue.ListNodeUnsealedVolumes(node)` (interface change approved by the human; mem and SQL implementations, contract test `NodeUnsealed`): `recoverAll` finds the node's own open or sealing volumes directly instead of listing every shard.
- Remote reads reserve the record's length from the request memory budget before fetching it and give it back on release (idempotent) or on failure; a full budget answers `503` (busy), not "unreadable". Test `TestRemoteReadUsesTheMemoryBudget`.
- Simulator: placement check (a volume spans three nodes unless its owner raised `degraded-placement`; each sim node records its alarms), with a negative test; crash event mode 2 (a replica host crashes mid-append while it only hosts other owners' writes) next to mode 1 (owner crashes mid-append).

