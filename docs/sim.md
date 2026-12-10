# Simulator (`sim/`), milestone 7 step 1

Status: **design approved 2026-11-19 (determinism contract, `DebugState`, 200 seeds); 7a implemented 2026-11-19, extended in 7b (forwarding, network faults, invariants 10-11, `docs/transport.md` §9) and 7c (replicas across nodes, end-of-run liveness check, `docs/replication.md` §13)** (see "7a as built" and "Findings" at the end). Sources: design-notes §14 (simulation invariants, build order), §15; `docs/node.md` §4, §6, §7, §11; `docs/disk.md`; `docs/catalogue.md`. No gated logic (leases, handover, epochs, seal, GC) changes in this step; the simulator only drives and checks the existing `node/`.

## 1. Purpose and non-goals

`sim/` runs N real `node.Node`s in one process on in-memory disks, an in-memory catalogue and an in-memory transport, under a seeded scheduler and a fake clock, injects faults, and checks the design-notes §14 invariants after every step. A failing seed replays and becomes a named regression test.

Non-goals: performance numbers (milestone 10), real networking (milestone 9), PostgreSQL (the contract suite keeps `catalogue/mem` honest).

## 2. Determinism: what is promised

The node uses real goroutines (committer per open volume, maintenance loop, `net/http` request goroutines). Go cannot schedule those deterministically, and rewriting the node as a pure state machine is out of proportion. Decision:

- **Steps are sequential.** The driver executes one *step* at a time (a client request, a clock advance, a fault, a restart) and waits for **quiescence** before the next: no request in flight, every node's maintenance loop blocked on the fake clock (`Fake.Waiters`), every committer idle. This did not hold: a fan-out over replicas shares the network's per-link fault queues and the order of messages, and the clock woke all nodes at once. Since 2026-12-09 the sim runs timers one at a time, calls replicas in turn (`Config.SerialReplicaCalls`) and the node walks maps in a fixed order (see "Determinism" in the step log below).
- Everything random (workload, fault choice, fault timing, crash survivors via `Mem.Crash`) comes from one seeded `math/rand/v2` PCG owned by the sim, split per component by a derived seed. Same seed ⇒ same step sequence ⇒ same observable result. Where two goroutines still race inside a step, the sim runs that step's racing parts through a seeded gate (see §5, `Gate`) rather than hoping.
- Concurrent-client scenarios (two PUTs of one name, PUT racing handover) are explicit **race steps**: the sim starts the k participants and releases them from a barrier in a seeded order; ordering beyond that is the Go scheduler's and is **not** reproducible. Such seeds are marked `racy` and the report says so; a failure there prints the seed and the step list and is replayed N times to see whether it reproduces. Plain sequential seeds must reproduce exactly, and a test checks that (same seed twice ⇒ identical trace hash).
- The trace (step list + results) is hashed into a 64-bit value printed with every failure.

## 3. Components

```
sim/
  world.go      World: clock, catalogue, nodes, disks, transport, rng; Step loop
  cluster.go    N nodes x D disks; start/stop/crash/restart a node
  faults.go     fault events (§6)
  workload.go   seeded operations and the client model (§4)
  invariants.go checks run after every step (§7)
  quiesce.go    quiescence detection
  seeds_test.go sweep over seeds; named regression tests with fixed seeds
```

Dependencies are the existing injectables: `clock.Fake`, `disk.Mem` wrapped in `disk.Faulty`, `catalogue/mem`, plus the new `transport` in-memory implementation (§5).

## 4. Client model (oracle)

The sim keeps its own model of what must be true, independent of the node: per (bucket, name) the list of **acknowledged** versions (sha256, metadata, order of acks). The model is the source for invariants 1–3. A PUT that returned an error or timed out is **unknown**: it may or may not be stored, and the model allows either (as long as ordering holds). A `201`/`200` is a promise.

Operations: PUT (new, overwrite, identical, A→B→A, conditional), GET, HEAD, bucket create/delete. Names are drawn from a small pool so names collide across shards and volumes; contents are small and derived from (seed, counter) so mismatches are diagnosable. Requests go to a **random node** (forwarding is the interesting path).

## 5. Transport and the node's multi-node seams (production code, small)

This is the part that touches `node/` and needs a new package; it is listed here so it is reviewed before it is written.

`transport/` defines the interface; two implementations, `transport/mem` (sim, tests) and an HTTP one (milestone 9, after the sim exists):

```go
type Transport interface {
    // Forward sends a client request to the shard owner and returns its answer.
    Forward(ctx context.Context, to NodeAddr, req ForwardRequest) (ForwardResponse, error)
    // Replica I/O against a remote node's disks (one verb per replica method).
    CreateReplica / Append / Seal / SealFile / ReadHead / Close ...
    // Serve registers the local handler for incoming calls.
    Serve(self NodeAddr, h Handler) (stop func())
}
```

`transport/mem` routes calls through the sim: each call is a message with a seeded delay on the fake clock, and the fault layer can drop, delay, duplicate or partition (§6). Delivery is driven by the sim's step loop, not by goroutine luck.

In `node/`: `Deps.Transport`; the `replica` seam (docs/node.md §4) gets a `remoteReplica`; routing looks up the shard owner (catalogue) and forwards when it is another node. These are separate, later sub-steps (7b onward), each with its own design note and, where gated, its own approval. The simulator is built first against the single-node `node` (with several nodes sharing nothing but the catalogue, which already exercises lease contention), then grows with the transport.

`Gate`: an optional seeded hook the sim installs in `transport/mem` and in the committer fan-out so that "which of k concurrent deliveries goes first" is decided by the sim's rng. It is a test seam in the injected transport/disks, not a package-level variable.

## 6. Fault events

Each production fault path gets a matching event (CLAUDE.md: "new fault type → sim event").

| Event | Mechanism | Exists in production code today |
|---|---|---|
| Node crash (`kill -9`) | `Mem.Crash(rng, CrashAny)` on every disk of the node, drop its goroutines' world (node object abandoned without `Stop`), later restart with `Start` | yes (restart seals, never resumes) |
| Clean stop/start | `Stop(ctx)`, `Start` | yes |
| Disk fsync error, ENOSPC, short/torn write | `disk.Faulty` injectors | yes (replica failure → seal, retry) |
| Disk becomes unreadable / lost | `Faulty` returns errors for every op; or contents wiped | partly (corrupt copy excluded, unreadable newest volume) |
| Lease expiry while owner is slow | `Clock.Advance` past TTL with the owner frozen (its maintenance loop is not run) | **lease loss with an open volume is milestone 7 work**; the event is added with that fix |
| Catalogue unavailable | wrapper over `catalogue/mem` returning `ErrUnavailable` for a window | yes (`catalogue-unavailable` alarm) |
| Catalogue failover (`Config.Failovers`, `TestFailoverSeeds`) | nothing committed is ever rolled back (forbidden); the catalogue is away for 0 to 45 s and returns with a new incarnation | yes (`docs/failover.md`) |
| Network drop, delay, duplicate, partition, one-way partition | `transport/mem` | with transport (7b) |
| Slow replica | delay on the disk or transport | with transport |
| Clock jump between nodes | per-node clock offset (`clock.Fake` per node, advanced by the sim); a node's clock never goes backwards | yes (leases use the injected clock) |

Each event is a small struct with a `Apply(w *World)` and a one-line description in the trace.

## 7. Invariants checked after every step

From design-notes §14, each as a function `func(w *World) error` in `invariants.go`, with a negative test that breaks the system on purpose and asserts the check fires (a check that cannot fail is worthless):

1. Every acked PUT is readable by name (GET via a random live node) while one replica survives, until a newer version or erase.
2. GET returns the latest acked version by (volume number, seq), never by wall clock; the sim checks the order against the catalogue's volume numbers and the record seq read from disk.
3. A PUT identical to the latest stores nothing: the answer is `200`. Amended 2026-12-03: a `201` (duplicate) is allowed only when the owner reports that it could not read the latest version (`DebugState.UncertainWrites`), and is logged in the trace.
4. At most one node holds a (bucket, shard) lease; only the holder's node has an open volume for it (checked from the catalogue and from node introspection `node.DebugState`, see below).
5. No volume has two active writers; no seq reused in a volume (scan all replicas of every volume: seqs strictly increasing, no duplicates, none reused after a failed append).
6. A restarted node never appends to a volume it had open before the restart; after the restart its leftover volumes are sealed, or (since 7c) listed in `DebugState.DeferredShards` because no replica could be reached or sealed (record the volume IDs open at crash; after restart their replicas' committed length must not grow unless sealed: they are sealed and unchanged).
7. Replicas agree up to the committed length (byte compare of replicas of each sealed volume; of open volumes up to the minimum committed length). A sealed volume with records must have every `ok` replica file; an unsealed one may list a replica whose creation never happened.
10, 11. Routing (7b): a client request is relayed at most twice and only by its entry node; a node executes an object request itself only if it holds the shard's lease or nobody does.
Liveness (7c): after faults stop and a lease TTL passes, every unsealed volume is open on its owner.
8. Deleted buckets never accept writes; GC never deletes a volume unknown to the catalogue (applies when GC exists).
9. Erased names stay erased (milestone 8).

**Introspection.** The checks need to see open volumes and held leases. `node` gets a read-only, test-oriented `DebugState() State` (open volumes with replica placement and committed lengths, held leases). It exposes IDs and counters only, never names or metadata, and is documented as unstable. Alternative if you prefer no such method on the public API: put it behind an `internal/` interface the sim satisfies via an unexported build; I recommend the method, it is also useful for the admin tooling.

## 8. Speed and CI

One run is a few hundred steps, no real sleeping, in-memory everything: target ~5 ms to 50 ms per seed. The fast loop (`make check`) runs a fixed 200 seeds; `make sim-sweep SEEDS=N START=S` runs more (not part of `make check`). A failing seed prints `SEED=… TRACE_HASH=…` and the shrunk step list if shrinking is implemented (optional, later; delta-debug on the step list).

## 9. Plan inside milestone 7

- **7a** (this doc): sim skeleton against the existing single-node `node` with N nodes sharing a catalogue: world, quiescence, oracle, invariants 1–7 as far as they apply, crash/restart, disk faults, catalogue outage, lease expiry. Negative tests per invariant. No change to production code except `DebugState`.
- **7b** `transport` + forwarding (design note, then code).
- **7c** remote replicas, all-replica fsync across nodes, placement (power of two choices), seal-on-failure across nodes. Gated review: seal/epoch.
- **7d** lease loss with an open volume, handover, shard volume-list refresh. Gated review: leases, handover, epochs. Design: `docs/handover.md` (§9 lists the sim additions).
- **7e** reconcile/GC. Gated review: GC deletion.

Each of 7b–7e extends the sim with its fault events before the production code lands.

## 10. Open questions for review

1. Is "sequential steps + explicit race steps, racy seeds flagged" an acceptable determinism contract (§2)? The alternative (a deterministic cooperative scheduler under the node) means rewriting the node's concurrency and I advise against it.
2. `DebugState()` on `node.Node` (§7) versus an internal-only seam.
3. Seeds in `make check`: 200 (target) or fewer for the 30 s budget.

Answers (2026-11-19): 1 fine, 2 yes, 3 200 seeds.

## 7a as built (2026-11-19)

- `sim/world.go` (cluster, per-node catalogue view that can be killed or put in outage, quiescence), `workload.go` (oracle, steps, faults), `invariants.go`, tests: `sim_test.go` (seed sweep, same-seed-same-trace), `negative_test.go` (every check fires on purpose).
- `node.DebugState()` added (`node/debug.go`): open volumes with replica committed lengths, IDs and counters only.
- Without a transport a node can only read its own disks, so each bucket is **homed** on one node (bucket i on node i mod N) and the client talks to that node. Several nodes still share one catalogue (lease and volume-number allocation); cross-node forwarding and reads arrive with 7b.
- Faults in 7a: node kill (`kill -9` model: the node's catalogue view and disks die first, then every disk crashes with `Mem.Crash(CrashAny)`; a crash can be armed to land mid-append), clean restart, disk errors (fsync failure that drops unsynced data, ENOSPC with a short write, read error), catalogue outage window (leases expire during it). Not yet: lease expiry with a frozen owner and handover (7d), network faults (7b), per-node clock offsets.
- Invariants as built: 1/2 (acked PUT readable; GET returns latest acked or a newer unacknowledged one), 3 (identical PUT never answers 201), 4 (open volume implies lease held by that node; nobody else holds it; with no lease held the volume must not grow), 5 (no two writers; seqs strictly increase in every replica file), 6 (after a restart no volume of the node is open or sealing, none resumed), 7 (replicas byte-equal below the committed length; sealed volume ends in the seal the catalogue recorded; sealed replicas never change afterwards). Not yet: 8, 9 (need GC, erasure).
- Speed: about 0.2 s per seed with `-race` at 150 steps; `make check` runs 200 seeds plus the reproducibility test in about 30 s. Sealed volumes are re-read every 25 steps and in the final full check; the sweep of all acknowledged names runs every 4th step and at the end. `make sim-sweep SEEDS=N START=S` runs more; `SIM_SEEDS`/`SIM_START` do the same for `go test`.
- Oracle rule (changed during 7a): a PUT that failed without an answer may surface later, even after GETs showed the older version. Observing such a content does not forget the other unknowns; only an acknowledged newer PUT does.
- 7b (2026-11-19): requests enter at a random node and are forwarded (`docs/transport.md`); `transport/mem` network faults and invariants 10-11 added (`sim/routing.go`); the sweep found two router bugs, both fixed (docs/transport.md §9).
- Reproducibility: sequential steps only so far (no race steps yet); two runs of one seed give the same trace hash (tested).

## Findings from the first sweeps (for review; no production code changed)

1. **Decided 2026-11-19: option (b), documented, not fixed.** Replicas are byte-identical up to the committed length; the seal record may differ after a retried seal (docs/node.md, design-notes §6 updated). **Replicas of a sealed volume can differ in the seal record's `check` field** (seed 6, step 45; found with seeds 1..60). Everything below the committed length is identical, so the written invariant holds, but docs/node.md ("Byte-identical replicas") and design-notes §6 say sealed replicas are byte-identical. Likely mechanism: a seal retried after a partial failure draws a new seal check for the replicas that were not yet sealed, while the already sealed ones keep theirs (`SealFile` is a no-op on a sealed file). Harmless for reads (the seal is not indexed) but it breaks the documented property and any future whole-file replica comparison or repair-by-copy. Seal logic is gated: needs a decision whether to (a) fix it (reuse the check from the first sealed replica) or (b) relax the documented property to "identical up to the committed length". The simulator asserts (b) for now and does not check the seal record bytes.
2. **Fixed 2026-11-19: disk errors map to 503** (`node/http.go`, `isDiskError`; test `TestDiskErrorsAreUnavailableNot500`). Was: **500 instead of 503 for a disk error while recovering a shard's volumes** (seed 6, step 44): `recover volume: index: volume idx rebuild: atomic write …: no space left on device` reaches `fail` as an unclassified error. A retryable disk error on the PUT path should be `503` (api.md status table); `500` is for bugs. Not gated; propose mapping `disk.ErrNoSpace`/I/O errors during recovery to `503` with an alarm, in its own change.
3. **A PUT that answered 503 during a catalogue outage became visible later** (seed 2353 of the 1000+ sweep): two GETs returned the older version, a third the 503'd one. Allowed by the ack semantics (a failed PUT may or may not take effect), recorded here because reads were not monotonic. The oracle was relaxed accordingly (above). Worth a look during 7d when lease loss and pending volumes are reworked.
- 7c follow-up (2026-12-03): placement check (`checkPlacement`, uses per-node recorded alarms) and replica-host crash mode in the kill event. 4000-seed sweep clean.
- 7d step 1 (2026-12-03, `docs/handover.md` §9, §13): per-node clock offsets (±1.5 s, each node's catalogue handle judges lease expiry by its own clock; invariant 11 judged by the executing node's clock, approved); new events: late delivery of replica traffic (`NET delay-replica`, parked requests delivered by later steps and all of them before SETTLE), catalogue cut of one node with requests still entering there (`CATCUT`), owner killed after serving a forwarded PUT whose answer was lost (`KILL-AFTER-SERVE`); race steps (`Config.Races`, `RACE PUT`: two concurrent PUTs of one name through two entry nodes; routing invariants 10/11 are not attributed for them), run by `TestRacySeeds` (a quarter of `SIM_SEEDS`, not hash-checked). Findings: zombie owner reads under clock skew (fixed by the lease-validity gate, step 4) and a 0-byte version acknowledged after a router retry that resolved to itself (fixed, `TestRetryResolvingToSelfKeepsTheBody`; see `docs/handover.md` §13). 4000 plain and 1000 racy seeds clean.
- 7d step 2 (2026-12-04): nodes can stay down (`DOWN`, `BACK`); SETTLE reads every pool name once while a node is down; invariant 13 (takeover liveness) with its two approved exceptions (`docs/handover.md` §13); late forwarded PUTs are delivered past the forward deadline. Disk faults are armed on running nodes only (a fault armed on a down node fired during its Start: open item). Findings, all fixed with node tests: replica `404` conflation (seed 95), one unsealable leftover blocking the others (seed 361), a failed takeover recovery never retried (seed 2742). 4000 plain and 1000 racy seeds clean.
- 7d step 3 (2026-12-04): invariant 14 (fenced before the new owner writes; `docs/handover.md` §13), checked every step and after every request during `CATCUT`. Findings, fixed with node tests: a close answered by the previous owner for a replica on its own disk counted as the fence (seed 3036); an owner that lost its lease with an unfenceable volume left it unsealed (racy seed 875). 4000 plain and 2×1000 racy seeds clean.
- 7e step 2 (2026-12-09, `docs/reconcile.md`): the SETTLE read trigger is gone; while a node stays down SETTLE only advances three TTLs and the nodes' own takeover sweep must have taken over its shards (invariant 13, no request touches them). The "no pool name hashes to the shard" exception is gone with it: every shard with an unsealed volume of a dead node and a usable replica on a live node must be taken over. Verified: with the sweep disabled seed 2 fails invariant 13.
- 7e step 3 (2026-12-09, `docs/reconcile.md` §6): the nodes run GC with `GCEvery` 1 min and `TrashRetention` 3 min; a `ghost` directory (no bucket of the catalogue) is planted on one disk of every node. Invariant 8, GC side (`checkGC`, every step): only buckets the catalogue records as deleted ever appear in a disk's trash, and the ghost directory is never touched (a live bucket's files vanishing is seen by the existing volume checks). Invariant 15 (`checkGCSettled`, after SETTLE plus one retention and four passes): no directory and no trash entry of a deleted bucket on any disk of a live node. Verified by mutation: GC that moves unknown or live directories, never runs, or never purges each fail a seed; `TestNegativeGCChecks` covers the checks directly.
- 7e step 4 (2026-12-09): the reconcile report runs in the nodes' GC pass; `checkGC` asserts the `unknown_volumes` gauge of every live node is 0 (an owner registers a volume before creating its replicas and nothing in the sim plants a stray file), which also checks the report's read-order argument.
- 8a (2026-12-09, `docs/tools.md` §3): the `ERASE` event (own random stream; DELETE through a random node). Oracle: after `202` the content that was readable (`dying`) may still be returned until applied, never anything older; a failed DELETE leaves the latest possibly erased (`eraseUnknown`). Invariant 16 (`checkErasedSettled`, after the settle): no erasure pending on a live node's disk, every sealed replica ends in its seal again, no live committed record of a name whose last event was an acknowledged erasure on any ok replica of a live node, and such a name reads `404`. Approved changes to older checks: replicas are compared with erasure-listed records masked, the "changed after sealing" check hashes per record and skips erasure-listed ones, and a replica with unapplied erasures is exempt from "ends in the seal the catalogue recorded" until the settle (torn erase head, format-v1 §7). Negative tests: `TestCheckFiresOnResurfacedVersion`, `TestCheckFiresOnSurvivingErasedRecord`, `TestCheckFiresOnPendingErasure`.
- **Determinism (2026-12-09).** Most seeds were not reproducible (about 60 of 80 gave different traces, already at milestone 7). Three causes, all fixed: (1) the fake clock woke every node's maintenance loop at once, so ticks of different nodes ran concurrently; `clock.Fake.AdvanceEach` now fires timers one at a time (earliest deadline, then registration order) and the sim waits for each woken loop to block again (`quiesce`), a started node waits for its loop to register, and a stopped node's pending wait is cancelled (`offsetClock.cancelPending`); (2) an owner called its three replicas in parallel, so the order of messages (and which message an injected fault hit) varied; `node.Config.SerialReplicaCalls` runs them in turn (the sim sets it except in race mode); (3) node code walked maps (shards, unreleased leases) in random order; `Node.shardList` and sorted keys fix the order. Verified: 600 seeds, two runs each, identical trace hashes; `TestSameSeedSameTrace` runs five seeds twice. **Race steps (`Races`) stay concurrent by design and are not reproducible.** Any new goroutine, map walk with side effects or wall-clock wait in node code must keep this property.
- **Determinism, two more causes (2026-12-10).** About 1% of seeds still left different disks at the end, which showed only in the final `SCAN` line (the check of 2026-12-09 compared two runs of 600 seeds before that line existed): `disk.Mem.Crash` drew from its seeded source while walking a map of files, and `checkErasedSettled` sent its GETs in map order (a GET rebuilds a missing `.nidx`). Both walk in sorted order now. Verified: 1000 seeds, four runs, identical hashes; `TestSameSeedSameTrace` runs five more seeds.
- **Repair (2026-12-10).** Event `DISK LOSS`, operator runs (scan and planner), repair passes inline in the tick (`node.Config.InlineRepair`), settle check that every volume with a good source is back to three replicas (negative test `TestCheckFiresOnMissingReplica`). See `docs/tools.md` §9.
- **Unmounted disk (2026-12-10).** Event `DISK UNMOUNT` takes the identity file of one live node's disk away until a later step, a node start or the settle (`DISK REMOUNT`); the existing checks hold across it (`docs/tools.md` §10).
- **Disk moves (2026-12-10).** Event `DISK MOVE`: two nodes stop cleanly, a disk changes hosts, both restart; the catalogue must follow. Checks that took a disk's node from its ID now ask where the disk is.
