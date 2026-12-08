# Handover and lease loss (`node/`, `catalogue/`, `sim/`), milestone 7d

Status: **design approved 2026-12-03** (answers in section 12). Human gate: shard lease, handover, epoch and seal logic; the `Catalogue` contract (§7). Sources: design-notes §6, §9 ("Handover"), §16 (zombie-owner reads); `docs/replication.md` §4 (fencing), §7, §12–13; `docs/transport.md` §2 (owner rules); `docs/node.md` ("Seals that cannot complete"); `docs/sim.md`. Scope: **a shard whose owner died, lost its lease or stopped is written again by another node, quickly and without losing an acknowledged record.** Out of scope: early lease breaking on suspected death ("option 3", deferred), repair and erasure (8), reconcile/GC (7e).

## 1. Invariants touched

- **Only the lease holder opens or appends** (CLAUDE.md). Unchanged in the catalogue (`OpenVolume`, `BeginSeal`, `FinishSeal` stay lease-gated). New on the node: an owner **stops acknowledging** once its lease is no longer valid by its own clock (§5). It already could not open or seal; now it also cannot ack after the lease runs out.
- **On handover, the previous owner's open volumes are sealed (epoch bump) before the new owner writes.** This is the invariant §4 must satisfy with fast takeover. Its wording needs a decision (question Q1). Proposal: the new owner writes **after the old volume is fenced and its epoch bumped**, and **before the seal finishes**. That is safe by the fencing argument (`docs/replication.md` §4). The wording becomes: "…the previous owner's open volumes are **fenced** (epoch bumped, every reachable replica closed or sealed, at least one) before the new owner writes, and sealed afterwards."
- **Ack only after all replicas fsync.** Unchanged, and it is what makes the fence work: one fenced replica makes every later ack by the old owner impossible.
- **Latest version = highest (volume number, seq).** Unchanged. The new owner's volume gets a higher volume number from the catalogue, so every version it writes is newer than anything in the old volume, acknowledged or not.
- **Dedup against the latest only; exception when the latest is unreadable.** Unchanged. Fast takeover reaches this exception on purpose: until the old volume is indexed, a lookup that falls through to it is uncertain (`503` for reads and conditional PUTs, a counted duplicate for unconditional PUTs, `uncertain_writes`).
- **A restarted owner never resumes an open volume.** Unchanged. New case: a restarted node finds that its leftover volume's shard is leased by another node. It leaves the volume to that holder (§6).

Test layers: L1/component (`node/` cluster tests on `transport/mem`), contract (§7 only), **L3 for everything else** (§9).

## 2. Today (end of 7c)

- Rule 1: the lease holder owns the shard.
- Rule 2: while the shard has an unsealed volume, the node in that volume's ID owns it.
  - A dead owner therefore makes the shard `503` (`errOwnerUnreachable`) until it comes back.
  - Test: `TestDeadOwnerWithOpenVolumeIsUnavailableUntilItReturns`.
- Rule 3: a shard with neither a lease nor an unsealed volume goes to the allocation policy (PUT) or stays on the local node (read).
- `recoverLeftoversLocked` already seals every unsealed volume of the shard under the caller's lease, whoever wrote it.
  - Replicas are found through `diskHost`; the seal is at the minimum over the replicas that answer.
  - Unreachable replicas are marked `failed` when another replica sealed.
  - If none answers, recovery is deferred and retried by tick.
  - So a takeover is mostly a routing change plus making this path fast.
- Lease loss on the owner (`dropLeaseLocked`) abandons the open volume. It is noticed only when a renewal fails (tick, or `acquireLocked` on the next request). Between the lease expiring and that moment, the owner keeps acknowledging and keeps answering reads as owner.

## 3. Takeover trigger: rule 2 for dead owners

Rule 2 becomes: while the shard has an unsealed volume, the node in its ID owns the shard **if that node is live** (`LiveNodes`, i.e. heartbeat within `NodeTTL`). If it is not live and nobody holds the lease, the shard is **free**:

- **PUT and GET both go to rule 3** (the allocation policy) and are not cached.
  - GET is included because otherwise a shard that only receives reads would keep its unindexed volume forever and answer `503` forever.
  - Today a free shard's GET stays local and takes no lease. A free shard *with an unsealed volume* is the one case where a read takes the lease (`leaseOnly`): the read then triggers recovery.
- The chosen node takes the lease with `AcquireShard`, which succeeds only after the old lease expired, so it waits at most `LeaseTTL` after the owner's last renewal.
  - It then fences (§4) and recovers the dead owner's volumes.
- A **live** owner without the lease keeps the shard, as today: it is retrying a deferred recovery or about to take the lease again.
- A live owner whose lease another node now holds is covered by rule 1 (the holder wins).

Without fast takeover (§4), the first request after takeover waits for the full seal: a scan of each replica, up to the open-volume size cap (1 GiB).

## 4. Fast takeover: write before the old volume is indexed (option 2)

Taking the lease on a shard with unsealed volumes of **another** node runs in two phases.

**Phase A, under the lease and the shard lock (cheap, no scan):**

1. `BeginSeal(lease, vol)` bumps the epoch and marks the volume `sealing`. A stale lease fails here, as today.
2. **Fence.** Send `close` to every replica: the existing verb, or the local hosted registry for a replica on this node.
   - A closed replica refuses every later `append` (`409`: unknown to its host).
   - The old owner cannot re-create it, because `create` on an existing file fails (`volume.Create` → `disk.ErrExist`).
   - A host restart forgets it as well. So the fence is durable.
   - Success means at least one replica confirmed. Unreachable replicas are left alone, as in recovery: they can take old-owner bytes that can never be acknowledged.
3. The volume stays in `sh.unknown` (lookups that reach it are uncertain), and recovery is queued for phase B.
4. The request goes on: open a new volume (higher volume number) and write.

If no replica confirms the fence, phase A fails: the request answers `503` and the shard is deferred (`deferRecovery`). The shard writes nothing until a replica is fenced.

**Phase B, from tick (and in `Stop`), not under a request:** the existing `recoverVolume` for each queued volume.
- No catalogue change is needed: `BeginSeal` is repeatable (each call bumps again) and accepts a volume in `sealing`. Phase B's own `BeginSeal` just bumps once more.
- It seals at the minimum length over the replicas that answer, builds the indexes, `FinishSeal`s, and refreshes. The volume leaves `unknown`, and lookups of its names are certain again.
- Phase B runs **outside** the shard lock. Otherwise `writable()` would wait for the scan and the gain would be lost.
  - It copies the lease and calls `recoverVolume`. Every catalogue call there is lease-gated, so if the lease is lost mid-scan, `FinishSeal` fails with `ErrLeaseLost` and the next holder repeats phase B.
  - It then takes the lock only to refresh.
  - At most one phase B per volume runs at a time (a per-node set).

Ordering argument:
- Every acknowledged record of the old volume is on all its replicas (all-replica ack), so it is on every replica phase B seals and lies within the minimum.
- After the fence, the old owner can complete no ack, because every append needs every replica and at least one refuses.
- Records written by the old owner after the fence on unfenced replicas were never acknowledged. They are cut off by the minimum, or the replica is marked `failed`.
- Every record of the new owner has a higher volume number, so ordering by (volume number, seq) is never wrong, whatever phase B later finds.

The cost, accepted when option 2 was chosen:
- Until phase B finishes, reads of names that are not in the new volume answer `503`.
- An unconditional PUT of such a name stores a duplicate (counted in `uncertain_writes`).
- A conditional PUT answers `503`.

Phase B takes seconds per GiB.

**Not done:** reading the old volume's names before it is indexed (a new owner could ask the replicas, `docs/replication.md` §12 "later optimisation").

## 5. The old owner: no ack, no owner reads after the lease runs out

- The node keeps an atomic `leaseUntil` per shard: the local clock value taken **before** the successful `AcquireShard`/`RenewShard` call, plus `LeaseTTL − margin`.
- **Ack gate.** The committer checks `now < leaseUntil` after the replicas fsynced and before acknowledging a batch.
  - Past it, the batch fails (`503`, an indeterminate outcome for the client: the bytes may be on all replicas) and the volume is abandoned (`dropLeaseLocked`).
  - Abandoning a volume this way does not seal it. The next lease holder does, through §3/§4 or the node itself after reacquiring.
- **Owner reads.** `holdsLease` (the routing fast path that serves reads and dedup from the in-memory name map) requires `now < leaseUntil`. Past it, the shard re-resolves through the catalogue like any non-holder.
- **Margin.** Proposed: `LeaseTTL/3` (Q2). Renewal runs every `LeaseTTL/3`, so the gate closes after two missed renewals. The catalogue judges expiry with the acquiring node's clock, so the margin also covers clock-rate differences between nodes.
  - Safety does not depend on it: a zombie owner that is still running cannot ack once fenced.
  - It bounds only **zombie reads**: stale answers from a paused or partitioned old owner after another node wrote a newer version (design-notes §16 open item, closed by this). Clocks running at very different rates can still produce a stale read; documented, not prevented.
- **Fenced append.** The old owner hits a refused append (`409`) and takes the seal-on-failure path: `BeginSeal` → `ErrLeaseLost` → abandon. It does not retry, does not loop, and does not open a new volume. The request answers `503`; the forwarder's retry re-resolves to the new owner.

## 6. Restart, stop and refresh

- **Restart with a taken shard.** `recoverAll` acquires the lease of each shard with a leftover. If another node holds it (`ErrLeaseHeld`), that holder recovers the volume (§4).
  - The restarted node skips the shard; it no longer fails `Start` there.
  - It does not defer the shard either: it is no longer its owner.
- **Clean `Stop` (option 4), revised 2026-12-06 (§12 item 8): hand over first, drain after.**
  - `Stop` sets the node *leaving*, then seals and releases the shards one by one, and only then closes the gate and drains in-flight requests. One slow upload no longer holds up anyone's handover.
  - A write to a handed-over shard is relayed to the next owner (client request, buffered body) or answers `421` + `X-Storage4-Leaving` (peer request). A request arriving while its shard is being handed over waits on the shard's lock.
  - A leaving node takes no lease, opens no volume, is not chosen for new shards, and its replica service refuses new replicas; peers that see the header avoid it for `LeaseTTL`.
  - After the gate: a forwarded request answers `421` (not `503`); once `Stop` has finished, a forward is refused (`transport.ErrRefused`) and the forwarder re-resolves.
- **Volume-list refresh.** A leased shard refreshes its cached volume list from tick every `LeaseTTL`.
  - Today it reads the list only at lease acquisition, so replica states set by others (a host marking `lost`, later `erase_stale`, milestone 8) were never seen.
  - Non-holders keep refreshing on every lookup (7c).

## 7. Node-level lease liveness and a shorter TTL (option 1) — separate gate

- **Proposal.** `Heartbeat` extends the expiry of every unexpired shard lease held by the beating node instance, in the same transaction as the beat, by `LeaseTTL`.
  - Per-shard `RenewShard` stays: as the fallback, and to notice `ErrLeaseLost`.
  - Default `LeaseTTL` drops from 30 s to **10 s** and `NodeTTL` to match; the heartbeat runs every `LeaseTTL/3`.
  - Catalogue writes per node stay at one beat per period, instead of one renewal per leased shard.
  - Owner death costs about `NodeTTL` (≈ 10 s) of `503`s for its shards, then phase A.
- **Contract change.**
  - `Heartbeat` needs the TTL (a `NodeBeat` field or an `Options` value).
  - New contract test `HeartbeatRenewsLeases`, in mem and sqlcat.
  - No schema change: the lease rows already hold the holder node and expiry.
- **Risk.** One slow heartbeat (GC pause, catalogue hiccup) drops all of a node's shards at once instead of one at a time. With the §4 fence that costs availability only, not safety.
- **Ask.** Done last in 7d, only if approved (Q3). Without it, everything else stands with the current 30 s TTL.

## 8. What this does not change

- Lease generation and fencing tokens.
- `OpenVolume`, `BeginSeal`/`FinishSeal`.
- Replica verbs: `close` already exists.
- Placement and the on-disk format.
- The HTTP API: the `503` and `421` cases already exist. `docs/api.md` needs no change; the `503`-during-handover sentence in design-notes §9 stands.

## 9. Simulator (written first, step 1)

- **Delayed delivery** in `transport/mem`.
  - `Inject` gains `Delay`: a request or its response is parked and released later, by a sim step, in a seeded order.
  - The node sees a timeout or a late answer, which covers the slow-replica row of `docs/replication.md` §9.
  - Determinism: parked messages are released only by sim steps, never by wall time.
- **Per-node clock offsets.**
  - Each sim node gets an offset view of the shared `clock.Fake`.
  - `mem.Catalogue` gains a per-handle clock (`c.WithClock(clk)`, same state), so lease expiry is judged by the caller's clock, as with `sqlcat` in production.
  - Offsets are seeded and bounded (below the margin, plus a rare event above it, which only checks that safety holds).
- **Kill between receive and answer.** An `OnDeliver` hook kills the owner after it served a forwarded PUT and before the response is delivered. The oracle records the write as unknown.
- **Race steps** for overlapping first writes (two nodes allocating one new shard) and a PUT racing a takeover. They are marked `racy` (`docs/sim.md`).
- **Frozen owner.** A node stops ticking (its maintain loop is parked) while its requests still run, so its lease expires without it noticing. This is the zombie case §5 has to cover.
- **New checks:**
  - **No ack outside the lease**: the node counts acks attempted past `leaseUntil` in `DebugState`; it must stay zero for acked writes. Invariant 12.
  - **Takeover liveness**: at SETTLE, dead nodes may stay dead. Every shard the workload touched afterwards has no unsealed volume of a dead node (`checkSettled` extended). Invariant 13.
  - Invariants 1–11 are unchanged. In particular, "unleased volumes do not grow" now also covers a fenced volume of a frozen owner.
- Every fix found by the sim gets a targeted test that fails without it, as in 7c.

## 10. Order of work

1. Sim infrastructure: delay, per-node clocks, the per-handle catalogue clock, the kill-between event, race steps, and the frozen-owner event. No node change; the takeover-liveness check lands with step 2.
2. Synchronous takeover: the rule 2 change (§3), `recoverAll` skipping taken shards (§6). `TestDeadOwnerWithOpenVolumeIsUnavailableUntilItReturns` is replaced by `TestDeadOwnerShardIsTakenOver`, because its premise changes by design.
3. Fast takeover, phases A and B (§4).
4. Lease-validity ack gate and owner reads (§5).
5. Clean-`Stop` `421` and the volume-list refresh (§6).
6. Option 1 (§7), if approved.

Each step: tests in the same change, `make check`, a 4000-seed sweep, an `mvp-plan.md` update, and a commit.

## 11. Open questions for you

- **Q1. Invariant wording.**
  - Agree that "sealed before the new owner writes" becomes "fenced (epoch bumped, at least one replica closed or sealed) before the new owner writes, sealed afterwards" (§1, §4)?
  - This is the CLAUDE.md handover invariant, so it is your call.
- **Q2. Margin** for the ack gate and owner reads: `LeaseTTL/3` (two missed renewals)? Smaller gives more availability during a catalogue hiccup; larger gives fewer zombie reads.
- **Q3. Option 1** (§7): go ahead in 7d, with `LeaseTTL` = 10 s and `NodeTTL` = 10 s? Or keep 30 s / per-shard renewal and revisit after the milestone-10 load numbers?
- **Q4. Fence by `close` or by `seal`.**
  - `close` is cheap and needs no committed length.
  - `seal` of one replica would also leave it immutable on disk, but needs a length, which phase A does not have without a scan.
  - Recommendation: `close` in phase A, `seal` in phase B.
- **Q5. Reads trigger takeover** (§3): a GET to a free shard with a dead owner's unsealed volume takes the lease. The alternative is a background sweep, which needs a new catalogue query ("unsealed volumes of dead nodes"). Recommendation: request-triggered now; the sweep goes with 7e reconcile.

## 12. Review answers (2026-12-03)

1. **Invariant wording: approved.** The CLAUDE.md handover invariant now reads "fenced (epoch bumped, at least one replica closed or sealed) before the new owner writes, sealed afterwards".
2. **Margin `LeaseTTL/3`: approved.** Reads stay with the owner while a shard has an open volume: read-your-writes (a GET after a `201` must see the new version, and only the owner's name map knows where it is), and dedup needs the same map. The margin therefore bounds zombie reads as well as acks.
3. **Option 1: approved** in 7d, with `LeaseTTL` = `NodeTTL` = 10 s. Even clusters of hundreds of nodes do not load the catalogue with one heartbeat per node per period.
4. **Fence by `close` in phase A, seal in phase B: approved.**
5. **Request-triggered takeover, reads included: approved.** A background sweep comes with 7e reconcile.
6. **Late forwarded requests (raised during step 1): option (a), approved.** A forwarded client request that the network delivers late could otherwise land after a newer acknowledged write and make an old version the latest again. Forwarded requests carry a deadline (the forwarder's clock plus the forward timeout); the owner refuses an expired one. Skew makes the bound approximate; the deadline is checked against the owner's clock with the clock-offset bound of §5 in mind. Until it is built, the simulator delays only internal replica traffic.
7. **Invariant 11 judged by the executing node's clock: approved.** With clock offsets, nodes disagree near a lease expiry (lease expiry is judged by the caller's clock, `docs/catalogue.md` rule 2). The simulator now asks "who holds the lease as the node that executed the request sees it"; with zero offsets this is the old check. Found by seed 110: a fully sealed shard whose lease had expired by the clocks of both the holder and the reader, but not by the simulator's base clock.

8. **Hand over first, drain after (2026-12-06, approved).** A clean `Stop` used to drain every in-flight request before it sealed and released anything, so one slow upload held up the handover of every shard and new writes to a leased shard failed until then. Now (§6 revised): `Stop` first sets the node to *leaving*, then hands over its shards one by one (`handOverLocked`: mark the shard handed over, seal the open volume, release the lease), and only then closes the gate and drains.
   - Leaving: a node acquires no new lease and opens no volume, and it is not chosen for a new shard (by itself, or by peers that were told).
   - A write that reaches a handed-over shard is not failed. From a client it is relayed to the next owner with its already-buffered body (one hop; multipart bodies are rebuilt from metadata and file). Forwarded by a peer, it answers `421` with `X-Storage4-Leaving`, and the peer re-resolves, avoids the leaving node for a while, and retries.
   - The shard's own lock is the wait: a request arriving while its shard is being handed over blocks until the lease is released, then finds the next owner. The only cost is a little latency, never a `503` and never a retry herd.
   - The safety argument is unchanged: the volume is sealed before the lease is released, so no other node writes the shard before the old volume is sealed (a stronger condition than the fence of §4). Only the order inside `Stop` changes.
   - **Principle (repeated by the human, 2026-12-06): write availability is important.** Where a design choice trades a brief delay for a failed write, take the delay; where a retry herd is possible, spread or avoid it.

## 13. As built

**Step 1 (partial) and step 4, 2026-12-03.**
- `transport/mem`: `Delay(from, to, prefix)` parks the next matching request; the sender sees a timeout at once, `DeliverParked(i)` hands it to the peer later and discards the answer. Parked requests survive `Heal`.
- `catalogue/mem`: `WithClock(clk)` returns a handle on the same data that judges time by `clk`, as each production node's catalogue client does.
- `sim/`: each node runs on an offset view of the shared virtual clock (up to ±1.5 s, drawn per process start from its own random stream, so the workload is unchanged) and talks to the catalogue through a handle on its own clock. Invariant 11 is judged per node (§12 item 7). A per-node catalogue cut flag exists; the event that uses it comes with the rest of step 1.
- Step 4, lease validity (§5): `shard.leaseUntil` = clock reading before the last successful acquire/renew + `LeaseTTL − LeaseTTL/3`. `holdsLease` requires it; owner reads (`lookupExcluding`) past it renew first, drop the lease if the catalogue says it is lost, and answer `503` if the catalogue cannot be reached; the committer does not acknowledge a batch past it (`errLeaseExpired`, counter `lease_expired_acks`), and the PUT then seals at the acked length (cutting the batch off) or leaves the volume pending. Tests: `TestExpiredLeaseIsNotAcknowledged` (fsync outlasting the lease during a catalogue cut), `TestExpiredLeaseDoesNotServeOwnerReads`; both fail without the gate. Clock offsets in the simulator made the gap reachable (2000 seeds clean with the gate).

**Step 1 (rest), 2026-12-03.** Simulator events as listed in `docs/sim.md` (end): `NET delay-replica`, `CATCUT`, `KILL-AFTER-SERVE`, race steps (`TestRacySeeds`). Not added as separate invariants: "no ack outside the lease" (12) is enforced by the gate and its node tests, and checked from outside by the oracle and invariant 11; "takeover liveness" (13) lands with step 2. Findings:
- **Race steps found a real 7b bug:** a PUT relayed for a new shard got `421` because the receiver itself had just taken the lease for a racing request; the retry resolved to the receiver, whose local handler read the already consumed request body and stored and acknowledged a 0-byte version. Fixed: the local handler gets the buffered body (`routeObject`). Test `TestRetryResolvingToSelfKeepsTheBody` (fails without the fix).
- **Related:** `readBody` takes an early end of stream for the end of the body, so a body shorter than its `Content-Length` (a client gone mid-upload) was stored and answered `201`. Now `400` on both the owner and the relay path. Test `TestTruncatedBodyIsRefused` (fails without the check).

**Step 2 and the forward deadline, 2026-12-04.**
- Takeover (§3): rule 2 keeps a shard with the owner of its newest unsealed volume only while that node is live; otherwise the shard is free. A node serving it (reads included) whose cached volume list names unsealed volumes of a non-live node takes the lease and recovers them under it (`takeOverOrphansLocked` → `acquireLocked` → `recoverLeftoversLocked`). Synchronous for now; fast takeover (phase A/B) is step 3. Test `TestDeadOwnerShardIsTakenOver` replaces the 7c test "dead owner with an open volume is unavailable until it returns".
- Restart (§6, revised with approval): `recoverAll` does not fail Start on `ErrLeaseHeld`, and does not skip the shard either: it defers it until no unsealed volume of this node is left there, whoever seals it. If the holder lets the lease go without recovering, the restarted node recovers the volume itself. Test `TestRestartLeavesTakenShardToItsHolder`.
- A recovery that fails after a fresh acquire defers the shard: the lease stays held, so the next acquire returns early and nothing else would retry it (sim seed 2742). Test `TestFailedTakeoverRecoveryIsRetriedByTick`.
- Recovery tries every leftover of a shard and returns the first error: one volume that cannot be sealed now no longer keeps sealable ones behind it unsealed (sim seed 361). Test `TestOneUnsealableLeftoverDoesNotBlockTheOthers`.
- Forward deadline (§12 item 6): a relayed request carries `X-Storage4-Deadline` (Unix ms on the forwarder's clock + `ForwardTimeout`, default 30 s); the receiver answers `503` past it (counter `forward_expired`). Approximate under clock skew; it bounds late delivery, it is not a safety mechanism. Test `TestLateForwardedRequestIsRefused`.
- 7c bug found on the way (sim seed 95): the replica service answered `404` for "name not in this volume", "disk not served here" and "volume file missing" alike, so a disk its host had left out at start-up (read error) made an acknowledged name read as `404`, and recovery could mark a merely unavailable replica `lost`. Statuses are now distinct (`docs/replication.md` §3): `404` name absent (lookup only), `410` volume file missing (the only answer that marks a replica `lost`), `503` disk not served, `400` unknown verb. Test `TestReplicaAnswersKeepAbsentApartFromUnavailable`.
- Simulator: invariant 13 (takeover liveness at SETTLE): no unsealed volume of a down node in a shard the pool touched, with two approved exceptions (2026-12-04): its usable replicas are all on the down node and its live owner lists the shard as deferred; or it has no usable replica on any live node (degraded placement put every replica on the dead owner's own disks; seed 801). Nodes can stay down (`DOWN`/`BACK`); SETTLE reads every pool name once when a node is down so its shards are served. 4000 plain and 1000 racy seeds clean.
- Open item: a disk fault armed while a node is down fires during its next Start (a disk left out at start-up, the only usable replica of a volume on it). The simulator arms disk faults on running nodes only until the settle check can tell that case apart.

**Step 3, fast takeover, 2026-12-04.**
- Phase A (`shard.fenceForeignLocked` → `Node.fenceVolume`): when the lease is taken, every unsealed volume of another node is fenced: `BeginSeal`, then `close` to every replica (a hosted one on this node directly). Success needs one confirmation from a replica **not on the previous owner's own disks**: the owner writes those directly, not through its replica service, so its "closed" answer stops nothing (sim seed 3036: a zombie owner whose replicas were all on its own disks after degraded placement). Fenced volumes wait in `shard.fenced`; the shard keeps its lease while any is left (`idleLocked`). Counter `volumes_fenced`. This node's own leftovers are still recovered synchronously (no other writer exists).
- No write before the fence: `writable` retries the fence before opening a volume and answers `503` while one is missing, also when the lease is already held from an earlier, failed attempt. Test `TestNoWriteBeforeFence` (fails without the check: the second PUT wrote).
- Phase B (`Node.finishTakeovers`, from tick, outside the shard lock): `recoverVolume` under a copy of the lease, then a refresh under the lock if the lease is unchanged. Until then, lookups that reach the old volume are uncertain (`503`). Test `TestDeadOwnerShardIsTakenOver` now checks the write before phase B, the `503` read, then `200` after phase B (the §4 cost, approved; the test's earlier immediate `200` came from synchronous recovery).
- Deviation from §4: phase B does not run in `Stop`. A stopping holder releases the lease; the next holder fences again (cheap, idempotent) and runs phase B. Clean-Stop handover is step 5.
- An owner that loses its lease with an open volume defers the shard: if nobody can fence the volume (every replica on its disks), it recovers the volume itself once it can take the lease, or waits while the holder does (sim seed 875). Test `TestOwnDiskCloseIsNoFence` covers both the fence rule and this recovery.
- Simulator: invariant 14, "fenced before the new owner writes": in one shard, no two volumes of different nodes may both have every replica open for appends (owner process has it open; every replica on another node open in its host's replica service, `DebugState.Hosted`). Checked every step and after every request during a catalogue cut, where zombie owners exist (the overlap ends when the cut does). Negative test `TestFenceCheckFires`; with the fence disabled in the node, seed 3 fails with invariant 14. 4000 plain and 2×1000 racy seeds clean.
- Open, recorded in `docs/design-notes.md` (open threads): write availability when the previous owner's volume cannot be fenced (two open volumes; not adopted).

**Step 5, clean-`Stop` handover and volume-list refresh, 2026-12-05.**
- From the moment `Stop` begins, a forwarded object request answers `421` (`enter`); replica traffic still gets `503` (replica unavailable). The internal handler now stays registered until the leases are released and `Goodbye` is said, so requests arriving meanwhile are misdirected instead of lost. Test `TestStoppingNodeMisdirectsForwardedRequests`.
- After `Stop` the node is not serving: the in-memory transport answers `transport.ErrRefused` (wraps `ErrNetwork`; the request certainly did not arrive, as a refused connection), and the forwarder treats it like `421`: drops the cached route and re-resolves once (`docs/transport.md` §3 already allowed a retry on connect failure). A deploy-style stop therefore costs no `503` to a client whose node cached the stopped owner. A partition stays a plain `ErrNetwork` (outcome unknown, `503`). Test `TestCleanStopHandsOverWithout503` (fails without the re-resolve).
- Remaining window: between the start of `Stop` and the lease release (drain and seal), the re-resolve still finds the stopping node as holder, so the second `421` answers `503` + `Retry-After`, as designed (one re-resolve, no loop).
- Phase B in `Stop` (closes the step 3 deviation): `Stop` runs `finishTakeovers` before sealing and releasing, so fenced foreign volumes are left sealed and readable, not uncertain until the next holder fences again. Best effort; what fails stays for the next holder. Test `TestStopFinishesPendingTakeover`.
- Volume-list refresh: a leased shard re-reads its volume list from tick when the last read is `LeaseTTL` old (`shard.refreshedAt`), so replica states recorded by others reach the holder. Test `TestLeasedShardRefreshesVolumeList`.
- 4000 plain and 2×1000 racy seeds clean. No simulator change: the sim's kills go through `Stop` with the catalogue cut, and clean stops were already covered.

**Step 5, second part: hand over first, drain after, 2026-12-06 (§12 item 8).**
- `Stop` order: `leaving` → `handOverLocked` per shard (mark handed over, seal, release; a shard with fenced volumes keeps its lease for phase B) → gate (`stopping`) → drain → the rest as before. Shards are handed over one after another, not in parallel (the sim's plain seeds stay deterministic); a request for a shard whose turn has not come keeps being served.
- Requests: `errHandedOver` from `leaseOnly`/`writable`/`acquireLocked`. A client PUT is relayed with its buffered body (`relayHandedOver`; a multipart body is rebuilt under the memory budget); a peer's request gets `421` + `transport.LeavingHeader`; the forwarder marks the peer in `leaverSet` for `LeaseTTL`, and the allocation policy and replica placement skip marked peers (and the leaving node itself). Replica traffic of a leaving node carries the header too, so owners stop placing new replicas on it.
- Found by the tests on the way (write availability, same principle):
  - New volumes placed a replica on the leaving node, whose service refused it; the three attempts went to its three disks. Fixed by the placement filter above (`TestSlowUploadDoesNotHoldUpHandover` fails without it).
  - With several writers on one shard, an open volume with a failed replica host stayed the shard's open volume until the request that saw the failure got the shard lock; the others used up their attempts on `errVolumeClosed` (spinning). Now such a request queues on the lock by calling `sealOpen` (a no-op if the other request got there first) and the pass costs no attempt (`maxPasses` 12, three attempts of its own). 65 of 200 runs of `TestWritesDuringCleanStopNeverFail` fail without it.
- Tests: `TestSlowUploadDoesNotHoldUpHandover` (a slow multipart upload holds the drain; three writes through other nodes succeed meanwhile; the upload is relayed with its metadata), `TestWritesDuringCleanStopNeverFail` (four writers through another node while the owner stops: no `503`; 300 runs under `-race` clean).
- Racy seed 46 (invariant 4: open volumes of one shard on two nodes, at a `CATCUT` step end; about 1 in 10-75 runs, also before step 5) was a node bug, fixed 2026-12-06 (approved): `sealVolumeLocked` answered `ErrLeaseLost` from `BeginSeal` with `unleasedLocked()` only, so a node whose pending seal was retried after it lost the lease kept a newer open volume it had opened meanwhile, unleased and never cleaned up (the fence kept it from acknowledging anything). It now calls `dropLeaseLocked()`, as every other lease-loss path does. Test `TestLostLeaseOnPendingSealAbandonsTheOpenVolume` (fails without the fix); seed 46 ran 0 failures in 400 runs with it.

**Step 6, heartbeat renews leases, 2026-12-06 (approved §12 item 3).**
- `Catalogue` contract: `NodeBeat.LeaseTTL` (additive field). With `LeaseTTL > 0`, `Heartbeat` extends every unexpired shard lease held by the node to `now + LeaseTTL` in the same transaction: never shortening one, never reviving an expired one, nothing when the beat is refused (`ErrNodeIDInUse`). Negative is `ErrInvalidArgument`. Contract test `HeartbeatRenewsLeases` (mem, SQLite, PostgreSQL). No schema change; the SQL is one `UPDATE shards ... WHERE lease_node = ?`, served by a partial index `shards_by_lease_node` (added to `0001_initial.sql` on 2026-12-08 with the human's approval, since no deployment exists yet; the schema snapshots list columns only and are unchanged).
- Defaults: `node.Config.LeaseTTL` 10 s, `catalogue.Options.NodeTTL` 10 s (mem and sqlcat). The sim now runs at 10 s too (4000 plain and 2×1000 racy seeds clean at 30 s and at 10 s).
- Node: the heartbeat runs first in `tick`; after a successful beat each shard whose lease was still valid by the node's clock when the call started takes that time as its renewal time (`renewedLocked(t0)`), so the per-shard `RenewShard` stays the fallback (zero calls while beats work: `TestHeartbeatKeepsLeasesAlive`). A lease already out locally is left to the shard's own renewal path. Not applied when the beat shows a changed incarnation.
- A heartbeat that renews every lease would keep a lease the node forgot (release failed, bucket deleted, lost lease) alive for ever. Every lease the node forgets is therefore remembered (`unreleased`) and `tick` releases it until the catalogue answers (a release of a lease that is not current succeeds as a no-op). `TestForgottenLeaseIsReleasedNotRenewedForever` (fails without the retry).
- Test helpers followed the new default: `rig.ticks` advances `LeaseTTL/3` (it was a fixed 10 s, one period at 30 s); the config-defaults test expects 10 s.
- The risk named in §7 stands: a stalled heartbeat now lets all of a node's leases run out together (availability only; the fence still holds). The ack gate and owner-read gate use the node's own validity, which a beat extends only while it succeeds.

