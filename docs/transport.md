# Transport and forwarding (`transport/`, `node/`), milestone 7b

Status: **design, review answered 2026-11-19** (see "Review answers" at the end). Sources: design-notes §9 (write and read path), §15; `docs/api.md` §1, §6; `docs/node.md` §2, §4, §7; `docs/sim.md`. Scope of 7b: **any node accepts any request and forwards it to the shard owner.** Replica I/O between nodes (remote replicas, placement across nodes) is 7c; handover and lease loss are 7d. Nothing in 7b changes lease, epoch, seal, dedup, version-ordering or GC logic; it adds a routing step in front of the handlers that already exist.

## 1. Invariants touched

- Only the lease holder appends (unchanged): a forwarded request is executed by the owner's existing handler, under its existing lease checks. The router never writes.
- Latest version = highest (volume number, seq), decided on the owner only. A non-owner never answers a lookup from its own state.
- Dedup against the latest version only: unchanged, runs on the owner.
- Internal locators never leave the cluster and never reach the client (api.md §1). Forwarding carries the client's request and the owner's answer, nothing else.
- Metadata is body-only and never logged. The forwarder copies the request body byte for byte and logs nothing but the target node ID.
- No `time.Now`/`Sleep`, no global state: the transport is injected (`Deps.Transport`).

Test layers: L1 for the router with a fake transport and fake catalogue; **L3 for everything with more than one node** (sim grows network faults, §6).

## 2. Who is the owner (7b rule)

Ownership is the lease, not a hash. For a request on (bucket, shard), the receiving node resolves the **target** in this order:

1. **Lease holder.** `ShardOwner(bucket, shard)` returns a live, unexpired lease: target = that node (self or remote).
2. **No lease, shard has volumes: the node that wrote them.** (Since 7c this rule applies only while the shard has an unsealed volume; a fully sealed shard is treated like a new one, because its replicas are readable from any node. `docs/replication.md` §7.) Until 7c (remote replicas) a node can only read volumes on its own disks, so a shard with volumes can only be served by the node whose disks hold them, which is the node part of the newest volume's ID. Target = that node if it is live (`LiveNodes`); otherwise `503` + `Retry-After` (its data is unreachable until it returns). 7c lifts this rule.
3. **No lease, no volumes: the allocation decision.** The receiver does **not** simply take the shard. It runs the owner-allocation policy (`chooseOwner`, below) and forwards to the node it picks, which may be itself. This is the one place where ownership of a new shard is decided, so placement stays under the cluster's control and is independent of how well clients spread their requests: a client that always talks to one node (or balances badly) does not make that node own everything. The chosen node acquires the lease on its first write, as today. If two receivers decide at the same moment and pick different nodes, the lease decides: the loser gets `ErrLeaseHeld`, re-resolves with rule 1 and forwards to the holder.

   **`chooseOwner`** is a small injected policy (an interface, so the sim and later tiers can replace it), called only here and only for shards with no lease and no volumes. 7b default: among live nodes that are eligible (at least three placeable disks, compat level ok), **power of two choices**: sample two with a seeded/injected random source, take the one with the lower load; load = leased shards plus open volumes as last reported by heartbeat (`Disks()` / `LiveNodes()`; seconds-stale is fine), tie-break on a rendezvous hash of (bucket, shard, node ID) so equal loads give a deterministic answer. Inputs are the same heartbeat data placement uses (design-notes §9). Optional later: tier-aware eligibility. The choice is made once per shard; afterwards the lease and then the volumes keep the shard where it is (rule 1, rule 2), until handover (7d).

Rendezvous hashing as the *only* rule (design-notes §9 step 2) is not used: ownership of a new shard is decided by `chooseOwner` (load-aware, rule 3). Choosing a new owner for a shard that already has volumes (takeover) belongs with handover (7d), where moving ownership is possible at all.

The resolution is cached per shard for a short TTL (bounded by the lease TTL/3, injected clock) and dropped on any `421` or transport error. A stale cache costs one extra hop through the `421` path, never a wrong answer, because the owner re-checks (§3).

## 3. Protocol

Forwarded requests are the client's request, relayed:

- `Transport.Forward(ctx, to NodeID, req *Request) (*Response, error)` where `Request` carries method, path, the headers the API defines (conditions, `Content-Type`, `Content-Digest`, `Repr-Digest`-relevant ones), and the body; `Response` carries status, headers and a streaming body. In other words an `http.RoundTripper` shape, so the HTTP implementation is a thin wrapper and the in-memory one calls the target's handler directly.
- A forwarded request carries `X-Storage4-Forwarded: <sender node id>` and the **internal token** (not the client token), and is accepted only on the internal listener (§4). Any client-supplied `X-Storage4-Forwarded` on the public listener is ignored and stripped.
- **One hop at most.** A node that receives a forwarded request never forwards it again. If it is not the owner it answers `421 Misdirected Request` with no body detail. The forwarder then re-resolves once (cache dropped); a second miss is `503` + `Retry-After`. No loops are possible by construction.
- The owner executes its normal handler. All status codes, ETag, `Repr-Digest` and `Content-Digest` rules are the owner's; the forwarder relays status, headers and body untouched except for removing hop-by-hop headers.
- **PUT body.** The receiving node buffers the body under its memory budget as today (design-notes §9: the body crosses the network twice), relays the buffered bytes and headers untouched (as built: the receiver does not hash; the owner validates `Content-Digest` and answers `400`, which the receiver relays). The owner buffers again under *its* budget and computes the hash; hashing is cheap, and not trusting a hash from the wire keeps the owner's check independent. If the owner is out of budget it answers `503` and the receiver relays it.
- **GET/HEAD.** The owner streams; the receiver streams the body back without buffering. The owner's abort-on-CRC-failure (docs/node.md, GET) must survive the extra hop: if the upstream body ends early or errors, the receiver aborts the client response (`http.ErrAbortHandler`) instead of closing it cleanly. A test covers it.
- **Failure mid-PUT.** If the forward fails after the body was sent (connection error, timeout, owner crash) the outcome is unknown. The receiver answers `503` + `Retry-After`; the client retries and dedup answers `200` if the write landed (design-notes §9 retries). The receiver never retries a PUT on its own after the body went out. It may retry before (connect failure, `421`). As built (7d step 5): `transport.ErrRefused` marks a failure that proves the request never arrived (nothing listens: the peer stopped); the receiver re-resolves once, as after `421`.
- **Bucket operations** (`PUT|DELETE /b/{bucket}`) are catalogue-only and are not forwarded.
- **Metadata endpoint** `GET /m/...` is forwarded like GET.

## 4. Embedding changes

```go
type Deps struct {
    ...
    Transport transport.Transport // nil: single-node mode, every shard is local
}
type Config struct {
    ...
    Addr          string // advertised internal address (NodeBeat.Addr): how peers reach this node
    InternalAddr  string // internal listener; "" with a nil Transport = single-node mode
    InternalToken string // peer authentication, separate from the client Token
}
```

With a nil `Transport` the node behaves exactly as in milestone 6 (all existing tests unchanged). `Start` registers the node's internal handler with the transport (`Serve`) and `Stop` deregisters it last, after the leases are released (since 7d step 5; until then a stopping node answers forwarded requests `421`, `docs/handover.md` §6). `transport.Transport` also gets the verbs 7c needs later (replica I/O), added then; 7b defines only `Forward` and `Serve` so the interface is not guessed ahead of its use.

The HTTP implementation (milestone 9) sends forwards to a **separate internal listener** (decided 2026-11-19), so internal traffic can be firewalled apart from client traffic and carries its own token. `Config` therefore has `InternalAddr` (listen) and `Addr` is the advertised internal address; `Config.InternalToken` authenticates peers (compared in constant time like the client token). Forwarded requests arrive only on that listener; the public handler never honours `X-Storage4-Forwarded`, which makes stripping it on the public side unnecessary but harmless. The in-memory transport models the same split: `Serve` registers the internal handler.

## 5. Code shape

- `transport/transport.go`: interface and message types (stdlib only). `transport/mem`: in-memory implementation for tests and the simulator; routes `Forward` to the target's registered handler in the caller's goroutine; a `Link` table per ordered node pair holds fault state (§6). No timers: delay is expressed on the injected clock by the sim.
- `node/route.go`: `resolve(ctx, bucket, shard) (target, error)`, the cache, `forward(...)`, the `421` handling. `serve` calls it for `PUT|GET|HEAD /b/...` and `GET /m/...` right after validation and before the handlers.
- `node/` handlers unchanged. The owner-side check "am I the owner?" is the existing lease acquisition: a forwarded request on a node that cannot hold the lease (held elsewhere, rule 2 says another node) returns `421`.
- Metrics (counts only): `forwards_total`, `forward_errors_total`, `misdirected_total`, `cache_hits`. Alarm: none new (errors are per request; a persistent peer failure shows as `503` rate). No names, metadata or keys anywhere.

## 6. Simulator extension (written before the node code, as for 7a)

`transport/mem` gets the faults; the sim gets the events; the oracle and invariants stay as they are, and the "homed bucket" restriction of 7a goes away (clients send to a random node).

| Event | Effect | What it should expose |
|---|---|---|
| Drop request | `Forward` returns an error, owner never sees it | forwarder returns `503`, no state change |
| **Drop response** | owner executes, answer is lost | unknown-outcome PUT: oracle marks unknown; retry must give `200` (dedup), never a second version |
| Duplicate request | owner executes the same PUT twice | second is `200`, one version stored |
| Partition (two-way, one-way) between node sets | all `Forward` across the cut fail | `503`s only; no data loss; after healing, reads see the latest acked version |
| Delay | link delay on the virtual clock; a forward may outlive a lease renewal | lease checks on the owner hold; a late delivery after owner restart is rejected or served consistently |
| Stale resolution cache | sim advances ownership (restart) while receivers hold old targets | `421` path works, no loop |
| Owner dies after receiving, before answering | kill between steps of a forward | same as drop response |

New invariant checks: (10) no request is forwarded more than once (hop counter in the trace); (11) a non-owner never serves a lookup (the sim counts lookups per node and compares with lease holders at that time); and the 7a invariants keep running across all nodes with random entry points. Read-your-writes (api.md §6): after an acked PUT, a GET entering at **any** live node returns that version or a newer one, checked in the sweep from random entry nodes.

7a's finding 3 (a 503'd PUT surfacing later) becomes much more likely here; the oracle already allows it.

## 7. Tests

- L1: router with fake catalogue and fake transport: rules 1–3, cache expiry, `421` retry, second miss `503`, hop limit, header stripping, GET abort propagation, PUT body forwarded byte-exact (including metadata and multipart), budget `503` relayed.
- L3: the sim events above; seeds in `make check`; a failing seed becomes a named regression test.
- Contract: nothing new (no catalogue interface change).

## 8. Review answers (2026-11-19)

1. Ownership by lease, then by the node that wrote the shard, **then by the allocation policy** (not "the receiver"): agreed, with the requirement that the receiving node applies allocation logic when the shard has no volumes, so load balancing and placement are controlled by the cluster and not by clients (§2 rule 3). Rendezvous hashing as the only rule is dropped; it survives as the tie-break.
2. **Separate internal port** with its own token (§4).
3. The owner recomputes the SHA-256: yes (§3).
4. Resolution cache of TTL/3 (10 s): yes (§2).

New open items from the allocation decision: (a) the load measure (leased shards plus open volumes from heartbeats) is a first guess, to be tuned with milestone 10 numbers; (b) **resolved 2026-11-19**: no catalogue query. In 7b the sum of the node's disk `OpenVolumes` is an adequate proxy for ownership load, because a node releases a lease as soon as the shard has no open or pending volume (`tick`), a shard has at most one open volume, and replicas are local-only. It stops being one in 7c, when a node's disks host other nodes' replicas. **Done 2026-11-19 instead of waiting for 7c:** the load for owner choice is the node's own count of owned open volumes, reported in its heartbeat (`NodeBeat.OwnedVolumes`, column `node_beats.owned_volumes`, returned by `LiveNodes`). The human approved editing migration 0001 in place (no deployments yet); the schema snapshots, `docs/catalogue.md` and the contract test (`Heartbeat`) were updated with it. Replica placement (7c) uses disk fill ratio and replica counts. The two measures are never combined into one score. Weights are tuned with milestone 10 numbers; (c) eligibility when fewer than three nodes are live.

## 9. As built (2026-11-19)

- `node/route.go`: `resolve` (rules 1-3 with the cache), `routeObject` (called from `dispatch` for `PUT|GET|HEAD /b/{bucket}/{name}` and `GET /m/...`), `relay`, `internalHandler` (internal token, in-flight accounting, then the same `dispatch` with `forwarded=true`). `serve` strips `X-Storage4-Forwarded` and then calls `dispatch(forwarded=false)`.
- `Deps.Transport`, `Deps.OwnerPolicy`, `Config.Addr`, `Config.InternalToken`; the internal handler is registered with `Transport.Serve` in `Start` and deregistered in `Stop`. `Config.InternalAddr` and the HTTP transport arrive with milestone 9.
- Bucket lookup for routing creates the bucket on PUT (as `handlePut` does), so even the first write to a new bucket goes through the allocation decision.
- Load for `chooseOwner` is the sum of `OpenVolumes` over the node's disks from `Disks()` (replaced on 2026-11-19 by the heartbeat's `OwnedVolumes`; see section 8, item (b)). Eligible: live and at least `ReplicaCount` active disks.
- Metrics: `forwards`, `forward_errors`, `misdirected`.
- Tests: `node/route_test.go` (L1 on a three-node in-process cluster over `transport/mem`): any node serves any shard, new shards spread by the policy when all requests enter one node, owner down gives 503 and recovery, lost response then retry dedups, duplicated request stores once, stale route gives one 421 retry, non-owner answers 421 and wrong internal token 401, partition gives 503 and applies nothing.
- Found by the simulator (2026-11-19) and fixed: (1) a failed bucket lookup (catalogue down) made the router fall through and serve the request locally; it now answers 503; (2) the allocation choice was cached, so a node that had chosen itself for a never-written shard kept serving it locally after another node had taken the lease; allocation now happens only for PUT, is never cached, and a read of a shard with neither lease nor volumes is answered where it arrives (404 either way).
- Lease race on a new shard (2026-11-19): when two first writes race and the chosen owner loses `AcquireShard` (`ErrLeaseHeld`), it answers a forwarding peer with `421` (not `503`), so the receiver re-resolves and forwards to the winner within the same client request. Public requests still get `503`. Test `TestLeaseRaceOnNewShardIsRetriedByTheRouter`; it also exposed a bug in the retry path (a retried PUT re-read an already consumed body and stored an empty file); the body is now buffered once per request and reused across attempts. The sim does not overlap first writes yet (race steps), so this path is covered by L1 only.
- Simulator integration done: clients enter at a random node (the 7a "homed bucket" restriction is gone); network events `drop-request`, `drop-response`, `duplicate`, directed partitions (healed after a few requests); invariants 10 (a client request is relayed at most twice, only by the node it entered at) and 11 (a node executes an object request itself only if it holds the shard's lease, or nobody does) checked per request from per-node counters (`DebugState.Forwards`, `OwnerRequests`), with a negative test. Not done: link delay on the virtual clock, per-node clock offsets, owner killed between receiving and answering (a kill step exists but is not synchronised with a forward in flight).

## 10. Order of work

1. `transport` interface + `transport/mem` with link faults, unit tests; `chooseOwner` interface and the default policy with its own tests.
2. Sim events and invariants 10–11 against the *current* node (routing disabled, so the new checks must be seen to fire in negative tests).
3. `node/route.go` and the `Deps.Transport` wiring; sim and L1 tests green.
4. Docs: api.md gets nothing (no contract change); node.md §2, §7 and design-notes §9 get the 7b rules.

## 11. HTTP transport as built (milestone 9, 2026-12-10)

`transport/httpt`: plain HTTP, one connection pool per node, no proxy, no compression. It owns no listener: `cmd/store` serves `Transport.Handler()` on the internal listener, from before `node.Start` until after `node.Stop`. This replaces `Config.InternalAddr` of §4, which was never added.

- Peer addresses come from the catalogue's live nodes (`Config.Resolve`), cached until a failure.
- A failure to connect, an unknown address and "no node registered here" are `ErrRefused` (the request never arrived). Everything else is `ErrNetwork` with unknown outcome. Errors never carry the request path, which holds the file name.
- Timeouts, on the injected clock: a request with `X-Storage4-Deadline` waits until the deadline; any other (replica calls) fails when the peer is silent for 10 s (`ReplicaTimeout`). The limit applies to the answer and to each read of its body, not to the time a slow client takes.
