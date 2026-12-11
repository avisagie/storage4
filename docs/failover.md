# PostgreSQL failover runbook

Status: written 2026-12-10, not reviewed; **parked 2026-12-11**. Rehearsed by `TestE2EPostgresFailover` (`make e2e`).

The rule behind every step: **the catalogue must never go back in time** (design-notes §8). Leases, epochs, volume numbers, volume IDs, bucket state and the erasure list must not be lost. If you cannot meet a step's condition, stop. Writes stay unavailable until it is met; reads continue from the nodes' caches.

## Before you need it

- One primary and two standbys, on three hosts, with on the primary:
  ```
  synchronous_commit = on
  synchronous_standby_names = 'ANY 1 (pg1, pg2, pg3)'
  ```
  Set the same two lines on the standbys, so that a promoted one is synchronous from its first commit. A server never counts itself, so one list serves all three. Each standby names itself with `application_name` in `primary_conninfo`.
- Nodes and tools reach all three, and pick the one that accepts writes:
  ```
  STORAGE4_DSN=postgres://storage4@pg1,pg2,pg3/storage4?target_session_attrs=read-write&connect_timeout=5
  ```
  With this, nodes find the new primary by themselves and need no restart.
- Never cancel or terminate a session that is waiting for synchronous replication: PostgreSQL then reports the commit as done although no standby may have it.

## When this runbook applies

The primary is gone and will not be back soon. If the same primary can simply be restarted with its data, restart it: that is not a failover and nothing below is needed.

## Steps

1. **Fence the old primary.** Power it off, or stop PostgreSQL and disable its start at boot. It must not be able to come back as a primary: nodes that reach it would take leases from a second catalogue.
2. **Choose the standby.** On *both* standbys:
   ```
   SELECT pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn();
   ```
   Take the one with the higher receive position. A commit is confirmed by *one* of the two, so with only one standby reachable you cannot know that it has every commit: get the other back first. If it is lost for good, this runbook does not apply (see below).
3. **Promote it:** `SELECT pg_promote();`
4. **Give it a synchronous standby.** Point the other standby's `primary_conninfo` at the new primary and restart it. Until it is connected, every commit waits. Check on the new primary:
   ```
   SELECT application_name, state, sync_state FROM pg_stat_replication;
   ```
   Expect `streaming` and `quorum`. Do not clear `synchronous_standby_names` to get going sooner.
5. **New incarnation:** `store db new-incarnation`. Every node drops its shard leases at its next heartbeat, takes them again as it needs them, and seals the volumes it had open.
6. **Check.**
   - `store db status`: the new incarnation, and every node under "live nodes".
   - `store db verify`: `ok`.
   - `/status` of each node: no `catalogue-unavailable`. `shard-lease-lost` with "catalogue incarnation changed" is expected and stays until the node restarts.
   - Store and read back one object in a test bucket.
   - `store admin repair` (dry run). Apply it if it lists anything.
7. **Rebuild the old primary as a standby** (`pg_basebackup`, or `pg_rewind`) before it joins again. Never start it as it was.

## What this runbook does not cover

Promoting a standby that may be behind, or restoring the catalogue from a backup. Both turn the catalogue back in time: volume numbers and volume IDs could be handed out again, and erasures and bucket deletions would be forgotten. Keep the nodes stopped and escalate. There is no procedure for this yet (it needs catalogue reconstruction from the volumes, which is not designed).

## Notes

- With synchronous replication nothing is lost at a failover, so the new incarnation is a precaution: it ends every lease and open volume that predates the failover.
- design-notes §8 also lists "verify node-ID uniqueness". Node IDs exist only in the catalogue, so a failover that loses nothing cannot duplicate one; there is nothing to check.
