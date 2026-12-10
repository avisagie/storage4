# The `store` binary (`cmd/store`), milestone 9

Status: operator commands (9a) and `store node` with the HTTP transport (9b) implemented 2026-12-10. The failover runbook is `docs/failover.md`; `store db new-incarnation` is its command. Drills: below (9c).

`cmd/store` is wiring only; what a command does lives in `db/`, `admin/` and `scan/`. `store` without arguments lists the commands.

## Conventions

- Catalogue commands take `--dsn`, or the environment variable `STORAGE4_DSN`. Prefer the variable (or `PGPASSFILE` for the password): arguments are visible to other users of the host.
- Tokens come from files (`--token-file`), never from arguments.
- Flags may stand anywhere; `--` ends them (a file name may start with `-`).
- What cannot be undone asks for `yes` on standard input; `--yes` answers for scripts.
- Dry run is the default where there is one to be had: `admin repair` and `scan rebuild` change nothing without `--apply`.
- Exit code 0: done. 1: failed, or something needs attention (damage found, erasures pending, schema differs, not confirmed). 2: wrong command line.
- Every command that uses the catalogue first checks that this binary is compatible with it.

## New installation

1. `store db bootstrap-sql`, run by the DBA.
2. `store db init --cluster-name NAME`
3. `store admin assign-node-id NODE` for every node.
4. `store admin disk add DIR` for every disk, on its host. DIR is the mounted, empty file system. A disk of this cluster is left as it is; a directory that holds data but no identity file is refused. Check that the file system is mounted: the command cannot tell an empty mount point from an empty disk.
5. Start the nodes (below).

## `store node`

```
STORAGE4_DSN=... store node --name n1 --disk /srv/d1 --disk /srv/d2 \
    --token-file /etc/storage4/token --internal-token-file /etc/storage4/internal-token
```

- `--listen` (default `:8080`): the client API. `--internal-listen` (default `:8081`): traffic between nodes and `GET /status`. Firewall it from clients. Both are plain HTTP (TLS later, `docs/api.md`).
- `--advertise HOST:PORT`: how other nodes reach the internal listener. Default: the listening address, or the host name when it listens on every address.
- Both tokens are required and must differ; `--insecure-no-auth` is for test setups.
- `--default-shards`, `--memory-budget` (bytes) and `--min-replica-nodes` override the node defaults. `--min-replica-nodes` defaults to 3: no two replicas of a volume share a host, and **new volumes need three live hosts**, so a cluster of exactly three takes no writes that need a new volume while one is down. A single-node or two-node setup must set 1 or 2.
- A `--disk` that is missing or has no identity file of this cluster is left out with an alarm; the node starts on the others.
- `SIGINT` or `SIGTERM` stops cleanly: shards are handed over, open volumes sealed. A node also stops, with exit code 1, when a migration makes the catalogue too new for it.
- Alarms are logged to standard error. `GET /status` on the internal listener (internal token) returns the raised alarms, counters and gauges as JSON.

**Restarting nodes leaves repair work.** Appends need all replicas, so a volume open while one of its hosts stops is sealed without that replica, which is marked `failed`. After a restart or an upgrade, run `store admin repair` (then `--apply`). In a rolling restart, do so after **each** node, before stopping the next: in a drill, restarting three of four nodes without it left a volume with one good copy. Until then the nodes that hold the good copies raise `under-replicated` (checked every 10 minutes; see `/status`).

## Scanning

`scan verify DIR...` and `scan rebuild DIR...` run on the host that has the disks. `scan verify --report FILE` writes the report `admin repair --report FILE` reads.

## Drills (L4)

`make e2e` runs real `store` processes against PostgreSQL clusters that the drills create in temporary directories: `kill -9` and repair, clean stop, lost and damaged index files with `scan rebuild`, a full disk, and the failover runbook with a primary and two synchronous standbys. It needs `initdb`, `pg_ctl`, `pg_basebackup` and `psql` on `PATH`; the full-disk drill needs unprivileged user namespaces and is skipped without them. Local processes, not Docker Compose (none in the agent container).
