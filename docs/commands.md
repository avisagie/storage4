# The `store` binary (`cmd/store`), milestone 9

Status: operator commands implemented 2026-12-10. Still to come: `store node` with the HTTP transport (9b), the failover runbook and drills (9c).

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
5. Start the nodes (9b).

## Scanning

`scan verify DIR...` and `scan rebuild DIR...` run on the host that has the disks. `scan verify --report FILE` writes the report `admin repair --report FILE` reads.
