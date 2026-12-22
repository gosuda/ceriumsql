# Architecture

SuperSQL is an embedded, single-process SQL database in pure Go (`CGO_ENABLED=0`). One process holds `.lock` on the data directory and runs storage, transactions, and queries in the same binary. There's no server daemon and no replication; if you need clustering, use Postgres.

## Layout

Public packages live at the repo root (`database/sql` connector, `Catalog`, backups, metrics, pub/sub) plus `pgx/` for an in-process `pgx/v5` pool, `pgwire/` for an optional Postgres v3 TCP server, and `clock/` (`clock/local` and `clock/gstime`).

Under `internal/`:

- `internal/zpgparse/`: Ragel + `goyacc` Postgres 18 parser and AST. Writing our own Go parser was extra work up front, but linking `libpg_query` would have dragged CGo into every binary.
- `internal/model/` and `internal/columnar/`: SQL types and columnar vectors.
- `internal/dataplane/`: NeoSepia storage, the transaction manager, and `notify`.
- `internal/controlplane/`: MVCC catalog, background index jobs, stats, retention, and backups.
- `internal/query/`: sessions, binder, optimizer, and executor.

## Storage (NeoSepia)

We skipped building a Postgres heap with `VACUUM`. NeoSepia (`internal/dataplane/storage/neosepia`) is an immutable, log-structured columnar store instead. Immutable PAX SST files let hot backups just hard-link files and let `AS OF SYSTEM TIME` reads run without vacuuming fighting old snapshots. The downside is there's no `ctid`, `xmin`, `VACUUM`, or `CLUSTER`.

Writes go through a group-committed WAL under `commits/` and buffer in a memtable before flushing as 64 KiB PAX SST runs under `runs/`. Compaction splits current data from history. The active tier only keeps the newest committed version per key so point reads don't walk version chains. Older versions move into time-windowed inactive files that get unlinked whole once retention passes them.

Uncommitted writes stay in transaction-private overlays and never touch SSTs. On startup, crash recovery is plain redo replay of committed WAL segments past the manifest. On-disk binary headers live in [storage-format.md](reference/storage-format.md), and encryption/PITR details are in [backup-encryption-pitr.md](guides/backup-encryption-pitr.md).

## Transactions and clocks

Commit timestamps and read fences come from a monotonic clock: `clock/local` for a single process, or `clock/gstime` when synchronized externally.

Read-write transactions always run at `SERIALIZABLE` under Strict 2PL over MVCC snapshots. We went with Strict 2PL instead of Postgres SSI because commit-time serialization aborts on read-write cycles are painful for embedded Go callers to retry everywhere. Conflicting writers wait on locks instead, and deadlocks abort with `40P01`.

Row locks, key-span locks, and advisory locks share one sharded lock table and wait-for graph. Savepoints unwind uncommitted overlay changes without releasing locks early. Big uncommitted writes spill their overlay to `tmp/`.

## Catalog and query path

We store catalog descriptors inside NeoSepia alongside user tables, so DDL runs in regular transactions and shows up in backups automatically. Background maintenance handles online index backfills, auto-`ANALYZE`, and snapshot-pin tracking.

SQL parses through `internal/zpgparse`, binds with privilege checks and RLS security barriers, then runs through the Cascades optimizer and columnar batch executor. Heavy operators spill to `tmp/` past `work_mem`, and query memory, file descriptors, and timeouts are capped explicitly so a bad query fails with a SQLSTATE instead of OOMing the Go process.

Generated reference docs for exact file headers, config structs, built-in functions, and SQL compatibility live in [docs/reference/](reference/).

## Codegen

Parser (`ragel` on `PATH`, `goyacc` pinned in `go.mod`; edit `gram.y` and `scan.rl`):

```sh
go generate ./internal/zpgparse/...
CGO_ENABLED=0 go test ./internal/zpgparse/...
```

Built-ins and reference docs:

```sh
go generate ./internal/query/bind ./internal/query/builtin
go run ./internal/tools/docgen
```
