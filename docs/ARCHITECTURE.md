# Architecture

CeriumSQL runs inside your Go binary with `CGO_ENABLED=0`. Opening a data directory takes `.lock` in that directory so only one process opens it at a time; there is no server daemon and no replication.

## Repo layout

The root package `gosuda.org/ceriumsql` exposes the `database/sql` connector, `Catalog`, backup entry points, and `LISTEN`/`NOTIFY`. `pgx/` wraps the same engine behind a `pgx/v5` pool, and `pgwire/` adds an optional Postgres wire-protocol TCP listener. Timestamp clocks are in `clock/local` and `clock/gstime`.

Most of the implementation sits under `internal/`:

- `internal/zpgparse`: Ragel lexer and `goyacc` parser for Postgres 18 SQL. We wrote our own parser in Go because wrapping `libpg_query` would force CGo on every caller.
- `internal/model`, `internal/columnar`: SQL value types and columnar vectors.
- `internal/dataplane`: NeoSepia storage engine and transaction manager, plus notify.
- `internal/controlplane`: MVCC catalog and background jobs such as index backfills, stats, retention, and backups.
- `internal/query`: sessions, binder, optimizer, and executor.

## Storage (NeoSepia)

`internal/dataplane/storage/neosepia` is an immutable, log-structured columnar store rather than a Postgres heap. We avoided a heap + `VACUUM` design mostly because we wanted hot backups to just hard-link SST files and `AS OF SYSTEM TIME` reads to stay cheap without vacuum fighting old snapshots. Physical-tuple features like `ctid`, `xmin`, `VACUUM`, and `CLUSTER` don't exist here.

Committed changes go through a group-committed WAL under `commits/` and buffer in a memtable before flushing out as PAX SST runs under `runs/`. Uncommitted writes never get flushed to SSTs. They sit in a transaction-private overlay in memory, spilling to `tmp/` if a single transaction modifies too much data, and only hit the WAL when the transaction commits. That keeps crash recovery straightforward: on startup we just replay committed WAL records past the manifest.

Compaction splits data into an active tier and an inactive tier. The active tier holds only the latest committed version per key so point lookups don't walk old versions. Superseded versions age out into time-windowed inactive runs; once retention moves past a window and no snapshot pins it, we unlink the whole file.

On-disk binary formats are documented in [storage-format.md](reference/storage-format.md), and backup/encryption details are in [backup-encryption-pitr.md](guides/backup-encryption-pitr.md).

## Transactions

Read-write transactions run at `SERIALIZABLE` using Strict 2PL over MVCC snapshots, with timestamps from `clock/local` by default or `clock/gstime` when synchronized externally. Autocommit reads don't take locks and just read from a snapshot. We picked Strict 2PL over Postgres SSI because commit-time serialization aborts on read-write cycles are annoying to retry everywhere in an embedded app; here conflicting writers wait on row or key-span locks, and real deadlock cycles abort with `40P01`. Savepoints roll back the uncommitted overlay without dropping locks early.

## Catalog and queries

Catalog tables are stored in NeoSepia alongside user tables, so DDL runs inside regular transactions and gets included in backups automatically.

Queries go from `internal/zpgparse` into the binder, which checks privileges and injects RLS security barriers, then through the Cascades optimizer and a columnar batch executor. Large sorts and hashes spill to `tmp/` when they pass `work_mem`.

## Codegen

If you edit `gram.y` or `scan.rl`, you need `ragel` on `PATH` (`goyacc` is pinned in `go.mod`):

```sh
go generate ./internal/zpgparse/...
CGO_ENABLED=0 go test ./internal/zpgparse/...
```

After changing built-in functions or reference doc metadata:

```sh
go generate ./internal/query/bind ./internal/query/builtin
go run ./internal/tools/docgen
```
