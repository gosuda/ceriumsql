# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project is
pre-1.0: the API is unstable and may change between commits.

## [0.1.0] - Unreleased

First private-repo, release-candidate pass over the embedded PostgreSQL-18
engine (NeoSepia columnar storage + the certified-clock session stack).

### Added

- `database/sql` integration: `OpenConnector` returns a `driver.Connector` you
  wrap in `sql.OpenDB`; `Driver.Open`/`Driver.OpenConnector` reject `sql.Open`
  with `ErrClockRequired` (a certified clock is not expressible in a DSN). The
  README quick start is a tested example (`runReadme`, `ExampleOpenConnector`).
- Background maintenance: `Open` starts a retention/compaction loop governed by
  `OpenOptions.Maintenance` (`MaintenanceConfig`, `DefaultMaintenanceInterval`,
  `MinMaintenanceInterval`); the most recent loop failure is surfaced via
  `Catalog.MaintenanceError`. Recovery after `SIGKILL` and a bounded `commits/`/
  `runs/` footprint are covered by crash and soak tests.
- Generated reference documentation under `docs/reference/` (API surface, SQL
  compatibility, function/operator/cast catalog, SQLSTATE map, configuration,
  storage format) produced by `go run ./internal/tools/docgen`.
- `THIRD_PARTY_NOTICES.md` + the `internal/tools/licensecheck` gate; generated
  sources carry `Source:`/`License:` headers.
- GitHub Actions CI: build+vet, short and full test, race detector, a
  four-target fuzz matrix, licensecheck, docgen/generate drift, and a
  `postgres:18.4` differential + official-regression job.

### Changed

- Module path renamed to `github.com/gosuda/supersql-alpha` (see README "Using
  this module" for `GOPRIVATE` consumption).
- `EXPLAIN (… BUFFERS | WAL | MEMORY)` is now rejected with SQLSTATE `0A000`
  `feature is outside embedded_pg18: server_observability` instead of silently
  dropping the sections. `22023` "requires ANALYZE" still takes precedence.
- `CREATE/REFRESH MATERIALIZED VIEW` works end-to-end: a matview is a
  physical relation backed by its own table (populated or `WITH NO DATA`),
  an unpopulated matview rejects scans with `55000`/`REFRESH MATERIALIZED
  VIEW`, `REFRESH [CONCURRENTLY]` picks up changes, and a filtered scan can
  use an index created on the matview. `CREATE TABLE AS` is fixed by the
  same population-path rework.
- First `Open` writes one extra commit for the history-retention policy.

### Fixed

- The columnar `Batch.Validate` row cap now applies to the logical row count
  (`Rows()`), not the physical vector extent (`Length`): a predicate-filtered
  batch can hold `Length` > `maxRows` lanes under a shorter `Selection`.
  Fixes `invalid columnar batch` on filtered scans and materialized-view
  population.

- Idle `Open` no longer republishes `database.state` on a timer (the schema
  index-scheduler poll now uses `ClosedReadView`, removing the per-database
  `fsync` storm); the root test suite dropped from ~524 s to ~208 s.
- `txn.CheckpointSpec` re-checks `commitUnresolved()` inside the sequencer gate,
  closing the TOCTOU against an indeterminate commit (mirrors
  `openStrongSnapshot`).
- `gstime` clock: epoch adoption on `Invalidate`/re-anchor; `WaitUntilAfter`
  returns `ErrClockEpochChanged` for a stale epoch.
- Ispell/Hunspell: an affix marked `ONLYINCOMPOUND` (`repl/flags`) is no longer
  applied to a standalone word, so `ts_lexize('hunspell','bally')` returns NULL
  instead of `{ball}`; compound lexize unchanged.
- `go vet` `lostcancel`/`copylocks` findings resolved; PL/pgSQL `%ROWTYPE` and
  whole-row assignment emit the upstream `PLpgSQL_var`+`PLpgSQL_row` shape.

### Deprecated

- N/A

### Removed

- N/A

### Known limitations

See README "Known limitations" (`information_schema.sql_features`/`sql_parts`/
`sql_sizing` return zero rows; `%TYPE` superset; RE2 regexp; embedded single-process).
