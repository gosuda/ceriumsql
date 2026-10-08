# Release Blockers

Checklist of known issues that must be resolved (or explicitly waived) before a public release.
Baseline: `main` at 1331cf7 plus the deslop pass. Every open item below was observed on 1331cf7
before the deslop pass, so the cleanup did not introduce any of them.

Rules:
- Check an item only when the fix is merged **and** the listed verification passes.
- Add new blockers with severity, location, evidence, and a verification command.
- Waiving an item requires a one-line reason and the approver, written inline.

Severity: **P1** = blocks release. **P2** = must be fixed or explicitly documented as a limitation before release.

## P1

- [ ] **Documented `database/sql` entry point does not exist.**
  - Location: `README.md` §7.1 (`sql.Open("supersql", "./data_dir")`), `connector.go`.
  - Evidence: no `sql.Register` anywhere in the repo, so `sql.Open("supersql", …)` fails with `unknown driver "supersql"`. `Driver.Open` always returns `ErrClockRequired` (`connector.go` ~L35-36), so even a registered driver could not open a database.
  - Fix: register a driver that accepts a DSN, **or** rewrite §7.1 to use `OpenConnector` + `sql.OpenDB`.
  - Verify: compile and run the README §7.1 snippet unmodified as an example test.

- [ ] **`go test ./...` fails with the default test timeout.**
  - Location: root package `z.gfire.dev/supersql`.
  - Evidence: the package alone takes ~990 s (measured on 1331cf7 and after the deslop pass), which exceeds the 10 min default. A full-suite run panics in `TestRoutineRowsComposite`.
  - Fix: find the slow tests (`go test -run . -v -json .`). Cut per-test fixture cost; most time goes to state-file write+rename per snapshot open (`neosepia/backend_state_io.go` `writeDatabaseState`). Gate long-running tests behind `testing.Short()` or a build tag.
  - Verify: `go test ./...` passes with no `-timeout` flag.

- [ ] **`clock/gstime` tests fail.**
  - Tests: `TestNewRejectsInvalidHistory` (`clock_test.go:286`), `TestFailedRoundHoldoverExpiresFromLastSuccess` (`provider_test.go:305`), `TestInvalidationReacquisitionUsesFreshFence` (`provider_test.go:321`).
  - Evidence: `certified clock epoch changed / ConfigurationMismatch` on reacquisition; leap-transition validation message mismatch.
  - Verify: `go test ./clock/...`.

- [ ] **Test fixtures missing from the repository.**
  - `internal/query/builtin/internal/genunicode` needs `testdata/postgres184/unicode/unicode_norm_table.h` (5 tests).
  - `internal/zpgparse` needs `testdata/postgresql-18.4.json.gz`, `testdata/libpg_query_deparse.json.gz`, `testdata/fingerprint.json` (6 tests).
  - Fix: commit the fixtures (or a reproducible fetch/generate step wired into `go generate`).
  - Verify: `go test ./internal/query/builtin/internal/genunicode ./internal/zpgparse`.

- [ ] **`CheckpointSpec` can certify a fence over an unresolved commit (TOCTOU).**
  - Location: `internal/dataplane/txn/manager.go`. The `commitUnresolved()` check (~L172) runs before `sequencer.lock` (~L189) and is never re-checked inside the fence callback. Compare `openStrongSnapshot`, which re-checks inside the gate.
  - Evidence: `manager.pending` is set inside the gate by `submit` (`manager_commit.go` ~L77-80) and stays set on the indeterminate path. Backend guards (`neosepia/backend_read.go` ~L53-55) usually turn this into a failed backup rather than corruption.
  - Fix: re-check `commitUnresolved()` inside the gate, mirroring `openStrongSnapshot`.
  - Verify: add a regression test that interleaves an indeterminate commit with `CheckpointSpec`, then run `go test -race ./internal/dataplane/txn/...`.

- [ ] **Compaction and garbage collection never run in production.**
  - Location: `internal/dataplane/storage/api.go` `ScheduleCompaction`, `internal/controlplane/schema/retention.go` `NewRetentionCoordinator` / `Backend.Collect`.
  - Evidence: no non-test caller of `ScheduleCompaction(` or `NewRetentionCoordinator(` exists; `Open` does not compose a retention coordinator and the public API exposes no maintenance entry point. WAL segments are retired only when a base manifest covers them (`neosepia/backend_maintenance.go` `retireCoveredWAL`), so `commits/` and `runs/` grow without bound, and every `Open` SHA-256s every run file (`neosepia/publish_runs.go` ~L104), making startup cost proportional to the full history.
  - Fix: compose a retention coordinator and a compaction scheduler in `Open` (background loop bounded by `CompactionConfig`), or expose an explicit maintenance API and document that embedders must call it.
  - Verify: a long-running test (N commits) shows bounded `commits/` file count and bounded reopen time.

- [ ] **Triage open Dependabot alerts.**
  - Evidence: GitHub reports 18 alerts on the default branch (9 critical, 2 high, 6 moderate, 1 low) on push. Local `govulncheck ./...` and `govulncheck -scan module` report no vulnerabilities, so the alerts may be unreachable or outside the Go vuln DB. They have not been inspected.
  - Fix: review https://github.com/gosuda/supersql-alpha/security/dependabot; bump or dismiss each alert with a reason.
  - Verify: zero open critical/high alerts.

- [ ] **Module path `z.gfire.dev/supersql` is not resolvable.**
  - Evidence: `GOPROXY=direct go list -m z.gfire.dev/supersql@latest` fails with `lookup z.gfire.dev: no such host`; the code lives at `github.com/gosuda/supersql-alpha`. Consumers cannot `go get` the module.
  - Fix: serve `go-import` meta for `z.gfire.dev/supersql` pointing at the release repository, or change the module path (and every import) to the hosting path.
  - Verify: `GOPROXY=direct go list -m z.gfire.dev/supersql@<tag>` succeeds from a clean machine.

## P2

- [ ] **`EXPLAIN (ANALYZE, BUFFERS | WAL | MEMORY)` sections are silently dropped.**
  - Location: `internal/query/explain/plan.go` `Options.Memory/Buffers/WAL` are set by `internal/query/session/explain_command.go` but never read.
  - Fix: implement the sections, or reject the options with a feature-not-supported error.

- [ ] **Hunspell replacement flags (`repl/flags`) are ignored.**
  - Location: `internal/query/builtin/fulltext_dictionary_ispell.go` (`ispellAffix.replFlags`).
  - Evidence: PostgreSQL `spell.c` enforces these flags through `CheckAffix`. The pinned `hunspell_sample.affix` uses this construct, so lexize output diverges for standalone words.

- [ ] **Deparse emits a double space for `AT_AlterColumnGenericOptions` / `AT_GenericOptions`.**
  - Location: `internal/zpgparse/deparse_ddl.go` (`w.text("  ")` in the alter-table-cmd switch). Non-final subcommands of a multi-command `ALTER` leak a space before `, `.

- [ ] **`information_schema.sql_features`, `sql_parts`, `sql_sizing` always return zero rows.**
  - Location: `open_targets.go` (`CatalogFeatures`/`CatalogSQLParts`/`CatalogSQLSizing` return `nil, nil`), registered at `internal/query/catalogrel/registry.go`.
  - Fix: populate from `testdata/postgres/embedded_features.json`, or document the limitation.

- [ ] **PostgreSQL conformance gates are skipped by default.**
  - Location: `regression_test.go` (`NEOSEPIA_POSTGRES_REGRESS=1`), `pg184_differential_test.go` (`SUPERSQL_PG184_DSN`).
  - Fix: run both in CI with the required environment and record the pass rate here.

- [ ] **`go vet` lostcancel warnings (possible context leak).**
  - Location: `internal/dataplane/txn/locks.go` (~L296), `internal/locks/advisory.go` (~L237).
  - Verify: `go vet ./...` reports no `lostcancel` findings.

- [ ] **README storage description drifts from the implementation.**
  - Evidence: README describes a single `wal.log` redo log and VACUUM mapping to compaction; the code writes per-position `commits/<pos>.wal` segments and rejects VACUUM with 0A000 (`internal/query/bind/features.go` ~L132-136).
  - Fix: update README to the actual on-disk layout and supported maintenance commands.

- [ ] **Materialized views can be created and refreshed but not read.**
  - Evidence: DDL/REFRESH implemented (`internal/query/bind/object_declaration.go` ~L514), but `internal/query/bind/catalog_relation.go` ~L162 still returns `missing("materialized-view scan")`; no test reads a materialized view.
  - Fix: implement the scan, or reject `CREATE MATERIALIZED VIEW` with 0A000 until it exists.

## Verified non-blockers

- `internal/controlplane/schema/index_plan.go` `KeyLayout()` / `relational_policy.go` `cloneConstraintKeys` `panic(err)`: unreachable. Key layouts are validated by `model.NewDescriptor` before use, and the budgets cover the copy.
