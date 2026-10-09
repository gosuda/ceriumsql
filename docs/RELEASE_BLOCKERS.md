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

- [ ] **Every statement rebuilds the declared-type runtime: latency grows with catalog size.**
  - Location: `internal/query/session/type_runtime.go` `newDeclaredTypeRuntime` (called per statement from `execute_statement.go:350`), `builtin.NewDeclaredTypeResolver`.
  - Evidence: probe (Open + `db.Exec` loop): `SELECT 1` 57 ms on an empty catalog → 388 ms after 40 tables + 100 enums; `INSERT` 259 → 799 ms. CPU profile: ~48% in `ScanNamespace → CatalogSnapshot.row → Store.read → readPAXPoint → pread`. Regression corpus ran 0.55 s/statement (8448 statements in 77 min).
  - Fix: `FixTypeRuntimeCache` in flight (cache keyed by snapshot/overlay; in-txn DDL, temp types and rollback must stay exact).
  - Verify: regression test counting catalog reads for a no-DDL statement after N type creations; probe `SELECT 1` within ~2x of empty-catalog latency.


- [x] **Documented `database/sql` entry point does not exist.**
  - Location: `README.md` §7.1 (`sql.Open("supersql", "./data_dir")`), `connector.go`.
  - Evidence: no `sql.Register` anywhere in the repo, so `sql.Open("supersql", …)` fails with `unknown driver "supersql"`. `Driver.Open` always returns `ErrClockRequired`, so even a registered driver could not open a database.
  - Fix: §7.1 now documents the supported path — `OpenConnector` + `sql.OpenDB`, no registry driver, because a certified clock is not expressible in a DSN (plan Assumption 2). The §7.1 snippet is generated verbatim from `example_readme_test.go` (docgen region `readme-example`) and executed as `ExampleOpenConnector`. `export_test.go` exports `NewTestClock` so the external example package uses the deterministic root test clock.
  - Verify: `go test -count=1 -run '^ExampleOpenConnector$' -v .` → `--- PASS: ExampleOpenConnector (5.96s)`, `ok github.com/gosuda/supersql-alpha` (HEAD 6aed6ca). Pre-fix form still fails: `sql.Open("supersql", "./data_dir")` → `sql: unknown driver "supersql"`.

- [x] **`go test ./...` fails with the default test timeout.**
  - Location: root package `z.gfire.dev/supersql`.
  - Evidence: the package alone took ~990 s (measured on 1331cf7 and after the deslop pass), which exceeded the 10 min default. Root cause identified this session: `internal/controlplane/schema/index_scheduler.go` `scan` polled `Manager.CurrentReadView` every 10 ms (`open.go:405`), and every call certified a new fence and republished `database.state` (2 fsyncs) even when idle: ~100 publications/s/database. Fresh `Open` also paid ~950 identity allocations each re-publishing `database.state`.
  - Fix: (1) new `Manager.ClosedReadView` reads the already-published closed frontier without certifying, so the scheduler scan no longer republishes when idle; (2) root tests share one bootstrapped template directory copied per test (`testDirectory`, `os.CopyFS`); (3) tests costing > 8 s are gated behind `testing.Short()` (`go test ./...` without `-short` still runs everything).
  - Verify: `time go test -count=1 .` root package = **90.5 s** (baseline 524 s); `time go test -count=1 ./...` = **215 s**, all packages `ok`. Failing-before shown: `git stash push internal/controlplane/schema/index_scheduler.go && go test -run TestIdleCatalogDoesNotRepublishState .` fails; passes after.

- [x] **`clock/gstime` tests fail.**
  - Tests: `TestNewRejectsInvalidHistory` (`clock_test.go:286`), `TestFailedRoundHoldoverExpiresFromLastSuccess` (`provider_test.go:305`), `TestInvalidationReacquisitionUsesFreshFence` (`provider_test.go:321`).
  - Evidence: `certified clock epoch changed / ConfigurationMismatch` on reacquisition; leap-transition validation message mismatch. Root cause: `gosuda.org/gstime` rotates `AssuranceEpochID` on every desync; the adapter pinned the epoch at `New` and `validateIdentity` rejected every later `Read`.
  - Fix: `certifiedClock` adopts the service's rotated epoch under a mutex (`adoptEpoch`); stale fences still fail in `WaitUntilAfter`. `TestNewRejectsInvalidHistory` uses real midnight transitions (`-62135683200`, `253402300800`) since `gstime.NewLeapHistory` rejects non-midnights first.
  - Verify: `go test -race -count=1 ./clock/...` passes (`ok z.gfire.dev/supersql/clock/gstime 1.477s`).

- [x] **Test fixtures missing from the repository.**
  - `internal/zpgparse` needs `testdata/postgresql-18.4.json.gz`, `testdata/libpg_query_deparse.json.gz`, `testdata/fingerprint.json` (6 tests).
  - Fix: committed `testdata/postgres184/` (550 files), `testdata/postgres/` (520 files) and `internal/zpgparse/testdata/` (3 corpus files + `libpg_query/`); deleted the `testdata/` ignores from `.gitignore`. Corpus SHA-256 verified against `gosuda/pg18_query_go@10d566809991b10ff1182369705c19743e16c155`; `go generate` produces zero diff.
  - Verify: `go test -count=1 ./internal/query/builtin/internal/genunicode ./internal/zpgparse` passes (was 11 failing tests).

- [x] **`CheckpointSpec` can certify a fence over an unresolved commit (TOCTOU).**
  - Location: `internal/dataplane/txn/manager.go`. The `commitUnresolved()` check ran before `sequencer.lock` and was never re-checked inside the fence callback.
  - Evidence: `manager.pending` is set inside the gate by `submit` (`manager_commit.go` ~L77-80) and stays set on the indeterminate path. Backend guards (`neosepia/backend_read.go` ~L53-55) usually turn this into a failed backup rather than corruption.
  - Fix: re-check `commitUnresolved()` immediately after `defer manager.sequencer.unlock()`, mirroring `openStrongSnapshot`. New `TestCheckpointSpecRejectsQueuedCommitResolution` (testing/synctest) parks a commit at the gate, queues `CheckpointSpec`, makes the commit indeterminate, asserts `ErrCommitIndeterminate` + zero `SnapshotSpec`.
  - Verify: `go test -race -count=1 ./internal/dataplane/txn/...` passes; failing-before shown via `git stash push internal/dataplane/txn/manager.go` (`checkpoint certified over an unresolved commit`).

- [x] **Compaction and garbage collection never run in production.**
  - Location: `internal/dataplane/storage/api.go` `ScheduleCompaction`, `internal/controlplane/schema/retention.go` `NewRetentionCoordinator` / `Backend.Collect`.
  - Evidence: no non-test caller of `ScheduleCompaction(` or `NewRetentionCoordinator(` existed; `Open` did not compose a retention coordinator. WAL segments retired only when a base manifest covered them, so `commits/` and `runs/` grew without bound and every `Open` SHA-256ed every run file.
  - Fix: `Open` now composes a `RetentionCoordinator` and starts a `maintenanceLoop` worker (new `maintenance.go`, `MaintenanceConfig` on `OpenOptions`). The loop probes `Backend.MaintenanceBacklog` (new) on `Interval`; when commit-segment or run-file counts cross `WALThreshold`/`RunThreshold` it runs `RetentionCoordinator.Advance` + `Backend.Collect(Boundary: HistoryFloor)`, capping `MaxRetiredTargets`. `ensureHistoryPolicy` seeds the durable policy row once per `Open`. `Disabled` opts out; `MaintenanceError()` surfaces fatal failures; transient faults (`ErrSnapshotPinned`, `ErrCommitIndeterminate`, `ErrBatchBudget`, `ErrJobLimit`, clock unavailability) retry. `closeAll` joins the loop before protections/manager/backend close. Crash points `maintenanceBeforeBase/AfterBase/AfterState` added to `publishMaintenance`.
  - Verify: `go test -count=1 -run 'Maintenance' . ./internal/dataplane/storage/neosepia` ok; `SUPERSQL_SOAK=1 go test -run TestCatalogSoakBoundedGrowth -v .` PASS (10,000 inserts, `max commits 1`, `max runs bytes 3011474`, reopen **236ms**); `NEOSEPIA_SOAK=1 go test -run TestNeoSepiaSoakBoundedHistory` PASS (10,000 commits, `commits/ = 16`, reopen **236ms**); real `SIGKILL` recovery `TestMaintenanceSigkillRecovery` PASS (5 iterations, contiguous rows); `TestMaintenanceCrashRecovery` over all four publish boundaries PASS. Failing-before: `git stash push open.go` -> `TestMaintenanceLoopBoundsHistory` build-fails (`unknown field Maintenance`).

- [ ] **Triage open Dependabot alerts.**
  - Evidence: GitHub reports 18 alerts on the default branch (9 critical, 2 high, 6 moderate, 1 low) on push. Local `govulncheck ./...` and `govulncheck -scan module` report no vulnerabilities, so the alerts may be unreachable or outside the Go vuln DB. They have not been inspected.
  - Fix: review https://github.com/gosuda/supersql-alpha/security/dependabot; bump or dismiss each alert with a reason.
  - Verify: zero open critical/high alerts.

- [ ] **Module path `z.gfire.dev/supersql` is not resolvable.**
  - Evidence: `GOPROXY=direct go list -m z.gfire.dev/supersql@latest` fails with `lookup z.gfire.dev: no such host`; the code lives at `github.com/gosuda/supersql-alpha`. Consumers cannot `go get` the module.
  - Fix: serve `go-import` meta for `z.gfire.dev/supersql` pointing at the release repository, or change the module path (and every import) to the hosting path.
  - Verify: `GOPROXY=direct go list -m z.gfire.dev/supersql@<tag>` succeeds from a clean machine.

## P2

- [x] **`EXPLAIN (ANALYZE, BUFFERS | WAL | MEMORY)` sections are silently dropped.**
  - Location: `internal/query/explain/plan.go` `Options.Memory/Buffers/WAL` were set by `internal/query/session/explain_command.go` but never read.
  - Fix: `bindExplain` (`internal/query/bind/explain.go`) keeps the three option cases writing locals `buffers, wal, memory`; the existing `22023` "requires ANALYZE" checks use the locals and stay first; after the GENERIC_PLAN check `buffers || wal || memory` returns `unsupported(ServerObservability, 0)` = SQLSTATE `0A000`, `feature is outside embedded_pg18: server_observability`. The dead `Options` fields and their emission sites were removed.
  - Verify: `git stash push internal/query/bind/explain.go && go test -run TestBindExplainRejectsObservabilitySections ./internal/query/bind` fails (`error = <nil>, want SQLSTATE 0A000`); after the fix it passes. Regression test `TestBindExplainRejectsObservabilitySections`.

- [x] **Hunspell replacement flags (`repl/flags`) are ignored.**
  - Location: `internal/query/builtin/fulltext_dictionary_ispell.go` (`ispellAffix.replFlags`).
  - Evidence: PostgreSQL `spell.c` enforces these flags through `CheckAffix`. The pinned `hunspell_sample.affix` uses this construct, so lexize output diverged for standalone words.
  - Fix: `normalizeSubWord` now skips, for an ordinary word (`flag == 0`), every affix whose flagflags or replacement flags carry `ONLYINCOMPOUND` (`affixCompoundOnly`/`affixReplCompoundFlags`), reproducing CheckAffix's `flagflags == 0` branch; the replacement flag set keeps the affix file's case so the compound-flag table lookup matches.
  - Verify: `git stash push internal/query/builtin/fulltext_dictionary_ispell.go && go test -run TestNativeIspellDictionaryStandaloneCompoundOnlyAffix ./internal/query/builtin` fails (`Lexize("bally") = [ball], want []`, all four dictionaries); after the fix it passes and `go test ./internal/query/builtin` passes.

- [x] **Deparse emits a double space for `AT_AlterColumnGenericOptions` / `AT_GenericOptions`.**
  - Location: `internal/zpgparse/deparse_ddl.go` (`w.text("  ")` in the alter-table-cmd switch).
  - Evidence: **Invalid as reported.** The space before `, ` in non-final ALTER ... OPTIONS subcommands is the reference deparser's byte-exact output, not a leak. Verified against the actual reference oracle (`pganalyze/pg_query_go` v6.2.3-0.20260902212127-e6a9b9881a8b, the module that generated the corpus): `pg.Deparse` emits `...OPTIONS (ADD x '1') , ALTER COLUMN ...`. libpg_query `postgres_deparse.c` `deparseAlterGenericOptions` + `removeTrailingSpace` (removes one trailing space) net one space before the command-list `", "`. This port's `genericOptions` stops at `")"`, hence the compensating two spaces minus `trimSpace(1)`. Changing to one space broke `TestPostgreSQLCorpusDeparse` on corpus entries `foreign_data.sql/406` and `/452`.
  - Resolution: behavior left byte-identical to the reference; added a clarifying comment and `TestDeparseAlterColumnGenericOptionsMatchesReference` (5 shapes) pinning the reference output. Moved to Verified non-blockers.


- [ ] **`information_schema.sql_features`, `sql_parts`, `sql_sizing` always return zero rows.**
  - Location: `open_targets.go` (`CatalogFeatures`/`CatalogSQLParts`/`CatalogSQLSizing` return `nil, nil`), registered at `internal/query/catalogrel/registry.go`.
  - Fix: populate from `testdata/postgres/embedded_features.json`, or document the limitation.

- [ ] **PostgreSQL conformance gates are skipped by default.**
  - Location: `regression_test.go` (`NEOSEPIA_POSTGRES_REGRESS=1`), `pg184_differential_test.go` (`SUPERSQL_PG184_DSN`).
  - Fix: both wired into CI (`pg184` job in `.github/workflows/ci.yml`, postgres:18.4 service). Differential gate result: `SUPERSQL_PG184_DSN=... go test -run '^TestPG184Differential$' -v .` → **114 steps, 0 mismatches** after `3a5cdd6` + `ff5b24b` (5 engine root causes: pg_typeof `any`-param, numeric typmod scale, spool/modify row budgets, domain ::text relabel + resolver propagation) + 2 harness fixes (DROP SCHEMA deadlock, diffScript step-1 column-count bug) + `pg184_regression_test.go` driver-surface pins.
  - Corpus triage (`SUPERSQL_REGRESS_DUMP` instrumentation `ea7c43a`, run on `6791dbc`): postgres184 corpus 50175 statements, 89 clusters, 27640 failed+unexpected. Failures are concentrated, not diffuse — dominant clusters: `53200 transaction resource limit exceeded` (15844, ~57%), `55000 read is outside declared transaction dependencies` (3827), `XX000 columnar batch / descriptor metadata budget` (~4500), `25P02 txn-abort cascade` (2305, downstream). The 5 `0A000`-without-manifest leaks were tagged with FeatureIDs in `fe70add` (`aggregate_or_replace`, `session_state`) → now `regUnsupported`.
  - Status: differential done (114/0). First-corpus (`postgres`, post-fix re-run on `aa86ee1`): pass 2152→**6001**, `53200`/`55000` clusters eliminated. The two dominant metadata-budget clusters (13983+10599) shared one root cause — `NewDeclaredTypeResolver` charged the whole catalog's declared-type metadata against a **single-descriptor** `MaxBytes=1 MiB`; fixed in `63b091f` (aggregate allowance = `perType*population`, still bounded by `MaxItems`) — and all 38 `0A000` leaks tagged (`write_descriptor_expansion`/`datetime_fields`/`encoding_conversion`, `63b091f`, manifest 22→25). `postgres184` corpus re-run in flight (on `aa86ee1`, predates `63b091f`).

- [x] **`go vet` lostcancel warnings (possible context leak).**
  - Location: `internal/dataplane/txn/locks.go` (`acquireWithConflict`), `internal/locks/advisory.go` (`acquire`). The `cancel` var was declared early; its only use was a `defer` registered *before* the `context.WithTimeoutCause` assignment, which `lostcancel` could not connect.
  - Fix: `defer func() { stopWait() }()` now registered on the line right after each `WithTimeoutCause` (inside the guard that runs at most once). Also fixed 6 `copylocks` findings (`bind/function_operator.go`, `function_window.go`, `type_declaration.go`, `session/statistics_command.go`) by `proto.Clone` instead of struct copies.
  - Verify: `go vet ./... 2>&1 | grep -v '^#' | grep -v 'scan\.rl:[0-9]*: unreachable code$'` prints nothing (remaining baseline: 27 generated-scanner `unreachable code` lines in `internal/zpgparse/internal/neoparse/scan.rl`).

- [ ] **PL/pgSQL `%TYPE` in routine signatures is a deliberate upstream superset.**
  - Location: `internal/query/bind/type.go` `pctColumnLayout`, `compile.go` `datumColumnType`; parse path `internal/zpgparse`.
  - Evidence: upstream libpg_query's `LookupTypeName` on `%TYPE` hits `elog("Not implemented")`, so the pinned corpus marks `src/test/regress/sql/plpgsql.sql/4742` and `/4755` upstream-invalid. This engine resolves the column type deliberately (`TestPLpgSQLPercentType` pt_param/pt_setof). Accepting a superset the corpus calls invalid trips `TestPostgreSQLCorpusPLpgSQL`'s `accepted upstream-invalid PL/pgSQL` check.
  - Fix: the two statements are whitelisted in `plpgsqlSuperset` (`postgresql_corpus_test.go`), which asserts only a clean parse; correct `%TYPE` behaviour is pinned by `TestPLpgSQLPercentType`.
  - Status: **waived** — intentional superset, not a defect. Approver: repository owner via plan approval. Documented in README "Known limitations".

- [x] **README storage description drifts from the implementation.**
  - Evidence: README described a single `wal.log` redo log and VACUUM mapping to compaction; the code writes per-position `commits/<pos>.wal` segments and rejects VACUUM with 0A000.
  - Fix: §3.1 topology now shows `commits/<pos>.wal` and `runs/base-<gen>.runs`; §"Physical Storage" `VACUUM` bullet now states it is rejected with `0A000` and that compaction/GC run automatically in the `Open` maintenance loop (`OpenOptions.Maintenance`).

- [x] **Materialized views cannot be created, so they cannot be read.**
  - Location: `internal/query/bind/object_declaration.go` `bindViewDefinition`/`bindCreateTableAs`; `internal/controlplane/schema/index_{resolver,policy,plan,lifecycle,backfill,intent}.go` + `job_definition`/`mutation_policy`/`write_policy`; `internal/query/session/object_ddl.go` `populateObjectCommand`; `internal/query/bind/catalog_relation.go` `descriptorRelation`; `internal/query/bind/partition_{alter,index}.go`; `internal/query/exec/modify{,_compile}.go`.
  - Evidence (HEAD c241b12, fresh `t.TempDir()`): `CREATE MATERIALIZED VIEW mv AS SELECT ... WITH NO DATA` -> 55000 `index maintenance does not match table descriptor`; populated form -> `invalid logical descriptor`; `CREATE TABLE AS SELECT` -> 55000 `read is outside declared transaction dependencies`.
  - Fix (`b892ab6`, real implementation, no reject-0A000 fallback): the matview branch clears `view.Automatic` (A); `descriptorRelation` emits 55000 `has not been populated / use REFRESH` for an unpopulated matview (D); `tableShapedKind(ObjectTable||ObjectMaterializedView)` admitted across the index-set/write-policy/lifecycle/backfill/intent/job/mutation-policy gates (B); `populateObjectCommand` installs `populationMutationTargets{declared,fallback}` over `Environment.MutationTargets` and runs the nested INSERT...SELECT through `statementExecution{bind,prepareBound,bindingDependencies}` so the not-yet-published target resolves and the execution view carries the scan set the bound statement negotiates (C — also fixes `CREATE TABLE AS`); `partition_index`/`resolveIndexRoot` route a matview index to the ordinary `BindCreateIndex` path; `exec/modify` accepts a matview as a physical target. Depended on the columnar fix `91c69bd` (Selection row cap is logical, not physical).
  - Verify: `go test -count=1 -run 'MaterializedView|CreateTableAs' -v .` — all 8 pass (populated scan/columns/pg_matviews, WITH NO DATA 55000 + REFRESH, refresh picks up changes, index used by filtered scan, REFRESH CONCURRENTLY gate, `SELECT 1 AS a`, CTAS populated + WITH NO DATA).

## Verified non-blockers

- `internal/controlplane/schema/index_plan.go` `KeyLayout()` / `relational_policy.go` `cloneConstraintKeys` `panic(err)`: unreachable. Key layouts are validated by `model.NewDescriptor` before use, and the budgets cover the copy.

## Gate evidence

Gate G run on commit `b6fda3d` (worktree clean apart from the conformance
re-run instrumentation; corpus totals appended when `regress-corpus` completes).

- `go build ./...` → exit 0.
- `go vet ./...` → clean except 27 generated-scanner `scan.rl:NNN: unreachable
  code` lines (baseline, excluded).
- `govulncheck ./...` → `No vulnerabilities found.`
- `go run ./internal/tools/licensecheck` → exit 0 (no findings).
- `go run ./internal/tools/docgen -check` → exit 0 after regenerating
  `docs/reference/{configuration,sql-compatibility}.md` for the
  `aggregate_or_replace`/`session_state` feature ids (`b6fda3d`).
- `go generate ./internal/query/bind ./internal/query/builtin` → zero drift.
- `go get github.com/gosuda/supersql-alpha@b6fda3d` → resolves + downloads
  (module pinned by commit SHA; verified via SSH insteadOf for the private
  host).
- `go test -count=1 -short ./...` → 56 `ok`, 0 `FAIL`.
- `go test -count=1 -race -short ./...` → 56 `ok`, 0 `FAIL`, no `DATA RACE`.
- Fuzz smoke (30 s each): `FuzzEncodedBatchFraming` 6.84 M execs PASS,
  `FuzzDecodeMutation` 6.54 M PASS, `FuzzReverseMVCCVisibility` PASS,
  `FuzzPAXColumnDecoding` 2.64 M execs PASS — no crashes.
- `go test -count=1 ./...` (full) → 56 `ok`, 0 `FAIL` (root package 323 s).
- Conformance (C2): `TestPG184Differential` 114 steps, **0 mismatches**.
  Regression corpus: re-run in flight (`SUPERSQL_REGRESS_DUMP=/tmp/regressdump2`)
  — totals + zero-open-P1-clusters verdict appended on completion.
