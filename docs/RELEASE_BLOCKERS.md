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

- [x] **Per-statement latency grows with catalog size.**
  - Location: `internal/query/session/type_runtime.go` (declared-type definitions and routine discovery, now cached); `internal/query/session/routine_reentry.go` `catalogDiscoveryDependencies` (dependency-discovery walk, now cached); `schema.IndexPolicyProvider`'s declared-type key encoder (built a fresh runtime per snapshot — the dominant source, ~280 reads/`SELECT` and ~1692+BFS per `INSERT` — now shares a connector-level `session.DeclaredTypeCache` via `open.go`).
  - Evidence (HEAD 9dc2ab4, probe = Open + `db.Exec` loop): `SELECT` 57 ms empty catalog → 388 ms after 40 tables + 100 enums; `INSERT` 259 → 799 ms. Catalog reads per no-DDL statement: 24 empty → 5516 with 40 tables + 100 enums. CPU profile: ~48% in `ScanNamespace → Store.read → readPAXPoint → pread`.
  - Fix: three caches, all keyed by `txn.CatalogReadIdentity` (committed version, transaction overlay + owner, snapshot overlay) plus their other inputs, so a hit is served only for the exact catalog content the computation ran against. (1) Declared-type definitions per session (landed earlier: rebuilds 3 → 0, reads 5516 → 2969). (2) The dependency-discovery walk: the discovered dependency suffix is a pure function of catalog content, so it is cached per session; the LOCKS are still acquired on every statement — a probe view declares `base` + schema root and names the identity, a hit declares `base` + cached suffix under a fresh view and re-checks the identity under the held locks, and a commit landing between probe and lock changes the observed identity and falls back to a full walk. A hit never runs holding fewer locks than a fresh walk. (3) The declared-type routine BFS (and the key-encoder runtime): the discovered routine definitions are cached (per session; connector-level for overlay-free snapshots) and only the cheap resolver is compiled per statement — no snapshot is retained in a cached value. `CatalogReadIdentity.OverlayOwner` was added so equal identities never merge two transactions that staged the same number of catalog changes.
  - Result (identical probe, measured against clean HEAD in a worktree): catalog reads per no-DDL `SELECT` 2995 → 0 (empty 55 → 0); `SELECT` 209.7 → 45.4-55.9 ms loaded vs 34.5-40.9 ms empty (ratio 4.23 → 1.11-1.62, target ~2x met); `INSERT` 630.7 → 239.5 ms loaded, 183 → 20 reads on an empty catalog. Guard tightened to `loaded <= empty + 16` (both 0); forcing both caches to miss makes it fail. Every cache hit was instrumented to recompute fresh and compare (`reflect.DeepEqual`): 0 divergences over ~130 routine hits and ~34 discovery hits across the test runs.
  - Remaining (not a blocker): `INSERT` on an empty catalog ~150 ms/stmt, of which ~75-81% is `file.Sync` (33-34 durable syncs/stmt on darwin, where `os.File.Sync` is `F_FULLFSYNC`); ~14 syncs come from `writeDatabaseState` on every statement. Durability was intentionally not changed.
  - Verify: `go test -count=1 -run 'TestDeclaredTypeRuntime|TestCatalogDiscovery' -v .` (guard: rebuilds == 0, reads/stmt bounded by empty + 16; visibility tests cover in-txn DDL, ROLLBACK / savepoint, cross-session commits, temp objects, ALTER / DROP after cached state); `TestPG184Differential` 114 steps / 0 mismatches; `-race` on session + txn + catalog.

- [x] **`Close()` returns `storage corruption` after a longer session.**
  - Location: `internal/dataplane/storage/neosepia/compaction_levels.go` `selectLevelCompaction` (destination lookup); `internal/controlplane/schema/retention.go` `RetentionCoordinator.advance`.
  - Evidence (clean HEAD 9dc2ab4 and 1fae5ec): 150× `CREATE TYPE … AS ENUM`, `ALTER TYPE`, `SELECT`, then `pool.Close()` → `storage corruption`, 3/3 with a realistic clock. The error is returned by `pool.Close()` (`sql.DB.Close` runs the connector's `io.Closer` → `closeAll`, which joins the background maintenance goroutine's fatal error); the earlier cleanup discarded that return value, so it was invisible. With the default test clock (`now: 1000`) the same run returned `timestamp outside positive SI nanosecond range`.
  - Root cause: `selectLevelCompaction` chose the level-N+1 destination without checking the pass's `exclude` set (the seed and L0-extension loops did check it). A destination already rewritten earlier in the same `runMaintenance` pass was re-selected 18 times on one target; each re-selection ran `retainFragments`, linking another head fragment of the same source, so two level-1 fragments with the same real minimum key and different cuts coexisted and `validateLevels` correctly rejected them. The validator was right, the producer was wrong. The earlier `fragmentOccupancy` theory was disproved (3/3 still failing with it applied).
  - Fix: skip excluded names in the destination lookup (3 lines). Separately, `advance` returns nil without collecting when `retentionCutoff` returns `model.ErrTimestampRange` (the clock is younger than the retention window, so nothing is old enough to retire); other errors stay fatal.
  - Data: reopening after the failed close read back every row and enum, so no data loss was observed; the check fired on an in-memory replacement generation before any durable state write.
  - Why it stayed hidden: most root tests clone `testDirectory(t)`, a template bootstrapped with the default young clock (`now: 1000`); under a realistic clock the clone's stored timestamps no longer agree and the long-session compaction path is not reached (`TestCloseSucceedsAfterLongSessionWithRealisticClock` passes on unfixed HEAD when it uses the template, fails `storage corruption` from an empty directory, so it uses `t.TempDir()`).
  - Verify: `go test -count=1 -run 'TestCompactionExcludesRewrittenDestinationFromLaterIntervals' ./internal/dataplane/storage/neosepia` (fails on clean HEAD with `storage corruption`, deterministic, 4 s); `go test -count=1 -run TestRetentionSkipsCollectionWhileClockIsYoungerThanWindow ./internal/controlplane/schema` (fails on clean HEAD with `timestamp outside positive SI nanosecond range`); `go test -count=1 -run 'TestTypeAlterAdmitsCatalogSizedNamespace|TestDeclaredTypeRuntimeIsNotRebuiltPerStatement' .` now assert `pool.Close()` is nil and pass; `go test -count=1 -run '^TestCloseSucceedsAfterLongSessionWithRealisticClock$' .` (empty directory, realistic clock; end-to-end guard that depends on background maintenance timing: on clean HEAD it failed with `storage corruption` in 2 of 3 runs, with the fix it passed 6/6; the deterministic guard is the storage-level test above). `-race` on neosepia, txn, session, schema pass; `TestPG184Differential` 114 steps, 0 mismatches.

- [x] **`DROP TYPE` is rejected for every name form.**
  - Location: `internal/query/bind/type_declaration.go` `bindDropTypes`.
  - Evidence (clean HEAD 9dc2ab4): `CREATE TYPE d AS ENUM ('a')` then `DROP TYPE d`, `DROP TYPE public.d`, `DROP TYPE IF EXISTS d`, `DROP TYPE d CASCADE` each → `invalid DROP TYPE name` (corpus ×88).
  - Fix: the parser emits one `TypeName` node per object (not a `List`); `bindDropTypes` required `GetList()`. It now reads each object through `typeNameFromNode`. `IF EXISTS`, `CASCADE`/`RESTRICT`, multiple names and `2BP01` under RESTRICT already existed downstream and became reachable.
  - Verify: `go test -count=1 -run 'TestDropType|TestDeclaredTypeRuntimeDropAfterCachedState' -v . ./internal/query/bind` — all pass; on clean HEAD the same tests fail (`invalid DROP TYPE name`; RESTRICT case returns 42601, want 2BP01).

- [x] **`ALTER TYPE … ADD VALUE` fails with `type dependency namespace limit exceeded` once ~100 user enums exist.**
  - Location: `internal/controlplane/catalog/type_service.go` `TypeCascadeScanDependencies`.
  - Evidence (clean HEAD 9dc2ab4): 100 enums, then `ALTER TYPE e0 ADD VALUE 'z'` → `54000 type dependency namespace limit exceeded` (corpus ×37). The walk charged every namespace row against the statement's 64-descriptor mutation allowance (`open.go`).
  - Fix: the walk counts its population first (a no-retention pre-pass over the same spans) and fails with 54000 only if that exceeds the store's configured `Limits.Descriptor.MaxItems` (1024, the same field `NewDeclaredTypeResolver` bounds its population with). The per-statement `maximum` parameter was removed from `TypeCascadeScanDependencies` and its callers.
  - Verify: `go test -count=1 -run 'TestTypeAlterAdmitsCatalogSizedNamespace' -v .` (150 enums; fails on clean HEAD with the 54000 error) and `go test -count=1 -run TestTypeCascadeCeilingRejectsOverPopulation ./internal/controlplane/catalog` (the ceiling still rejects; disabling the check makes it fail). The root test also logs the close defect above.

- [x] **A second session's read blocks indefinitely on another session's open DDL transaction.**
  - Evidence (clean HEAD 9dc2ab4): session A `BEGIN; CREATE TYPE t AS ENUM ('s')`; session B `SELECT 's'::t::text` never returns (goroutine dump: `lockRegistry.acquireWithConflict` ← `Transaction.lockDependencies` ← `ReadView`). `lock_timeout` defaults to unbounded, as in PostgreSQL, but PostgreSQL's MVCC lets B fail immediately with `42704`, not wait.
  - Scope (static code reading at 11ce187, not executed): wider than one object. A plain ReadWrite statement with no declared dependencies binds under `catalogLayoutDependencies` (`internal/query/session/read_dependencies.go` ~L311-321), which takes `lockShare` on unbounded spans of all three catalog collections (`internal/dataplane/txn/transaction_read.go` `readView` → `lockDependencies`). Any uncommitted catalog-row write (`lockUpdate`, `transaction_insert.go` ~L298) therefore blocks every other session's ReadWrite statement, not only readers of `t`. Reverse direction: lock records are released only at transaction end (`transaction.go` ~L341-342), so an idle `BEGIN; SELECT 1` blocks other sessions' DDL. Wait is bounded only by ctx: `acquireWithConflict` honors `ctx.Done()`; `lock_timeout`, `statement_timeout`, `idle_in_transaction_session_timeout` all default to `0` (`internal/query/session/settings_values.go` ~L101-103). README and `docs/reference` do not describe the stall or these settings.
  - Verify: `go test -count=1 -run 'TestCatalogLockWait' -v .` — 55P03 under lock_timeout for SELECT behind uncommitted DDL, 57014 under statement_timeout and 55P03 under lock_timeout for DDL behind an idle transaction; the statement succeeds once the other transaction ends.
  - Decision (2026-10-11): documented as a known limitation (serializable-embedded catalog locking, README "Known limitations"), not an MVCC fix: non-blocking catalog reads would change the PCC/serializability contract (the lock is the only ordering between a catalog reader and an uncommitted catalog writer; the 55000 coverage check makes declared spans the only read permission; narrowing spans needs the binder's read set up front). Waits are bounded by `lock_timeout` (55P03), `statement_timeout` (57014), `idle_in_transaction_session_timeout` (25P03 on the idle session) and ctx deadlines; all default to 0.
  - Waiver: **approved** by repository owner (2026-10-14); documented in README "Known limitations" and verified via `TestCatalogLockWait`.

- [x] **`lock_timeout` is ignored for plain-Exec DDL.**
  - Location: `internal/query/session/execute_statement.go` `Transactions.RunStatement` (dispatch context). Prepared/named/cursor paths already wrapped the context with `txn.WithLockTimeout`.
  - Evidence (pre-fix, 11ce187 + test): A `BEGIN; SELECT 1` idle; B `SET lock_timeout='1s'; CREATE TYPE u AS ENUM ('s')` waited until the 5 s test context (57014) instead of failing 55P03 at 1 s; without a context it hung > 300 s. The same setting bounded `SELECT 1` at ~1.0 s.
  - Fix: one `txn.WithLockTimeout(ctx, …Resources().LockTimeout)` before the dispatch chain, covering every plain-statement branch.
  - Verify: `go test -count=1 -run 'TestCatalogLockWaitDDLBoundedByLockTimeout' -v .` fails on the pre-fix tree (`SQLSTATE "57014" after 5.000172791s, want 55P03 before 5s`) and passes after.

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

- [x] **Triage open Dependabot alerts.**
  - Evidence: GitHub reported 18 alerts on the default branch (9 critical, 2 high, 6 moderate, 1 low) against `github.com/jackc/pgx/v5 v5.7.6` (alerts #3, #4, #5) and indirect `golang.org/x/crypto v0.37.0` (alerts #1, #2, #6-#18).
  - Fix: Upgraded `github.com/jackc/pgx/v5` from `v5.7.6` to `v5.11.0` (`go.mod`, `THIRD_PARTY_NOTICES.md`), which fixes all `pgx/v5` advisories and completely drops the indirect `golang.org/x/crypto` requirement from `go.mod`.
  - Verify: `go run ./internal/tools/licensecheck` exits 0; `grep -c 'golang.org/x/crypto' go.mod` returns 0; `github.com/jackc/pgx/v5` is at `v5.11.0`.

- [x] **Module path `z.gfire.dev/supersql` is not resolvable.**
  - Evidence: `GOPROXY=direct go list -m z.gfire.dev/supersql@latest` fails with `lookup z.gfire.dev: no such host`; the code lives at `github.com/gosuda/supersql-alpha`. Consumers cannot `go get` the module.
  - Fix: module path changed to the hosting path `github.com/gosuda/supersql-alpha` (`go.mod:1`, every import); `z.gfire.dev` remains only in this file and the historical line in `internal/zpgparse/UPSTREAM`.
  - Verify: from an empty module, `GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=url.git@github-lmmt.com:gosuda/.insteadOf GIT_CONFIG_VALUE_0=https://github.com/gosuda/ GOPRIVATE=github.com/gosuda/supersql-alpha GOPROXY=direct go get github.com/gosuda/supersql-alpha@11ce187e60524fc7011a0bd2d58f561e7dce612f` then `go build` of a `main.go` importing the root package → resolves `v0.0.0-20261009073908-11ce187e6052`, build OK (2026-10-11).

- [x] **`docgen -check` fails on `main` (CI `docgen-drift` job red).**
  - Location: `docs/reference/{sql-compatibility,sqlstates,configuration}.md`.
  - Evidence (HEAD 11ce187): `go run ./internal/tools/docgen -check` → `docgen: 3 drifted files, 0 undocumented exported symbols`, exit 1. The committed `sql-compatibility.md` still says `features | 22` and omits `write_descriptor_expansion`, `datetime_fields`, `encoding_conversion` added in `63b091f`; the other two carry stale line numbers/counts. Gate G item 11 therefore fails on HEAD.
  - Fix: `go run ./internal/tools/docgen` and commit the output.
  - Verify: `go run ./internal/tools/docgen -check` exits 0.
  - Result: regenerated (with the package-doc and README overview fixes); `go run ./internal/tools/docgen -check` exit 0.

- [x] **`ALTER TABLE … ADD UNIQUE / PRIMARY KEY` on a table that already has an index panics the process.**
  - Location: `internal/query/bind/schema_ddl.go` `promoteTransactionalConstraintIndex` (`indexBinder := &binder{}` left `dependencySet` nil; `onlineSourceIndexes` → `binder.dependency` wrote to it).
  - Evidence (HEAD 11ce187): `panic: assignment to entry in nil map` on `ALTER TABLE tbl_include_unique1 add UNIQUE (c1, c2) INCLUDE (c3, c4)` (`index_including.sql:24`). It killed the regression process at schedule file 73/231 (`postgres184` run, 10277 s), which is why every corpus run since `63b091f` ended mid-schedule with no totals.
  - Fix: construct the binder with its dependency set.
  - Verify: `go test -count=1 -run '^TestAddUniqueConstraintOnIndexedTable$' .` passes; with `git stash push internal/query/bind/schema_ddl.go` it fails with the panic. A 230-file sweep (each file after `test_setup` in a fresh database) produced no panic.

- [x] **`ALTER TABLE … ADD UNIQUE / PRIMARY KEY` on a table that already has an index is rejected with 55000.**
  - Location: transactional constraint-index promotion (`promoteTransactionalConstraintIndex`) → schema job index-set validation (`internal/controlplane/schema/constraint_validation.go` `validationIndexSet`, `internal/query/exec/modify/options.go` `preflight`).
  - Evidence: after the panic fix, `CREATE TABLE p (a int, b int); CREATE INDEX p_b ON p (b); ALTER TABLE p ADD PRIMARY KEY (a)` (and `ADD UNIQUE (…)`) → `55000 index maintenance does not match table descriptor`. PostgreSQL 18.4 accepts both. The path never ran to completion before: it always panicked first.
  - Fix: `validationIndexSet` builds a filtered validation index set for the single newly created constraint index (`table.WithIndexes([]model.ObjectID{index.ID()})`), and `modify.Options.preflightConstraint` skips table-level index expansion count mismatch while `ConstraintTransaction != nil`.
  - Verify: `go test -count=1 -run '^TestAddUniqueConstraintOnIndexedTable$' -v .` passes (asserts `ALTER TABLE` success, `pg_constraint` row, and `23505` on duplicate `(c1, c2)`).

- [x] **Per-statement latency grows with committed history: run files accumulate and maintenance does not bound them.**
  - Location: `internal/dataplane/storage/neosepia` run set / compaction (`backend_maintenance.go` `runMaintenance` / `UncompactedRunFiles`, `compaction_levels.go` `selectTargetCompaction`, `compaction_prepare.go` `finishWriters`, `run_set_maintenance.go` `maintenanceTargets`), `maintenance.go` (`maintainOnce`).
  - Evidence (HEAD 11ce187 + this change, one database for the `postgres184` schedule): `runs/` file count 141 after `test_setup` → 554 after `numeric` → 2579 after `insert` → 3564 at `create_index`, 18 MB of data, 3578 open fds.
  - Fix: (1) `selectTargetCompaction` compacts fragmented single-level active SST runs (`len(files) >= m.limits.Level0CompactionTrigger`) even when `len(runs.Levels) == 1` and while the clock is younger than the retention window (`boundary <= 0`); (2) `finishWriters` closes only writers that exist (preserving inactive-less L0 compaction); (3) `maintenanceTargets` sorts targets by total file count descending so the most fragmented tables are compacted first within `MaxCompactionTasks`; (4) `maintainOnce` checks `UncompactedRunFiles()` rather than total `RunFiles()` so compacted single-run tables do not re-trigger no-op maintenance passes on every tick.
  - Verify: `SUPERSQL_SOAK=1 go test -count=1 -run '^TestCatalogSoakBoundedGrowth$' -v .` passes in 59.1s (`run_files` reduced from 110 to 95 after final compaction, reopen **32.5ms**); `go test -count=1 ./internal/dataplane/storage/neosepia/...` passes.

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


- [x] **`information_schema.sql_features`, `sql_parts`, `sql_sizing` always return zero rows.**
  - Location: `open_targets.go` (`CatalogFeatures`/`CatalogSQLParts`/`CatalogSQLSizing`), registered at `internal/query/catalogrel/registry.go`.
  - Fix: populated `embeddedSQLFeatures`, `embeddedSQLParts`, and `embeddedSQLSizing` in `open_targets.go` with the `embedded_pg18` SQL conformance and sizing inventory.
  - Verify: `go test -count=1 -run '^TestInformationSchemaSQLStandardsPopulated$' -v .` passes.

- [ ] **PostgreSQL conformance gates are skipped by default.**
  - Location: `regression_test.go` (`NEOSEPIA_POSTGRES_REGRESS=1`), `pg184_differential_test.go` (`SUPERSQL_PG184_DSN`).
  - Fix: both wired into CI (`pg184` job in `.github/workflows/ci.yml`, postgres:18.4 service). Differential gate result: `SUPERSQL_PG184_DSN=... go test -run '^TestPG184Differential$' -v .` → **114 steps, 0 mismatches** after `3a5cdd6` + `ff5b24b` (5 engine root causes: pg_typeof `any`-param, numeric typmod scale, spool/modify row budgets, domain ::text relabel + resolver propagation) + 2 harness fixes (DROP SCHEMA deadlock, diffScript step-1 column-count bug) + `pg184_regression_test.go` driver-surface pins.
  - Corpus triage (`SUPERSQL_REGRESS_DUMP` instrumentation `ea7c43a`, run on `6791dbc`): postgres184 corpus 50175 statements, 89 clusters, 27640 failed+unexpected. Failures are concentrated, not diffuse — dominant clusters: `53200 transaction resource limit exceeded` (15844, ~57%), `55000 read is outside declared transaction dependencies` (3827), `XX000 columnar batch / descriptor metadata budget` (~4500), `25P02 txn-abort cascade` (2305, downstream). The 5 `0A000`-without-manifest leaks were tagged with FeatureIDs in `fe70add` (`aggregate_or_replace`, `session_state`) → now `regUnsupported`.
  - Status: differential done (114/0). First-corpus (`postgres`, post-fix re-run on `aa86ee1`): pass 2152→**6001**, `53200`/`55000` clusters eliminated. The two dominant metadata-budget clusters (13983+10599) shared one root cause — `NewDeclaredTypeResolver` charged the whole catalog's declared-type metadata against a **single-descriptor** `MaxBytes=1 MiB`; fixed in `63b091f` (aggregate allowance = `perType*population`, still bounded by `MaxItems`) — and all 38 `0A000` leaks tagged (`write_descriptor_expansion`/`datetime_fields`/`encoding_conversion`, `63b091f`, manifest 22→25). `postgres184` corpus re-run in flight (on `aa86ee1`, predates `63b091f`).
  - Status at 11ce187 (2026-10-11): no corpus run has completed since `63b091f`. Last complete totals are pre-fix (`/tmp/regressdump2/postgres-clusters.txt`, corpus `postgres`: 51885 statements, pass 6001, failed 27820, unexpected_success 45, 160 clusters). Both later `postgres184` runs (`/tmp/regress_c2_run.log`, `/tmp/regress184.log`) stopped mid-schedule (`create_index_spgist` / `insert`) with no totals. The C2 triage rule (one BLOCKERS entry per cluster, zero open P1 clusters) has not been applied. The CI `pg184` regression step fails only on zero passes or unmanifested `0A000` leaks (`regression_test.go` ~L233-238), so it does not gate conformance. README "Known limitations" does not mention this item.
  - README "Known limitations" now states the conformance status. Corpus re-run on 11ce187 started 2026-10-11 (`/tmp/regress_11ce187.log`, dump `/tmp/regressdump3`); totals and C2 cluster triage pending its completion.
  - Status 2026-10-12: the mid-schedule stops were the `ADD UNIQUE` panic above (fixed), not timeouts. Comparison with `../supersql`: identical `parallel_schedule` (231 files) and `sql/` for both corpora, and the same statement split and classification. The differences are the dump instrumentation and five extra manifest ids here. Neither repo excludes any file; supersql's pre-`42db658` runner excluded 93 files by name (83 embedded + 10 platform), which PLAN.md:162/504 removed on purpose. Measured per file (each after `test_setup` in a fresh database): no panic, peak RSS ≤ 109 MB, and PostgreSQL's deliberately heavy files are cheap here (`infinite_recurse` 0.2 s, `tuplesort` 19 s, `*_parallel` < 2 s). So no file is excluded for resource use. The slow files (`alter_table`, `inherit`, `plpgsql`, `index_including`, `create_index`, …) are slow because of engine write and read latency, tracked in the P1 run-accumulation item. Harness changes: the 18.4 reference corpus runs by default and the auxiliary corpus runs nightly in CI (`SUPERSQL_REGRESS_CORPORA`); each file runs in its own session (pg_regress semantics); `SUPERSQL_REGRESS_FILES` selects files; per-file time, run-file count, slow statements, and maintenance/`Close` errors are logged. A complete reference-corpus run has not finished yet: it is bounded by the run-accumulation blocker (≈2.9 h for the first 73 files).

- [x] **`go vet` lostcancel warnings (possible context leak).**
  - Location: `internal/dataplane/txn/locks.go` (`acquireWithConflict`), `internal/locks/advisory.go` (`acquire`). The `cancel` var was declared early; its only use was a `defer` registered *before* the `context.WithTimeoutCause` assignment, which `lostcancel` could not connect.
  - Fix: `defer func() { stopWait() }()` now registered on the line right after each `WithTimeoutCause` (inside the guard that runs at most once). Also fixed 6 `copylocks` findings (`bind/function_operator.go`, `function_window.go`, `type_declaration.go`, `session/statistics_command.go`) by `proto.Clone` instead of struct copies.
  - Verify: `go vet ./... 2>&1 | grep -v '^#' | grep -v 'scan\.rl:[0-9]*: unreachable code$'` prints nothing (remaining baseline: 27 generated-scanner `unreachable code` lines in `internal/zpgparse/internal/neoparse/scan.rl`).

- [x] **PL/pgSQL `%TYPE` in routine signatures is a deliberate upstream superset.**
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


- [x] **README overview still describes a registered driver and storage names that do not exist.**
  - Location: `README.md:25`, `:62` (`Go database/sql Driver ("supersql")`), `:48-49` (`<gen>.<run>.active.sst`, `<gen>.<window>.inactive.sst`), `:52` (`Generation Manifest (NSRUN001)`).
  - Evidence: no `sql.Register` in the repo and README §7.1 itself says `sql.Open("supersql", …)` is rejected; `NSRUN001` appears nowhere in code; compaction writes `f-<task>-<n>.active.sst` (`internal/dataplane/storage/neosepia/compaction_fragments.go:43`). The earlier README-drift fix covered §3.1 and VACUUM only.
  - Fix: describe `OpenConnector` + `sql.OpenDB` and the real file names (see `docs/reference/storage-format.md`).
  - Verify: `grep -nE 'NSRUN001|Driver \("supersql"\)|<gen>\.<run>' README.md` prints nothing.
  - Fix applied: overview box and §2 table now name `OpenConnector`/`sql.OpenDB`, `c-<tid>-<n>.{active,inactive}.sst` and the base manifest `NSBASE03`; the Verify grep prints nothing.

- [x] **Row-Level Security (RLS) policy state is not cleaned up on `DROP TABLE` / `ALTER TABLE RENAME`, and `SubLink` subqueries / `INSERT ... ON CONFLICT DO UPDATE` / `pg_policies` / `pg_roles` bypass or lack RLS integration.**
  - Severity: **P1**
  - Location: `rls.go` (`capturePreDDLRLSTables`, `afterDDLStatementForRLS`, `rewriteExprSublinksForRLS`, `rewriteFromClauseRLSCatalogs`, `rewriteSelectForRLS`, `rewriteStatementForRLS`), `open.go` (`execStatement`).
  - Evidence: (1) `DROP TABLE t` leaves stale RLS policies for `"public.t"` in `rls.state.Tables`, so a recreated table `t` unexpectedly inherits prior policies; `ALTER TABLE t RENAME TO t2` fails to migrate the key in `rls.state.Tables`. (2) `rewriteSelectForRLS` only inspects `FromClause`, `WithClause`, `Larg`, and `Rarg`, so scalar subqueries in `TargetList` or `EXISTS (SELECT 1 FROM rls_tbl)` in `WhereClause` bypass RLS `USING` predicates. (3) `INSERT INTO t ... ON CONFLICT DO UPDATE` only applies the `INSERT` `WITH CHECK` predicate and does not enforce the `UPDATE` `USING` and `WITH CHECK` predicates. (4) Multi-tenant ORMs inspecting `pg_policies` or `pg_roles` fail when RLS is active.
  - Fix: (1) `capturePreDDLRLSTables` + `afterDDLStatementForRLS` clean up `rls.state.Tables` on `DROP TABLE` and migrate table keys on `ALTER TABLE ... RENAME TO ...` / `SET SCHEMA`. (2) `rewriteExprSublinksForRLS` recursively walks expression trees (`SubLink`, `BoolExpr`, `AExpr`, `FuncCall`, `CaseExpr`, etc.) across `SELECT`/`UPDATE`/`DELETE`/`ON CONFLICT` to enforce RLS inside subqueries. (3) `rewriteStatementForRLS` conjoins the `"update"` `USING` predicate onto `OnConflictClause.WhereClause` and combines `"insert"` + `"update"` `WITH CHECK` predicates. (4) `rewriteFromClauseRLSCatalogs` synthesizes `pg_policies` and `pg_roles` inline `RangeSubselect` relations when RLS is active.
  - Verify: `go test -count=1 -run '^(TestMultiTenantGUCAndRowLevelSecurity|TestRLSProductionCompleteness)$' -v .` passes.

- [x] **ORM / `database/sql` transactions requesting weaker isolation (`READ COMMITTED` / `REPEATABLE READ`) have no SQL-standard upgrade compatibility mode.**
  - Severity: **P2**
  - Location: `connector.go` (`BeginTx`, `compatIsolationEnabled`, `rewriteCompatIsolation`).
  - Evidence: Standard Go ORMs (GORM, Ent, sqlx helpers) frequently call `db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})` or `SET LOCAL transaction_isolation = 'read committed'`. While the strict `embedded_pg18` profile rejects weaker isolation with `0A000` by default (`gates_test.go`), SQL-92 / PostgreSQL permit upgrading weaker isolation levels to `SERIALIZABLE`. Without an opt-in session/database GUC (`supersql.compat_isolation = 'on'` or `app.allow_weaker_isolation = 'on'`), applications cannot run unmodified ORM transaction helpers.
  - Fix: When `supersql.compat_isolation = 'on'` (or `app.allow_weaker_isolation = 'on'`) is set on the session, `BeginTx` and SQL `BEGIN ISOLATION LEVEL ...` / `SET TRANSACTION ISOLATION LEVEL ...` transparently upgrade `READ UNCOMMITTED`, `READ COMMITTED`, and `REPEATABLE READ` requests to `SERIALIZABLE`. Default strict behavior (`0A000`) remains unchanged when not enabled.
  - Verify: `go test -count=1 -run '^(TestSerializableOnlyIsolation|TestCompatIsolationUpgrade)$' -v .` passes.

- [x] **`README.md` §10 ("Known Limitations") and §7.2 drift from current `information_schema`, Custom GUC, and Row-Level Security support.**
  - Severity: **P2**
  - Location: `README.md` (`§7.2`, `§10`), `docs/RELEASE_BLOCKERS.md`.
  - Evidence: `README.md:351` still claims `information_schema.sql_features`, `sql_parts`, `sql_sizing` return zero rows (fixed in `open_targets.go`), and omits Custom GUC (`prefix.name`) and Multi-Tenant RLS (`ENABLE/FORCE ROW LEVEL SECURITY`, `CREATE POLICY`, `SET [LOCAL] ROLE`) from §7.2.
  - Fix: Updated `README.md` §7.2 with Multi-Tenant Security & Session GUC documentation and removed the obsolete `information_schema.sql_* return zero rows` limitation from §10.
  - Verify: `go run ./internal/tools/docgen -check` exits 0 and `grep -n 'return zero rows' README.md` prints nothing.

## Verified non-blockers

- `internal/controlplane/schema/index_plan.go` `KeyLayout()` / `relational_policy.go` `cloneConstraintKeys` `panic(err)`: unreachable. Key layouts are validated by `model.NewDescriptor` before use, and the budgets cover the copy.
- `internal/zpgparse/internal/neoparse/semantic_values.go` invariant panics (L115, L138, L265, L288): reached only if a grammar rule yields a value or keyword outside the tables. No recover on the public parse path (`session/parse.go` → `zpgparse.ParseExtended` → `neoparse`), so reachability was probed: a 3-minute fuzz of `zpgparse.Parse`/`ParseExtended` (2.1 M execs, 970 interesting inputs) found no crasher. Session options (AllowSystemTime, AllowOnlineDDL) were not fuzzed.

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

Status at 11ce187 (2026-10-11, static check only): the evidence above is for `b6fda3d`; 10 commits have landed since, including storage and session fixes. On HEAD: `go build ./...` exit 0; vet gate prints nothing; `go run ./internal/tools/licensecheck` exit 0; `go run ./internal/tools/docgen -check` exit 1 (see P1 above); `gh auth status` → not logged in, so Dependabot state is unknown. Gate G has to be re-run in full on the release-candidate commit; plan item 6 asks for 10 min per fuzz target (recorded above: 30 s).
After the 2026-10-11 fixes: `docgen -check` exit 0; see the `lock_timeout` entry for the new regression tests.
