## What this follow-up fixes

Restore correlated percentiles whose direct fraction is an outer grouping key, recognize error expectations after a standalone psql `\g`, and honor effective MAINTAIN grants for supported ANALYZE, ordinary REINDEX TABLE/INDEX and LOCK commands.

PR CI remains the exact, SHA-256-guarded **29-file selection**. All **231 saved baselines** and the ordered manual corpus remain available; adding a manual baseline does not expand the ten-minute PR check.

**Remaining limitation:** MAINTAIN delegation for REFRESH MATERIALIZED VIEW is still unresolved. The current stored-view representation lacks complete occurrence binding identities, so adding an owner role switch alone would not preserve PostgreSQL's semantics. Both REFRESH implementation files remain unchanged. The reviewer resolved the MAINTAIN thread after confirming the ANALYZE/REINDEX repair; that external resolution does not close the separate REFRESH implementation gap.

## Current revision and integration

Published `827a2b1dba61a2e66ec1cd33a9353f626f5a3f30`, tree `09a2f8e4060ef97232af444b110c79dedf2f8a32`, by an additive update from `43ddc7f6`. Fresh raw main remained `27c6eab8`, and GitHub reported the PR mergeable. The exact source and final baseline gates have passed; ordinary PR-event CI is recorded separately below.

The candidate preserves publication `43ddc7f6d60db6f2f53aee6d11d5b03e1eba280d` and actual main `27c6eab8c96c50564f15f76574bad1914f8d83c3`. The genuine current-main integration is `8ae3f651829f4d591f02bdf071d384eacf31dec9`; the verified maintenance/echo and grouped-direct payloads are combined in `a2d7904f975b79b7cef54c11db79f964169ae300`. Native Git reconstructed the exact merge tree. No force update, rebase, or PR merge is used.

## Changes

- **Grouped direct arguments:** preserve grouped slots and their subquery captures for once-per-group direct expressions, while retaining per-row input substitution for aggregate arguments, FILTER and ORDER BY. The optimizer retains direct-expression dependencies, and physical subplan validation uses the corresponding execution phase. The reported percentile returns `15`; the permanent scope fixture retains its original 32 cases and adds 13 native-verified cases.
- **MAINTAIN, completed scope:** use the existing ACL machinery for direct, inherited and PUBLIC grants; preserve revocation behavior and unrelated DDL ownership requirements. The permission applies to supported ANALYZE, ordinary REINDEX TABLE/INDEX and all eight LOCK modes. Untargeted ANALYZE writes granted user-column statistics and leaves ungranted user-column statistics absent.
- **Standalone query sends:** allow the exact physical output line `\g` to terminate an echo only when that is the actual next split client unit. Keep semicolon matching and SQL lexical shielding. Inline text, `\gset`, `\gexec`, longer prefixes, arguments and diagnostic false starts do not gain this boundary.
- **Current-main integration:** retain the new regression preamble helper and independent CI-result guards while preserving the feature's bounded scheduling and required aggregate.

## Four measured baseline corrections

| Baseline key | Before | After | Evidence |
|---|---|---|---|
| `errors:285#1` | failed | expected_error | The same native and embedded `42601` after standalone `CREATE TABLE` / `\g` is now classified correctly. |
| `privileges:2066#1` | failed, `42501` | pass | ANALYZE after MAINTAIN grant. |
| `privileges:2070#1` | failed, `42501` | pass | REINDEX TABLE after MAINTAIN grant. |
| `privileges:2071#1` | failed, `42501` | pass | REINDEX INDEX after MAINTAIN grant. |

Only those four buckets in two files change. The other **1,409 rows** in those files, **229 other baseline files**, and **seven shared-context differences** are preserved. The [immutable attribution receipt](https://github.com/gosuda/supersql-alpha/blob/55736100bcbea979c1555872faa1bd97103ca213/reviews/supersql-pr15-r25/four-baseline-rows.json) records the keys, exact SQL, hashes and native provenance.

The paired original and candidate commands for `errors`, `privileges` and `aggregates` both actually exited **1** because their strict checks also encounter preserved context differences. They are attribution observations, not a strict overall manual-corpus pass. There were no aggregate outcome changes and no additional equal-bucket SQLSTATE or expected-error changes.

## Verification

[Combined Depot run 45933328603](https://github.com/gosuda/supersql-alpha/actions/runs/45933328603), job `140290728968`, completed **successfully** on `depot-ubuntu-24.04-4` against source `a2d7904f`, tree `7f7c31c1ed36fba7086472e3809dc8971f8c2d14`.

All **37 required source decisions** are accepted with actual exits: CGO-disabled build, modules, license, short and full tests, expanded race tests, generation and clean-source checks, PostgreSQL 18.4 differential, pinned govulncheck, four 30-second fuzz targets, actionlint/ShellCheck, and all 13 aggregate success/failure/cancel/skip controls. Raw vet exited 1 only for the 27 allowed generated `scan.rl` unreachable-code diagnostics; the negative aggregate controls intentionally exit 1. The actual unchanged 29-file CI shell passed in **91.20 seconds**.

Combined artifact `15170805150`, ZIP SHA-256 `642a6cfd7832e8b2a0937e1d0215a7f52f46e7d40a58a65c4c919ba48744f9e9`. The [complete source log](https://github.com/gosuda/supersql-alpha/blob/55736100bcbea979c1555872faa1bd97103ca213/reviews/supersql-pr15-r25/combined-job.log), [command receipts](https://github.com/gosuda/supersql-alpha/blob/55736100bcbea979c1555872faa1bd97103ca213/reviews/supersql-pr15-r25/combined-required-results.json), and [paired outcome summary](https://github.com/gosuda/supersql-alpha/blob/55736100bcbea979c1555872faa1bd97103ca213/reviews/supersql-pr15-r25/combined-corpus-summary.json) are retained independently of artifact expiry.

**Final baseline-only proof [45937139839](https://github.com/gosuda/supersql-alpha/actions/runs/45937139839) passed**, job `140302842767`, producer `55736100bcbea979c1555872faa1bd97103ca213`. It authenticated all three input archives, verified all **3,208 non-baseline blob/mode entries** are unchanged, and reconstructed the four row changes with every other row preserved. All ten current commands exited 0, including docgen check/regeneration, code generation, whitespace and clean-source checks. The actual 29-file shell passed in **74.66 seconds**; strict `errors` with the same `test_setup` preamble passed in **3.15 seconds**. All **39 combined required decisions** are accepted with exact provenance; the heavy source-gate decisions are carried forward only after complete non-baseline equality.

Final artifact `15170708944`, ZIP SHA-256 `ce29de1f7fd21de64f048170d4b3981779b4d4a6ba3818c3124f8fc38bfc2dbd`; the API digest matches the upload log. This verifies the current revision for publication. It does not claim all review findings are resolved or that the full manual corpus is green.

**Ordinary PR-event CI:** [45937748727](https://github.com/gosuda/supersql-alpha/actions/runs/45937748727) completed **successfully** on the exact published head at 04:12:10 UTC on 27 November 2026. All seven jobs passed: build/vet, full tests, race detector, PostgreSQL differential, fuzz smoke, govulncheck, and the final differential/regression aggregate. GitHub's synthetic merge `70ca7fd14b49132900622c296680af39096ac9c3` has the exact tested tree `09a2f8e4060ef97232af444b110c79dedf2f8a32`.

### Native controls and retained failed runs

- [Maintenance/echo focused proof 45930940622](https://github.com/gosuda/supersql-alpha/actions/runs/45930940622) passes candidate and race tests and reproduces both original-source failures. It authenticates **86 unchanged maintenance steps**, verifies **11 revised ANALYZE steps live** against PostgreSQL 18.4, and authenticates **eight ordered standalone-send outcomes**.
- [Grouped-direct execution 45931389419](https://github.com/gosuda/supersql-alpha/actions/runs/45931389419) passes 14 native contracts, reproduces ten mismatches under original-source mutation, and passes restored controls, 45 scope cases, 10 scan cases and all changed-package race tests. That workflow remains **failure** because final identity/cleanup omitted two generated docs. [Completion 45932481650](https://github.com/gosuda/supersql-alpha/actions/runs/45932481650) authenticates every compiled/test byte, adds exactly four generated line-reference edits, and verifies generation and restoration. The [terminal receipt](https://github.com/gosuda/supersql-alpha/blob/275da2c3c2bbb6ab28490cd33b4c1808cef12b01/ci-tools/supersql-grouped-direct-r25/terminal.json) preserves all rejected and failed stages.
- The [focused checkpoint](https://github.com/gosuda/supersql-alpha/blob/c0baf15dc26d1cbf948a8610af0f22b85656e1c7/reviews/supersql-pr15-r25/checkpoint.json) preserves failed run `45929889036` and its raw maps. The corrected fixture targets `attname = 'n' AND NOT inherited`; it does not relabel the original observation as passing.

## Remaining limits and earlier work

A new [planner-budget review finding](https://github.com/gosuda/supersql-alpha/pull/15#discussion_r4715578113) is under investigation on this published head: repeated direct-argument classification can exhaust the operand budget for wide percentile reports. It was outside the completed native witness set and is not claimed fixed by the passing runs above. The reviewer resolved the prior MAINTAIN finding; the REFRESH implementation gap below remains separately documented.

The existing embedded `pg_stats` view exposes a hidden row-identity entry that native PostgreSQL omits. Revoked explicit ANALYZE retains the earlier policy difference: native PostgreSQL warns and skips; SuperSQL returns `42501`. Neither is claimed fixed.

The [REFRESH assessment](https://github.com/gosuda/supersql-alpha/blob/1babed4a1b1184d04b607dd29b3742e4fd4b3442/ci-tools/supersql-grouped-direct-r25/refresh-binding-assessment.md) records the owner/search-path observations and the missing stored-binding contract. A future fix needs a versioned identity representation and an explicit policy for existing version-1 definitions; dependency-set equality or a caller-derived search path is insufficient.

The prior verified `43ddc7f6` publication covered JSONPath time-zone/ISO formatting, bounded CI scheduling, `\gset` and aligned-echo boundaries, scan-plan lifetime and aggregate ownership, role dependencies, and cursor abort coverage. Its 171-row attribution, failed-run history, successful ordinary CI, and retained compatibility limits remain in the [historical checkpoint](https://github.com/gosuda/supersql-alpha/blob/84489a3916f84c4ca6e7ca5e6a04b9bafc42fe03/ci-tools/supersql-pr15-final-r24/checkpoint.json) and [preserved prior PR body](https://github.com/gosuda/supersql-alpha/blob/7a32a1d48c092e309e403d633f7309418a66a19d/reviews/supersql-pr15-r25/publication/pr-body-before-current-followup.md). Those proofs remain tied to their recorded historical trees. The exhaustive ordered manual corpus has not been rerun.
