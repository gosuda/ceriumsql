## Current integration — 2026-11-26

Published head `3c587356722c56374ccdd20fa3938a9edde21552`, tree `f8892bc6dc180e6a95b741c5d65194fa5d5ea864`, integrates actual main `0a73924fee87b744c9a25da84b1ee170d16ee18a`. This is an additive two-parent commit whose first parent is the previously verified PR head `bb45d5d2f2cf7f9a75506963df652897817756f7`. The maintained branch was updated without force after the complete native proof passed and fresh raw head/main checks matched.

Native Git reconstructed the exact candidate tree and verified every preserved blob: 34 main-only paths, 37 feature-only paths, and three overlap resolutions in `.github/workflows/ci.yml`, `bootstrap.go` and generated `docs/reference/sqlstates.md`. The integration keeps main's complete transaction-aware worker-capacity policy, every published cursor/COPY fix, and the five previously reviewed baseline rows byte-for-byte. The CI still has seven jobs and includes main's additional `pgwire` and `internal/query/session` race coverage.

### Exact-source native verification

[Private Depot run 45867162825](https://github.com/gosuda/supersql-alpha/actions/runs/45867162825), job `140072845396`, completed successfully on `depot-ubuntu-24.04-8`. Immutable producer: `950973cc5321a2810a9f5cd00ed87bdd90564d3e`.

- All 36 required decisions matched their actual command exits: CGO-disabled build, modules, license, short tests, expanded race suite, full tests, docgen check and regeneration, code generation, whitespace, and final source cleanliness.
- Raw vet exited 1 for exactly the 27 permitted generated `scan.rl` unreachable-code diagnostics; no other diagnostic was accepted.
- The actual CI command checked all 29 committed PostgreSQL 18.4 baselines without an update flag and left them unchanged. All thirteen aggregate success/failure/cancel/skip controls behaved as required.
- The PostgreSQL 18.4 differential, pinned govulncheck, actionlint with ShellCheck, and all four authentic 30-second fuzz targets passed.
- The native PostgreSQL cursor oracle and focused cursor/COPY tests passed. All three isolated mutation controls exited 1 as intended, and restored source passed again. Final tracked and untracked source checks were clean.

Artifact: `15142985531`; ZIP SHA-256 `240bf2f38cd2ded7161011aa8b71476f7380b1e91140957aa8e8662e5e32180b`. GitHub artifact metadata and the upload log agree on this digest; the ZIP was not separately downloaded by the connector. The artifact expires December 10. The [private completed checkpoint](https://github.com/gosuda/supersql-alpha/blob/e241e7862d50b9aa1141135b86c6d702b4d2a0a7/ci-tools/supersql-pr15-integration-checkpoint.json) preserves every result, command exit/timing, identity, previous failure and drift. The [complete decoded job log](https://github.com/gosuda/supersql-alpha/blob/e241e7862d50b9aa1141135b86c6d702b4d2a0a7/ci-tools/supersql-pr15-final-proof.log) is retained privately beyond the artifact retention period. Its SHA-256 is `9dda05e2996c6ce555ebc97c7f4476464977e0b216ec615343aba4ebae6df73b`. The owned temporary proof workflow was retired additively in that same evidence commit.

At the 17:43:01 UTC postpublication snapshot, actual main was unchanged and GitHub reported the PR mergeable. The separately triggered [ordinary PR CI run 45870008962](https://github.com/gosuda/supersql-alpha/actions/runs/45870008962) and Devin Review were still pending; the native proof above is the completed exact-source verification.

### Base movement and retained limits

The earlier candidate `da4a9ac71377b951505dcf360ce71c5ac92e89ad` against main `a7727a1acec441a9f803c290211c3b4086530607` passed [private run 45863283427](https://github.com/gosuda/supersql-alpha/actions/runs/45863283427), but it was never published because main advanced again. The current head was independently reconstructed and fully rerun against `0a73924f`; the earlier success was not reused as current evidence.

All 29 baseline totals remain: 5,141 statements; 2,292 pass, 393 expected errors, 560 unsupported, 779 dependent, 772 client commands, 49 unexpected successes and 296 failed statements. No further baseline rows were changed. The full unratcheted corpus remains manual, and passing the committed baseline check does not mean full PostgreSQL conformance. The five-row authorization triage and historical source-specific results remain below.

---

## Actual-main integration — 2026-11-26

The PR conflicted with actual main `d3aa730b81489cb8226ff02d8a8bc01b73ee12f6`. The integration preserves the PR's populated-fixture, failed-cursor and baseline-check behavior together with main's role-aware catalog scans and atomic statement handling.

The genuine two-parent merge is `a71dd7906ba9f6f5ec8eb2b9515c91e9e18f7536` (parents `bfc1ad96d53921d93115b9208d87da280ed240af` and `d3aa730b81489cb8226ff02d8a8bc01b73ee12f6`). Its only overlap resolutions are `internal/query/session/cursor.go` and generated `docs/reference/sqlstates.md`; native Git reconstruction verified the exact merge tree and preserved all 119 main-only paths and 38 feature-only blobs. The final one-parent follow-up is `bb45d5d2f2cf7f9a75506963df652897817756f7`, tree `cbc5df79a70193d6eb1f28f753bc001fa7aa8c92`.

### Five inherited operator outcomes

The first complete integration run, [45854264211](https://github.com/gosuda/supersql-alpha/actions/runs/45854264211), failed the committed-corpus ratchet on exactly five outcomes in `alter_generic`. Every other required gate passed. [Native triage run 45858507873](https://github.com/gosuda/supersql-alpha/actions/runs/45858507873) compared the exact main and merge candidate, with source restored afterward.

Both revisions reject the corpus's SESSION AUTHORIZATION and ALTER OWNER setup as unsupported (`0A000`, feature `authorization`), leaving `current_user=embedded`. Consequently, these five operator statements execute as the owner on both revisions:

| Corpus SQL line | Previous recorded outcome | Verified outcome |
| --- | --- | --- |
| 185 | failed | pass |
| 186 | failed | pass |
| 190 | failed | pass |
| 194 | failed | pass |
| 198 | expected_error | unexpected_success |

The follow-up changes only these five rows in `testdata/postgres184/baseline/alter_generic.txt`. It records line 198 as compatibility debt. A separate real SET ROLE non-owner check is denied with `42501`; the owner succeeds, matching the live PostgreSQL 18.4 oracle. Production authorization logic is unchanged.

### Final native verification

The exact final head and tree passed [native Depot run 45859792968](https://github.com/gosuda/supersql-alpha/actions/runs/45859792968), job `140047522725`, produced by `016bc236d23309c397a07bd782b37db6c58255b1`.

- All 36 required gate decisions were accepted: CGO-disabled build, module download, license, short tests, required race tests, full tests, docgen check and regeneration, code generation, source cleanliness and whitespace.
- The actual CI command checked all 29 committed baselines without an update flag. All thirteen aggregate success/failure/cancel/skip controls behaved as required.
- The live PostgreSQL 18.4 differential, pinned govulncheck, actionlint with ShellCheck and all four 30-second fuzz targets passed.
- The cursor/COPY tests passed, all three negative controls failed as intended, and restored source passed again. Final tracked and untracked source checks were clean.
- Raw vet exited 1 for exactly the 27 permitted generated `scan.rl` unreachable-code diagnostics; no other diagnostic was accepted.

Final baseline totals: 5,141 statements; 2,292 pass, 393 expected errors, 560 unsupported, 779 dependent, 772 client commands, 49 unexpected successes and 296 failed statements.

Evidence artifact: `15138547825`, ZIP SHA-256 `fd8c87c650160c9d2d1b21eb6a2c361a30a7c1275df0a5c4f2d16bb494f43d7c`. Artifact retention expires December 10; complete identities, command exits/timings, limits, initial failed result and triage remain in the [private completed checkpoint](https://github.com/gosuda/supersql-alpha/blob/11834d025d07a8d6eab0a93ca35ec4a4fe44ae2b/ci-tools/supersql-pr15-integration-checkpoint.json).

The maintained branch was updated without force only after fresh head/main checks. At the 16:48:01 UTC publication snapshot, GitHub reported the PR mergeable against `d3aa730b`. The new [ordinary PR CI run 45862061572](https://github.com/gosuda/supersql-alpha/actions/runs/45862061572) and review were still pending at the publication snapshot. Both completed private probe workflows were retired additively, with immutable producers and evidence retained. The integration branch was subsequently reused additively for the separately identified a7727a1a follow-up above.

The full unratcheted corpus remains manual. Passing the committed baseline check does not mean full PostgreSQL conformance; unsupported, failed and unexpected-success outcomes remain visible. The earlier results and compatibility counts below describe their stated historical source heads.

---

## Problem

The PostgreSQL 18.4 shard previously ran setup with empty fixture tables. That masked cursor failures, and the committed corpus baselines were not exercised on pull requests. A failed holdable cursor also caused COMMIT to discard writes that had survived savepoint recovery.

## Changes

- Load the corpus's declared local COPY fixtures, preserving optional column lists and WHERE clauses. Missing declared fixtures fail; unsupported declarations remain visible.
- Keep failed cursors unusable after savepoint rollback. At commit, close and remove already failed holdable cursors while still propagating materialization errors from healthy cursors.
- Pin the actual portals_p2 regression to four workers and verify all thirteen cursors and their result rows.
- Check every committed PostgreSQL 18.4 baseline in the existing full-test job. The reduced CI still has seven jobs, and the full unratcheted corpus remains manual.
- Preserve the strict join-key guards, planner-capacity floor, psql continuation handling and dependent-error classification.
- Integrate actual main `f5c56a95f69639c16c711cdbe4f4c4f7f719c407` additively, preserving both change sets and regenerating no baseline to conceal a failure.

## Prior verification

Frozen source `bfc1ad96d53921d93115b9208d87da280ed240af`, tree `06693b5cba45fe9f19f7825298e9398d86709fd6`, passed [native Depot run 45825634773](https://github.com/gosuda/supersql-alpha/actions/runs/45825634773), job `139928942250`.

- PostgreSQL 18.4 itself confirmed the cursor oracle: failed FETCH 55000, recovered COMMIT 00000 with the earlier insert retained, missing failed cursor 34000, and a genuine materialization error 22012 with its insert rolled back.
- The restored source passed formatting and all focused cursor/COPY tests. Three independent controls failed as intended: the previous failed-cursor commit behavior, suppressing a healthy cursor's materialization error, and the previous COPY resolver each exited 1.
- CGO-disabled build, module download, license check, full short tests, full race tests, generated-document check, generation/source cleanliness, whitespace and actionlint passed.
- Raw vet exited 1 for the existing generated scan.rl diagnostics. The repository's prescribed diagnostic filter accepted exactly those 27 diagnostics and no others.
- The actual new CI command checked all 29 committed corpus baselines without an update flag and left them unchanged.
- All thirteen aggregate controls behaved correctly: the all-success case passed, while failure, cancellation and skipping of each prerequisite were rejected.

Evidence artifact: `15120706926`, ZIP SHA-256 `7c6bb590cfbaad54b66818c51a7c4fc68755114c508c100b049989e6d359a107`.

## Prior recorded compatibility limits

The populated baseline check covers 5,141 statements: 2,288 pass, 394 expected errors, 560 unsupported, 779 dependent, 772 client commands, 48 unexpected successes and 300 failed statements. These last two categories are recorded compatibility debt; passing the baseline check is not full PostgreSQL conformance.

The original populated-baseline and four-worker controls remain preserved in [run 45818283586](https://github.com/gosuda/supersql-alpha/actions/runs/45818283586), artifact `15116712007` (ZIP SHA-256 `a2e7e3eff355fcc5cc62b74e0c0cad0ccb01608d51814b23d0fb0adf035e89c7`). Original no-update baseline proof: [run 45816921010](https://github.com/gosuda/supersql-alpha/actions/runs/45816921010), artifact `15115333851` (ZIP SHA-256 `7358eac13de735ba4b58442742e9a547444f8ca7c06dc4a3973432823c69350b`). The prior initial verification stopped at a stale expected-head value in its helper; its corrected run reran the required gates.
