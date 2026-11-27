## Current-base review follow-up

**Publication draft: combined verification is still running.** The isolated candidate is `a2d7904f975b79b7cef54c11db79f964169ae300`, tree `7f7c31c1ed36fba7086472e3809dc8971f8c2d14`. It preserves the prior publication and integrates actual main `27c6eab8c96c50564f15f76574bad1914f8d83c3` through the genuine two-parent integration `8ae3f651829f4d591f02bdf071d384eacf31dec9`. The maintained PR head is still `43ddc7f6d60db6f2f53aee6d11d5b03e1eba280d`; no new maintained publication or thread resolution is claimed here.

### Follow-up changes

- **Grouped direct aggregate arguments:** preserve grouped slots and their subquery captures for once-per-group direct expressions, while retaining per-row input substitution for aggregate arguments, FILTER and ORDER BY. The optimizer retains the direct-expression dependencies, and physical subplan validation uses the corresponding execution phase. The reported correlated grouped percentile returns `15`. The permanent scope fixture now has 45 native-derived cases; its original 32 cases and setup remain intact.
- **MAINTAIN authorization, completed portion:** use the existing effective ACL machinery for supported ANALYZE, ordinary REINDEX TABLE/INDEX and all eight LOCK modes. Direct, inherited and PUBLIC grants are covered, as are revocation and unrelated DDL ownership checks. ANALYZE without a target writes granted user-column statistics and omits ungranted user-column statistics.
- **Standalone psql query sends:** when the actual next split unit is exactly `\g`, recognize that exact physical output line as the echoed statement terminator. Preserve semicolon matching and SQL lexical shielding; `\gset`, `\gexec`, longer prefixes, arguments, inline text and diagnostic text do not gain this boundary.

**MAINTAIN remains an open finding.** REFRESH MATERIALIZED VIEW delegation still requires stored-query object identity plus PostgreSQL's owner and restricted-search-path execution boundary. Both REFRESH implementation files remain byte-identical to the current-main integration. This follow-up does not claim that part is repaired.

### Exact evidence and remaining gate

| Evidence | Result and scope |
|---|---|
| [Native integration and original maintenance observation, 45926829065](https://github.com/gosuda/supersql-alpha/actions/runs/45926829065) | Reconstructed the exact current-main integration and recorded the original 124-step maintenance observation. |
| [Ordered standalone-send oracle, 45927778068](https://github.com/gosuda/supersql-alpha/actions/runs/45927778068) | Captured eight PostgreSQL 18.4 outcomes with stdout/stderr ordered inside psql; three real error expectations fail on the original matcher. |
| [Focused maintenance and echo proof, 45930940622](https://github.com/gosuda/supersql-alpha/actions/runs/45930940622) | Original implementations fail; candidate tests and race tests pass. The proof authenticates 86 unchanged maintenance steps, verifies all 11 revised ANALYZE steps live, and authenticates eight ordered send cases. |
| [Grouped-direct execution, 45931389419](https://github.com/gosuda/supersql-alpha/actions/runs/45931389419) and [completion, 45932481650](https://github.com/gosuda/supersql-alpha/actions/runs/45932481650) | Fourteen native contracts pass, restoring original source reproduces ten mismatches, restored candidate passes; all 45 scope and 10 scan controls and changed-package race gates pass. The execution run remains **failure** because final identity/cleanup omitted two generated docs. The successful completion authenticates every compiled/test byte and adds exactly four generated line-reference edits, then verifies generation and restoration. |
| [Full combined current-main proof, 45933328603](https://github.com/gosuda/supersql-alpha/actions/runs/45933328603) | **In progress.** Preparation passed the exact merge-tree, source-hash, all 231 baseline-hash and held-out REFRESH checks. Final source/corpus results and artifact identity must be inserted before publication. |

Those records preserve the rejected aggregate experiments and their failure dispositions in the [complete aggregate terminal receipt](https://github.com/gosuda/supersql-alpha/blob/275da2c3c2bbb6ab28490cd33b4c1808cef12b01/ci-tools/supersql-grouped-direct-r25/terminal.json).

The [private focused checkpoint](https://github.com/gosuda/supersql-alpha/blob/c0baf15dc26d1cbf948a8610af0f22b85656e1c7/reviews/supersql-pr15-r25/checkpoint.json) preserves the failed focused run `45929889036` and its complete raw maps. That failure exposed an incorrectly numbered vendored assertion and an existing catalog-display difference: unchanged SuperSQL exposes a hidden row-identity entry in `pg_stats`, whereas PostgreSQL lists only the user column. The revised assertion is explicitly new native evidence for `attname = 'n' AND NOT inherited`, not a relabeling of 97 unchanged contracts. Revoked explicit ANALYZE also retains the prior policy difference: PostgreSQL warns and skips; SuperSQL returns `42501`.

### Corpus policy and publication boundary

The exact SHA-256-guarded **29-file PR selection** and all **231 saved baselines** remain available unchanged. The full ordered corpus stays manual. `errors.sql` is outside the 29-file selection; its `285#1` standalone-send classification is checked separately. Paired original/candidate observations cover only the concretely affected `errors`, `privileges` and `aggregates` files with identical `test_setup` context. They retain all baseline assertions, actual command exits, per-statement keys and equal-bucket SQLSTATE/expected-error changes. Existing shared-context differences do not authorize baseline refreshes.

All 231 baseline bytes are still unchanged in the current candidate. Any measured follow-up row correction and generated documentation must receive exact attribution and final checks before maintained publication. The earlier proofs below remain tied to their historical source trees; they are not certification of this new integration.

## Historical verified publication — 43ddc7f6, 2026-11-27

Published `43ddc7f6d60db6f2f53aee6d11d5b03e1eba280d`, tree `b9b679831b7e80747bb9258e60fbba525b60a081`, as an additive child of the externally updated head `1680ba4b8fc11b6853209b17a9f6a6b01b447dea`. At that publication check, actual main was `0a73924fee87b744c9a25da84b1ee170d16ee18a`. The publication preserves the external feature work and its cursor correction; no force update, rebase, or PR merge was used.

### What changed

- **JSONPath timestamps:** restore the timestamp-to-timestamptz cast with the session-zone guard and unsuppressed `0A000` behavior. Share the bounded SQL/JSON temporal formatter so JSONPath `.string()` emits the native ISO form, including fractional and non-hour offsets. Ordinary SQL timestamp output is unchanged.
- **Bounded PR scheduling:** replace the expanding baseline glob with an exact, SHA-256-guarded 29-file manifest. The existing seven CI jobs and their required aggregate remain. All 231 saved baseline files and the ordered manual corpus path remain available; adding a manual baseline cannot silently expand the ten-minute PR check.
- **psql boundaries and expected-error identity:** terminate the authenticated `\gset` buffer at its physical newline so standalone COMMIT/ROLLBACK and following SQL execute. Preserve `\p` query-buffer behavior and SQL string, dollar-quote, and nested-comment shielding. Match echoed SQL symmetrically and exclude authenticated aligned result rows and column headers from false echo starts.
- **Aggregate execution:** release ordinary scan plans when cursors close, preventing the repeated-subquery retained-plan limit; assign correlated aggregates to the correct semantic query scope while preserving full IR validation and resource accounting. Populated permanent regressions require the original filtered result `4950` and correlated result `9999`, independent of corpus setup.
- **Role/grant lifecycle:** reject dropping a role while ownership or grants remain, preserve its stored ACLs and role through both rejected drops, and retain the remaining TRIGGER grant after the tested revoke. MAINTAIN is added without renumbering existing privilege bits; multi-role rejection stays atomic.
- **Cursor abort coverage:** retain the external `55000` dead-portal correction and add harmless SELECT probes requiring `25P02` before each savepoint rollback, followed by successful recovery.

That publication addressed the seven review threads then active. The earlier wrong-error cursor thread was already externally resolved and is not counted as a new resolution.

### Baseline changes and limits

The [paired, categorized attribution receipt](https://github.com/gosuda/supersql-alpha/blob/533ddac205690a5ccfde149fae733260bdc32cd1/ci-tools/supersql-pr15-final-r24/corpus-attribution-171-rows.json) records exactly **171 row changes across 27 files**: 88 newly separated `\gset` units, 17 echo classifications, 12 role-lifecycle outcomes, 13 JSONPath corrections, one aggregate-scope rejection, and 40 restored statistics-context outcomes. Independent review reconstructed all 88 additions and 83 updates, retained the other 9,229 rows in those files, preserved all 260 shared contextual differences, and confirmed the other 204 baseline files are identical.

The paired 32-file observation is attribution evidence. It is not an exhaustive conformance result. Native PostgreSQL 18.4 separately establishes the disputed outcomes: aggregate query 1033 rejects with `42803`; a role with surviving grants rejects with `2BP01`; the statistics cascades reproduce on the unchanged maintained source. Correcting the PL/pgSQL echo classification exposes previously hidden invalid successes; it does not claim the underlying PL/pgSQL behavior is repaired.

Four exact native psql transcript files retain their authenticated padding. A literal four-path `.gitattributes` rule disables only `blank-at-eol` for those data files. The original global whitespace command passes, and every other changed path also passes the explicit default whitespace rules.

### Verification of the exact published tree

[Final private Depot proof 45924244024](https://github.com/gosuda/supersql-alpha/actions/runs/45924244024), job `140261786695`, completed **successfully** on `depot-ubuntu-24.04-4`. Producer `8d7338082ec5388f58ac34ad3474a78d80dd037c` tested source `3d605f937df2b3562f8a8037b9f845327b0f228a`; its tree is exactly the published tree above.

All **40 required decisions** are accepted with actual exits and explicit provenance:

- The prior [complete source-gate run 45920480300](https://github.com/gosuda/supersql-alpha/actions/runs/45920480300) passed CGO-disabled build, modules, license, short tests, expanded race tests, full tests, generation, authenticated PostgreSQL 18.4 differential, pinned govulncheck, four 30-second fuzz targets, actionlint/ShellCheck, and all thirteen aggregate success/failure/cancel/skip controls. Retained cursor/COPY mutation controls failed as intended and restored source passed.
- Raw vet exited 1 for exactly the 27 permitted generated `scan.rl` unreachable-code diagnostics. No other diagnostic was accepted.
- That historical run **remains failure** because its supplementary whitespace check rejected native transcript padding. The final driver downloaded and SHA-256-verified its archive and matched all **3,200 non-baseline blob/mode entries**, with only the new literal `.gitattributes` path excepted, before carrying those source decisions forward.
- The final run independently authenticated the native transcript archives and paired attribution, reran both whitespace checks, docgen check/regeneration, code generation, and tracked/untracked cleanliness checks. Generation made no changes.
- The **actual 29-file CI shell** passed without an update flag in **75.11 seconds**. Strict checks of the two affected extra corpora also passed: `txid` in **0.63 seconds** and `jsonb_jsonpath` in **1.82 seconds**. All saved baseline bytes remained unchanged during verification.

Independent native scan/scope proofs are [45910954206](https://github.com/gosuda/supersql-alpha/actions/runs/45910954206) and [45916828069](https://github.com/gosuda/supersql-alpha/actions/runs/45916828069): original implementations fail, fixed implementations match the populated native results, and original-source mutation controls reproduce the failures. The final combined source tests include their permanent regressions.

Final artifact `15165881530`, ZIP SHA-256 `c01409cdbb04220eec24f3a428b1406f4275dcbd73a68327f4876bcf52c9120d`; the API digest matches the upload log. The [private checkpoint](https://github.com/gosuda/supersql-alpha/blob/533ddac205690a5ccfde149fae733260bdc32cd1/ci-tools/supersql-pr15-final-r24/checkpoint.json), [final command results](https://github.com/gosuda/supersql-alpha/blob/533ddac205690a5ccfde149fae733260bdc32cd1/ci-tools/supersql-pr15-final-r24/final-results.json), and complete decoded source/final job logs are retained independently of artifact expiry. All five owned temporary probe branches were retired additively after their completed runs.

At publication, GitHub reported the PR mergeable against the unchanged actual main. [Ordinary PR CI 45924614903](https://github.com/gosuda/supersql-alpha/actions/runs/45924614903) subsequently completed successfully on `43ddc7f6`, including all seven jobs. The [updated checkpoint](https://github.com/gosuda/supersql-alpha/blob/84489a3916f84c4ca6e7ca5e6a04b9bafc42fe03/ci-tools/supersql-pr15-final-r24/checkpoint.json) separates that success from the later main drift and new review findings.

### Retained compatibility limits and earlier evidence

The full ordered manual corpus was not rerun. Saved failures, unsupported statements, and unexpected successes remain visible. The frozen temporary-table/CTAS `42704` behavior, excluded statistics-setting transaction cascades, int4pl-backed declared-aggregate support-function gap, and existing mixed-level builtin nesting restriction remain outside this repair. The echo-table exclusion is limited to a completed single-line aligned table structure.

The [previous PR body and verified integration history](https://github.com/gosuda/supersql-alpha/blob/533ddac205690a5ccfde149fae733260bdc32cd1/ci-tools/supersql-pr15-final-r24/pr-body-before-final.md) is preserved verbatim. Its `3c587356` proof describes that historical head, before the subsequent external merge and new findings; it is not attributed to the current source.
