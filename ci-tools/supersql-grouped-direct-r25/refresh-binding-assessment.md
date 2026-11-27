# Private REFRESH binding assessment

## Scope and disposition

This is a read-only assessment of `gosuda/supersql-alpha` at immutable source **8ae3f651829f4d591f02bdf071d384eacf31dec9**, tree **0bb32341c1116c9b219571f1c088b5450de0384a**. No source was edited and no job was launched for this assessment. It is separate from the verified grouped-direct repair and the combined PR15 gate.

**Verdict:** the repository has useful bounded scalar-identity machinery, but no complete stored-SELECT identity mechanism ready to reuse. Persisted view semantic version 1 does not generally contain enough information to recover the original name-to-object choices. A future repair needs a versioned representation of occurrence identity and an explicit compatibility policy for legacy definitions. Do not substitute dependency-set equality, a dependency-derived search path, the current owner's path, or the current caller's path for that missing identity.

Fresh record-publication checks observed the retired proof branch at `275da2c3c2bbb6ab28490cd33b4c1808cef12b01`, actual main at `27c6eab8c96c50564f15f76574bad1914f8d83c3`, and maintained PR15 at `43ddc7f6d60db6f2f53aee6d11d5b03e1eba280d`. This record changes no maintained source or workflow.

## Executed evidence: existing 57-step native witness

The assessment reread the saved **57 records**, comprising 25 owner/error/restoration observations and 32 caller-path/name-collision observations, against PostgreSQL server version **180004**. It did not repeat their execution.

- [Frozen cases](https://github.com/gosuda/supersql-alpha/blob/445235d77ddf38b9bb1f08aee70ef24967c76a0e/ci-tools/supersql-pr15-maintain-echo-r25/owner-boundary-cases.json)
- [Complete immutable result](https://github.com/gosuda/supersql-alpha/blob/02a4dc9f1f34b80c4bd39f16163440729cb1f893/reviews/supersql-pr15-r25/owner-boundary-result.json)
- [Native run 45928747154](https://github.com/gosuda/supersql-alpha/actions/runs/45928747154), job **140276199108**, producer **445235d77ddf38b9bb1f08aee70ef24967c76a0e**
- Recorded artifact **15167033673**, ZIP SHA-256 **bf179446719ede860fca8feb749cf32cfbe92a0c36a74d61a0f8f34d803bc304**

The saved `owner-refresh-result` observation is decisive even without delegated authorization. With a changed caller path, unchanged source selects table value **99** and the caller-path function. PostgreSQL retains table value **1**, the stored function, and runtime path `pg_catalog, pg_temp`. The saved observation subprocess exits 0 because it records and compares outcomes; that is not a claim of embedded/native parity. The receipt retains the actual mismatches, including delegated-owner denial and error behavior.

## Persisted data and both rebind sites

[ExpressionDefinition and ViewMetadata](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/model/descriptor.go) retain raw encoding, semantic version, dependency identities, display SQL, and output-column metadata. They do not retain a declaration search path or an occurrence-to-object binding map. Descriptor copying sorts dependencies by object, version, and column.

[bindViewDefinition](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/bind/object_declaration.go) binds the parsed statement, serializes its raw AST, and stores `bound.Dependencies()` in a version-1 definition. The same file's `bindRefreshMaterializedView` later decodes that AST and calls `Bind` with current binding options.

[Population execution](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/session/object_ddl.go) independently decodes the saved AST into a nested `INSERT ... SELECT`. Its bind callback obtains current statement-planning options and binds again. A correct future identity mechanism must cover both validation and population; validation-only protection leaves a second name-resolution path.

The [current descriptor validator](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/model/descriptor_validate.go) accepts only view semantic version 1. A new view encoding therefore requires deliberate reader/writer version handling. The outer [catalog codec](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/controlplane/catalog/codec.go) already carries semantic bytes inside `ExpressionDefinition.Encoding`; adding a new inner encoding need not imply new fields in the outer descriptor wire structure.

## Reusable components and exact limits

| Component | Reusable behavior | Boundary |
| --- | --- | --- |
| [Routine-default version 2 encoder](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/bind/routine_default.go) and [importer](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/bind/routine_default_decode.go) | Bound layouts, signatures, scalar nodes, constants, canonical decoding, budgets, and explicit identity validation | The importer rejects relation, slot, parameter, and subquery state. It cannot import a SELECT graph. |
| [Index/row-expression version 3 encoding](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/bind/index_expression_encoding.go) and [revalidation](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/bind/index_expression.go) | Declaration search path, bounded canonical decoding, dependency checks, and ordered semantic fingerprint verification before exposing IR | The fingerprint covers layouts, signatures, and scalar metadata/operands. It omits relation, scope, capture, slot, and CTE graphs and must not be reused as a complete SELECT fingerprint. |
| [IR cloning](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/ir/clone_spec.go), [metadata](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/ir/metadata.go), and [Builder](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/ir/builder.go) | Bounded owned copies, explicit handle remapping, and whole-graph validation | These are codec building blocks, not an existing durable query encoder/decoder. |
| [Procedural program encoding](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/procedural/program.go) and [native catalog manifests](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/query/catalogrel/native_manifest.go) | Versioned bounded persistence | Query payloads still retain raw parser nodes, not general user-query occurrence bindings. |

## Source-derived ambiguity argument: unexecuted

The following is an information-loss illustration derived from the inspected representation. **It was not executed as a new witness.**

```sql
SELECT f() AS picked, a.f() AS fixed_a, b.f() AS fixed_b;
```

For same-signature functions `a.f` and `b.f`, creation under `a,b` versus `b,a` can choose different functions for the first occurrence while retaining the same raw statement, output layouts, and sorted dependency set. Both qualified calls already put both function identities into that set. Set equality cannot establish which identity the unqualified occurrence originally selected.

[Catalog snapshots](https://github.com/gosuda/supersql-alpha/blob/8ae3f651829f4d591f02bdf071d384eacf31dec9/internal/controlplane/catalog/snapshot.go) can expose historical descriptor states at a known snapshot. They do not supply the missing creator session path or occurrence mapping. Recovering descriptor history does not generally recover a choice that was never persisted.

## Future version and legacy compatibility boundary

A future stored-view version must preserve resolved identities at the occurrences that need them: relations and columns, callable signatures, implicit type/operator/collation choices, and nested-query ownership. The same contract must govern REFRESH validation and population. Budget admission, canonical decoding, and whole-graph checks remain required.

Saving the declaration path alone is insufficient because later objects and overloads can change resolution under that same path. A complete bound-query fingerprint could support a conservative rebind-and-reject policy, but the existing scalar fingerprint is incomplete, and such a policy would reject some otherwise valid rename/evolution cases. It must not be presented as transparent PostgreSQL compatibility.

For existing version-1 definitions:

- Preserve legacy descriptor decoding and existing stored materialized rows; any new execution restriction is a real compatibility decision.
- Do not automatically promote definitions by rebinding under current state or constructing a path from dependency membership.
- Re-evaluation needs independently retained authoritative binding information or an explicit trusted redefinition that establishes the new versioned contract.
- General transparent recovery cannot be promised from version-1 bytes alone. State the legacy policy explicitly and never silently reinterpret those bytes as a bound definition.

No REFRESH source change, fallback, authorization expansion, or new probe accompanies this record. The verified aggregate handoff and every rejected/failed stage remain in the [separate terminal receipt](https://github.com/gosuda/supersql-alpha/blob/275da2c3c2bbb6ab28490cd33b4c1808cef12b01/ci-tools/supersql-grouped-direct-r25/terminal.json).
