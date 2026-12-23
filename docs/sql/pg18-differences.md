# PostgreSQL 18 Differences and Extensions

CeriumSQL targets Postgres 18 (`server_version_num = 180004`) and supports most single-database SQL.

## Extensions

| Feature | Usage | Notes |
| --- | --- | --- |
| Time-travel reads | `SELECT ... FROM t AS OF SYSTEM TIME '<timestamptz>'` | Lock-free historical read within `OpenOptions.HistoryRetention` (default 24h) |
| Isolation compat mode | `SET ceriumsql.compat_isolation = 'on'` | Default on; upgrades `READ COMMITTED` and `REPEATABLE READ` from ORMs to `SERIALIZABLE` (`'off'` returns `0A000`) |
| Pure-Go ICU collations | `COLLATE "en-US-x-icu"`, `"ko-KR-x-icu"`, `"en-US-u-ks-level2"` | Same sort order across OSes with no CGo or `libicu` |
| Custom Go text search | `OpenOptions.TextSearchAnalyzers` or `db.RegisterTextSearchAnalyzer` | Register Go tokenizers as Postgres `regconfig` names |
| Embedded wire server | `pgwire.NewServerFromCatalog(db, cfg)` | Serves an open catalog over Postgres v3 TCP |

## Behavioral differences

### Transactions and locks

All read-write transactions run at `SERIALIZABLE` under Strict 2PL. We picked Strict 2PL over Postgres SSI because unexpected `40001` aborts at commit time are annoying for embedded callers to retry everywhere. Here conflicting writers wait on row or range locks instead, and deadlocks abort with `40P01`. Catalog lookups inside explicit transactions take shared locks too, so an open transaction or uncommitted DDL can block DDL in another session. Autocommit reads don't take locks and just read from a snapshot. If multiple goroutines write concurrently, set `lock_timeout` or `idle_in_transaction_session_timeout`.

### Other differences

- There is no Postgres heap underneath. Tables live in immutable columnar SST files, so `ctid` and `xmin` don't exist and `CLUSTER` or `CHECKPOINT` return `0A000`. Compaction and background `ANALYZE` run through `OpenOptions.Maintenance`.
- Postgres ARE/ERE/BRE regexes work, including backreferences and lookarounds. Plain boolean matches use Go's RE2 engine. Patterns using those extra features fall back to a bounded matcher that stops with `54000` if backtracking runs too long.
- `EXPLAIN (ANALYZE, BUFFERS)` reports block cache hits/reads and 8 KiB temp spill blocks. `WAL` and `MEMORY` aren't supported.
- GIN indexes work on a single `jsonb`, array, or `tsvector` column with optional partial `WHERE` predicates. Multi-column and expression GIN aren't implemented yet.

## Unsupported features (`0A000`)

Unimplemented Postgres features return `0A000` with a feature ID on `*ceriumsql.Error`. See [sql-compatibility.md](../reference/sql-compatibility.md) for the generated list. A few quick examples:

<!-- doctest:expect-error 0A000 -->
```sql
VACUUM;
```

<!-- doctest:expect-error 0A000 -->
```sql
CREATE EXTENSION hstore;
```

<!-- doctest:expect-error 0A000 -->
```sql
CREATE TABLE t (r int4range);
CREATE INDEX ON t USING gist (r);
```

<!-- doctest:expect-error 0A000 -->
```sql
PREPARE TRANSACTION 't1';
```
