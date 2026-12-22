# DDL and Indexes

Catalog metadata lives in NeoSepia as MVCC descriptors. DDL participates in normal transactions and rolls back on `ROLLBACK` or `ROLLBACK TO SAVEPOINT`.

## Tables, views, and sequences

Standard Postgres table DDL works: primary keys, `UNIQUE` (with `NULLS NOT DISTINCT`), foreign keys, `CHECK`, identity and stored generated columns, temp tables, views (`security_barrier` and `check_option`), materialized views, and sequences.

Heap-specific storage clauses (`UNLOGGED`, `TABLESPACE`, `USING heap`, `fillfactor`, column `STORAGE`) fail with `0A000`.

## B-tree indexes

B-tree is the default index type. `UNIQUE`, `INCLUDE` columns, partial `WHERE` predicates, expression keys, reverse scans, and ICU collations all work. `CREATE INDEX CONCURRENTLY` runs its backfill in the background index scheduler.

<!-- doctest -->
```sql
CREATE TABLE users (
    id INT PRIMARY KEY,
    handle TEXT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT true
);

CREATE UNIQUE INDEX users_handle_idx
    ON users (lower(handle))
    WHERE active;

INSERT INTO users VALUES (1, 'JLee', true);
SELECT id FROM users WHERE lower(handle) = 'jlee' AND active;
```

## GIN indexes

GIN indexes store `(token, base_pk)` posting lists with MVCC visibility and recheck the `WHERE` predicate after reading candidate rows.

| Type | Opclass | Operators |
| --- | --- | --- |
| `jsonb` | `jsonb_ops` (default) | `@>`, `<@`, `?`, `?\|`, `?&` |
| `jsonb` | `jsonb_path_ops` | `@>`, `<@` |
| `T[]` | `array_ops` (default) | `@>`, `<@`, `&&` |
| `tsvector` | `tsvector_ops` (default) | `@@` |

GIN indexes are single-column only for now (no expression keys, `UNIQUE`, or `INCLUDE`). Other index types like `GiST` or `Hash` aren't implemented. Queries without selective tokens like `meta @> '{}'::jsonb` fall back to a sequential scan.

For custom `tsvector` tokenizers (Korean, Japanese, etc.), see [custom-text-search.md](../guides/custom-text-search.md).

<!-- doctest -->
```sql
CREATE TABLE docs (
    id INT PRIMARY KEY,
    meta JSONB NOT NULL,
    tags TEXT[] NOT NULL
);

CREATE INDEX docs_meta_gin ON docs USING gin (meta);
CREATE INDEX docs_tags_gin ON docs USING gin (tags);

INSERT INTO docs VALUES
    (1, '{"author":"kim","open":true}'::jsonb, ARRAY['sql', 'gin']),
    (2, '{"author":"lee","open":false}'::jsonb, ARRAY['backup']);

SELECT id FROM docs WHERE meta @> '{"author":"kim"}'::jsonb;
SELECT id FROM docs WHERE tags && ARRAY['gin'];
```

## `ANALYZE` and `REINDEX`

`ANALYZE` refreshes table statistics for the planner, and background `ANALYZE` also triggers once enough rows change. `REINDEX TABLE` and `REINDEX INDEX` rebuild indexes online. `REINDEX DATABASE` and `REINDEX SCHEMA` aren't supported.
