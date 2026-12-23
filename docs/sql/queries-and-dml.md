# Queries and DML

Most Postgres 18 queries and writes work here. Heavy sorts, hash joins, and aggregates spill to `tmp/` if they go past `work_mem`. See [pg18-differences.md](pg18-differences.md) for what differs.

## Upserts and `MERGE`

`ON CONFLICT` works on primary keys, unique constraints, and partial unique indexes. `MERGE INTO` supports `WHEN MATCHED` and `WHEN NOT MATCHED`.

<!-- doctest -->
```sql
CREATE TABLE items (
    code TEXT PRIMARY KEY,
    qty INT NOT NULL
);

INSERT INTO items VALUES ('a', 10), ('b', 4);

INSERT INTO items VALUES ('a', 12)
ON CONFLICT (code) DO UPDATE SET qty = EXCLUDED.qty;

MERGE INTO items AS dst
USING (VALUES ('b', 3), ('c', 8)) AS src(code, delta)
ON dst.code = src.code
WHEN MATCHED THEN
    UPDATE SET qty = dst.qty + src.delta
WHEN NOT MATCHED THEN
    INSERT (code, qty) VALUES (src.code, src.delta);

SELECT code, qty FROM items ORDER BY code;
```

## Row locks

Row locking (`FOR UPDATE`, `FOR SHARE`, `NOWAIT`, `SKIP LOCKED`, etc.) runs under Strict 2PL. Deadlocks abort with `40P01` and `NOWAIT` conflicts fail with `55P03`.

## Recursive CTEs

<!-- doctest -->
```sql
CREATE TABLE regions (id INT PRIMARY KEY, parent_id INT, name TEXT NOT NULL);
INSERT INTO regions VALUES (1, NULL, 'kr'), (2, 1, 'seoul'), (3, 2, 'gangnam');

WITH RECURSIVE tree(id, full_path) AS (
    SELECT id, name FROM regions WHERE parent_id IS NULL
    UNION ALL
    SELECT r.id, t.full_path || '/' || r.name
    FROM regions r JOIN tree t ON r.parent_id = t.id
)
SELECT full_path FROM tree ORDER BY id;
```

## `COPY`

`COPY ... FROM STDIN` and `COPY ... TO STDOUT` work for text, CSV, and binary streams through `Catalog.CopyFrom`/`CopyTo` and `ceriumsql/pgx`. Host file paths (`COPY t FROM '/path'`) and `PROGRAM` return `0A000`.

## Time-travel reads

You can read a past snapshot within `OpenOptions.HistoryRetention` (24h by default) without taking locks. Use `AS OF SYSTEM TIME` on a single `SELECT`, or on `SET TRANSACTION` if you want multiple queries to see the same point in time:

```sql
SELECT * FROM items AS OF SYSTEM TIME '2026-05-01T12:00:00Z';

BEGIN READ ONLY;
SET TRANSACTION AS OF SYSTEM TIME '2026-05-01T12:00:00Z';
SELECT * FROM items;
COMMIT;
```

Asking for a timestamp older than the retained history window returns an error. If you need to inspect an old data directory offline without a live clock, pass `OpenOptions{HistoricalReadOnly: true}`.
