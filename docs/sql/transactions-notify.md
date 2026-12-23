# Transactions, LISTEN/NOTIFY, EXPLAIN, and GUCs

## Transactions and savepoints

All read-write transactions run at `SERIALIZABLE` under Strict 2PL. Most ORMs and drivers open `READ COMMITTED` transactions by default, so `ceriumsql.compat_isolation` starts `'on'` and upgrades them to `SERIALIZABLE` instead of failing on `BEGIN`. Long running write transactions hold locks until commit, which means high contention workloads should keep transactions short and set `lock_timeout`. If you want non-serializable requests rejected with `0A000`, run `SET ceriumsql.compat_isolation = 'off'`.

`ROLLBACK TO SAVEPOINT` unwinds uncommitted writes, DDL, and staged `NOTIFY` calls while keeping locks until the outer transaction ends. `RELEASE SAVEPOINT` works like Postgres.

<!-- doctest -->
```sql
CREATE TABLE tx_test (id INT PRIMARY KEY);

BEGIN;
INSERT INTO tx_test VALUES (1);
SAVEPOINT s1;
INSERT INTO tx_test VALUES (2);
ROLLBACK TO SAVEPOINT s1;
INSERT INTO tx_test VALUES (3);
COMMIT;

SELECT id FROM tx_test ORDER BY id;
```

## `LISTEN` and `NOTIFY`

Notifications are transactional. `LISTEN`, `NOTIFY`, `UNLISTEN`, and `pg_notify()` only deliver on `COMMIT`, drop on `ROLLBACK` or savepoint rollback, and deduplicate identical `(channel, payload)` pairs within one commit. Channel names cap at 63 bytes and payloads at 8000 bytes.

In Go, read them with `db.Subscribe(channel)` or `ceriumsql/pgx` `WaitForNotification`. Postgres clients over `pgwire` get async `'A'` frames.

## `EXPLAIN`

Standard `EXPLAIN` flags work (`ANALYZE`, `BUFFERS`, `COSTS`, `VERBOSE`) along with `TEXT`, `JSON`, `YAML`, and `XML` output. `WAL` and `MEMORY` aren't supported. With `BUFFERS`, plans report block cache hits/reads and 8 KiB temp spill blocks.

<!-- doctest -->
```sql
CREATE TABLE readings (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL);
CREATE INDEX readings_grp_idx ON readings (grp);
INSERT INTO readings SELECT g, g % 5, g FROM generate_series(1, 50) AS g;
ANALYZE readings;

EXPLAIN (ANALYZE, BUFFERS)
SELECT grp, sum(val) FROM readings WHERE grp < 3 GROUP BY grp;
```

## Session GUCs

Standard `SET`, `SET LOCAL`, `SHOW`, and `RESET` work, plus custom dotted settings like `SET LOCAL app.region = 'kr'`.

The settings you'll usually set are `work_mem` (64MB default, min 64kB), `temp_file_limit` (-1 by default), and the timeouts (`statement_timeout`, `transaction_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`, all 0 by default). Common formatting and path settings like `search_path`, `TimeZone`, `DateStyle`, `IntervalStyle`, `bytea_output`, and `default_text_search_config` work as in Postgres.
