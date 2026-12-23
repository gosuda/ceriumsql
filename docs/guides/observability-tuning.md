# Observability and Tuning

CeriumSQL runs inside your Go process, so slow queries and memory spikes hit your own heap.

## Slow queries and metrics

To log slow queries, set `SlowQueryThreshold` and `OnSlowQuery`:

```go
db, err := ceriumsql.Open(ctx, ceriumsql.OpenOptions{
	Directory:          dir,
	Clock:              localclock.New(),
	SlowQueryThreshold: 100 * time.Millisecond,
	OnSlowQuery: func(ctx context.Context, ev ceriumsql.QueryEvent) {
		slog.WarnContext(ctx, "slow query",
			"sql", ev.SQL,
			"duration", ev.Duration,
			"spill_bytes", ev.SpillBytes,
		)
	},
})
```

If you want per-query metrics in Prometheus or OpenTelemetry, pass `OpenOptions.Observer` too. Startup DDL and background `ANALYZE` runs don't show up in user query events.

For `/metrics` endpoints, call `db.Metrics(ctx)`. The numbers I'd actually graph are query error counts, `BlockCacheMisses` vs `BlockCacheHits`, and whether `UncompactedRunFiles` or `WALBacklogBytes` keep growing under write load.

## Background ANALYZE

CeriumSQL counts row changes per table and runs background `ANALYZE` automatically once mutations pass `AutoAnalyzeMinRows + AutoAnalyzeScaleFactor * live_rows` (defaults are 50 and 0.2 in `OpenOptions.Maintenance`). During large bulk imports it's usually better to turn it off with `AutoAnalyzeDisabled: true` and run `ANALYZE` or `db.RunAutoAnalyze(ctx)` once the load finishes.

## Memory and timeouts

The main footgun in containers is how `OpenOptions.MemoryBudgetBytes` interacts with `work_mem`. `MemoryBudgetBytes` caps memory across all running queries at 256 MiB by default. Meanwhile `work_mem` defaults to 64 MB per operator, which is much higher than Postgres's 4 MB. If you run in a 1 GiB container with dozens of concurrent queries, lower `work_mem` so sorts and hash joins spill to `tmp/` inside the data directory instead of hitting the shared budget and failing with `53200`.

SQL timeouts all start at `0` (disabled). Whenever multiple goroutines write to the same database, set at least `lock_timeout` and `idle_in_transaction_session_timeout` per session so a leaked transaction can't sit on locks forever:

```sql
SET work_mem = '16MB';
SET temp_file_limit = '512MB';
SET lock_timeout = '5s';
SET idle_in_transaction_session_timeout = '30s';
```

Two other knobs worth knowing: if you don't use `AS OF SYSTEM TIME` reads and write heavily, shorten `OpenOptions.HistoryRetention` from its 24h default so old SST files get unlinked sooner. And if your container runs with a low `ulimit -n`, check `OpenOptions.Compaction.MaxFiles`.

All config fields and defaults are in [configuration.md](../reference/configuration.md).
