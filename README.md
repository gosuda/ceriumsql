# SuperSQL: Embedded HTAP Database Engine

`SuperSQL` is a production-grade **Hybrid Transactional / Analytical Processing (HTAP) database engine** implemented in pure Go (1.27+). It delivers modern distributed database storage architectures—such as **PAX columnar data blocks, Active/Inactive Dual-Tier leveled compaction, and Certified Timestamp MVCC**—within a lightweight, single-binary embedded environment.

Powered by its native embedded columnar storage engine **NeoSepia**, SuperSQL operates locally on NVMe/SSD storage without external cluster or distributed filesystem dependencies. It seamlessly unifies real-time OLTP transactions (Private Concurrency Control + Redo-Only WAL) and high-throughput OLAP column vector analytics (Vectorized Execution Engine) within a single engine.


## Using this module

Module path `github.com/gosuda/supersql-alpha`, hosted in a **private** repository. To consume it:

```sh
GOPRIVATE=github.com/gosuda/supersql-alpha go get github.com/gosuda/supersql-alpha@<commit-sha>
```

`GOPRIVATE` (or `GONOSUMDB`/`GONOSUMCHECK`) directs the Go tool to fetch the module directly and skip the checksum database; configure `git` credentials for `github.com` (SSH or a credential helper / `GITHUB_TOKEN` insteadOf) so `go get` can clone the private repo.

---

## 1. System Architecture

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                                Application / SQL Layer                                 │
│    • database/sql via OpenConnector                • Transactional Session Portals     │
│    • PostgreSQL 18.4 SQL (DDL, DML, CTE, Window)   • PL/pgSQL Procedural Engine        │
└───────────────────────────────────────────┬────────────────────────────────────────────┘
                                            │ SQL AST (Pure-Go zpgparse)
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                        Query Optimization & Relational Engine                          │
│    • AST Name/Type Binding (internal/query/bind)   • Cascades Memo CBO (query/opt)     │
│    • Predicate & Projection Pushdown Rules         • Zone Map & TS Pruning Extraction  │
│    • Vectorized Hash Join & Aggregators (exec)     • Streaming Portal Execution Engine │
└───────────────────────────────────────────┬────────────────────────────────────────────┘
                                            │ PushdownPlan / BatchCursor
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                         Controlplane & Transaction Management                          │
│    • Versioned Namespace & Schema Descriptors      • Private Concurrency Control (PCC) │
│    • Certified Monotonic Clock (clock.Clock/GSTime)• ReadFence Publication Barriers    │
│    • runSet (Resident File Handle Pins)            • Bounded Memory Budget Manager     │
└───────────────────────────────────────────┬────────────────────────────────────────────┘
                                            │ MutationBatch / ReadFence / OverlayView
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                        NeoSepia Columnar Storage Engine                                │
│    • Active Tier SSTs (c-<tid>-<n>.active.sst, Leveled L1~L7, Latest Visible Versions) │
│    • Inactive Tier SSTs (c-<tid>-<n>.inactive.sst, Time-Windowed Historical MVCC)      │
│    • PAX v2 64KB Blocks (64B Header, 64B Column Descriptors, 40B MVCC Version Records) │
│    • No-Steal / Redo-Only WAL (Group Commit)       • Out-of-Line Vector Chunk Buffering│
│    • Bounded Batch Budget (columnar.ErrBatchBudget)• Generation Manifest (NSBASE03)    │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Component Structure & Codebase Map

| Layer | Package Path | Core Types & Interfaces | Role & Responsibility |
| :--- | :--- | :--- | :--- |
| **Public API** | `.` | `Open()`, `OpenConnector()`, `Connector`, `SQLQueryEngine` | `database/sql` connector via `sql.OpenDB` and single-session SQL engine |
| **Clock & Time** | `clock/`, `clock/gstime/` | `Clock`, `ReadFence`, `Epoch`, `Provider` | Replaceable certified monotonic clock interface and GSTime synchronization provider |
| **Data Model & Columns**| `internal/model/`, `internal/columnar/` | `DataType`, `Value`, `ObjectRef`, `Batch`, `Vector` | Stable IDs, SQL types, columnar vector arrays, bitmaps, and bounded memory budgets |
| **SQL Parser & AST** | `internal/zpgparse/` | `Parse()`, `Split()`, `Fingerprint()`, `Deparse()` | 100% Pure-Go PostgreSQL 18 parser, lexer, AST builders and deparser (Ragel + goyacc) |
| **Controlplane** | `internal/controlplane/` | `Catalog`, `Namespace`, `SchemaJob`, `Statistics` | Versioned namespace, DDL jobs, schema state machine, and persisted statistics |
| **Dataplane Txn** | `internal/dataplane/txn/` | `Manager`, `Txn`, `PCCLock`, `SnapshotPin` | Private Concurrency Control (PCC), transaction lifecycle, and commit sequencing |
| **Storage Backend** | `internal/dataplane/storage/neosepia/` | `Backend`, `paxBlock`, `sstWriter`, `runGeneration` | NeoSepia columnar storage, PAX v2 codecs, Active/Inactive Dual-Tier compaction, Redo WAL |
| **Query Session** | `internal/query/session/` | `Session`, `Portal`, `PlanContext` | Client session management, prepared statement portals, and temporal `AS OF` binding |
| **Query Binding** | `internal/query/bind/` | `Binder`, `Scope`, `BoundStatement` | AST name/type binding, catalog dependency tracking, and constraint resolution |
| **Query Optimizer** | `internal/query/opt/` | `Memo`, `Optimizer`, `PhysicalPlan` | Cascades-style cost-based optimizer, exploration/implementation rules, access path selection |
| **Query Execution** | `internal/query/exec/` | `Pipeline`, `BatchCursor`, `HashJoin`, `Expr` | Streaming vectorized execution operators, typed expression VM, and builtin functions |

Generated reference docs — API surface, SQL compatibility, the function/operator/cast catalog, SQLSTATE map, configuration fields, and the on-disk storage format — live under [`docs/reference/`](docs/reference/) and are produced by `go run ./internal/tools/docgen`.

---

## 3. Storage Wire Format & Physical Layout

### 3.1 Directory Topology

A database directory contains (see `docs/reference/storage-format.md` for the
generated, build-pinned layout):

```
<Data Directory>/
├── database.state                       # Published state: magic, generation, log position, fence, clock scales
├── database.state.pending               # Staging name for the state rewrite; discarded on recovery
├── fence.secret                         # Fence authority secret, created on first open
├── tmp/                                 # Spill directory for preparation buffers
├── commits/<020d>.wal                   # One immutable commit segment per log position (Redo WAL)
├── commits/.<020d>.pending              # Staging name for a commit segment
├── runs/<020d>.runs                     # Run manifest for one log position
├── runs/<020d>-<8hex>.sst               # One PAX v2 run file
├── runs/base-<020d>.runs                # Base manifest of one maintenance generation
├── runs/.base.pending                   # Staging name for the base manifest
├── .lock                                # Directory lock held for the backend's lifetime
└── .checkpoint-<hex>/                   # Published checkpoint directory, linked into a hot backup
```

### 3.2 64KB PAX v2 Data Block Layout (`pax_format.go`)

Every PAX data block (default 64KB) adheres strictly to 8-byte memory alignment, little-endian fields, and zero-copy vector decoding:

```
+───────────────────────────────────────────────────────────────────────────+
| Magic (4B: 'PAX2') | Version (4B: 2) | Rows (4B) | Cols (4B) | Target Ref |  Block Header (64B)
| VisLen (4B) | BlockLen (8B) | CRC32 (4B: IEEE) | Reserved (4B)            |
+───────────────────────────────────────────────────────────────────────────+
| Column Descriptors Table (N × 64B):                                        |  Descriptors
| • ColumnID (8B), DataType (4B), Encoding (2B), Flags (2B), Rows/Nulls (8B)|  (64B each)
| • MinVal (8B), MaxVal (8B), PayloadOffset (8B), PayloadLength (8B)        |
+───────────────────────────────────────────────────────────────────────────+
| MVCC Visibility Region:                                                   |
| • Version Records (Rows × 40B): CommitTS (8B), Ordinal (8B), Op (1B),     |  Visibility Table
|   Reserved (7B), KeyOffset/Length (8B), EndKeyOffset/Length (8B)          |  (40B per row)
| • Key Bytes Storage (Contiguous Key Strings & Range Tombstone Bounds)     |
+───────────────────────────────────────────────────────────────────────────+
| Column Payloads (8-byte Aligned):                                         |  Column Chunks
| • Column 0: [Null Bitmap] [Offsets] [Typed Column Values]                 |  (Direct Vectors)
| • Column N: ...                                                           |
+───────────────────────────────────────────────────────────────────────────+
```

---

## 4. Transactions, Concurrency & Durability

```
[Client Write Transaction]
       │
       ▼
 1. Concurrency Control ──► Private Concurrency Control (PCC) / Intent Locks
       │                    Early Conflict Detection & Serializable Snapshot Pins
       ▼
 2. Timestamp Allocation──► Certified Monotonic Clock (clock.Clock / GSTime)
       │                    Monotonically Increasing Linearizable Commit Timestamp
       ▼
 3. Redo WAL Append     ──► Append-Only Redo WAL with IEEE CRC32 Checksum
       │                    No-Steal Policy: Uncommitted Rows Never Flushed to SST
       ▼
 4. Transaction Overlay ──► In-Memory OverlayView / Private MutationBatch
       │                    Zero-Copy Buffer Sharing with Query Portals
       ▼
 5. Publication Barrier ──► Atomic Manifest Advance & ReadFence Issuance
```

### 4.1 Certified Clock MVCC & Time-Travel
- **`AS OF SYSTEM TIME <timestamp>`**: Point-in-time snapshot reads guarded by sequencer-issued `ReadFence` (`ClosedTS`, `LogPosition`, `Epoch`).
- **Active / Inactive MVCC Separation**:
  - `activeTier`: Contains strictly the latest committed version for each logical primary key across leveled tiers ($L_1 \dots L_7$). Current OLTP reads never traverse historical MVCC chains.
  - `inactiveTier`: Stores shadowed historical versions partitioned into coarse time windows. Watermark expiration allows instant file unlink ($O(1)$ GC).

### 4.2 Crash Recovery & Torn-Write Protection
- **No-Steal / Redo-Only WAL Replay**: Uncommitted data is kept exclusively in transactional memory overlays. On restart after an ungraceful shutdown, `neosepia.Open` scans `commits/` in position order, requires contiguous positions and monotonic commit timestamps, replays published commit segments into the recovered run set, and discards `.pending` segments.
- **Torn-Write Detection**: CRC32 block and WAL record verification bounds replay strictly to the last valid atomic commit boundary; a violated format or ordering invariant fails the open (`storage.ErrCorruptStorage`) rather than serving a partially recovered database. The full ordered recovery sequence is generated in `docs/reference/storage-format.md`.

---

## 5. Memory Management & Production Hardening

### 5.1 Bounded Batch & Memory Budgets
- **`columnar.ErrBatchBudget`**: Enforces strict memory budgets across vector materialization, hash joins, aggregators, and scans to prevent runaway allocations.
- **`blockLimits.MaxDecodedBytes`**: Constrains live heap expansion during PAX block vector decoding.

### 5.2 Resident Run Set (`runSet`)
- Bounds resident SST bytes and the pinned generations that own open file handles through `runSetLimits` (`MaxBytes`, `MaxFiles`, `MaxPins`), guarding against OS file descriptor (`ulimit -n`) exhaustion under heavy concurrent workloads.

---

## 6. Relational Query Processing & CBO Pipeline

```
                      [SQL Query String]
                               │
                               ▼
┌─────────────────────────────────────────────────────────────┐
│ Pure-Go SQL Parser (internal/zpgparse)                      │
└─────────────────────────────┬───────────────────────────────┘
                               │ AST
                               ▼
┌─────────────────────────────────────────────────────────────┐
│ Name & Type Binding (internal/query/bind)                   │
└─────────────────────────────┬───────────────────────────────┘
                               │ Relational / Scalar IR
                               ▼
┌─────────────────────────────────────────────────────────────┐
│ Cascades Memo Cost-Based Optimizer (internal/query/opt)     │
│ • Access Path Selection (Primary Key vs Secondary Spans)    │
│ • Predicate & Projection Pushdown Rules                     │
│ • Zone Map & Timestamp Pruning Filter Generation            │
└─────────────────────────────┬───────────────────────────────┘
                               │ PhysicalPlan
                               ▼
┌─────────────────────────────────────────────────────────────┐
│ Streaming Vector Execution Engine (internal/query/exec)     │
│ 1. Scan Spans & Timestamp Block Pruning                     │
│ 2. Vectorized Column Batch Decoding (Zero-Copy Slices)      │
│ 3. Vectorized Hash Join & Subquery Decorrelation            │
│ 4. Window Function Evaluation & Multi-Key GroupBy Hash Agg  │
│ 5. Portal Result Encoding to database/sql Rows              │
└─────────────────────────────────────────────────────────────┘
```

---

## 7. Usage Guide

### 7.1 Go Standard `database/sql` API

SuperSQL is embedded: there is no server and no DSN, so `sql.Open` cannot reach
it (a certified clock is not expressible in a DSN, and `sql.Open("supersql", …)`
is rejected). Open a `Connector` with `OpenConnector` — which owns the catalog
and the clock — then wrap it in `sql.OpenDB`. The host must close the `sql.DB`
first, then the connector, then the clock provider.

<!-- docgen:begin readme-example -->

```go

import (
	"context"
	"database/sql"
	"fmt"
	"io"

	supersql "github.com/gosuda/supersql-alpha"
	"github.com/gosuda/supersql-alpha/clock"
)

// runReadme is the README quick start: open a connector, wrap it in database/sql, run DDL, a transaction and a query.
func runReadme(ctx context.Context, clk clock.Clock, dir string, out io.Writer) error {
	connector, err := supersql.OpenConnector(ctx, supersql.OpenOptions{Directory: dir, Clock: clk})
	if err != nil {
		return err
	}
	db := sql.OpenDB(connector) // db.Close also closes the connector
	defer db.Close()
	if _, err := db.ExecContext(ctx, "CREATE TABLE accounts (id INT PRIMARY KEY, name VARCHAR, balance INT)"); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "CREATE INDEX idx_acc_name ON accounts(name)"); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	for _, row := range []string{"(1, 'Alice', 50000)", "(2, 'Bob', 85000)"} {
		if _, err := tx.ExecContext(ctx, "INSERT INTO accounts (id, name, balance) VALUES "+row); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, "SELECT id, name, balance FROM accounts WHERE name = 'Alice'")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, balance int64
		var name string
		if err := rows.Scan(&id, &name, &balance); err != nil {
			return err
		}
		fmt.Fprintf(out, "Account: %d | %s | %d\n", id, name, balance)
	}
	return rows.Err()
}
```

<!-- docgen:end readme-example -->

### 7.2 PostgreSQL-Style SQL Support

- **DQL (Data Query Language)**:
  - **Set Operations**: `UNION` (deduplication), `UNION ALL` (all rows), `INTERSECT` (intersection), `EXCEPT` (difference)
  - **Join Variants**: `INNER JOIN`, `LEFT OUTER JOIN`, `RIGHT OUTER JOIN`, `FULL OUTER JOIN`, `CROSS JOIN`
  - **Derived Subqueries**: `SELECT * FROM (SELECT region, SUM(sales) AS tot FROM orders GROUP BY region) AS dt`
  - **Predicates & Filters**: `BETWEEN ... AND ...`, `IS NULL`, `IS NOT NULL`, `IN (...)`, `EXISTS (...)`
  - **Expressions & Casting**: Arithmetic (`+`, `-`, `*`, `/`, `%`), `CAST(col AS VARCHAR)`, `col::type`, `DISTINCT ON (...)`
  - **Row Locking**: `SELECT ... FOR UPDATE`, `SELECT ... FOR SHARE`
  - **Tableless Queries**: `SELECT NEXTVAL('seq_name')`, `SELECT UPPER('hello')`, `SELECT NOW()`
- **DML (Data Manipulation Language)**:
  - **Bulk Copy**: `INSERT INTO dst (id, name) SELECT id, name FROM src WHERE active = 1`
  - **Upsert**: `INSERT INTO tbl (id, name, score) VALUES (1, 'A', 100) ON CONFLICT (id) DO UPDATE SET score = EXCLUDED.score` / `DO NOTHING`
  - **Merge**: `MERGE INTO target USING source ON ...`
  - **Returning Clauses**: `INSERT/UPDATE/DELETE ... RETURNING id, name` / `RETURNING *`
- **DDL (Data Definition Language)**:
  - **Views & Materialized Views**: `CREATE VIEW`, `DROP VIEW`, `CREATE MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW`
  - **Sequences**: `CREATE SEQUENCE seq START WITH 1 INCREMENT BY 1`, `DROP SEQUENCE`, `nextval('seq')`, `currval('seq')`
  - **Triggers**: `CREATE TRIGGER`, `DROP TRIGGER`
  - **Table Alterations**: `ALTER TABLE tbl RENAME TO new_tbl`, `ALTER TABLE tbl RENAME COLUMN old TO new`, `TRUNCATE TABLE tbl`
  - **Composite Keys & Indexes**: `PRIMARY KEY (k1, k2)`, `CREATE INDEX idx ON tbl (c1, c2)`
  - **Extended Types**: `INT`, `BIGINT`, `FLOAT`, `VARCHAR`, `BOOLEAN`, `UUID`, `NUMERIC`, `TIMESTAMP`, `JSONB`, `VECTOR`
- **Multi-Tenant Security & Session GUC**:
  - **Row-Level Security (RLS)**: `ALTER TABLE ... ENABLE / DISABLE / FORCE / NO FORCE ROW LEVEL SECURITY`, `CREATE / ALTER / DROP POLICY ... AS PERMISSIVE | RESTRICTIVE FOR ALL | SELECT | INSERT | UPDATE | DELETE TO <role> USING (...) WITH CHECK (...)`
  - **Role Management**: `CREATE / ALTER / DROP ROLE [BYPASSRLS | SUPERUSER]`, `SET [LOCAL] ROLE`, `RESET ROLE`, `SHOW role`
  - **Custom Session GUC & Default Isolation Escalation**: `SET [LOCAL] app.tenant_id = '...'`, `current_setting('app.tenant_id', true)`, `set_config('app.tenant_id', '...', true)`. Weaker isolation levels (`READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ`) requested by ORMs or drivers automatically escalate to `SERIALIZABLE` by default (`SET supersql.compat_isolation = 'off'` opts into strict `0A000` rejection).
- **Cleanroom `pgx/v5`-Compatible API (`github.com/gosuda/supersql-alpha/pgx`)**:
  - Zero-external-dependency, in-process `Pool`, `PoolConn`, `Conn`, `Tx` (including nested `Tx.Begin(ctx)` via `SAVEPOINT`), `CommandTag`, `Rows`, `Row`, `Batch` / `SendBatch`, `CopyFrom`, `NamedArgs` (`@param`), native Go slice (`[]string`, `[]int64`, etc.) / UUID (`[16]byte`) / JSONB parameter binding & scanning, and generic collectors (`CollectRows`, `CollectOneRow`, `CollectExactlyOneRow`, `ForEachRow`, `RowTo`, `RowToStructByName`, `RowToStructByPos`, `RowToMap`).

### 7.3 Regular Expression Semantics

Regular expressions adhere strictly to the Go `regexp` (RE2) engine semantics. Backreferences, lookarounds, and certain non-linear flags are not supported. This is an intentional design choice to guarantee linear-time evaluation and prevent ReDoS vulnerabilities in embedded execution paths.

---

## 8. Explicitly Unsupported Features & Architectural Differences

SuperSQL intentionally departs from legacy PostgreSQL physical storage mechanisms to guarantee linear performance, memory bounds, and zero-CGO purity:

### 1. Physical Storage & Heap Tuple Management
- **`VACUUM`, `VACUUM FULL`, `FREEZE`**: Rejected with `0A000` (feature not supported). NeoSepia's **Active/Inactive Dual-Tier compaction** and monotonic timestamp `GCWatermark` pruning run automatically in a background maintenance loop started by `Open` (configured via `OpenOptions.Maintenance`); no `VACUUM` command is needed or accepted.
- **`TOAST` & `pglz` Compression**: Replaced by **Out-of-Line Vector Chunk Storage** with 24-byte indirect pointers in the primary PAX block.
- **Table OIDs & CTID System Columns**: NeoSepia is a pure columnar engine; physical row locations are logical vector offsets rather than static `(block, tuple)` disk pointers.

### 2. Low-Level Server Infrastructure & C System Catalogs
- **Shared Buffers & Checkpointer Process**: Replaced by Go runtime concurrency, byte-bounded LRU caches, and atomic manifest generation switches.
- **Raw File Access Functions**: File exploration primitives (`pg_read_file`, `pg_ls_dir`) are excluded to preserve embedded host sandbox integrity.

### 3. C Native Extensions & External Language Runtimes
- **`CREATE EXTENSION` for C-Based Extensions**: C-shared-library extensions (e.g., PostGIS C runtime, `pg_cron`) are excluded. SuperSQL is a self-contained, pure Go binary with zero-CGO dependencies.
- **Untrusted Procedural Languages**: `PL/Python`, `PL/Perl`, and `PL/Tcl` are omitted in favor of the sandboxed native `PL/pgSQL` interpreter.

### 4. Specialized Physical Index Access Methods
- **`BRIN`, `SP-GiST`, `GiST`, `GIN`**: Primary indexes use sorted PAX v2 SSTable runs with zone-map statistics; secondary indexes use persistent binary index runs.

### 5. Non-Linear Regular Expressions (Tcl ARE)
- Excluded in favor of RE2 linear-time semantics to prevent ReDoS vulnerabilities.

### 6. Legacy XML Types & PostGIS
- Excluded to keep the engine leaf-contract bounded and free of external XML/Geos C dependencies.

---

## 9. Regenerating zpgparse

Install Ragel on `PATH`, then run:

```sh
go generate ./internal/zpgparse/...
CGO_ENABLED=0 go test ./internal/zpgparse/...
```

`go generate` uses the `github.com/vitessio/goyacc` tool version pinned in `go.mod` through `go tool goyacc`. Its generated semantic union uses shared `uintptr` storage and `unsafe.Pointer` roots to keep pointer-bearing values visible to the GC. Edit `gram.y` and `scan.rl`, not the generated `y.go` or `scan.go`. `keywords.go` is generated from `pg18/kwlist.h` and the PG18 token enum.

---

## 10. Known Limitations

Deliberate, documented departures from PostgreSQL that are not bugs (tracked in `docs/RELEASE_BLOCKERS.md`):

- **PL/pgSQL `%TYPE` in routine signatures is an upstream superset.** Upstream libpg_query marks `%TYPE` in signatures invalid (`LookupTypeName` is unimplemented); this engine resolves the column type. Statements upstream calls invalid are accepted here.
- **RE2, not Tcl ARE.** Regular expressions use Go `regexp` linear-time semantics (§7.3); backreferences and lookarounds are rejected.
- **Embedded, not a server.** No network wire-protocol server and no `pg_hba.conf`; a single process owns the directory (`.lock`) and the certified clock, while in-process multi-tenant roles (`CREATE ROLE`, `SET [LOCAL] ROLE`) and Row-Level Security (`CREATE POLICY`) are supported.
- **Catalog locks couple unrelated sessions (serializable-embedded, not MVCC catalog reads).** An ordinary statement takes shared locks over every catalog collection, and each transaction holds them until it commits or rolls back. While session A has uncommitted DDL (`BEGIN; CREATE TYPE t …`), session B's statements wait even when they do not touch `t` (for example `SELECT 1`); PostgreSQL answers `SELECT 1` immediately and fails `SELECT 's'::t::text` with `42704`. The reverse also holds: an idle `BEGIN; SELECT 1` blocks other sessions' DDL. Waits are unbounded by default. Bound them with `SET lock_timeout` (applies to every statement, including DDL; SQLSTATE `55P03`), `SET statement_timeout` (`57014`), `SET idle_in_transaction_session_timeout` (terminates the idle transaction with `25P03` and releases its locks), or context deadlines.
- **Conformance is measured, not complete.** The official PostgreSQL 18.4 regression corpus does not yet pass in full (last complete run: 6,001 of 51,885 statements, before the `63b091f` metadata-budget fix; the current HEAD has no completed totals yet). The differential suite against live `postgres:18.4` reports 114 steps and 0 mismatches at its last recorded run; unsupported features fail with `0A000` and are listed in `docs/reference/sql-compatibility.md`.

## 11. License

BSD-3-Clause — see [`LICENSE`](LICENSE). Bundled third-party attributions and vendored-source licenses are in [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md); the regenerated-grammar provenance is in [`internal/zpgparse/UPSTREAM`](internal/zpgparse/UPSTREAM).
