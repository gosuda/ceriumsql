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
│    • Go database/sql Driver ("supersql")           • Transactional Session Portals     │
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
│    • Active Tier SSTs (<gen>.<run>.active.sst, Leveled L1~L7, Latest Visible Versions) │
│    • Inactive Tier SSTs (<gen>.<window>.inactive.sst, Time-Windowed Historical MVCC)   │
│    • PAX v2 64KB Blocks (64B Header, 64B Column Descriptors, 40B MVCC Version Records) │
│    • No-Steal / Redo-Only WAL (Group Commit)       • Out-of-Line Vector Chunk Buffering│
│    • Bounded Batch Budget (columnar.ErrBatchBudget)• Generation Manifest (NSRUN001)   │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Component Structure & Codebase Map

| Layer | Package Path | Core Types & Interfaces | Role & Responsibility |
| :--- | :--- | :--- | :--- |
| **Public API & Driver** | `.` | `Open()`, `Connector`, `Driver` | Standard Go `database/sql` driver implementation (`"supersql"`) |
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

---

## 3. Storage Wire Format & Physical Layout

### 3.1 Directory Topology

```
<Data Directory>/
├── manifest                             # Generation run manifest (NSRUN001)
├── commits/<pos>.wal                    # Per-position commit segments (Redo WAL, No-Steal policy)
├── runs/base-<gen>.runs                 # Base run manifest (retires covered commit segments)
├── <gen>.<run_id>.active.sst            # Active Tier SST (Latest visible versions, PAX v2)
├── <gen>.<time_window>.inactive.sst     # Inactive Tier SST (Historical MVCC versions)
└── ...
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
- **No-Steal / Redo-Only WAL Replay**: Uncommitted data is kept exclusively in transactional memory overlays. Upon restart after an ungraceful shutdown, only durable committed batches in `wal.log` are replayed into clean generation states.
- **Torn-Write Detection**: CRC32 block and WAL record verification bounds replay strictly to the last valid atomic commit boundary.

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

```go
package main

import (
    "context"
    "database/sql"
    "fmt"
    "log"

    _ "github.com/gosuda/supersql-alpha"
)

func main() {
    ctx := context.Background()
    db, err := sql.Open("supersql", "./data_dir")
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    // 1. DDL
    _, _ = db.ExecContext(ctx, "CREATE TABLE accounts (id INT PRIMARY KEY, name VARCHAR, balance INT)")
    _, _ = db.ExecContext(ctx, "CREATE INDEX idx_acc_name ON accounts(name)")

    // 2. Transaction
    tx, _ := db.BeginTx(ctx, nil)
    _, _ = tx.ExecContext(ctx, "INSERT INTO accounts (id, name, balance) VALUES (1, 'Alice', 50000)")
    _, _ = tx.ExecContext(ctx, "INSERT INTO accounts (id, name, balance) VALUES (2, 'Bob', 85000)")
    _ = tx.Commit()

    // 3. Vectorized Query
    rows, err := db.QueryContext(ctx, "SELECT id, name, balance FROM accounts WHERE name = 'Alice'")
    if err != nil {
        log.Fatal(err)
    }
    defer rows.Close()

    for rows.Next() {
        var id, balance int64
        var name string
        _ = rows.Scan(&id, &name, &balance)
        fmt.Printf("Account: %d | %s | %d\n", id, name, balance)
    }
}
```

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
