package e2etest

import (
	"testing"
)

func TestDropPartitionedTableAutoDropsPartitionsAndRespectsRestrict(t *testing.T) {
	db, _ := openTestDB(t)
	ctx := t.Context()

	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	// 1. DROP TABLE on partitioned parent (without CASCADE) auto-drops nested partitions and indexes.
	exec(`CREATE TABLE prt (a INT, b INT) PARTITION BY RANGE (a)`)
	exec(`CREATE TABLE prt_p1 PARTITION OF prt FOR VALUES FROM (0) TO (100) PARTITION BY LIST (b)`)
	exec(`CREATE TABLE prt_p1_a PARTITION OF prt_p1 FOR VALUES IN (1, 2)`)
	exec(`CREATE TABLE prt_p2 PARTITION OF prt FOR VALUES FROM (100) TO (200)`)
	exec(`CREATE INDEX prt_a_idx ON prt (a)`)
	exec(`INSERT INTO prt VALUES (10, 1), (150, 2)`)

	exec(`DROP TABLE prt`)

	// Recreating the same name must succeed (no stale partition/table left behind).
	exec(`CREATE TABLE prt (a INT)`)
	exec(`DROP TABLE prt`)

	// 2. External view depending on a child partition still blocks DROP TABLE under RESTRICT (2BP01).
	exec(`CREATE TABLE prt_ext (a INT) PARTITION BY RANGE (a)`)
	exec(`CREATE TABLE prt_ext_1 PARTITION OF prt_ext FOR VALUES FROM (0) TO (10)`)
	exec(`CREATE VIEW prt_ext_v AS SELECT a FROM prt_ext_1`)
	if _, err := db.ExecContext(ctx, `DROP TABLE prt_ext`); sqlStateOf(err) != "2BP01" {
		t.Fatalf("DROP TABLE prt_ext with view on child = %v (SQLSTATE=%q), want 2BP01", err, sqlStateOf(err))
	}
	exec(`DROP TABLE prt_ext CASCADE`)

	// 3. Ordinary INHERITS child still blocks DROP TABLE parent under RESTRICT (2BP01).
	exec(`CREATE TABLE inh_parent (id INT)`)
	exec(`CREATE TABLE inh_child (extra TEXT) INHERITS (inh_parent)`)
	if _, err := db.ExecContext(ctx, `DROP TABLE inh_parent`); sqlStateOf(err) != "2BP01" {
		t.Fatalf("DROP TABLE inh_parent with INHERITS child = %v (SQLSTATE=%q), want 2BP01", err, sqlStateOf(err))
	}
	exec(`DROP TABLE inh_parent CASCADE`)

	// 4. Temporary table DROP parent+child and diamond CASCADE leave no stale parent counts or resurrected objects.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()
	connExec := func(q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("conn exec %q: %v", q, err)
		}
	}
	connExec(`CREATE TEMP TABLE tp_both (id INT)`)
	connExec(`CREATE TEMP TABLE tc_both (extra TEXT) INHERITS (tp_both)`)
	connExec(`DROP TABLE tp_both, tc_both`)
	// Recreating tc_both must succeed (not resurrected by updates loop).
	connExec(`CREATE TEMP TABLE tc_both (id INT)`)
	connExec(`DROP TABLE tc_both`)

	connExec(`CREATE TEMP TABLE tp1 (a INT)`)
	connExec(`CREATE TEMP TABLE tp2 (b INT)`)
	connExec(`CREATE TEMP TABLE tdc () INHERITS (tp1, tp2)`)
	connExec(`DROP TABLE tp1 CASCADE`)
	// Surviving temp parent tp2 must remain writable after version bump.
	connExec(`INSERT INTO tp2 VALUES (42)`)
	// tp2 has no remaining children; RESTRICT drop must succeed.
	connExec(`DROP TABLE tp2`)

	// 5. Same-transaction permanent surviving parent DML + 3-level hierarchy DROP CASCADE.
	exec(`CREATE TABLE perm_p1 (a INT)`)
	exec(`CREATE TABLE perm_p2 (b INT)`)
	exec(`CREATE TABLE perm_dc () INHERITS (perm_p1, perm_p2)`)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE perm_p1 CASCADE`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx DROP perm_p1 CASCADE: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO perm_p2 VALUES (99)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT surviving perm_p2: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx Commit: %v", err)
	}
	var gotB int
	if err := db.QueryRowContext(ctx, `SELECT b FROM perm_p2`).Scan(&gotB); err != nil || gotB != 99 {
		t.Fatalf("perm_p2 = (%d, %v), want (99, nil)", gotB, err)
	}

	// 3-level hierarchy DROP TABLE c, gp CASCADE (bound.Updates() includes dropped middle table p).
	exec(`CREATE TABLE h_gp (a INT)`)
	exec(`CREATE TABLE h_p (b INT) INHERITS (h_gp)`)
	exec(`CREATE INDEX h_p_idx ON h_p (b)`)
	exec(`CREATE TABLE h_c (c INT) INHERITS (h_p)`)
	exec(`DROP TABLE h_c, h_gp CASCADE`)

	// ALTER TABLE DROP COLUMN CASCADE with referencing FK drops the FK constraint, not the referencing table.
	exec(`CREATE TABLE fk_drop_base (id INT PRIMARY KEY, x INT UNIQUE)`)
	exec(`CREATE TABLE fk_drop_ref (id INT PRIMARY KEY, rx INT REFERENCES fk_drop_base(x))`)
	exec(`INSERT INTO fk_drop_base VALUES (1, 10)`)
	exec(`INSERT INTO fk_drop_ref VALUES (1, 10)`)
	exec(`ALTER TABLE fk_drop_base DROP COLUMN x CASCADE`)
	var refCount int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM fk_drop_ref`).Scan(&refCount); err != nil || refCount != 1 {
		t.Fatalf("fk_drop_ref surviving rows = (%d, %v), want (1, nil)", refCount, err)
	}

	// Composite FK DROP COLUMN CASCADE must prune all referenced column deps so DROP TABLE RESTRICT succeeds.
	exec(`CREATE TABLE comp_p (x INT, y INT, UNIQUE (x, y))`)
	exec(`CREATE TABLE comp_c (a INT, b INT, FOREIGN KEY (a, b) REFERENCES comp_p(x, y))`)
	exec(`INSERT INTO comp_p VALUES (1, 2)`)
	exec(`INSERT INTO comp_c VALUES (1, 2)`)
	exec(`ALTER TABLE comp_p DROP COLUMN x CASCADE`)
	exec(`DROP TABLE comp_p`)
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM comp_c`).Scan(&refCount); err != nil || refCount != 1 {
		t.Fatalf("comp_c surviving rows = (%d, %v), want (1, nil)", refCount, err)
	}

	// Same-tx DROP partition must not leave dropped partition in uncommittedTargets hierarchy.
	exec(`CREATE TABLE p_drop_tx (a INT) PARTITION BY RANGE (a)`)
	exec(`CREATE TABLE p_drop_tx_1 PARTITION OF p_drop_tx FOR VALUES FROM (0) TO (10)`)
	exec(`CREATE TABLE p_drop_tx_2 PARTITION OF p_drop_tx FOR VALUES FROM (10) TO (20)`)
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx p_drop_tx: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `DROP TABLE p_drop_tx_1`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 DROP p_drop_tx_1: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `INSERT INTO p_drop_tx VALUES (5)`); sqlStateOf(err) != "23514" {
		_ = tx2.Rollback()
		t.Fatalf("tx2 INSERT into dropped partition range = %v (SQLSTATE=%q), want 23514", err, sqlStateOf(err))
	}
	_ = tx2.Rollback()
}

func TestInheritsColumnOrderMatchesPostgres(t *testing.T) {
	db, _ := openTestDB(t)
	ctx := t.Context()

	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	// Reproduces test_setup.sql road/shighway column order: parent columns FIRST, child columns AFTER.
	exec(`CREATE TABLE road (name TEXT, code INT)`)
	exec(`INSERT INTO road VALUES ('State Hwy 1', 101)`)
	exec(`CREATE TABLE shighway (surface TEXT) INHERITS (road)`)
	exec(`INSERT INTO shighway SELECT *, 'asphalt' FROM ONLY road`)

	var name, surface string
	var code int
	if err := db.QueryRowContext(ctx, `SELECT * FROM shighway`).Scan(&name, &code, &surface); err != nil {
		t.Fatalf("SELECT * FROM shighway: %v", err)
	}
	if name != "State Hwy 1" || code != 101 || surface != "asphalt" {
		t.Fatalf("shighway row = (%q, %d, %q), want (State Hwy 1, 101, asphalt)", name, code, surface)
	}

	// Multi-parent diamond inheritance + local override + LIKE merging onto inherited column.
	exec(`CREATE TABLE p1 (a INT, b TEXT)`)
	exec(`CREATE TABLE p2 (b TEXT, c INT)`)
	exec(`CREATE TABLE like_src (b TEXT NOT NULL, d INT DEFAULT 5)`)
	exec(`CREATE TABLE diamond (LIKE like_src INCLUDING DEFAULTS, e TEXT) INHERITS (p1, p2)`)
	exec(`INSERT INTO diamond (a, b, c, e) VALUES (1, 'ok', 2, 'tail')`)

	var a, c, d int
	var b, e string
	if err := db.QueryRowContext(ctx, `SELECT * FROM diamond`).Scan(&a, &b, &c, &d, &e); err != nil {
		t.Fatalf("SELECT * FROM diamond: %v", err)
	}
	if a != 1 || b != "ok" || c != 2 || d != 5 || e != "tail" {
		t.Fatalf("diamond row = (%d, %q, %d, %d, %q), want (1, ok, 2, 5, tail)", a, b, c, d, e)
	}

	// Duplicate local column still fails 42701.
	if _, err := db.ExecContext(ctx, `CREATE TABLE dup_local (x INT, x INT) INHERITS (p1)`); sqlStateOf(err) != "42701" {
		t.Fatalf("duplicate local column = %v (SQLSTATE=%q), want 42701", err, sqlStateOf(err))
	}

	// INHERITS + GENERATED / DEFAULT / LIKE validation matrix.
	exec(`CREATE TABLE g_parent (a INT, g INT GENERATED ALWAYS AS (a * 2) STORED)`)
	if _, err := db.ExecContext(ctx, `CREATE TABLE g_bad_def (g INT DEFAULT 5) INHERITS (g_parent)`); sqlStateOf(err) != "42804" {
		t.Fatalf("DEFAULT on inherited generated column = %v (SQLSTATE=%q), want 42804", err, sqlStateOf(err))
	}
	exec(`CREATE TABLE g_plain_parent (a INT, x INT)`)
	if _, err := db.ExecContext(ctx, `CREATE TABLE g_bad_gen (x INT GENERATED ALWAYS AS (a * 2) STORED) INHERITS (g_plain_parent)`); sqlStateOf(err) != "42804" {
		t.Fatalf("GENERATED on inherited non-generated column = %v (SQLSTATE=%q), want 42804", err, sqlStateOf(err))
	}
	exec(`CREATE TABLE g_like_src (a INT, x INT GENERATED ALWAYS AS (a * 3) STORED)`)
	// LIKE without INCLUDING GENERATED must succeed against a non-generated inherited column.
	exec(`CREATE TABLE g_like_ok (LIKE g_like_src) INHERITS (g_plain_parent)`)
	// LIKE p + INHERITS (p) must preserve the parent inheritance dependency.
	exec(`CREATE TABLE g_like_self (LIKE g_plain_parent) INHERITS (g_plain_parent)`)

	// Domain DEFAULT must not shadow explicit parent column DEFAULT or hide parent default conflicts.
	exec(`CREATE DOMAIN dom_def AS INT DEFAULT 10`)
	exec(`CREATE TABLE dom_p1 (x dom_def DEFAULT 20)`)
	exec(`CREATE TABLE dom_p2 (x dom_def DEFAULT 30)`)
	exec(`CREATE TABLE dom_c () INHERITS (dom_p1)`)
	exec(`INSERT INTO dom_c DEFAULT VALUES`)
	var domVal int
	if err := db.QueryRowContext(ctx, `SELECT x FROM dom_c`).Scan(&domVal); err != nil || domVal != 20 {
		t.Fatalf("dom_c inherited explicit default = (%d, %v), want (20, nil)", domVal, err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE dom_conflict () INHERITS (dom_p1, dom_p2)`); sqlStateOf(err) != "42804" {
		t.Fatalf("domain multi-parent default conflict = %v (SQLSTATE=%q), want 42804", err, sqlStateOf(err))
	}

	// Child generated column must not reference an inherited VIRTUAL generated column.
	exec(`CREATE TABLE vg_parent (a INT, b INT GENERATED ALWAYS AS (a * 2) VIRTUAL)`)
	if _, err := db.ExecContext(ctx, `CREATE TABLE vg_bad (d INT GENERATED ALWAYS AS (b + 1) STORED) INHERITS (vg_parent)`); err == nil {
		t.Fatal("expected error referencing inherited VIRTUAL generated column from child generated column")
	}

	// ALTER TABLE ... INHERIT on child with existing CHECK constraint must reconcile self-dependency version.
	exec(`CREATE TABLE inh_chk_p (a INT, CHECK (a > 0))`)
	exec(`CREATE TABLE inh_chk_c (a INT CHECK (a < 100))`)
	exec(`ALTER TABLE inh_chk_c INHERIT inh_chk_p`)

	// Child identity column inheriting parent DEFAULT must not allocate a conflicting DefaultOID.
	exec(`CREATE TABLE id_def_p (x INT DEFAULT 5)`)
	exec(`CREATE TABLE id_def_c (x INT GENERATED ALWAYS AS IDENTITY) INHERITS (id_def_p)`)
	exec(`INSERT INTO id_def_c DEFAULT VALUES`)
}

func TestPolymorphicRoutineDDLRangeTypesReindexAndExplainExecute(t *testing.T) {
	db, _ := openTestDB(t)
	ctx := t.Context()

	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	// WS3-C: Polymorphic pseudo-types in DROP/ALTER/COMMENT/GRANT routine DDL.
	exec(`CREATE FUNCTION poly_id(x anyelement) RETURNS anyelement LANGUAGE sql AS $$ SELECT x $$`)
	exec(`COMMENT ON FUNCTION poly_id(anyelement) IS 'identity'`)
	exec(`ALTER FUNCTION poly_id(anyelement) RENAME TO poly_id2`)
	exec(`DROP FUNCTION poly_id2(anyelement)`)

	exec(`CREATE FUNCTION poly_arr(x anyarray) RETURNS anyarray LANGUAGE sql AS $$ SELECT x $$`)
	exec(`DROP FUNCTION poly_arr(anyarray)`)

	// WS3-D: CREATE TYPE AS RANGE with builtin subtype_diff (float8mi) and collation "C".
	exec(`CREATE TYPE float8range AS RANGE (subtype = float8, subtype_diff = float8mi)`)
	exec(`CREATE TYPE textrange AS RANGE (subtype = text, collation = "C")`)
	var contained bool
	if err := db.QueryRowContext(ctx, `SELECT '[1.5, 4.5)'::float8range @> 2.5::float8`).Scan(&contained); err != nil {
		t.Fatalf("float8range @>: %v", err)
	}
	if !contained {
		t.Fatal("expected [1.5, 4.5) to contain 2.5")
	}

	// WS3-E: REINDEX INDEX CONCURRENTLY.
	exec(`CREATE TABLE reidx_t (id INT PRIMARY KEY, v INT)`)
	exec(`CREATE INDEX reidx_t_v ON reidx_t (v)`)
	exec(`INSERT INTO reidx_t VALUES (1, 10), (2, 20)`)
	exec(`REINDEX INDEX CONCURRENTLY reidx_t_v`)

	// WS3-F: EXPLAIN EXECUTE with parameters and RLS.
	exec(`CREATE TABLE exp_t (id INT PRIMARY KEY, v INT)`)
	exec(`INSERT INTO exp_t VALUES (1, 100), (2, 200)`)
	exec(`ALTER TABLE exp_t ENABLE ROW LEVEL SECURITY`)
	exec(`CREATE POLICY exp_all ON exp_t USING (id > 0)`)

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `PREPARE p_exp(int) AS SELECT v FROM exp_t WHERE id = $1`); err != nil {
		t.Fatalf("PREPARE: %v", err)
	}
	rows, err := conn.QueryContext(ctx, `EXPLAIN (COSTS OFF) EXECUTE p_exp(2)`)
	if err != nil {
		t.Fatalf("EXPLAIN EXECUTE: %v", err)
	}
	var lines int
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan explain: %v", err)
		}
		lines++
	}
	rows.Close()
	if err := rows.Err(); err != nil || lines == 0 {
		t.Fatalf("EXPLAIN EXECUTE lines=%d, err=%v", lines, err)
	}
}
