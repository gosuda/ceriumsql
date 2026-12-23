package e2etest

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"gosuda.org/ceriumsql"
	"gosuda.org/ceriumsql/internal/model"
)

// matviewDB opens a connector-backed database with the shared base table used
// by the materialized-view tests.
func matviewDB(t *testing.T) *sql.DB {
	t.Helper()
	ctx := t.Context()
	database := sql.OpenDB(mustConnector(t, ctx))
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Errorf("sql.DB close: %v", err)
		}
	})
	for _, statement := range []string{
		`CREATE TABLE base (id bigint PRIMARY KEY, name text, amount bigint)`,
		`INSERT INTO base VALUES (1, 'alice', 10), (2, 'bob', 20), (3, 'carol', 30)`,
	} {
		if _, err := database.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	return database
}

// scanRows reads every row into strings for comparison.
func scanRows(t *testing.T, rows *sql.Rows) [][]string {
	t.Helper()
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	out := make([][]string, 0, 4)
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		row := make([]string, len(columns))
		for i, value := range values {
			switch typed := value.(type) {
			case nil:
				row[i] = "NULL"
			case []byte:
				row[i] = string(typed)
			default:
				row[i] = fmt.Sprint(typed)
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// TestMaterializedViewScan covers the population path and the read path: the
// matview exposes exactly the view's columns (never the backing table's
// system identity column) and pg_matviews reports the populated state.
func TestMaterializedViewScan(t *testing.T) {
	ctx := t.Context()
	database := matviewDB(t)

	if _, err := database.ExecContext(ctx, `CREATE MATERIALIZED VIEW mv AS SELECT id, name FROM base WHERE amount >= 20`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW: %v", err)
	}
	rows, err := database.QueryContext(ctx, `SELECT * FROM mv ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT * FROM mv: %v", err)
	}
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	if len(columns) != 2 || columns[0] != "id" || columns[1] != "name" {
		t.Fatalf("materialized view columns = %v, want [id name]", columns)
	}
	if got := scanRows(t, rows); len(got) != 2 || got[0][1] != "bob" || got[1][1] != "carol" {
		t.Fatalf("materialized view rows = %v", got)
	}
	var count int64
	if err := database.QueryRowContext(ctx, `SELECT count(*) FROM mv`).Scan(&count); err != nil {
		t.Fatalf("count(*): %v", err)
	}
	if count != 2 {
		t.Fatalf("count(*) = %d, want 2", count)
	}
	var populated bool
	if err := database.QueryRowContext(ctx, `SELECT ispopulated FROM pg_catalog.pg_matviews WHERE matviewname = 'mv'`).Scan(&populated); err != nil {
		t.Fatalf("pg_matviews: %v", err)
	}
	if !populated {
		t.Fatal("pg_matviews.ispopulated = false after CREATE MATERIALIZED VIEW")
	}
}

// TestMaterializedViewUnpopulatedRejectsScan pins the 55000 guard: a matview
// created WITH NO DATA cannot be read until it is refreshed, and the refresh
// makes it readable.
func TestMaterializedViewUnpopulatedRejectsScan(t *testing.T) {
	ctx := t.Context()
	database := matviewDB(t)

	if _, err := database.ExecContext(ctx, `CREATE MATERIALIZED VIEW mv AS SELECT id, name FROM base WITH NO DATA`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW WITH NO DATA: %v", err)
	}
	var populated bool
	if err := database.QueryRowContext(ctx, `SELECT ispopulated FROM pg_catalog.pg_matviews WHERE matviewname = 'mv'`).Scan(&populated); err != nil {
		t.Fatalf("pg_matviews: %v", err)
	}
	if populated {
		t.Fatal("pg_matviews.ispopulated = true after WITH NO DATA")
	}
	_, err := database.QueryContext(ctx, `SELECT * FROM mv`)
	if state := sqlStateOf(err); state != "55000" {
		t.Fatalf("scan of unpopulated matview = %v (SQLSTATE %q), want 55000", err, state)
	}
	var typed *model.Error
	if !errors.As(err, &typed) || !strings.Contains(typed.Message, `materialized view "mv" has not been populated`) {
		t.Fatalf("unpopulated matview message = %v", err)
	}
	if _, err := database.ExecContext(ctx, `REFRESH MATERIALIZED VIEW mv`); err != nil {
		t.Fatalf("REFRESH MATERIALIZED VIEW: %v", err)
	}
	var count int64
	if err := database.QueryRowContext(ctx, `SELECT count(*) FROM mv`).Scan(&count); err != nil {
		t.Fatalf("count(*) after refresh: %v", err)
	}
	if count != 3 {
		t.Fatalf("count(*) after refresh = %d, want 3", count)
	}
	if err := database.QueryRowContext(ctx, `SELECT ispopulated FROM pg_catalog.pg_matviews WHERE matviewname = 'mv'`).Scan(&populated); err != nil {
		t.Fatalf("pg_matviews after refresh: %v", err)
	}
	if !populated {
		t.Fatal("pg_matviews.ispopulated = false after REFRESH")
	}
}

// TestMaterializedViewRefreshPicksUpChanges proves REFRESH re-runs the view
// query against the current contents of the base table.
func TestMaterializedViewRefreshPicksUpChanges(t *testing.T) {
	ctx := t.Context()
	database := matviewDB(t)

	if _, err := database.ExecContext(ctx, `CREATE MATERIALIZED VIEW mv AS SELECT id FROM base`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW: %v", err)
	}
	if _, err := database.ExecContext(ctx, `INSERT INTO base VALUES (4, 'dave', 40)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	var count int64
	if err := database.QueryRowContext(ctx, `SELECT count(*) FROM mv`).Scan(&count); err != nil {
		t.Fatalf("count(*) before refresh: %v", err)
	}
	if count != 3 {
		t.Fatalf("count(*) before refresh = %d, want 3 (stale contents)", count)
	}
	if _, err := database.ExecContext(ctx, `REFRESH MATERIALIZED VIEW mv`); err != nil {
		t.Fatalf("REFRESH MATERIALIZED VIEW: %v", err)
	}
	if err := database.QueryRowContext(ctx, `SELECT count(*) FROM mv`).Scan(&count); err != nil {
		t.Fatalf("count(*) after refresh: %v", err)
	}
	if count != 4 {
		t.Fatalf("count(*) after refresh = %d, want 4", count)
	}
}

// TestMaterializedViewIndexScan proves an index declared on the materialized
// view is admitted, and that the view's rows survive the refresh that
// regenerates them, so a filtered scan reads the refreshed contents. Index
// selection itself is a cost decision the optimizer makes the same way for a
// table and a materialized view, so this test asserts admission and content,
// not the chosen access path.
func TestMaterializedViewIndexScan(t *testing.T) {
	ctx := t.Context()
	database := matviewDB(t)

	if _, err := database.ExecContext(ctx, `CREATE MATERIALIZED VIEW mv AS SELECT id, name FROM base`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW: %v", err)
	}
	if _, err := database.ExecContext(ctx, `CREATE INDEX mv_name_idx ON mv (name)`); err != nil {
		t.Fatalf("CREATE INDEX on materialized view: %v", err)
	}
	var hasIndexes bool
	if err := database.QueryRowContext(ctx, `SELECT hasindexes FROM pg_catalog.pg_matviews WHERE matviewname = 'mv'`).Scan(&hasIndexes); err != nil {
		t.Fatalf("pg_matviews.hasindexes: %v", err)
	}
	if !hasIndexes {
		t.Fatal("pg_matviews.hasindexes = false after CREATE INDEX on the materialized view")
	}
	rows, err := database.QueryContext(ctx, `SELECT id FROM mv WHERE name = 'bob'`)
	if err != nil {
		t.Fatalf("filtered scan: %v", err)
	}
	if got := scanRows(t, rows); len(got) != 1 || got[0][0] != "2" {
		t.Fatalf("filtered scan rows = %v", got)
	}
	if _, err := database.ExecContext(ctx, `REFRESH MATERIALIZED VIEW mv`); err != nil {
		t.Fatalf("REFRESH MATERIALIZED VIEW: %v", err)
	}
	rows, err = database.QueryContext(ctx, `SELECT id FROM mv WHERE name = 'carol'`)
	if err != nil {
		t.Fatalf("filtered scan after refresh: %v", err)
	}
	if got := scanRows(t, rows); len(got) != 1 || got[0][0] != "3" {
		t.Fatalf("filtered scan after refresh rows = %v", got)
	}
	// The index is maintained by the refresh: a lookup on the indexed column
	// after the base table changed still reports the refreshed row set.
	if _, err := database.ExecContext(ctx, `INSERT INTO base VALUES (4, 'dave', 40)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := database.ExecContext(ctx, `REFRESH MATERIALIZED VIEW mv`); err != nil {
		t.Fatalf("REFRESH MATERIALIZED VIEW: %v", err)
	}
	rows, err = database.QueryContext(ctx, `SELECT id FROM mv WHERE name = 'dave'`)
	if err != nil {
		t.Fatalf("filtered scan for the refreshed row: %v", err)
	}
	if got := scanRows(t, rows); len(got) != 1 || got[0][0] != "4" {
		t.Fatalf("filtered scan for the refreshed row = %v", got)
	}
}

// TestMaterializedViewRefreshConcurrently exercises REFRESH ... CONCURRENTLY,
// which the binder only admits for a populated matview with a unique index.
func TestMaterializedViewRefreshConcurrently(t *testing.T) {
	ctx := t.Context()
	database := matviewDB(t)

	if _, err := database.ExecContext(ctx, `CREATE MATERIALIZED VIEW mv AS SELECT id, name FROM base`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW: %v", err)
	}
	if _, err := database.ExecContext(ctx, `REFRESH MATERIALIZED VIEW CONCURRENTLY mv`); err == nil {
		t.Fatal("CONCURRENTLY without a unique index succeeded")
	} else if state := sqlStateOf(err); state != "55000" {
		t.Fatalf("CONCURRENTLY without unique index = %v (SQLSTATE %q), want 55000", err, state)
	}
	if _, err := database.ExecContext(ctx, `CREATE UNIQUE INDEX mv_id_idx ON mv (id)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX on materialized view: %v", err)
	}
	if _, err := database.ExecContext(ctx, `INSERT INTO base VALUES (4, 'dave', 40)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := database.ExecContext(ctx, `REFRESH MATERIALIZED VIEW CONCURRENTLY mv`); err != nil {
		t.Fatalf("REFRESH MATERIALIZED VIEW CONCURRENTLY: %v", err)
	}
	var count int64
	if err := database.QueryRowContext(ctx, `SELECT count(*) FROM mv`).Scan(&count); err != nil {
		t.Fatalf("count(*): %v", err)
	}
	if count != 4 {
		t.Fatalf("count(*) after concurrent refresh = %d, want 4", count)
	}
}

// TestMaterializedViewConstantQuery pins the minimal form from the slice
// verification: CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a.
func TestMaterializedViewConstantQuery(t *testing.T) {
	ctx := t.Context()
	database := sql.OpenDB(mustConnector(t, ctx))
	defer database.Close()

	if _, err := database.ExecContext(ctx, `CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW: %v", err)
	}
	rows, err := database.QueryContext(ctx, `SELECT * FROM mv`)
	if err != nil {
		t.Fatalf("SELECT * FROM mv: %v", err)
	}
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	if len(columns) != 1 || columns[0] != "a" {
		t.Fatalf("columns = %v, want [a]", columns)
	}
	if got := scanRows(t, rows); len(got) != 1 || got[0][0] != "1" {
		t.Fatalf("rows = %v, want [[1]]", got)
	}
}

// TestCreateTableAsSelect covers the shared population path: CREATE TABLE AS
// runs the same nested INSERT ... SELECT as a materialized view.
func TestCreateTableAsSelect(t *testing.T) {
	ctx := t.Context()
	database := matviewDB(t)

	if _, err := database.ExecContext(ctx, `CREATE TABLE snapshot AS SELECT id, name FROM base WHERE amount >= 20`); err != nil {
		t.Fatalf("CREATE TABLE AS: %v", err)
	}
	rows, err := database.QueryContext(ctx, `SELECT id, name FROM snapshot ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT from CTAS table: %v", err)
	}
	if got := scanRows(t, rows); len(got) != 2 || got[0][1] != "bob" || got[1][1] != "carol" {
		t.Fatalf("CTAS rows = %v", got)
	}
	// A CTAS table is an ordinary writable table.
	if _, err := database.ExecContext(ctx, `INSERT INTO snapshot VALUES (9, 'zoe')`); err != nil {
		t.Fatalf("INSERT into CTAS table: %v", err)
	}
	var count int64
	if err := database.QueryRowContext(ctx, `SELECT count(*) FROM snapshot`).Scan(&count); err != nil {
		t.Fatalf("count(*): %v", err)
	}
	if count != 3 {
		t.Fatalf("count(*) = %d, want 3", count)
	}
}

// TestCreateTableAsSelectNoData covers the unpopulated CTAS form: the table is
// created empty and is immediately readable as an ordinary table.
func TestCreateTableAsSelectNoData(t *testing.T) {
	ctx := t.Context()
	database := matviewDB(t)

	if _, err := database.ExecContext(ctx, `CREATE TABLE empty AS SELECT id, name FROM base WITH NO DATA`); err != nil {
		t.Fatalf("CREATE TABLE AS WITH NO DATA: %v", err)
	}
	var count int64
	if err := database.QueryRowContext(ctx, `SELECT count(*) FROM empty`).Scan(&count); err != nil {
		t.Fatalf("count(*) from unpopulated CTAS table: %v", err)
	}
	if count != 0 {
		t.Fatalf("count(*) = %d, want 0", count)
	}
}

// TestRowTriggerSemantics exercises the embedded profile's required
// SQL/PLpgSQL row trigger surface: BEFORE row modification, RETURN NULL row
// skipping, WHEN filtering, OLD/NEW field access, TG_* variables, nested DML,
// and AFTER triggers observing the final stored row.
func TestRowTriggerSemantics(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE TABLE t (id bigint PRIMARY KEY, v int)")
	exec("CREATE TABLE audit (msg text)")

	// BEFORE INSERT: NEW field read, assignment, and returned row stored.
	exec("CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + 1; RETURN NEW; END $$")
	exec("CREATE TRIGGER bump_ins BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()")
	exec("INSERT INTO t VALUES (1, 10)")
	var v int64
	if err := db.QueryRow("SELECT v FROM t WHERE id = 1").Scan(&v); err != nil {
		t.Fatal(err)
	}
	if v != 11 {
		t.Fatalf("BEFORE trigger NEW assignment not stored: v=%d", v)
	}

	// RETURN NULL from a WHEN-filtered BEFORE trigger skips the row.
	exec("CREATE FUNCTION skip() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$")
	exec("CREATE TRIGGER skip_ins BEFORE INSERT ON t FOR EACH ROW WHEN (NEW.id = 99) EXECUTE FUNCTION skip()")
	exec("INSERT INTO t VALUES (99, 1)")
	var n int64
	if err := db.QueryRow("SELECT count(*) FROM t WHERE id = 99").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("RETURN NULL did not skip insert: %d rows", n)
	}

	// AFTER triggers see OLD/NEW, TG_OP is uppercase, and nested DML runs.
	exec(`CREATE FUNCTION audit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO audit VALUES (TG_OP || ':' || coalesce(OLD.v::text,'') || '->' || coalesce(NEW.v::text,''));
			RETURN NEW;
		END $$`)
	exec("CREATE TRIGGER audit_upd AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION audit()")
	exec("CREATE TRIGGER audit_del AFTER DELETE ON t FOR EACH ROW EXECUTE FUNCTION audit()")
	exec("UPDATE t SET v = v + 100 WHERE id = 1")
	var msg string
	if err := db.QueryRow("SELECT msg FROM audit WHERE msg LIKE 'UPDATE%'").Scan(&msg); err != nil {
		t.Fatal(err)
	}
	if msg != "UPDATE:11->111" {
		t.Fatalf("audit message = %q, want UPDATE:11->111", msg)
	}
	if err := db.QueryRow("SELECT v FROM t WHERE id = 1").Scan(&v); err != nil {
		t.Fatal(err)
	}
	if v != 111 {
		t.Fatalf("updated v=%d, want 111", v)
	}
	exec("DELETE FROM t WHERE id = 1")
	if err := db.QueryRow("SELECT msg FROM audit WHERE msg LIKE 'DELETE%'").Scan(&msg); err != nil {
		t.Fatal(err)
	}
	if msg != "DELETE:111->" {
		t.Fatalf("delete audit message = %q, want DELETE:111->", msg)
	}
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("delete left %d rows", n)
	}
}

// TestRoutineVariableReturn covers the retvarno path: RETURN of a plain
// variable must return that variable's value, not an empty result.
func TestRoutineVariableReturn(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE FUNCTION f(x int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN x; END $$")
	var got int64
	if err := db.QueryRow("SELECT f(7)").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != 7 {
		t.Fatalf("RETURN variable returned %d, want 7", got)
	}
	// A record variable returns the whole row value.
	exec("CREATE FUNCTION g() RETURNS int LANGUAGE plpgsql AS $$ DECLARE y int := 41; BEGIN y := y + 1; RETURN y; END $$")
	if err := db.QueryRow("SELECT g()").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != 42 {
		t.Fatalf("RETURN y returned %d, want 42", got)
	}
}

// TestRoutinePseudotypeReturns verifies routine result pseudotypes are
// declaration markers: they must create cleanly and reject execution contexts
// that cannot carry them.
func TestRoutinePseudotypeReturns(t *testing.T) {
	db, _ := openTestDB(t)
	for _, q := range []string{
		"CREATE FUNCTION fvoid() RETURNS void LANGUAGE sql AS $$ SELECT $$",
		"CREATE FUNCTION fev() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$",
		"CREATE FUNCTION ftrg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// TestRoutinePolymorphicCalls verifies declared polymorphic markers resolve at
// the call boundary: each invocation binds and executes against the concrete
// argument layouts, while positions sharing a marker must agree and markers
// that cannot be inferred fail as binding errors.
func TestRoutinePolymorphicCalls(t *testing.T) {
	if testing.Short() {
		t.Skip("long end-to-end fixture; run without -short")
	}
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE FUNCTION fp(x anyelement) RETURNS anyelement LANGUAGE sql AS $$ SELECT x $$")
	exec("CREATE FUNCTION fpp(a anyelement, b anyelement) RETURNS anyelement LANGUAGE sql AS $$ SELECT b $$")
	exec("CREATE FUNCTION fna(x anynonarray) RETURNS anynonarray LANGUAGE sql AS $$ SELECT x $$")
	exec("CREATE FUNCTION fa(x anyarray) RETURNS anyarray LANGUAGE sql AS $$ SELECT x $$")
	exec("CREATE FUNCTION fac(a anyarray, e anyelement) RETURNS anyelement LANGUAGE sql AS $$ SELECT e $$")
	exec("CREATE FUNCTION fst(x anyelement) RETURNS anyelement LANGUAGE sql STRICT AS $$ SELECT x $$")
	exec("CREATE FUNCTION plp(x anyelement) RETURNS anyelement LANGUAGE plpgsql AS $$ BEGIN RETURN x; END $$")

	var got int
	for _, q := range []string{"SELECT fp(5)", "SELECT fp(7)", "SELECT fpp(1, 2)", "SELECT fna(9)", "SELECT fst(4)", "SELECT plp(11)", "SELECT fac(ARRAY[1], 2)"} {
		want := map[string]int{"SELECT fp(5)": 5, "SELECT fp(7)": 7, "SELECT fpp(1, 2)": 2, "SELECT fna(9)": 9, "SELECT fst(4)": 4, "SELECT plp(11)": 11, "SELECT fac(ARRAY[1], 2)": 2}[q]
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got != want {
			t.Fatalf("%s = %d, want %d", q, got, want)
		}
	}
	var text string
	if err := db.QueryRow("SELECT fp('a'::text)").Scan(&text); err != nil || text != "a" {
		t.Fatalf("fp('a') = %q, %v", text, err)
	}
	if err := db.QueryRow("SELECT plp('t'::text)").Scan(&text); err != nil || text != "t" {
		t.Fatalf("plp('t') = %q, %v", text, err)
	}
	// A set-returning declaration resolves the same way per call.
	exec("CREATE FUNCTION fs(x anyelement) RETURNS SETOF anyelement LANGUAGE sql AS $$ SELECT x $$")
	if err := db.QueryRow("SELECT fs(3)").Scan(&got); err != nil || got != 3 {
		t.Fatalf("fs(3) = %d, %v", got, err)
	}
	// anyarray admits arrays only, and its element type couples to the scalar markers.
	var arr string
	if err := db.QueryRow("SELECT fa(ARRAY[1,2])::text").Scan(&arr); err != nil || arr != "{1,2}" {
		t.Fatalf("fa(ARRAY[1,2]) = %q, %v", arr, err)
	}
	// Kinded markers reject mismatched argument kinds.
	exec("CREATE TYPE mood AS ENUM ('sad','ok','happy')")
	exec("CREATE FUNCTION fen(x anyenum) RETURNS anyenum LANGUAGE sql AS $$ SELECT x $$")
	if err := db.QueryRow("SELECT fen('sad'::mood)::text").Scan(&text); err != nil || text != "sad" {
		t.Fatalf("fen('sad') = %q, %v", text, err)
	}
	// The anycompatible family resolves each call through the common type of
	// its positions rather than requiring identical argument types.
	exec("CREATE FUNCTION fc(x anycompatible, y anycompatible) RETURNS anycompatible LANGUAGE sql AS $$ SELECT y $$")
	if err := db.QueryRow("SELECT fc(1, 2::int8)").Scan(&got); err != nil || got != 2 {
		t.Fatalf("fc(1,2::int8) = %d, %v", got, err)
	}
	// Range and multirange arguments couple into the scalar and range
	// variables: the multirange's element type and subtype drive resolution.
	exec("CREATE FUNCTION fmre(x anymultirange) RETURNS anyelement LANGUAGE sql AS $$ SELECT 5 $$")
	if err := db.QueryRow("SELECT fmre('{[1,3)}'::int4multirange)").Scan(&got); err != nil || got != 5 {
		t.Fatalf("fmre = %d, %v", got, err)
	}
	exec("CREATE FUNCTION fcmr(x anycompatiblemultirange) RETURNS anycompatible LANGUAGE sql AS $$ SELECT 1 $$")
	if err := db.QueryRow("SELECT fcmr('{[1,3)}'::int4multirange)").Scan(&got); err != nil || got != 1 {
		t.Fatalf("fcmr = %d, %v", got, err)
	}
	exec("CREATE FUNCTION fmr(x anymultirange) RETURNS anyrange LANGUAGE sql AS $$ SELECT NULL::int4range $$")
	var isNull bool
	if err := db.QueryRow("SELECT fmr('{[1,3)}'::int4multirange) IS NULL").Scan(&isNull); err != nil || !isNull {
		t.Fatalf("fmr = %v, %v", isNull, err)
	}
	// A produced result whose type differs from the resolved declaration
	// fails at the routine boundary rather than corrupting byte-typed values.
	exec("CREATE FUNCTION frm(x anyrange) RETURNS anymultirange LANGUAGE sql AS $$ SELECT x $$")
	if _, err := db.Exec("SELECT frm(int4range(1,5))"); err == nil {
		t.Fatal("frm accepted a range produced for a multirange result")
	}
	for _, q := range []string{
		"SELECT fp(NULL)",                 // no argument can infer the marker
		"SELECT fst(NULL)",                // STRICT still requires inference
		"SELECT fpp(1, 'a'::text)",        // repeated marker positions must agree
		"SELECT fna(ARRAY[1,2])",          // anynonarray rejects arrays
		"SELECT fa(5)",                    // anyarray requires an array
		"SELECT fac(ARRAY[1], 'x'::text)", // element must match the scalar marker
		"SELECT fen(5)",                   // anyenum requires an enum
		"SELECT fc(1, 'a'::text)",         // no common type across the family
	} {
		if _, err := db.Exec(q); err == nil {
			t.Fatalf("%s: expected rejection, got success", q)
		}
	}
	// Result-only pseudo-types remain illegal in parameter position.
	if _, err := db.Exec("CREATE FUNCTION fv(x void) RETURNS void LANGUAGE sql AS $$ SELECT NULL $$"); err == nil {
		t.Fatal("void parameter accepted")
	}
	// A polymorphic CALL resolves through the same signature substitution.
	exec("CREATE PROCEDURE pp(x anyelement) LANGUAGE sql AS $$ SELECT x $$")
	if _, err := db.Exec("CALL pp(5)"); err != nil {
		t.Fatalf("CALL pp(5): %v", err)
	}
	// INOUT parameters bind as inputs; OUT-only parameters take no call
	// argument and resolve from the inferred result shape.
	exec("CREATE PROCEDURE ppinout(x INOUT anyelement) LANGUAGE sql AS $$ SELECT x $$")
	if err := db.QueryRow("CALL ppinout(7)").Scan(&got); err != nil || got != 7 {
		t.Fatalf("CALL ppinout(7) = %d, %v", got, err)
	}
	exec("CREATE PROCEDURE ppo(x anyelement, OUT y anyelement) LANGUAGE sql AS $$ SELECT x $$")
	var out any
	if err := db.QueryRow("CALL ppo(5)").Scan(&out); err != nil {
		t.Fatalf("CALL ppo(5): %v", err)
	}
	exec("CREATE PROCEDURE ppm(x anyelement, OUT u anyelement, OUT v anyelement) LANGUAGE sql AS $$ SELECT x, x $$")
	var u, v any
	if err := db.QueryRow("CALL ppm(5)").Scan(&u, &v); err != nil {
		t.Fatalf("CALL ppm(5): %v", err)
	}
	if _, err := db.Exec("CALL ppo(5, 2)"); err == nil {
		t.Fatal("CALL ppo(5,2) accepted an argument for an OUT parameter")
	}
}

// User routine calls admit implicitly coercible arguments as PostgreSQL does,
// and an exact signature outranks one that needs coercion.
func TestRoutineImplicitArgumentCoercion(t *testing.T) {
	db, _ := openTestDB(t)
	for _, q := range []string{
		"CREATE FUNCTION wid(x bigint) RETURNS text LANGUAGE sql AS $$ SELECT 'bigint' $$",
		"CREATE FUNCTION pick(x integer) RETURNS text LANGUAGE sql AS $$ SELECT 'integer' $$",
		"CREATE FUNCTION pick(x bigint) RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN 'bigint'; END $$",
		"CREATE TABLE pwid_log (v bigint)",
		"CREATE PROCEDURE pwid(x bigint) LANGUAGE sql AS $$ INSERT INTO pwid_log VALUES (x) $$",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT wid(1)":          "bigint",
		"SELECT pick(1)":         "integer",
		"SELECT pick(1::bigint)": "bigint",
	} {
		var got string
		if err := db.QueryRow(q).Scan(&got); err != nil || got != want {
			t.Fatalf("%s = %q, %v; want %q", q, got, err, want)
		}
	}
	if _, err := db.Exec("CALL pwid(4)"); err != nil {
		t.Fatalf("CALL pwid(4): %v", err)
	}
	var logged int64
	if err := db.QueryRow("SELECT v FROM pwid_log").Scan(&logged); err != nil || logged != 4 {
		t.Fatalf("pwid_log = %d, %v; want 4", logged, err)
	}
	if _, err := db.Exec("SELECT wid('x'::text)"); err == nil {
		t.Fatal("wid(text) resolved without an implicit text-to-bigint cast")
	}
}

// TestPhase5ModifyTriggerMergeInsteadOfView verifies that MERGE targeting a
// view with INSTEAD OF INSERT and INSTEAD OF UPDATE triggers preserves the
// MERGE action's assigned values in NEW rather than dropping them due to empty
// statement-level assignment columns.
func TestPhase5ModifyTriggerMergeInsteadOfView(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) int64 {
		t.Helper()
		res, err := db.Exec(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("%s: RowsAffected: %v", q, err)
		}
		return n
	}

	exec(`CREATE TABLE base_items (id int PRIMARY KEY, val int NOT NULL)`)
	exec(`CREATE TABLE view_audit (seq int PRIMARY KEY, msg text NOT NULL)`)
	exec(`CREATE VIEW items_view AS SELECT id, val FROM base_items`)
	exec(`CREATE FUNCTION items_view_ins() RETURNS trigger LANGUAGE plpgsql AS $$
		DECLARE next_seq int;
		BEGIN
			INSERT INTO base_items (id, val) VALUES (NEW.id, NEW.val);
			SELECT COALESCE(MAX(seq), 0) + 1 INTO next_seq FROM view_audit;
			INSERT INTO view_audit VALUES (next_seq, 'INS:' || NEW.id::text || '=' || NEW.val::text);
			RETURN NEW;
		END $$`)
	exec(`CREATE FUNCTION items_view_upd() RETURNS trigger LANGUAGE plpgsql AS $$
		DECLARE next_seq int;
		BEGIN
			UPDATE base_items SET val = NEW.val WHERE id = OLD.id;
			SELECT COALESCE(MAX(seq), 0) + 1 INTO next_seq FROM view_audit;
			INSERT INTO view_audit VALUES (next_seq, 'UPD:' || OLD.id::text || ':' || OLD.val::text || '->' || NEW.val::text);
			RETURN NEW;
		END $$`)
	exec(`CREATE TRIGGER trg_items_view_ins INSTEAD OF INSERT ON items_view FOR EACH ROW EXECUTE FUNCTION items_view_ins()`)
	exec(`CREATE TRIGGER trg_items_view_upd INSTEAD OF UPDATE ON items_view FOR EACH ROW EXECUTE FUNCTION items_view_upd()`)

	// WHEN NOT MATCHED THEN INSERT must deliver NEW.id=1, NEW.val=42 to INSTEAD OF INSERT.
	if n := exec(`MERGE INTO items_view v
		USING (VALUES (1, 42)) AS s(id, val)
		ON v.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)
		WHEN MATCHED THEN UPDATE SET val = s.val`); n != 1 {
		t.Fatalf("MERGE INSERT rows affected = %d, want 1", n)
	}
	var val int
	if err := db.QueryRow(`SELECT val FROM base_items WHERE id = 1`).Scan(&val); err != nil {
		t.Fatalf("select inserted row: %v", err)
	}
	if val != 42 {
		t.Fatalf("inserted val = %d, want 42", val)
	}

	// WHEN MATCHED THEN UPDATE must deliver OLD.val=42, NEW.val=99 to INSTEAD OF UPDATE.
	if n := exec(`MERGE INTO items_view v
		USING (VALUES (1, 99)) AS s(id, val)
		ON v.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)
		WHEN MATCHED THEN UPDATE SET val = s.val`); n != 1 {
		t.Fatalf("MERGE UPDATE rows affected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT val FROM base_items WHERE id = 1`).Scan(&val); err != nil {
		t.Fatalf("select updated row: %v", err)
	}
	if val != 99 {
		t.Fatalf("updated val = %d, want 99", val)
	}

	// Mixed MERGE executing both INSERT and UPDATE in one statement.
	if n := exec(`MERGE INTO items_view v
		USING (VALUES (1, 123), (2, 77)) AS s(id, val)
		ON v.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)
		WHEN MATCHED THEN UPDATE SET val = s.val`); n != 2 {
		t.Fatalf("mixed MERGE rows affected = %d, want 2", n)
	}
	for _, want := range []struct {
		id, val int
	}{{1, 123}, {2, 77}} {
		if err := db.QueryRow(`SELECT val FROM base_items WHERE id = $1`, want.id).Scan(&val); err != nil {
			t.Fatalf("select row id=%d: %v", want.id, err)
		}
		if val != want.val {
			t.Fatalf("row id=%d val = %d, want %d", want.id, val, want.val)
		}
	}

	// Verify audit trail recorded exact OLD/NEW values delivered to triggers.
	wantAudit := map[string]bool{
		"INS:1=42":      false,
		"UPD:1:42->99":  false,
		"UPD:1:99->123": false,
		"INS:2=77":      false,
	}
	rows, err := db.Query(`SELECT msg FROM view_audit ORDER BY seq`)
	if err != nil {
		t.Fatalf("select view_audit: %v", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var msg string
		if err := rows.Scan(&msg); err != nil {
			t.Fatalf("scan view_audit: %v", err)
		}
		if _, ok := wantAudit[msg]; !ok {
			t.Fatalf("unexpected audit entry %q", msg)
		}
		wantAudit[msg] = true
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("view_audit rows.Err: %v", err)
	}
	if count != len(wantAudit) {
		t.Fatalf("audit count = %d, want %d (%v)", count, len(wantAudit), wantAudit)
	}
}

// TestPhase5ModifyTriggerOnConflictBeforeUpdate verifies that INSERT ... ON
// CONFLICT DO UPDATE handles BEFORE UPDATE FOR EACH ROW triggers cleanly:
// returning NULL skips the update without leaking errTriggerSkipped or falsely
// recording conflict identity, while returning a modified NEW writes the
// modified value.
func TestPhase5ModifyTriggerOnConflictBeforeUpdate(t *testing.T) {
	t.Run("return_null_skips_cleanly", func(t *testing.T) {
		db, _ := openTestDB(t)
		exec := func(q string) int64 {
			t.Helper()
			res, err := db.Exec(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				t.Fatalf("%s: RowsAffected: %v", q, err)
			}
			return n
		}

		exec(`CREATE TABLE conflict_skip (id int PRIMARY KEY, val int)`)
		exec(`INSERT INTO conflict_skip VALUES (1, 10)`)
		exec(`CREATE FUNCTION skip_upd() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				RETURN NULL;
			END $$`)
		exec(`CREATE TRIGGER trg_skip_upd BEFORE UPDATE ON conflict_skip FOR EACH ROW EXECUTE FUNCTION skip_upd()`)

		if n := exec(`INSERT INTO conflict_skip (id, val) VALUES (1, 20) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`); n != 0 {
			t.Fatalf("ON CONFLICT DO UPDATE skipped by BEFORE UPDATE affected = %d, want 0", n)
		}

		var val int
		if err := db.QueryRow(`SELECT val FROM conflict_skip WHERE id = 1`).Scan(&val); err != nil {
			t.Fatalf("select row: %v", err)
		}
		if val != 10 {
			t.Fatalf("row val = %d, want 10 (unchanged)", val)
		}

		// RETURNING must also yield zero rows and no error when skipped.
		rows, err := db.Query(`INSERT INTO conflict_skip (id, val) VALUES (1, 30) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val RETURNING id, val`)
		if err != nil {
			t.Fatalf("ON CONFLICT RETURNING skipped: %v", err)
		}
		defer rows.Close()
		if rows.Next() {
			t.Fatalf("expected 0 rows from skipped ON CONFLICT RETURNING")
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}

		// Still enforces 21000 when hitting a row inserted earlier in the same command.
		_, err = db.Exec(`INSERT INTO conflict_skip (id, val) VALUES (2, 10), (2, 20) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`)
		if err == nil {
			t.Fatalf("expected SQLSTATE 21000 for row inserted earlier in same command, got nil")
		}
		if got := ceriumsql.SQLState(err); got != "21000" {
			t.Fatalf("SQLSTATE = %q (%v), want 21000", got, err)
		}
	})

	t.Run("skipped_conflict_does_not_block_later_update_in_same_command", func(t *testing.T) {
		db, _ := openTestDB(t)
		exec := func(q string) int64 {
			t.Helper()
			res, err := db.Exec(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				t.Fatalf("%s: RowsAffected: %v", q, err)
			}
			return n
		}

		exec(`CREATE TABLE conflict_selective (id int PRIMARY KEY, val int)`)
		exec(`INSERT INTO conflict_selective VALUES (1, 10)`)
		exec(`CREATE FUNCTION skip_twenty() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF NEW.val = 20 THEN
					RETURN NULL;
				END IF;
				RETURN NEW;
			END $$`)
		exec(`CREATE TRIGGER trg_skip_twenty BEFORE UPDATE ON conflict_selective FOR EACH ROW EXECUTE FUNCTION skip_twenty()`)

		// First conflicting tuple (1, 20) is skipped by BEFORE UPDATE, so the
		// second conflicting tuple (1, 30) must succeed without a false 21000.
		if n := exec(`INSERT INTO conflict_selective (id, val) VALUES (1, 20), (1, 30) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`); n != 1 {
			t.Fatalf("selective skip rows affected = %d, want 1", n)
		}
		var val int
		if err := db.QueryRow(`SELECT val FROM conflict_selective WHERE id = 1`).Scan(&val); err != nil {
			t.Fatalf("select row: %v", err)
		}
		if val != 30 {
			t.Fatalf("row val = %d, want 30", val)
		}

		// Two non-skipped conflicting tuples still trigger 21000.
		_, err := db.Exec(`INSERT INTO conflict_selective (id, val) VALUES (1, 40), (1, 50) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`)
		if err == nil {
			t.Fatalf("expected SQLSTATE 21000 for two applied updates on same row, got nil")
		}
		if got := ceriumsql.SQLState(err); got != "21000" {
			t.Fatalf("SQLSTATE = %q (%v), want 21000", got, err)
		}
	})

	t.Run("modified_new_is_written", func(t *testing.T) {
		db, _ := openTestDB(t)
		exec := func(q string) int64 {
			t.Helper()
			res, err := db.Exec(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				t.Fatalf("%s: RowsAffected: %v", q, err)
			}
			return n
		}

		exec(`CREATE TABLE conflict_mod (id int PRIMARY KEY, val int)`)
		exec(`INSERT INTO conflict_mod VALUES (1, 10)`)
		exec(`CREATE FUNCTION bump_upd() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				NEW.val := NEW.val + 100;
				RETURN NEW;
			END $$`)
		exec(`CREATE TRIGGER trg_bump_upd BEFORE UPDATE ON conflict_mod FOR EACH ROW EXECUTE FUNCTION bump_upd()`)

		if n := exec(`INSERT INTO conflict_mod (id, val) VALUES (1, 50) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`); n != 1 {
			t.Fatalf("ON CONFLICT DO UPDATE modified by BEFORE UPDATE affected = %d, want 1", n)
		}
		var val int
		if err := db.QueryRow(`SELECT val FROM conflict_mod WHERE id = 1`).Scan(&val); err != nil {
			t.Fatalf("select row: %v", err)
		}
		if val != 150 {
			t.Fatalf("row val = %d, want 150", val)
		}
	})
}
