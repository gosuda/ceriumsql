package e2etest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"gosuda.org/ceriumsql/internal/model"
	"gosuda.org/ceriumsql/internal/query/procedural"
)

func TestPhase5PLpgSQLMultiSRFAndScalarNoDeadlock(t *testing.T) {
	db, _ := openTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	mustExec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	mustExec(`CREATE FUNCTION srf() RETURNS SETOF int LANGUAGE plpgsql AS $$
		BEGIN
			RETURN NEXT 1;
			RETURN NEXT 2;
			RETURN NEXT 3;
		END $$`)
	mustExec(`CREATE FUNCTION srf2() RETURNS SETOF int LANGUAGE plpgsql AS $$
		BEGIN
			RETURN NEXT 10;
			RETURN NEXT 20;
		END $$`)
	mustExec(`CREATE FUNCTION add_one(x int) RETURNS int LANGUAGE plpgsql AS $$
		BEGIN
			RETURN x + 1;
		END $$`)
	mustExec(`CREATE FUNCTION srf_nested() RETURNS SETOF int LANGUAGE plpgsql AS $$
		BEGIN
			RETURN QUERY SELECT add_one(x) FROM srf() AS x;
		END $$`)

	type intPair struct {
		a      int64
		aValid bool
		b      int64
		bValid bool
	}
	queryPairs := func(q string) []intPair {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var got []intPair
		for rows.Next() {
			var a, b *int64
			if err := rows.Scan(&a, &b); err != nil {
				t.Fatalf("%s scan: %v", q, err)
			}
			var p intPair
			if a != nil {
				p.a, p.aValid = *a, true
			}
			if b != nil {
				p.b, p.bValid = *b, true
			}
			got = append(got, p)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows err: %v", q, err)
		}
		return got
	}
	queryInts := func(q string) []int64 {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var got []int64
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("%s scan: %v", q, err)
			}
			got = append(got, v)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows err: %v", q, err)
		}
		return got
	}

	// 1. Multiple SRFs in target list (projectset).
	wantSame := []intPair{
		{a: 1, aValid: true, b: 1, bValid: true},
		{a: 2, aValid: true, b: 2, bValid: true},
		{a: 3, aValid: true, b: 3, bValid: true},
	}
	if got := queryPairs("SELECT srf(), srf()"); !reflect.DeepEqual(got, wantSame) {
		t.Fatalf("SELECT srf(), srf() = %+v, want %+v", got, wantSame)
	}

	wantMismatch := []intPair{
		{a: 1, aValid: true, b: 10, bValid: true},
		{a: 2, aValid: true, b: 20, bValid: true},
		{a: 3, aValid: true, bValid: false},
	}
	if got := queryPairs("SELECT srf(), srf2()"); !reflect.DeepEqual(got, wantMismatch) {
		t.Fatalf("SELECT srf(), srf2() = %+v, want %+v", got, wantMismatch)
	}

	// 2. ROWS FROM with multiple PL/pgSQL SRFs.
	if got := queryPairs("SELECT * FROM ROWS FROM (srf(), srf())"); !reflect.DeepEqual(got, wantSame) {
		t.Fatalf("ROWS FROM (srf(), srf()) = %+v, want %+v", got, wantSame)
	}
	if got := queryPairs("SELECT * FROM ROWS FROM (srf(), srf2())"); !reflect.DeepEqual(got, wantMismatch) {
		t.Fatalf("ROWS FROM (srf(), srf2()) = %+v, want %+v", got, wantMismatch)
	}

	// 3. CROSS JOIN of two PL/pgSQL SRFs.
	wantCross := []intPair{
		{a: 1, aValid: true, b: 1, bValid: true},
		{a: 1, aValid: true, b: 2, bValid: true},
		{a: 1, aValid: true, b: 3, bValid: true},
		{a: 2, aValid: true, b: 1, bValid: true},
		{a: 2, aValid: true, b: 2, bValid: true},
		{a: 2, aValid: true, b: 3, bValid: true},
		{a: 3, aValid: true, b: 1, bValid: true},
		{a: 3, aValid: true, b: 2, bValid: true},
		{a: 3, aValid: true, b: 3, bValid: true},
	}
	if got := queryPairs("SELECT a, b FROM srf() AS a CROSS JOIN srf() AS b ORDER BY a, b"); !reflect.DeepEqual(got, wantCross) {
		t.Fatalf("srf() CROSS JOIN srf() = %+v, want %+v", got, wantCross)
	}

	// 4. Scalar PL/pgSQL function evaluated over PL/pgSQL SRF output.
	wantAdded := []int64{2, 3, 4}
	if got := queryInts("SELECT add_one(x) FROM srf() AS x ORDER BY 1"); !reflect.DeepEqual(got, wantAdded) {
		t.Fatalf("SELECT add_one(x) FROM srf() AS x = %+v, want %+v", got, wantAdded)
	}

	// 5. Nested SRF invoking another SRF and scalar PL/pgSQL function.
	if got := queryInts("SELECT * FROM srf_nested() ORDER BY 1"); !reflect.DeepEqual(got, wantAdded) {
		t.Fatalf("SELECT * FROM srf_nested() = %+v, want %+v", got, wantAdded)
	}
}

func TestPhase5PLpgSQLSharedCallTreeStepBudget(t *testing.T) {
	db, _ := openTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	mustExec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// Define stub first so self-recursive body compilation resolves fib_dos.
	// Branching recursion at depth 60 stays below MaxDepth (64) but would
	// execute 2^60 frames if step budgets reset per frame.
	mustExec(`CREATE FUNCTION fib_dos(n int) RETURNS int LANGUAGE plpgsql AS $$
		BEGIN
			RETURN 0;
		END $$`)
	mustExec(`CREATE OR REPLACE FUNCTION fib_dos(n int) RETURNS int LANGUAGE plpgsql AS $$
		DECLARE i int;
		BEGIN
			FOR i IN 1..2000 LOOP
			END LOOP;
			IF n <= 1 THEN
				RETURN n;
			END IF;
			RETURN fib_dos(n - 1) + fib_dos(n - 2);
		END $$`)

	// Small input succeeds normally.
	var fib6 int64
	if err := db.QueryRowContext(ctx, "SELECT fib_dos(6)").Scan(&fib6); err != nil {
		t.Fatalf("SELECT fib_dos(6): %v", err)
	}
	if fib6 != 8 {
		t.Fatalf("fib_dos(6) = %d, want 8", fib6)
	}

	// Branching recursion at n = 60 must hit the cumulative call-tree step limit promptly.
	start := time.Now()
	var got int64
	err := db.QueryRowContext(ctx, "SELECT fib_dos(60)").Scan(&got)
	elapsed := time.Since(start)
	if !errors.Is(err, procedural.ErrLimit) {
		t.Fatalf("SELECT fib_dos(60) err = %v (got=%d, elapsed=%v), want procedural.ErrLimit", err, got, elapsed)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("SELECT fib_dos(60) took %v to hit step budget, want prompt termination", elapsed)
	}

	// WHEN OTHERS must not be able to swallow step-budget exhaustion.
	mustExec(`CREATE FUNCTION fib_dos_swallow() RETURNS int LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN
				RETURN fib_dos(60);
			EXCEPTION WHEN OTHERS THEN
				RETURN -1;
			END;
		END $$`)
	err = db.QueryRowContext(ctx, "SELECT fib_dos_swallow()").Scan(&got)
	if !errors.Is(err, procedural.ErrLimit) {
		t.Fatalf("SELECT fib_dos_swallow() err = %v (got=%d), want procedural.ErrLimit", err, got)
	}

	// Cumulative MaxResultBytes across recursive frames: each frame reads ~2 MiB
	// (< 16 MiB per-frame cap), so 10 recursive frames exceed 16 MiB cumulatively.
	mustExec(`CREATE FUNCTION bytes_dos(depth int) RETURNS int LANGUAGE plpgsql AS $$
		BEGIN
			RETURN 0;
		END $$`)
	mustExec(`CREATE OR REPLACE FUNCTION bytes_dos(depth int) RETURNS int LANGUAGE plpgsql AS $$
		DECLARE
			s text;
			i int;
		BEGIN
			FOR i IN 1..8 LOOP
				SELECT repeat('a', 250000) INTO s;
			END LOOP;
			IF depth <= 1 THEN
				RETURN length(s);
			END IF;
			RETURN bytes_dos(depth - 1);
		END $$`)
	if err := db.QueryRowContext(ctx, "SELECT bytes_dos(2)").Scan(&got); err != nil {
		t.Fatalf("SELECT bytes_dos(2): %v", err)
	}
	if got != 250000 {
		t.Fatalf("bytes_dos(2) = %d, want 250000", got)
	}
	err = db.QueryRowContext(ctx, "SELECT bytes_dos(10)").Scan(&got)
	if !errors.Is(err, procedural.ErrLimit) {
		t.Fatalf("SELECT bytes_dos(10) err = %v (got=%d), want procedural.ErrLimit", err, got)
	}
}

func TestPhase5PLpgSQLWhenOthersExclusions(t *testing.T) {
	db, _ := openTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	mustExec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// 1. WHEN OTHERS must NOT catch ASSERT failure (P0004).
	mustExec(`CREATE FUNCTION catch_assert_others() RETURNS text LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN
				ASSERT false, 'boom assert';
			EXCEPTION WHEN OTHERS THEN
				RETURN 'caught';
			END;
			RETURN 'ok';
		END $$`)
	var out string
	err := db.QueryRowContext(ctx, "SELECT catch_assert_others()").Scan(&out)
	var sqlErr *model.Error
	if !errors.As(err, &sqlErr) || sqlErr.Code != "P0004" {
		t.Fatalf("catch_assert_others: err=%v (out=%q), want SQLSTATE P0004", err, out)
	}

	// Explicit WHEN assert_failure still catches P0004 per PostgreSQL rules.
	mustExec(`CREATE FUNCTION catch_assert_explicit() RETURNS text LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN
				ASSERT false, 'boom assert';
			EXCEPTION WHEN assert_failure THEN
				RETURN SQLSTATE;
			END;
			RETURN 'ok';
		END $$`)
	if err := db.QueryRowContext(ctx, "SELECT catch_assert_explicit()").Scan(&out); err != nil {
		t.Fatalf("catch_assert_explicit: %v", err)
	}
	if out != "P0004" {
		t.Fatalf("catch_assert_explicit = %q, want P0004", out)
	}

	// 2. WHEN OTHERS must NOT catch query_canceled (57014).
	mustExec(`CREATE FUNCTION catch_cancel_code_others() RETURNS text LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN
				RAISE EXCEPTION 'canceled' USING ERRCODE = '57014';
			EXCEPTION WHEN OTHERS THEN
				RETURN 'caught';
			END;
			RETURN 'ok';
		END $$`)
	err = db.QueryRowContext(ctx, "SELECT catch_cancel_code_others()").Scan(&out)
	sqlErr = nil
	if !errors.As(err, &sqlErr) || sqlErr.Code != "57014" {
		t.Fatalf("catch_cancel_code_others: err=%v (out=%q), want SQLSTATE 57014", err, out)
	}

	// 3. WHEN OTHERS must NOT catch actual query context cancellation.
	mustExec(`CREATE FUNCTION spin_catch_others() RETURNS text LANGUAGE plpgsql AS $$
		DECLARE i int := 0;
		BEGIN
			BEGIN
				LOOP
					i := i + 1;
				END LOOP;
			EXCEPTION WHEN OTHERS THEN
				RETURN 'caught';
			END;
			RETURN 'ok';
		END $$`)
	cancelCtx, cancelSpin := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelSpin()
	err = db.QueryRowContext(cancelCtx, "SELECT spin_catch_others()").Scan(&out)
	if err == nil {
		t.Fatalf("spin_catch_others succeeded with %q, want cancellation error", out)
	}
	sqlErr = nil
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) && (!errors.As(err, &sqlErr) || sqlErr.Code != "57014") {
		t.Fatalf("spin_catch_others err = %v, want context cancellation or 57014", err)
	}

	// 4. WHEN OTHERS still catches ordinary errors like RAISE EXCEPTION (P0001).
	mustExec(`CREATE FUNCTION catch_raise_others() RETURNS text LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN
				RAISE EXCEPTION 'ordinary error';
			EXCEPTION WHEN OTHERS THEN
				RETURN SQLSTATE;
			END;
		END $$`)
	if err := db.QueryRowContext(ctx, "SELECT catch_raise_others()").Scan(&out); err != nil {
		t.Fatalf("catch_raise_others: %v", err)
	}
	if out != "P0001" {
		t.Fatalf("catch_raise_others = %q, want P0001", out)
	}
}

func TestPhase5PLpgSQLStandardConditionNames(t *testing.T) {
	db, _ := openTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	mustExec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// 1. numeric_value_out_of_range (22003) catches 22003.
	mustExec(`CREATE FUNCTION catch_overflow() RETURNS text LANGUAGE plpgsql AS $$
		DECLARE s smallint;
		BEGIN
			BEGIN
				SELECT 40000::smallint INTO s;
			EXCEPTION WHEN numeric_value_out_of_range THEN
				RETURN 'caught:' || SQLSTATE;
			END;
			RETURN 'ok';
		END $$`)
	var out string
	if err := db.QueryRowContext(ctx, "SELECT catch_overflow()").Scan(&out); err != nil {
		t.Fatalf("catch_overflow: %v", err)
	}
	if out != "caught:22003" {
		t.Fatalf("catch_overflow = %q, want caught:22003", out)
	}

	// 2. numeric_value_out_of_range MUST NOT falsely catch RAISE EXCEPTION (P0001).
	mustExec(`CREATE FUNCTION overflow_does_not_catch_raise() RETURNS text LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN
				RAISE EXCEPTION 'plain raise';
			EXCEPTION WHEN numeric_value_out_of_range THEN
				RETURN 'wrongly_caught';
			END;
			RETURN 'ok';
		END $$`)
	err := db.QueryRowContext(ctx, "SELECT overflow_does_not_catch_raise()").Scan(&out)
	var sqlErr *model.Error
	if !errors.As(err, &sqlErr) || sqlErr.Code != "P0001" {
		t.Fatalf("overflow_does_not_catch_raise: err=%v (out=%q), want SQLSTATE P0001", err, out)
	}

	// 3. undefined_table (42P01) catches missing table and does NOT catch P0001.
	mustExec(`CREATE FUNCTION catch_undef_table(should_raise boolean) RETURNS text LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN
				IF should_raise THEN
					RAISE EXCEPTION 'not a table error';
				END IF;
				EXECUTE 'SELECT * FROM no_such_table_phase5';
			EXCEPTION WHEN undefined_table THEN
				RETURN 'caught:' || SQLSTATE;
			END;
			RETURN 'ok';
		END $$`)
	if err := db.QueryRowContext(ctx, "SELECT catch_undef_table(false)").Scan(&out); err != nil {
		t.Fatalf("catch_undef_table(false): %v", err)
	}
	if out != "caught:42P01" {
		t.Fatalf("catch_undef_table(false) = %q, want caught:42P01", out)
	}
	err = db.QueryRowContext(ctx, "SELECT catch_undef_table(true)").Scan(&out)
	sqlErr = nil
	if !errors.As(err, &sqlErr) || sqlErr.Code != "P0001" {
		t.Fatalf("catch_undef_table(true): err=%v (out=%q), want SQLSTATE P0001", err, out)
	}

	// 4. RAISE USING ERRCODE with standard PG condition name + category matching (data_exception = 22000).
	mustExec(`CREATE FUNCTION raise_named_condition() RETURNS text LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN
				RAISE EXCEPTION 'range overflow' USING ERRCODE = 'numeric_value_out_of_range';
			EXCEPTION WHEN data_exception THEN
				RETURN 'class22:' || SQLSTATE;
			END;
		END $$`)
	if err := db.QueryRowContext(ctx, "SELECT raise_named_condition()").Scan(&out); err != nil {
		t.Fatalf("raise_named_condition: %v", err)
	}
	if out != "class22:22003" {
		t.Fatalf("raise_named_condition = %q, want class22:22003", out)
	}
}

// TestPLpgSQLProcedureOutParams exercises the embedded profile's required
// procedure parameter surface: OUT results, INOUT read-modify-write, and
// mixed IN/OUT ordering. The anonymous row datum that carries OUT values
// must compile without a resolvable type name.
func TestPLpgSQLProcedureOutParams(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE PROCEDURE p(OUT x int) LANGUAGE plpgsql AS $$ BEGIN x := 42; END $$")
	var x int64
	if err := db.QueryRow("CALL p()").Scan(&x); err != nil {
		t.Fatalf("CALL p(): %v", err)
	}
	if x != 42 {
		t.Fatalf("OUT parameter result=%d, want 42", x)
	}

	exec("CREATE PROCEDURE pio(INOUT x int, IN y int) LANGUAGE plpgsql AS $$ BEGIN x := x + y; END $$")
	if err := db.QueryRow("CALL pio(10, 5)").Scan(&x); err != nil {
		t.Fatalf("CALL pio(10, 5): %v", err)
	}
	if x != 15 {
		t.Fatalf("INOUT parameter result=%d, want 15", x)
	}
}

// TestPLpgSQLMultiOutFunction exercises functions whose result row is the
// anonymous OUT-parameter row datum rather than a single $0 variable.
func TestPLpgSQLMultiOutFunction(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE FUNCTION mf(OUT a int, OUT b text) RETURNS record LANGUAGE plpgsql AS $$ BEGIN a := 7; b := 'hi'; END $$")
	var row string
	if err := db.QueryRow("SELECT mf()").Scan(&row); err != nil {
		t.Fatalf("SELECT mf(): %v", err)
	}
	if row != "(7,hi)" {
		t.Fatalf("multi-OUT result=%q, want (7,hi)", row)
	}
}

// TestPLpgSQLForLoops exercises row-target loops: a single scalar target
// (which the parser wraps in an anonymous row datum), multi-variable row
// targets, and integer range loops. Declared variables with := defaults must
// bind their initializers against the complete datum set.
func TestPLpgSQLForLoops(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec(`CREATE FUNCTION for_scalar() RETURNS int LANGUAGE plpgsql AS $$
		DECLARE a int; total int := 0;
		BEGIN
			FOR a IN SELECT 1 LOOP total := total + a; END LOOP;
			RETURN total;
		END $$`)
	var total int64
	if err := db.QueryRow("SELECT for_scalar()").Scan(&total); err != nil {
		t.Fatalf("for_scalar: %v", err)
	}
	if total != 1 {
		t.Fatalf("for_scalar=%d, want 1", total)
	}

	exec(`CREATE FUNCTION for_multi() RETURNS int LANGUAGE plpgsql AS $$
		DECLARE a int; b int; total int := 0;
		BEGIN
			FOR a, b IN SELECT 1 AS x, 2 AS y UNION ALL SELECT 3, 4 LOOP
				total := total + a * 10 + b;
			END LOOP;
			RETURN total;
		END $$`)
	if err := db.QueryRow("SELECT for_multi()").Scan(&total); err != nil {
		t.Fatalf("for_multi: %v", err)
	}
	if total != 46 {
		t.Fatalf("for_multi=%d, want 46", total)
	}

	exec(`CREATE FUNCTION for_int() RETURNS int LANGUAGE plpgsql AS $$
		DECLARE total int := 0;
		BEGIN
			FOR i IN 1..3 LOOP total := total + i; END LOOP;
			RETURN total;
		END $$`)
	if err := db.QueryRow("SELECT for_int()").Scan(&total); err != nil {
		t.Fatalf("for_int: %v", err)
	}
	if total != 6 {
		t.Fatalf("for_int=%d, want 6", total)
	}
}

// TestPLpgSQLRecordFields exercises record variables whose fields resolve
// dynamically: a single undeclared FOR target is implicitly a record, query
// column names become the record's fields, and field datums carry no static
// layout, so statements that never reference them must still bind and execute.
func TestPLpgSQLRecordFields(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec(`CREATE FUNCTION for_record() RETURNS int LANGUAGE plpgsql AS $$
		DECLARE x int := 0;
		BEGIN
			SELECT 5 INTO x;
			FOR rec IN SELECT 3 AS a, 4 AS b LOOP
				RETURN rec.a * 10 + rec.b + x;
			END LOOP;
			RETURN 0;
		END $$`)
	var total int64
	if err := db.QueryRow("SELECT for_record()").Scan(&total); err != nil {
		t.Fatalf("for_record: %v", err)
	}
	if total != 39 {
		t.Fatalf("for_record=%d, want 39", total)
	}

	exec(`CREATE FUNCTION into_record() RETURNS int LANGUAGE plpgsql AS $$
		DECLARE rec record;
		BEGIN
			SELECT 3 AS a, 4 AS b INTO rec;
			RETURN rec.a * 10 + rec.b;
		END $$`)
	if err := db.QueryRow("SELECT into_record()").Scan(&total); err != nil {
		t.Fatalf("into_record: %v", err)
	}
	if total != 34 {
		t.Fatalf("into_record=%d, want 34", total)
	}

	exec(`CREATE FUNCTION for_record_bare() RETURNS int LANGUAGE plpgsql AS $$
		BEGIN
			FOR rec IN SELECT 3 AS a LOOP
				RETURN rec.a;
			END LOOP;
			RETURN 0;
		END $$`)
	if err := db.QueryRow("SELECT for_record_bare()").Scan(&total); err != nil {
		t.Fatalf("for_record_bare: %v", err)
	}
	if total != 3 {
		t.Fatalf("for_record_bare=%d, want 3", total)
	}

	exec(`CREATE FUNCTION for_record_dynamic() RETURNS int LANGUAGE plpgsql AS $$
		DECLARE total int := 0;
		BEGIN
			FOR rec IN EXECUTE 'SELECT 2 AS a UNION ALL SELECT 5' LOOP
				total := total + rec.a;
			END LOOP;
			RETURN total;
		END $$`)
	if err := db.QueryRow("SELECT for_record_dynamic()").Scan(&total); err != nil {
		t.Fatalf("for_record_dynamic: %v", err)
	}
	if total != 7 {
		t.Fatalf("for_record_dynamic=%d, want 7", total)
	}

	exec(`CREATE FUNCTION for_record_iterations() RETURNS int LANGUAGE plpgsql AS $$
		DECLARE total int := 0;
		BEGIN
			FOR rec IN SELECT 1 AS a UNION ALL SELECT 2 LOOP
				total := total + rec.a;
			END LOOP;
			RETURN total;
		END $$`)
	if err := db.QueryRow("SELECT for_record_iterations()").Scan(&total); err != nil {
		t.Fatalf("for_record_iterations: %v", err)
	}
	if total != 3 {
		t.Fatalf("for_record_iterations=%d, want 3", total)
	}

	exec(`CREATE FUNCTION record_missing_field() RETURNS int LANGUAGE plpgsql AS $$
		BEGIN
			FOR rec IN SELECT 1 AS a LOOP
				RETURN rec.missing;
			END LOOP;
			RETURN 0;
		END $$`)
	var missing string
	err := db.QueryRow("SELECT record_missing_field()").Scan(&missing)
	var typed *model.Error
	if !errors.As(err, &typed) || typed.Code != "42703" {
		t.Fatalf("record_missing_field: %v", err)
	}
}

// TestPLpgSQLIntoTargets exercises multi-variable SELECT INTO, where the
// parser's anonymous row datum must distribute the composite into the named
// scalars rather than discarding it.
func TestPLpgSQLIntoTargets(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec(`CREATE FUNCTION into_multi() RETURNS int LANGUAGE plpgsql AS $$
		DECLARE a int; b int;
		BEGIN
			SELECT 3, 4 INTO a, b;
			RETURN a * 10 + b;
		END $$`)
	var v int64
	if err := db.QueryRow("SELECT into_multi()").Scan(&v); err != nil {
		t.Fatalf("into_multi: %v", err)
	}
	if v != 34 {
		t.Fatalf("into_multi=%d, want 34", v)
	}
}

// TestDomainCheckScaling guards the domain-CHECK compile path: every schema
// DDL statement revalidates declared types, so the per-statement cost must
// stay bounded as the domain count grows rather than scaling with the
// catalog namespace size.
func TestDomainCheckScaling(t *testing.T) {
	if testing.Short() {
		t.Skip("long end-to-end fixture; run without -short")
	}
	db, _ := openTestDB(t)
	const domains = 24
	var worst time.Duration
	for i := 0; i < domains; i++ {
		start := time.Now()
		if _, err := db.Exec("CREATE DOMAIN d" + strconv.Itoa(i) + " AS int CHECK (VALUE > " + strconv.Itoa(i) + " AND VALUE < " + strconv.Itoa(i+1000) + ")"); err != nil {
			t.Fatalf("domain %d: %v", i, err)
		}
		if elapsed := time.Since(start); elapsed > worst {
			worst = elapsed
		}
	}
	if worst > 10*time.Second {
		t.Fatalf("single CREATE DOMAIN took %v; catalog resolution is not bounded", worst)
	}
	if _, err := db.Exec("CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS $$ SELECT x $$"); err != nil {
		t.Fatalf("routine DDL with %d domains: %v", domains, err)
	}
}

// TestPLpgSQLPercentType exercises %TYPE in DECLARE and routine signatures:
// relation-column references, datum references, composite-field references,
// delimited identifiers, and the failure shapes PostgreSQL defines.
func TestPLpgSQLPercentType(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	fail := func(q, want string) {
		t.Helper()
		_, err := db.Exec(q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: err=%v, want %q", q, err, want)
		}
	}
	exec("CREATE TABLE ptrel (a int, b text, \"Weird.Col\" int8)")
	exec("CREATE TYPE ptrec AS (x int, y text)")

	// rel.col%TYPE in DECLARE copies the column's storage type.
	exec(`CREATE FUNCTION pt_col() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v ptrel.a%TYPE; BEGIN v := 41; RETURN v + 1; END $$`)
	var n int64
	if err := db.QueryRow("SELECT pt_col()").Scan(&n); err != nil || n != 42 {
		t.Fatalf("pt_col=%d err=%v, want 42", n, err)
	}

	// var%TYPE copies an earlier datum's resolved type; later datums are
	// invisible to the reference.
	exec(`CREATE FUNCTION pt_var() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v ptrel.a%TYPE; w v%TYPE; BEGIN v := 9; w := v * 11; RETURN w; END $$`)
	if err := db.QueryRow("SELECT pt_var()").Scan(&n); err != nil || n != 99 {
		t.Fatalf("pt_var=%d err=%v, want 99", n, err)
	}

	// recordvar.field%TYPE walks a declared composite field.
	exec(`CREATE FUNCTION pt_field() RETURNS text LANGUAGE plpgsql AS $$
DECLARE r ptrec%rowtype; z r.y%TYPE; BEGIN z := 'deep'; RETURN z; END $$`)
	var s string
	if err := db.QueryRow("SELECT pt_field()").Scan(&s); err != nil || s != "deep" {
		t.Fatalf("pt_field=%q err=%v, want deep", s, err)
	}

	// A delimited identifier containing a dot is one name, not a qualifier.
	exec(`CREATE FUNCTION pt_quoted() RETURNS int8 LANGUAGE plpgsql AS $$
DECLARE v ptrel."Weird.Col"%TYPE; BEGIN v := 7; RETURN v; END $$`)
	if err := db.QueryRow("SELECT pt_quoted()").Scan(&n); err != nil || n != 7 {
		t.Fatalf("pt_quoted=%d err=%v, want 7", n, err)
	}

	// %TYPE in routine parameter and SETOF return positions resolves through
	// the same catalog path as DECLARE.
	exec(`CREATE FUNCTION pt_param(ptrel.a%type) RETURNS ptrel.a%TYPE LANGUAGE plpgsql AS $$
DECLARE kept ptrel.a%TYPE; BEGIN kept := $1; RETURN kept; END $$`)
	if err := db.QueryRow("SELECT pt_param(17)").Scan(&n); err != nil || n != 17 {
		t.Fatalf("pt_param=%d err=%v, want 17", n, err)
	}
	exec(`CREATE FUNCTION pt_setof() RETURNS SETOF public.ptrel.a%TYPE LANGUAGE plpgsql AS $$
BEGIN RETURN NEXT 1; RETURN NEXT 2; RETURN; END $$`)
	rows, err := db.Query("SELECT * FROM pt_setof() ORDER BY pt_setof")
	if err != nil {
		t.Fatalf("pt_setof: %v", err)
	}
	var got []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("pt_setof scan: %v", err)
		}
		got = append(got, v)
	}
	if err := rows.Close(); err != nil || len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("pt_setof rows=%v err=%v, want [1 2]", got, err)
	}

	fail(`CREATE FUNCTION pt_bad1() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v ptrel.nope%TYPE; BEGIN RETURN 1; END $$`, `column "nope" does not exist`)
	fail(`CREATE FUNCTION pt_bad2() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v missing_rel.c%TYPE; BEGIN RETURN 1; END $$`, "does not exist")
	fail(`CREATE FUNCTION pt_bad3(nothere.a%type) RETURNS int LANGUAGE plpgsql AS $$
BEGIN RETURN 1; END $$`, "does not exist")
	fail(`CREATE FUNCTION pt_bad4() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v ptrel%TYPE; BEGIN RETURN 1; END $$`, `"ptrel" is not a known variable`)
	fail(`CREATE FUNCTION pt_bad5() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v nothere%TYPE; BEGIN RETURN 1; END $$`, `"nothere" is not a known variable`)
}

// TestPLpgSQLPercentRowtype exercises %ROWTYPE declarations: relation and
// composite-type rows, datum references, delimited identifiers, FOR/INTO
// target shape, and PostgreSQL's error cases.
func TestPLpgSQLPercentRowtype(t *testing.T) {
	db, _ := openTestDB(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	fail := func(q, want string) {
		t.Helper()
		_, err := db.Exec(q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: err=%v, want %q", q, err, want)
		}
	}
	exec("CREATE TABLE rtrel (a int, b text)")
	exec("INSERT INTO rtrel VALUES (10, 'ten'), (20, 'twenty')")
	exec("CREATE TYPE rtrec AS (x int, y text)")

	// rel%rowtype keeps the relation's fixed field names through INTO.
	exec(`CREATE FUNCTION rt_table() RETURNS text LANGUAGE plpgsql AS $$
DECLARE r rtrel%ROWTYPE; BEGIN SELECT * INTO r FROM rtrel WHERE a = 20; RETURN r.b; END $$`)
	var s string
	if err := db.QueryRow("SELECT rt_table()").Scan(&s); err != nil || s != "twenty" {
		t.Fatalf("rt_table=%q err=%v, want twenty", s, err)
	}

	// compositetype%rowtype preserves the composite's field names even though
	// the durable layout codec strips them.
	exec(`CREATE FUNCTION rt_composite() RETURNS text LANGUAGE plpgsql AS $$
DECLARE r rtrec%ROWTYPE; BEGIN r := ROW(1, 'ok')::rtrec; RETURN r.y; END $$`)
	if err := db.QueryRow("SELECT rt_composite()").Scan(&s); err != nil || s != "ok" {
		t.Fatalf("rt_composite=%q err=%v, want ok", s, err)
	}

	// rowvar%rowtype reuses a declared row datum's shape.
	exec(`CREATE FUNCTION rt_ref() RETURNS int LANGUAGE plpgsql AS $$
DECLARE r rtrel%ROWTYPE; r2 r%ROWTYPE; BEGIN SELECT * INTO r2 FROM rtrel WHERE a = 10; RETURN r2.a; END $$`)
	var n int64
	if err := db.QueryRow("SELECT rt_ref()").Scan(&n); err != nil || n != 10 {
		t.Fatalf("rt_ref=%d err=%v, want 10", n, err)
	}

	// A %rowtype datum is a FOR ... IN target exactly like a record; the
	// query row must match the declared width.
	exec(`CREATE FUNCTION rt_for() RETURNS int LANGUAGE plpgsql AS $$
DECLARE r rtrel%ROWTYPE; total int := 0; BEGIN
FOR r IN SELECT * FROM rtrel ORDER BY a LOOP total := total + r.a; END LOOP;
RETURN total; END $$`)
	if err := db.QueryRow("SELECT rt_for()").Scan(&n); err != nil || n != 30 {
		t.Fatalf("rt_for=%d err=%v, want 30", n, err)
	}

	// Field assignment into an unassigned row variable fails at runtime,
	// matching PostgreSQL.
	exec(`CREATE FUNCTION rt_unassigned() RETURNS int LANGUAGE plpgsql AS $$
DECLARE r rtrel%ROWTYPE; BEGIN r.a := 1; RETURN r.a; END $$`)
	_, err := db.Exec("SELECT rt_unassigned()")
	if err == nil || !strings.Contains(err.Error(), "not assigned") {
		t.Fatalf("rt_unassigned err=%v, want unassigned-record error", err)
	}

	fail(`CREATE FUNCTION rt_bad1() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v int%rowtype; BEGIN RETURN 1; END $$`, `type "int" is not composite`)
	fail(`CREATE FUNCTION rt_bad2() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v norel%rowtype; BEGIN RETURN 1; END $$`, "does not exist")
	fail(`CREATE FUNCTION rt_bad3() RETURNS int LANGUAGE plpgsql AS $$
DECLARE v "RTREL"%rowtype; BEGIN RETURN 1; END $$`, "does not exist")
	// A bare record datum has no static fields for %TYPE to read.
	fail(`CREATE FUNCTION rt_bad4() RETURNS int LANGUAGE plpgsql AS $$
DECLARE z record; v z.f%TYPE; BEGIN RETURN 1; END $$`, `record has no field "f"`)
}

// routineRowsDB builds the shared fixture for user-defined row sources: a
// base table, a named composite, and SQL/PLpgSQL routines exercising every
// FROM-clause result shape PostgreSQL accepts.
func routineRowsDB(t *testing.T) *sql.DB {
	t.Helper()
	db, _ := openTestDB(t)
	for _, q := range []string{
		`CREATE TABLE rngfunc(rngfuncid int, rngfuncsubid int, rngfuncname text)`,
		`INSERT INTO rngfunc VALUES (1,11,'Joe'),(2,22,'Ed'),(3,33,'Mary')`,
		`CREATE TYPE rngfunc_t AS (rngfuncid int, rngfuncsubid int, rngfuncname text)`,
		`CREATE FUNCTION getrngfunc1(int) RETURNS int LANGUAGE sql AS $$ SELECT $1 $$`,
		`CREATE FUNCTION getrngfunc2(int) RETURNS setof int LANGUAGE sql AS $$ SELECT rngfuncid FROM rngfunc WHERE rngfuncid <= $1 $$`,
		`CREATE FUNCTION getrngfunc4(int) RETURNS rngfunc_t LANGUAGE sql AS $$ SELECT * FROM rngfunc WHERE rngfuncid = $1 $$`,
		`CREATE FUNCTION getrngfunc5(int) RETURNS setof rngfunc_t LANGUAGE sql AS $$ SELECT * FROM rngfunc WHERE rngfuncid <= $1 $$`,
		`CREATE FUNCTION getrngfunc7(int) RETURNS setof record LANGUAGE sql AS $$ SELECT * FROM rngfunc WHERE rngfuncid <= $1 $$`,
		`CREATE FUNCTION tf(int) RETURNS TABLE(a int, b text) LANGUAGE sql AS $$ SELECT rngfuncid, rngfuncname FROM rngfunc WHERE rngfuncid <= $1 $$`,
		`CREATE FUNCTION scalread(int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT rngfuncid INTO r FROM rngfunc WHERE rngfuncid = $1; RETURN r; END $$`,
		`CREATE FUNCTION plsr(int) RETURNS setof int LANGUAGE plpgsql AS $$ DECLARE r record; BEGIN FOR r IN SELECT rngfuncid FROM rngfunc WHERE rngfuncid <= $1 LOOP RETURN NEXT r.rngfuncid; END LOOP; END $$`,
		`CREATE FUNCTION nullcomp() RETURNS setof rngfunc_t LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT NULL; RETURN NEXT (1,11,'Joe')::rngfunc_t; END $$`,
		`CREATE FUNCTION outs(out integer, out numeric) LANGUAGE sql AS $$ SELECT 1, 2.1 $$`,
		`CREATE FUNCTION onearr(OUT x rngfunc_t) LANGUAGE sql AS $$ SELECT * FROM rngfunc WHERE rngfuncid = 1 $$`,
		`CREATE FUNCTION badshape(out integer, out numeric) LANGUAGE sql AS $$ SELECT 1, 2 $$`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	return db
}

// collectStrings runs a query and returns column names plus every row
// rendered as strings, so NULL and composite values compare uniformly.
func collectStrings(t *testing.T, db *sql.DB, q string) ([]string, [][]string) {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("%s columns: %v", q, err)
	}
	var out [][]string
	for rows.Next() {
		values := make([]interface{}, len(columns))
		scan := make([]interface{}, len(columns))
		for i := range values {
			scan[i] = &values[i]
		}
		if err := rows.Scan(scan...); err != nil {
			t.Fatalf("%s scan: %v", q, err)
		}
		row := make([]string, len(values))
		for i, value := range values {
			row[i] = fmt.Sprint(value)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s rows: %v", q, err)
	}
	return columns, out
}

func wantRows(t *testing.T, db *sql.DB, q string, columns []string, rows [][]string) {
	t.Helper()
	gotColumns, gotRows := collectStrings(t, db, q)
	if fmt.Sprint(gotColumns) != fmt.Sprint(columns) {
		t.Fatalf("%s columns=%v, want %v", q, gotColumns, columns)
	}
	if fmt.Sprint(gotRows) != fmt.Sprint(rows) {
		t.Fatalf("%s rows=%v, want %v", q, gotRows, rows)
	}
}

func wantCode(t *testing.T, db *sql.DB, q, code, message string) {
	t.Helper()
	rows, err := db.Query(q)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
		}
		err = rows.Err()
	}
	var typed *model.Error
	if !errors.As(err, &typed) || typed.Code != code || typed.Message != message {
		t.Fatalf("%s error=%v, want %s %q", q, err, code, message)
	}
}

// TestRoutineRowsScalar covers non-set routines in FROM — PostgreSQL evaluates
// them once and yields the single result row — plus scalar set-returning
// routines, including bodies that read base tables through the widened
// inner-statement read view.
func TestRoutineRowsScalar(t *testing.T) {
	db := routineRowsDB(t)
	wantRows(t, db, `SELECT * FROM getrngfunc1(2)`,
		[]string{"getrngfunc1"}, [][]string{{"2"}})
	wantRows(t, db, `SELECT * FROM getrngfunc1(2) AS one(v)`,
		[]string{"v"}, [][]string{{"2"}})
	wantRows(t, db, `SELECT * FROM getrngfunc2(2) ORDER BY 1`,
		[]string{"getrngfunc2"}, [][]string{{"1"}, {"2"}})
	wantRows(t, db, `SELECT * FROM getrngfunc2(0)`,
		[]string{"getrngfunc2"}, nil)
	wantRows(t, db, `SELECT * FROM scalread(2)`,
		[]string{"scalread"}, [][]string{{"2"}})
	wantRows(t, db, `SELECT * FROM plsr(2) ORDER BY 1`,
		[]string{"plsr"}, [][]string{{"1"}, {"2"}})
	wantRows(t, db, `SELECT getrngfunc2(2)`,
		[]string{"getrngfunc2"}, [][]string{{"1"}, {"2"}})
}

// TestRoutineRowsComposite covers composite results: named types expand into
// their fields, an empty non-set result is an all-NULL row, NULL composites
// emit NULL fields, and a single output parameter carries the composite whole.
func TestRoutineRowsComposite(t *testing.T) {
	db := routineRowsDB(t)
	fields := []string{"rngfuncid", "rngfuncsubid", "rngfuncname"}
	wantRows(t, db, `SELECT * FROM getrngfunc4(1)`,
		fields, [][]string{{"1", "11", "Joe"}})
	wantRows(t, db, `SELECT * FROM getrngfunc4(9)`,
		fields, [][]string{{"<nil>", "<nil>", "<nil>"}})
	wantRows(t, db, `SELECT * FROM getrngfunc5(2) ORDER BY 1`,
		fields, [][]string{{"1", "11", "Joe"}, {"2", "22", "Ed"}})
	wantRows(t, db, `SELECT * FROM nullcomp()`,
		fields, [][]string{{"<nil>", "<nil>", "<nil>"}, {"1", "11", "Joe"}})
	wantRows(t, db, `SELECT * FROM onearr()`,
		[]string{"x"}, [][]string{{"(1,11,Joe)"}})
	wantRows(t, db, `SELECT * FROM outs()`,
		[]string{"column1", "column2"}, [][]string{{"1", "2.1"}})
	wantRows(t, db, `SELECT getrngfunc5(1)`,
		[]string{"getrngfunc5"}, [][]string{{"(1,11,Joe)"}})
	wantRows(t, db, `SELECT tf(1)`,
		[]string{"tf"}, [][]string{{"(1,Joe)"}})
}

// TestRoutineRowsRecord covers bare record results (explicit column definition
// list required), RETURNS TABLE shapes declared by OUT parameters, column
// renames, ordinality, and the column-definition-list error taxonomy.
func TestRoutineRowsRecord(t *testing.T) {
	db := routineRowsDB(t)
	wantRows(t, db, `SELECT * FROM getrngfunc7(2) AS t(a int, b int, c text) ORDER BY 1`,
		[]string{"a", "b", "c"}, [][]string{{"1", "11", "Joe"}, {"2", "22", "Ed"}})
	wantRows(t, db, `SELECT * FROM tf(2) ORDER BY 1`,
		[]string{"a", "b"}, [][]string{{"1", "Joe"}, {"2", "Ed"}})
	wantRows(t, db, `SELECT * FROM tf(2) AS u(x, y) ORDER BY 1`,
		[]string{"x", "y"}, [][]string{{"1", "Joe"}, {"2", "Ed"}})
	wantRows(t, db, `SELECT * FROM getrngfunc5(2) WITH ORDINALITY AS f(a,b,c,o) ORDER BY 1`,
		[]string{"a", "b", "c", "o"}, [][]string{{"1", "11", "Joe", "1"}, {"2", "22", "Ed", "2"}})
	wantRows(t, db, `SELECT * FROM getrngfunc2(2) WITH ORDINALITY AS f(v,o) ORDER BY 1`,
		[]string{"v", "o"}, [][]string{{"1", "1"}, {"2", "2"}})

	wantCode(t, db, `SELECT * FROM getrngfunc7(1)`, "42601", `a column definition list is required for functions returning "record"`)
	wantCode(t, db, `SELECT * FROM tf(2) AS u(x int, y text)`, "42601", "a column definition list is redundant for a function with OUT parameters")
	wantCode(t, db, `SELECT * FROM getrngfunc5(1) AS t(a int, b int, c text)`, "42601", "a column definition list is redundant for a function returning a named composite type")
	wantCode(t, db, `SELECT * FROM getrngfunc1(1) AS t(a int)`, "42601", `a column definition list is only allowed for functions returning "record"`)
	wantCode(t, db, `SELECT * FROM getrngfunc7(1) AS t(a int)`, "42804", "function return row and query-specified return row do not match")
	wantCode(t, db, `SELECT * FROM badshape()`, "42804", "function return row and query-specified return row do not match")
}

// TestRoutineRowsEarlyClose verifies the streaming contract: LIMIT reads a
// prefix of a set routine and closing a live iterator mid-stream releases the
// routine's producer, claims, and inner read view without leaking work.
func TestRoutineRowsEarlyClose(t *testing.T) {
	db := routineRowsDB(t)
	wantRows(t, db, `SELECT * FROM getrngfunc2(3) LIMIT 1`,
		[]string{"getrngfunc2"}, [][]string{{"1"}})
	wantRows(t, db, `SELECT * FROM plsr(3) LIMIT 1`,
		[]string{"plsr"}, [][]string{{"1"}})

	rows, err := db.Query(`SELECT * FROM getrngfunc5(3)`)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if !rows.Next() {
		t.Fatal("stream produced no first row")
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("early close: %v", err)
	}

	// Context cancellation stops the producer between packets: the first row
	// is delivered, then the call context dies and iteration ends.
	ctx, cancel := context.WithCancel(context.Background())
	rows, err = db.QueryContext(ctx, `SELECT * FROM plsr(3)`)
	if err != nil {
		t.Fatalf("cancel stream open: %v", err)
	}
	if !rows.Next() {
		t.Fatal("cancel stream produced no first row")
	}
	cancel()
	for rows.Next() {
	}
	rows.Close()
}
