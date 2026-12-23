package e2etest

import (
	"database/sql"
	"testing"
)

func TestDeclaredTypeDefaultsAndPartitionBounds(t *testing.T) {
	db, _ := openTestDB(t)
	ctx := t.Context()

	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	// 1. Enum column DEFAULT + INSERT omitting column (exercises enum_in 3506 in snapshot & DDL compilers).
	exec(`CREATE TYPE invoice_status AS ENUM ('open', 'paid', 'void')`)
	exec(`CREATE TABLE invoices (id INT PRIMARY KEY, state invoice_status NOT NULL DEFAULT 'open')`)
	exec(`INSERT INTO invoices (id) VALUES (1)`)

	var state string
	if err := db.QueryRowContext(ctx, `SELECT state::text FROM invoices WHERE id = 1`).Scan(&state); err != nil {
		t.Fatalf("query invoices: %v", err)
	}
	if state != "open" {
		t.Fatalf("invoice state = %q, want open", state)
	}

	// 2. Domain column DEFAULT + CHECK (exercises domain_in 2597 in snapshot & DDL compilers).
	exec(`CREATE DOMAIN pos_code AS INT DEFAULT 42 CHECK (VALUE > 0)`)
	exec(`CREATE TABLE items (id INT PRIMARY KEY, code pos_code NOT NULL DEFAULT '88')`)
	exec(`INSERT INTO items (id) VALUES (1)`)

	var code int
	if err := db.QueryRowContext(ctx, `SELECT code FROM items WHERE id = 1`).Scan(&code); err != nil {
		t.Fatalf("query items: %v", err)
	}
	if code != 88 {
		t.Fatalf("item code = %d, want 88", code)
	}

	// 3. Enum LIST partition bounds (reproduces partition_prune.sql:1029).
	exec(`CREATE TYPE color AS ENUM ('red', 'green', 'blue')`)
	exec(`CREATE TABLE pp_enumpart (a color) PARTITION BY LIST (a)`)
	exec(`CREATE TABLE pp_enumpart_green PARTITION OF pp_enumpart FOR VALUES IN ('green')`)
	exec(`CREATE TABLE pp_enumpart_blue PARTITION OF pp_enumpart FOR VALUES IN ('blue')`)
	exec(`INSERT INTO pp_enumpart VALUES ('green'), ('blue')`)

	var cnt int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pp_enumpart WHERE a = 'green'`).Scan(&cnt); err != nil {
		t.Fatalf("query pp_enumpart: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("pp_enumpart count = %d, want 1", cnt)
	}
}

func TestRegclassInputValidationAndExcludedXid(t *testing.T) {
	db, _ := openTestDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE rc_demo (id INT)`); err != nil {
		t.Fatalf("create rc_demo: %v", err)
	}

	// 1. Valid relation name and numeric OID via pg_input_is_valid.
	for _, tc := range []struct {
		input string
		want  bool
	}{
		{"rc_demo", true},
		{"pg_catalog.pg_class", true},
		{"1259", true},
		{"-", true},
		{"nonexistent_rel_xyz", false},
		{"ng_catalog.pg_class", false},
	} {
		var valid bool
		if err := db.QueryRowContext(ctx, `SELECT pg_input_is_valid($1, 'regclass')`, tc.input).Scan(&valid); err != nil {
			t.Fatalf("pg_input_is_valid(%q, 'regclass'): %v", tc.input, err)
		}
		if valid != tc.want {
			t.Fatalf("pg_input_is_valid(%q, 'regclass') = %v, want %v", tc.input, valid, tc.want)
		}
	}

	// 2. pg_input_error_info returns soft error SQLSTATE for missing schema/relation.
	var msg, detail, hint, sqlErrCode sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT message, detail, hint, sql_error_code FROM pg_input_error_info('ng_catalog.pg_class', 'regclass')`).Scan(&msg, &detail, &hint, &sqlErrCode); err != nil {
		t.Fatalf("pg_input_error_info regclass: %v", err)
	}
	if !sqlErrCode.Valid || (sqlErrCode.String != "3F000" && sqlErrCode.String != "42P01") {
		t.Fatalf("pg_input_error_info sql_error_code = %v, want 3F000 or 42P01", sqlErrCode)
	}

	// 3. regclass[] array input codec uses regclassin/regclassout.
	var arr string
	if err := db.QueryRowContext(ctx, `SELECT ARRAY['rc_demo'::regclass, 'pg_class'::regclass]::regclass[]::text`).Scan(&arr); err != nil {
		t.Fatalf("regclass[] query: %v", err)
	}
	if arr != "{rc_demo,pg_class}" {
		t.Fatalf("regclass[] = %q, want {rc_demo,pg_class}", arr)
	}

	// 4. Excluded physical_storage type xid returns 0A000 (not MissingImplementationError).
	var xidValid bool
	err := db.QueryRowContext(ctx, `SELECT pg_input_is_valid('42', 'xid')`).Scan(&xidValid)
	if err == nil {
		t.Fatal("expected 0A000 for excluded type xid, got nil error")
	}
	if got := sqlStateOf(err); got != "0A000" {
		t.Fatalf("pg_input_is_valid('42', 'xid') SQLSTATE = %q (err=%v), want 0A000", got, err)
	}
}
