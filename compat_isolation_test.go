package supersql

import (
	"database/sql"
	"testing"
)

func TestCompatIsolationUpgrade(t *testing.T) {
	ctx := t.Context()
	connector := mustConnector(t, ctx)
	defer connector.Close()
	database := sql.OpenDB(connector)
	defer database.Close()

	conn, err := database.Conn(ctx)
	if err != nil {
		t.Fatalf("database.Conn: %v", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `CREATE TABLE compat_iso_items (id bigint PRIMARY KEY, val text)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// 1. Default behavior rejects weaker isolation with 0A000.
	if tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted}); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected BeginTx(LevelReadCommitted) to fail by default, got nil")
	} else if got := sqlStateOf(err); got != "0A000" {
		t.Fatalf("BeginTx(LevelReadCommitted) SQLSTATE = %q, want 0A000 (%v)", got, err)
	}

	if _, err := conn.ExecContext(ctx, `BEGIN ISOLATION LEVEL READ COMMITTED`); err == nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatal("expected BEGIN ISOLATION LEVEL READ COMMITTED to fail by default, got nil")
	} else if got := sqlStateOf(err); got != "0A000" {
		t.Fatalf("BEGIN ISOLATION LEVEL READ COMMITTED SQLSTATE = %q, want 0A000 (%v)", got, err)
	}

	// 2. Enable supersql.compat_isolation = 'on' and verify BeginTx and SQL statements upgrade to serializable.
	if _, err := conn.ExecContext(ctx, `SET supersql.compat_isolation = 'on'`); err != nil {
		t.Fatalf("SET supersql.compat_isolation = 'on': %v", err)
	}

	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx(LevelReadCommitted) with compat_isolation: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO compat_iso_items VALUES (1, 'first')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT inside compat ReadCommitted tx: %v", err)
	}
	var gotVal string
	if err := tx.QueryRowContext(ctx, `SELECT val FROM compat_iso_items WHERE id = 1`).Scan(&gotVal); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT inside compat ReadCommitted tx: %v", err)
	}
	if gotVal != "first" {
		_ = tx.Rollback()
		t.Fatalf("SELECT val = %q, want %q", gotVal, "first")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit compat ReadCommitted tx: %v", err)
	}

	// Verify ReadOnly + LevelRepeatableRead via BeginTx.
	roTx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx(LevelRepeatableRead, ReadOnly) with compat_isolation: %v", err)
	}
	if err := roTx.QueryRowContext(ctx, `SELECT val FROM compat_iso_items WHERE id = 1`).Scan(&gotVal); err != nil {
		_ = roTx.Rollback()
		t.Fatalf("SELECT inside compat RepeatableRead RO tx: %v", err)
	}
	if _, err := roTx.ExecContext(ctx, `INSERT INTO compat_iso_items VALUES (2, 'second')`); err == nil {
		_ = roTx.Rollback()
		t.Fatal("expected INSERT inside ReadOnly tx to fail, got nil")
	}
	if err := roTx.Rollback(); err != nil {
		t.Fatalf("Rollback compat RepeatableRead RO tx: %v", err)
	}

	// Verify SQL-level BEGIN ISOLATION LEVEL READ COMMITTED and SET TRANSACTION ISOLATION LEVEL REPEATABLE READ.
	if _, err := conn.ExecContext(ctx, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
		t.Fatalf("BEGIN ISOLATION LEVEL READ COMMITTED with compat_isolation: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ with compat_isolation: %v", err)
	}
	var iso string
	if err := conn.QueryRowContext(ctx, `SHOW transaction_isolation`).Scan(&iso); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("SHOW transaction_isolation: %v", err)
	}
	if iso != "serializable" {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("SHOW transaction_isolation = %q, want serializable", iso)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		t.Fatalf("COMMIT SQL tx: %v", err)
	}

	// Verify SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED.
	if _, err := conn.ExecContext(ctx, `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED`); err != nil {
		t.Fatalf("SET SESSION CHARACTERISTICS with compat_isolation: %v", err)
	}

	// 3. After RESET supersql.compat_isolation, BeginTx with LevelReadCommitted returns 0A000 again.
	if _, err := conn.ExecContext(ctx, `RESET supersql.compat_isolation`); err != nil {
		t.Fatalf("RESET supersql.compat_isolation: %v", err)
	}
	if tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted}); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected BeginTx(LevelReadCommitted) after RESET to fail with 0A000, got nil")
	} else if got := sqlStateOf(err); got != "0A000" {
		t.Fatalf("BeginTx(LevelReadCommitted) after RESET SQLSTATE = %q, want 0A000 (%v)", got, err)
	}

	// 4. Verify app.allow_weaker_isolation alias also works.
	if _, err := conn.ExecContext(ctx, `SET app.allow_weaker_isolation = 'true'`); err != nil {
		t.Fatalf("SET app.allow_weaker_isolation: %v", err)
	}
	txAlias, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadUncommitted})
	if err != nil {
		t.Fatalf("BeginTx(LevelReadUncommitted) with app.allow_weaker_isolation: %v", err)
	}
	if err := txAlias.Commit(); err != nil {
		t.Fatalf("Commit alias tx: %v", err)
	}
}
