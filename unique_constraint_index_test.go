package supersql

import "testing"

// TestAddUniqueConstraintOnIndexedTable covers ALTER TABLE ... ADD UNIQUE on a
// table that already carries an index. Promoting the new constraint index
// rebinds every existing index of the table; that path panicked the process
// (nil dependency set), which aborted the PostgreSQL regression schedule at
// index_including.sql. The statement must end in success or a SQLSTATE error,
// and the database must stay usable. PostgreSQL accepts the statement; the
// remaining 55000 rejection is tracked in docs/RELEASE_BLOCKERS.md.
func TestAddUniqueConstraintOnIndexedTable(t *testing.T) {
	ctx := t.Context()
	db, _ := openTestDB(t)
	for _, statement := range []string{
		`CREATE TABLE tbl_include_unique1 (c1 int, c2 int, c3 int)`,
		`INSERT INTO tbl_include_unique1 SELECT x, 2*x, 3*x FROM generate_series(1,10) AS x`,
		`CREATE INDEX tbl_include_unique1_c3 ON tbl_include_unique1 (c3)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE tbl_include_unique1 ADD UNIQUE (c1, c2)`); err != nil && SQLState(err) == "" {
		t.Fatalf("ADD UNIQUE failed without a SQLSTATE: %v", err)
	}
	var rows int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM tbl_include_unique1 WHERE c3 = 9`).Scan(&rows); err != nil {
		t.Fatalf("read after ADD UNIQUE: %v", err)
	}
	if rows != 1 {
		t.Fatalf("rows with c3 = 9: %d, want 1", rows)
	}
}
