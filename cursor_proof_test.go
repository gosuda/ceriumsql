package supersql

import (
	"fmt"
	"testing"
)

// TestPinnedParallelismAdmitsCursorBurst pins the prepareWorkers group floor:
// with Parallelism fixed to 4 (independent of runner GOMAXPROCS), a
// transaction holding 13 open cursors must still be admitted. Before the
// floor, maxGroups was max(16, parallelism*4) = 16 on 4 workers and the 9th
// portals_p2 DECLARE failed with 53200 on small runners while passing on
// larger ones.
func TestPinnedParallelismAdmitsCursorBurst(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{Directory: t.TempDir(), Clock: newTestClock(), Parallelism: 4})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	scope, err := db.newSession(ctx)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	defer scope.close()
	for _, stmt := range []string{
		`CREATE TABLE cur_probe(n int);`,
		`INSERT INTO cur_probe VALUES (1), (2), (3);`,
		`BEGIN;`,
	} {
		if _, err := db.execIn(ctx, scope, stmt, 10000); err != nil {
			t.Fatalf("setup %q: %v", stmt, err)
		}
	}
	for i := 0; i < 13; i++ {
		stmt := fmt.Sprintf(`DECLARE c%d CURSOR FOR SELECT n FROM cur_probe ORDER BY n;`, i)
		if _, err := db.execIn(ctx, scope, stmt, 10000); err != nil {
			t.Fatalf("declare %d: %v", i, err)
		}
	}
	for i := 0; i < 13; i++ {
		stmt := fmt.Sprintf(`FETCH ALL FROM c%d;`, i)
		if _, err := db.execIn(ctx, scope, stmt, 10000); err != nil {
			t.Fatalf("fetch %d: %v", i, err)
		}
	}
	if _, err := db.execIn(ctx, scope, `COMMIT;`, 10000); err != nil {
		t.Fatalf("commit: %v", err)
	}
}
