package e2etest

import (
	"testing"
)

func TestPartitionedFastDefaultUpdate(t *testing.T) {
	db, _ := openTestDB(t)
	ctx := t.Context()

	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	// Reproduce PG bug #16242 (alter_table.sql:3039-3069): child partition has
	// a pre-ADD COLUMN tuple (natts=1) with a fast-default NOT NULL column,
	// attached to a partitioned parent, then updated through the parent.
	exec(`CREATE TABLE trig_log (old_a INT, old_b INT, new_a INT, new_b INT)`)
	exec(`CREATE TABLE bar1 (a INT, b INT NOT NULL DEFAULT 1) PARTITION BY RANGE (a)`)
	exec(`CREATE TABLE bar2 (a INT)`)
	exec(`INSERT INTO bar2 VALUES (1), (10)`)
	exec(`ALTER TABLE bar2 ADD COLUMN b INT NOT NULL DEFAULT 1`)
	exec(`ALTER TABLE bar1 ATTACH PARTITION bar2 DEFAULT`)

	exec(`
		CREATE FUNCTION xtrig() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO trig_log VALUES (OLD.a, OLD.b, NEW.a, NEW.b);
			RETURN NULL;
		END;
		$$
	`)
	exec(`
		CREATE TRIGGER xtrig
		AFTER UPDATE ON bar2
		FOR EACH ROW EXECUTE FUNCTION xtrig()
	`)

	exec(`UPDATE bar1 SET a = a + 1 WHERE a = 1`)

	var oldA, oldB, newA, newB int
	if err := db.QueryRowContext(ctx, `SELECT old_a, old_b, new_a, new_b FROM trig_log`).Scan(&oldA, &oldB, &newA, &newB); err != nil {
		t.Fatalf("query trig_log: %v", err)
	}
	if oldA != 1 || oldB != 1 || newA != 2 || newB != 1 {
		t.Fatalf("trigger observed (%d,%d)->(%d,%d), want (1,1)->(2,1)", oldA, oldB, newA, newB)
	}

	// Dropping the column default must not lose the missing-value default for untouched pre-existing rows.
	exec(`ALTER TABLE bar2 ALTER COLUMN b DROP DEFAULT`)

	rows, err := db.QueryContext(ctx, `SELECT a, b FROM bar1 ORDER BY a`)
	if err != nil {
		t.Fatalf("query bar1: %v", err)
	}
	defer rows.Close()
	type pair struct{ a, b int }
	var got []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.a, &p.b); err != nil {
			t.Fatalf("scan bar1: %v", err)
		}
		got = append(got, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	want := []pair{{2, 1}, {10, 1}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("bar1 rows = %v, want %v", got, want)
	}
}

func TestInheritedAndFKFastDefaultUpdate(t *testing.T) {
	db, _ := openTestDB(t)
	ctx := t.Context()

	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	// Ordinary inheritance with fast-default column on child + UPDATE through parent.
	exec(`CREATE TABLE inh_p (id INT)`)
	exec(`CREATE TABLE inh_c () INHERITS (inh_p)`)
	exec(`INSERT INTO inh_c (id) VALUES (1)`)
	exec(`ALTER TABLE inh_p ADD COLUMN tag INT NOT NULL DEFAULT 7`)
	exec(`ALTER TABLE inh_c ADD COLUMN tag INT NOT NULL DEFAULT 7`)
	exec(`UPDATE inh_p SET id = 2 WHERE id = 1`)

	var id, tag int
	if err := db.QueryRowContext(ctx, `SELECT id, tag FROM inh_p`).Scan(&id, &tag); err != nil {
		t.Fatalf("query inh_p: %v", err)
	}
	if id != 2 || tag != 7 {
		t.Fatalf("inh_p = (%d, %d), want (2, 7)", id, tag)
	}

	// Foreign key referencing table with fast-default NOT NULL columns on both
	// parent and child, updating the referenced key to exercise relational_policy.go
	// scanRelationalRows and newRelationalTable.
	exec(`CREATE TABLE fk_parent (k INT PRIMARY KEY)`)
	exec(`INSERT INTO fk_parent VALUES (10)`)
	exec(`ALTER TABLE fk_parent ADD COLUMN v INT NOT NULL DEFAULT 99`)
	exec(`CREATE TABLE fk_child (id INT PRIMARY KEY, pk INT REFERENCES fk_parent(k) ON UPDATE CASCADE)`)
	exec(`INSERT INTO fk_child VALUES (1, 10)`)
	exec(`ALTER TABLE fk_child ADD COLUMN ctag INT NOT NULL DEFAULT 42`)
	exec(`UPDATE fk_parent SET k = 20, v = 100 WHERE k = 10`)

	var pk, ctag int
	if err := db.QueryRowContext(ctx, `SELECT pk, ctag FROM fk_child WHERE id = 1`).Scan(&pk, &ctag); err != nil {
		t.Fatalf("query fk_child: %v", err)
	}
	if pk != 20 || ctag != 42 {
		t.Fatalf("fk_child = (%d, %d), want (20, 42)", pk, ctag)
	}
}
