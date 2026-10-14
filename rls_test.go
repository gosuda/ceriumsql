package supersql

import (
	"testing"
)

func TestMultiTenantGUCAndRowLevelSecurity(t *testing.T) {
	ctx := t.Context()
	dir := testDirectory(t)
	testClock := newTestClock()

	db, err := Open(ctx, OpenOptions{Directory: dir, Clock: testClock})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	mustExec := func(sql string) Outcome {
		t.Helper()
		out, err := db.Exec(ctx, sql, 0)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", sql, err)
		}
		return out
	}

	requireErrCode := func(sql, code string) {
		t.Helper()
		_, err := db.Exec(ctx, sql, 0)
		if err == nil {
			t.Fatalf("%s: expected SQLSTATE %s, got nil", sql, code)
		}
		if got := sqlStateOf(err); got != code {
			t.Fatalf("%s: expected SQLSTATE %s, got %q (%v)", sql, code, got, err)
		}
	}

	// 1. Setup multi-tenant schema, roles, and RLS policy.
	mustExec(`CREATE TABLE tenant_docs (
		id bigint PRIMARY KEY,
		tenant_id text NOT NULL,
		title text NOT NULL,
		active boolean NOT NULL DEFAULT true
	)`)
	mustExec(`INSERT INTO tenant_docs VALUES
		(1, 'tenant_a', 'A-doc-1', true),
		(2, 'tenant_a', 'A-doc-2', false),
		(3, 'tenant_b', 'B-doc-1', true)`)

	mustExec(`CREATE ROLE tenant_user`)
	mustExec(`CREATE ROLE bypass_admin BYPASSRLS`)
	mustExec(`GRANT SELECT, INSERT, UPDATE, DELETE ON tenant_docs TO tenant_user`)
	mustExec(`ALTER TABLE tenant_docs ENABLE ROW LEVEL SECURITY`)
	mustExec(`CREATE POLICY tenant_isolation ON tenant_docs
		FOR ALL TO tenant_user
		USING (tenant_id = current_setting('app.tenant_id', true))
		WITH CHECK (tenant_id = current_setting('app.tenant_id', true))`)

	// 2. Table owner ('supersql') bypasses RLS by default when FORCE is not set.
	out := mustExec(`SELECT count(*) FROM tenant_docs`)
	if out.Rows[0][0].IntVal != 3 {
		t.Fatalf("owner count = %d, want 3", out.Rows[0][0].IntVal)
	}

	// 3. Switch to tenant_user and verify role introspection and GUC isolation.
	mustExec(`SET ROLE tenant_user`)
	out = mustExec(`SHOW role`)
	if len(out.Rows) != 1 || out.Rows[0][0].StrVal != "tenant_user" {
		t.Fatalf("SHOW role = %+v, want tenant_user", out.Rows)
	}
	out = mustExec(`SELECT current_user, session_user, current_role`)
	if out.Rows[0][0].StrVal != "tenant_user" || out.Rows[0][1].StrVal != "embedded" || out.Rows[0][2].StrVal != "tenant_user" {
		t.Fatalf("role functions = %+v", out.Rows[0])
	}

	// Without app.tenant_id set, current_setting('app.tenant_id', true) is NULL, so 0 rows visible.
	out = mustExec(`SELECT id FROM tenant_docs ORDER BY id`)
	if len(out.Rows) != 0 {
		t.Fatalf("unset tenant_id rows = %d, want 0", len(out.Rows))
	}

	// Set app.tenant_id = 'tenant_a' inside a transaction using SET LOCAL.
	mustExec(`BEGIN`)
	mustExec(`SET LOCAL app.tenant_id = 'tenant_a'`)
	out = mustExec(`SHOW app.tenant_id`)
	if out.Rows[0][0].StrVal != "tenant_a" {
		t.Fatalf("SHOW app.tenant_id = %q, want tenant_a", out.Rows[0][0].StrVal)
	}
	out = mustExec(`SELECT id, title FROM tenant_docs ORDER BY id`)
	if len(out.Rows) != 2 || out.Rows[0][0].IntVal != 1 || out.Rows[1][0].IntVal != 2 {
		t.Fatalf("tenant_a visible rows = %+v, want ids [1, 2]", out.Rows)
	}

	// INSERT for tenant_a succeeds; INSERT for tenant_b violates WITH CHECK (42501).
	mustExec(`INSERT INTO tenant_docs VALUES (4, 'tenant_a', 'A-doc-3', true)`)
	mustExec(`COMMIT`)

	mustExec(`SET app.tenant_id = 'tenant_a'`)
	requireErrCode(`INSERT INTO tenant_docs VALUES (5, 'tenant_b', 'B-hijack', true)`, "42501")

	// Cross-tenant UPDATE and DELETE are filtered by USING and checked by WITH CHECK.
	out = mustExec(`UPDATE tenant_docs SET title = 'hijacked' WHERE id = 3`)
	if out.RowsAffected != 0 {
		t.Fatalf("cross-tenant UPDATE affected %d rows, want 0", out.RowsAffected)
	}
	requireErrCode(`UPDATE tenant_docs SET tenant_id = 'tenant_b' WHERE id = 1`, "42501")
	out = mustExec(`DELETE FROM tenant_docs WHERE id = 3`)
	if out.RowsAffected != 0 {
		t.Fatalf("cross-tenant DELETE affected %d rows, want 0", out.RowsAffected)
	}

	// 4. Add a RESTRICTIVE policy requiring active = true.
	mustExec(`RESET ROLE`)
	mustExec(`CREATE POLICY active_docs_only ON tenant_docs AS RESTRICTIVE
		FOR SELECT TO tenant_user
		USING (active = true)`)
	mustExec(`SET ROLE tenant_user`)
	out = mustExec(`SELECT id FROM tenant_docs ORDER BY id`)
	if len(out.Rows) != 2 || out.Rows[0][0].IntVal != 1 || out.Rows[1][0].IntVal != 4 {
		t.Fatalf("restrictive policy rows = %+v, want ids [1, 4]", out.Rows)
	}

	// 5. BYPASSRLS role sees all rows regardless of tenant_id.
	mustExec(`SET ROLE bypass_admin`)
	out = mustExec(`SELECT count(*) FROM tenant_docs`)
	if out.Rows[0][0].IntVal != 4 {
		t.Fatalf("bypass_admin count = %d, want 4", out.Rows[0][0].IntVal)
	}

	// 6. FORCE ROW LEVEL SECURITY applies RLS even to the table owner ('supersql').
	mustExec(`RESET ROLE`)
	mustExec(`ALTER TABLE tenant_docs FORCE ROW LEVEL SECURITY`)
	mustExec(`CREATE POLICY owner_tenant_policy ON tenant_docs
		FOR ALL TO supersql
		USING (tenant_id = current_setting('app.tenant_id', true))`)
	mustExec(`SET app.tenant_id = 'tenant_b'`)
	out = mustExec(`SELECT id FROM tenant_docs`)
	if len(out.Rows) != 1 || out.Rows[0][0].IntVal != 3 {
		t.Fatalf("forced owner rows = %+v, want [3]", out.Rows)
	}

	// 7. Reopen database and verify RLS policies and roles persist across restarts.
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db = nil
	db, err = Open(ctx, OpenOptions{Directory: dir, Clock: testClock})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	mustExec(`SET ROLE tenant_user`)
	mustExec(`SET app.tenant_id = 'tenant_a'`)
	out = mustExec(`SELECT id FROM tenant_docs ORDER BY id`)
	if len(out.Rows) != 2 || out.Rows[0][0].IntVal != 1 || out.Rows[1][0].IntVal != 4 {
		t.Fatalf("after reopen tenant_a rows = %+v, want [1, 4]", out.Rows)
	}
}

func TestInformationSchemaSQLStandardsPopulated(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	for _, table := range []string{"sql_features", "sql_parts", "sql_sizing"} {
		out, err := db.Exec(ctx, "SELECT count(*) FROM information_schema."+table, 0)
		if err != nil {
			t.Fatalf("SELECT count(*) FROM information_schema.%s: %v", table, err)
		}
		if len(out.Rows) != 1 || out.Rows[0][0].IntVal <= 0 {
			t.Fatalf("information_schema.%s is empty (count = %+v)", table, out.Rows)
		}
	}
}

