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

func TestRLSProductionCompleteness(t *testing.T) {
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

	mustExec(`CREATE ROLE app_user`)
	mustExec(`CREATE ROLE admin_user BYPASSRLS`)

	// 1. DROP TABLE cleans up RLS state so a recreated table does not inherit old policies.
	mustExec(`CREATE TABLE ephemeral_docs (id bigint PRIMARY KEY, tenant_id text NOT NULL)`)
	mustExec(`ALTER TABLE ephemeral_docs ENABLE ROW LEVEL SECURITY`)
	mustExec(`CREATE POLICY eph_pol ON ephemeral_docs FOR ALL TO app_user USING (tenant_id = 'only_a')`)
	mustExec(`DROP TABLE ephemeral_docs`)
	mustExec(`CREATE TABLE ephemeral_docs (id bigint PRIMARY KEY, tenant_id text NOT NULL)`)
	mustExec(`INSERT INTO ephemeral_docs VALUES (1, 'tenant_b')`)
	mustExec(`SET ROLE app_user`)
	out := mustExec(`SELECT count(*) FROM ephemeral_docs`)
	if out.Rows[0][0].IntVal != 1 {
		t.Fatalf("recreated table count = %d, want 1 (stale RLS policy not cleared on DROP TABLE)", out.Rows[0][0].IntVal)
	}
	mustExec(`RESET ROLE`)
	mustExec(`DROP TABLE ephemeral_docs`)

	// 2. ALTER TABLE ... RENAME TO ... migrates RLS configuration and policies.
	mustExec(`CREATE TABLE org_secrets (id bigint PRIMARY KEY, tenant_id text NOT NULL, secret text NOT NULL)`)
	mustExec(`INSERT INTO org_secrets VALUES (1, 't1', 's1'), (2, 't2', 's2')`)
	mustExec(`ALTER TABLE org_secrets ENABLE ROW LEVEL SECURITY`)
	mustExec(`CREATE POLICY org_isolation ON org_secrets
		FOR ALL TO app_user
		USING (tenant_id = current_setting('app.tenant_id', true))
		WITH CHECK (tenant_id = current_setting('app.tenant_id', true))`)
	mustExec(`ALTER TABLE org_secrets RENAME TO tenant_secrets`)

	mustExec(`SET ROLE app_user`)
	mustExec(`SET app.tenant_id = 't1'`)
	out = mustExec(`SELECT id, secret FROM tenant_secrets ORDER BY id`)
	if len(out.Rows) != 1 || out.Rows[0][0].IntVal != 1 {
		t.Fatalf("renamed table rows = %+v, want [(1, s1)]", out.Rows)
	}

	// 3. SubLink subqueries (WHERE EXISTS, IN, scalar SELECT subquery) enforce RLS.
	mustExec(`RESET ROLE`)
	mustExec(`CREATE TABLE public_projects (id bigint PRIMARY KEY, secret_id bigint NOT NULL)`)
	mustExec(`INSERT INTO public_projects VALUES (10, 1), (20, 2)`)

	mustExec(`SET ROLE app_user`)
	mustExec(`SET app.tenant_id = 't1'`)
	out = mustExec(`SELECT id FROM public_projects p WHERE EXISTS (SELECT 1 FROM tenant_secrets s WHERE s.id = p.secret_id) ORDER BY id`)
	if len(out.Rows) != 1 || out.Rows[0][0].IntVal != 10 {
		t.Fatalf("WHERE EXISTS rows = %+v, want [10]", out.Rows)
	}
	out = mustExec(`SELECT (SELECT count(*) FROM tenant_secrets)`)
	if out.Rows[0][0].IntVal != 1 {
		t.Fatalf("scalar subquery count = %d, want 1", out.Rows[0][0].IntVal)
	}

	// 4. INSERT ... ON CONFLICT DO UPDATE enforces USING and WITH CHECK.
	// Updating own tenant's row via ON CONFLICT succeeds:
	mustExec(`INSERT INTO tenant_secrets VALUES (1, 't1', 's1-updated')
		ON CONFLICT (id) DO UPDATE SET secret = EXCLUDED.secret`)
	out = mustExec(`SELECT secret FROM tenant_secrets WHERE id = 1`)
	if out.Rows[0][0].StrVal != "s1-updated" {
		t.Fatalf("ON CONFLICT DO UPDATE own row = %q, want s1-updated", out.Rows[0][0].StrVal)
	}
	// Attempting to overwrite another tenant's row (id = 2, tenant_id = 't2') is filtered by USING:
	out = mustExec(`INSERT INTO tenant_secrets VALUES (2, 't1', 'hijacked')
		ON CONFLICT (id) DO UPDATE SET secret = EXCLUDED.secret`)
	if out.RowsAffected != 0 {
		t.Fatalf("cross-tenant ON CONFLICT DO UPDATE affected %d rows, want 0", out.RowsAffected)
	}
	// Attempting to change own row's tenant_id to 't2' via ON CONFLICT DO UPDATE violates WITH CHECK (42501):
	requireErrCode(`INSERT INTO tenant_secrets VALUES (1, 't1', 's1')
		ON CONFLICT (id) DO UPDATE SET tenant_id = 't2'`, "42501")

	// 5. Querying pg_policies and pg_roles when RLS is active.
	out = mustExec(`SELECT schemaname, tablename, policyname, permissive, cmd FROM pg_policies ORDER BY policyname`)
	if len(out.Rows) != 1 || out.Rows[0][1].StrVal != "tenant_secrets" || out.Rows[0][2].StrVal != "org_isolation" || out.Rows[0][3].StrVal != "PERMISSIVE" || out.Rows[0][4].StrVal != "ALL" {
		t.Fatalf("pg_policies rows = %+v", out.Rows)
	}
	out = mustExec(`SELECT rolname, rolbypassrls FROM pg_roles ORDER BY rolname`)
	if len(out.Rows) != 3 || out.Rows[0][0].StrVal != "admin_user" || out.Rows[0][1].IntVal == 0 || out.Rows[1][0].StrVal != "app_user" || out.Rows[1][1].IntVal != 0 {
		t.Fatalf("pg_roles rows = %+v", out.Rows)
	}
}


