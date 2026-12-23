package ceriumsql

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"gosuda.org/ceriumsql/internal/model"
	qcopy "gosuda.org/ceriumsql/internal/query/copy"
	"gosuda.org/ceriumsql/internal/zpgparse"
)

func TestBatch1CoreIssueFixes(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{Directory: t.TempDir(), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	scope, err := db.newSession(ctx)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	t.Cleanup(func() { _ = scope.close() })

	mustExec := func(t *testing.T, sql string) {
		t.Helper()
		if _, err := db.execIn(ctx, scope, sql, 10000); err != nil {
			t.Fatalf("exec %q failed: %v", sql, err)
		}
	}
	mustFailState := func(t *testing.T, sql, wantState string) {
		t.Helper()
		_, err := db.execIn(ctx, scope, sql, 10000)
		if err == nil {
			t.Fatalf("exec %q succeeded, want SQLSTATE %s", sql, wantState)
		}
		if got := regressionSQLState(err); got != wantState {
			t.Fatalf("exec %q: state=%q (%v), want %q", sql, got, err, wantState)
		}
	}

	// Issue #41: trivial multi-way UNION must not hit 53200 reserve query bytes.
	t.Run("Issue41_TrivialUnionMemoryBudget", func(t *testing.T) {
		res, err := db.execIn(ctx, scope, `SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 ORDER BY 1`, 10000)
		if err != nil {
			t.Fatalf("5-way UNION failed: %v", err)
		}
		if len(res.Rows) != 5 {
			t.Fatalf("5-way UNION returned %d rows, want 5", len(res.Rows))
		}
	})

	// Issue #43: TRUNCATE ... RESTART IDENTITY and in-tx DML after uncommitted TRUNCATE.
	t.Run("Issue43_TruncateRestartIdentityAndInTxDML", func(t *testing.T) {
		mustExec(t, `CREATE TABLE trunc_seq (id serial primary key, v text)`)
		mustExec(t, `INSERT INTO trunc_seq (v) VALUES ('a'), ('b')`)
		mustExec(t, `TRUNCATE trunc_seq RESTART IDENTITY`)
		mustExec(t, `INSERT INTO trunc_seq (v) VALUES ('c')`)
		res, err := db.execIn(ctx, scope, `SELECT id, v FROM trunc_seq`, 10000)
		if err != nil || len(res.Rows) != 1 || res.Rows[0][0].IntVal != 1 {
			t.Fatalf("after TRUNCATE RESTART IDENTITY: rows=%+v err=%v", res.Rows, err)
		}
		// Uncommitted TRUNCATE followed by INSERT in the same transaction.
		mustExec(t, `BEGIN`)
		mustExec(t, `TRUNCATE trunc_seq RESTART IDENTITY`)
		mustExec(t, `INSERT INTO trunc_seq (v) VALUES ('in_tx')`)
		mustExec(t, `COMMIT`)
		res, err = db.execIn(ctx, scope, `SELECT id, v FROM trunc_seq`, 10000)
		if err != nil || len(res.Rows) != 1 || res.Rows[0][1].StrVal != "in_tx" {
			t.Fatalf("after in-tx TRUNCATE+INSERT: rows=%+v err=%v", res.Rows, err)
		}
	})

	// Issue #27 / #13: EXPLAIN DECLARE CURSOR no-leak, pg_temp explicit schema, auto-promoted temp view.
	t.Run("Issue27_SessionLifecycleAndTempObjects", func(t *testing.T) {
		mustExec(t, `CREATE TABLE explain_cur_t (a int)`)
		mustExec(t, `BEGIN`)
		mustExec(t, `EXPLAIN DECLARE c_exp CURSOR FOR SELECT a FROM explain_cur_t`)
		mustExec(t, `DECLARE c_exp CURSOR FOR SELECT a FROM explain_cur_t`)
		mustExec(t, `CLOSE c_exp`)
		mustExec(t, `COMMIT`)

		mustExec(t, `CREATE TABLE pg_temp.explicit_tmp (x int)`)
		mustExec(t, `INSERT INTO pg_temp.explicit_tmp VALUES (42)`)
		mustExec(t, `CREATE VIEW auto_tmp_v AS SELECT x FROM explicit_tmp`)
		res, err := db.execIn(ctx, scope, `SELECT x FROM auto_tmp_v`, 10000)
		if err != nil || len(res.Rows) != 1 || res.Rows[0][0].IntVal != 42 {
			t.Fatalf("auto-promoted temp view: rows=%+v err=%v", res.Rows, err)
		}
		mustFailState(t, `CREATE VIEW public.bad_perm_v AS SELECT x FROM explicit_tmp`, "42P16")
	})

	// Issue #28 / #11: Collated index + subsequent index, SQL-body BEGIN ATOMIC, multi-action ALTER TABLE.
	t.Run("Issue28_CollatedIndexSQLBodyAndMultiAlter", func(t *testing.T) {
		mustExec(t, `CREATE TABLE ic_test (key int, fruit text)`)
		mustExec(t, `CREATE UNIQUE INDEX both_index_key ON ic_test (key, fruit COLLATE "C" text_pattern_ops)`)
		mustExec(t, `CREATE UNIQUE INDEX fruit_lower_idx ON ic_test (lower(fruit))`)

		mustExec(t, `CREATE FUNCTION sql_atomic_add(a int, b int) RETURNS int BEGIN ATOMIC RETURN a + b; END`)
		res, err := db.execIn(ctx, scope, `SELECT sql_atomic_add(3, 4)`, 10000)
		if err != nil || len(res.Rows) != 1 || res.Rows[0][0].IntVal != 7 {
			t.Fatalf("BEGIN ATOMIC function: rows=%+v err=%v", res.Rows, err)
		}

		mustExec(t, `CREATE TABLE multi_alt (a int)`)
		mustExec(t, `ALTER TABLE multi_alt ADD COLUMN b int, ADD CONSTRAINT multi_alt_b_pos CHECK (b > 0)`)
		mustFailState(t, `INSERT INTO multi_alt VALUES (1, -5)`, "23514")
		mustExec(t, `INSERT INTO multi_alt VALUES (1, 5)`)
	})

	// Issue #9: ALTER TABLE <keyless> ADD CHECK, inheritance propagation, column-based naming, inherited drop protection.
	t.Run("Issue9_KeylessAddCheckAndInheritance", func(t *testing.T) {
		mustExec(t, `CREATE TABLE ac (aa text)`)
		mustExec(t, `ALTER TABLE ac ADD CONSTRAINT ac_check CHECK (aa IS NOT NULL)`)
		mustExec(t, `CREATE TABLE bc (bb text) INHERITS (ac)`)
		mustFailState(t, `INSERT INTO ac (aa) VALUES (NULL)`, "23514")
		mustFailState(t, `INSERT INTO bc (aa) VALUES (NULL)`, "23514")
		mustFailState(t, `ALTER TABLE bc DROP CONSTRAINT ac_check`, "42P16")
		mustExec(t, `ALTER TABLE ac DROP CONSTRAINT ac_check`)
		// Unnamed CHECK should propagate to existing child bc with default name ac_aa_check.
		mustExec(t, `ALTER TABLE ac ADD CHECK (aa IS NOT NULL)`)
		mustFailState(t, `INSERT INTO ac (aa) VALUES (NULL)`, "23514")
		mustFailState(t, `INSERT INTO bc (aa) VALUES (NULL)`, "23514")
		mustFailState(t, `ALTER TABLE bc DROP CONSTRAINT ac_aa_check`, "42P16")
		mustExec(t, `ALTER TABLE ac DROP CONSTRAINT ac_aa_check`)
		mustExec(t, `INSERT INTO bc (aa) VALUES (NULL)`)
	})

	// Issue #30: Pseudo-type column rejection (42P16), NOT ENFORCED column attribute, ALTER CONSTRAINT ENFORCED validation.
	t.Run("Issue30_PseudoTypesAndEnforcedConstraints", func(t *testing.T) {
		mustFailState(t, `CREATE TABLE unknowntab (u unknown)`, "42P16")
		mustFailState(t, `CREATE DOMAIN unknowndom AS unknown`, "42P16")

		mustExec(t, `CREATE TABLE fk_parent (id int primary key)`)
		mustExec(t, `CREATE TABLE fk_child (pid int REFERENCES fk_parent(id) NOT ENFORCED)`)
		mustExec(t, `INSERT INTO fk_child VALUES (999)`)
		mustFailState(t, `ALTER TABLE fk_child ALTER CONSTRAINT fk_child_pid_fkey ENFORCED`, "23503")
		mustExec(t, `DELETE FROM fk_child`)
		mustExec(t, `ALTER TABLE fk_child ALTER CONSTRAINT fk_child_pid_fkey ENFORCED`)
		mustFailState(t, `INSERT INTO fk_child VALUES (999)`, "23503")
	})
}

func TestBatch2CatalogPartitionRLSCopyIssueFixes(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	scope, err := db.newSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := scope.close(); err != nil {
			t.Error(err)
		}
	}()

	mustExec := func(t *testing.T, sql string) outcome {
		t.Helper()
		out, err := db.execIn(ctx, scope, sql, 10000)
		if err != nil {
			t.Fatalf("exec %q failed: %v", sql, err)
		}
		return out
	}
	execCopy := func(sql string, streams *qcopy.Streams) (outcome, error) {
		parsed, err := zpgparse.ParseExtended(sql, zpgparse.ParseOptions{})
		if err != nil {
			return outcome{}, err
		}
		if streams != nil && streams.MaxRecordBytes == 0 {
			streams.MaxRecordBytes = 1 << 20
		}
		return db.execStatement(ctx, scope, parsed, 0, nil, 0, nil, streams)
	}
	mustFailState := func(t *testing.T, sql, wantState string) {
		t.Helper()
		_, err := db.execIn(ctx, scope, sql, 10000)
		if err == nil {
			t.Fatalf("exec %q succeeded, want SQLSTATE %s", sql, wantState)
		}
		var sqlErr *model.Error
		if !errors.As(err, &sqlErr) || sqlErr.Code != wantState {
			t.Fatalf("exec %q error = %v, want SQLSTATE %s", sql, err, wantState)
		}
	}

	// Issue #25: DROP-CASCADE cycles (serial <-> table), non-cascade owned sequence drop,
	// temporary table CASCADE, and DROP COLUMN CASCADE with views/FKs.
	t.Run("Issue25_DropCascadeAndOwnedSequences", func(t *testing.T) {
		mustExec(t, `CREATE TABLE ser_tbl (id serial primary key, v text)`)
		mustExec(t, `CREATE VIEW ser_v AS SELECT id, v FROM ser_tbl`)
		mustExec(t, `DROP TABLE ser_tbl CASCADE`)
		// Re-creating immediately proves no lingering 42P07 table or sequence.
		mustExec(t, `CREATE TABLE ser_tbl (id serial primary key, v text)`)
		mustExec(t, `DROP TABLE ser_tbl`)
		mustExec(t, `CREATE TABLE ser_tbl (id serial primary key, v text)`)
		mustExec(t, `DROP TABLE ser_tbl CASCADE`)

		mustExec(t, `CREATE TEMP TABLE tmp_base (a int)`)
		mustExec(t, `CREATE TEMP VIEW tmp_v AS SELECT a FROM tmp_base`)
		mustFailState(t, `DROP TABLE tmp_base`, "2BP01")
		mustExec(t, `DROP TABLE tmp_base CASCADE`)

		mustExec(t, `CREATE TABLE col_base (id int primary key, x int unique, y int)`)
		mustExec(t, `CREATE VIEW col_v AS SELECT x FROM col_base`)
		mustExec(t, `CREATE TABLE col_ref (rx int REFERENCES col_base(x))`)
		mustFailState(t, `ALTER TABLE col_base DROP COLUMN x`, "2BP01")
		mustExec(t, `ALTER TABLE col_base DROP COLUMN x CASCADE`)
		mustFailState(t, `SELECT * FROM col_v`, "42P01")
	})

	// Issue #26/#10: pg_partition_root, INVALID sub-partitioned index attach,
	// mixed column + expression partition key, PARTITION OF column options, reordered ATTACH PARTITION.
	t.Run("Issue26_PartitionsRoutingAndAttach", func(t *testing.T) {
		mustExec(t, `CREATE TABLE prt_root (a int, b text) PARTITION BY RANGE (a)`)
		mustExec(t, `CREATE TABLE prt_sub PARTITION OF prt_root FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (a)`)
		mustExec(t, `CREATE TABLE prt_leaf PARTITION OF prt_sub FOR VALUES FROM (0) TO (50)`)
		res := mustExec(t, `SELECT pg_partition_root('prt_leaf'::regclass)::text`)
		if len(res.Rows) != 1 || res.Rows[0][0].StrVal != "prt_root" {
			t.Fatalf("pg_partition_root = %+v, want prt_root", res.Rows)
		}
		mustExec(t, `CREATE INDEX prt_sub_a_idx ON ONLY prt_sub (a)`)
		mustExec(t, `CREATE INDEX prt_root_a_idx ON ONLY prt_root (a)`)
		mustExec(t, `ALTER INDEX prt_root_a_idx ATTACH PARTITION prt_sub_a_idx`)

		// Mixed column + expression partition keys on keyless table.
		mustExec(t, `CREATE TABLE mix_part (a int, b int) PARTITION BY RANGE (a, (b + 1))`)
		mustExec(t, `CREATE TABLE mix_part_1 PARTITION OF mix_part FOR VALUES FROM (0, 0) TO (10, 10)`)
		mustExec(t, `INSERT INTO mix_part VALUES (1, 1)`)

		// PARTITION OF column options + ATTACH PARTITION with reordered columns.
		mustExec(t, `CREATE TABLE pconf (a int unique, b text) PARTITION BY LIST (a)`)
		mustExec(t, `CREATE TABLE pconf_1 PARTITION OF pconf (b unique) FOR VALUES IN (1, 2)`)
		mustExec(t, `CREATE TABLE pconf_2 (b text, a int unique)`)
		mustExec(t, `ALTER TABLE pconf ATTACH PARTITION pconf_2 FOR VALUES IN (3)`)
		mustExec(t, `INSERT INTO pconf VALUES (3, 'x')`)
		res = mustExec(t, `SELECT a, b FROM pconf WHERE a = 3`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 3 || res.Rows[0][1].StrVal != "x" {
			t.Fatalf("reordered attach select = %+v", res.Rows)
		}
	})

	// Issue #29/#12 & #38: scalar/record builtins in FROM (pg_input_error_info, to_tsquery)
	// and 2-arg ts_rewrite(tsquery, text).
	t.Run("Issue29And38_TableFunctionsAndTSRewrite", func(t *testing.T) {
		res := mustExec(t, `SELECT message, sql_error_code FROM pg_input_error_info('notanint', 'int4')`)
		if len(res.Rows) != 1 || res.Rows[0][0].IsNull || res.Rows[0][1].StrVal != "22P02" {
			t.Fatalf("pg_input_error_info invalid = %+v", res.Rows)
		}
		res = mustExec(t, `SELECT message, sql_error_code FROM pg_input_error_info('42', 'int4')`)
		if len(res.Rows) != 1 || !res.Rows[0][0].IsNull || !res.Rows[0][1].IsNull {
			t.Fatalf("pg_input_error_info valid = %+v, want 1 row of NULLs", res.Rows)
		}
		res = mustExec(t, `SELECT q::text FROM to_tsquery('simple', 'cat & dog') AS q`)
		if len(res.Rows) != 1 || res.Rows[0][0].StrVal == "" {
			t.Fatalf("FROM to_tsquery = %+v", res.Rows)
		}

		mustExec(t, `CREATE TABLE ts_aliases (t tsquery, s tsquery)`)
		mustExec(t, `INSERT INTO ts_aliases VALUES ('supernovae'::tsquery, 'sn'::tsquery)`)
		res = mustExec(t, `SELECT ts_rewrite('supernovae & star'::tsquery, 'SELECT t, s FROM ts_aliases')::text`)
		if len(res.Rows) != 1 || !strings.Contains(res.Rows[0][0].StrVal, "sn") {
			t.Fatalf("ts_rewrite 2-arg = %+v, want sn", res.Rows)
		}
	})

	// Issue #32 & #35: Keyless table PL/pgSQL trigger arity, COPY DML without RETURNING,
	// COPY HEADER true on empty input, HEADER MATCH \N rejection, CSV literal \., SQL_ASCII.
	t.Run("Issue32And35_KeylessTriggersAndCopy", func(t *testing.T) {
		mustExec(t, `CREATE TABLE wslot_test (slotname char(20), roomno char(8), slotlink char(20), backlink char(20))`)
		mustExec(t, `CREATE FUNCTION wslot_trig() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				NEW.slotname := trim(NEW.slotname);
				RETURN NEW;
			END;
		$$`)
		mustExec(t, `CREATE TRIGGER wslot_bi BEFORE INSERT OR UPDATE ON wslot_test FOR EACH ROW EXECUTE FUNCTION wslot_trig()`)
		mustExec(t, `INSERT INTO wslot_test VALUES ('WS.001', '001', '', '')`)
		mustExec(t, `UPDATE wslot_test SET roomno = '002' WHERE slotname = 'WS.001'`)
		mustExec(t, `DELETE FROM wslot_test WHERE slotname = 'WS.001'`)

		mustExec(t, `CREATE TABLE copy_dml_t (id int, v text)`)
		for _, sql := range []string{
			`COPY (INSERT INTO copy_dml_t VALUES (1, 'a')) TO STDOUT`,
			`COPY (UPDATE copy_dml_t SET v = 'b') TO STDOUT`,
			`COPY (DELETE FROM copy_dml_t) TO STDOUT`,
		} {
			var dmlBuf bytes.Buffer
			_, dmlErr := execCopy(sql, &qcopy.Streams{Writer: &dmlBuf})
			var se *model.Error
			if !errors.As(dmlErr, &se) || se.Code != "0A000" {
				t.Fatalf("exec %q err = %v, want 0A000", sql, dmlErr)
			}
		}

		// Empty input with HEADER true succeeds with 0 rows.
		if _, err := execCopy(`COPY copy_dml_t FROM STDIN WITH (HEADER true)`, &qcopy.Streams{Reader: strings.NewReader("")}); err != nil {
			t.Fatalf("COPY empty HEADER true: %v", err)
		}
		// HEADER MATCH rejects \N.
		if _, err := execCopy(`COPY copy_dml_t (id, v) FROM STDIN WITH (HEADER MATCH)`, &qcopy.Streams{Reader: strings.NewReader("\\N\tv\n1\ta\n")}); err == nil {
			t.Fatalf("COPY HEADER MATCH with \\N unexpectedly succeeded")
		}
		// CSV treats unquoted \. as literal data in PG 18.
		mustExec(t, `CREATE TABLE csv_dot (a text)`)
		if _, err := execCopy(`COPY csv_dot FROM STDIN WITH (FORMAT csv)`, &qcopy.Streams{Reader: strings.NewReader("\\.\nhello\n")}); err != nil {
			t.Fatalf("COPY CSV literal \\.: %v", err)
		}
		res := mustExec(t, `SELECT count(*) FROM csv_dot`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 2 {
			t.Fatalf("CSV literal \\. row count = %+v, want 2", res.Rows)
		}
		// ENCODING 'SQL_ASCII' accepted.
		var outBuf bytes.Buffer
		if _, err := execCopy(`COPY csv_dot TO STDOUT WITH (ENCODING 'SQL_ASCII')`, &qcopy.Streams{Writer: &outBuf}); err != nil {
			t.Fatalf("COPY ENCODING SQL_ASCII: %v", err)
		}

		// Harness splitRegressionSQL COPY stdin must skip trailing line/comment.
		stmts, err := splitRegressionSQL("COPY t FROM stdin; -- comment\n1\ta\n\\.\nSELECT 1;\n")
		if err != nil {
			t.Fatal(err)
		}
		if len(stmts) != 2 || stmts[0].kind != regCopyIn || stmts[0].data != "1\ta\n" {
			t.Fatalf("splitRegressionSQL COPY data = %+v, want \"1\\ta\\n\"", stmts)
		}
	})

	// Issue #31 & #34: SET SESSION AUTHORIZATION, row_security GUC, policy dependencies,
	// COPY TO RLS rejection, TRIGGER privilege, WITH ADMIN OPTION, predefined roles.
	t.Run("Issue31And34_SessionAuthRLSAndRoles", func(t *testing.T) {
		mustExec(t, `CREATE ROLE rls_u1`)
		mustExec(t, `CREATE ROLE rls_u2`)
		mustExec(t, `CREATE ROLE rls_u3`)
		mustExec(t, `CREATE TABLE rls_dep (k int)`)
		mustExec(t, `CREATE TABLE rls_tbl (id int, owner_name text)`)
		mustExec(t, `INSERT INTO rls_tbl VALUES (1, 'rls_u1'), (2, 'rls_u2')`)
		mustExec(t, `GRANT SELECT ON rls_tbl TO rls_u1, rls_u2`)
		mustExec(t, `ALTER TABLE rls_tbl ENABLE ROW LEVEL SECURITY`)
		mustExec(t, `CREATE POLICY p_dep ON rls_tbl FOR SELECT USING (owner_name = current_user AND EXISTS (SELECT 1 FROM rls_dep))`)
		// Policy expression dependency blocks DROP TABLE rls_dep.
		mustFailState(t, `DROP TABLE rls_dep`, "2BP01")
		mustExec(t, `DROP POLICY p_dep ON rls_tbl`)
		mustExec(t, `CREATE POLICY p_own ON rls_tbl FOR SELECT USING (owner_name = current_user)`)

		// SET SESSION AUTHORIZATION switches user and enforces RLS + row_security=off + PG 18 COPY TO RLS.
		mustExec(t, `SET SESSION AUTHORIZATION rls_u1`)
		res := mustExec(t, `SELECT id FROM rls_tbl`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 1 {
			t.Fatalf("rls_u1 rows = %+v, want [1]", res.Rows)
		}
		mustExec(t, `SET row_security = off`)
		mustFailState(t, `SELECT id FROM rls_tbl`, "42501")
		var copyBuf bytes.Buffer
		_, copyErr := execCopy(`COPY rls_tbl TO STDOUT`, &qcopy.Streams{Writer: &copyBuf})
		var sqlErr *model.Error
		if !errors.As(copyErr, &sqlErr) || sqlErr.Code != "42501" {
			t.Fatalf("COPY TO under RLS with row_security=off err = %v, want 42501", copyErr)
		}
		mustExec(t, `SET row_security = on`)
		copyBuf.Reset()
		if _, err := execCopy(`COPY rls_tbl TO STDOUT`, &qcopy.Streams{Writer: &copyBuf}); err != nil {
			t.Fatalf("COPY TO under RLS with row_security=on failed: %v", err)
		}
		if strings.TrimSpace(copyBuf.String()) != "1\trls_u1" {
			t.Fatalf("COPY TO under RLS output = %q, want %q", copyBuf.String(), "1\trls_u1")
		}
		// Switch directly to another role (authenticated user is superuser) and reset.
		mustExec(t, `SET SESSION AUTHORIZATION rls_u2`)
		res = mustExec(t, `SELECT id FROM rls_tbl`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 2 {
			t.Fatalf("rls_u2 rows = %+v, want [2]", res.Rows)
		}
		mustExec(t, `RESET SESSION AUTHORIZATION`)

		// Predefined role pg_read_all_data + WITH ADMIN OPTION delegation.
		mustExec(t, `CREATE TABLE priv_secret (v int)`)
		mustExec(t, `INSERT INTO priv_secret VALUES (99)`)
		mustExec(t, `GRANT pg_read_all_data TO rls_u1`)
		mustExec(t, `GRANT rls_u2 TO rls_u1 WITH ADMIN OPTION`)
		mustExec(t, `SET SESSION AUTHORIZATION rls_u1`)
		res = mustExec(t, `SELECT v FROM priv_secret`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 99 {
			t.Fatalf("pg_read_all_data select = %+v, want [99]", res.Rows)
		}
		// Non-superuser with ADMIN OPTION can grant rls_u2 to rls_u3.
		mustExec(t, `GRANT rls_u2 TO rls_u3`)
		mustExec(t, `RESET SESSION AUTHORIZATION`)
		// Revoking rls_u2 from rls_u1 RESTRICT fails due to downstream grant to rls_u3.
		mustFailState(t, `REVOKE rls_u2 FROM rls_u1 RESTRICT`, "2BP01")
		mustExec(t, `REVOKE rls_u2 FROM rls_u1 CASCADE`)
	})
}

func TestBatch3TypesParsingOperatorsTailIssueFixes(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	scope, err := db.newSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := scope.close(); err != nil {
			t.Error(err)
		}
	}()

	mustExec := func(t *testing.T, sql string) outcome {
		t.Helper()
		out, err := db.execIn(ctx, scope, sql, 10000)
		if err != nil {
			t.Fatalf("exec %q failed: %v", sql, err)
		}
		return out
	}
	execRaw := func(sql string) (outcome, error) {
		return db.execIn(ctx, scope, sql, 10000)
	}
	mustFailState := func(t *testing.T, sql, wantCode string) {
		t.Helper()
		_, err := db.execIn(ctx, scope, sql, 10000)
		if err == nil {
			t.Fatalf("exec %q succeeded, want SQLSTATE %s", sql, wantCode)
		}
		var diagnostic *model.Error
		if !errors.As(err, &diagnostic) || diagnostic.Code != wantCode {
			t.Fatalf("exec %q error = %v, want SQLSTATE %s", sql, err, wantCode)
		}
	}

	// Issue #33: typmod domains, coalesce domain unwrapping, composite/array domain checks,
	// ALTER DOMAIN ADD NOT NULL, ALTER TYPE -> domain cascade, to_number RN fixes.
	t.Run("Issue33_DomainsCompositesAndRoman", func(t *testing.T) {
		mustExec(t, `CREATE DOMAIN d_vc5 AS varchar(5)`)
		res := mustExec(t, `SELECT 'hello'::d_vc5::text`)
		if len(res.Rows) != 1 || res.Rows[0][0].StrVal != "hello" {
			t.Fatalf("d_vc5 = %+v", res.Rows)
		}
		mustFailState(t, `SELECT 'toolong'::d_vc5`, "22001")

		mustExec(t, `CREATE DOMAIN d_int4 AS int4`)
		res = mustExec(t, `SELECT coalesce(4::d_int4, 7)`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 4 {
			t.Fatalf("coalesce domain = %+v", res.Rows)
		}
		mustExec(t, `ALTER DOMAIN d_int4 ADD CONSTRAINT d_int4_nn NOT NULL`)
		mustFailState(t, `SELECT NULL::d_int4`, "23502")

		mustExec(t, `CREATE DOMAIN d_ord AS int[] CHECK (VALUE[1] < VALUE[2])`)
		mustFailState(t, `SELECT ARRAY[2, 1]::d_ord`, "23514")
		mustExec(t, `SELECT ARRAY[1, 2]::d_ord`)

		mustExec(t, `CREATE TYPE comp33 AS (r float8, i float8)`)
		mustExec(t, `CREATE DOMAIN dcomp33 AS comp33`)
		mustExec(t, `ALTER DOMAIN dcomp33 ADD CONSTRAINT c1 CHECK ((VALUE).r > 0)`)
		mustFailState(t, `SELECT ROW(0, 1)::dcomp33`, "23514")
		mustExec(t, `SELECT ROW(1, 2)::dcomp33`)
		if _, err := execRaw(`ALTER TYPE comp33 ALTER ATTRIBUTE r TYPE varchar`); err == nil {
			t.Fatalf("expected ALTER ATTRIBUTE r TYPE varchar to fail against domain check")
		} else {
			var diagnostic *model.Error
			if !errors.As(err, &diagnostic) {
				t.Fatalf("ALTER ATTRIBUTE r TYPE varchar error = %v, want SQL error", err)
			}
		}
		mustExec(t, `ALTER TYPE comp33 ALTER ATTRIBUTE r TYPE bigint`)
		mustFailState(t, `SELECT ROW(0::bigint, 1)::dcomp33`, "23514")
		mustExec(t, `SELECT ROW(1::bigint, 2)::dcomp33`)
		if _, err := execRaw(`ALTER TYPE comp33 DROP ATTRIBUTE r`); err == nil {
			t.Fatalf("expected DROP ATTRIBUTE r to fail against domain check")
		} else {
			var diagnostic *model.Error
			if !errors.As(err, &diagnostic) {
				t.Fatalf("DROP ATTRIBUTE r error = %v, want SQL error", err)
			}
		}
		mustExec(t, `ALTER TYPE comp33 DROP ATTRIBUTE i`)
		mustFailState(t, `SELECT ROW(0::bigint)::dcomp33`, "23514")
		mustExec(t, `SELECT ROW(1::bigint)::dcomp33`)

		res = mustExec(t, `SELECT to_number('  XIV', '  RN')::int, to_number('M CC', 'RN')::int`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 14 || res.Rows[0][1].IntVal != 1000 {
			t.Fatalf("to_number RN = %+v", res.Rows)
		}
		mustFailState(t, `SELECT to_number('CM', 'RNRN')`, "22023")
	})

	// Issue #36: ISO compact datetime T + negative TZ, to_timestamp TZ/FF/separators, large scientific numeric.
	t.Run("Issue36_DatetimePictureAndNumeric", func(t *testing.T) {
		mustExec(t, `SELECT timestamp with time zone '20011227T040506-08'`)
		mustExec(t, `SELECT timestamp with time zone 'J2452271T040506-08'`)

		mustExec(t, `SELECT to_timestamp('2011-12-18 11:38 -05', 'YYYY-MM-DD HH12:MI TZ')`)
		mustExec(t, `SELECT to_timestamp('2011-12-18 11:38 +01:30', 'YYYY-MM-DD HH12:MI TZ')`)
		mustExec(t, `SELECT to_timestamp('2011-12-18 11:38ESTFOO24', 'YYYY-MM-DD HH12:MITZFOOSS')`)
		mustExec(t, `SELECT to_timestamp('2011-12-18 11:38-05FOO24', 'YYYY-MM-DD HH12:MITZFOOSS')`)
		mustFailState(t, `SELECT to_timestamp('2011-12-18 11:38 JUNK', 'YYYY-MM-DD HH12:MI TZ')`, "22007")
		mustExec(t, `SELECT to_timestamp('2018-11-02 12:34:56', 'YYYY-MM-DD HH24:MI:SS.FF3')`)
		mustExec(t, `SELECT to_timestamp('2018-11-02 12:34:56.12', 'YYYY-MM-DD HH24:MI:SS.FF1')`)
		mustExec(t, `SELECT to_timestamp('2000 + JUN', 'YYYY MON')`)
		mustExec(t, `SELECT to_timestamp('2000 ++ JUN', 'YYYY  MON')`)
		mustFailState(t, `SELECT to_timestamp('2000 + + JUN', 'YYYY  MON')`, "22007")
		mustExec(t, `SELECT to_timestamp('2000 + + JUN', 'YYYY   MON')`)
		mustExec(t, `SELECT to_timestamp('2000 -10', 'YYYY TZH')`)

		res := mustExec(t, `SELECT round(4.4e131071, -131071) = 4e131071, trunc(9.9e131071, -131071) = 9e131071`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal == 0 || res.Rows[0][1].IntVal == 0 {
			t.Fatalf("large scientific round/trunc = %+v", res.Rows)
		}
		mustFailState(t, `SELECT round(5.5e131071, -131072)`, "22003")
	})

	// Issue #37: builtin-backed user operators, ALTER OPERATOR, RETURNS record star expansion,
	// overload tie-breaking, and binary-coercible casts.
	t.Run("Issue37_OperatorsOverloadsAndCasts", func(t *testing.T) {
		mustExec(t, `CREATE OPERATOR ===# (LEFTARG = int4, RIGHTARG = int4, PROCEDURE = int4eq)`)
		mustExec(t, `CREATE OPERATOR !==# (LEFTARG = int4, RIGHTARG = int4, PROCEDURE = int4ne)`)
		res := mustExec(t, `SELECT 5 ===# 5, 5 !==# 6`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal == 0 || res.Rows[0][1].IntVal == 0 {
			t.Fatalf("builtin-backed user operator = %+v", res.Rows)
		}
		mustExec(t, `ALTER OPERATOR ===# (int4, int4) SET (MERGES)`)
		mustExec(t, `ALTER OPERATOR ===# (int4, int4) SET (HASHES)`)
		mustExec(t, `ALTER OPERATOR ===# (int4, int4) SET (COMMUTATOR = ===#)`)
		mustExec(t, `ALTER OPERATOR ===# (int4, int4) SET (NEGATOR = !==#)`)
		mustFailState(t, `ALTER OPERATOR ===# (int4, int4) SET (NEGATOR = ===#)`, "42P13")

		mustExec(t, `CREATE FUNCTION dfunc37(a int, b int, OUT x int, OUT y int) RETURNS record LANGUAGE sql AS $$ SELECT a + b, a - b $$`)
		res = mustExec(t, `SELECT (dfunc37(10, 3)).*`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 13 || res.Rows[0][1].IntVal != 7 {
			t.Fatalf("(dfunc37).* = %+v", res.Rows)
		}

		mustExec(t, `CREATE FUNCTION ovl37(text) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$`)
		mustExec(t, `CREATE FUNCTION ovl37(int) RETURNS int LANGUAGE sql AS $$ SELECT 2 $$`)
		res = mustExec(t, `SELECT ovl37('abc'), ovl37(42)`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 1 || res.Rows[0][1].IntVal != 2 {
			t.Fatalf("overload resolution = %+v", res.Rows)
		}
	})

	// Issue #39: JSON_ARRAYAGG, JSON_ARRAY(SELECT ...), JSON_OBJECTAGG, NULL arg, non-scalar keys.
	t.Run("Issue39_SQLJSONAggregatesAndKeys", func(t *testing.T) {
		mustExec(t, `CREATE TABLE j39 (k text, v int)`)
		mustExec(t, `INSERT INTO j39 VALUES ('a', 1), ('b', 2)`)
		res := mustExec(t, `SELECT JSON_ARRAYAGG(v ORDER BY v)::text, JSON_OBJECTAGG(k VALUE v)::text FROM j39`)
		if len(res.Rows) != 1 || res.Rows[0][0].StrVal != "[1, 2]" {
			t.Fatalf("JSON_ARRAYAGG/JSON_OBJECTAGG = %+v", res.Rows)
		}
		res = mustExec(t, `SELECT JSON_ARRAYAGG(NULL)::text, JSON_ARRAYAGG(NULL NULL ON NULL)::text`)
		if len(res.Rows) != 1 || res.Rows[0][0].StrVal != "[]" || res.Rows[0][1].StrVal != "[null]" {
			t.Fatalf("JSON_ARRAYAGG(NULL) = %+v", res.Rows)
		}
		res = mustExec(t, `SELECT JSON_ARRAY(SELECT v FROM j39 ORDER BY v)::text`)
		if len(res.Rows) != 1 || res.Rows[0][0].StrVal != "[1, 2]" {
			t.Fatalf("JSON_ARRAY(SELECT ...) = %+v", res.Rows)
		}
		mustFailState(t, `SELECT JSON_OBJECT(json '[1]': 123)`, "22023")
		mustFailState(t, `SELECT JSON_OBJECT(ARRAY[1,2,3]: 'aaa')`, "22023")
	})

	// Issue #40: ANALYZE owner/pg_catalog warn+skip, BUFFER_USAGE_LIMIT 0, transactional TABLESAMPLE, 2202G, 42809.
	t.Run("Issue40_AnalyzeAndTablesample", func(t *testing.T) {
		t.Cleanup(func() { _, _ = execRaw("ROLLBACK") })
		mustExec(t, `CREATE TABLE ts40 (id int primary key, v text)`)
		mustExec(t, `INSERT INTO ts40 VALUES (1, 'a'), (2, 'b'), (3, 'c')`)
		mustExec(t, `ANALYZE (BUFFER_USAGE_LIMIT 0) ts40`)
		mustExec(t, `ANALYZE pg_class`)

		mustExec(t, `CREATE ROLE nonowner40 LOGIN`)
		mustExec(t, `SET SESSION AUTHORIZATION nonowner40`)
		mustFailState(t, `ANALYZE ts40`, "42501")
		mustExec(t, `ANALYZE`)
		mustExec(t, `RESET SESSION AUTHORIZATION`)

		mustExec(t, `BEGIN`)
		res := mustExec(t, `SELECT count(*) FROM ts40 TABLESAMPLE BERNOULLI (100)`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 3 {
			t.Fatalf("transactional TABLESAMPLE BERNOULLI = %+v", res.Rows)
		}
		res = mustExec(t, `SELECT count(*) FROM ts40 TABLESAMPLE SYSTEM (100) REPEATABLE (1)`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 3 {
			t.Fatalf("transactional TABLESAMPLE SYSTEM = %+v", res.Rows)
		}
		mustExec(t, `COMMIT`)

		mustFailState(t, `SELECT * FROM ts40 TABLESAMPLE BERNOULLI (50) REPEATABLE (NULL)`, "2202G")
		mustExec(t, `CREATE VIEW v40 AS SELECT * FROM ts40`)
		mustFailState(t, `SELECT * FROM v40 TABLESAMPLE BERNOULLI (50)`, "42809")
		mustFailState(t, `WITH c AS (SELECT * FROM ts40) SELECT * FROM c TABLESAMPLE BERNOULLI (50)`, "42809")
	})

	// Issue #42: pg_indexes opclass 55000, partition identity, ADD IDENTITY nullable check,
	// GENERATED/MultiAssignRef DEFAULT, and WHERE CURRENT OF.
	t.Run("Issue42_OpclassIdentityGeneratedAndCurrentOf", func(t *testing.T) {
		t.Cleanup(func() { _, _ = execRaw("ROLLBACK") })
		mustExec(t, `CREATE TABLE idx42 (id int primary key, a int unique, b text)`)
		mustExec(t, `CREATE INDEX idx42_b ON idx42 (b)`)
		res := mustExec(t, `SELECT count(*) FROM pg_indexes WHERE tablename = 'idx42'`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 3 {
			t.Fatalf("pg_indexes count = %+v, want 3", res.Rows)
		}

		mustExec(t, `CREATE TABLE idp42 (id int GENERATED ALWAYS AS IDENTITY, v text) PARTITION BY RANGE (id)`)
		mustExec(t, `CREATE TABLE idp42_1 PARTITION OF idp42 FOR VALUES FROM (1) TO (100)`)
		mustExec(t, `INSERT INTO idp42_1 (v) VALUES ('one')`)
		res = mustExec(t, `SELECT id, v FROM idp42`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 1 || res.Rows[0][1].StrVal != "one" {
			t.Fatalf("partition identity insert = %+v", res.Rows)
		}

		mustExec(t, `CREATE TABLE null_id42 (a int)`)
		mustFailState(t, `ALTER TABLE null_id42 ALTER COLUMN a ADD GENERATED ALWAYS AS IDENTITY`, "55000")

		mustExec(t, `CREATE TABLE gen42 (a int primary key, b int GENERATED ALWAYS AS (a * 2) STORED)`)
		mustExec(t, `INSERT INTO gen42 VALUES (1, DEFAULT)`)
		mustExec(t, `UPDATE gen42 SET (a, b) = (5, DEFAULT) WHERE a = 1`)
		res = mustExec(t, `SELECT a, b FROM gen42`)
		if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 5 || res.Rows[0][1].IntVal != 10 {
			t.Fatalf("MultiAssignRef DEFAULT generated = %+v", res.Rows)
		}

		mustExec(t, `CREATE TABLE cur42 (id int primary key, val text)`)
		mustExec(t, `INSERT INTO cur42 VALUES (1, 'a'), (2, 'b'), (3, 'c')`)
		mustExec(t, `BEGIN`)
		mustExec(t, `DECLARE c42 CURSOR FOR SELECT id, val FROM cur42 ORDER BY id`)
		mustFailState(t, `UPDATE cur42 SET val = 'bad' WHERE CURRENT OF c42`, "55000")
		mustExec(t, `ROLLBACK`)

		mustExec(t, `BEGIN`)
		mustExec(t, `DECLARE c42 CURSOR FOR SELECT id, val FROM cur42 ORDER BY id`)
		mustExec(t, `FETCH 1 FROM c42`)
		mustExec(t, `UPDATE cur42 SET val = 'updated' WHERE CURRENT OF c42`)
		mustExec(t, `FETCH 1 FROM c42`)
		mustExec(t, `DELETE FROM cur42 WHERE CURRENT OF c42`)
		mustExec(t, `CLOSE c42`)
		mustExec(t, `COMMIT`)

		res = mustExec(t, `SELECT id, val FROM cur42 ORDER BY id`)
		if len(res.Rows) != 2 || res.Rows[0][0].IntVal != 1 || res.Rows[0][1].StrVal != "updated" || res.Rows[1][0].IntVal != 3 {
			t.Fatalf("after WHERE CURRENT OF = %+v", res.Rows)
		}
	})

	// Issue #14: CREATE COLLATION default libc, to_regnamespace/to_regrole, partitioned MERGE.
	t.Run("Issue14_CollationRegnamespaceAndInheritedMerge", func(t *testing.T) {
		mustFailState(t, `CREATE COLLATION c14_libc (locale = 'C')`, "0A000")

		res := mustExec(t, `SELECT to_regnamespace('foo.bar'), to_regrole('foo.bar')`)
		if len(res.Rows) != 1 || !res.Rows[0][0].IsNull || !res.Rows[0][1].IsNull {
			t.Fatalf("to_regnamespace/to_regrole foo.bar = %+v, want NULLs", res.Rows)
		}

		mustExec(t, `CREATE TABLE mp14 (id int primary key, v text) PARTITION BY RANGE (id)`)
		mustExec(t, `CREATE TABLE mp14_1 PARTITION OF mp14 FOR VALUES FROM (1) TO (10)`)
		mustExec(t, `INSERT INTO mp14 VALUES (1, 'old')`)
		mustExec(t, `MERGE INTO mp14 t USING (VALUES (1, 'new'), (2, 'ins')) AS s(id, v) ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)`)
		res = mustExec(t, `SELECT id, v FROM mp14 ORDER BY id`)
		if len(res.Rows) != 2 || res.Rows[0][1].StrVal != "new" || res.Rows[1][1].StrVal != "ins" {
			t.Fatalf("partitioned MERGE = %+v", res.Rows)
		}
	})

	// CI regression leak fixes: metadata-only ADD COLUMN CHECK, single-partition view WCO,
	// multi-table self-join cursor FOR SHARE OF <alias> + WHERE CURRENT OF.
	t.Run("CIFix_AddColumnCheckPartitionViewAndCursorLock", func(t *testing.T) {
		t.Cleanup(func() { _, _ = execRaw("ROLLBACK") })

		// 1. Metadata-only nullable ADD COLUMN with inline CHECK must preserve TableVersion.
		mustExec(t, `CREATE TABLE ci_addchk (id int)`)
		mustExec(t, `ALTER TABLE ci_addchk ADD COLUMN a1 int CHECK (a1 > 0)`)
		mustExec(t, `INSERT INTO ci_addchk VALUES (1, 10)`)
		mustFailState(t, `INSERT INTO ci_addchk VALUES (2, -1)`, "23514")

		// 2. Single-partition partitioned table view with WITH CHECK OPTION.
		mustExec(t, `CREATE TABLE ci_pt (a int, b int) PARTITION BY RANGE (a)`)
		mustExec(t, `CREATE TABLE ci_pt1 PARTITION OF ci_pt FOR VALUES FROM (0) TO (10)`)
		mustExec(t, `CREATE VIEW ci_ptv_wco AS SELECT * FROM ci_pt WHERE a = 0 WITH CHECK OPTION`)
		mustExec(t, `INSERT INTO ci_ptv_wco VALUES (0, 2)`)
		mustFailState(t, `INSERT INTO ci_ptv_wco VALUES (1, 2)`, "44000")

		// 3. Self-join cursor updatable when FOR SHARE OF names a single alias.
		mustExec(t, `CREATE TABLE ci_uctest (f1 int, f2 text)`)
		mustExec(t, `INSERT INTO ci_uctest VALUES (1, 'one'), (6, 'six')`)
		mustExec(t, `BEGIN`)
		mustExec(t, `DECLARE ci_c1 CURSOR FOR SELECT * FROM ci_uctest a, ci_uctest b WHERE a.f1 = b.f1 + 5 FOR UPDATE`)
		mustExec(t, `FETCH 1 FROM ci_c1`)
		mustFailState(t, `UPDATE ci_uctest SET f1 = f1 + 10 WHERE CURRENT OF ci_c1`, "0A000")
		mustExec(t, `ROLLBACK`)

		mustExec(t, `BEGIN`)
		mustExec(t, `DECLARE ci_c2 CURSOR FOR SELECT * FROM ci_uctest a, ci_uctest b WHERE a.f1 = b.f1 + 5 FOR SHARE OF a`)
		mustExec(t, `FETCH 1 FROM ci_c2`)
		mustExec(t, `UPDATE ci_uctest SET f1 = f1 + 10 WHERE CURRENT OF ci_c2`)
		mustExec(t, `COMMIT`)
		res := mustExec(t, `SELECT f1 FROM ci_uctest ORDER BY f1`)
		if len(res.Rows) != 2 || res.Rows[0][0].IntVal != 1 || res.Rows[1][0].IntVal != 16 {
			t.Fatalf("after FOR SHARE OF a WHERE CURRENT OF = %+v, want [1, 16]", res.Rows)
		}

		// 4. FOR SHARE OF b updates the second alias (b), not the first (a).
		mustExec(t, `BEGIN`)
		mustExec(t, `DECLARE ci_c3 CURSOR FOR SELECT * FROM ci_uctest a, ci_uctest b WHERE a.f1 = b.f1 + 15 FOR SHARE OF b`)
		mustExec(t, `FETCH 1 FROM ci_c3`)
		mustExec(t, `UPDATE ci_uctest SET f1 = f1 + 100 WHERE CURRENT OF ci_c3`)
		mustExec(t, `COMMIT`)
		res = mustExec(t, `SELECT f1 FROM ci_uctest ORDER BY f1`)
		if len(res.Rows) != 2 || res.Rows[0][0].IntVal != 16 || res.Rows[1][0].IntVal != 101 {
			t.Fatalf("after FOR SHARE OF b WHERE CURRENT OF = %+v, want [16, 101]", res.Rows)
		}
	})
}
