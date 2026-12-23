package ceriumsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"gosuda.org/ceriumsql/internal/columnar"
	"gosuda.org/ceriumsql/internal/dataplane/storage"
	"gosuda.org/ceriumsql/internal/dataplane/txn"
	"gosuda.org/ceriumsql/internal/model"
	"gosuda.org/ceriumsql/internal/query/catalogrel"
)

type noRoleCatalogSettings struct{}

func (noRoleCatalogSettings) CatalogSettings(context.Context) ([]catalogrel.Setting, error) {
	return nil, nil
}

type roleCatalogSettings struct{ role string }

func (roleCatalogSettings) CatalogSettings(context.Context) ([]catalogrel.Setting, error) {
	return nil, nil
}

func (s roleCatalogSettings) CurrentRole() string { return s.role }

func openCatalogReadView(t *testing.T, ctx context.Context, db *Catalog) (txn.ReadView, func()) {
	t.Helper()
	tx, err := db.manager.Begin(ctx, txn.TransactionOptions{Mode: txn.ReadOnly})
	if err != nil {
		t.Fatalf("Begin read-only txn: %v", err)
	}
	full := []storage.KeySpan{{Lower: storage.KeyBound{Unbounded: true}, Upper: storage.KeyBound{Unbounded: true}}}
	var deps []txn.ReadDependency
	for _, layout := range db.catalog.Layouts() {
		deps = append(deps, txn.ReadDependency{Target: layout.Target, KeyLayout: db.catalog.KeyLayout(), Spans: full})
	}
	for _, aux := range db.source.AuxiliaryScanStores() {
		deps = append(deps, txn.ReadDependency{Target: aux.Target, KeyLayout: aux.KeyLayout, Spans: full})
	}
	view, err := tx.ReadView(ctx, deps)
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("ReadView: %v", err)
	}
	return view, func() {
		_ = view.Close()
		_ = tx.Rollback(ctx)
	}
}

func TestPhase6SessionCatalogCursorStatsSecurity(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{
		Directory:   testDirectory(t),
		Clock:       newTestClock(),
		Maintenance: MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	mustExec := func(query string) outcome {
		t.Helper()
		out, err := db.exec(ctx, query, 0)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", query, err)
		}
		return out
	}

	fetchCursorRows := func(cursorName, selectSQL string) outcome {
		t.Helper()
		mustExec(`BEGIN`)
		mustExec(`DECLARE ` + cursorName + ` CURSOR FOR ` + selectSQL)
		out := mustExec(`FETCH ALL FROM ` + cursorName)
		mustExec(`COMMIT`)
		return out
	}

	mustExec(`CREATE ROLE mallory`)
	mustExec(`CREATE TABLE secret_tbl (id int PRIMARY KEY, secret text)`)
	mustExec(`INSERT INTO secret_tbl VALUES (1, 'top-secret-a'), (2, 'top-secret-b'), (3, 'top-secret-a')`)
	mustExec(`CREATE STATISTICS secret_ext_st (ndistinct, dependencies, mcv) ON id, secret FROM secret_tbl`)
	mustExec(`ANALYZE secret_tbl`)

	// Superuser sees rows via DECLARE CURSOR on pg_stats, pg_statistic, and pg_statistic_ext_data.
	if out := fetchCursorRows("su_stats", `SELECT * FROM pg_stats WHERE tablename = 'secret_tbl'`); len(out.Rows) == 0 {
		t.Fatalf("superuser cursor on pg_stats returned 0 rows, want > 0")
	}
	if out := fetchCursorRows("su_stat", `SELECT * FROM pg_statistic`); len(out.Rows) == 0 {
		t.Fatalf("superuser cursor on pg_statistic returned 0 rows, want > 0")
	}
	if out := fetchCursorRows("su_ext", `SELECT * FROM pg_statistic_ext_data`); len(out.Rows) == 0 {
		t.Fatalf("superuser cursor on pg_statistic_ext_data returned 0 rows, want > 0")
	}

	// Unprivileged role mallory sees 0 rows via DECLARE CURSOR (matching direct SELECT).
	mustExec(`SET ROLE mallory`)
	if out := fetchCursorRows("m_stats", `SELECT * FROM pg_stats WHERE tablename = 'secret_tbl'`); len(out.Rows) != 0 {
		t.Fatalf("mallory cursor on pg_stats returned %d rows, want 0", len(out.Rows))
	}
	if out := fetchCursorRows("m_stat", `SELECT * FROM pg_statistic`); len(out.Rows) != 0 {
		t.Fatalf("mallory cursor on pg_statistic returned %d rows, want 0", len(out.Rows))
	}
	if out := fetchCursorRows("m_ext", `SELECT * FROM pg_statistic_ext_data`); len(out.Rows) != 0 {
		t.Fatalf("mallory cursor on pg_statistic_ext_data returned %d rows, want 0", len(out.Rows))
	}

	// Grant SELECT on secret_tbl: pg_stats cursor sees rows, pg_statistic / pg_statistic_ext_data still return 0.
	mustExec(`RESET ROLE`)
	mustExec(`GRANT SELECT ON secret_tbl TO mallory`)
	mustExec(`ANALYZE secret_tbl`)
	mustExec(`SET ROLE mallory`)
	if out := fetchCursorRows("m_stats_granted", `SELECT * FROM pg_stats WHERE tablename = 'secret_tbl'`); len(out.Rows) == 0 {
		t.Fatalf("mallory cursor on pg_stats after GRANT SELECT returned 0 rows, want > 0")
	}
	if out := fetchCursorRows("m_stat_granted", `SELECT * FROM pg_statistic`); len(out.Rows) != 0 {
		t.Fatalf("mallory cursor on pg_statistic after GRANT SELECT returned %d rows, want 0", len(out.Rows))
	}
	if out := fetchCursorRows("m_ext_granted", `SELECT * FROM pg_statistic_ext_data`); len(out.Rows) != 0 {
		t.Fatalf("mallory cursor on pg_statistic_ext_data after GRANT SELECT returned %d rows, want 0", len(out.Rows))
	}

	// Fail-closed check: non-nil catalogrel.Settings lacking RoleProvider must return 0 rows for statistics catalogs.
	mustExec(`RESET ROLE`)
	view, cleanup := openCatalogReadView(t, ctx, db)
	defer cleanup()
	scanner, err := catalogrel.AttachSettings(db.source, noRoleCatalogSettings{})
	if err != nil {
		t.Fatalf("AttachSettings: %v", err)
	}
	scanner, err = catalogrel.AttachView(scanner, view)
	if err != nil {
		t.Fatalf("AttachView: %v", err)
	}
	for _, relID := range []catalogrel.RelationID{catalogrel.IDPgStats, catalogrel.IDPgStatistic, catalogrel.IDPgStatisticExtData} {
		cur, err := scanner.OpenCatalog(ctx, catalogrel.ScanRequest{Relation: relID, BatchRows: 64, BatchBytes: 1 << 20})
		if err != nil {
			t.Fatalf("OpenCatalog(%d): %v", relID, err)
		}
		var batch columnar.Batch
		batch.MaxRows = 64
		totalRows := 0
		for {
			err := cur.Next(ctx, &batch)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = cur.Close()
				t.Fatalf("Next(%d): %v", relID, err)
			}
			totalRows += batch.Rows()
		}
		_ = cur.Close()
		if totalRows != 0 {
			t.Fatalf("fail-closed check: relation %d returned %d rows for Settings lacking RoleProvider, want 0", relID, totalRows)
		}
	}
}

func TestPhase6SessionCatalogSequencePrivilegeMasking(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{
		Directory:   testDirectory(t),
		Clock:       newTestClock(),
		Maintenance: MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	mustExec := func(query string) outcome {
		t.Helper()
		out, err := db.exec(ctx, query, 0)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", query, err)
		}
		return out
	}

	mustExec(`CREATE ROLE mallory`)
	mustExec(`CREATE ROLE usage_user`)
	mustExec(`CREATE ROLE select_user`)
	mustExec(`CREATE ROLE seq_owner`)
	mustExec(`GRANT CREATE ON SCHEMA public TO seq_owner`)

	mustExec(`CREATE SEQUENCE public.secret_seq`)
	mustExec(`SELECT nextval('public.secret_seq')`)
	mustExec(`SELECT nextval('public.secret_seq')`)

	mustExec(`SET ROLE seq_owner`)
	mustExec(`CREATE SEQUENCE public.owned_seq`)
	mustExec(`SELECT nextval('public.owned_seq')`)
	mustExec(`RESET ROLE`)

	secretSeqOID := model.OID(mustExec(`SELECT oid FROM pg_class WHERE relname = 'secret_seq'`).Rows[0][0].IntVal)
	ownedSeqOID := model.OID(mustExec(`SELECT oid FROM pg_class WHERE relname = 'owned_seq'`).Rows[0][0].IntVal)

	callSequenceData := func(settings catalogrel.Settings, oid model.OID) (model.Value, error) {
		t.Helper()
		view, cleanup := openCatalogReadView(t, ctx, db)
		defer cleanup()
		var scanner catalogrel.Scanner = db.source
		if settings != nil {
			var err error
			scanner, err = catalogrel.AttachSettings(scanner, settings)
			if err != nil {
				t.Fatalf("AttachSettings: %v", err)
			}
		}
		scanner, err := catalogrel.AttachView(scanner, view)
		if err != nil {
			t.Fatalf("AttachView: %v", err)
		}
		src := scanner.(*catalogrel.Source)
		return src.SequenceData(ctx, oid)
	}

	// Superuser sees last_value in pg_sequences and succeeds on pg_get_sequence_data(oid).
	out := mustExec(`SELECT last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'secret_seq'`)
	if len(out.Rows) != 1 || out.Rows[0][0].IsNull || out.Rows[0][0].IntVal != 2 {
		t.Fatalf("superuser pg_sequences.last_value = %+v, want 2", out.Rows)
	}
	val, err := callSequenceData(roleCatalogSettings{role: ""}, secretSeqOID)
	if err != nil || len(val.ArrayVal) != 2 || val.ArrayVal[0].IntVal != 2 || val.ArrayVal[1].IntVal == 0 {
		t.Fatalf("superuser SequenceData(secret_seq) = (%+v, %v), want ((2, true), nil)", val, err)
	}

	// Unprivileged mallory: pg_sequences.last_value is NULL and pg_get_sequence_data(oid) returns 42501.
	mustExec(`SET ROLE mallory`)
	out = mustExec(`SELECT last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'secret_seq'`)
	if len(out.Rows) != 1 || !out.Rows[0][0].IsNull {
		t.Fatalf("mallory pg_sequences.last_value = %+v, want NULL", out.Rows)
	}
	if _, err := callSequenceData(roleCatalogSettings{role: "mallory"}, secretSeqOID); err == nil || SQLState(err) != "42501" {
		t.Fatalf("mallory SequenceData(secret_seq): err=%v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}

	// Fail-closed: Settings lacking RoleProvider is denied 42501 on SequenceData.
	if _, err := callSequenceData(noRoleCatalogSettings{}, secretSeqOID); err == nil || SQLState(err) != "42501" {
		t.Fatalf("noRoleCatalogSettings SequenceData(secret_seq): err=%v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}

	// Also verify DECLARE CURSOR does not bypass sequence masking.
	mustExec(`BEGIN`)
	mustExec(`DECLARE seq_cur CURSOR FOR SELECT last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'secret_seq'`)
	out = mustExec(`FETCH ALL FROM seq_cur`)
	mustExec(`COMMIT`)
	if len(out.Rows) != 1 || !out.Rows[0][0].IsNull {
		t.Fatalf("mallory cursor pg_sequences.last_value = %+v, want NULL", out.Rows)
	}

	// GRANT USAGE makes pg_sequences.last_value visible, while pg_get_sequence_data still requires SELECT (42501).
	mustExec(`RESET ROLE`)
	mustExec(`GRANT USAGE ON SEQUENCE public.secret_seq TO usage_user`)
	mustExec(`SET ROLE usage_user`)
	out = mustExec(`SELECT last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'secret_seq'`)
	if len(out.Rows) != 1 || out.Rows[0][0].IsNull || out.Rows[0][0].IntVal != 2 {
		t.Fatalf("usage_user pg_sequences.last_value = %+v, want 2", out.Rows)
	}
	if _, err := callSequenceData(roleCatalogSettings{role: "usage_user"}, secretSeqOID); err == nil || SQLState(err) != "42501" {
		t.Fatalf("usage_user SequenceData(secret_seq): err=%v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}

	// GRANT SELECT makes both pg_sequences.last_value and pg_get_sequence_data(oid) succeed.
	mustExec(`RESET ROLE`)
	mustExec(`GRANT SELECT ON SEQUENCE public.secret_seq TO select_user`)
	mustExec(`SET ROLE select_user`)
	out = mustExec(`SELECT last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'secret_seq'`)
	if len(out.Rows) != 1 || out.Rows[0][0].IsNull || out.Rows[0][0].IntVal != 2 {
		t.Fatalf("select_user pg_sequences.last_value = %+v, want 2", out.Rows)
	}
	val, err = callSequenceData(roleCatalogSettings{role: "select_user"}, secretSeqOID)
	if err != nil || len(val.ArrayVal) != 2 || val.ArrayVal[0].IntVal != 2 || val.ArrayVal[1].IntVal == 0 {
		t.Fatalf("select_user SequenceData(secret_seq) = (%+v, %v), want ((2, true), nil)", val, err)
	}

	// Owner sees own sequence data, but not secret_seq.
	mustExec(`RESET ROLE`)
	mustExec(`SET ROLE seq_owner`)
	out = mustExec(`SELECT last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'owned_seq'`)
	if len(out.Rows) != 1 || out.Rows[0][0].IsNull || out.Rows[0][0].IntVal != 1 {
		t.Fatalf("seq_owner owned_seq last_value = %+v, want 1", out.Rows)
	}
	val, err = callSequenceData(roleCatalogSettings{role: "seq_owner"}, ownedSeqOID)
	if err != nil || len(val.ArrayVal) != 2 || val.ArrayVal[0].IntVal != 1 || val.ArrayVal[1].IntVal == 0 {
		t.Fatalf("seq_owner SequenceData(owned_seq) = (%+v, %v), want ((1, true), nil)", val, err)
	}
	out = mustExec(`SELECT last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'secret_seq'`)
	if len(out.Rows) != 1 || !out.Rows[0][0].IsNull {
		t.Fatalf("seq_owner secret_seq last_value = %+v, want NULL", out.Rows)
	}
	if _, err := callSequenceData(roleCatalogSettings{role: "seq_owner"}, secretSeqOID); err == nil || SQLState(err) != "42501" {
		t.Fatalf("seq_owner SequenceData(secret_seq): err=%v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}
}

func TestPhase6SessionCatalogSetRoleSessionUser(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{
		Directory:   testDirectory(t),
		Clock:       newTestClock(),
		Maintenance: MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	mustExec := func(query string) outcome {
		t.Helper()
		out, err := db.exec(ctx, query, 0)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", query, err)
		}
		return out
	}

	mustExec(`CREATE ROLE tenant_a`)
	mustExec(`CREATE ROLE tenant_b`)
	mustExec(`CREATE ROLE tenant_c`)
	mustExec(`CREATE ROLE pooler`)
	mustExec(`CREATE ROLE outsider`)
	mustExec(`GRANT tenant_a TO pooler`)
	mustExec(`GRANT tenant_b TO pooler`)

	// 1. Superuser session_user can switch directly from tenant_a to tenant_b without RESET ROLE.
	mustExec(`SET ROLE tenant_a`)
	if got := mustExec(`SHOW role`).Rows[0][0].StrVal; got != "tenant_a" {
		t.Fatalf("SHOW role = %q, want tenant_a", got)
	}
	mustExec(`SET ROLE tenant_b`)
	if got := mustExec(`SHOW role`).Rows[0][0].StrVal; got != "tenant_b" {
		t.Fatalf("SHOW role after direct switch = %q, want tenant_b", got)
	}
	mustExec(`RESET ROLE`)

	// 2. Multi-role non-superuser session_user (pooler) can switch directly between member roles,
	//    but fails with 42501 for non-member roles.
	sqlDB := sql.OpenDB(NewConnectorWithCatalog(db))
	defer sqlDB.Close()

	setSessionUser := func(conn *sql.Conn, role string) {
		t.Helper()
		err := conn.Raw(func(driverConn any) error {
			setter, ok := driverConn.(interface {
				SetSessionUser(context.Context, string) error
			})
			if !ok {
				return errors.New("driverConn does not implement SetSessionUser")
			}
			return setter.SetSessionUser(ctx, role)
		})
		if err != nil {
			t.Fatalf("SetSessionUser(%q): %v", role, err)
		}
	}

	poolConn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("sqlDB.Conn(pooler): %v", err)
	}
	defer poolConn.Close()
	setSessionUser(poolConn, "pooler")

	if _, err := poolConn.ExecContext(ctx, `SET ROLE tenant_a`); err != nil {
		t.Fatalf("pooler SET ROLE tenant_a: %v", err)
	}
	if _, err := poolConn.ExecContext(ctx, `SET ROLE tenant_b`); err != nil {
		t.Fatalf("pooler direct SET ROLE tenant_b without RESET ROLE: %v", err)
	}
	var current string
	if err := poolConn.QueryRowContext(ctx, `SHOW role`).Scan(&current); err != nil {
		t.Fatalf("pooler SHOW role: %v", err)
	}
	if current != "tenant_b" {
		t.Fatalf("pooler SHOW role = %q, want tenant_b", current)
	}
	if _, err := poolConn.ExecContext(ctx, `SET ROLE tenant_c`); err == nil || SQLState(err) != "42501" {
		t.Fatalf("pooler SET ROLE tenant_c: err=%v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}
	if _, err := poolConn.ExecContext(ctx, `SET ROLE postgres`); err == nil || SQLState(err) != "42501" {
		t.Fatalf("pooler SET ROLE postgres: err=%v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}

	// 3. Non-member session_user cannot SET ROLE to ungranted role.
	outsiderConn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("sqlDB.Conn(outsider): %v", err)
	}
	defer outsiderConn.Close()
	setSessionUser(outsiderConn, "outsider")
	if _, err := outsiderConn.ExecContext(ctx, `SET ROLE tenant_a`); err == nil || SQLState(err) != "42501" {
		t.Fatalf("outsider SET ROLE tenant_a: err=%v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}
}

func TestPhase6SessionCatalogDiscardAllCleanup(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{
		Directory:   testDirectory(t),
		Clock:       newTestClock(),
		Maintenance: MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	sqlDB := sql.OpenDB(NewConnectorWithCatalog(db))
	defer sqlDB.Close()

	conn1, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("sqlDB.Conn 1: %v", err)
	}
	defer conn1.Close()

	conn2, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("sqlDB.Conn 2: %v", err)
	}
	defer conn2.Close()

	// Session 1 listens on ch and acquires session advisory lock 42.
	if _, err := conn1.ExecContext(ctx, `LISTEN ch`); err != nil {
		t.Fatalf("conn1 LISTEN ch: %v", err)
	}
	if _, err := conn1.ExecContext(ctx, `SELECT pg_advisory_lock(42)`); err != nil {
		t.Fatalf("conn1 pg_advisory_lock(42): %v", err)
	}

	// Verify session 1 is listening and session 2 cannot acquire lock 42.
	var chName string
	if err := conn1.QueryRowContext(ctx, `SELECT * FROM pg_listening_channels()`).Scan(&chName); err != nil || chName != "ch" {
		t.Fatalf("conn1 pg_listening_channels before DISCARD ALL = (%q, %v), want (ch, nil)", chName, err)
	}
	var acquired bool
	if err := conn2.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(42)`).Scan(&acquired); err != nil || acquired {
		t.Fatalf("conn2 pg_try_advisory_lock(42) while held = (%v, %v), want (false, nil)", acquired, err)
	}

	// Execute DISCARD ALL on session 1. On the embedded connector, DISCARD ALL
	// reports 0A000 (session_state) for sequence discard while still resetting
	// session state including advisory locks and LISTEN subscriptions.
	if _, err := conn1.ExecContext(ctx, `DISCARD ALL`); err != nil && SQLState(err) != "0A000" {
		t.Fatalf("conn1 DISCARD ALL: %v", err)
	}

	// Verify session 2 can immediately acquire lock 42.
	if err := conn2.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(42)`).Scan(&acquired); err != nil || !acquired {
		t.Fatalf("conn2 pg_try_advisory_lock(42) after DISCARD ALL = (%v, %v), want (true, nil)", acquired, err)
	}
	var unlocked bool
	if err := conn2.QueryRowContext(ctx, `SELECT pg_advisory_unlock(42)`).Scan(&unlocked); err != nil || !unlocked {
		t.Fatalf("conn2 pg_advisory_unlock(42) = (%v, %v), want (true, nil)", unlocked, err)
	}

	// Verify LISTEN subscription is cleared on session 1.
	rows, err := conn1.QueryContext(ctx, `SELECT * FROM pg_listening_channels()`)
	if err != nil {
		t.Fatalf("conn1 pg_listening_channels after DISCARD ALL: %v", err)
	}
	var remaining []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			t.Fatalf("scan pg_listening_channels: %v", err)
		}
		remaining = append(remaining, c)
	}
	_ = rows.Close()
	if len(remaining) != 0 {
		t.Fatalf("conn1 pg_listening_channels after DISCARD ALL = %v, want empty", remaining)
	}

	// Publish a notification on ch from conn2 and verify conn1 does NOT receive it.
	if _, err := conn2.ExecContext(ctx, `NOTIFY ch, 'after-discard'`); err != nil {
		t.Fatalf("conn2 NOTIFY ch: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	var got Notification
	waitErr := conn1.Raw(func(driverConn any) error {
		w, ok := driverConn.(interface {
			WaitForNotification(context.Context) (Notification, error)
		})
		if !ok {
			return errors.New("driverConn does not implement WaitForNotification")
		}
		var err error
		got, err = w.WaitForNotification(waitCtx)
		return err
	})
	if !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Fatalf("conn1 WaitForNotification after DISCARD ALL = (%+v, %v), want DeadlineExceeded", got, waitErr)
	}
}

func openPhase4LockTriggerSecurityDB(t *testing.T) (*Catalog, func(string) outcome, func(string, string)) {
	t.Helper()
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{
		Directory:   testDirectory(t),
		Clock:       newTestClock(),
		Maintenance: MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	mustExec := func(sql string) outcome {
		t.Helper()
		out, err := db.exec(ctx, sql, 0)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", sql, err)
		}
		return out
	}

	requireErrCode := func(sql, code string) {
		t.Helper()
		_, err := db.exec(ctx, sql, 0)
		if err == nil {
			t.Fatalf("%s: expected SQLSTATE %s, got nil", sql, code)
		}
		if got := SQLState(err); got != code {
			t.Fatalf("%s: expected SQLSTATE %s, got %q (%v)", sql, code, got, err)
		}
	}

	return db, mustExec, requireErrCode
}

func TestPhase4LockTriggerSecurityCreateTriggerPrivileges(t *testing.T) {
	_, mustExec, requireErrCode := openPhase4LockTriggerSecurityDB(t)

	mustExec(`CREATE ROLE alice`)
	mustExec(`CREATE SCHEMA priv`)
	mustExec(`CREATE FUNCTION priv.trig_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$`)
	mustExec(`REVOKE EXECUTE ON FUNCTION priv.trig_fn() FROM PUBLIC`)
	mustExec(`CREATE FUNCTION public.pub_trig_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$`)
	mustExec(`REVOKE EXECUTE ON FUNCTION public.pub_trig_fn() FROM PUBLIC`)

	mustExec(`CREATE TABLE public.alice_t (id int PRIMARY KEY, body text)`)
	mustExec(`ALTER TABLE public.alice_t OWNER TO alice`)
	mustExec(`CREATE TABLE public.alice_ts_t (id int PRIMARY KEY, body text, doc tsvector)`)
	mustExec(`ALTER TABLE public.alice_ts_t OWNER TO alice`)

	// Non-owner without schema USAGE or function EXECUTE fails with 42501.
	mustExec(`SET ROLE alice`)
	requireErrCode(`CREATE TRIGGER t_priv BEFORE INSERT ON public.alice_t FOR EACH ROW EXECUTE FUNCTION priv.trig_fn()`, "42501")
	// Existence probing in a private schema without USAGE must return 42501 (not 42883).
	requireErrCode(`CREATE TRIGGER t_probe BEFORE INSERT ON public.alice_t FOR EACH ROW EXECUTE FUNCTION priv.nonexistent_fn()`, "42501")
	// Schema has USAGE (public), but function lacks EXECUTE -> 42501.
	requireErrCode(`CREATE TRIGGER t_pub BEFORE INSERT ON public.alice_t FOR EACH ROW EXECUTE FUNCTION public.pub_trig_fn()`, "42501")
	// Unqualified resolution via search_path into private schema without USAGE -> 42501.
	mustExec(`SET search_path = priv, public`)
	requireErrCode(`CREATE TRIGGER t_sp BEFORE INSERT ON public.alice_t FOR EACH ROW EXECUTE FUNCTION trig_fn()`, "42501")
	mustExec(`SET search_path = public`)

	// Built-in pg_catalog.tsvector_update_trigger* remain allowed.
	mustExec(`CREATE TRIGGER t_ts BEFORE INSERT OR UPDATE ON public.alice_ts_t FOR EACH ROW EXECUTE FUNCTION pg_catalog.tsvector_update_trigger(doc, 'pg_catalog.english', body)`)
	mustExec(`CREATE TRIGGER t_tsc BEFORE INSERT OR UPDATE ON public.alice_ts_t FOR EACH ROW EXECUTE FUNCTION tsvector_update_trigger_column(doc, cfg, body)`)

	// Grant schema USAGE only (still no EXECUTE on priv.trig_fn) -> still fails 42501.
	mustExec(`RESET ROLE`)
	mustExec(`GRANT USAGE ON SCHEMA priv TO alice`)
	mustExec(`SET ROLE alice`)
	requireErrCode(`CREATE TRIGGER t_priv BEFORE INSERT ON public.alice_t FOR EACH ROW EXECUTE FUNCTION priv.trig_fn()`, "42501")

	// Grant EXECUTE on priv.trig_fn -> CREATE TRIGGER now succeeds.
	mustExec(`RESET ROLE`)
	mustExec(`GRANT EXECUTE ON FUNCTION priv.trig_fn() TO alice`)
	mustExec(`SET ROLE alice`)
	mustExec(`CREATE TRIGGER t_priv BEFORE INSERT ON public.alice_t FOR EACH ROW EXECUTE FUNCTION priv.trig_fn()`)
	mustExec(`INSERT INTO public.alice_t VALUES (1, 'hello world')`)

	// Revoke EXECUTE -> new CREATE TRIGGER fails 42501.
	mustExec(`RESET ROLE`)
	mustExec(`REVOKE EXECUTE ON FUNCTION priv.trig_fn() FROM alice`)
	mustExec(`SET ROLE alice`)
	requireErrCode(`CREATE TRIGGER t_priv_upd BEFORE UPDATE ON public.alice_t FOR EACH ROW EXECUTE FUNCTION priv.trig_fn()`, "42501")

	// Re-grant EXECUTE but revoke schema USAGE -> fails 42501.
	mustExec(`RESET ROLE`)
	mustExec(`GRANT EXECUTE ON FUNCTION priv.trig_fn() TO alice`)
	mustExec(`REVOKE USAGE ON SCHEMA priv FROM alice`)
	mustExec(`SET ROLE alice`)
	requireErrCode(`CREATE TRIGGER t_priv_no_usage BEFORE UPDATE ON public.alice_t FOR EACH ROW EXECUTE FUNCTION priv.trig_fn()`, "42501")
}

func TestPhase4LockTriggerSecurityLockTablePrivileges(t *testing.T) {
	db, mustExec, _ := openPhase4LockTriggerSecurityDB(t)
	ctx := t.Context()

	roles := []string{"unpriv", "sel_only", "ins_only", "upd_only", "del_only", "trunc_only", "no_schema_usage"}
	for _, r := range roles {
		mustExec(`CREATE ROLE ` + r)
	}
	mustExec(`CREATE SCHEMA sec`)
	mustExec(`CREATE TABLE sec.t (id int PRIMARY KEY, v int)`)
	for _, r := range []string{"unpriv", "sel_only", "ins_only", "upd_only", "del_only", "trunc_only"} {
		mustExec(`GRANT USAGE ON SCHEMA sec TO ` + r)
	}
	mustExec(`GRANT SELECT ON sec.t TO sel_only`)
	mustExec(`GRANT INSERT ON sec.t TO ins_only`)
	mustExec(`GRANT UPDATE ON sec.t TO upd_only`)
	mustExec(`GRANT DELETE ON sec.t TO del_only`)
	mustExec(`GRANT TRUNCATE ON sec.t TO trunc_only`)
	mustExec(`GRANT ALL PRIVILEGES ON sec.t TO no_schema_usage`)

	allModes := []string{
		"ACCESS SHARE",
		"ROW SHARE",
		"ROW EXCLUSIVE",
		"SHARE UPDATE EXCLUSIVE",
		"SHARE",
		"SHARE ROW EXCLUSIVE",
		"EXCLUSIVE",
		"ACCESS EXCLUSIVE",
	}

	checkLock := func(role, target, mode string, wantAllowed bool) {
		t.Helper()
		mustExec(`SET ROLE ` + role)
		defer mustExec(`RESET ROLE`)
		mustExec(`BEGIN`)
		sql := fmt.Sprintf(`LOCK TABLE %s IN %s MODE`, target, mode)
		_, err := db.exec(ctx, sql, 0)
		if wantAllowed {
			if err != nil {
				_, _ = db.exec(ctx, `ROLLBACK`, 0)
				t.Fatalf("role=%s %s: expected success, got error: %v", role, sql, err)
			}
			mustExec(`COMMIT`)
			return
		}
		_, _ = db.exec(ctx, `ROLLBACK`, 0)
		if err == nil {
			t.Fatalf("role=%s %s: expected SQLSTATE 42501, got nil", role, sql)
		}
		if got := SQLState(err); got != "42501" {
			t.Fatalf("role=%s %s: expected SQLSTATE 42501, got %q (%v)", role, sql, got, err)
		}
	}

	// Unprivileged user fails 42501 for all modes.
	for _, mode := range allModes {
		checkLock("unpriv", "sec.t", mode, false)
	}

	// SELECT only succeeds for ACCESS SHARE, fails 42501 for all other modes.
	for _, mode := range allModes {
		checkLock("sel_only", "sec.t", mode, mode == "ACCESS SHARE")
	}

	// INSERT only succeeds for ACCESS SHARE and ROW EXCLUSIVE, fails 42501 for all other modes.
	for _, mode := range allModes {
		checkLock("ins_only", "sec.t", mode, mode == "ACCESS SHARE" || mode == "ROW EXCLUSIVE")
	}

	// UPDATE, DELETE, TRUNCATE succeed for all modes.
	for _, role := range []string{"upd_only", "del_only", "trunc_only"} {
		for _, mode := range allModes {
			checkLock(role, "sec.t", mode, true)
		}
	}

	// Missing schema USAGE fails 42501 even with ALL table privileges (and prevents existence probing).
	for _, mode := range []string{"ACCESS SHARE", "ROW EXCLUSIVE", "ACCESS EXCLUSIVE"} {
		checkLock("no_schema_usage", "sec.t", mode, false)
	}
	checkLock("no_schema_usage", "sec.nonexistent", "ACCESS SHARE", false)
}

func TestPhase4LockTriggerSecuritySelectForLockPrivileges(t *testing.T) {
	_, mustExec, requireErrCode := openPhase4LockTriggerSecurityDB(t)

	mustExec(`CREATE ROLE alice`)
	mustExec(`CREATE SCHEMA app`)
	mustExec(`CREATE TABLE app.items (id int PRIMARY KEY, name text NOT NULL)`)
	mustExec(`INSERT INTO app.items VALUES (1, 'one'), (2, 'two')`)
	mustExec(`CREATE VIEW public.items_v AS SELECT id, name FROM app.items`)
	mustExec(`CREATE VIEW public.items_inv_v WITH (security_invoker = true) AS SELECT id, name FROM app.items`)

	mustExec(`GRANT USAGE ON SCHEMA app TO alice`)
	mustExec(`GRANT SELECT ON app.items TO alice`)
	mustExec(`GRANT SELECT ON public.items_v TO alice`)
	mustExec(`GRANT SELECT ON public.items_inv_v TO alice`)

	clauses := []string{
		"FOR UPDATE",
		"FOR NO KEY UPDATE",
		"FOR SHARE",
		"FOR KEY SHARE",
	}

	// SELECT-only user can read without row locks, but cannot acquire any row lock
	// on either the direct table, a subquery over the table, a definer view, or an invoker view.
	mustExec(`SET ROLE alice`)
	if out := mustExec(`SELECT count(*) FROM app.items`); out.Rows[0][0].IntVal != 2 {
		t.Fatalf("SELECT app.items count = %d, want 2", out.Rows[0][0].IntVal)
	}
	if out := mustExec(`SELECT count(*) FROM public.items_v`); out.Rows[0][0].IntVal != 2 {
		t.Fatalf("SELECT public.items_v count = %d, want 2", out.Rows[0][0].IntVal)
	}
	for _, clause := range clauses {
		requireErrCode(`SELECT id FROM app.items `+clause, "42501")
		requireErrCode(`SELECT id FROM (SELECT id FROM app.items) s `+clause, "42501")
		requireErrCode(`SELECT id FROM public.items_v `+clause, "42501")
		requireErrCode(`SELECT id FROM public.items_v `+clause+` OF items_v`, "42501")
		requireErrCode(`SELECT id FROM public.items_inv_v `+clause, "42501")
	}

	// Grant UPDATE on direct table only: direct table succeeds; views still fail 42501.
	mustExec(`RESET ROLE`)
	mustExec(`GRANT UPDATE ON app.items TO alice`)
	mustExec(`SET ROLE alice`)
	for _, clause := range clauses {
		out := mustExec(`SELECT id FROM app.items ORDER BY id ` + clause)
		if len(out.Rows) != 2 {
			t.Fatalf("SELECT app.items %s rows = %d, want 2", clause, len(out.Rows))
		}
		requireErrCode(`SELECT id FROM public.items_v `+clause, "42501")
		requireErrCode(`SELECT id FROM public.items_inv_v `+clause, "42501")
	}

	// Revoke UPDATE on direct table and grant UPDATE on definer view + invoker view:
	// - definer view succeeds (runs underlying lock check as view owner)
	// - direct table fails 42501 again
	// - security_invoker view still fails 42501 because alice lacks UPDATE on app.items
	mustExec(`RESET ROLE`)
	mustExec(`REVOKE UPDATE ON app.items FROM alice`)
	mustExec(`GRANT UPDATE ON public.items_v TO alice`)
	mustExec(`GRANT UPDATE ON public.items_inv_v TO alice`)
	mustExec(`SET ROLE alice`)
	for _, clause := range clauses {
		out := mustExec(`SELECT id FROM public.items_v ORDER BY id ` + clause)
		if len(out.Rows) != 2 {
			t.Fatalf("SELECT public.items_v %s rows = %d, want 2", clause, len(out.Rows))
		}
		requireErrCode(`SELECT id FROM app.items `+clause, "42501")
		requireErrCode(`SELECT id FROM public.items_inv_v `+clause, "42501")
	}

	// Grant UPDATE on app.items as well -> security_invoker view now succeeds too.
	mustExec(`RESET ROLE`)
	mustExec(`GRANT UPDATE ON app.items TO alice`)
	mustExec(`SET ROLE alice`)
	for _, clause := range clauses {
		out := mustExec(`SELECT id FROM public.items_inv_v ORDER BY id ` + clause)
		if len(out.Rows) != 2 {
			t.Fatalf("SELECT public.items_inv_v %s rows = %d, want 2", clause, len(out.Rows))
		}
	}
}
