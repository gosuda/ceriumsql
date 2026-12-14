package supersql

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gosuda/supersql-alpha/clock"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/ordered"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

// TestWS1CatalogCloseNoDeadlockWithAutoAnalyze verifies WS1-1:
// Catalog.Close() no longer holds a mutex checked by checkOpen() across
// closeAll() -> <-maintenanceErr, preventing deadlock when runAutoAnalyze
// overlaps with Close().
func TestWS1CatalogCloseNoDeadlockWithAutoAnalyze(t *testing.T) {
	ctx := t.Context()
	for iter := range 3 {
		dir := testDirectory(t)
		db, err := Open(ctx, OpenOptions{
			Directory: dir,
			Clock:     newTestClock(),
			Maintenance: MaintenanceConfig{
				Interval:               MinMaintenanceInterval,
				AutoAnalyzeMinRows:     1,
				AutoAnalyzeScaleFactor: 0.01,
			},
		})
		if err != nil {
			t.Fatalf("iter %d Open: %v", iter, err)
		}
		if _, err := db.exec(ctx, `CREATE TABLE ws1_aa (id bigint PRIMARY KEY, v text)`, 0); err != nil {
			t.Fatalf("iter %d CREATE TABLE: %v", iter, err)
		}
		if _, err := db.exec(ctx, `INSERT INTO ws1_aa SELECT g, 'val' || g::text FROM generate_series(1, 50) AS g`, 0); err != nil {
			t.Fatalf("iter %d INSERT: %v", iter, err)
		}

		// Trigger concurrent RunAutoAnalyze and Close calls to stress closeOnce
		// and lock-free checkOpen().
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			_, _ = db.RunAutoAnalyze(ctx)
		}()
		closeErrs := make([]error, 2)
		for i := range 2 {
			go func(idx int) {
				defer wg.Done()
				closeErrs[idx] = db.Close()
			}(i)
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("iter %d: Catalog.Close deadlocked with concurrent auto-ANALYZE", iter)
		}
		for i, cerr := range closeErrs {
			if cerr != nil {
				t.Fatalf("iter %d Close[%d] = %v, want nil", iter, i, cerr)
			}
		}
		if err := db.checkOpen(); !errors.Is(err, ErrDatabaseClosed) {
			t.Fatalf("iter %d checkOpen after Close = %v, want ErrDatabaseClosed", iter, err)
		}
	}
}

// TestWS1BindAuthenticatedUserAndSetSessionUserHardening verifies WS1-3:
// BindAuthenticatedUser rejects whitespace/empty/default/none usernames,
// locks in immutable authenticatedUser so RESET SESSION AUTHORIZATION cannot
// escalate to superuser, and SetSessionUser rejects whitespace/"default".
func TestWS1BindAuthenticatedUserAndSetSessionUserHardening(t *testing.T) {
	ctx := t.Context()
	sqlDB, _ := openTestDB(t)

	if _, err := sqlDB.ExecContext(ctx, `CREATE ROLE ws1_alice LOGIN`); err != nil {
		t.Fatalf("CREATE ROLE ws1_alice: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ws1_secret (id int PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer conn.Close()

	// Reject whitespace-padded, empty, default, and none names.
	for _, bad := range []string{"", " ", " ws1_alice", "ws1_alice ", " default ", "default", "DEFAULT", "none"} {
		err := conn.Raw(func(driverConn any) error {
			binder, ok := driverConn.(interface {
				BindAuthenticatedUser(context.Context, string) error
			})
			if !ok {
				return errors.New("missing BindAuthenticatedUser")
			}
			return binder.BindAuthenticatedUser(ctx, bad)
		})
		if err == nil || SQLState(err) != "28000" {
			t.Fatalf("BindAuthenticatedUser(%q) = %v (SQLSTATE=%q), want 28000", bad, err, SQLState(err))
		}
	}

	// SetSessionUser must also reject whitespace-padded names and "default".
	for _, bad := range []string{" ws1_alice ", "default", "DEFAULT"} {
		err := conn.Raw(func(driverConn any) error {
			setter, ok := driverConn.(interface {
				SetSessionUser(context.Context, string) error
			})
			if !ok {
				return errors.New("missing SetSessionUser")
			}
			return setter.SetSessionUser(ctx, bad)
		})
		if err == nil || SQLState(err) != "28000" {
			t.Fatalf("SetSessionUser(%q) = %v (SQLSTATE=%q), want 28000", bad, err, SQLState(err))
		}
	}

	// Bind ws1_alice as immutable authenticated user.
	if err := conn.Raw(func(driverConn any) error {
		return driverConn.(interface {
			BindAuthenticatedUser(context.Context, string) error
		}).BindAuthenticatedUser(ctx, "ws1_alice")
	}); err != nil {
		t.Fatalf("BindAuthenticatedUser(ws1_alice): %v", err)
	}

	// Non-superuser cannot escalate via SET SESSION AUTHORIZATION postgres or RESET.
	if _, err := conn.ExecContext(ctx, `SET SESSION AUTHORIZATION postgres`); err == nil || SQLState(err) != "42501" {
		t.Fatalf("SET SESSION AUTHORIZATION postgres = %v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}
	if _, err := conn.ExecContext(ctx, `RESET SESSION AUTHORIZATION`); err != nil {
		t.Fatalf("RESET SESSION AUTHORIZATION: %v", err)
	}
	var sessionUser string
	if err := conn.QueryRowContext(ctx, `SELECT session_user`).Scan(&sessionUser); err != nil {
		t.Fatalf("SELECT session_user: %v", err)
	}
	if sessionUser != "ws1_alice" {
		t.Fatalf("session_user after RESET = %q, want ws1_alice", sessionUser)
	}
	if _, err := conn.ExecContext(ctx, `SELECT * FROM ws1_secret`); err == nil || SQLState(err) != "42501" {
		t.Fatalf("ws1_alice SELECT ws1_secret after RESET = %v (SQLSTATE=%q), want 42501", err, SQLState(err))
	}
}

// TestWS1ResetSessionBaselineAndDirtyTxDiscard verifies WS1-4:
// CaptureResetBaseline preserves post-setup role/GUC state across ResetSession,
// and releasing a baseline/authenticated connection with an active transaction
// returns driver.ErrBadConn instead of falling back to a fresh superuser scope.
func TestWS1ResetSessionBaselineAndDirtyTxDiscard(t *testing.T) {
	ctx := t.Context()
	sqlDB, connector := openTestDB(t)

	if _, err := sqlDB.ExecContext(ctx, `CREATE ROLE ws1_app LOGIN`); err != nil {
		t.Fatalf("CREATE ROLE ws1_app: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE SCHEMA ws1_app_schema`); err != nil {
		t.Fatalf("CREATE SCHEMA: %v", err)
	}

	rawConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer rawConn.Close()
	c := rawConn.(*connection)

	if _, err := c.ExecContext(ctx, `SET ROLE ws1_app`, nil); err != nil {
		t.Fatalf("SET ROLE ws1_app: %v", err)
	}
	if _, err := c.ExecContext(ctx, `SET search_path = ws1_app_schema`, nil); err != nil {
		t.Fatalf("SET search_path: %v", err)
	}
	if _, err := c.ExecContext(ctx, `SET app.tenant = 'acme'`, nil); err != nil {
		t.Fatalf("SET app.tenant: %v", err)
	}
	c.CaptureResetBaseline()

	// Mutate session state, then reset cleanly: must restore captured baseline.
	if _, err := c.ExecContext(ctx, `SET app.tenant = 'other'`, nil); err != nil {
		t.Fatalf("SET app.tenant other: %v", err)
	}
	if err := c.ResetSession(ctx); err != nil {
		t.Fatalf("ResetSession clean: %v", err)
	}
	if got := c.scope.settings.CurrentRole(); got != "ws1_app" {
		t.Fatalf("CurrentRole after clean ResetSession = %q, want ws1_app", got)
	}
	if got := c.scope.settings.SearchPath(); !slices.Equal(got, []string{"ws1_app_schema"}) {
		t.Fatalf("SearchPath after clean ResetSession = %v, want [ws1_app_schema]", got)
	}
	if val, err := c.scope.settings.CurrentSetting("app.tenant", true); err != nil || val.StrVal != "acme" {
		t.Fatalf("app.tenant after clean ResetSession = %q (%v), want acme", val.StrVal, err)
	}

	// Open transaction on baseline connection -> ResetSession must return ErrBadConn.
	if _, err := c.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if err := c.ResetSession(ctx); !errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("ResetSession with active tx on baseline conn = %v, want driver.ErrBadConn", err)
	}
}

// TestWS1DateTimestampInfinityAndOverflowCodecs verifies WS1-6:
// ±infinity dates/timestamps return "infinity"/"-infinity" strings instead of
// overflowing int64 or wrapping into corrupt years, out-of-time.Time-range
// finite values delegate to textCodec, and extreme time.Time params fail 22008.
func TestWS1DateTimestampInfinityAndOverflowCodecs(t *testing.T) {
	ctx := t.Context()
	sqlDB, _ := openTestDB(t)

	cases := []struct {
		query string
		want  string
	}{
		{`SELECT DATE 'infinity'`, "infinity"},
		{`SELECT DATE '-infinity'`, "-infinity"},
		{`SELECT TIMESTAMP 'infinity'`, "infinity"},
		{`SELECT TIMESTAMP '-infinity'`, "-infinity"},
		{`SELECT TIMESTAMPTZ 'infinity'`, "infinity"},
		{`SELECT TIMESTAMPTZ '-infinity'`, "-infinity"},
		{`SELECT TIMESTAMP '294276-12-31 23:59:59'`, "294276-12-31 23:59:59"},
		{`SELECT DATE '0001-01-01 BC'`, "0001-01-01 BC"},
	}
	for _, tc := range cases {
		var got any
		if err := sqlDB.QueryRowContext(ctx, tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: Scan error: %v", tc.query, err)
		}
		gotStr, ok := got.(string)
		if !ok {
			t.Fatalf("%s: got type %T (%v), want string %q", tc.query, got, got, tc.want)
		}
		if gotStr != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, gotStr, tc.want)
		}
	}

	// Regular finite date/timestamp still returns time.Time.
	var finDate, finTS time.Time
	if err := sqlDB.QueryRowContext(ctx, `SELECT DATE '2025-06-15', TIMESTAMP '2025-06-15 12:34:56'`).Scan(&finDate, &finTS); err != nil {
		t.Fatalf("finite date/timestamp scan: %v", err)
	}
	if finDate.Format("2006-01-02") != "2025-06-15" || finTS.UTC().Format("2006-01-02 15:04:05") != "2025-06-15 12:34:56" {
		t.Fatalf("unexpected finite values: date=%v ts=%v", finDate, finTS)
	}

	// Out-of-int64-micros time.Time parameter must fail with SQLSTATE 22008.
	extreme := time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, _, err := driverParameterValue(extreme); err == nil || SQLState(err) != "22008" {
		t.Fatalf("driverParameterValue(year 300000) = %v (SQLSTATE=%q), want 22008", err, SQLState(err))
	}
}

// TestWS1ConnectionTransactionStatusSync verifies WS1-7:
// (*connection).TransactionStatus accurately tracks 'I', 'T', 'E', including
// transitioning back to 'I' after a failed COMMIT on a deferred constraint.
func TestWS1ConnectionTransactionStatusSync(t *testing.T) {
	ctx := t.Context()
	sqlDB, connector := openTestDB(t)

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ws1_txst (id int PRIMARY KEY, u int UNIQUE DEFERRABLE INITIALLY DEFERRED)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ws1_txst VALUES (1, 10)`); err != nil {
		t.Fatalf("seed INSERT: %v", err)
	}

	rawConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer rawConn.Close()
	c := rawConn.(*connection)

	if st := c.TransactionStatus(); st != 'I' {
		t.Fatalf("initial TransactionStatus = %q, want 'I'", st)
	}
	if _, err := c.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if st := c.TransactionStatus(); st != 'T' {
		t.Fatalf("after BEGIN TransactionStatus = %q, want 'T'", st)
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO ws1_txst VALUES (2, 10)`, nil); err != nil {
		t.Fatalf("deferred duplicate INSERT: %v", err)
	}
	if _, err := c.ExecContext(ctx, `COMMIT`, nil); err == nil || SQLState(err) != "23505" {
		t.Fatalf("COMMIT with deferred duplicate = %v (SQLSTATE=%q), want 23505", err, SQLState(err))
	}
	if st := c.TransactionStatus(); st != 'I' {
		t.Fatalf("after failed COMMIT TransactionStatus = %q, want 'I'", st)
	}

	// Failed statement inside BEGIN -> 'E', ROLLBACK -> 'I'.
	if _, err := c.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("second BEGIN: %v", err)
	}
	if _, err := c.ExecContext(ctx, `SELECT 1/0`, nil); err == nil {
		t.Fatal("expected division by zero")
	}
	if st := c.TransactionStatus(); st != 'E' {
		t.Fatalf("after tx error TransactionStatus = %q, want 'E'", st)
	}
	if _, err := c.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
		t.Fatalf("ROLLBACK: %v", err)
	}
	if st := c.TransactionStatus(); st != 'I' {
		t.Fatalf("after ROLLBACK TransactionStatus = %q, want 'I'", st)
	}
}

// TestWS1PlanCacheRowSecurityTextSearchAndCurrentOf verifies WS1-8:
// Prepared statement plan cache invalidates on set_config('row_security', ...)
// and Register/UnregisterTextSearchAnalyzer, and excludes WHERE CURRENT OF.
func TestWS1PlanCacheRowSecurityTextSearchAndCurrentOf(t *testing.T) {
	ctx := t.Context()
	sqlDB, connector := openTestDB(t)
	catalog := connector.Catalog()

	// 1. row_security invalidation via set_config('row_security', 'off', false).
	for _, ddl := range []string{
		`CREATE ROLE ws1_rls_u LOGIN`,
		`CREATE TABLE ws1_rls_t (id int PRIMARY KEY, owner text)`,
		`INSERT INTO ws1_rls_t VALUES (1, 'a'), (2, 'b')`,
		`GRANT SELECT ON ws1_rls_t TO ws1_rls_u`,
		`ALTER TABLE ws1_rls_t ENABLE ROW LEVEL SECURITY`,
		`CREATE POLICY p_a ON ws1_rls_t FOR SELECT TO ws1_rls_u USING (owner = 'a')`,
	} {
		if _, err := sqlDB.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("setup %q: %v", ddl, err)
		}
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `SET ROLE ws1_rls_u`); err != nil {
		t.Fatalf("SET ROLE: %v", err)
	}
	stmt, err := conn.PrepareContext(ctx, `SELECT count(*) FROM ws1_rls_t`)
	if err != nil {
		t.Fatalf("Prepare RLS: %v", err)
	}
	defer stmt.Close()
	var cnt int64
	if err := stmt.QueryRowContext(ctx).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("first RLS query = %d (%v), want 1", cnt, err)
	}
	if err := stmt.QueryRowContext(ctx).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("cached RLS query = %d (%v), want 1", cnt, err)
	}
	// Toggle row_security via SELECT set_config (does not bump ddlSeq!).
	var cfgVal string
	if err := conn.QueryRowContext(ctx, `SELECT set_config('row_security', 'off', false)`).Scan(&cfgVal); err != nil {
		t.Fatalf("set_config row_security=off: %v", err)
	}
	if err := stmt.QueryRowContext(ctx).Scan(&cnt); err == nil || SQLState(err) != "42501" {
		t.Fatalf("prepared RLS query after set_config(row_security=off) = cnt:%d err:%v (SQLSTATE=%q), want 42501", cnt, err, SQLState(err))
	}

	// 2. Custom text search analyzer registration/unregistration invalidates cache.
	if err := catalog.RegisterTextSearchAnalyzer("ws1_custom", SimpleTextSearchAnalyzer(func(_ context.Context, _ string) ([]string, error) {
		return []string{"alpha"}, nil
	})); err != nil {
		t.Fatalf("RegisterTextSearchAnalyzer v1: %v", err)
	}
	tsStmt, err := sqlDB.PrepareContext(ctx, `SELECT to_tsvector('ws1_custom', 'hello')::text`)
	if err != nil {
		t.Fatalf("Prepare to_tsvector: %v", err)
	}
	defer tsStmt.Close()
	var vec string
	if err := tsStmt.QueryRowContext(ctx).Scan(&vec); err != nil || !strings.Contains(vec, "alpha") {
		t.Fatalf("tsvector v1 = %q (%v), want alpha", vec, err)
	}
	if err := catalog.RegisterTextSearchAnalyzer("ws1_custom", SimpleTextSearchAnalyzer(func(_ context.Context, _ string) ([]string, error) {
		return []string{"beta"}, nil
	})); err != nil {
		t.Fatalf("RegisterTextSearchAnalyzer v2: %v", err)
	}
	if err := tsStmt.QueryRowContext(ctx).Scan(&vec); err != nil || !strings.Contains(vec, "beta") {
		t.Fatalf("tsvector v2 = %q (%v), want beta", vec, err)
	}
	catalog.UnregisterTextSearchAnalyzer("ws1_custom")
	if err := tsStmt.QueryRowContext(ctx).Scan(&vec); err == nil || SQLState(err) != "42704" {
		t.Fatalf("tsvector after unregister = %q (%v, SQLSTATE=%q), want 42704", vec, err, SQLState(err))
	}

	// 3. WHERE CURRENT OF is excluded from cacheablePreparedStmt.
	parsed, err := zpgparse.ParseExtended(`UPDATE ws1_rls_t SET owner = 'x' WHERE CURRENT OF cur`, zpgparse.ParseOptions{})
	if err != nil {
		t.Fatalf("ParseExtended CURRENT OF: %v", err)
	}
	if cacheablePreparedStmt(parsed) {
		t.Fatal("cacheablePreparedStmt returned true for WHERE CURRENT OF statement")
	}
}

// TestWS1QueryRowsCloseNoHangAndExecNoRowBuffering verifies WS1-9 and WS1-10:
//   - QueryRowContext on a large recursive CTE closes immediately without
//     prefetching extra batches and without aborting an explicit transaction.
//   - ExecContext on multi-thousand-row RETURNING uses discardRowStream cleanly.
func TestWS1QueryRowsCloseNoHangAndExecNoRowBuffering(t *testing.T) {
	ctx := t.Context()
	sqlDB, _ := openTestDB(t)

	// 1. Huge recursive CTE with QueryRowContext inside an explicit transaction.
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	start := time.Now()
	var first int64
	err = tx.QueryRowContext(ctx, `
		WITH RECURSIVE r(n) AS (
			SELECT 1
			UNION ALL
			SELECT n + 1 FROM r WHERE n < 500000
		)
		SELECT n FROM r
	`).Scan(&first)
	if err != nil || first != 1 {
		_ = tx.Rollback()
		t.Fatalf("QueryRowContext recursive CTE = %d (%v), want 1", first, err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		_ = tx.Rollback()
		t.Fatalf("QueryRowContext close took %v, expected immediate return", elapsed)
	}
	// Explicit transaction must remain usable (not aborted by Close).
	var check int64
	if err := tx.QueryRowContext(ctx, `SELECT 42`).Scan(&check); err != nil || check != 42 {
		_ = tx.Rollback()
		t.Fatalf("follow-up query in same tx = %d (%v), want 42", check, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// 2. ExecContext with large RETURNING drains via discardRowStream and reports exact RowsAffected.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ws1_bulk (id bigint PRIMARY KEY, payload text)`); err != nil {
		t.Fatalf("CREATE TABLE ws1_bulk: %v", err)
	}
	res, err := sqlDB.ExecContext(ctx, `
		INSERT INTO ws1_bulk
		SELECT g, repeat('x', 128)
		FROM generate_series(1, 2500) AS g
		RETURNING id, payload
	`)
	if err != nil {
		t.Fatalf("ExecContext INSERT RETURNING: %v", err)
	}
	affected, err := res.RowsAffected()
	if err != nil || affected != 2500 {
		t.Fatalf("RowsAffected = %d (%v), want 2500", affected, err)
	}
}

// TestWS1TransientMaintenanceBudgetClassification verifies WS1-13.
func TestWS1TransientMaintenanceBudgetClassification(t *testing.T) {
	transientCases := []error{
		ordered.ErrBudget,
		runtime.ErrBudget,
		model.ErrValueBudget,
		&model.Error{Code: "53200", Message: "out of memory"},
		&model.Error{Code: "54000", Message: "program limit exceeded"},
	}
	for _, err := range transientCases {
		if !transientMaintenance(err) {
			t.Fatalf("transientMaintenance(%v) = false, want true", err)
		}
		if !budgetMaintenanceError(err) {
			t.Fatalf("budgetMaintenanceError(%v) = false, want true", err)
		}
	}
	if transientMaintenance(storage.ErrCorruptStorage) {
		t.Fatal("transientMaintenance(ErrCorruptStorage) = true, want false")
	}
}

// TestWS1PreParsedASTAndObservabilityRawSQLAndPerQueryBuffers verifies WS1-20 & WS1-22:
//   - PrepareParsedContext / ExecParsedContext / QueryParsedContext execute with
//     pre-parsed AST and safely fall back when lexical settings are non-default.
//   - Cached prepared statement QueryEvents report actual SQL (not "SELECT"/"INSERT"/"PREPARED")
//     and per-query ScanObservation buffer counters.
func TestWS1PreParsedASTAndObservabilityRawSQLAndPerQueryBuffers(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	var events []QueryEvent
	database, err := Open(ctx, OpenOptions{
		Directory:   testDirectory(t),
		Clock:       newTestClock(),
		Maintenance: MaintenanceConfig{Disabled: true},
		Observer: QueryObserverFunc(func(_ context.Context, ev QueryEvent) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })

	connector := NewConnectorWithCatalog(database)
	rawConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer rawConn.Close()
	c := rawConn.(*connection)

	// ExecParsedContext & PrepareParsedContext & QueryParsedContext.
	ddlSQL := `CREATE TABLE ws1_obs (id bigint PRIMARY KEY, name text)`
	ddlParsed, err := zpgparse.ParseExtended(ddlSQL, zpgparse.ParseOptions{AllowSystemTime: true, AllowOnlineDDL: true})
	if err != nil {
		t.Fatalf("ParseExtended DDL: %v", err)
	}
	if _, err := c.ExecParsedContext(ctx, ddlSQL, ddlParsed, nil); err != nil {
		t.Fatalf("ExecParsedContext DDL: %v", err)
	}

	insSQL := `INSERT INTO ws1_obs VALUES ($1, $2)`
	insParsed, err := zpgparse.ParseExtended(insSQL, zpgparse.ParseOptions{AllowSystemTime: true, AllowOnlineDDL: true})
	if err != nil {
		t.Fatalf("ParseExtended INSERT: %v", err)
	}
	dStmt, err := c.PrepareParsedContext(ctx, insSQL, insParsed)
	if err != nil {
		t.Fatalf("PrepareParsedContext: %v", err)
	}
	defer dStmt.Close()
	stmtExec := dStmt.(driver.StmtExecContext)
	for i := int64(1); i <= 2; i++ {
		if _, err := stmtExec.ExecContext(ctx, []driver.NamedValue{
			{Ordinal: 1, Value: i},
			{Ordinal: 2, Value: fmt.Sprintf("row-%d", i)},
		}); err != nil {
			t.Fatalf("stmt.ExecContext %d: %v", i, err)
		}
	}

	selSQL := `SELECT id, name FROM ws1_obs ORDER BY id`
	selParsed, err := zpgparse.ParseExtended(selSQL, zpgparse.ParseOptions{AllowSystemTime: true, AllowOnlineDDL: true})
	if err != nil {
		t.Fatalf("ParseExtended SELECT: %v", err)
	}
	rows, err := c.QueryParsedContext(ctx, selSQL, selParsed, nil)
	if err != nil {
		t.Fatalf("QueryParsedContext: %v", err)
	}
	dest := make([]driver.Value, 2)
	rowCount := 0
	for {
		if err := rows.Next(dest); err != nil {
			break
		}
		rowCount++
	}
	_ = rows.Close()
	if rowCount != 2 {
		t.Fatalf("QueryParsedContext returned %d rows, want 2", rowCount)
	}

	// Verify cached prepared INSERT reported actual raw SQL (not "INSERT"/"PREPARED").
	mu.Lock()
	gotEvents := slices.Clone(events)
	mu.Unlock()
	rawInsCount := 0
	for _, ev := range gotEvents {
		if ev.SQL == insSQL {
			rawInsCount++
		}
		if ev.SQL == "PREPARED" || ev.SQL == "INSERT" {
			t.Fatalf("cached prepared statement reported fallback tag SQL=%q instead of raw SQL", ev.SQL)
		}
	}
	if rawInsCount != 2 {
		t.Fatalf("saw %d events with raw prepared SQL %q, want 2 (events=%+v)", rawInsCount, insSQL, gotEvents)
	}

	// Verify queryScanObserver accumulates CacheHits and CacheMisses directly.
	var obs queryScanObserver
	obs.ObserveScan(storage.ScanObservation{
		BlocksRead:  storage.ObservationCount{Value: 2, Known: true},
		CacheHits:   5,
		CacheMisses: 2,
	})
	if obs.cacheHits.Load() != 5 || obs.cacheMisses.Load() != 2 || obs.blocksRead.Load() != 2 {
		t.Fatalf("queryScanObserver = hits:%d misses:%d blocks:%d, want 5/2/2",
			obs.cacheHits.Load(), obs.cacheMisses.Load(), obs.blocksRead.Load())
	}
}

// TestWS1HierarchyTargetCachePartitionedDML verifies WS1-21:
// Partitioned DML populates and reuses Catalog.hierarchyTargets per
// (ObjectID, CatalogReadIdentity) and refreshes cleanly on ATTACH/CREATE PARTITION.
func TestWS1HierarchyTargetCachePartitionedDML(t *testing.T) {
	ctx := t.Context()
	sqlDB, connector := openTestDB(t)
	catalog := connector.Catalog()

	for _, ddl := range []string{
		`CREATE TABLE ws1_part (id int PRIMARY KEY, v text) PARTITION BY RANGE (id)`,
		`CREATE TABLE ws1_part_1 PARTITION OF ws1_part FOR VALUES FROM (0) TO (100)`,
		`CREATE TABLE ws1_part_2 PARTITION OF ws1_part FOR VALUES FROM (100) TO (200)`,
	} {
		if _, err := sqlDB.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("DDL %q: %v", ddl, err)
		}
	}

	for i := range 5 {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ws1_part VALUES ($1, 'a')`, i*25); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}
	catalog.hierarchyTargets.mu.RLock()
	cachedCount := len(catalog.hierarchyTargets.entries)
	catalog.hierarchyTargets.mu.RUnlock()
	if cachedCount == 0 {
		t.Fatal("expected hierarchyTargets cache to be populated after partitioned INSERT")
	}

	// Add a new partition -> new CatalogReadIdentity -> routing immediately succeeds.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ws1_part_3 PARTITION OF ws1_part FOR VALUES FROM (200) TO (300)`); err != nil {
		t.Fatalf("CREATE PARTITION 3: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ws1_part VALUES (250, 'new')`); err != nil {
		t.Fatalf("INSERT into new partition: %v", err)
	}
	var got string
	if err := sqlDB.QueryRowContext(ctx, `SELECT v FROM ws1_part_3 WHERE id = 250`).Scan(&got); err != nil || got != "new" {
		t.Fatalf("SELECT ws1_part_3 = %q (%v), want new", got, err)
	}
}

// TestWS1PITRVerifyPrePublishRejectsCorruptWAL verifies WS1-25:
// RestorePITR runs full WAL replay verification (VerifyPITR) inside the staged
// directory BEFORE stage.publish(ctx); a WAL segment with valid header/SHA-256
// framing but corrupt mutation payload fails without ever publishing Destination.
func TestWS1PITRVerifyPrePublishRejectsCorruptWAL(t *testing.T) {
	ctx := t.Context()
	dbDir := testDirectory(t)
	archiveDir := filepath.Join(t.TempDir(), "wal-archive")
	clk := newTestClock()

	db, err := Open(ctx, OpenOptions{
		Directory:   dbDir,
		Clock:       clk,
		Maintenance: MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.EnableWALArchive(ctx, archiveDir, nil); err != nil {
		t.Fatalf("EnableWALArchive: %v", err)
	}
	if _, err := db.exec(ctx, `CREATE TABLE ws1_pitr (id bigint PRIMARY KEY, v text)`, 0); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.exec(ctx, `INSERT INTO ws1_pitr VALUES (1, 'base')`, 0); err != nil {
		t.Fatalf("INSERT base: %v", err)
	}

	baseDir := filepath.Join(t.TempDir(), "base-backup")
	if err := db.CreateHotBackup(ctx, baseDir); err != nil {
		t.Fatalf("CreateHotBackup: %v", err)
	}

	if _, err := db.exec(ctx, `INSERT INTO ws1_pitr VALUES (2, 'after')`, 0); err != nil {
		t.Fatalf("INSERT after: %v", err)
	}
	st, err := db.backend.State(ctx)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	targetTS := clock.Instant(st.CommitTS)

	// Corrupt the encoded mutation batch body of the archived WAL segment while
	// updating the 128-byte WAL header/footer SHA-256 checksums and .meta
	// sidecar hash so framing checks pass and VerifyPITR's full WAL replay
	// catches the corruption strictly before stage.publish(ctx).
	walName := fmt.Sprintf("%020d.wal", st.LogPosition)
	walPath := filepath.Join(archiveDir, walName)
	walData, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", walName, err)
	}
	const commitHeaderSize = 128
	if len(walData) <= 2*commitHeaderSize+8 {
		t.Fatalf("unexpected short WAL segment (%d bytes)", len(walData))
	}
	body := walData[commitHeaderSize : len(walData)-commitHeaderSize]
	body[len(body)/2] ^= 0xff
	bodySum := sha256.Sum256(body)
	header := walData[:commitHeaderSize]
	footer := walData[len(walData)-commitHeaderSize:]
	copy(header[64:96], bodySum[:])
	copy(footer[64:96], bodySum[:])
	headerHash := sha256.Sum256(header[:96])
	copy(header[96:128], headerHash[:])
	footerHash := sha256.Sum256(footer[:96])
	copy(footer[96:128], footerHash[:])
	if err := os.WriteFile(walPath, walData, 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", walName, err)
	}

	// Update the .meta sidecar SHA-256 if present so sidecar verification passes
	// and VerifyPITR is what rejects the corrupted WAL batch payload.
	metaPath := filepath.Join(archiveDir, fmt.Sprintf("%020d.meta", st.LogPosition))
	if metaRaw, err := os.ReadFile(metaPath); err == nil {
		var meta map[string]any
		if json.Unmarshal(metaRaw, &meta) == nil {
			sum := sha256.Sum256(walData)
			meta["sha256"] = hex.EncodeToString(sum[:])
			if updated, err := json.Marshal(meta); err == nil {
				_ = os.WriteFile(metaPath, updated, 0o600)
			}
		}
	}

	restoreDir := filepath.Join(t.TempDir(), "should-not-publish")
	restoreClk := newTestClock()
	restoreClk.now = targetTS + 10_000_000
	restored, _, err := RestorePITR(ctx, baseDir, archiveDir, targetTS, PITRRestoreOptions{
		Open: OpenOptions{Directory: restoreDir, Clock: restoreClk},
	})
	if err == nil {
		_ = restored.Close()
		t.Fatal("RestorePITR unexpectedly succeeded with corrupted WAL payload")
	}
	if !strings.Contains(err.Error(), "verify staged PITR tree before publish") {
		t.Fatalf("RestorePITR err = %v, want pre-publish VerifyPITR error", err)
	}
	if _, statErr := os.Lstat(restoreDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("restore destination %q exists after VerifyPITR failure (statErr=%v); must not be published", restoreDir, statErr)
	}
}
