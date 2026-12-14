package pgx

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"math"
	"math/big"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gosuda/supersql-alpha"
	"github.com/gosuda/supersql-alpha/clock"
)

type ws1TestClock struct {
	mu    sync.Mutex
	now   clock.Instant
	scale clock.ScaleDescriptor
	epoch clock.Epoch
}

func newWS1TestClock() *ws1TestClock {
	history := make([]byte, 13)
	copy(history, "GSTL1")
	binary.BigEndian.PutUint32(history[5:9], 10)
	identifier := sha256.Sum256(history)
	return &ws1TestClock{
		now:   1000,
		scale: clock.ScaleDescriptor{Name: clock.ScaleName, LeapHistoryID: identifier, CanonicalLeapHistory: history},
		epoch: clock.Epoch{Assurance: [16]byte{1}, Config: [32]byte{1}, LeapHistory: identifier},
	}
}

func (c *ws1TestClock) Read(ctx context.Context) (clock.Reading, error) {
	if err := ctx.Err(); err != nil {
		return clock.Reading{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now += 1000
	return clock.Reading{Earliest: c.now, Latest: c.now, Status: clock.Synced, Epoch: c.epoch}, nil
}

func (c *ws1TestClock) WaitUntilAfter(ctx context.Context, value clock.Instant, epoch clock.Epoch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch != c.epoch {
		return clock.ErrClockEpochChanged
	}
	if value < 0 || value == math.MaxInt64 {
		return clock.ErrClockRange
	}
	c.now = max(c.now, (value/1000+1)*1000)
	return nil
}

func (c *ws1TestClock) Scale() clock.ScaleDescriptor {
	c.mu.Lock()
	defer c.mu.Unlock()
	owned := c.scale
	owned.CanonicalLeapHistory = append([]byte(nil), c.scale.CanonicalLeapHistory...)
	return owned
}

func (c *ws1TestClock) FromUTC(value time.Time) (clock.Instant, error) {
	return clock.Instant(value.UnixNano()), nil
}

func (c *ws1TestClock) ToUTC(value clock.Instant) (clock.UTCProjection, error) {
	return clock.UTCProjection{Time: time.Unix(int64(value), 0).UTC()}, nil
}

func openWS1TestPool(t *testing.T, maxConns int32) *Pool {
	t.Helper()
	pool, err := OpenPoolWithConfig(t.Context(), PoolConfig{
		OpenOptions: supersql.OpenOptions{
			Directory:   t.TempDir(),
			Clock:       newWS1TestClock(),
			Maintenance: supersql.MaintenanceConfig{Disabled: true},
		},
		MaxConns: maxConns,
		MinConns: maxConns,
	})
	if err != nil {
		t.Fatalf("OpenPoolWithConfig: %v", err)
	}
	t.Cleanup(func() { pool.Close() })
	return pool
}

// TestWS1AfterConnectResetBaselineAndPreparedPersistence covers WS1-4 and WS1-23(a).
func TestWS1AfterConnectResetBaselineAndPreparedPersistence(t *testing.T) {
	ctx := t.Context()

	var (
		setupDone         atomic.Bool
		discardSetup      atomic.Bool
		afterConnectCalls atomic.Int32
	)
	discardSetup.Store(true)

	pool, err := OpenPoolWithConfig(ctx, PoolConfig{
		OpenOptions: supersql.OpenOptions{
			Directory:   t.TempDir(),
			Clock:       newWS1TestClock(),
			Maintenance: supersql.MaintenanceConfig{Disabled: true},
		},
		MaxConns: 1,
		MinConns: 1,
		AfterConnect: func(ctx context.Context, conn *Conn) error {
			if !setupDone.Load() {
				return nil
			}
			afterConnectCalls.Add(1)
			if _, err := conn.Exec(ctx, `SET ROLE ws1_reader`); err != nil {
				return err
			}
			if _, err := conn.Exec(ctx, `SET app.tenant_id = 't1'`); err != nil {
				return err
			}
			if _, err := conn.Exec(ctx, `SET application_name = 'ws1-baseline'`); err != nil {
				return err
			}
			if err := conn.Prepare(ctx, "ws1_add", `SELECT $1::bigint + 10`); err != nil {
				return err
			}
			return nil
		},
		AfterRelease: func(_ *Conn) bool {
			return !discardSetup.CompareAndSwap(true, false)
		},
	})
	if err != nil {
		t.Fatalf("OpenPoolWithConfig: %v", err)
	}
	defer pool.Close()

	// Bootstrap role, RLS table, and policy as superuser, then discard setup conn.
	pc0, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire setup conn: %v", err)
	}
	for _, stmt := range []string{
		`CREATE ROLE ws1_reader`,
		`CREATE TABLE ws1_items (id bigint PRIMARY KEY, tenant_id text NOT NULL, val text NOT NULL)`,
		`INSERT INTO ws1_items VALUES (1, 't1', 'alpha'), (2, 't2', 'beta')`,
		`ALTER TABLE ws1_items ENABLE ROW LEVEL SECURITY`,
		`ALTER TABLE ws1_items FORCE ROW LEVEL SECURITY`,
		`CREATE POLICY ws1_tenant_iso ON ws1_items FOR ALL TO ws1_reader USING (tenant_id = current_setting('app.tenant_id', true))`,
		`GRANT SELECT ON ws1_items TO ws1_reader`,
	} {
		if _, err := pc0.Exec(ctx, stmt); err != nil {
			pc0.Release()
			t.Fatalf("setup %s: %v", stmt, err)
		}
	}
	setupDone.Store(true)
	pc0.Release()

	// Checkout #1: fresh connection runs AfterConnect and captures reset baseline.
	pc1, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire #1: %v", err)
	}
	if got := afterConnectCalls.Load(); got != 1 {
		pc1.Release()
		t.Fatalf("afterConnectCalls = %d, want 1", got)
	}
	var cnt int64
	var val, appName, tenant string
	if err := pc1.QueryRow(ctx, `SELECT count(*) FROM ws1_items`).Scan(&cnt); err != nil || cnt != 1 {
		pc1.Release()
		t.Fatalf("checkout #1 count = %d, err=%v; want 1", cnt, err)
	}
	if err := pc1.QueryRow(ctx, `SELECT val FROM ws1_items`).Scan(&val); err != nil || val != "alpha" {
		pc1.Release()
		t.Fatalf("checkout #1 val = %q, err=%v; want alpha", val, err)
	}
	if err := pc1.QueryRow(ctx, `SHOW application_name`).Scan(&appName); err != nil || appName != "ws1-baseline" {
		pc1.Release()
		t.Fatalf("checkout #1 application_name = %q, err=%v; want ws1-baseline", appName, err)
	}
	var sum int64
	if err := pc1.QueryRow(ctx, "ws1_add", 32).Scan(&sum); err != nil || sum != 42 {
		pc1.Release()
		t.Fatalf("checkout #1 prepared ws1_add = %d, err=%v; want 42", sum, err)
	}

	// Mutate session settings during checkout #1.
	if _, err := pc1.Exec(ctx, `SET app.tenant_id = 't2'`); err != nil {
		pc1.Release()
		t.Fatalf("SET app.tenant_id: %v", err)
	}
	if _, err := pc1.Exec(ctx, `SET application_name = 'mutated'`); err != nil {
		pc1.Release()
		t.Fatalf("SET application_name: %v", err)
	}
	if err := pc1.QueryRow(ctx, `SELECT val FROM ws1_items`).Scan(&val); err != nil || val != "beta" {
		pc1.Release()
		t.Fatalf("checkout #1 mutated val = %q, err=%v; want beta", val, err)
	}
	pc1.Release()

	// Checkout #2: reuses the same physical connection; ResetSession must restore
	// the post-AfterConnect role/GUC baseline (not superuser) and retain prepared map.
	pc2, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire #2: %v", err)
	}
	if got := afterConnectCalls.Load(); got != 1 {
		pc2.Release()
		t.Fatalf("expected physical connection reuse (afterConnectCalls=%d, want 1)", got)
	}
	if err := pc2.QueryRow(ctx, `SELECT count(*) FROM ws1_items`).Scan(&cnt); err != nil || cnt != 1 {
		pc2.Release()
		t.Fatalf("checkout #2 count = %d, err=%v; want 1 (must not escalate to superuser)", cnt, err)
	}
	if err := pc2.QueryRow(ctx, `SELECT val FROM ws1_items`).Scan(&val); err != nil || val != "alpha" {
		pc2.Release()
		t.Fatalf("checkout #2 val = %q, err=%v; want alpha", val, err)
	}
	if err := pc2.QueryRow(ctx, `SELECT current_setting('app.tenant_id', true)`).Scan(&tenant); err != nil || tenant != "t1" {
		pc2.Release()
		t.Fatalf("checkout #2 app.tenant_id = %q, err=%v; want t1", tenant, err)
	}
	if err := pc2.QueryRow(ctx, `SHOW application_name`).Scan(&appName); err != nil || appName != "ws1-baseline" {
		pc2.Release()
		t.Fatalf("checkout #2 application_name = %q, err=%v; want ws1-baseline", appName, err)
	}
	if err := pc2.QueryRow(ctx, "ws1_add", 90).Scan(&sum); err != nil || sum != 100 {
		pc2.Release()
		t.Fatalf("checkout #2 persisted prepared ws1_add = %d, err=%v; want 100", sum, err)
	}
	if err := pc2.Conn().Deallocate(ctx, "ws1_add"); err != nil {
		pc2.Release()
		t.Fatalf("Deallocate: %v", err)
	}
	if err := pc2.QueryRow(ctx, "ws1_add", 1).Scan(&sum); err == nil {
		pc2.Release()
		t.Fatal("expected Deallocate to remove persisted prepared statement ws1_add")
	}
	if err := pc2.Conn().Prepare(ctx, "ws1_tmp", `SELECT $1::bigint * 2`); err != nil {
		pc2.Release()
		t.Fatalf("Prepare ws1_tmp: %v", err)
	}
	if err := pc2.Conn().DeallocateAll(ctx); err != nil {
		pc2.Release()
		t.Fatalf("DeallocateAll: %v", err)
	}
	if err := pc2.QueryRow(ctx, "ws1_tmp", 2).Scan(&sum); err == nil {
		pc2.Release()
		t.Fatal("expected DeallocateAll to clear prepared statements")
	}
	pc2.Release()

	// Checkout #3: release with an active manual transaction -> ResetSession must
	// discard the connection so checkout #4 dials a fresh conn and re-runs AfterConnect.
	pc3, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire #3: %v", err)
	}
	if _, err := pc3.Exec(ctx, `BEGIN`); err != nil {
		pc3.Release()
		t.Fatalf("manual BEGIN: %v", err)
	}
	pc3.Release()

	pc4, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire #4: %v", err)
	}
	defer pc4.Release()
	if got := afterConnectCalls.Load(); got != 2 {
		t.Fatalf("expected fresh connect after active-tx release (afterConnectCalls=%d, want 2)", got)
	}
	if err := pc4.QueryRow(ctx, `SELECT val FROM ws1_items`).Scan(&val); err != nil || val != "alpha" {
		t.Fatalf("checkout #4 val = %q, err=%v; want alpha", val, err)
	}
	if err := pc4.QueryRow(ctx, "ws1_add", 5).Scan(&sum); err != nil || sum != 15 {
		t.Fatalf("checkout #4 re-prepared ws1_add = %d, err=%v; want 15", sum, err)
	}

	// NewPoolFromConnector / NewPoolFromCatalog also wraps with hookConn and persists prepared statements.
	cat, err := supersql.Open(ctx, supersql.OpenOptions{
		Directory:   t.TempDir(),
		Clock:       newWS1TestClock(),
		Maintenance: supersql.MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("supersql.Open: %v", err)
	}
	defer func() { _ = cat.Close() }()

	catPool := NewPoolFromCatalog(cat)
	defer catPool.Close()
	catPool.StdDB().SetMaxOpenConns(1)
	catPool.StdDB().SetMaxIdleConns(1)

	a1, err := catPool.Acquire(ctx)
	if err != nil {
		t.Fatalf("catPool Acquire #1: %v", err)
	}
	if err := a1.Conn().Prepare(ctx, "cat_mul", `SELECT $1::bigint * 3`); err != nil {
		a1.Release()
		t.Fatalf("catPool Prepare: %v", err)
	}
	a1.Release()

	a2, err := catPool.Acquire(ctx)
	if err != nil {
		t.Fatalf("catPool Acquire #2: %v", err)
	}
	defer a2.Release()
	var prod int64
	if err := a2.QueryRow(ctx, "cat_mul", 7).Scan(&prod); err != nil || prod != 21 {
		t.Fatalf("catPool persisted prepared cat_mul = %d, err=%v; want 21", prod, err)
	}
}

type ws1JSONStruct struct {
	Name  string `json:"Name"`
	Count int    `json:"Count"`
}

// TestWS1AssignScanValueBytes covers WS1-14.
func TestWS1AssignScanValueBytes(t *testing.T) {
	var m map[string]any
	if err := assignScanValue([]byte(`{"k":"v","n":42}`), &m); err != nil {
		t.Fatalf("assignScanValue([]byte -> *map[string]any): %v", err)
	}
	if m["k"] != "v" || m["n"] != float64(42) {
		t.Fatalf("unexpected map: %#v", m)
	}

	var jsonArr []any
	if err := assignScanValue([]byte(`[1,"two",true]`), &jsonArr); err != nil {
		t.Fatalf("assignScanValue([]byte JSON -> *[]any): %v", err)
	}
	if len(jsonArr) != 3 || jsonArr[0] != float64(1) || jsonArr[1] != "two" || jsonArr[2] != true {
		t.Fatalf("unexpected JSON []any: %#v", jsonArr)
	}

	var pgArr []any
	if err := assignScanValue([]byte(`  {alpha,beta,NULL}  `), &pgArr); err != nil {
		t.Fatalf("assignScanValue([]byte PG array -> *[]any): %v", err)
	}
	if len(pgArr) != 3 || pgArr[0] != "alpha" || pgArr[1] != "beta" || pgArr[2] != nil {
		t.Fatalf("unexpected PG []any: %#v", pgArr)
	}

	var st ws1JSONStruct
	if err := assignScanValue([]byte(`{"Name":"alice","Count":7}`), &st); err != nil {
		t.Fatalf("assignScanValue([]byte -> *Struct): %v", err)
	}
	if st.Name != "alice" || st.Count != 7 {
		t.Fatalf("unexpected struct: %+v", st)
	}

	// Verify string inputs continue to work identically.
	var mStr map[string]any
	if err := assignScanValue(`{"a":1}`, &mStr); err != nil || mStr["a"] != float64(1) {
		t.Fatalf("assignScanValue(string -> *map[string]any): %#v, err=%v", mStr, err)
	}
	var stStr ws1JSONStruct
	if err := assignScanValue(`{"Name":"bob","Count":3}`, &stStr); err != nil || stStr.Name != "bob" || stStr.Count != 3 {
		t.Fatalf("assignScanValue(string -> *Struct): %+v, err=%v", stStr, err)
	}
}

// TestWS1NumericBoundsAndStringSafety covers WS1-15.
func TestWS1NumericBoundsAndStringSafety(t *testing.T) {
	invalidCases := []string{
		"1e2000000000",
		"1e-2000000000",
		"1e-2147483648",
		"1e99999999999999999999",
		"1e131072",
		"10e131071",
		"1e-16384",
		"0.1e-16383",
		"0e131072",
		"0e-16384",
		"1" + strings.Repeat("0", maxNumericIntDigits),
		"1." + strings.Repeat("9", maxNumericFracDigits+1),
	}
	for _, raw := range invalidCases {
		if n, err := NumericFromString(raw); err == nil {
			t.Errorf("NumericFromString(%q) unexpectedly succeeded: %+v", raw, n)
		}
	}

	// Exact PostgreSQL boundary values must succeed.
	maxInt, err := NumericFromString("1e131071")
	if err != nil {
		t.Fatalf("NumericFromString(1e131071): %v", err)
	}
	if s := maxInt.String(); len(s) != maxNumericIntDigits || s[0] != '1' || s[len(s)-1] != '0' {
		t.Fatalf("1e131071 formatted len=%d, want %d", len(s), maxNumericIntDigits)
	}

	maxFrac, err := NumericFromString("1e-16383")
	if err != nil {
		t.Fatalf("NumericFromString(1e-16383): %v", err)
	}
	if s := maxFrac.String(); len(s) != 2+maxNumericFracDigits || !strings.HasPrefix(s, "0.000") || !strings.HasSuffix(s, "1") {
		t.Fatalf("1e-16383 formatted len=%d, want %d", len(s), 2+maxNumericFracDigits)
	}

	if n, err := NumericFromString("0.0001e4"); err != nil || n.String() != "1" {
		t.Fatalf("NumericFromString(0.0001e4) = %q, err=%v; want 1", n.String(), err)
	}

	// Manually constructed extreme Numeric values must format instantaneously without
	// OOM, hang, or 32-bit MinInt32 overflow/panic.
	extremeCases := []struct {
		num  Numeric
		want string
	}{
		{Numeric{Int: big.NewInt(1), Exp: math.MinInt32, Valid: true}, "1e-2147483648"},
		{Numeric{Int: big.NewInt(-42), Exp: math.MinInt32, Valid: true}, "-42e-2147483648"},
		{Numeric{Int: big.NewInt(1), Exp: math.MaxInt32, Valid: true}, "1e+2147483647"},
		{Numeric{Int: big.NewInt(123), Exp: -16384, Valid: true}, "123e-16384"},
		{Numeric{Int: big.NewInt(123), Exp: 131070, Valid: true}, "123e+131070"},
		{Numeric{Int: big.NewInt(0), Exp: 0, Valid: true}, "0"},
		{Numeric{Int: big.NewInt(0), Exp: 5, Valid: true}, "0"},
		{Numeric{Int: big.NewInt(0), Exp: maxNumericIntDigits - 1, Valid: true}, "0"},
		{Numeric{Int: big.NewInt(0), Exp: math.MaxInt32, Valid: true}, "0"},
		{Numeric{Int: big.NewInt(0), Exp: -2, Valid: true}, "0.00"},
	}
	for _, tc := range extremeCases {
		if got := tc.num.String(); got != tc.want {
			t.Errorf("Numeric{Int:%v, Exp:%d}.String() = %q, want %q", tc.num.Int, tc.num.Exp, got, tc.want)
		}
	}
	// Float64 on extreme exponents must also terminate promptly without hanging.
	_, _ = (Numeric{Int: big.NewInt(1), Exp: math.MinInt32, Valid: true}).Float64()
	_, _ = (Numeric{Int: big.NewInt(1), Exp: math.MaxInt32, Valid: true}).Float64()
}

// TestWS1LexerNamedArgsAndStatementVerb covers WS1-16.
func TestWS1LexerNamedArgsAndStatementVerb(t *testing.T) {
	cases := []struct {
		name     string
		query    string
		na       NamedArgs
		wantSQL  string
		wantArgs []any
	}{
		{
			name:     "dollar_in_identifiers",
			query:    `SELECT a$x, b$y FROM t WHERE id = @id`,
			na:       NamedArgs{"id": 42},
			wantSQL:  `SELECT a$x, b$y FROM t WHERE id = $1`,
			wantArgs: []any{42},
		},
		{
			name:     "double_dollar_in_identifiers",
			query:    `SELECT a$$b, c$$d FROM t WHERE id = @id`,
			na:       NamedArgs{"id": 42},
			wantSQL:  `SELECT a$$b, c$$d FROM t WHERE id = $1`,
			wantArgs: []any{42},
		},
		{
			name:     "utf8_ident_before_dollar",
			query:    `SELECT café$x, thé$y FROM t WHERE id = @id`,
			na:       NamedArgs{"id": 42},
			wantSQL:  `SELECT café$x, thé$y FROM t WHERE id = $1`,
			wantArgs: []any{42},
		},
		{
			name:     "valid_dollar_quotes_skip_named_args",
			query:    `SELECT $$keep @ignored$$, $tag_1$also @ignored$tag_1$, $café$utf8 @ignored$café$, @id`,
			na:       NamedArgs{"id": 7},
			wantSQL:  `SELECT $$keep @ignored$$, $tag_1$also @ignored$tag_1$, $café$utf8 @ignored$café$, $1`,
			wantArgs: []any{7},
		},
		{
			name:     "escape_string_backslash_quote",
			query:    `SELECT E'don\'t @ignored', @id`,
			na:       NamedArgs{"id": 9},
			wantSQL:  `SELECT E'don\'t @ignored', $1`,
			wantArgs: []any{9},
		},
		{
			name:     "escape_string_escaped_backslash_before_close",
			query:    `SELECT e'trailing \\' || @id`,
			na:       NamedArgs{"id": "ok"},
			wantSQL:  `SELECT e'trailing \\' || $1`,
			wantArgs: []any{"ok"},
		},
		{
			name:     "escape_string_doubled_quote",
			query:    `SELECT E'a''b \' @ignored', @id`,
			na:       NamedArgs{"id": 1},
			wantSQL:  `SELECT E'a''b \' @ignored', $1`,
			wantArgs: []any{1},
		},
		{
			name:     "ident_ending_in_e_not_escape_string",
			query:    `SELECT table'backslash at end \', @id`,
			na:       NamedArgs{"id": 5},
			wantSQL:  `SELECT table'backslash at end \', $1`,
			wantArgs: []any{5},
		},
		{
			name:     "nested_block_comments",
			query:    `SELECT /* outer /* inner */ @ignored */ @id`,
			na:       NamedArgs{"id": 11},
			wantSQL:  `SELECT /* outer /* inner */ @ignored */ $1`,
			wantArgs: []any{11},
		},
		{
			name:     "utf8_named_args",
			query:    `SELECT @café, @이름, @café`,
			na:       NamedArgs{"café": "coffee", "이름": "kim"},
			wantSQL:  `SELECT $1, $2, $1`,
			wantArgs: []any{"coffee", "kim"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotSQL, gotArgs, err := rewriteNamedArgs(tc.query, tc.na)
			if err != nil {
				t.Fatalf("rewriteNamedArgs(%q): %v", tc.query, err)
			}
			if gotSQL != tc.wantSQL {
				t.Fatalf("SQL = %q, want %q", gotSQL, tc.wantSQL)
			}
			if !reflect.DeepEqual(gotArgs, tc.wantArgs) {
				t.Fatalf("args = %#v, want %#v", gotArgs, tc.wantArgs)
			}
		})
	}

	// nextSQLWord / parseStatementVerb lexer regressions.
	if verb := parseStatementVerb(`WITH cte AS (SELECT E'close) \'still string') INSERT INTO t VALUES (1)`); verb != "INSERT" {
		t.Fatalf("parseStatementVerb with E'...' = %q, want INSERT", verb)
	}
	if verb := parseStatementVerb(`WITH cte AS (SELECT a$x, b$y FROM t) UPDATE t SET v = 1`); verb != "UPDATE" {
		t.Fatalf("parseStatementVerb with a$x/b$y = %q, want UPDATE", verb)
	}
	if tok, _ := nextSQLWord("café_col FROM t", 0); tok != "CAFÉ_COL" {
		t.Fatalf("nextSQLWord UTF-8 ident = %q, want CAFÉ_COL", tok)
	}
}

// TestWS1BatchResultsClosePanicCleanup covers WS1-17.
func TestWS1BatchResultsClosePanicCleanup(t *testing.T) {
	ctx := t.Context()
	pool := openWS1TestPool(t, 1)

	if _, err := pool.Exec(ctx, `CREATE TABLE ws1_batch_panic (id bigint PRIMARY KEY, val text NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	batch := &Batch{}
	batch.Queue(`INSERT INTO ws1_batch_panic VALUES (1, 'uncommitted')`)
	batch.Queue(`SELECT val FROM ws1_batch_panic WHERE id = 1`).QueryRow(func(_ Row) error {
		panic("ws1 callback panic")
	})

	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		br := pool.SendBatch(ctx, batch)
		_ = br.Close()
	}()
	if recovered != "ws1 callback panic" {
		t.Fatalf("recovered = %v, want %q", recovered, "ws1 callback panic")
	}

	// The implicit transaction must have been rolled back, active rows closed,
	// and the pooled connection cleanly released with no lingering locks.
	var cnt int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM ws1_batch_panic`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT count after panic: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("expected 0 rows after panicked batch rollback, got %d", cnt)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO ws1_batch_panic VALUES (1, 'after-panic')`); err != nil {
		t.Fatalf("INSERT after panic (checks no leaked lock/tx): %v", err)
	}
}

// TestWS1CustomScanDestPointerRecursionAndArrayDepthCap covers WS1-23(b) and WS1-23(c).
func TestWS1CustomScanDestPointerRecursionAndArrayDepthCap(t *testing.T) {
	// 1. isCustomScanDest recursion for pointer elements, scalar preservation, nil & cycle safety.
	var (
		pStruct   *ws1JSONStruct
		ppStruct  **ws1JSONStruct
		pMap      *map[string]any
		pAnySlice *[]any
		pUUID     *[16]byte
		pRawJSON  *json.RawMessage
		pU32      *uint32
		pI32      *int32
		pStrSlice *[]string
		pStr      *string
		pI64      *int64
		pTime     *time.Time
		pBytes    *[]byte
		pText     *Text
		pNum      *Numeric
	)
	type selfPtr *selfPtr
	var cycle selfPtr

	wantTrue := []struct {
		name string
		dest any
	}{
		{"**Struct", &pStruct},
		{"***Struct", &ppStruct},
		{"**map[string]any", &pMap},
		{"**[]any", &pAnySlice},
		{"**[16]byte", &pUUID},
		{"**json.RawMessage", &pRawJSON},
		{"**uint32", &pU32},
		{"**int32", &pI32},
		{"**[]string", &pStrSlice},
	}
	for _, tc := range wantTrue {
		if !isCustomScanDest(tc.dest) {
			t.Errorf("isCustomScanDest(%s) = false, want true", tc.name)
		}
	}

	wantFalse := []struct {
		name string
		dest any
	}{
		{"**string", &pStr},
		{"**int64", &pI64},
		{"**time.Time", &pTime},
		{"**[]byte", &pBytes},
		{"**Text(Scanner)", &pText},
		{"**Numeric(Scanner)", &pNum},
		{"typed nil *int32", (*int32)(nil)},
		{"self-referential pointer cycle", &cycle},
	}
	for _, tc := range wantFalse {
		if isCustomScanDest(tc.dest) {
			t.Errorf("isCustomScanDest(%s) = true, want false", tc.name)
		}
	}

	// End-to-end QueryRow scan into nullable pointer destinations (non-NULL and NULL).
	ctx := t.Context()
	pool := openWS1TestPool(t, 1)

	if err := pool.QueryRow(ctx, `SELECT
		'{"Name":"ada","Count":9}'::jsonb,
		'{"k":"v"}'::jsonb,
		'550e8400-e29b-41d4-a716-446655440000'::uuid,
		77::bigint,
		-12::bigint
	`).Scan(&pStruct, &pMap, &pUUID, &pU32, &pI32); err != nil {
		t.Fatalf("Scan non-NULL pointer dests: %v", err)
	}
	if pStruct == nil || pStruct.Name != "ada" || pStruct.Count != 9 {
		t.Fatalf("pStruct = %+v, want {Name:ada Count:9}", pStruct)
	}
	if pMap == nil || (*pMap)["k"] != "v" {
		t.Fatalf("pMap = %#v, want map[k:v]", pMap)
	}
	if pUUID == nil || (UUID{Bytes: *pUUID, Valid: true}).String() != "550e8400-e29b-41d4-a716-446655440000" {
		t.Fatalf("pUUID = %v, want 550e8400-e29b-41d4-a716-446655440000", pUUID)
	}
	if pU32 == nil || *pU32 != 77 {
		t.Fatalf("pU32 = %v, want 77", pU32)
	}
	if pI32 == nil || *pI32 != -12 {
		t.Fatalf("pI32 = %v, want -12", pI32)
	}

	if err := pool.QueryRow(ctx, `SELECT NULL::jsonb, NULL::jsonb, NULL::uuid, NULL::bigint, NULL::bigint`).
		Scan(&pStruct, &pMap, &pUUID, &pU32, &pI32); err != nil {
		t.Fatalf("Scan NULL pointer dests: %v", err)
	}
	if pStruct != nil || pMap != nil || pUUID != nil || pU32 != nil || pI32 != nil {
		t.Fatalf("expected all NULL pointer dests to be nil, got %v %v %v %v %v", pStruct, pMap, pUUID, pU32, pI32)
	}

	// 2. parsePGArraySub depth cap <= 6 (PostgreSQL MAXDIM).
	if _, err := parsePGArrayTree("{{{{{{1}}}}}}"); err != nil {
		t.Fatalf("6D array literal should succeed, got error: %v", err)
	}
	if _, err := parsePGArrayTree("{{{{{{{1}}}}}}}"); err == nil {
		t.Fatal("7D array literal should fail with max dimensions error")
	}
	deep := strings.Repeat("{", 10000) + "1" + strings.Repeat("}", 10000)
	if _, err := parsePGArrayTree(deep); err == nil {
		t.Fatal("deeply nested array literal should fail without stack overflow")
	}
}

// TestWS1PoolAcquireHookPanicReclaimsSlot verifies that panics in AfterConnect,
// BeforeAcquire (both fresh and reused connections), and AfterRelease discard
// and close the physical connection instead of leaking a MaxConns=1 pool slot.
func TestWS1PoolAcquireHookPanicReclaimsSlot(t *testing.T) {
	ctx := t.Context()

	t.Run("after_connect_panic", func(t *testing.T) {
		var panicOnce atomic.Bool
		panicOnce.Store(true)
		var afterConnectCalls atomic.Int32

		pool, err := OpenPoolWithConfig(ctx, PoolConfig{
			OpenOptions: supersql.OpenOptions{
				Directory:   t.TempDir(),
				Clock:       newWS1TestClock(),
				Maintenance: supersql.MaintenanceConfig{Disabled: true},
			},
			MaxConns: 1,
			MinConns: 1,
			AfterConnect: func(_ context.Context, _ *Conn) error {
				afterConnectCalls.Add(1)
				if panicOnce.CompareAndSwap(true, false) {
					panic("ws1 afterConnect panic")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("OpenPoolWithConfig: %v", err)
		}
		defer pool.Close()

		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_, _ = pool.Acquire(ctx)
		}()
		if recovered != "ws1 afterConnect panic" {
			t.Fatalf("recovered = %v, want %q", recovered, "ws1 afterConnect panic")
		}
		if got := pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("AcquiredConns after AfterConnect panic = %d, want 0", got)
		}

		acquireCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		pc, err := pool.Acquire(acquireCtx)
		if err != nil {
			t.Fatalf("Acquire after AfterConnect panic failed (slot leaked?): %v", err)
		}
		defer pc.Release()
		var v int64
		if err := pc.QueryRow(acquireCtx, `SELECT 1`).Scan(&v); err != nil || v != 1 {
			t.Fatalf("SELECT 1 after AfterConnect panic = %d, err=%v; want 1", v, err)
		}
		if got := afterConnectCalls.Load(); got != 2 {
			t.Fatalf("afterConnectCalls = %d, want 2 (panicked conn must be discarded)", got)
		}
	})

	t.Run("before_acquire_panic_new_and_reused", func(t *testing.T) {
		var panicNext atomic.Bool
		var afterConnectCalls atomic.Int32

		pool, err := OpenPoolWithConfig(ctx, PoolConfig{
			OpenOptions: supersql.OpenOptions{
				Directory:   t.TempDir(),
				Clock:       newWS1TestClock(),
				Maintenance: supersql.MaintenanceConfig{Disabled: true},
			},
			MaxConns: 1,
			MinConns: 1,
			AfterConnect: func(_ context.Context, _ *Conn) error {
				afterConnectCalls.Add(1)
				return nil
			},
			BeforeAcquire: func(_ context.Context, _ *Conn) bool {
				if panicNext.CompareAndSwap(true, false) {
					panic("ws1 beforeAcquire panic")
				}
				return true
			},
		})
		if err != nil {
			t.Fatalf("OpenPoolWithConfig: %v", err)
		}
		defer pool.Close()

		// 1. Panic on a brand-new connection.
		panicNext.Store(true)
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_, _ = pool.Acquire(ctx)
		}()
		if recovered != "ws1 beforeAcquire panic" {
			t.Fatalf("new-conn recovered = %v, want %q", recovered, "ws1 beforeAcquire panic")
		}
		if got := pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("AcquiredConns after new-conn BeforeAcquire panic = %d, want 0", got)
		}

		// Re-acquire succeeds on a fresh connection, then release it to idle.
		acquireCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		pc1, err := pool.Acquire(acquireCtx)
		if err != nil {
			t.Fatalf("Acquire after new-conn BeforeAcquire panic failed: %v", err)
		}
		if got := afterConnectCalls.Load(); got != 2 {
			pc1.Release()
			t.Fatalf("afterConnectCalls after new-conn panic = %d, want 2", got)
		}
		pc1.Release()

		// 2. Panic on a reused idle connection; panicked conn must be discarded.
		panicNext.Store(true)
		recovered = nil
		func() {
			defer func() { recovered = recover() }()
			_, _ = pool.Acquire(ctx)
		}()
		if recovered != "ws1 beforeAcquire panic" {
			t.Fatalf("reused-conn recovered = %v, want %q", recovered, "ws1 beforeAcquire panic")
		}
		if got := pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("AcquiredConns after reused-conn BeforeAcquire panic = %d, want 0", got)
		}

		pc2, err := pool.Acquire(acquireCtx)
		if err != nil {
			t.Fatalf("Acquire after reused-conn BeforeAcquire panic failed: %v", err)
		}
		defer pc2.Release()
		var v int64
		if err := pc2.QueryRow(acquireCtx, `SELECT 2`).Scan(&v); err != nil || v != 2 {
			t.Fatalf("SELECT 2 after reused-conn BeforeAcquire panic = %d, err=%v; want 2", v, err)
		}
		if got := afterConnectCalls.Load(); got != 3 {
			t.Fatalf("afterConnectCalls after reused-conn panic = %d, want 3 (panicked conn must be discarded)", got)
		}
	})

	t.Run("after_release_panic", func(t *testing.T) {
		var panicOnce atomic.Bool
		panicOnce.Store(true)
		var afterConnectCalls atomic.Int32

		pool, err := OpenPoolWithConfig(ctx, PoolConfig{
			OpenOptions: supersql.OpenOptions{
				Directory:   t.TempDir(),
				Clock:       newWS1TestClock(),
				Maintenance: supersql.MaintenanceConfig{Disabled: true},
			},
			MaxConns: 1,
			MinConns: 1,
			AfterConnect: func(_ context.Context, _ *Conn) error {
				afterConnectCalls.Add(1)
				return nil
			},
			AfterRelease: func(_ *Conn) bool {
				if panicOnce.CompareAndSwap(true, false) {
					panic("ws1 afterRelease panic")
				}
				return true
			},
		})
		if err != nil {
			t.Fatalf("OpenPoolWithConfig: %v", err)
		}
		defer pool.Close()

		pc1, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire #1: %v", err)
		}
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			pc1.Release()
		}()
		if recovered != "ws1 afterRelease panic" {
			t.Fatalf("recovered = %v, want %q", recovered, "ws1 afterRelease panic")
		}
		if got := pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("AcquiredConns after AfterRelease panic = %d, want 0", got)
		}

		acquireCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		pc2, err := pool.Acquire(acquireCtx)
		if err != nil {
			t.Fatalf("Acquire #2 after AfterRelease panic failed: %v", err)
		}
		defer pc2.Release()
		if got := afterConnectCalls.Load(); got != 2 {
			t.Fatalf("afterConnectCalls = %d, want 2 (panicked release must discard conn)", got)
		}
	})
}

// TestWS1AssignScanValueCyclicPointerCap verifies that assignScanValue enforces
// maxCustomScanPointerDepth so scanning into a cyclic pointer type returns an
// error instead of overflowing the goroutine stack.
func TestWS1AssignScanValueCyclicPointerCap(t *testing.T) {
	type selfPtr *selfPtr
	var cycle selfPtr

	// Direct non-nil scan into cyclic pointer must fail with depth error.
	err := assignScanValue(int64(42), &cycle)
	if err == nil || !strings.Contains(err.Error(), "maximum depth") {
		t.Fatalf("assignScanValue(42, &cycle) err = %v, want maximum depth error", err)
	}

	// NULL scan into cyclic pointer zeroes the pointer cleanly without recursing.
	if err := assignScanValue(nil, &cycle); err != nil {
		t.Fatalf("assignScanValue(nil, &cycle): %v", err)
	}
	if cycle != nil {
		t.Fatalf("cycle after NULL scan = %v, want nil", cycle)
	}

	// Exact boundary check matching maxCustomScanPointerDepth (8 pointer unwraps allowed, 9 rejected).
	var depth8 ********int32
	if err := assignScanValue(int64(7), &depth8); err != nil {
		t.Fatalf("assignScanValue at depth %d failed: %v", maxCustomScanPointerDepth, err)
	}
	if depth8 == nil || ********depth8 != 7 {
		t.Fatalf("depth8 value mismatch: %v", depth8)
	}
	var depth9 *********int32
	if err := assignScanValue(int64(7), &depth9); err == nil || !strings.Contains(err.Error(), "maximum depth") {
		t.Fatalf("assignScanValue at depth %d err = %v, want maximum depth error", maxCustomScanPointerDepth+1, err)
	}

	// End-to-end QueryRow.Scan combining a custom dest (triggers assignScanValue)
	// with a cyclic selfPtr destination must return an error cleanly.
	ctx := t.Context()
	pool := openWS1TestPool(t, 1)
	var customI32 int32
	scanErr := pool.QueryRow(ctx, `SELECT 1::int4, 2::int4`).Scan(&customI32, &cycle)
	if scanErr == nil || !strings.Contains(scanErr.Error(), "maximum depth") {
		t.Fatalf("QueryRow.Scan(&int32, &cycle) err = %v, want maximum depth error", scanErr)
	}
}
