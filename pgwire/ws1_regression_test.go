package pgwire

import (
	"bufio"
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/gosuda/supersql-alpha"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

// --- WS1-2: Server.Serve vs Close WaitGroup race, multi-listener, fatal Accept drain ---

type fatalAcceptListener struct {
	inner     net.Listener
	failAfter int
	failErr   error
	mu        sync.Mutex
	accepted  int
	failGate  chan struct{}
	closed    atomic.Bool
}

func (l *fatalAcceptListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	shouldFail := l.accepted >= l.failAfter
	l.mu.Unlock()
	if shouldFail {
		<-l.failGate
		if l.closed.Load() {
			return nil, net.ErrClosed
		}
		return nil, l.failErr
	}
	conn, err := l.inner.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	l.accepted++
	l.mu.Unlock()
	return conn, nil
}

func (l *fatalAcceptListener) Close() error {
	if l.closed.CompareAndSwap(false, true) {
		select {
		case <-l.failGate:
		default:
			close(l.failGate)
		}
	}
	return l.inner.Close()
}

func (l *fatalAcceptListener) Addr() net.Addr { return l.inner.Addr() }

func openWS1Connector(t *testing.T) *supersql.Connector {
	t.Helper()
	dir, err := os.MkdirTemp("", "ssql-pgwire-ws1-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	connector, err := supersql.OpenConnector(t.Context(), supersql.OpenOptions{
		Directory:   dir,
		Clock:       newPhase3Clock(),
		Maintenance: supersql.MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	t.Cleanup(func() { _ = connector.Close() })
	return connector
}

func TestWS1ServerServeCloseRaceAndFatalAcceptDrain(t *testing.T) {
	t.Run("ServeCloseConcurrentRace", func(t *testing.T) {
		connector := openWS1Connector(t)
		for round := range 8 {
			srv, err := NewServer(connector, Config{IdleTimeout: -1, ReadTimeout: 2 * time.Second})
			if err != nil {
				t.Fatalf("round %d NewServer: %v", round, err)
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("round %d Listen: %v", round, err)
			}
			serveDone := make(chan error, 1)
			go func() { serveDone <- srv.Serve(context.Background(), ln) }()

			var dialWG sync.WaitGroup
			for range 6 {
				dialWG.Add(1)
				go func() {
					defer dialWG.Done()
					c, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
					if err == nil {
						_ = c.Close()
					}
				}()
			}
			if err := srv.Close(); err != nil {
				t.Fatalf("round %d Close: %v", round, err)
			}
			dialWG.Wait()
			select {
			case err := <-serveDone:
				if err != nil && !errors.Is(err, net.ErrClosed) {
					t.Fatalf("round %d Serve returned unexpected err: %v", round, err)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("round %d Serve hung after Close", round)
			}
		}
	})

	t.Run("FatalAcceptDrainsIdleClients", func(t *testing.T) {
		connector := openWS1Connector(t)
		srv, err := NewServer(connector, Config{IdleTimeout: -1, ReadTimeout: -1})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		defer func() { _ = srv.Close() }()

		rawLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen: %v", err)
		}
		fatalErr := errors.New("simulated fatal accept error")
		fl := &fatalAcceptListener{
			inner:     rawLn,
			failAfter: 1,
			failErr:   fatalErr,
			failGate:  make(chan struct{}),
		}
		serveDone := make(chan error, 1)
		go func() { serveDone <- srv.Serve(context.Background(), fl) }()

		idleConn, err := pgx.Connect(t.Context(), fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", rawLn.Addr().String()))
		if err != nil {
			t.Fatalf("pgx.Connect: %v", err)
		}
		defer func() { _ = idleConn.Close(context.Background()) }()

		// Trigger fatal Accept error while idle client is still connected.
		close(fl.failGate)

		select {
		case gotErr := <-serveDone:
			if !errors.Is(gotErr, fatalErr) {
				t.Fatalf("Serve returned %v, want %v", gotErr, fatalErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Serve hung on fatal Accept error with idle client connected")
		}
	})

	t.Run("MultiListenerIndependentServeExits", func(t *testing.T) {
		connector := openWS1Connector(t)
		srv, err := NewServer(connector, Config{IdleTimeout: -1, ReadTimeout: -1})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}

		rawLn1, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen 1: %v", err)
		}
		ln2, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = rawLn1.Close()
			t.Fatalf("Listen 2: %v", err)
		}
		fatalErr1 := errors.New("listener 1 fatal error")
		fl1 := &fatalAcceptListener{
			inner:     rawLn1,
			failAfter: 1,
			failErr:   fatalErr1,
			failGate:  make(chan struct{}),
		}

		serve1Done := make(chan error, 1)
		serve2Done := make(chan error, 1)
		go func() { serve1Done <- srv.Serve(context.Background(), fl1) }()
		go func() { serve2Done <- srv.Serve(context.Background(), ln2) }()

		c1, err := pgx.Connect(t.Context(), fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", rawLn1.Addr().String()))
		if err != nil {
			t.Fatalf("connect ln1: %v", err)
		}
		defer func() { _ = c1.Close(context.Background()) }()

		c2, err := pgx.Connect(t.Context(), fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", ln2.Addr().String()))
		if err != nil {
			t.Fatalf("connect ln2: %v", err)
		}
		defer func() { _ = c2.Close(context.Background()) }()

		// Fail listener 1 only; Serve(fl1) must drain c1 and exit without killing c2 on ln2.
		close(fl1.failGate)
		select {
		case err := <-serve1Done:
			if !errors.Is(err, fatalErr1) {
				t.Fatalf("Serve(fl1) = %v, want %v", err, fatalErr1)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Serve(fl1) hung with idle client on ln1/ln2")
		}

		var got int
		if err := c2.QueryRow(t.Context(), "SELECT 42").Scan(&got); err != nil || got != 42 {
			t.Fatalf("ln2 client after ln1 exit = (%d, %v), want (42, nil)", got, err)
		}

		if err := srv.Close(); err != nil {
			t.Fatalf("Server.Close: %v", err)
		}
		select {
		case err := <-serve2Done:
			if err != nil {
				t.Fatalf("Serve(ln2) = %v, want nil", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Serve(ln2) hung after Server.Close")
		}
	})
}

// --- WS1-3: Whitespace usernames, reserved names, fail-closed BindAuthenticatedUser ---

type singleRoleRows struct {
	returned    bool
	rolsuper    bool
	rolcanlogin bool
	oid         int64
}

func (r *singleRoleRows) Columns() []string { return []string{"rolsuper", "rolcanlogin", "oid"} }
func (r *singleRoleRows) Close() error      { return nil }
func (r *singleRoleRows) Next(dest []driver.Value) error {
	if r.returned {
		return io.EOF
	}
	r.returned = true
	dest[0] = r.rolsuper
	dest[1] = r.rolcanlogin
	dest[2] = r.oid
	return nil
}

type noBinderDriverConn struct {
	execCalled atomic.Bool
}

func (d *noBinderDriverConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (d *noBinderDriverConn) Close() error                        { return nil }
func (d *noBinderDriverConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (d *noBinderDriverConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &singleRoleRows{rolsuper: false, rolcanlogin: true, oid: 16384}, nil
}
func (d *noBinderDriverConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	d.execCalled.Store(true)
	return driver.RowsAffected(0), nil
}

func TestWS1RoleAuthWhitespaceReservedAndFailClosed(t *testing.T) {
	ctx := t.Context()

	t.Run("FailClosedWithoutAuthenticatedUserBinder", func(t *testing.T) {
		dc := &noBinderDriverConn{}
		cc := &clientConn{
			driverConn: dc,
			user:       "alice",
		}
		err := cc.bindAuthenticatedRole(ctx)
		var we *wireError
		if !errors.As(err, &we) || we.Severity != "FATAL" || we.Code != "28000" {
			t.Fatalf("bindAuthenticatedRole without authenticatedUserBinder = %v, want FATAL 28000", err)
		}
		if dc.execCalled.Load() {
			t.Fatal("bindAuthenticatedRole unexpectedly fell back to SET ROLE ExecContext")
		}
		if cc.isSuperuser {
			t.Fatal("clientConn became superuser after failed bind")
		}

		// Leading/trailing whitespace and reserved names must fail closed directly.
		for _, bad := range []string{" alice", "alice ", " default ", "\talice", "default", "none", "DEFAULT", "NONE"} {
			cc2 := &clientConn{driverConn: dc, user: bad}
			err := cc2.bindAuthenticatedRole(ctx)
			var we2 *wireError
			if !errors.As(err, &we2) || we2.Severity != "FATAL" || we2.Code != "28000" {
				t.Fatalf("bindAuthenticatedRole(%q) = %v, want FATAL 28000", bad, err)
			}
		}
	})

	t.Run("StartupAndSessionAuthEscalationBlocked", func(t *testing.T) {
		ts := startPhase3Server(t, Config{
			AuthFunc: func(_ context.Context, _, _, _ string) error { return nil },
		})

		admin, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres:pw@%s/postgres?sslmode=disable", ts.addr))
		if err != nil {
			t.Fatalf("admin Connect: %v", err)
		}
		defer func() { _ = admin.Close(ctx) }()

		for _, stmt := range []string{
			`CREATE TABLE ws1_secret (id int PRIMARY KEY, v text)`,
			`INSERT INTO ws1_secret VALUES (1, 'classified')`,
			`CREATE ROLE "default" LOGIN`,
			`CREATE ROLE alice LOGIN`,
		} {
			if _, err := admin.Exec(ctx, stmt); err != nil {
				t.Fatalf("admin %q: %v", stmt, err)
			}
		}

		for _, badUser := range []string{" default ", " alice ", "alice ", " alice", "default", "none"} {
			rawConn, err := net.Dial("tcp", ts.addr)
			if err != nil {
				t.Fatalf("Dial(%q): %v", badUser, err)
			}
			r := bufio.NewReader(rawConn)
			writeP3Startup(t, rawConn, map[string]string{"user": badUser, "database": "postgres"})
			_ = rawConn.SetReadDeadline(time.Now().Add(2 * time.Second))
			var sawErr map[byte]string
			for {
				typ, body := readP3Msg(t, r)
				if typ == 'R' && len(body) >= 4 && int32(binary.BigEndian.Uint32(body[0:4])) == authTypeCleartextPassword {
					writeP3Msg(t, rawConn, 'p', []byte("pw\x00"))
					continue
				}
				if typ == 'E' {
					sawErr = parseWireErrorFields(body)
					break
				}
				if typ == 'Z' {
					_ = rawConn.Close()
					t.Fatalf("user %q reached ReadyForQuery instead of FATAL 28000", badUser)
				}
			}
			_ = rawConn.Close()
			if sawErr['S'] != "FATAL" || sawErr['C'] != "28000" {
				t.Fatalf("user %q got %+v, want FATAL 28000", badUser, sawErr)
			}
		}

		// Valid non-superuser login cannot escalate via RESET/SET SESSION AUTHORIZATION.
		alice, err := pgx.Connect(ctx, fmt.Sprintf("postgres://alice:pw@%s/postgres?sslmode=disable", ts.addr))
		if err != nil {
			t.Fatalf("alice Connect: %v", err)
		}
		defer func() { _ = alice.Close(ctx) }()

		var pgErr *pgconn.PgError
		if _, err := alice.Exec(ctx, `SET SESSION AUTHORIZATION postgres`); !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Fatalf("SET SESSION AUTHORIZATION postgres = %v, want 42501", err)
		}
		if _, err := alice.Exec(ctx, `RESET SESSION AUTHORIZATION`); err != nil {
			t.Fatalf("RESET SESSION AUTHORIZATION: %v", err)
		}
		if _, err := alice.Exec(ctx, `SET SESSION AUTHORIZATION DEFAULT`); err != nil {
			t.Fatalf("SET SESSION AUTHORIZATION DEFAULT: %v", err)
		}
		var curUser, sessUser string
		if err := alice.QueryRow(ctx, `SELECT current_user, session_user`).Scan(&curUser, &sessUser); err != nil {
			t.Fatalf("SELECT current_user, session_user: %v", err)
		}
		if curUser != "alice" || sessUser != "alice" {
			t.Fatalf("got current_user=%q session_user=%q, want alice/alice", curUser, sessUser)
		}
		var secret string
		if err := alice.QueryRow(ctx, `SELECT v FROM ws1_secret WHERE id = 1`).Scan(&secret); !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Fatalf("alice reading ungranted table after RESET SESSION AUTHORIZATION = %v, want 42501", err)
		}
	})
}

// --- WS1-5 & WS1-19: Suspended portals (no eager peek, no self-deadlock, teardown) ---

func makeExecMsg(portalName string, maxRows int32) []byte {
	var b bytes.Buffer
	b.WriteString(portalName)
	b.WriteByte(0)
	_ = binary.Write(&b, binary.BigEndian, maxRows)
	return b.Bytes()
}

type countingErrorRows struct {
	nextCalls int
	maxGood   int
	failAfter bool
}

func (r *countingErrorRows) Columns() []string { return []string{"n"} }
func (r *countingErrorRows) Close() error      { return nil }
func (r *countingErrorRows) Next(dest []driver.Value) error {
	r.nextCalls++
	if r.nextCalls <= r.maxGood {
		dest[0] = int64(r.nextCalls)
		return nil
	}
	if r.failAfter {
		return errors.New("row N+1 boom")
	}
	return io.EOF
}

func TestWS1SuspendedPortalNoPeekAndNoSelfDeadlock(t *testing.T) {
	t.Run("NoEagerPeekRowNPlus1", func(t *testing.T) {
		// 1. Direct unit test: Execute(maxRows=1) must NEVER call p.rows.Next()
		// for row 2 (avoiding row N+1 side effects and premature row N+1 errors).
		srvPipe, cliPipe := net.Pipe()
		defer func() {
			_ = srvPipe.Close()
			_ = cliPipe.Close()
		}()
		srv, err := NewServer(&supersql.Connector{}, Config{})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		cc := srv.newClientConn(srvPipe, "127.0.0.1")
		rows := &countingErrorRows{maxGood: 1, failAfter: true}
		ps := &preparedStmt{name: "s1", sql: "SELECT n", returnsRows: true, verb: "SELECT"}
		p := &portal{
			name:    "p1",
			stmt:    ps,
			started: true,
			rows:    rows,
			cols:    []columnDesc{{Name: "n", TypeOID: oidInt4, TypeSize: 4, TypeMod: -1, FormatCode: formatText}},
		}
		cc.portals["p1"] = p

		readDone := make(chan []byte, 1)
		go func() {
			r := bufio.NewReader(cliPipe)
			var types []byte
			for range 2 {
				typ, _ := readP3Msg(t, r)
				types = append(types, typ)
			}
			readDone <- types
		}()

		if err := cc.handleExecute(t.Context(), makeExecMsg("p1", 1)); err != nil {
			t.Fatalf("handleExecute(maxRows=1) failed: %v", err)
		}
		if err := cc.flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		if rows.nextCalls != 1 {
			t.Fatalf("rows.Next called %d times for maxRows=1, want exactly 1 (no eager peek)", rows.nextCalls)
		}
		if types := string(<-readDone); types != "Ds" {
			t.Fatalf("frames for maxRows=1 = %q, want \"Ds\"", types)
		}

		// 2. End-to-end exact-multiple row count (4 rows, maxRows=2):
		// Batch 1 -> 2+'s', Batch 2 -> 2+'s' (no eager EOF peek!), Batch 3 -> 0+'C'.
		ts := startPhase3Server(t, Config{})

		rawConn, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer func() { _ = rawConn.Close() }()
		r := bufio.NewReader(rawConn)
		writeP3Startup(t, rawConn, map[string]string{"user": "postgres", "database": "postgres"})
		readP4UntilReady(t, r)

		writeP3Msg(t, rawConn, 'Q', []byte(
			"CREATE TABLE ws1_four (n int PRIMARY KEY); "+
				"INSERT INTO ws1_four VALUES (1),(2),(3),(4);\x00"))
		_, errs := readP4UntilReady(t, r)
		if len(errs) != 0 {
			t.Fatalf("setup errors: %v", errs)
		}

		writeP4Parse(t, rawConn, "s_four", "SELECT n FROM ws1_four ORDER BY n")
		writeP4Bind(t, rawConn, "p_four", "s_four")
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_four", 2))
		writeP3Msg(t, rawConn, 'H', nil)
		_ = rawConn.SetReadDeadline(time.Now().Add(3 * time.Second))
		for i, want := range []byte{'1', '2', 'D', 'D', 's'} {
			got, _ := readP3Msg(t, r)
			if got != want {
				t.Fatalf("four batch1[%d] = %q, want %q", i, got, want)
			}
		}
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_four", 2))
		writeP3Msg(t, rawConn, 'H', nil)
		for i, want := range []byte{'D', 'D', 's'} {
			got, _ := readP3Msg(t, r)
			if got != want {
				t.Fatalf("four batch2[%d] = %q, want %q", i, got, want)
			}
		}
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_four", 2))
		writeP3Msg(t, rawConn, 'S', nil)
		types, errs := readP4UntilReady(t, r)
		if len(errs) != 0 || string(types) != "CZ" {
			t.Fatalf("four batch3: types=%q errs=%v, want CZ / none", string(types), errs)
		}
	})

	t.Run("NoSelfDeadlockAndRollbackUnblocks", func(t *testing.T) {
		ts := startPhase3Server(t, Config{})
		rawConn, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer func() { _ = rawConn.Close() }()
		r := bufio.NewReader(rawConn)
		writeP3Startup(t, rawConn, map[string]string{"user": "postgres", "database": "postgres"})
		readP4UntilReady(t, r)

		// Start a transaction and suspend a large portal holding transactions.gate.
		writeP3Msg(t, rawConn, 'Q', []byte("BEGIN\x00"))
		readP4UntilReady(t, r)

		writeP4Parse(t, rawConn, "s_big", "SELECT g FROM generate_series(1, 20000) AS g")
		writeP4Bind(t, rawConn, "p_big", "s_big")
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_big", 1))
		writeP3Msg(t, rawConn, 'H', nil)
		_ = rawConn.SetReadDeadline(time.Now().Add(3 * time.Second))
		for i, want := range []byte{'1', '2', 'D', 's'} {
			got, body := readP3Msg(t, r)
			if got != want {
				t.Fatalf("suspend msg[%d] = %q, want %q (body=%q)", i, got, want, string(body))
			}
		}

		// SimpleQuery while p_big is suspended must fail cleanly with 0A000 (no deadlock!).
		writeP3Msg(t, rawConn, 'Q', []byte("SELECT 1\x00"))
		_, errCodes := readP4UntilReady(t, r)
		if !slices.Equal(errCodes, []string{"0A000"}) {
			t.Fatalf("SimpleQuery while portal suspended got errCodes=%v, want [0A000]", errCodes)
		}

		// Parse of another statement while p_big is suspended must fail cleanly with 0A000.
		writeP4Parse(t, rawConn, "s_other", "SELECT 2")
		writeP3Msg(t, rawConn, 'S', nil)
		_, errCodes = readP4UntilReady(t, r)
		if !slices.Equal(errCodes, []string{"0A000"}) {
			t.Fatalf("Parse while portal suspended got errCodes=%v, want [0A000]", errCodes)
		}

		// Resuming the SAME portal p_big must continue cleanly.
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_big", 1))
		writeP3Msg(t, rawConn, 'S', nil)
		types, errCodes := readP4UntilReady(t, r)
		if len(errCodes) != 0 || string(types) != "DsZ" {
			t.Fatalf("resume p_big got types=%q errCodes=%v, want DsZ / none", string(types), errCodes)
		}

		// ROLLBACK must close the suspended portal and succeed cleanly!
		writeP3Msg(t, rawConn, 'Q', []byte("ROLLBACK\x00"))
		var rbStatus byte
		for {
			typ, body := readP3Msg(t, r)
			if typ == 'E' {
				t.Fatalf("ROLLBACK failed while portal suspended: %+v", parseWireErrorFields(body))
			}
			if typ == 'Z' {
				rbStatus = body[0]
				break
			}
		}
		if rbStatus != txStatusIdle {
			t.Fatalf("ReadyForQuery after ROLLBACK = %q, want 'I'", rbStatus)
		}

		// Subsequent query works normally.
		writeP3Msg(t, rawConn, 'Q', []byte("SELECT 99\x00"))
		_, errCodes = readP4UntilReady(t, r)
		if len(errCodes) != 0 {
			t.Fatalf("SELECT 99 after ROLLBACK errCodes=%v", errCodes)
		}
	})

	t.Run("UnnamedBindReplacesSuspendedUnnamedPortal", func(t *testing.T) {
		ts := startPhase3Server(t, Config{})
		rawConn, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer func() { _ = rawConn.Close() }()
		r := bufio.NewReader(rawConn)
		writeP3Startup(t, rawConn, map[string]string{"user": "postgres", "database": "postgres"})
		readP4UntilReady(t, r)

		writeP4Parse(t, rawConn, "s_un", "SELECT g FROM generate_series(1, 20000) AS g")
		writeP4Bind(t, rawConn, "", "s_un")
		writeP3Msg(t, rawConn, 'E', makeExecMsg("", 1))
		writeP3Msg(t, rawConn, 'H', nil)
		_ = rawConn.SetReadDeadline(time.Now().Add(3 * time.Second))
		for i, want := range []byte{'1', '2', 'D', 's'} {
			got, _ := readP3Msg(t, r)
			if got != want {
				t.Fatalf("unnamed suspend[%d] = %q, want %q", i, got, want)
			}
		}

		// Re-binding unnamed portal "" replaces the previous unnamed portal without deadlock.
		writeP4Bind(t, rawConn, "", "s_un")
		writeP3Msg(t, rawConn, 'E', makeExecMsg("", 1))
		writeP3Msg(t, rawConn, 'C', []byte("P\x00"))
		writeP3Msg(t, rawConn, 'S', nil)
		types, errCodes := readP4UntilReady(t, r)
		if len(errCodes) != 0 || string(types) != "2Ds3Z" {
			t.Fatalf("rebind unnamed portal got types=%q errCodes=%v, want 2Ds3Z / none", string(types), errCodes)
		}
	})

	t.Run("ClosePortalInsideExplicitTransactionKeepsTxHealthy", func(t *testing.T) {
		ts := startPhase3Server(t, Config{})
		rawConn, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer func() { _ = rawConn.Close() }()
		r := bufio.NewReader(rawConn)
		writeP3Startup(t, rawConn, map[string]string{"user": "postgres", "database": "postgres"})
		readP4UntilReady(t, r)

		writeP3Msg(t, rawConn, 'Q', []byte("BEGIN\x00"))
		readP4UntilReady(t, r)

		writeP4Parse(t, rawConn, "s_txp", "SELECT g FROM generate_series(1, 5000) AS g")
		writeP4Bind(t, rawConn, "p_txp", "s_txp")
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_txp", 1))
		writeP3Msg(t, rawConn, 'H', nil)
		_ = rawConn.SetReadDeadline(time.Now().Add(3 * time.Second))
		for i, want := range []byte{'1', '2', 'D', 's'} {
			got, _ := readP3Msg(t, r)
			if got != want {
				t.Fatalf("tx suspend[%d] = %q, want %q", i, got, want)
			}
		}

		// Closing a suspended portal early inside BEGIN must NOT abort the transaction.
		writeP3Msg(t, rawConn, 'C', []byte("Pp_txp\x00"))
		writeP3Msg(t, rawConn, 'S', nil)
		var statusAfterClose byte
		for {
			typ, body := readP3Msg(t, r)
			if typ == 'E' {
				t.Fatalf("Close('P') inside BEGIN errored: %+v", parseWireErrorFields(body))
			}
			if typ == 'Z' {
				statusAfterClose = body[0]
				break
			}
		}
		if statusAfterClose != txStatusInTx {
			t.Fatalf("ReadyForQuery after Close('P') inside BEGIN = %q, want 'T'", statusAfterClose)
		}

		writeP3Msg(t, rawConn, 'Q', []byte("SELECT 1; COMMIT\x00"))
		_, errCodes := readP4UntilReady(t, r)
		if len(errCodes) != 0 {
			t.Fatalf("SELECT 1; COMMIT after Close('P') got errCodes=%v, want none", errCodes)
		}
	})

	t.Run("DisconnectCancelsSuspendedPortalAndReleasesSlot", func(t *testing.T) {
		ts := startPhase3Server(t, Config{MaxConnections: 1})
		rawConn, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		r := bufio.NewReader(rawConn)
		writeP3Startup(t, rawConn, map[string]string{"user": "postgres", "database": "postgres"})
		readP4UntilReady(t, r)

		writeP4Parse(t, rawConn, "s_leak", "SELECT g FROM generate_series(1, 20000) AS g")
		writeP4Bind(t, rawConn, "p_leak", "s_leak")
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_leak", 1))
		writeP3Msg(t, rawConn, 'H', nil)
		_ = rawConn.SetReadDeadline(time.Now().Add(3 * time.Second))
		for range 4 {
			_, _ = readP3Msg(t, r)
		}

		// Abruptly disconnect without draining or closing p_leak.
		_ = rawConn.Close()

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if ts.server.ActiveConnections() == 0 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := ts.server.ActiveConnections(); got != 0 {
			t.Fatalf("ActiveConnections = %d after client disconnect with suspended portal, want 0", got)
		}

		// New client acquires the single MaxConnections slot cleanly.
		c2, err := pgx.Connect(t.Context(), fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", ts.addr))
		if err != nil {
			t.Fatalf("new client Connect after teardown: %v", err)
		}
		defer func() { _ = c2.Close(t.Context()) }()
		var n int
		if err := c2.QueryRow(t.Context(), "SELECT 7").Scan(&n); err != nil || n != 7 {
			t.Fatalf("SELECT 7 = (%d, %v)", n, err)
		}
	})
}

// --- WS1-6: ±infinity & int64 overflow in date/time/timestamp/timestamptz codecs ---

func TestWS1TemporalInfinityOverflowAndTimeBounds(t *testing.T) {
	t.Run("DecodeBinaryTemporalBoundsAndInfinity", func(t *testing.T) {
		put64 := func(v int64) []byte {
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], uint64(v))
			return b[:]
		}
		put32 := func(v int32) []byte {
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], uint32(v))
			return b[:]
		}

		// Timestamp & Timestamptz infinity sentinels.
		for _, oid := range []uint32{oidTimestamp, oidTimestamptz} {
			gotPos, err := decodeBinaryParam(oid, put64(math.MaxInt64))
			if err != nil || gotPos != "infinity" {
				t.Fatalf("oid %d +inf = (%v, %v), want (infinity, nil)", oid, gotPos, err)
			}
			gotNeg, err := decodeBinaryParam(oid, put64(math.MinInt64))
			if err != nil || gotNeg != "-infinity" {
				t.Fatalf("oid %d -inf = (%v, %v), want (-infinity, nil)", oid, gotNeg, err)
			}
			// Valid PG max timestamp (294276-12-31 23:59:59.999999) exceeds
			// math.MaxInt64 - postgresEpochMicros and must decode cleanly as text
			// without int64 overflow!
			gotMax, err := decodeBinaryParam(oid, put64(pgMaxTimestampMicrosEnd-1))
			wantMax := "294276-12-31 23:59:59.999999"
			if oid == oidTimestamptz {
				wantMax += "+00"
			}
			if err != nil || gotMax != wantMax {
				t.Fatalf("oid %d max PG timestamp = (%v, %v), want (%q, nil)", oid, gotMax, err, wantMax)
			}
			// Out-of-range PG timestamps must return 22008 without int64 wrap.
			for _, badMicros := range []int64{
				pgMaxTimestampMicrosEnd,
				math.MaxInt64 - 1,
				pgMinTimestampMicros - 1,
			} {
				_, err := decodeBinaryParam(oid, put64(badMicros))
				var we *wireError
				if !errors.As(err, &we) || we.Code != "22008" {
					t.Fatalf("oid %d micros=%d err=%v, want wireError 22008", oid, badMicros, err)
				}
			}
		}

		// Date infinity sentinels & bounds.
		if got, err := decodeBinaryParam(oidDate, put32(math.MaxInt32)); err != nil || got != "infinity" {
			t.Fatalf("date +inf = (%v, %v)", got, err)
		}
		if got, err := decodeBinaryParam(oidDate, put32(math.MinInt32)); err != nil || got != "-infinity" {
			t.Fatalf("date -inf = (%v, %v)", got, err)
		}
		for _, badDays := range []int32{int32(pgMinDateDays - 1), int32(pgMaxDateDaysEnd)} {
			_, err := decodeBinaryParam(oidDate, put32(badDays))
			var we *wireError
			if !errors.As(err, &we) || we.Code != "22008" {
				t.Fatalf("date days=%d err=%v, want wireError 22008", badDays, err)
			}
		}

		// Time bounds: negative and > 86_400_000_000 must fail with 22008 (never clamp!).
		for _, badTime := range []int64{-1, -1_000_000, pgMicrosPerDay + 1, math.MaxInt64} {
			_, err := decodeBinaryParam(oidTime, put64(badTime))
			var we *wireError
			if !errors.As(err, &we) || we.Code != "22008" {
				t.Fatalf("time micros=%d err=%v, want wireError 22008", badTime, err)
			}
			if _, err := formatPGTimeMicros(badTime); !errors.As(err, &we) || we.Code != "22008" {
				t.Fatalf("formatPGTimeMicros(%d) err=%v, want wireError 22008", badTime, err)
			}
		}
		if got, err := decodeBinaryParam(oidTime, put64(pgMicrosPerDay)); err != nil || got != "24:00:00" {
			t.Fatalf("time 24:00:00 = (%v, %v)", got, err)
		}
	})

	t.Run("EncodeTextAndBinaryInfinityAndFarYears", func(t *testing.T) {
		// Text passthrough for infinity & far-future strings from connector.go.
		for _, tc := range []struct {
			oid uint32
			val string
		}{
			{oidDate, "infinity"},
			{oidDate, "-infinity"},
			{oidDate, "5874897-12-31"},
			{oidDate, "4714-11-24 BC"},
			{oidTimestamp, "infinity"},
			{oidTimestamp, "-infinity"},
			{oidTimestamp, "294276-12-31 23:59:59.999999"},
			{oidTimestamptz, "infinity"},
			{oidTimestamptz, "-infinity"},
			{oidTimestamptz, "294276-12-31 23:59:59.999999+00"},
		} {
			gotText, err := encodeTextValue(tc.oid, tc.val)
			if err != nil || string(gotText) != tc.val {
				t.Fatalf("encodeTextValue(%d, %q) = (%q, %v)", tc.oid, tc.val, string(gotText), err)
			}
			gotBin, err := encodeBinaryValue(tc.oid, tc.val)
			if err != nil {
				t.Fatalf("encodeBinaryValue(%d, %q) failed: %v", tc.oid, tc.val, err)
			}
			if tc.oid == oidDate && len(gotBin) != 4 {
				t.Fatalf("binary date len = %d, want 4", len(gotBin))
			}
			if (tc.oid == oidTimestamp || tc.oid == oidTimestamptz) && len(gotBin) != 8 {
				t.Fatalf("binary timestamp len = %d, want 8", len(gotBin))
			}
		}

		// Verify binary sentinel bit patterns.
		posDate, _ := encodeBinaryValue(oidDate, "infinity")
		negDate, _ := encodeBinaryValue(oidDate, "-infinity")
		if int32(binary.BigEndian.Uint32(posDate)) != math.MaxInt32 || int32(binary.BigEndian.Uint32(negDate)) != math.MinInt32 {
			t.Fatalf("date infinity binary mismatch: +inf=%x -inf=%x", posDate, negDate)
		}
		posTS, _ := encodeBinaryValue(oidTimestamp, "infinity")
		negTS, _ := encodeBinaryValue(oidTimestamptz, "-infinity")
		if int64(binary.BigEndian.Uint64(posTS)) != math.MaxInt64 || int64(binary.BigEndian.Uint64(negTS)) != math.MinInt64 {
			t.Fatalf("timestamp infinity binary mismatch: +inf=%x -inf=%x", posTS, negTS)
		}
		// Verify year 294276-12-31 23:59:59.999999 binary value is exact (no int64 wrap).
		maxTS, err := encodeBinaryValue(oidTimestamp, "294276-12-31 23:59:59.999999")
		if err != nil {
			t.Fatalf("encodeBinaryValue(maxTS): %v", err)
		}
		if got := int64(binary.BigEndian.Uint64(maxTS)); got != pgMaxTimestampMicrosEnd-1 {
			t.Fatalf("maxTS binary = %d, want %d", got, pgMaxTimestampMicrosEnd-1)
		}
	})

	t.Run("EndToEndWireInfinityTextAndBinary", func(t *testing.T) {
		ts := startPhase3Server(t, Config{})
		rawConn, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer func() { _ = rawConn.Close() }()
		r := bufio.NewReader(rawConn)
		writeP3Startup(t, rawConn, map[string]string{"user": "postgres", "database": "postgres"})
		readP4UntilReady(t, r)

		// Binary result format for ±infinity date & timestamp[tz].
		writeP4Parse(t, rawConn, "s_inf", "SELECT DATE 'infinity', DATE '-infinity', TIMESTAMP 'infinity', TIMESTAMPTZ '-infinity'")
		var bindBody bytes.Buffer
		bindBody.WriteString("p_inf\x00s_inf\x00")
		_ = binary.Write(&bindBody, binary.BigEndian, int16(0)) // param formats
		_ = binary.Write(&bindBody, binary.BigEndian, int16(0)) // params
		_ = binary.Write(&bindBody, binary.BigEndian, int16(1)) // 1 global result format = binary
		_ = binary.Write(&bindBody, binary.BigEndian, formatBinary)
		writeP3Msg(t, rawConn, 'B', bindBody.Bytes())
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_inf", 0))
		writeP3Msg(t, rawConn, 'S', nil)

		var rowBody []byte
		for {
			typ, body := readP3Msg(t, r)
			if typ == 'E' {
				t.Fatalf("infinity binary query error: %+v", parseWireErrorFields(body))
			}
			if typ == 'D' {
				rowBody = body
			}
			if typ == 'Z' {
				break
			}
		}
		if rowBody == nil {
			t.Fatal("missing DataRow for infinity query")
		}
		// Decode 4 binary columns: int32 Max, int32 Min, int64 Max, int64 Min.
		pos := 2
		readCol := func() []byte {
			n := int(int32(binary.BigEndian.Uint32(rowBody[pos : pos+4])))
			pos += 4
			out := rowBody[pos : pos+n]
			pos += n
			return out
		}
		if got := int32(binary.BigEndian.Uint32(readCol())); got != math.MaxInt32 {
			t.Fatalf("+inf date wire = %d, want MaxInt32", got)
		}
		if got := int32(binary.BigEndian.Uint32(readCol())); got != math.MinInt32 {
			t.Fatalf("-inf date wire = %d, want MinInt32", got)
		}
		if got := int64(binary.BigEndian.Uint64(readCol())); got != math.MaxInt64 {
			t.Fatalf("+inf timestamp wire = %d, want MaxInt64", got)
		}
		if got := int64(binary.BigEndian.Uint64(readCol())); got != math.MinInt64 {
			t.Fatalf("-inf timestamptz wire = %d, want MinInt64", got)
		}
	})
}

// --- WS1-7: txStatus sync after failed COMMIT ---

type mockTxStatusDriverConn struct {
	status byte
	calls  atomic.Int32
}

func (m *mockTxStatusDriverConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unused")
}
func (m *mockTxStatusDriverConn) Close() error              { return nil }
func (m *mockTxStatusDriverConn) Begin() (driver.Tx, error) { return nil, errors.New("unused") }
func (m *mockTxStatusDriverConn) TransactionStatus() byte {
	m.calls.Add(1)
	return m.status
}

func TestWS1TxStatusSyncAfterFailedCommit(t *testing.T) {
	t.Run("ReporterAndFallbackUnit", func(t *testing.T) {
		// Reporter syncs directly when no portal stream is active.
		mc := &mockTxStatusDriverConn{status: txStatusIdle}
		cc := &clientConn{
			driverConn: mc,
			txStatus:   txStatusInTx,
			portals:    make(map[string]*portal),
		}
		cc.updateTxStatusOnError(txStmtInfo{kind: txStmtCommit}, &supersql.Error{Code: "23505", Message: "duplicate"})
		if cc.txStatus != txStatusIdle || mc.calls.Load() != 1 {
			t.Fatalf("with reporter: txStatus=%q calls=%d, want 'I'/1", cc.txStatus, mc.calls.Load())
		}

		// Reporter MUST NOT be called while a portal holds an active rows stream.
		cc.portals["p1"] = &portal{name: "p1", rows: &singleRoleRows{}}
		cc.txStatus = txStatusInTx
		if cc.syncTxStatus() {
			t.Fatal("syncTxStatus unexpectedly ran while portal stream was active")
		}
		if mc.calls.Load() != 1 {
			t.Fatalf("TransactionStatus called %d times while portal active, want 1", mc.calls.Load())
		}

		// Fallback (non-txStatusReporter driver): non-indeterminate COMMIT errors reset to 'I'.
		fb := &clientConn{txStatus: txStatusInTx, portals: make(map[string]*portal)}
		fb.updateTxStatusOnError(txStmtInfo{kind: txStmtCommit}, &supersql.Error{Code: "23505", Message: "deferred unique"})
		if fb.txStatus != txStatusIdle {
			t.Fatalf("fallback failed COMMIT(23505) txStatus = %q, want 'I'", fb.txStatus)
		}

		// Fallback COMMIT AND CHAIN failure enters chained tx 'T'.
		fb.txStatus = txStatusInTx
		fb.updateTxStatusOnError(txStmtInfo{kind: txStmtCommit, chain: true}, &supersql.Error{Code: "23503", Message: "deferred fk"})
		if fb.txStatus != txStatusInTx {
			t.Fatalf("fallback failed COMMIT AND CHAIN(23503) txStatus = %q, want 'T'", fb.txStatus)
		}

		// Fallback COMMIT ErrCommitIndeterminate stays 'E'.
		fb.txStatus = txStatusInTx
		fb.updateTxStatusOnError(txStmtInfo{kind: txStmtCommit}, fmt.Errorf("commit: %w", storage.ErrCommitIndeterminate))
		if fb.txStatus != txStatusFailed {
			t.Fatalf("fallback failed COMMIT(ErrCommitIndeterminate) txStatus = %q, want 'E'", fb.txStatus)
		}
	})

	t.Run("EndToEndDeferredCommitFailureReturnsIdle", func(t *testing.T) {
		ctx := t.Context()
		ts := startPhase3Server(t, Config{})
		conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", ts.addr))
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer func() { _ = conn.Close(ctx) }()

		if _, err := conn.Exec(ctx, `CREATE TABLE ws1_defer (id int PRIMARY KEY, u int UNIQUE DEFERRABLE INITIALLY DEFERRED)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO ws1_defer VALUES (1, 42)`); err != nil {
			t.Fatalf("INSERT 1: %v", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO ws1_defer VALUES (2, 42)`); err != nil {
			t.Fatalf("INSERT 2: %v", err)
		}
		err = tx.Commit(ctx)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("deferred COMMIT err = %v, want 23505", err)
		}
		if got := conn.PgConn().TxStatus(); got != txStatusIdle {
			t.Fatalf("TxStatus after failed deferred COMMIT = %q, want 'I'", got)
		}
		// Subsequent query must succeed immediately (no fabricated 25P02!).
		var one int
		if err := conn.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil || one != 1 {
			t.Fatalf("post-failed-COMMIT SELECT 1 = (%d, %v), want (1, nil)", one, err)
		}
	})

	t.Run("PGWireSideErrorAbortsTxAndCommitRollsBack", func(t *testing.T) {
		ts := startPhase3Server(t, Config{})
		rawConn, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer func() { _ = rawConn.Close() }()
		r := bufio.NewReader(rawConn)
		writeP3Startup(t, rawConn, map[string]string{"user": "postgres", "database": "postgres"})
		readP4UntilReady(t, r)

		writeP3Msg(t, rawConn, 'Q', []byte("CREATE TABLE ws1_abort_tx (id int PRIMARY KEY)\x00"))
		_, errs := readP4UntilReady(t, r)
		if len(errs) != 0 {
			t.Fatalf("CREATE TABLE: %v", errs)
		}

		writeP3Msg(t, rawConn, 'Q', []byte("BEGIN; INSERT INTO ws1_abort_tx VALUES (1)\x00"))
		_, errs = readP4UntilReady(t, r)
		if len(errs) != 0 {
			t.Fatalf("BEGIN/INSERT: %v", errs)
		}

		// Syntax error occurs in pgwire before Transactions marks failure: must transition to 'E'.
		writeP3Msg(t, rawConn, 'Q', []byte("SELEC 1\x00"))
		var statusAfterErr byte
		var sawCode string
		for {
			typ, body := readP3Msg(t, r)
			if typ == 'E' {
				sawCode = parseWireErrorFields(body)['C']
			}
			if typ == 'Z' {
				statusAfterErr = body[0]
				break
			}
		}
		if sawCode != "42601" || statusAfterErr != txStatusFailed {
			t.Fatalf("after pgwire syntax error: code=%q txStatus=%q, want 42601/'E'", sawCode, statusAfterErr)
		}

		// Subsequent command must fail with 25P02 and Sync must keep 'E'.
		writeP3Msg(t, rawConn, 'Q', []byte("INSERT INTO ws1_abort_tx VALUES (2)\x00"))
		_, errs = readP4UntilReady(t, r)
		if !slices.Equal(errs, []string{"25P02"}) {
			t.Fatalf("post-syntax-error INSERT got %v, want [25P02]", errs)
		}

		// COMMIT on pgwire-aborted tx MUST roll back (tag="ROLLBACK", status='I') instead of committing row 1.
		writeP3Msg(t, rawConn, 'Q', []byte("COMMIT\x00"))
		var commitTag string
		var commitStatus byte
		for {
			typ, body := readP3Msg(t, r)
			if typ == 'E' {
				t.Fatalf("COMMIT on aborted tx errored: %+v", parseWireErrorFields(body))
			}
			if typ == 'C' {
				commitTag = strings.TrimSuffix(string(body), "\x00")
			}
			if typ == 'Z' {
				commitStatus = body[0]
				break
			}
		}
		if commitTag != "ROLLBACK" || commitStatus != txStatusIdle {
			t.Fatalf("COMMIT on aborted tx = (tag=%q, status=%q), want (ROLLBACK, 'I')", commitTag, commitStatus)
		}

		// Verify row 1 was rolled back.
		conn, err := pgx.Connect(t.Context(), fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", ts.addr))
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer func() { _ = conn.Close(t.Context()) }()
		var cnt int
		if err := conn.QueryRow(t.Context(), `SELECT count(*) FROM ws1_abort_tx`).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("row count after aborted COMMIT = (%d, %v), want (0, nil)", cnt, err)
		}
	})
}

// --- WS1-11: FIFO notifications & WriteTimeout respected in sendNotification ---

type mockSignalNotifyConn struct {
	mu     sync.Mutex
	queue  []supersql.Notification
	signal chan struct{}
}

func (m *mockSignalNotifyConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (m *mockSignalNotifyConn) Close() error                        { return nil }
func (m *mockSignalNotifyConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (m *mockSignalNotifyConn) NotificationSignal() <-chan struct{} { return m.signal }
func (m *mockSignalNotifyConn) DrainNotifications() []supersql.Notification {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.queue) == 0 {
		return nil
	}
	out := m.queue
	m.queue = nil
	return out
}
func (m *mockSignalNotifyConn) push(n supersql.Notification) {
	m.mu.Lock()
	m.queue = append(m.queue, n)
	m.mu.Unlock()
	select {
	case m.signal <- struct{}{}:
	default:
	}
}

type deadlineRecordingConn struct {
	net.Conn
	mu             sync.Mutex
	writeDeadlines []time.Time
}

func (c *deadlineRecordingConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadlines = append(c.writeDeadlines, t)
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func TestWS1NotificationsFIFOAndWriteTimeout(t *testing.T) {
	t.Run("StrictFIFOWithConcurrentWatcherAndCommandDrain", func(t *testing.T) {
		srvPipe, cliPipe := net.Pipe()
		defer func() {
			_ = srvPipe.Close()
			_ = cliPipe.Close()
		}()
		sc := &mockSignalNotifyConn{signal: make(chan struct{}, 1)}
		srv, err := NewServer(&supersql.Connector{}, Config{WriteTimeout: -1})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		cc := srv.newClientConn(srvPipe, "127.0.0.1")
		cc.driverConn = sc

		const total = 200
		received := make([]string, 0, total)
		readDone := make(chan error, 1)
		go func() {
			r := bufio.NewReader(cliPipe)
			for len(received) < total {
				typ, err := r.ReadByte()
				if err != nil {
					readDone <- err
					return
				}
				var lenBuf [4]byte
				if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
					readDone <- err
					return
				}
				body := make([]byte, int(binary.BigEndian.Uint32(lenBuf[:]))-4)
				if _, err := io.ReadFull(r, body); err != nil {
					readDone <- err
					return
				}
				if typ != 'A' {
					readDone <- fmt.Errorf("unexpected frame %q", typ)
					return
				}
				_, next, ok := readCString(body, 4)
				if !ok {
					readDone <- errors.New("bad channel cstring")
					return
				}
				payload, _, ok := readCString(body, next)
				if !ok {
					readDone <- errors.New("bad payload cstring")
					return
				}
				received = append(received, payload)
			}
			readDone <- nil
		}()

		watchStop := make(chan struct{})
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			for {
				if err := cc.drainDriverNotificationsLocked(sc, true); err != nil {
					return
				}
				select {
				case <-watchStop:
					return
				case <-sc.NotificationSignal():
				}
			}
		}()

		for i := range total {
			sc.push(supersql.Notification{Channel: "ch", Payload: fmt.Sprintf("%04d", i), PID: 1})
			if i%3 == 0 {
				if err := cc.drainDriverNotifications(); err != nil {
					t.Fatalf("drainDriverNotifications: %v", err)
				}
				if err := cc.flush(); err != nil {
					t.Fatalf("flush: %v", err)
				}
			}
		}
		if err := cc.drainDriverNotificationsLocked(sc, true); err != nil {
			t.Fatalf("final drain: %v", err)
		}

		select {
		case err := <-readDone:
			if err != nil {
				t.Fatalf("reader error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for FIFO notifications")
		}
		close(watchStop)
		<-watchDone

		for i := range total {
			want := fmt.Sprintf("%04d", i)
			if received[i] != want {
				t.Fatalf("FIFO violation at index %d: got %q, want %q", i, received[i], want)
			}
		}
	})

	t.Run("SendNotificationRespectsConfiguredWriteTimeout", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			cfgTimeout  time.Duration
			wantMin     time.Duration
			wantNoLimit bool
		}{
			{"LargerThan2sNotClamped", 5 * time.Second, 3 * time.Second, false},
			{"DisabledWriteTimeout", -1, 0, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srvPipe, cliPipe := net.Pipe()
				defer func() {
					_ = srvPipe.Close()
					_ = cliPipe.Close()
				}()
				rec := &deadlineRecordingConn{Conn: srvPipe}
				srv, err := NewServer(&supersql.Connector{}, Config{WriteTimeout: tc.cfgTimeout})
				if err != nil {
					t.Fatalf("NewServer: %v", err)
				}
				cc := srv.newClientConn(rec, "127.0.0.1")

				go func() {
					_, _ = io.Copy(io.Discard, cliPipe)
				}()

				before := time.Now()
				if err := cc.sendNotification(Notification{PID: 1, Channel: "c", Payload: "p"}); err != nil {
					t.Fatalf("sendNotification: %v", err)
				}
				rec.mu.Lock()
				deadlines := slices.Clone(rec.writeDeadlines)
				rec.mu.Unlock()

				if tc.wantNoLimit {
					if len(deadlines) != 0 {
						t.Fatalf("expected 0 SetWriteDeadline calls when WriteTimeout<0, got %d", len(deadlines))
					}
					return
				}
				if len(deadlines) < 2 {
					t.Fatalf("expected SetWriteDeadline set+clear, got %d calls", len(deadlines))
				}
				if d := deadlines[0].Sub(before); d < tc.wantMin {
					t.Fatalf("sendNotification deadline offset = %v, want >= %v (was clamped to 2s!)", d, tc.wantMin)
				}
			})
		}
	})
}

// --- WS1-12: Describe probes, startup set_config, binary output format guard ---

func TestWS1DescribeStartupParamsAndBinaryFormatGuard(t *testing.T) {
	t.Run("DescribeDirectAndFallbackProbeHelpers", func(t *testing.T) {
		// Token-safe trailing semicolon stripping preserves comments & inner semicolons.
		if got := stripTrailingSemicolonsSQL("SELECT 1; -- comment"); got != "SELECT 1 -- comment" {
			t.Fatalf("stripTrailingSemicolonsSQL comment = %q", got)
		}
		if got := stripTrailingSemicolonsSQL("SELECT ';'; -- semi;"); got != "SELECT ';' -- semi;" {
			t.Fatalf("stripTrailingSemicolonsSQL string+comment = %q", got)
		}

		// Direct describe preserves SELECT with comment, CTEs, DML RETURNING, strips FOR UPDATE, excludes FETCH.
		for _, sql := range []string{
			"SELECT 1; -- comment",
			"WITH x AS (INSERT INTO t VALUES ($1) RETURNING id) SELECT * FROM x",
			"UPDATE a SET v = b.v FROM b WHERE a.id = b.id RETURNING a.id, b.name",
			"DELETE FROM a USING b WHERE a.id = b.id RETURNING a.id, b.name",
			"MERGE INTO a USING b ON a.id = b.id WHEN MATCHED THEN UPDATE SET v = b.v RETURNING a.id, b.name",
		} {
			raw, err := parseSingleStatement(sql)
			if err != nil {
				t.Fatalf("parse(%q): %v", sql, err)
			}
			direct, ok := buildDirectDescribeSQL(raw, sql)
			if !ok || direct != sql {
				t.Fatalf("buildDirectDescribeSQL(%q) = (%q, %v), want original SQL", sql, direct, ok)
			}
		}

		rawForUpd, err := parseSingleStatement("SELECT id FROM t WHERE id = $1 FOR UPDATE")
		if err != nil {
			t.Fatalf("parse FOR UPDATE: %v", err)
		}
		directForUpd, ok := buildDirectDescribeSQL(rawForUpd, "SELECT id FROM t WHERE id = $1 FOR UPDATE")
		if !ok || strings.Contains(strings.ToUpper(directForUpd), "FOR UPDATE") {
			t.Fatalf("buildDirectDescribeSQL(FOR UPDATE) = (%q, %v), locking clause not stripped", directForUpd, ok)
		}

		// Nested CTE and subquery FOR UPDATE must also be stripped without mutating caller AST.
		for _, nestedSQL := range []string{
			"WITH c AS (SELECT id FROM t FOR UPDATE) SELECT * FROM c",
			"SELECT * FROM (SELECT id FROM t FOR UPDATE) sub",
		} {
			nestedRaw, err := parseSingleStatement(nestedSQL)
			if err != nil {
				t.Fatalf("parse(%q): %v", nestedSQL, err)
			}
			directNested, ok := buildDirectDescribeSQL(nestedRaw, nestedSQL)
			if !ok || strings.Contains(strings.ToUpper(directNested), "FOR UPDATE") {
				t.Fatalf("buildDirectDescribeSQL(%q) = (%q, %v), nested FOR UPDATE not stripped", nestedSQL, directNested, ok)
			}
			_, fallbackNested, ok := buildDescribeProbe(nestedRaw, nestedSQL)
			if !ok || strings.Contains(strings.ToUpper(fallbackNested), "FOR UPDATE") {
				t.Fatalf("buildDescribeProbe(%q) = (%q, %v), nested FOR UPDATE not stripped", nestedSQL, fallbackNested, ok)
			}
		}

		rawFetch, err := parseSingleStatement("FETCH 1 FROM c1")
		if err != nil {
			t.Fatalf("parse FETCH: %v", err)
		}
		if _, ok := buildDirectDescribeSQL(rawFetch, "FETCH 1 FROM c1"); ok {
			t.Fatal("buildDirectDescribeSQL unexpectedly accepted FETCH")
		}

		// Fallback buildDescribeProbe includes FROM/USING/SourceRelation for DML RETURNING.
		for _, tc := range []struct {
			sql      string
			wantFrom string
		}{
			{"UPDATE a SET v = b.v FROM b WHERE a.id = b.id RETURNING a.id, b.name", "b"},
			{"DELETE FROM a USING b WHERE a.id = b.id RETURNING a.id, b.name", "b"},
			{"MERGE INTO a USING b ON a.id = b.id WHEN MATCHED THEN UPDATE SET v = b.v RETURNING a.id, b.name", "b"},
		} {
			raw, err := parseSingleStatement(tc.sql)
			if err != nil {
				t.Fatalf("parse(%q): %v", tc.sql, err)
			}
			_, probe, ok := buildDescribeProbe(raw, tc.sql)
			if !ok || !strings.Contains(strings.ToLower(probe), tc.wantFrom) {
				t.Fatalf("buildDescribeProbe(%q) = (%q, %v), missing joined relation %q", tc.sql, probe, ok, tc.wantFrom)
			}
			if _, err := parseSingleStatement(probe); err != nil {
				t.Fatalf("fallback probe %q does not parse: %v", probe, err)
			}
		}

		// Fallback buildDescribeProbe handles "SELECT 1; -- comment" without syntax error.
		rawSemiComment, err := parseSingleStatement("SELECT 1; -- comment")
		if err != nil {
			t.Fatalf("parse semi comment: %v", err)
		}
		_, probeSemi, ok := buildDescribeProbe(rawSemiComment, "SELECT 1; -- comment")
		if !ok {
			t.Fatal("buildDescribeProbe(SELECT 1; -- comment) returned ok=false")
		}
		if _, err := parseSingleStatement(probeSemi); err != nil {
			t.Fatalf("fallback probe %q failed to parse: %v", probeSemi, err)
		}
	})

	t.Run("EndToEndDescribeCommentCTEAndJoinedReturning", func(t *testing.T) {
		ctx := t.Context()
		ts := startPhase3Server(t, Config{})
		conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", ts.addr))
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer func() { _ = conn.Close(ctx) }()

		for _, ddl := range []string{
			`CREATE TABLE ws1_a (id int PRIMARY KEY, v int)`,
			`CREATE TABLE ws1_b (id int PRIMARY KEY, v int, tag text)`,
			`INSERT INTO ws1_a VALUES (1, 10), (2, 20)`,
			`INSERT INTO ws1_b VALUES (1, 100, 'alpha'), (2, 200, 'beta')`,
		} {
			if _, err := conn.Exec(ctx, ddl); err != nil {
				t.Fatalf("setup %q: %v", ddl, err)
			}
		}

		var v int
		if err := conn.QueryRow(ctx, "SELECT 42; -- trailing comment").Scan(&v); err != nil || v != 42 {
			t.Fatalf("SELECT 42; -- comment = (%d, %v)", v, err)
		}

		var cteID int
		if err := conn.QueryRow(ctx, "WITH ins AS (INSERT INTO ws1_a VALUES ($1, $2) RETURNING id) SELECT id FROM ins", 3, 30).Scan(&cteID); err != nil || cteID != 3 {
			t.Fatalf("data-modifying CTE = (%d, %v)", cteID, err)
		}

		var updID int
		var updTag string
		if err := conn.QueryRow(ctx, "UPDATE ws1_a SET v = ws1_b.v FROM ws1_b WHERE ws1_a.id = ws1_b.id AND ws1_a.id = $1 RETURNING ws1_a.id, ws1_b.tag", 1).Scan(&updID, &updTag); err != nil || updID != 1 || updTag != "alpha" {
			t.Fatalf("UPDATE FROM RETURNING = (%d, %q, %v)", updID, updTag, err)
		}

		var delID int
		var delTag string
		if err := conn.QueryRow(ctx, "DELETE FROM ws1_a USING ws1_b WHERE ws1_a.id = ws1_b.id AND ws1_a.id = $1 RETURNING ws1_a.id, ws1_b.tag", 2).Scan(&delID, &delTag); err != nil || delID != 2 || delTag != "beta" {
			t.Fatalf("DELETE USING RETURNING = (%d, %q, %v)", delID, delTag, err)
		}
	})

	t.Run("StartupParamsSetConfigSearchPathAndInvalidTimeZone", func(t *testing.T) {
		ctx := t.Context()
		ts := startPhase3Server(t, Config{})

		admin, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", ts.addr))
		if err != nil {
			t.Fatalf("admin Connect: %v", err)
		}
		if _, err := admin.Exec(ctx, `CREATE SCHEMA app_s`); err != nil {
			_ = admin.Close(ctx)
			t.Fatalf("CREATE SCHEMA: %v", err)
		}
		if _, err := admin.Exec(ctx, `CREATE TABLE app_s.items (id int PRIMARY KEY); INSERT INTO app_s.items VALUES (77)`); err != nil {
			_ = admin.Close(ctx)
			t.Fatalf("CREATE TABLE app_s.items: %v", err)
		}
		_ = admin.Close(ctx)

		// Startup with multi-schema search_path + invalid TimeZone (no digits so not a POSIX TZ spec) + valid application_name.
		conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable&search_path=app_s,public&application_name=ws1_client&TimeZone=NoSuch/InvalidZone", ts.addr))
		if err != nil {
			t.Fatalf("Connect with startup params: %v", err)
		}
		defer func() { _ = conn.Close(ctx) }()

		// Invalid TimeZone MUST NOT be falsely advertised; stays UTC!
		if got := conn.PgConn().ParameterStatus("TimeZone"); got != "UTC" {
			t.Fatalf("ParameterStatus(TimeZone) after invalid startup TZ = %q, want \"UTC\"", got)
		}
		if got := conn.PgConn().ParameterStatus("application_name"); got != "ws1_client" {
			t.Fatalf("ParameterStatus(application_name) = %q, want \"ws1_client\"", got)
		}
		// search_path "app_s,public" must resolve app_s.items unqualified!
		var id int
		if err := conn.QueryRow(ctx, `SELECT id FROM items`).Scan(&id); err != nil || id != 77 {
			t.Fatalf("unqualified SELECT from app_s.items with startup search_path = (%d, %v), want (77, nil)", id, err)
		}
	})

	t.Run("BinaryOutputGuardAndNewBinaryCodecs", func(t *testing.T) {
		// Unsupported OIDs MUST fail with 0A000 and NEVER emit text bytes under FormatCode=1.
		for _, unsupportedOID := range []uint32{3904, 99999} {
			if supportsBinaryOutput(unsupportedOID) {
				t.Fatalf("supportsBinaryOutput(%d) = true, want false", unsupportedOID)
			}
			_, err := encodeBinaryValue(unsupportedOID, "ascii-text")
			var we *wireError
			if !errors.As(err, &we) || we.Code != "0A000" {
				t.Fatalf("encodeBinaryValue(%d) = %v, want wireError 0A000", unsupportedOID, err)
			}
		}

		// Round-trip timetz, bit/varbit, and interval binary codecs (with explicit wire-byte checks).
		tzBin, err := encodeBinaryValue(oidTimeTZ, "12:34:56.789+02:30")
		if err != nil || len(tzBin) != 12 {
			t.Fatalf("encodeBinaryValue(timetz) = (len=%d, %v)", len(tzBin), err)
		}
		// PG binary timetz encodes timezone offset in seconds WEST of UTC (+02:30 east == -9000 west).
		if gotWest := int32(binary.BigEndian.Uint32(tzBin[8:12])); gotWest != -9000 {
			t.Fatalf("timetz binary secondsWest = %d, want -9000", gotWest)
		}
		tzDec, err := decodeBinaryParam(oidTimeTZ, tzBin)
		if err != nil || tzDec != "12:34:56.789+02:30" {
			t.Fatalf("decodeBinaryParam(timetz) = (%v, %v)", tzDec, err)
		}

		// Timestamptz top-second boundary (pgMaxGoTimestamptzMicros+1) decodes as text so
		// connector.go never rejects it with 22008; min BC timestamptz in west-of-UTC TZ encodes cleanly.
		var topSecRaw [8]byte
		binary.BigEndian.PutUint64(topSecRaw[:], uint64(pgMaxGoTimestamptzMicros+1))
		topSecVal, err := decodeBinaryParam(oidTimestamptz, topSecRaw[:])
		if err != nil {
			t.Fatalf("decodeBinaryParam(oidTimestamptz, topSec) err = %v", err)
		}
		if _, isStr := topSecVal.(string); !isStr {
			t.Fatalf("topSec timestamptz returned %T, want string fallback", topSecVal)
		}
		minWestBin, err := encodeBinaryValue(oidTimestamptz, "4714-11-23 19:00:00-05 BC")
		if err != nil {
			t.Fatalf("encodeBinaryValue(min BC timestamptz west-of-UTC): %v", err)
		}
		if got := int64(binary.BigEndian.Uint64(minWestBin)); got != pgMinTimestampMicros {
			t.Fatalf("min BC timestamptz west-of-UTC = %d, want %d", got, pgMinTimestampMicros)
		}

		bitBin, err := encodeBinaryValue(oidVarbit, "10110")
		if err != nil {
			t.Fatalf("encodeBinaryValue(varbit): %v", err)
		}
		bitDec, err := decodeBinaryParam(oidVarbit, bitBin)
		if err != nil || bitDec != "10110" {
			t.Fatalf("decodeBinaryParam(varbit) = (%v, %v)", bitDec, err)
		}

		// Interval binary codec: all 4 IntervalStyles, mixed-sign explicit '+', and finite MinInt64 micros.
		ivBin, err := encodeBinaryValue(oidInterval, "1 year 2 mons 3 days 04:05:06.125")
		if err != nil || len(ivBin) != 16 {
			t.Fatalf("encodeBinaryValue(interval) = (len=%d, %v)", len(ivBin), err)
		}
		ivDec, err := decodeBinaryParam(oidInterval, ivBin)
		if err != nil || ivDec != "1 year 2 mons 3 days 04:05:06.125" {
			t.Fatalf("decodeBinaryParam(interval) = (%v, %v)", ivDec, err)
		}
		for _, tc := range []struct {
			in      string
			micros  int64
			days    int32
			months  int32
			wantDec string
		}{
			{"PT0S", 0, 0, 0, "00:00:00"},
			{"P1Y2M3DT4H5M6.125S", 4*3_600_000_000 + 5*60_000_000 + 6_125_000, 3, 14, "1 year 2 mons 3 days 04:05:06.125"},
			{"P-1DT2H", 2 * 3_600_000_000, -1, 0, "-1 day +02:00:00"},
			{"0", 0, 0, 0, "00:00:00"},
			{"-1-2", 0, 0, -14, "-1 year -2 mons"},
			{"-3 4:05:06", -(4*3_600_000_000 + 5*60_000_000 + 6_000_000), -3, 0, "-3 days -04:05:06"},
			{"+1-2 -3 +4:05:06", 4*3_600_000_000 + 5*60_000_000 + 6_000_000, -3, 14, "1 year 2 mons -3 days +04:05:06"},
			{"@ 0", 0, 0, 0, "00:00:00"},
			{"@ 1 day 2.5 secs ago", -2_500_000, -1, 0, "-1 day -00:00:02.5"},
			{"-2562047788:00:54.775808", math.MinInt64, 0, 0, "-2562047788:00:54.775808"},
			{"-1 2562047788:00:54.775808", math.MinInt64, -1, 0, "-1 day -2562047788:00:54.775808"},
			{"@ 2562047788 hours 54.775808 secs ago", math.MinInt64, 0, 0, "-2562047788:00:54.775808"},
		} {
			enc, err := encodeBinaryValue(oidInterval, tc.in)
			if err != nil {
				t.Fatalf("encodeBinaryValue(oidInterval, %q) err = %v", tc.in, err)
			}
			gotMicros := int64(binary.BigEndian.Uint64(enc[0:8]))
			gotDays := int32(binary.BigEndian.Uint32(enc[8:12]))
			gotMonths := int32(binary.BigEndian.Uint32(enc[12:16]))
			if gotMicros != tc.micros || gotDays != tc.days || gotMonths != tc.months {
				t.Fatalf("encodeBinaryValue(oidInterval, %q) = (%d, %d, %d), want (%d, %d, %d)",
					tc.in, gotMicros, gotDays, gotMonths, tc.micros, tc.days, tc.months)
			}
			dec, err := decodeBinaryParam(oidInterval, enc)
			if err != nil || dec != tc.wantDec {
				t.Fatalf("decodeBinaryParam(oidInterval, %q) = (%v, %v), want (%q, nil)", tc.in, dec, err, tc.wantDec)
			}
		}
		for _, badInterval := range []string{"01:02:03.123456xyz", "-+1:00:00", "01:02:03.+5", "2562047788:00:54.775808"} {
			if _, err := encodeBinaryValue(oidInterval, badInterval); err == nil {
				t.Fatalf("encodeBinaryValue(oidInterval, %q) succeeded, want error", badInterval)
			}
		}
		for _, badTime := range []string{"01:02:03.123456xyz", "01:02:03.+5"} {
			if _, err := parsePGTimeMicros(badTime); err == nil {
				t.Fatalf("parsePGTimeMicros(%q) succeeded, want error", badTime)
			}
		}

		// End-to-end raw wire check: requesting FormatCode=1 on custom ENUM returns 0A000 instead of text-as-binary.
		ts := startPhase3Server(t, Config{})
		rawConn, err := net.Dial("tcp", ts.addr)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer func() { _ = rawConn.Close() }()
		r := bufio.NewReader(rawConn)
		writeP3Startup(t, rawConn, map[string]string{"user": "postgres", "database": "postgres"})
		readP4UntilReady(t, r)

		writeP3Msg(t, rawConn, 'Q', []byte("CREATE TYPE ws1_mood AS ENUM ('happy', 'sad')\x00"))
		_, errs := readP4UntilReady(t, r)
		if len(errs) != 0 {
			t.Fatalf("CREATE TYPE: %v", errs)
		}

		writeP4Parse(t, rawConn, "s_enum", "SELECT 'happy'::ws1_mood")
		writeP3Msg(t, rawConn, 'D', []byte("Ss_enum\x00"))
		var bindBody bytes.Buffer
		bindBody.WriteString("p_enum\x00s_enum\x00")
		_ = binary.Write(&bindBody, binary.BigEndian, int16(0)) // param formats
		_ = binary.Write(&bindBody, binary.BigEndian, int16(0)) // params
		_ = binary.Write(&bindBody, binary.BigEndian, int16(1)) // binary result format
		_ = binary.Write(&bindBody, binary.BigEndian, formatBinary)
		writeP3Msg(t, rawConn, 'B', bindBody.Bytes())
		writeP3Msg(t, rawConn, 'E', makeExecMsg("p_enum", 0))
		writeP3Msg(t, rawConn, 'S', nil)

		_, errCodes := readP4UntilReady(t, r)
		if !slices.Equal(errCodes, []string{"0A000"}) {
			t.Fatalf("binary FormatCode=1 on custom enum got errCodes=%v, want [0A000]", errCodes)
		}
	})
}

// --- WS1-18: 32-bit int overflow checks & SCRAM deterministic dummy salt ---

func TestWS1OverflowBoundsAndSCRAMDummySalt(t *testing.T) {
	t.Run("HandleBindAndArrayElemMaxInt32NoPanic", func(t *testing.T) {
		cc := &clientConn{
			stmts:   map[string]*preparedStmt{"s1": {name: "s1", sql: "SELECT $1"}},
			portals: make(map[string]*portal),
		}
		var body bytes.Buffer
		body.WriteString("p1\x00s1\x00")
		_ = binary.Write(&body, binary.BigEndian, int16(0)) // param formats
		_ = binary.Write(&body, binary.BigEndian, int16(1)) // 1 param
		_ = binary.Write(&body, binary.BigEndian, int32(math.MaxInt32))
		err := cc.handleBind(t.Context(), body.Bytes())
		var we *wireError
		if !errors.As(err, &we) || we.Code != "08P01" {
			t.Fatalf("handleBind(MaxInt32) = %v, want wireError 08P01", err)
		}

		// streamBinaryArrayElem with elemLen = MaxInt32 must fail without slice panic.
		var raw [8]byte
		binary.BigEndian.PutUint32(raw[0:4], uint32(math.MaxInt32))
		pos := 0
		var sb strings.Builder
		if err := streamBinaryArrayElem(&sb, oidText, raw[:], &pos, maxBinaryArrayTextBytes); err == nil {
			t.Fatal("streamBinaryArrayElem(MaxInt32) returned nil, want error")
		}
	})

	t.Run("SCRAMUnknownUserDeterministicSaltAcrossAttempts", func(t *testing.T) {
		ts := startPhase3Server(t, Config{
			PasswordLookup: func(_ context.Context, user, _ string) (string, error) {
				if user == "postgres" {
					return "secret", nil
				}
				return "", errors.New("not found")
			},
		})

		fetchSalt := func(user string) string {
			t.Helper()
			rawConn, err := net.Dial("tcp", ts.addr)
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer func() { _ = rawConn.Close() }()
			r := bufio.NewReader(rawConn)
			writeP3Startup(t, rawConn, map[string]string{"user": user, "database": "postgres"})
			_ = rawConn.SetReadDeadline(time.Now().Add(2 * time.Second))
			typ, body := readP3Msg(t, r)
			if typ != 'R' || int32(binary.BigEndian.Uint32(body[0:4])) != authTypeSASL {
				t.Fatalf("expected authTypeSASL, got %q", typ)
			}
			var initResp bytes.Buffer
			initResp.WriteString("SCRAM-SHA-256\x00")
			cf := "n,,n=,r=testnonce123"
			_ = binary.Write(&initResp, binary.BigEndian, int32(len(cf)))
			initResp.WriteString(cf)
			writeP3Msg(t, rawConn, 'p', initResp.Bytes())
			typ, body = readP3Msg(t, r)
			if typ != 'R' || int32(binary.BigEndian.Uint32(body[0:4])) != authTypeSASLContinue {
				t.Fatalf("expected authTypeSASLContinue, got %q", typ)
			}
			for _, part := range strings.Split(string(body[4:]), ",") {
				if strings.HasPrefix(part, "s=") {
					return part[2:]
				}
			}
			t.Fatalf("missing salt in server-first %q", string(body[4:]))
			return ""
		}

		s1 := fetchSalt("ghost_ws1")
		s2 := fetchSalt("ghost_ws1")
		sOther := fetchSalt("other_ghost_ws1")
		if s1 == "" || s1 != s2 {
			t.Fatalf("unknown user salt not stable across attempts: %q vs %q", s1, s2)
		}
		if s1 == sOther {
			t.Fatalf("distinct unknown users got identical salt %q", s1)
		}
	})
}

// --- WS1-20: deadlineConnWriter, appendDataRow buffer reuse, pre-parsed AST hooks ---

type spyParsedDriverConn struct {
	prepareParsedCalls atomic.Int32
	execParsedCalls    atomic.Int32
	queryParsedCalls   atomic.Int32
	fallbackCalls      atomic.Int32
}

type spyDriverStmt struct{}

func (s *spyDriverStmt) Close() error  { return nil }
func (s *spyDriverStmt) NumInput() int { return -1 }
func (s *spyDriverStmt) Exec([]driver.Value) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}
func (s *spyDriverStmt) Query([]driver.Value) (driver.Rows, error) { return &singleRoleRows{}, nil }
func (s *spyDriverStmt) ExecContext(context.Context, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}
func (s *spyDriverStmt) QueryContext(context.Context, []driver.NamedValue) (driver.Rows, error) {
	return &singleRoleRows{}, nil
}

func (c *spyParsedDriverConn) Prepare(string) (driver.Stmt, error) {
	c.fallbackCalls.Add(1)
	return &spyDriverStmt{}, nil
}
func (c *spyParsedDriverConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	c.fallbackCalls.Add(1)
	return &spyDriverStmt{}, nil
}
func (c *spyParsedDriverConn) Close() error              { return nil }
func (c *spyParsedDriverConn) Begin() (driver.Tx, error) { return nil, errors.New("unused") }
func (c *spyParsedDriverConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	c.fallbackCalls.Add(1)
	return driver.RowsAffected(0), nil
}
func (c *spyParsedDriverConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	c.fallbackCalls.Add(1)
	return &singleRoleRows{}, nil
}
func (c *spyParsedDriverConn) PrepareParsedContext(_ context.Context, _ string, parsed *zpgparse.ExtendedParseResult) (driver.Stmt, error) {
	if parsed == nil {
		return nil, errors.New("nil parsed AST")
	}
	c.prepareParsedCalls.Add(1)
	return &spyDriverStmt{}, nil
}
func (c *spyParsedDriverConn) ExecParsedContext(_ context.Context, _ string, parsed *zpgparse.ExtendedParseResult, _ []driver.NamedValue) (driver.Result, error) {
	if parsed == nil {
		return nil, errors.New("nil parsed AST")
	}
	c.execParsedCalls.Add(1)
	return driver.RowsAffected(0), nil
}
func (c *spyParsedDriverConn) QueryParsedContext(_ context.Context, _ string, parsed *zpgparse.ExtendedParseResult, _ []driver.NamedValue) (driver.Rows, error) {
	if parsed == nil {
		return nil, errors.New("nil parsed AST")
	}
	c.queryParsedCalls.Add(1)
	return &singleRoleRows{}, nil
}

func TestWS1HotPathDeadlineWriterBufferReuseAndPreParsedAST(t *testing.T) {
	t.Run("DeadlineOnlyOnSocketFlush", func(t *testing.T) {
		srvPipe, cliPipe := net.Pipe()
		defer func() {
			_ = srvPipe.Close()
			_ = cliPipe.Close()
		}()
		rec := &deadlineRecordingConn{Conn: srvPipe}
		srv, err := NewServer(&supersql.Connector{}, Config{WriteTimeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		cc := srv.newClientConn(rec, "127.0.0.1")

		go func() {
			_, _ = io.Copy(io.Discard, cliPipe)
		}()

		cols := []columnDesc{{Name: "n", TypeOID: oidInt4, TypeSize: 4, TypeMod: -1, FormatCode: formatText}}
		for i := range 100 {
			dest := cc.acquireRowDest(1)
			dest[0] = int64(i)
			if encErr, writeErr := cc.writeDataRow(cols, dest); encErr != nil || writeErr != nil {
				t.Fatalf("writeDataRow %d: enc=%v write=%v", i, encErr, writeErr)
			}
		}

		// All 100 tiny rows fit inside the 16 KiB bufio.Writer -> 0 SetWriteDeadline calls so far!
		rec.mu.Lock()
		beforeFlush := len(rec.writeDeadlines)
		rec.mu.Unlock()
		if beforeFlush != 0 {
			t.Fatalf("expected 0 SetWriteDeadline calls for 100 buffered DataRows, got %d", beforeFlush)
		}

		if err := cc.flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		rec.mu.Lock()
		afterFlush := len(rec.writeDeadlines)
		rec.mu.Unlock()
		if afterFlush != 2 {
			t.Fatalf("expected exactly 2 SetWriteDeadline calls (set+clear) on single socket flush, got %d", afterFlush)
		}
	})

	t.Run("AppendDataRowFormatAndReuse", func(t *testing.T) {
		fields := [][]byte{[]byte("abc"), nil, {}, []byte{0x00, 0xff}}
		var buf []byte
		buf = appendDataRow(buf[:0], fields)
		// Expected: 'D' + len(4 + 2 + (4+3) + 4 + (4+0) + (4+2) = 27) + ncols(4) + fields
		wantLen := uint32(4 + 2 + (4 + 3) + 4 + 4 + (4 + 2))
		if buf[0] != 'D' || binary.BigEndian.Uint32(buf[1:5]) != wantLen || binary.BigEndian.Uint16(buf[5:7]) != 4 {
			t.Fatalf("appendDataRow header mismatch: %x", buf[:7])
		}
		firstCap := cap(buf)
		buf = appendDataRow(buf[:0], fields)
		if cap(buf) != firstCap {
			t.Fatalf("appendDataRow reallocated unnecessarily: cap %d -> %d", firstCap, cap(buf))
		}
		if !bytes.Equal(buf, encodeDataRow(fields)) {
			t.Fatalf("appendDataRow != encodeDataRow")
		}
	})

	t.Run("PreParsedASTPassedToDriver", func(t *testing.T) {
		srvPipe, cliPipe := net.Pipe()
		defer func() {
			_ = srvPipe.Close()
			_ = cliPipe.Close()
		}()
		go func() {
			_, _ = io.Copy(io.Discard, cliPipe)
		}()

		spy := &spyParsedDriverConn{}
		srv, err := NewServer(&supersql.Connector{}, Config{})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		cc := srv.newClientConn(srvPipe, "127.0.0.1")
		cc.driverConn = spy

		if err := cc.handleSimpleQuery(t.Context(), []byte("SELECT 1\x00")); err != nil {
			t.Fatalf("handleSimpleQuery SELECT: %v", err)
		}
		if err := cc.handleSimpleQuery(t.Context(), []byte("SET application_name = 'x'\x00")); err != nil {
			t.Fatalf("handleSimpleQuery SET: %v", err)
		}
		var parseBody bytes.Buffer
		parseBody.WriteString("s_p\x00SELECT 1\x00")
		_ = binary.Write(&parseBody, binary.BigEndian, int16(0))
		if err := cc.handleParse(t.Context(), parseBody.Bytes()); err != nil {
			t.Fatalf("handleParse: %v", err)
		}

		if spy.queryParsedCalls.Load() != 1 || spy.execParsedCalls.Load() != 1 || spy.prepareParsedCalls.Load() != 1 {
			t.Fatalf("parsed calls = (query=%d exec=%d prepare=%d), want (1, 1, 1)",
				spy.queryParsedCalls.Load(), spy.execParsedCalls.Load(), spy.prepareParsedCalls.Load())
		}
		if spy.fallbackCalls.Load() != 0 {
			t.Fatalf("unexpected fallback string calls = %d, want 0", spy.fallbackCalls.Load())
		}
	})
}
