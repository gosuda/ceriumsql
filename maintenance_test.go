package ceriumsql

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"gosuda.org/ceriumsql/clock"
	"gosuda.org/ceriumsql/internal/dataplane/runtime"
	"gosuda.org/ceriumsql/internal/dataplane/storage"
	"gosuda.org/ceriumsql/internal/dataplane/storage/neosepia"
	"gosuda.org/ceriumsql/internal/dataplane/txn"
	"gosuda.org/ceriumsql/internal/locks"
	"gosuda.org/ceriumsql/internal/model"
	"gosuda.org/ceriumsql/internal/testclock"
)

// retentionTestClock positions the deterministic test clock at a fixed instant
// far enough past the epoch that the default 24-hour retention cutoff stays
// inside the positive SI nanosecond range model.Timestamp enforces. The plain
// test clock sits microseconds past the epoch, where every cutoff underflows.
func retentionTestClock() *testclock.Clock {
	clk := newTestClock()
	clk.SetNow(clock.Instant(1_700_000_000_000_000_000))
	return clk
}

// commitSegments returns the published commit segment names of one directory.
func commitSegments(t testing.TB, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(directory, "commits"))
	if err != nil {
		t.Fatalf("read commits directory: %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// runFileNames lists every run file of one directory, including manifests.
func runFileNames(t testing.TB, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(directory, "runs"))
	if err != nil {
		t.Fatalf("read runs directory: %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// runDirectoryBytes reports the resident size of every run file.
func runDirectoryBytes(t testing.TB, directory string) int64 {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(directory, "runs"))
	if err != nil {
		t.Fatalf("read runs directory: %v", err)
	}
	var total int64
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("stat run file %q: %v", entry.Name(), err)
		}
		total += info.Size()
	}
	return total
}

func insertMaintenanceRows(t testing.TB, ctx context.Context, database *Catalog, table string, count int) {
	t.Helper()
	for id := 1; id <= count; id++ {
		if _, err := database.exec(ctx, fmt.Sprintf(`INSERT INTO %s VALUES (%d, %d)`, table, id, id*10), 0); err != nil {
			t.Fatalf("INSERT %d: %v", id, err)
		}
	}
}

// TestMaintenanceLoopBoundsHistory proves Open starts a loop that retires
// published commit segments and obsolete run files while the database stays
// open and readable.
func TestMaintenanceLoopBoundsHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("long end-to-end fixture; run without -short")
	}
	ctx := t.Context()
	directory := testDirectory(t)
	database, err := Open(ctx, OpenOptions{
		Directory: directory, Clock: retentionTestClock(),
		Maintenance: MaintenanceConfig{Interval: MinMaintenanceInterval, WALThreshold: 8, RunThreshold: 8},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			if err := database.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}
	})
	if _, err := database.exec(ctx, `CREATE TABLE maintenance_items (id bigint PRIMARY KEY, value bigint)`, 0); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	insertMaintenanceRows(t, ctx, database, "maintenance_items", 40)

	deadline := time.Now().Add(10 * time.Second)
	var segments []string
	for {
		segments = commitSegments(t, directory)
		if len(segments) < 16 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("maintenance did not bound commits/: %d segments after 10s", len(segments))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := database.MaintenanceError(); err != nil {
		t.Fatalf("maintenance error while running: %v", err)
	}
	selected, err := database.exec(ctx, `SELECT count(*) FROM maintenance_items`, 0)
	if err != nil {
		t.Fatalf("SELECT after maintenance: %v", err)
	}
	if len(selected.Rows) != 1 || selected.Rows[0][0].IntVal != 40 {
		t.Fatalf("maintained rows: %+v", selected.Rows)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	if err := database.MaintenanceError(); err != nil {
		t.Fatalf("maintenance error after Close: %v", err)
	}
}

// TestMaintenanceDisabledLeavesHistory pins the explicit opt-out: with the loop
// disabled nothing retires commit segments.
func TestMaintenanceDisabledLeavesHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("long end-to-end fixture; run without -short")
	}
	ctx := t.Context()
	directory := testDirectory(t)
	database, err := Open(ctx, OpenOptions{
		Directory: directory, Clock: retentionTestClock(),
		Maintenance: MaintenanceConfig{Disabled: true, Interval: MinMaintenanceInterval, WALThreshold: 1, RunThreshold: 1},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	if _, err := database.exec(ctx, `CREATE TABLE disabled_items (id bigint PRIMARY KEY, value bigint)`, 0); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	insertMaintenanceRows(t, ctx, database, "disabled_items", 40)
	time.Sleep(300 * time.Millisecond)
	if segments := commitSegments(t, directory); len(segments) < 40 {
		t.Fatalf("disabled maintenance retired history: %d segments", len(segments))
	}
	if err := database.MaintenanceError(); err != nil {
		t.Fatalf("disabled maintenance reported an error: %v", err)
	}
}

// TestMaintenanceErrorSurfacesFatalFailure proves the fatal path: a maintenance
// failure that a later pass cannot retry stops the loop, is observable from
// MaintenanceError, and is delivered by Close.
func TestMaintenanceErrorSurfacesFatalFailure(t *testing.T) {
	if testing.Short() {
		t.Skip("long end-to-end fixture; run without -short")
	}
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{
		Directory: testDirectory(t), Clock: retentionTestClock(),
		Maintenance: MaintenanceConfig{Interval: MinMaintenanceInterval, WALThreshold: 1, RunThreshold: 1},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil && !errors.Is(err, database.MaintenanceError()) {
			t.Errorf("Close: %v", err)
		}
	})
	if _, err := database.exec(ctx, `CREATE TABLE fatal_items (id bigint PRIMARY KEY)`, 0); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	// Closing the backend underneath the loop makes the next probe report
	// ErrClosed, which the loop treats as fatal.
	if err := database.backend.Close(); err != nil {
		t.Fatalf("backend Close: %v", err)
	}
	var reported error
	deadline := time.Now().Add(10 * time.Second)
	for {
		if reported = database.MaintenanceError(); reported != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fatal maintenance failure was not reported")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := database.Close(); !errors.Is(err, reported) {
		t.Fatalf("Close after a fatal maintenance failure = %v, want %v", err, reported)
	}
}

// TestOpenRejectsInvalidMaintenanceInterval pins the option rejection and the
// absence of side effects: a rejected Open creates no directory.
func TestOpenRejectsInvalidMaintenanceInterval(t *testing.T) {
	for _, interval := range []time.Duration{-time.Second, MinMaintenanceInterval - time.Millisecond} {
		directory := filepath.Join(t.TempDir(), "rejected")
		database, err := Open(t.Context(), OpenOptions{
			Directory: directory, Clock: newTestClock(), Maintenance: MaintenanceConfig{Interval: interval},
		})
		if database != nil {
			if closeErr := database.Close(); closeErr != nil {
				t.Error(closeErr)
			}
			t.Fatalf("Open accepted maintenance interval %s", interval)
		}
		var sqlErr *model.Error
		if !errors.As(err, &sqlErr) || sqlErr.Code != "22023" || sqlErr.Message != "invalid maintenance configuration" {
			t.Fatalf("Open maintenance interval %s = %v, want 22023", interval, err)
		}
		if _, statErr := os.Stat(directory); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("rejected Open created %s: %v", directory, statErr)
		}
	}
	// The boundary value itself is accepted.
	database, err := Open(t.Context(), OpenOptions{
		Directory: testDirectory(t), Clock: newTestClock(),
		Maintenance: MaintenanceConfig{Interval: MinMaintenanceInterval, WALThreshold: 1, RunThreshold: 1},
	})
	if err != nil {
		t.Fatalf("Open at MinMaintenanceInterval: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestMaintenanceSigkillHelper is the child of TestMaintenanceSigkillRecovery.
// It acknowledges every committed row on stdout so the parent can kill it at an
// arbitrary acknowledged boundary.
func TestMaintenanceSigkillHelper(t *testing.T) {
	directory := os.Getenv("CERIUMSQL_MAINTENANCE_SIGKILL_DIRECTORY")
	if directory == "" {
		t.Skip("subprocess helper")
	}
	first, err := strconv.Atoi(os.Getenv("CERIUMSQL_MAINTENANCE_SIGKILL_FIRST"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{
		Directory: directory, Clock: retentionTestClock(),
		Maintenance: MaintenanceConfig{Interval: MinMaintenanceInterval, WALThreshold: 4, RunThreshold: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Error(err)
		}
	}()
	for id := first; ; id++ {
		if _, err := database.exec(ctx, fmt.Sprintf(`INSERT INTO sigkill_items VALUES (%d, %d)`, id, id), 0); err != nil {
			t.Fatalf("INSERT %d: %v", id, err)
		}
		fmt.Printf("acked %d\n", id)
	}
}

// TestMaintenanceSigkillRecovery kills a writer mid-maintenance five times and
// requires every acknowledged row to survive, contiguously, after each reopen.
func TestMaintenanceSigkillRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("long end-to-end fixture; run without -short")
	}
	ctx := t.Context()
	directory := testDirectory(t)
	database, err := Open(ctx, OpenOptions{Directory: directory, Clock: retentionTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := database.exec(ctx, `CREATE TABLE sigkill_items (id bigint PRIMARY KEY, value bigint)`, 0); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	last := 0
	for iteration := 1; iteration <= 5; iteration++ {
		first := last + 1
		command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMaintenanceSigkillHelper$")
		command.Env = append(os.Environ(),
			"CERIUMSQL_MAINTENANCE_SIGKILL_DIRECTORY="+directory,
			"CERIUMSQL_MAINTENANCE_SIGKILL_FIRST="+strconv.Itoa(first),
			"TMPDIR="+t.TempDir(),
		)
		stdout, err := command.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		command.Stderr = os.Stderr
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		reader := bufio.NewReader(stdout)
		acked := first - 1
		for acked-first+1 < 30 {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatalf("iteration %d: writer stopped before 30 acknowledgements: %v", iteration, err)
			}
			value, ok := strings.CutPrefix(strings.TrimSpace(line), "acked ")
			if !ok {
				continue
			}
			acked, err = strconv.Atoi(value)
			if err != nil {
				t.Fatalf("iteration %d: unreadable acknowledgement %q", iteration, line)
			}
		}
		if err := command.Process.Signal(syscall.SIGKILL); err != nil {
			t.Fatalf("iteration %d: kill writer: %v", iteration, err)
		}
		if err := command.Wait(); err == nil {
			t.Fatalf("iteration %d: killed writer exited successfully", iteration)
		}
		// The writer may have committed rows it never acknowledged on stdout, so
		// the reopen reports the true high-water mark for the next iteration.
		last = requireContiguousRows(t, ctx, directory, acked)
	}
}

// requireContiguousRows reopens one directory and requires the surviving rows to
// be exactly ids 1..N with no gap and N >= acknowledged. It returns N.
func requireContiguousRows(t testing.TB, ctx context.Context, directory string, acknowledged int) int {
	t.Helper()
	database, err := Open(ctx, OpenOptions{Directory: directory, Clock: retentionTestClock()})
	if err != nil {
		t.Fatalf("reopen after kill: %v", err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Error(err)
		}
	}()
	outcome, err := database.exec(ctx, `SELECT id FROM sigkill_items ORDER BY id`, 0)
	if err != nil {
		t.Fatalf("SELECT after kill: %v", err)
	}
	if len(outcome.Rows) < acknowledged {
		t.Fatalf("recovered %d rows, want at least the %d acknowledged", len(outcome.Rows), acknowledged)
	}
	for index, row := range outcome.Rows {
		if len(row) != 1 || row[0].IntVal != int64(index+1) {
			t.Fatalf("recovered row %d = %+v, want id %d", index, row, index+1)
		}
	}
	return len(outcome.Rows)
}

// soakInserts bounds the sustained-growth soak. The resident run set holds one
// descriptor per live run file, and a single-row insert publishes about two run
// files, so the workload stops well below the per-process descriptor limit
// (kern.maxfilesperproc is 10240 on macOS). The live run-file count is logged so
// the file-count growth stays visible without exhausting the process.
const soakInserts = 2000

// TestCatalogSoakBoundedGrowth is the env-gated soak: sustained writes through
// sql.DB keep commits/ and runs/ inside fixed bounds, and reopen stays fast.
func TestCatalogSoakBoundedGrowth(t *testing.T) {
	if os.Getenv("CERIUMSQL_SOAK") == "" {
		t.Skip("set CERIUMSQL_SOAK=1 to run the sustained growth soak")
	}
	ctx := t.Context()
	directory := testDirectory(t)
	connector, err := OpenConnector(ctx, OpenOptions{
		Directory: directory, Clock: retentionTestClock(),
		Maintenance: MaintenanceConfig{Interval: MinMaintenanceInterval, WALThreshold: 64, RunThreshold: 64},
	})
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	database := sql.OpenDB(connector)
	if _, err := database.ExecContext(ctx, `CREATE TABLE soak_items (id bigint PRIMARY KEY, value bigint)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var maxSegments, maxRunBytes, maxRunFiles int64
	for id := 1; id <= soakInserts; id++ {
		if _, err := database.ExecContext(ctx, fmt.Sprintf(`INSERT INTO soak_items VALUES (%d, %d)`, id, id)); err != nil {
			t.Fatalf("INSERT %d: %v", id, err)
		}
		if id%1000 != 0 {
			continue
		}
		segments := int64(len(commitSegments(t, directory)))
		runBytes := runDirectoryBytes(t, directory)
		runFiles := int64(len(runFileNames(t, directory)))
		maxSegments = max(maxSegments, segments)
		maxRunBytes = max(maxRunBytes, runBytes)
		maxRunFiles = max(maxRunFiles, runFiles)
		t.Logf("after %d inserts: commits=%d run_files=%d runs_bytes=%d", id, segments, runFiles, runBytes)
	}
	if maxSegments > 256 {
		t.Fatalf("commits/ reached %d segments, want at most 256", maxSegments)
	}
	if maxRunBytes >= 32<<20 {
		t.Fatalf("runs/ reached %d bytes, want less than 32 MiB", maxRunBytes)
	}
	if maxRunFiles > int64(neosepia.DefaultLimits().MaxFiles) {
		t.Fatalf("live run files reached %d, want at most the resident bound %d", maxRunFiles, neosepia.DefaultLimits().MaxFiles)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("sql.DB close: %v", err)
	}
	if err := connector.Close(); err != nil {
		t.Fatalf("Connector close: %v", err)
	}
	started := time.Now()
	reopened, err := Open(ctx, OpenOptions{Directory: directory, Clock: retentionTestClock(), Maintenance: MaintenanceConfig{Disabled: true}})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	elapsed := time.Since(started)
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopen Close: %v", err)
	}
	t.Logf("soak reopen: %s (max commits %d, max run files %d, max runs bytes %d)", elapsed, maxSegments, maxRunFiles, maxRunBytes)
	if elapsed > 5*time.Second {
		t.Fatalf("reopen took %s, want less than 5s", elapsed)
	}
}

func TestPhase7MaintenanceBootstrapTransientClassification(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "sqlstate 40001 model error",
			err:  &model.Error{Code: "40001", Message: "serialization failure"},
			want: true,
		},
		{
			name: "sqlstate 40001 wrapped model error",
			err:  fmt.Errorf("maintenance analyze: %w", &model.Error{Code: "40001", Message: "transaction wounded by an older lock waiter"}),
			want: true,
		},
		{
			name: "sqlstate 40001 exported error",
			err:  &Error{Code: "40001", Message: "could not serialize access"},
			want: true,
		},
		{
			name: "sqlstate 40P01 model error",
			err:  &model.Error{Code: "40P01", Message: "deadlock detected"},
			want: true,
		},
		{
			name: "deadlock sentinel",
			err:  locks.ErrDeadlockDetected,
			want: true,
		},
		{
			name: "wrapped deadlock sentinel",
			err:  fmt.Errorf("maintenance pass: %w", locks.ErrDeadlockDetected),
			want: true,
		},
		{
			name: "sqlstate 55P03 model error",
			err:  &model.Error{Code: "55P03", Message: "could not obtain lock"},
			want: true,
		},
		{
			name: "lock timeout sentinel",
			err:  txn.ErrLockTimeout,
			want: true,
		},
		{
			name: "sqlstate 53300 model error",
			err:  &model.Error{Code: "53300", Message: "too many active transactions"},
			want: true,
		},
		{
			name: "txn manager capacity sentinel",
			err:  txn.ErrManagerCapacity,
			want: true,
		},
		{
			name: "wrapped txn manager capacity sentinel",
			err:  fmt.Errorf("begin maintenance txn: %w", txn.ErrManagerCapacity),
			want: true,
		},
		{
			name: "deadline exceeded remains transient",
			err:  context.DeadlineExceeded,
			want: true,
		},
		{
			name: "snapshot pinned remains transient",
			err:  storage.ErrSnapshotPinned,
			want: true,
		},
		{
			name: "nil error is not transient",
			err:  nil,
			want: false,
		},
		{
			name: "context canceled is fatal",
			err:  context.Canceled,
			want: false,
		},
		{
			name: "wrapped context canceled is fatal",
			err:  fmt.Errorf("maintenance interrupted: %w", context.Canceled),
			want: false,
		},
		{
			name: "corrupt storage is fatal",
			err:  storage.ErrCorruptStorage,
			want: false,
		},
		{
			name: "wrapped corrupt storage is fatal",
			err:  fmt.Errorf("verify run: %w", storage.ErrCorruptStorage),
			want: false,
		},
		{
			name: "invalid encryption key is fatal",
			err:  neosepia.ErrInvalidEncryptionKey,
			want: false,
		},
		{
			name: "closed storage is fatal",
			err:  storage.ErrClosed,
			want: false,
		},
		{
			name: "generic fatal error is not transient",
			err:  errors.New("unrecoverable invariant failure"),
			want: false,
		},
		{
			name: "internal SQLSTATE XX000 is not transient",
			err:  &model.Error{Code: "XX000", Message: "internal error"},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := transientMaintenance(tc.err); got != tc.want {
				t.Fatalf("transientMaintenance(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestPhase7AutoAnalyzeBenignContention(t *testing.T) {
	wounded := errors.Join(
		&model.Error{Code: "40001", Message: "transaction wounded by an older lock waiter"},
		&model.Error{Code: "40001", Message: "transaction wounded by an older lock waiter"},
	)
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "joined 40001 wound-wait", err: wounded, want: true},
		{name: "40P01 deadlock", err: locks.ErrDeadlockDetected, want: true},
		{name: "55P03 lock timeout", err: txn.ErrLockTimeout, want: true},
		{name: "53300 capacity", err: txn.ErrManagerCapacity, want: true},
		{name: "snapshot pinned stays propagated", err: storage.ErrSnapshotPinned, want: false},
		{name: "deadline exceeded stays propagated", err: context.DeadlineExceeded, want: false},
		{name: "corrupt storage not benign", err: storage.ErrCorruptStorage, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := autoAnalyzeBenignContention(tc.err); got != tc.want {
				t.Fatalf("autoAnalyzeBenignContention(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestPhase7MaintenanceBootstrapConcurrentOpenQueriesAndCursors(t *testing.T) {
	ctx := t.Context()
	catalog, err := Open(ctx, OpenOptions{
		Directory:   testDirectory(t),
		Clock:       newTestClock(),
		Parallelism: 1,
		Maintenance: MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	db := sql.OpenDB(NewConnectorWithCatalog(catalog))
	t.Cleanup(func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("db.Close: %v", closeErr)
		}
	})
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(64)

	if _, err := db.ExecContext(ctx, `CREATE TABLE p7_items (id bigint PRIMARY KEY, val text)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for id := 1; id <= 10; id++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO p7_items (id, val) VALUES ($1, $2)`, id, fmt.Sprintf("v-%d", id)); err != nil {
			t.Fatalf("INSERT %d: %v", id, err)
		}
	}

	const concurrent = 24
	txs := make([]*sql.Tx, 0, concurrent)
	defer func() {
		for _, tx := range txs {
			_ = tx.Rollback()
		}
	}()

	// Hold 24 concurrent open transactions with active cursors simultaneously.
	// Each cursor allocates runtime query task groups; with Parallelism=1 the
	// old max(16, parallelism*4) cap rejected admission with SQLSTATE 53200.
	for i := range concurrent {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx[%d]: %v (SQLSTATE=%q)", i, err, SQLState(err))
		}
		txs = append(txs, tx)

		cursorName := fmt.Sprintf("p7_cur_%d", i)
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DECLARE %s CURSOR FOR SELECT id, val FROM p7_items ORDER BY id`, cursorName)); err != nil {
			t.Fatalf("DECLARE %s: %v (SQLSTATE=%q)", cursorName, err, SQLState(err))
		}
		var id int64
		var val string
		if err := tx.QueryRowContext(ctx, fmt.Sprintf(`FETCH 1 FROM %s`, cursorName)).Scan(&id, &val); err != nil {
			t.Fatalf("FETCH %s: %v (SQLSTATE=%q)", cursorName, err, SQLState(err))
		}
		if id != 1 || val != "v-1" {
			t.Fatalf("FETCH %s = (%d, %q), want (1, %q)", cursorName, id, val, "v-1")
		}
	}

	// While all 24 cursors stay open, also open 24 concurrent streaming queries.
	openRows := make([]*sql.Rows, 0, concurrent)
	defer func() {
		for _, rows := range openRows {
			_ = rows.Close()
		}
	}()
	for i := range concurrent {
		rows, err := db.QueryContext(ctx, `SELECT id, val FROM p7_items ORDER BY id`)
		if err != nil {
			t.Fatalf("QueryContext[%d]: %v (SQLSTATE=%q)", i, err, SQLState(err))
		}
		openRows = append(openRows, rows)
		if !rows.Next() {
			t.Fatalf("QueryContext[%d] returned no first row: %v", i, rows.Err())
		}
		var id int64
		var val string
		if err := rows.Scan(&id, &val); err != nil {
			t.Fatalf("Scan[%d]: %v", i, err)
		}
		if id != 1 || val != "v-1" {
			t.Fatalf("QueryContext[%d] first row = (%d, %q), want (1, %q)", i, id, val, "v-1")
		}
	}

	// Drain and close all open result sets and cursors cleanly.
	for i, rows := range openRows {
		count := 1
		for rows.Next() {
			count++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows[%d].Err: %v", i, err)
		}
		if count != 10 {
			t.Fatalf("rows[%d] count = %d, want 10", i, count)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("rows[%d].Close: %v", i, err)
		}
	}
	openRows = nil

	for i, tx := range txs {
		if err := tx.Commit(); err != nil {
			t.Fatalf("tx[%d].Commit: %v", i, err)
		}
	}
	txs = nil
}

func TestPhase7MaintenanceBootstrapMaxGroupsScalesWithMaxTransactions(t *testing.T) {
	ctx := t.Context()
	catalog, err := Open(ctx, OpenOptions{
		Directory:       testDirectory(t),
		Clock:           newTestClock(),
		Parallelism:     1,
		MaxTransactions: 300,
		Maintenance:     MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := catalog.Close(); closeErr != nil {
			t.Errorf("catalog.Close: %v", closeErr)
		}
	})

	// MaxTransactions=300 => maxGroups >= max(1024, 300*4, 1*4) = 1200.
	// Verify more than 1024 concurrent task groups are admitted without 53200.
	const wantGroups = 1100
	groups := make([]*runtime.Group, 0, wantGroups)
	defer func() {
		for _, g := range groups {
			_ = g.Close()
		}
	}()
	for i := range wantGroups {
		g, err := catalog.pool.NewGroup(ctx)
		if err != nil {
			t.Fatalf("NewGroup[%d]: %v (SQLSTATE=%q)", i, err, SQLState(err))
		}
		groups = append(groups, g)
	}
}
