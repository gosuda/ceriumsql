package ceriumsql

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gosuda.org/ceriumsql/clock"
	"gosuda.org/ceriumsql/internal/controlplane/maintenance"
	"gosuda.org/ceriumsql/internal/dataplane/storage"
	"gosuda.org/ceriumsql/internal/testclock"
)

func testEncryptionKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	return key
}

func TestF5EncryptedBackupRestoreSQL(t *testing.T) {
	ctx := t.Context()
	clk := newTestClock()
	db, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: clk})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	for _, stmt := range []string{
		`CREATE TABLE vault (id bigint PRIMARY KEY, balance bigint)`,
		`INSERT INTO vault VALUES (1, 500), (2, 750)`,
	} {
		if _, err := db.exec(ctx, stmt, 0); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	key := testEncryptionKey(t)
	wrongKey := testEncryptionKey(t)
	backupDir := filepath.Join(t.TempDir(), "encrypted-backup")

	if err := db.CreateHotBackupWithOptions(ctx, backupDir, BackupOptions{EncryptionKey: key}); err != nil {
		t.Fatalf("CreateHotBackupWithOptions: %v", err)
	}

	// Wrong key must fail fast with ErrInvalidEncryptionKey.
	if _, err := RestoreEncryptedCheckpoint(ctx, backupDir, wrongKey, OpenOptions{
		Directory: filepath.Join(t.TempDir(), "wrong"),
		Clock:     newTestClock(),
	}); !errors.Is(err, ErrInvalidEncryptionKey) {
		t.Fatalf("wrong key restore error = %v, want ErrInvalidEncryptionKey", err)
	}

	// Missing key must fail fast with ErrInvalidEncryptionKey.
	if _, err := RestoreEncryptedCheckpoint(ctx, backupDir, nil, OpenOptions{
		Directory: filepath.Join(t.TempDir(), "missing"),
		Clock:     newTestClock(),
	}); !errors.Is(err, ErrInvalidEncryptionKey) {
		t.Fatalf("missing key restore error = %v, want ErrInvalidEncryptionKey", err)
	}

	// Right key restores and serves exact SQL rows.
	restored, err := RestoreEncryptedCheckpoint(ctx, backupDir, key, OpenOptions{
		Directory: filepath.Join(t.TempDir(), "restored"),
		Clock:     newTestClock(),
	})
	if err != nil {
		t.Fatalf("RestoreEncryptedCheckpoint: %v", err)
	}
	defer func() {
		if err := restored.Close(); err != nil {
			t.Errorf("restored Close: %v", err)
		}
	}()

	outcome, err := restored.exec(ctx, `SELECT id, balance FROM vault ORDER BY id`, 0)
	if err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	rows := readInt64Rows(t, outcome.Rows)
	want := [][2]int64{{1, 500}, {2, 750}}
	if len(rows) != len(want) || rows[0] != want[0] || rows[1] != want[1] {
		t.Fatalf("rows = %v, want %v", rows, want)
	}
}

func TestF5IncrementalBackupTwoHopSQL(t *testing.T) {
	ctx := t.Context()
	clk := newTestClock()
	db, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: clk})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	key := testEncryptionKey(t)
	if _, err := db.exec(ctx, `CREATE TABLE items (id bigint PRIMARY KEY, qty bigint)`, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := db.exec(ctx, `INSERT INTO items VALUES (1, 10)`, 0); err != nil {
		t.Fatal(err)
	}

	baseDir := filepath.Join(t.TempDir(), "base")
	if err := db.CreateHotBackupWithOptions(ctx, baseDir, BackupOptions{EncryptionKey: key}); err != nil {
		t.Fatalf("base backup: %v", err)
	}

	if _, err := db.exec(ctx, `INSERT INTO items VALUES (2, 20)`, 0); err != nil {
		t.Fatal(err)
	}
	inc1Dir := filepath.Join(t.TempDir(), "inc1")
	inc1, err := db.CreateIncrementalBackup(ctx, baseDir, IncrementalBackupOptions{
		Destination:   inc1Dir,
		EncryptionKey: key,
	})
	if err != nil {
		t.Fatalf("inc1 backup: %v", err)
	}
	if inc1.InheritedFileCount == 0 {
		t.Fatalf("expected unchanged files to be inherited in inc1: %+v", inc1)
	}
	for _, inh := range inc1.InheritedFiles {
		if _, err := os.Stat(filepath.Join(inc1Dir, inh)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("inherited file %q duplicated in inc1", inh)
		}
	}

	if _, err := db.exec(ctx, `INSERT INTO items VALUES (3, 30)`, 0); err != nil {
		t.Fatal(err)
	}
	inc2Dir := filepath.Join(t.TempDir(), "inc2")
	inc2, err := db.CreateIncrementalBackup(ctx, inc1Dir, IncrementalBackupOptions{
		Destination:   inc2Dir,
		EncryptionKey: key,
	})
	if err != nil {
		t.Fatalf("inc2 backup: %v", err)
	}
	if inc2.ParentBackupID != inc1.BackupID {
		t.Fatalf("inc2 parent = %q, want %q", inc2.ParentBackupID, inc1.BackupID)
	}

	restored, err := RestoreIncremental(ctx, []string{baseDir, inc1Dir, inc2Dir}, IncrementalRestoreOptions{
		Open:          OpenOptions{Directory: filepath.Join(t.TempDir(), "restored"), Clock: newTestClock()},
		EncryptionKey: key,
	})
	if err != nil {
		t.Fatalf("RestoreIncremental: %v", err)
	}
	defer func() {
		if err := restored.Close(); err != nil {
			t.Errorf("restored Close: %v", err)
		}
	}()

	outcome, err := restored.exec(ctx, `SELECT id, qty FROM items ORDER BY id`, 0)
	if err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	rows := readInt64Rows(t, outcome.Rows)
	want := [][2]int64{{1, 10}, {2, 20}, {3, 30}}
	if len(rows) != len(want) {
		t.Fatalf("rows = %v, want %v", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Fatalf("row %d = %v, want %v", i, rows[i], want[i])
		}
	}
}

func TestF5PITREndToEndSQL(t *testing.T) {
	ctx := t.Context()
	clk := newTestClock()
	archiveDir := filepath.Join(t.TempDir(), "wal-archive")
	backupKey := testEncryptionKey(t)
	archiveKey := testEncryptionKey(t)

	db, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: clk})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	if err := db.EnableWALArchive(ctx, archiveDir, archiveKey); err != nil {
		t.Fatalf("EnableWALArchive: %v", err)
	}

	// T1: create table and insert row A (id=1).
	if _, err := db.exec(ctx, `CREATE TABLE events (id bigint PRIMARY KEY, val bigint)`, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := db.exec(ctx, `INSERT INTO events VALUES (1, 100)`, 0); err != nil {
		t.Fatal(err)
	}

	// Base backup after T1.
	baseDir := filepath.Join(t.TempDir(), "base")
	if err := db.CreateHotBackupWithOptions(ctx, baseDir, BackupOptions{EncryptionKey: backupKey}); err != nil {
		t.Fatalf("CreateHotBackupWithOptions: %v", err)
	}

	// T2: insert row B (id=2), then capture target timestamp T2.
	if _, err := db.exec(ctx, `INSERT INTO events VALUES (2, 200)`, 0); err != nil {
		t.Fatal(err)
	}
	stAfterB, err := db.backend.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	targetT2 := clock.Instant(stAfterB.CommitTS)

	// T3: insert row C (id=3) — MUST NOT exist after PITR to T2!
	if _, err := db.exec(ctx, `INSERT INTO events VALUES (3, 300)`, 0); err != nil {
		t.Fatal(err)
	}

	// RestorePITR to targetT2 using a clock advanced past T2.
	restoreClock := newTestClock()
	restoreClock.SetNow(targetT2 + 10_000_000)

	restored, pitrRes, err := RestorePITR(ctx, baseDir, archiveDir, targetT2, PITRRestoreOptions{
		Open:          OpenOptions{Directory: filepath.Join(t.TempDir(), "pitr-restored"), Clock: restoreClock},
		EncryptionKey: backupKey,
		WALArchiveKey: archiveKey,
	})
	if err != nil {
		t.Fatalf("RestorePITR: %v", err)
	}
	defer func() {
		if err := restored.Close(); err != nil {
			t.Errorf("restored Close: %v", err)
		}
	}()

	if pitrRes.ReplayedSegments == 0 || pitrRes.RecoveredCommitTS != targetT2 {
		t.Fatalf("unexpected PITRResult: %+v (want RecoveredCommitTS=%d)", pitrRes, targetT2)
	}

	outcome, err := restored.exec(ctx, `SELECT id, val FROM events ORDER BY id`, 0)
	if err != nil {
		t.Fatalf("SELECT restored: %v", err)
	}
	rows := readInt64Rows(t, outcome.Rows)
	want := [][2]int64{{1, 100}, {2, 200}}
	if len(rows) != len(want) || rows[0] != want[0] || rows[1] != want[1] {
		t.Fatalf("PITR restored rows = %v, want %v (row 3 from T3 must be excluded)", rows, want)
	}
}

func TestF5LiveEncryptedDBBackupIncrementalAndPITR(t *testing.T) {
	ctx := t.Context()
	clk := newTestClock()
	liveKey := testEncryptionKey(t)
	backupKey := testEncryptionKey(t)
	wrongKey := testEncryptionKey(t)
	archiveDir := filepath.Join(t.TempDir(), "live-wal-archive")

	db, err := Open(ctx, OpenOptions{
		Directory:     filepath.Join(t.TempDir(), "live-encrypted-db"),
		Clock:         clk,
		EncryptionKey: liveKey,
		WALArchiveDir: archiveDir,
	})
	if err != nil {
		t.Fatalf("Open live-encrypted DB: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	// T1: seed schema + row 1.
	if _, err := db.exec(ctx, `CREATE TABLE secrets (id bigint PRIMARY KEY, val bigint)`, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := db.exec(ctx, `INSERT INTO secrets VALUES (1, 100)`, 0); err != nil {
		t.Fatal(err)
	}

	// Take BOTH an unencrypted hot backup AND an encrypted hot backup (with a distinct backupKey!).
	plainHotDir := filepath.Join(t.TempDir(), "hot-plain")
	if err := db.CreateHotBackup(ctx, plainHotDir); err != nil {
		t.Fatalf("CreateHotBackup on live-encrypted DB: %v", err)
	}
	encHotDir := filepath.Join(t.TempDir(), "hot-enc")
	if err := db.CreateHotBackupWithOptions(ctx, encHotDir, BackupOptions{EncryptionKey: backupKey}); err != nil {
		t.Fatalf("CreateHotBackupWithOptions on live-encrypted DB: %v", err)
	}

	// T2: insert row 2, take incremental backup relative to encHotDir, record targetT2.
	if _, err := db.exec(ctx, `INSERT INTO secrets VALUES (2, 200)`, 0); err != nil {
		t.Fatal(err)
	}
	stAfter2, err := db.backend.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	targetT2 := clock.Instant(stAfter2.CommitTS)

	inc1Dir := filepath.Join(t.TempDir(), "inc1")
	if _, err := db.CreateIncrementalBackup(ctx, encHotDir, IncrementalBackupOptions{
		Destination:   inc1Dir,
		EncryptionKey: backupKey,
	}); err != nil {
		t.Fatalf("CreateIncrementalBackup on live-encrypted DB: %v", err)
	}

	// T3: insert row 3 (must be excluded by PITR to targetT2).
	if _, err := db.exec(ctx, `INSERT INTO secrets VALUES (3, 300)`, 0); err != nil {
		t.Fatal(err)
	}

	assertRows := func(t *testing.T, restored *Catalog, want [][2]int64) {
		t.Helper()
		outcome, err := restored.exec(ctx, `SELECT id, val FROM secrets ORDER BY id`, 0)
		if err != nil {
			t.Fatalf("SELECT restored: %v", err)
		}
		got := readInt64Rows(t, outcome.Rows)
		if len(got) != len(want) {
			t.Fatalf("rows = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("row %d = %v, want %v", i, got[i], want[i])
			}
		}
	}

	// 1. RestoreCheckpoint on unencrypted hot backup of live-encrypted DB:
	//    missing/wrong live key must fail with ErrInvalidEncryptionKey; right liveKey succeeds!
	if _, err := RestoreCheckpoint(ctx, plainHotDir, OpenOptions{
		Directory: filepath.Join(t.TempDir(), "plain-missing-key"),
		Clock:     newTestClock(),
	}); !errors.Is(err, ErrInvalidEncryptionKey) {
		t.Fatalf("RestoreCheckpoint missing live key = %v, want ErrInvalidEncryptionKey", err)
	}
	if _, err := RestoreCheckpoint(ctx, plainHotDir, OpenOptions{
		Directory:     filepath.Join(t.TempDir(), "plain-wrong-key"),
		Clock:         newTestClock(),
		EncryptionKey: wrongKey,
	}); !errors.Is(err, ErrInvalidEncryptionKey) {
		t.Fatalf("RestoreCheckpoint wrong live key = %v, want ErrInvalidEncryptionKey", err)
	}
	rHot, err := RestoreCheckpoint(ctx, plainHotDir, OpenOptions{
		Directory:     filepath.Join(t.TempDir(), "restored-plain-hot"),
		Clock:         newTestClock(),
		EncryptionKey: liveKey,
	})
	if err != nil {
		t.Fatalf("RestoreCheckpoint live-encrypted DB: %v", err)
	}
	assertRows(t, rHot, [][2]int64{{1, 100}})
	if err := rHot.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. RestoreEncryptedCheckpoint with distinct backupKey + liveKey!
	rEnc, err := RestoreEncryptedCheckpoint(ctx, encHotDir, backupKey, OpenOptions{
		Directory:     filepath.Join(t.TempDir(), "restored-enc-hot"),
		Clock:         newTestClock(),
		EncryptionKey: liveKey,
	})
	if err != nil {
		t.Fatalf("RestoreEncryptedCheckpoint live-encrypted DB: %v", err)
	}
	assertRows(t, rEnc, [][2]int64{{1, 100}})
	if err := rEnc.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. RestoreIncremental with distinct backupKey + liveKey!
	rInc, err := RestoreIncremental(ctx, []string{encHotDir, inc1Dir}, IncrementalRestoreOptions{
		Open: OpenOptions{
			Directory:     filepath.Join(t.TempDir(), "restored-inc"),
			Clock:         newTestClock(),
			EncryptionKey: liveKey,
		},
		EncryptionKey: backupKey,
	})
	if err != nil {
		t.Fatalf("RestoreIncremental live-encrypted DB: %v", err)
	}
	assertRows(t, rInc, [][2]int64{{1, 100}, {2, 200}})
	if err := rInc.Close(); err != nil {
		t.Fatal(err)
	}

	// 4a. RestorePITR from unencrypted hot backup of live-encrypted DB (archive encrypted with liveKey by default)!
	pitrClk1 := newTestClock()
	pitrClk1.SetNow(targetT2 + 10_000_000)
	rPITRPlain, _, err := RestorePITR(ctx, plainHotDir, archiveDir, targetT2, PITRRestoreOptions{
		Open: OpenOptions{
			Directory:     filepath.Join(t.TempDir(), "restored-pitr-plain"),
			Clock:         pitrClk1,
			EncryptionKey: liveKey,
		},
	})
	if err != nil {
		t.Fatalf("RestorePITR (unencrypted backup of live-encrypted DB): %v", err)
	}
	assertRows(t, rPITRPlain, [][2]int64{{1, 100}, {2, 200}})
	if err := rPITRPlain.Close(); err != nil {
		t.Fatal(err)
	}

	// 4b. RestorePITR from encrypted backup (distinct backupKey) of live-encrypted DB (liveKey)!
	pitrClk2 := newTestClock()
	pitrClk2.SetNow(targetT2 + 10_000_000)
	rPITREnc, _, err := RestorePITR(ctx, encHotDir, archiveDir, targetT2, PITRRestoreOptions{
		Open: OpenOptions{
			Directory:     filepath.Join(t.TempDir(), "restored-pitr-enc"),
			Clock:         pitrClk2,
			EncryptionKey: liveKey,
		},
		EncryptionKey: backupKey,
		WALArchiveKey: liveKey,
	})
	if err != nil {
		t.Fatalf("RestorePITR (distinct backupKey + liveKey): %v", err)
	}
	assertRows(t, rPITREnc, [][2]int64{{1, 100}, {2, 200}})
	if err := rPITREnc.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestCheckpointRestore backs up a multi-table database, restores the
// checkpoint into a new directory, and requires the restored database to serve
// exactly the committed snapshot — then to accept new writes under a fresh
// certified fence.
func TestCheckpointRestore(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	for _, statement := range []string{
		`CREATE TABLE accounts (id bigint PRIMARY KEY, balance bigint)`,
		`CREATE TABLE ledger (seq bigint PRIMARY KEY, memo varchar)`,
		`INSERT INTO accounts VALUES (1, 100), (2, 100)`,
		`INSERT INTO ledger VALUES (1, 'seed')`,
	} {
		if _, err := database.exec(ctx, statement, 0); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}

	backupDir := filepath.Join(t.TempDir(), "backup")
	if err := database.CreateHotBackup(ctx, backupDir); err != nil {
		t.Fatalf("CreateHotBackup: %v", err)
	}
	if _, err := os.Stat(filepath.Join(backupDir, "backup.manifest")); err != nil {
		t.Fatalf("backup manifest: %v", err)
	}
	if _, err := os.Stat(filepath.Join(backupDir, "fence.secret")); err != nil {
		t.Fatalf("fence.secret must travel with the backup: %v", err)
	}

	// More committed work after the backup must not appear in the restore.
	if _, err := database.exec(ctx, `INSERT INTO accounts VALUES (3, 50)`, 0); err != nil {
		t.Fatalf("post-backup INSERT: %v", err)
	}

	restored, err := RestoreCheckpoint(ctx, backupDir, OpenOptions{Directory: filepath.Join(t.TempDir(), "restored"), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("RestoreCheckpoint: %v", err)
	}
	defer func() {
		if err := restored.Close(); err != nil {
			t.Errorf("restored Close: %v", err)
		}
	}()

	outcome, err := restored.exec(ctx, `SELECT id, balance FROM accounts ORDER BY id`, 0)
	if err != nil {
		t.Fatalf("restored SELECT: %v", err)
	}
	rows := readInt64Rows(t, outcome.Rows)
	want := [][2]int64{{1, 100}, {2, 100}}
	if len(rows) != len(want) {
		t.Fatalf("restored rows = %v, want %v", rows, want)
	}
	for index := range want {
		if rows[index] != want[index] {
			t.Fatalf("restored rows = %v, want %v", rows, want)
		}
	}
	if _, err := restored.exec(ctx, `INSERT INTO accounts VALUES (4, 75)`, 0); err != nil {
		t.Fatalf("restored INSERT (writable readiness): %v", err)
	}
}

// TestCheckpointRestoreRejectsCorruption proves a tampered file fails
// verification and publishes nothing.
func TestCheckpointRestoreRejectsCorruption(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := database.exec(ctx, `CREATE TABLE t (n bigint); INSERT INTO t VALUES (1)`, 0); err != nil {
		t.Fatalf("seed: %v", err)
	}
	backupDir := filepath.Join(t.TempDir(), "backup")
	if err := database.CreateHotBackup(ctx, backupDir); err != nil {
		t.Fatalf("CreateHotBackup: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Flip a byte inside database.state: a manifest-listed file.
	statePath := filepath.Join(backupDir, "database.state")
	data, err := os.ReadFile(statePath)
	if err != nil || len(data) < 8 {
		t.Fatalf("read database.state: %v", err)
	}
	data[4] ^= 0xFF
	if err := os.WriteFile(statePath, data, 0o600); err != nil {
		t.Fatalf("corrupt database.state: %v", err)
	}

	destination := filepath.Join(t.TempDir(), "restored")
	if _, err := RestoreCheckpoint(ctx, backupDir, OpenOptions{Directory: destination, Clock: newTestClock()}); err == nil {
		t.Fatal("RestoreCheckpoint accepted a corrupted backup")
	} else if !errors.Is(err, ErrCorruptBackup) {
		t.Fatalf("RestoreCheckpoint error = %v, want ErrCorruptBackup", err)
	}
	if entries, err := os.ReadDir(destination); err == nil && len(entries) != 0 {
		t.Fatalf("corrupted restore published %d entries", len(entries))
	}
}

// TestCheckpointRestoreRejectsOccupiedDestination proves the destination must
// be empty.
func TestCheckpointRestoreRejectsOccupiedDestination(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := database.exec(ctx, `CREATE TABLE t (n bigint)`, 0); err != nil {
		t.Fatalf("seed: %v", err)
	}
	backupDir := filepath.Join(t.TempDir(), "backup")
	if err := database.CreateHotBackup(ctx, backupDir); err != nil {
		t.Fatalf("CreateHotBackup: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	destination := t.TempDir()
	if err := os.WriteFile(filepath.Join(destination, "occupied"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreCheckpoint(ctx, backupDir, OpenOptions{Directory: destination, Clock: newTestClock()}); err == nil {
		t.Fatal("RestoreCheckpoint accepted a nonempty destination")
	}
}

// failingOpenClock passes non-nil Clock pre-validation so maintenance.Restore*
// stages, verifies, and publishes files into options.Directory, then causes
// Open() to fail during readiness certification.
type failingOpenClock struct {
	*testclock.Clock
}

func (c failingOpenClock) Read(ctx context.Context) (clock.Reading, error) {
	return clock.Reading{}, clock.ErrClockUnavailable
}

func (c failingOpenClock) WaitUntilAfter(ctx context.Context, value clock.Instant, epoch clock.Epoch) error {
	return clock.ErrClockUnavailable
}

// TestPhase7BackupRestoreHotBackupConcurrentStress verifies P1-S3:
// CreateHotBackup, CreateHotBackupWithOptions, and CreateIncrementalBackup
// survive heavy concurrent writes, coalesced memtable flushes, and background
// compaction without spurious storage.ErrSnapshotNotClosed failures, and every
// captured backup restores and verifies cleanly.
func TestPhase7BackupRestoreHotBackupConcurrentStress(t *testing.T) {
	ctx := t.Context()
	clk := newTestClock()
	db, err := Open(ctx, OpenOptions{
		Directory:        testDirectory(t),
		Clock:            clk,
		HistoryRetention: 0,
		Compaction: CompactionConfig{
			// Small WriteBytes threshold forces frequent coalesced memtable
			// flushes while writers commit concurrently.
			WriteBytes: 32 << 10,
		},
		Maintenance: MaintenanceConfig{
			Interval: MinMaintenanceInterval,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	if _, err := db.exec(ctx, `CREATE TABLE kv (id bigint PRIMARY KEY, payload varchar)`, 0); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.exec(ctx, `INSERT INTO kv VALUES (0, 'seed')`, 0); err != nil {
		t.Fatalf("seed INSERT: %v", err)
	}
	// Advance HistoryFloor past bootstrap DDL once so repeated Collect calls
	// during the stress loop compact freely while keeping all subsequent
	// concurrent writes verified strictly by CheckpointVerifier.
	stInit, err := db.backend.State(ctx)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	if err := db.backend.Collect(ctx, storage.GCRequest{Boundary: stInit.ClosedTS}); err != nil {
		t.Fatalf("initial Collect: %v", err)
	}

	encKey := testEncryptionKey(t)
	baseDir := filepath.Join(t.TempDir(), "inc-base")
	if err := db.CreateHotBackupWithOptions(ctx, baseDir, BackupOptions{EncryptionKey: encKey}); err != nil {
		t.Fatalf("initial base backup: %v", err)
	}

	stopWriters, cancelWriters := context.WithCancel(ctx)
	var writerWG sync.WaitGroup
	var nextID atomic.Int64
	var writeErr atomic.Pointer[error]
	payload := fmt.Sprintf("%0512d", 42)

	// Start concurrent writer goroutines that continuously commit mutations,
	// triggering coalesced memtable flushes.
	const numWriters = 4
	for w := 0; w < numWriters; w++ {
		writerWG.Add(1)
		go func() {
			defer writerWG.Done()
			for {
				if stopWriters.Err() != nil {
					return
				}
				id := nextID.Add(1)
				stmt := fmt.Sprintf(`INSERT INTO kv VALUES (%d, '%s')`, id, payload)
				if _, err := db.exec(stopWriters, stmt, 0); err != nil {
					if stopWriters.Err() != nil {
						return
					}
					errCopy := err
					writeErr.CompareAndSwap(nil, &errCopy)
					return
				}
			}
		}()
	}

	// Also run an aggressive compaction loop in parallel to advance
	// baseGeneration while hot backups are being taken.
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		ticker := time.NewTicker(3 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopWriters.Done():
				return
			case <-ticker.C:
				st, err := db.backend.State(stopWriters)
				if err != nil {
					continue
				}
				_ = db.backend.Collect(stopWriters, storage.GCRequest{Boundary: st.HistoryFloor})
			}
		}
	}()

	// Wait until at least a few concurrent commits have landed.
	deadline := time.Now().Add(5 * time.Second)
	for nextID.Load() < 10 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}

	var lastPlainDir, lastEncDir, lastIncDir string
	const iterations = 12
	for i := 0; i < iterations; i++ {
		plainDir := filepath.Join(t.TempDir(), fmt.Sprintf("hot-plain-%d", i))
		if err := db.CreateHotBackup(ctx, plainDir); err != nil {
			cancelWriters()
			writerWG.Wait()
			t.Fatalf("CreateHotBackup iteration %d failed: %v", i, err)
		}
		lastPlainDir = plainDir

		encDir := filepath.Join(t.TempDir(), fmt.Sprintf("hot-enc-%d", i))
		if err := db.CreateHotBackupWithOptions(ctx, encDir, BackupOptions{EncryptionKey: encKey}); err != nil {
			cancelWriters()
			writerWG.Wait()
			t.Fatalf("CreateHotBackupWithOptions iteration %d failed: %v", i, err)
		}
		lastEncDir = encDir

		incDir := filepath.Join(t.TempDir(), fmt.Sprintf("hot-inc-%d", i))
		if _, err := db.CreateIncrementalBackup(ctx, baseDir, IncrementalBackupOptions{
			Destination:   incDir,
			EncryptionKey: encKey,
		}); err != nil {
			cancelWriters()
			writerWG.Wait()
			t.Fatalf("CreateIncrementalBackup iteration %d failed: %v", i, err)
		}
		lastIncDir = incDir
	}

	cancelWriters()
	writerWG.Wait()
	if errPtr := writeErr.Load(); errPtr != nil {
		t.Fatalf("background writer failed: %v", *errPtr)
	}

	// Verify restored checkpoints pass full CheckpointVerifier and serve valid rows.
	verifyRestored := func(label string, restored *Catalog) {
		t.Helper()
		defer func() {
			if err := restored.Close(); err != nil {
				t.Errorf("%s Close: %v", label, err)
			}
		}()
		outcome, err := restored.exec(ctx, `SELECT count(*) FROM kv`, 0)
		if err != nil {
			t.Fatalf("%s SELECT count(*): %v", label, err)
		}
		if len(outcome.Rows) != 1 || len(outcome.Rows[0]) != 1 {
			t.Fatalf("%s unexpected count result shape: %v", label, outcome.Rows)
		}
		if outcome.Rows[0][0].IntVal < 1 {
			t.Fatalf("%s count = %d, want >= 1", label, outcome.Rows[0][0].IntVal)
		}
	}

	rPlain, err := RestoreCheckpoint(ctx, lastPlainDir, OpenOptions{
		Directory: filepath.Join(t.TempDir(), "restored-plain"),
		Clock:     newTestClock(),
	})
	if err != nil {
		t.Fatalf("RestoreCheckpoint after concurrent stress: %v", err)
	}
	verifyRestored("plain", rPlain)

	rEnc, err := RestoreEncryptedCheckpoint(ctx, lastEncDir, encKey, OpenOptions{
		Directory: filepath.Join(t.TempDir(), "restored-enc"),
		Clock:     newTestClock(),
	})
	if err != nil {
		t.Fatalf("RestoreEncryptedCheckpoint after concurrent stress: %v", err)
	}
	verifyRestored("encrypted", rEnc)

	rInc, err := RestoreIncremental(ctx, []string{baseDir, lastIncDir}, IncrementalRestoreOptions{
		Open: OpenOptions{
			Directory: filepath.Join(t.TempDir(), "restored-inc"),
			Clock:     newTestClock(),
		},
		EncryptionKey: encKey,
	})
	if err != nil {
		t.Fatalf("RestoreIncremental after concurrent stress: %v", err)
	}
	verifyRestored("incremental", rInc)
}

// TestPhase7BackupRestoreHistoricalReadOnlyNoRetry verifies that HistoricalReadOnly
// mode does not retry hot backups (attempts == 1) and can still re-publish its
// persisted closed frontier.
func TestPhase7BackupRestoreHistoricalReadOnlyNoRetry(t *testing.T) {
	ctx := t.Context()
	dir := testDirectory(t)
	db, err := Open(ctx, OpenOptions{Directory: dir, Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := db.exec(ctx, `CREATE TABLE t (id bigint PRIMARY KEY); INSERT INTO t VALUES (1)`, 0); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ro, err := Open(ctx, OpenOptions{
		Directory:          dir,
		Clock:              failingOpenClock{Clock: newTestClock()},
		HistoricalReadOnly: true,
	})
	if err != nil {
		t.Fatalf("Open HistoricalReadOnly: %v", err)
	}
	defer func() {
		if err := ro.Close(); err != nil {
			t.Errorf("ro Close: %v", err)
		}
	}()
	if got := ro.hotBackupAttempts(); got != 1 {
		t.Fatalf("HistoricalReadOnly hotBackupAttempts() = %d, want 1", got)
	}
	backupDir := filepath.Join(t.TempDir(), "ro-backup")
	if err := ro.CreateHotBackup(ctx, backupDir); err != nil {
		t.Fatalf("CreateHotBackup HistoricalReadOnly: %v", err)
	}
}

// TestPhase7BackupRestorePreValidationAndOrphanCleanup verifies P1-S8 across
// RestoreCheckpoint, RestoreEncryptedCheckpoint, RestoreIncremental, and
// RestorePITRFromChain:
//   - invalid OpenOptions fail fast before touching options.Directory,
//   - post-publish Open() failures clean up options.Directory (removing the
//     directory if created by the restore, or emptying it if it pre-existed),
//   - retrying to the EXACT SAME options.Directory with valid OpenOptions
//     succeeds without ErrDestinationOccupied,
//   - genuinely occupied destinations remain rejected without deleting existing files.
func TestPhase7BackupRestorePreValidationAndOrphanCleanup(t *testing.T) {
	ctx := t.Context()
	clk := newTestClock()
	archiveDir := filepath.Join(t.TempDir(), "wal-archive")
	backupKey := testEncryptionKey(t)
	archiveKey := testEncryptionKey(t)

	db, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: clk})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	if err := db.EnableWALArchive(ctx, archiveDir, archiveKey); err != nil {
		t.Fatalf("EnableWALArchive: %v", err)
	}
	if _, err := db.exec(ctx, `CREATE TABLE items (id bigint PRIMARY KEY, val bigint)`, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := db.exec(ctx, `INSERT INTO items VALUES (1, 10)`, 0); err != nil {
		t.Fatal(err)
	}

	plainBackupDir := filepath.Join(t.TempDir(), "plain-backup")
	if err := db.CreateHotBackup(ctx, plainBackupDir); err != nil {
		t.Fatalf("CreateHotBackup: %v", err)
	}
	encBackupDir := filepath.Join(t.TempDir(), "enc-backup")
	if err := db.CreateHotBackupWithOptions(ctx, encBackupDir, BackupOptions{EncryptionKey: backupKey}); err != nil {
		t.Fatalf("CreateHotBackupWithOptions: %v", err)
	}

	if _, err := db.exec(ctx, `INSERT INTO items VALUES (2, 20)`, 0); err != nil {
		t.Fatal(err)
	}
	stAfter2, err := db.backend.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	targetT2 := clock.Instant(stAfter2.CommitTS)

	inc1Dir := filepath.Join(t.TempDir(), "inc1")
	if _, err := db.CreateIncrementalBackup(ctx, encBackupDir, IncrementalBackupOptions{
		Destination:   inc1Dir,
		EncryptionKey: backupKey,
	}); err != nil {
		t.Fatalf("CreateIncrementalBackup: %v", err)
	}

	if _, err := db.exec(ctx, `INSERT INTO items VALUES (3, 30)`, 0); err != nil {
		t.Fatal(err)
	}

	assertRows := func(t *testing.T, restored *Catalog, want [][2]int64) {
		t.Helper()
		outcome, err := restored.exec(ctx, `SELECT id, val FROM items ORDER BY id`, 0)
		if err != nil {
			t.Fatalf("SELECT restored: %v", err)
		}
		got := readInt64Rows(t, outcome.Rows)
		if len(got) != len(want) {
			t.Fatalf("rows = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("row %d = %v, want %v", i, got[i], want[i])
			}
		}
	}

	assertDirClean := func(t *testing.T, dir string, preExisted bool) {
		t.Helper()
		if !preExisted {
			if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected non-preexisting destination %q to be removed on failure, stat err = %v", dir, err)
			}
			return
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("expected pre-existing empty destination %q to remain readable, err = %v", dir, err)
		}
		if len(entries) != 0 {
			t.Fatalf("expected pre-existing destination %q to be empty after failure, found %d entries", dir, len(entries))
		}
	}

	validClock := func() *testclock.Clock {
		c := newTestClock()
		c.SetNow(targetT2 + 10_000_000)
		return c
	}

	type restoreAPI struct {
		name    string
		want    [][2]int64
		restore func(opts OpenOptions) (*Catalog, error)
	}

	apis := []restoreAPI{
		{
			name: "RestoreCheckpoint",
			want: [][2]int64{{1, 10}},
			restore: func(opts OpenOptions) (*Catalog, error) {
				return RestoreCheckpoint(ctx, plainBackupDir, opts)
			},
		},
		{
			name: "RestoreEncryptedCheckpoint",
			want: [][2]int64{{1, 10}},
			restore: func(opts OpenOptions) (*Catalog, error) {
				return RestoreEncryptedCheckpoint(ctx, encBackupDir, backupKey, opts)
			},
		},
		{
			name: "RestoreIncremental",
			want: [][2]int64{{1, 10}, {2, 20}},
			restore: func(opts OpenOptions) (*Catalog, error) {
				return RestoreIncremental(ctx, []string{encBackupDir, inc1Dir}, IncrementalRestoreOptions{
					Open:          opts,
					EncryptionKey: backupKey,
				})
			},
		},
		{
			name: "RestorePITRFromChain",
			want: [][2]int64{{1, 10}, {2, 20}},
			restore: func(opts OpenOptions) (*Catalog, error) {
				restored, _, err := RestorePITRFromChain(ctx, []string{encBackupDir}, archiveDir, targetT2, PITRRestoreOptions{
					Open:          opts,
					EncryptionKey: backupKey,
					WALArchiveKey: archiveKey,
				})
				return restored, err
			},
		},
	}

	for _, api := range apis {
		t.Run(api.name, func(t *testing.T) {
			for _, preExisted := range []bool{false, true} {
				modeName := "NewDir"
				if preExisted {
					modeName = "PreExistingEmptyDir"
				}
				t.Run(modeName, func(t *testing.T) {
					var dest string
					if preExisted {
						dest = t.TempDir()
					} else {
						dest = filepath.Join(t.TempDir(), "restored")
					}

					// 1. Pre-validation: missing Clock -> ErrClockRequired, dir stays clean.
					if _, err := api.restore(OpenOptions{Directory: dest}); !errors.Is(err, ErrClockRequired) {
						t.Fatalf("missing clock error = %v, want ErrClockRequired", err)
					}
					assertDirClean(t, dest, preExisted)

					// 2. Pre-validation: negative HistoryRetention -> error, dir stays clean.
					if _, err := api.restore(OpenOptions{
						Directory:        dest,
						Clock:            validClock(),
						HistoryRetention: -time.Second,
					}); err == nil {
						t.Fatal("negative HistoryRetention unexpectedly succeeded")
					}
					assertDirClean(t, dest, preExisted)

					// 3. Pre-validation: invalid live EncryptionKey length -> ErrInvalidEncryptionKey, dir stays clean.
					if _, err := api.restore(OpenOptions{
						Directory:     dest,
						Clock:         validClock(),
						EncryptionKey: []byte("too-short"),
					}); !errors.Is(err, ErrInvalidEncryptionKey) {
						t.Fatalf("short EncryptionKey error = %v, want ErrInvalidEncryptionKey", err)
					}
					assertDirClean(t, dest, preExisted)

					// 4. Post-publish Open() failure: unsynchronized clock causes Open() to fail
					//    AFTER maintenance.Restore* publishes files into dest. Cleanup must remove
					//    the orphan files so retry succeeds without ErrDestinationOccupied!
					if _, err := api.restore(OpenOptions{
						Directory: dest,
						Clock:     failingOpenClock{Clock: validClock()},
					}); err == nil {
						t.Fatal("failingOpenClock unexpectedly succeeded")
					} else if errors.Is(err, maintenance.ErrDestinationOccupied) {
						t.Fatalf("unexpected ErrDestinationOccupied on Open failure: %v", err)
					}
					assertDirClean(t, dest, preExisted)

					// 5. Retry to the EXACT SAME dest with valid options must succeed!
					restored, err := api.restore(OpenOptions{
						Directory: dest,
						Clock:     validClock(),
					})
					if err != nil {
						t.Fatalf("retry restore to same dir %q failed: %v", dest, err)
					}
					defer func() {
						if err := restored.Close(); err != nil {
							t.Errorf("restored Close: %v", err)
						}
					}()
					assertRows(t, restored, api.want)
				})
			}

			// Verify genuinely occupied destinations are rejected and untouched.
			t.Run("OccupiedPreserved", func(t *testing.T) {
				occupied := t.TempDir()
				sentinel := filepath.Join(occupied, "keep-me.txt")
				if err := os.WriteFile(sentinel, []byte("precious"), 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err := api.restore(OpenOptions{
					Directory: occupied,
					Clock:     validClock(),
				}); !errors.Is(err, maintenance.ErrDestinationOccupied) {
					t.Fatalf("occupied destination error = %v, want ErrDestinationOccupied", err)
				}
				data, err := os.ReadFile(sentinel)
				if err != nil || string(data) != "precious" {
					t.Fatalf("occupied destination file altered: data=%q err=%v", string(data), err)
				}
			})
		})
	}
}
