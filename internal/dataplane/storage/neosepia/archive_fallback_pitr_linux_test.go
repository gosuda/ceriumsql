package neosepia_test

import (
	"bytes"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/gosuda/supersql-alpha"
	localclock "github.com/gosuda/supersql-alpha/clock/local"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage/neosepia"
)

func TestArchiveFallbackPITR(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "plaintext"
		var liveKey, backupKey, archiveKey []byte
		if encrypted {
			name = "encrypted"
			liveKey, backupKey, archiveKey = bytes.Repeat([]byte{7}, 32), bytes.Repeat([]byte{8}, 32), bytes.Repeat([]byte{9}, 32)
		}
		t.Run(name, func(t *testing.T) {
			calls := neosepia.RejectArchiveHardlinksForTest(t)
			clk := localclock.New()
			archive := filepath.Join(t.TempDir(), "archive")
			connector, err := supersql.OpenConnector(t.Context(), supersql.OpenOptions{
				Directory:     filepath.Join(t.TempDir(), "source"),
				Clock:         clk,
				EncryptionKey: liveKey,
				WALArchiveDir: archive,
				WALArchiveKey: archiveKey,
			})
			if err != nil {
				t.Fatal(err)
			}
			db := sql.OpenDB(connector)
			t.Cleanup(func() {
				if err := errors.Join(db.Close(), connector.Close()); err != nil {
					t.Error(err)
				}
			})
			for _, statement := range []string{
				"CREATE TABLE events (id bigint PRIMARY KEY, val bigint)",
				"INSERT INTO events VALUES (1, 100)",
			} {
				if _, err := db.ExecContext(t.Context(), statement); err != nil {
					t.Fatal(err)
				}
			}
			backup := filepath.Join(t.TempDir(), "backup")
			if err := connector.Catalog().CreateHotBackupWithOptions(t.Context(), backup, supersql.BackupOptions{EncryptionKey: backupKey}); err != nil {
				t.Fatal(err)
			}
			before := calls.Load()
			if _, err := db.ExecContext(t.Context(), "INSERT INTO events VALUES (2, 200)"); err != nil {
				t.Fatal(err)
			}
			if calls.Load() < before+2 {
				t.Fatal("the commit did not exercise both WAL and metadata publication fallbacks")
			}
			target, err := clk.Read(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(t.Context(), "INSERT INTO events VALUES (3, 300)"); err != nil {
				t.Fatal(err)
			}
			restored, result, err := supersql.RestorePITR(t.Context(), backup, archive, target.Latest, supersql.PITRRestoreOptions{
				Open: supersql.OpenOptions{
					Directory:     filepath.Join(t.TempDir(), "restored"),
					Clock:         clk,
					EncryptionKey: liveKey,
				},
				EncryptionKey: backupKey,
				WALArchiveKey: archiveKey,
			})
			if err != nil {
				t.Fatal(err)
			}
			restoredConnector := supersql.NewConnectorWithCatalog(restored)
			restoredDB := sql.OpenDB(restoredConnector)
			t.Cleanup(func() {
				if err := errors.Join(restoredDB.Close(), restoredConnector.Close()); err != nil {
					t.Error(err)
				}
			})
			if result.ReplayedSegments == 0 || result.RecoveredCommitTS > target.Latest {
				t.Fatalf("PITR did not replay the fallback archive to the requested boundary: %+v", result)
			}
			rows, err := restoredDB.QueryContext(t.Context(), "SELECT id, val FROM events ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := rows.Close(); err != nil {
					t.Error(err)
				}
			}()
			var got [][2]int64
			for rows.Next() {
				var row [2]int64
				if err := rows.Scan(&row[0], &row[1]); err != nil {
					t.Fatal(err)
				}
				got = append(got, row)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, [][2]int64{{1, 100}, {2, 200}}) {
				t.Fatalf("PITR rows = %v, want rows 1 and 2 without the later row 3", got)
			}
		})
	}
}
