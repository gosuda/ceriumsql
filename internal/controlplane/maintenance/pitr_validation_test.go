package maintenance_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/controlplane/maintenance"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage/neosepia"
)

func TestPITRValidatesWALBeforeTargetCutoff(t *testing.T) {
	for _, test := range []struct {
		name   string
		damage func(*testing.T, string)
	}{
		{
			name: "sidecar timestamp hides required commit",
			damage: func(t *testing.T, archiveDir string) {
				path := filepath.Join(archiveDir, "00000000000000000002.meta")
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var meta neosepia.WALArchiveMetadata
				if err := json.Unmarshal(raw, &meta); err != nil {
					t.Fatal(err)
				}
				meta.CommitTS = 400
				raw, err = json.Marshal(meta)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "gap precedes first post-target commit",
			damage: func(t *testing.T, archiveDir string) {
				if err := os.Remove(filepath.Join(archiveDir, "00000000000000000002.wal")); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "post-target boundary WAL is corrupt",
			damage: func(t *testing.T, archiveDir string) {
				path := filepath.Join(archiveDir, "00000000000000000003.wal")
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				raw[len(raw)-1] ^= 1
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "sidecar omits sha256",
			damage: func(t *testing.T, archiveDir string) {
				path := filepath.Join(archiveDir, "00000000000000000002.meta")
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var meta neosepia.WALArchiveMetadata
				if err := json.Unmarshal(raw, &meta); err != nil {
					t.Fatal(err)
				}
				meta.SHA256 = ""
				raw, err = json.Marshal(meta)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			archiveDir := filepath.Join(t.TempDir(), "archive")
			env := newF5BackupEnv(t, archiveDir, nil, nil)
			env.applyRow(t, 1, 100, 1, 1000)
			baseDir := filepath.Join(t.TempDir(), "base")
			if _, err := maintenance.CreateBackup(t.Context(), env.backend, env.checkpointReq(t, 100, 1), maintenance.BackupOptions{
				Destination: baseDir,
				Limits:      backupLimits(),
			}); err != nil {
				t.Fatal(err)
			}
			env.applyRow(t, 2, 200, 2, 2000)
			env.applyRow(t, 3, 300, 3, 3000)
			test.damage(t, archiveDir)

			destination := filepath.Join(t.TempDir(), "restored")
			_, err := maintenance.RestorePITR(t.Context(), baseDir, archiveDir, 250, maintenance.RestoreOptions{
				Destination: destination,
				Limits:      backupLimits(),
				MaxWALBytes: neosepia.DefaultLimits().WALBytes,
				Verifier: neosepia.CheckpointVerifier{
					FenceVerifier: env.authority,
					Limits:        neosepia.DefaultLimits(),
				},
			})
			if !errors.Is(err, maintenance.ErrCorrupt) {
				t.Fatalf("RestorePITR error = %v, want ErrCorrupt", err)
			}
			if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed restore published destination: %v", err)
			}
		})
	}
}

func TestPITRRejectsWALOverConfiguredLimit(t *testing.T) {
	archiveDir := filepath.Join(t.TempDir(), "archive")
	env := newF5BackupEnv(t, archiveDir, nil, nil)
	env.applyRow(t, 1, 100, 1, 1000)
	baseDir := filepath.Join(t.TempDir(), "base")
	if _, err := maintenance.CreateBackup(t.Context(), env.backend, env.checkpointReq(t, 100, 1), maintenance.BackupOptions{
		Destination: baseDir,
		Limits:      backupLimits(),
	}); err != nil {
		t.Fatal(err)
	}
	env.applyRow(t, 2, 200, 2, 2000)
	if err := os.Remove(filepath.Join(archiveDir, "00000000000000000002.meta")); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(archiveDir, "00000000000000000002.wal"), 8<<20); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "restored")
	_, err := maintenance.RestorePITR(t.Context(), baseDir, archiveDir, 250, maintenance.RestoreOptions{
		Destination: destination,
		Limits:      backupLimits(),
		MaxWALBytes: 1024,
		Verifier: neosepia.CheckpointVerifier{
			FenceVerifier: env.authority,
			Limits:        neosepia.DefaultLimits(),
		},
	})
	if !errors.Is(err, maintenance.ErrLimit) {
		t.Fatalf("RestorePITR error = %v, want ErrLimit", err)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed restore published destination: %v", err)
	}
}

func TestIncrementalBackupEnforcesEncryptedBaseFingerprint(t *testing.T) {
	env := newF5BackupEnv(t, "", nil, nil)
	env.applyRow(t, 1, 10, 1, 100)
	baseKey := randomKey(t)
	wrongKey := randomKey(t)
	baseDir := filepath.Join(t.TempDir(), "base")
	if _, err := maintenance.CreateBackup(t.Context(), env.backend, env.checkpointReq(t, 10, 1), maintenance.BackupOptions{
		Destination:   baseDir,
		Limits:        backupLimits(),
		EncryptionKey: baseKey,
	}); err != nil {
		t.Fatal(err)
	}
	env.applyRow(t, 2, 20, 2, 200)
	// Plaintext downgrade on an encrypted base must fail with ErrInvalidEncryptionKey.
	if _, err := maintenance.CreateIncrementalBackup(t.Context(), env.backend, env.checkpointReq(t, 20, 2), baseDir, maintenance.BackupOptions{
		Destination: filepath.Join(t.TempDir(), "inc-plain"),
		Limits:      backupLimits(),
	}); !errors.Is(err, maintenance.ErrInvalidEncryptionKey) {
		t.Fatalf("plaintext incremental on encrypted base error = %v, want ErrInvalidEncryptionKey", err)
	}
	// Wrong encryption key must fail with ErrInvalidEncryptionKey.
	if _, err := maintenance.CreateIncrementalBackup(t.Context(), env.backend, env.checkpointReq(t, 20, 2), baseDir, maintenance.BackupOptions{
		Destination:   filepath.Join(t.TempDir(), "inc-wrong-key"),
		Limits:        backupLimits(),
		EncryptionKey: wrongKey,
	}); !errors.Is(err, maintenance.ErrInvalidEncryptionKey) {
		t.Fatalf("mismatched-key incremental error = %v, want ErrInvalidEncryptionKey", err)
	}
}

func TestPITRVerifyHookRunsBeforePublishAndEnforcesLimits(t *testing.T) {
	archiveDir := filepath.Join(t.TempDir(), "archive")
	env := newF5BackupEnv(t, archiveDir, nil, nil)
	env.applyRow(t, 1, 100, 1, 1000)
	baseDir := filepath.Join(t.TempDir(), "base")
	baseManifest, err := maintenance.CreateBackup(t.Context(), env.backend, env.checkpointReq(t, 100, 1), maintenance.BackupOptions{
		Destination: baseDir,
		Limits:      backupLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	env.applyRow(t, 2, 200, 2, 2000)
	env.applyRow(t, 3, 300, 3, 3000)

	// VerifyPITR hook sees staged commits/ and can abort before destination is published.
	sentinel := errors.New("verify pitr rejected staged tree")
	destAborted := filepath.Join(t.TempDir(), "aborted")
	var hookCalled bool
	_, err = maintenance.RestorePITR(t.Context(), baseDir, archiveDir, 350, maintenance.RestoreOptions{
		Destination: destAborted,
		Limits:      backupLimits(),
		MaxWALBytes: neosepia.DefaultLimits().WALBytes,
		Verifier: neosepia.CheckpointVerifier{
			FenceVerifier: env.authority,
			Limits:        neosepia.DefaultLimits(),
		},
		VerifyPITR: func(_ context.Context, stagedDir string) error {
			hookCalled = true
			if stagedDir == "" || stagedDir == destAborted {
				t.Fatalf("unexpected stagedDir %q", stagedDir)
			}
			if _, statErr := os.Stat(filepath.Join(stagedDir, "commits", "00000000000000000002.wal")); statErr != nil {
				t.Fatalf("staged WAL missing during VerifyPITR: %v", statErr)
			}
			if _, statErr := os.Lstat(destAborted); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("destination already exists during VerifyPITR: %v", statErr)
			}
			return sentinel
		},
	})
	if !hookCalled || !errors.Is(err, sentinel) {
		t.Fatalf("RestorePITR hookCalled=%v err=%v, want sentinel", hookCalled, err)
	}
	if _, err := os.Lstat(destAborted); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("aborted VerifyPITR published destination: %v", err)
	}

	// MaxFiles limit bounds base + replayed WAL segments.
	tightFiles := backupLimits()
	tightFiles.MaxFiles = uint64(len(baseManifest.Files)) + 1
	destTooManyFiles := filepath.Join(t.TempDir(), "too-many-files")
	_, err = maintenance.RestorePITR(t.Context(), baseDir, archiveDir, 350, maintenance.RestoreOptions{
		Destination: destTooManyFiles,
		Limits:      tightFiles,
		MaxWALBytes: neosepia.DefaultLimits().WALBytes,
		Verifier: neosepia.CheckpointVerifier{
			FenceVerifier: env.authority,
			Limits:        neosepia.DefaultLimits(),
		},
	})
	if !errors.Is(err, maintenance.ErrLimit) {
		t.Fatalf("RestorePITR over MaxFiles = %v, want ErrLimit", err)
	}

	// MaxTotalBytes limit bounds cumulative base + replayed WAL bytes.
	var baseBytes uint64
	for _, f := range baseManifest.Files {
		baseBytes += f.Size
	}
	tightBytes := backupLimits()
	tightBytes.MaxTotalBytes = baseBytes + 16
	destTooManyBytes := filepath.Join(t.TempDir(), "too-many-bytes")
	_, err = maintenance.RestorePITR(t.Context(), baseDir, archiveDir, 350, maintenance.RestoreOptions{
		Destination: destTooManyBytes,
		Limits:      tightBytes,
		MaxWALBytes: neosepia.DefaultLimits().WALBytes,
		Verifier: neosepia.CheckpointVerifier{
			FenceVerifier: env.authority,
			Limits:        neosepia.DefaultLimits(),
		},
	})
	if !errors.Is(err, maintenance.ErrLimit) {
		t.Fatalf("RestorePITR over MaxTotalBytes = %v, want ErrLimit", err)
	}
}
