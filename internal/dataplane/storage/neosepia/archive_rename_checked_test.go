package neosepia

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCheckedRenameKeepsExistingDestination(t *testing.T) {
	for _, occupied := range []bool{false, true} {
		directory := t.TempDir()
		root, err := os.OpenRoot(directory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := root.Close(); err != nil {
				t.Error(err)
			}
		})
		const pending, final = ".00000000000000000001.wal.pending", "00000000000000000001.wal"
		if err := os.WriteFile(filepath.Join(directory, pending), []byte("pending"), 0600); err != nil {
			t.Fatal(err)
		}
		if occupied {
			if err := os.WriteFile(filepath.Join(directory, final), []byte("original"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		err = renameArchivedFileChecked(root, pending, final)
		got, readErr := os.ReadFile(filepath.Join(directory, final))
		if occupied {
			if !errors.Is(err, os.ErrExist) {
				t.Fatalf("occupied checked rename = %v, want already exists", err)
			}
			if readErr != nil || string(got) != "original" {
				t.Fatalf("existing publication changed: %q, %v", got, readErr)
			}
			if got, err := os.ReadFile(filepath.Join(directory, pending)); err != nil || string(got) != "pending" {
				t.Fatalf("refused rename changed pending bytes: %q, %v", got, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("absent checked rename = %v, want success", err)
		}
		if readErr != nil || string(got) != "pending" {
			t.Fatalf("absent rename wrote %q, %v, want pending bytes", got, readErr)
		}
		if _, err := os.Stat(filepath.Join(directory, pending)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("successful rename left the pending file: %v", err)
		}
	}
}
