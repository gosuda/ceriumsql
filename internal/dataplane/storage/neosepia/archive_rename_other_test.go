//go:build !linux

package neosepia

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestArchiveFailsClosedWithoutNoReplace(t *testing.T) {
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
		previous := archiveLink
		archiveLink = func(*os.Root, string, string) error { return errors.ErrUnsupported }
		err = publishArchivedFile(root, pending, final)
		archiveLink = previous
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("unsupported publication = %v, want unsupported error", err)
		}
		got, err := os.ReadFile(filepath.Join(directory, final))
		if occupied {
			if err != nil || string(got) != "original" {
				t.Fatalf("existing publication changed: %q, %v", got, err)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unsupported publication created a final file: %v", err)
		}
		if got, err := os.ReadFile(filepath.Join(directory, pending)); err != nil || string(got) != "pending" {
			t.Fatalf("unsupported publication changed pending bytes: %q, %v", got, err)
		}
	}
}
