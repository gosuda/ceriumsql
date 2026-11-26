package neosepia

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestArchiveRenameRejectsLateDestination(t *testing.T) {
	for _, final := range []string{"00000000000000000001.wal", "00000000000000000001.meta"} {
		t.Run(final, func(t *testing.T) {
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
			pending := "." + final + ".pending"
			if err := os.WriteFile(filepath.Join(directory, pending), []byte("second publisher"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := root.Lstat(final); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("destination initially exists: %v", err)
			}
			// A competing publisher wins after an absence check. The final
			// filesystem operation must still refuse to replace its bytes.
			if err := os.WriteFile(filepath.Join(directory, final), []byte("first publisher"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := renameArchivedFileNoReplace(root, pending, final); !errors.Is(err, os.ErrExist) {
				t.Fatalf("publish after competitor = %v, want already exists", err)
			}
			got, err := os.ReadFile(filepath.Join(directory, final))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != "first publisher" {
				t.Fatalf("published bytes changed to %q", got)
			}
			got, err = os.ReadFile(filepath.Join(directory, pending))
			if err != nil || string(got) != "second publisher" {
				t.Fatalf("failed publication changed the pending file: %q, %v", got, err)
			}
		})
	}
}
