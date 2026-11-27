package neosepia

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestArchivePublishesViaRenameWhenLinkUnsupported(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	pending := ".00000000000000000001.wal.pending-link-test"
	final := "00000000000000000001.wal"
	content := []byte("archived-segment-bytes")
	if err := os.WriteFile(filepath.Join(dir, pending), content, 0600); err != nil {
		t.Fatal(err)
	}
	oldLink := archiveLink
	archiveLink = func(root *os.Root, oldname, newname string) error {
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: syscall.EOPNOTSUPP}
	}
	t.Cleanup(func() { archiveLink = oldLink })
	if err := publishArchivedFile(root, pending, final); err != nil {
		t.Fatalf("publish with failing link = %v, want rename fallback", err)
	}
	got, err := os.ReadFile(filepath.Join(dir, final))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(content) {
		t.Fatalf("final content = %q, want %q", got, content)
	}
	if _, err := os.Lstat(filepath.Join(dir, pending)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pending remains after rename fallback: %v", err)
	}
}

func TestArchivePreservesNoOverwriteWhenLinkUnsupported(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	final := "00000000000000000002.wal"
	original := []byte("original-archive")
	if err := os.WriteFile(filepath.Join(dir, final), original, 0600); err != nil {
		t.Fatal(err)
	}
	pending := ".00000000000000000002.wal.pending-link-test"
	if err := os.WriteFile(filepath.Join(dir, pending), []byte("replacement-bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	oldLink := archiveLink
	archiveLink = func(root *os.Root, oldname, newname string) error {
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: syscall.EPERM}
	}
	t.Cleanup(func() { archiveLink = oldLink })
	if err := publishArchivedFile(root, pending, final); !errors.Is(err, os.ErrExist) {
		t.Fatalf("publish over existing final = %v, want already exists", err)
	}
	got, err := os.ReadFile(filepath.Join(dir, final))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(original) {
		t.Fatalf("final overwritten = %q, want %q", got, original)
	}
}
