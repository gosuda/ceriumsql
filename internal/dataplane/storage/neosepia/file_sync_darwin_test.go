//go:build darwin

package neosepia

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestSyncFileDarwinFileAndDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.wal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write([]byte("durable-bytes")); err != nil {
		t.Fatal(err)
	}
	if err := syncFile(f); err != nil {
		t.Fatalf("syncFile(file): %v", err)
	}
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := syncFile(d); err != nil {
		t.Fatalf("syncFile(dir): %v", err)
	}
}

func TestSyncFileDarwinRetryAndFallback(t *testing.T) {
	dir := t.TempDir()
	f, err := os.CreateTemp(dir, "sync-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	orig := fullFsyncFunc
	t.Cleanup(func() { fullFsyncFunc = orig })

	// 1. Retries EINTR until success.
	calls := 0
	fullFsyncFunc = func(fd uintptr) error {
		calls++
		if calls < 3 {
			return unix.EINTR
		}
		return nil
	}
	if err := syncFile(f); err != nil {
		t.Fatalf("syncFile EINTR retry = %v, want nil", err)
	}
	if calls != 3 {
		t.Fatalf("fullFsyncFunc calls = %d, want 3", calls)
	}

	// 2. Falls back to file.Sync() on ENOTSUP, ENOTTY, EINVAL.
	for _, fallbackErr := range []error{unix.ENOTSUP, unix.ENOTTY, unix.EINVAL} {
		fullFsyncFunc = func(uintptr) error { return fallbackErr }
		if err := syncFile(f); err != nil {
			t.Fatalf("syncFile fallback on %v = %v, want nil", fallbackErr, err)
		}
	}

	// 3. Propagates fatal errors (EIO) without falling back.
	fullFsyncFunc = func(uintptr) error { return unix.EIO }
	if err := syncFile(f); !errors.Is(err, unix.EIO) {
		t.Fatalf("syncFile fatal EIO = %v, want EIO", err)
	}
}
