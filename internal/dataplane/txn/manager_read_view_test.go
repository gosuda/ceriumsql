package txn

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
)

// readDatabaseState returns the fixture's durable state bytes.
func readDatabaseState(t *testing.T, directory string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(directory, "database.state"))
	if err != nil {
		t.Fatalf("read database.state: %v", err)
	}
	return data
}

// TestClosedReadViewDoesNotAdvanceDurableFence proves the closed-frontier read
// path never republishes database.state. A poller that rescaned through
// CurrentReadView would certify a fresh fence on every tick and rewrite the
// state file with two fsyncs, which is the idle cost this path removes.
func TestClosedReadViewDoesNotAdvanceDurableFence(t *testing.T) {
	fixture := newCommitFixture(t, nil)
	view, err := fixture.manager.CurrentReadView(t.Context())
	if err != nil {
		t.Fatalf("CurrentReadView: %v", err)
	}
	if err := view.Close(); err != nil {
		t.Fatalf("close current view: %v", err)
	}
	before := readDatabaseState(t, fixture.config.Directory)
	for iteration := range 2 {
		view, err := fixture.manager.ClosedReadView(t.Context())
		if err != nil {
			t.Fatalf("ClosedReadView %d: %v", iteration, err)
		}
		fixture.balance(t, view, 100)
		if err := view.Close(); err != nil {
			t.Fatalf("close closed view %d: %v", iteration, err)
		}
		if after := readDatabaseState(t, fixture.config.Directory); !bytes.Equal(before, after) {
			t.Fatalf("ClosedReadView %d republished database.state", iteration)
		}
	}

	submission, err := fixture.manager.submit(t.Context(), fixture.batch(2, 90), false)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if submission.State != storage.CommitCommitted {
		t.Fatalf("submission state = %v", submission.State)
	}
	// The commit advances the in-memory closed frontier but publishes no durable
	// state; the next closed-frontier read publishes it exactly once.
	view, err = fixture.manager.ClosedReadView(t.Context())
	if err != nil {
		t.Fatalf("ClosedReadView after commit: %v", err)
	}
	fixture.balance(t, view, 90)
	if err := view.Close(); err != nil {
		t.Fatalf("close closed view after commit: %v", err)
	}
	committed := readDatabaseState(t, fixture.config.Directory)
	if bytes.Equal(before, committed) {
		t.Fatal("ClosedReadView after commit did not publish the advanced frontier")
	}
	for iteration := range 2 {
		view, err := fixture.manager.ClosedReadView(t.Context())
		if err != nil {
			t.Fatalf("ClosedReadView after commit %d: %v", iteration, err)
		}
		fixture.balance(t, view, 90)
		if err := view.Close(); err != nil {
			t.Fatalf("close closed view after commit %d: %v", iteration, err)
		}
		if after := readDatabaseState(t, fixture.config.Directory); !bytes.Equal(committed, after) {
			t.Fatalf("ClosedReadView after commit %d republished database.state", iteration)
		}
	}

	// Control: the certifying path does advance the durable fence.
	view, err = fixture.manager.CurrentReadView(t.Context())
	if err != nil {
		t.Fatalf("CurrentReadView after commit: %v", err)
	}
	if err := view.Close(); err != nil {
		t.Fatalf("close current view after commit: %v", err)
	}
	if after := readDatabaseState(t, fixture.config.Directory); bytes.Equal(committed, after) {
		t.Fatal("CurrentReadView did not advance the durable fence")
	}
}

// TestClosedReadViewWithoutFrontier pins the sentinel returned before any closed
// timestamp exists: no durable state is readable without certifying one.
func TestClosedReadViewWithoutFrontier(t *testing.T) {
	manager := &Manager{}
	if _, err := manager.ClosedReadView(context.Background()); !errors.Is(err, ErrNoClosedFrontier) {
		t.Fatalf("ClosedReadView without frontier = %v, want ErrNoClosedFrontier", err)
	}
}
