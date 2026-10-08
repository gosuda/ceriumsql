package txn

import (
	"context"
	"errors"

	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
)

// ErrNoClosedFrontier reports a manager that has not published any closed
// timestamp yet, so no durable state exists to read without certifying one.
var ErrNoClosedFrontier = errors.New("no closed frontier has been published")

type managerReadView struct {
	storage.SnapshotReader
	timestamp model.Timestamp
}

func (view *managerReadView) Timestamp() model.Timestamp { return view.timestamp }

// CurrentReadView owns a certified current snapshot with its exact selected
// timestamp. The caller closes it; Manager and its Clock remain borrowed.
func (manager *Manager) CurrentReadView(ctx context.Context) (ReadView, error) {
	reader, timestamp, err := manager.openStrongSnapshot(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &managerReadView{SnapshotReader: reader, timestamp: timestamp}, nil
}

// ClosedReadView owns a snapshot at the already published closed frontier. It
// never certifies a new instant, so it never advances the durable read fence;
// pollers that rescan durable state use it instead of CurrentReadView.
func (manager *Manager) ClosedReadView(ctx context.Context) (ReadView, error) {
	manager.mu.Lock()
	closed := manager.frontier.ClosedTS
	manager.mu.Unlock()
	if closed == 0 {
		return nil, ErrNoClosedFrontier
	}
	reader, err := manager.HistoricalSnapshot(ctx, closed)
	if err != nil {
		return nil, err
	}
	return &managerReadView{SnapshotReader: reader, timestamp: closed}, nil
}
