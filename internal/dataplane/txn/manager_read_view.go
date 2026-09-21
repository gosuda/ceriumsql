package txn

import (
	"context"

	"z.gfire.dev/supersql/internal/dataplane/storage"
	"z.gfire.dev/supersql/internal/model"
)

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
