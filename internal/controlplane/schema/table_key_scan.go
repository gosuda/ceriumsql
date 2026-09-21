package schema

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"unsafe"

	"z.gfire.dev/supersql/internal/columnar"
	"z.gfire.dev/supersql/internal/dataplane/storage"
	"z.gfire.dev/supersql/internal/model"
)

func NewTableKeyScan(ctx context.Context, reader storage.SnapshotReader, decoder storage.KeyDecoder, encoder storage.KeyEncoder, job Job, target storage.ObjectRef, columns []storage.ColumnLayout, keyLayout []storage.KeyColumn, limits BackfillScanLimits) (_ *IndexKeyScan, err error) {
	if reader == nil || decoder == nil || encoder == nil || target.ObjectID != job.TableID {
		return nil, ErrJobRecord
	}
	if err := target.Validate(); err != nil {
		return nil, err
	}
	wrongJob := job.Kind == AddIndexJob || job.State != JobBackfilling
	invalidProtection := job.SnapshotTS <= 0 || job.ProtectedTimestamp != job.SnapshotTS
	if wrongJob || invalidProtection {
		return nil, ErrJobRecord
	}
	if limits.BatchRows <= 0 || limits.MaxKeyBytes == 0 || limits.WorkBytes == 0 || limits.MaxKeyBytes > uint64(math.MaxInt)/16 || len(keyLayout) == 0 {
		return nil, ErrJobLimit
	}
	if uint64(len(job.ResumeKey)) > limits.MaxKeyBytes {
		return nil, ErrJobLimit
	}
	columnIDs := make([]model.ColumnID, len(keyLayout))
	for i, key := range keyLayout {
		if key.ColumnID == 0 || i > 0 && key.ColumnID == keyLayout[i-1].ColumnID {
			return nil, storage.ErrInvalidLayout
		}
		position, ok := slices.BinarySearchFunc(columns, key.ColumnID, func(column storage.ColumnLayout, id model.ColumnID) int {
			switch {
			case column.ID < id:
				return -1
			case column.ID > id:
				return 1
			default:
				return 0
			}
		})
		if !ok || !scanTypeLayoutEqual(model.TypeLayout{Type: columns[position].Type, Children: columns[position].Children}, model.TypeLayout{Type: key.Type, Children: key.Children}) {
			return nil, storage.ErrInvalidLayout
		}
		columnIDs[i] = key.ColumnID
	}
	width := uint64(len(keyLayout))
	fixed := uint64(unsafe.Sizeof(IndexKeyScan{})) + uint64(unsafe.Sizeof(storage.PushdownPlan{})) + 4096
	unit := uint64(unsafe.Sizeof(model.Value{})) + uint64(unsafe.Sizeof(columnar.Vector{})) + uint64(unsafe.Sizeof(model.ColumnID(0)))
	if width > (math.MaxUint64-fixed)/unit {
		return nil, ErrJobLimit
	}
	fixed += width * unit
	for _, key := range keyLayout {
		if key.Type.ID == 1700 {
			if fixed > math.MaxUint64-(1<<20) {
				return nil, ErrJobLimit
			}
			fixed += 1 << 20
		}
	}
	if fixed > limits.WorkBytes || limits.MaxKeyBytes > (limits.WorkBytes-fixed)/4 {
		return nil, ErrJobLimit
	}
	fixed += 4 * limits.MaxKeyBytes
	perKey := limits.MaxKeyBytes + uint64(unsafe.Sizeof([]byte{}))
	rows := min(uint64(limits.BatchRows), (limits.WorkBytes-fixed)/perKey)
	if rows == 0 || rows > uint64(math.MaxInt) {
		return nil, ErrJobLimit
	}
	bound := storage.KeyBound{Unbounded: true}
	if len(job.ResumeKey) != 0 {
		values, decodeErr := decoder.DecodeKey(ctx, keyLayout, job.ResumeKey, limits.WorkBytes-fixed+4*limits.MaxKeyBytes)
		if decodeErr != nil {
			return nil, decodeErr
		}
		bound = storage.KeyBound{Values: values, Inclusive: false}
	}
	request := storage.PushdownRequest{Target: target, Layout: columns, KeyLayout: keyLayout, ColumnIDs: columnIDs, Spans: []storage.KeySpan{{Lower: bound, Upper: storage.KeyBound{Unbounded: true}}}}
	scan := &IndexKeyScan{reader: reader, encoder: encoder, layout: keyLayout, values: make([]model.Value, len(columnIDs)), last: bytes.Clone(job.ResumeKey), maximum: limits.MaxKeyBytes, rows: int(rows), batch: columnar.Batch{Columns: make([]columnar.Vector, 0, len(columnIDs))}}
	defer func() {
		if err != nil {
			err = errors.Join(err, scan.Close())
		}
	}()
	scan.plan, err = reader.PlanScan(ctx, request)
	if err != nil {
		return nil, err
	}
	plan := scan.plan
	wrongSnapshot := plan.SnapshotTS != job.SnapshotTS || plan.Request.Target != request.Target
	filtered := !plan.Accepted.Empty() || !plan.Residual.Empty() || plan.AppliedLimit.Enabled
	wrongOutput := !slices.Equal(plan.Projection, columnIDs) || len(plan.Ordering) != len(keyLayout)
	if wrongSnapshot || filtered || wrongOutput {
		return nil, storage.ErrInvalidScanPlan
	}
	for i, key := range keyLayout {
		if plan.Ordering[i] != (storage.ScanOrdering{KeyOrdinal: uint32(i), Type: key.Type, Descending: key.Descending, NullsFirst: key.NullsFirst}) {
			return nil, storage.ErrInvalidScanPlan
		}
	}
	expected, err := storage.HashPushdownPlan(ctx, storage.PushdownPlan{Request: request, SnapshotTS: job.SnapshotTS}, limits.WorkBytes)
	if err != nil {
		return nil, err
	}
	actual, err := storage.HashPushdownPlan(ctx, storage.PushdownPlan{Request: plan.Request, SnapshotTS: plan.SnapshotTS}, limits.WorkBytes)
	if err != nil {
		return nil, err
	}
	if expected != actual || plan.Binding == ([32]byte{}) {
		return nil, storage.ErrInvalidScanPlan
	}
	scan.cursor, err = reader.VectorizedScan(ctx, plan)
	if err != nil {
		return nil, err
	}
	if scan.cursor == nil {
		return nil, storage.ErrInvalidScanPlan
	}
	return scan, nil
}

func scanTypeLayoutEqual(left, right model.TypeLayout) bool {
	if left.Type != right.Type || len(left.Children) != len(right.Children) {
		return false
	}
	for i := range left.Children {
		if !scanTypeLayoutEqual(left.Children[i], right.Children[i]) {
			return false
		}
	}
	return true
}
