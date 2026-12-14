package neosepia

import (
	"context"
	"errors"
	"slices"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
)

// Overlay values are already typed; only requested and predicate columns enter
// reusable vectors. Committed columns continue borrowing their original PAX block.
func (cursor *paxScanCursor) loadOwn(ctx context.Context, mutation *storage.Mutation) error {
	if mutation.Target != cursor.spec.Target {
		return storage.ErrInvalidTarget
	}
	if len(mutation.ColumnIDs) != len(mutation.Values) {
		return storage.ErrUnnormalizedBatch
	}
	for i, id := range mutation.ColumnIDs {
		if id == 0 || (i > 0 && mutation.ColumnIDs[i-1] >= id) {
			return storage.ErrUnnormalizedBatch
		}
	}
	if cursor.own == nil {
		if err := cursor.initializeOwn(); err != nil {
			return err
		}
	}
	for i, slot := range cursor.ownSlots {
		position, ok := slices.BinarySearch(mutation.ColumnIDs, cursor.ownIDs[i])
		if !ok {
			clear(cursor.ownValues)
			return storage.ErrUnnormalizedBatch
		}
		value := mutation.Values[position]
		if value.IsNull && !cursor.spec.Layout[slot].Nullable {
			clear(cursor.ownValues)
			return storage.ErrUnnormalizedBatch
		}
		cursor.ownValues[i] = value
	}
	return cursor.appendOwnValues(ctx)
}

// loadMem materializes a committed memtable row directly into the scan cursor's
// reusable columnar builder, applying schema-evolution defaults when the row
// predates the current DescriptorVersion.
func (cursor *paxScanCursor) loadMem(ctx context.Context, entry *memEntry) error {
	if err := validateScanTarget(cursor.spec.Target, entry.target); err != nil {
		return err
	}
	if len(entry.columnIDs) != len(entry.values) {
		return storage.ErrCorruptStorage
	}
	if cursor.own == nil {
		if err := cursor.initializeOwn(); err != nil {
			return err
		}
	}
	for i, slot := range cursor.ownSlots {
		position, ok := slices.BinarySearch(entry.columnIDs, cursor.ownIDs[i])
		var value model.Value
		if ok {
			value = entry.values[position]
		} else {
			if entry.target.DescriptorVersion == cursor.spec.Target.DescriptorVersion {
				clear(cursor.ownValues)
				return storage.ErrCorruptStorage
			}
			layout := cursor.spec.Layout[slot]
			if layout.HasMissingValue {
				value = layout.MissingValue
			} else if layout.Nullable {
				value = model.NullVal(layout.Type.Storage)
			} else {
				clear(cursor.ownValues)
				return storage.ErrCorruptStorage
			}
		}
		if value.IsNull && !cursor.spec.Layout[slot].Nullable {
			clear(cursor.ownValues)
			return storage.ErrCorruptStorage
		}
		cursor.ownValues[i] = value
	}
	return cursor.appendOwnValues(ctx)
}

func (cursor *paxScanCursor) appendOwnValues(ctx context.Context) error {
	cursor.ownBatch.Reset()
	err := cursor.own.Append(ctx, cursor.ownValues)
	if errors.Is(err, columnar.ErrBatchBudget) && cursor.own.Rows() == 0 {
		if resetErr := cursor.recreateOwn(); resetErr == nil {
			err = cursor.own.Append(ctx, cursor.ownValues)
		} else {
			err = errors.Join(err, resetErr)
		}
	}
	clear(cursor.ownValues)
	if err != nil {
		if cursor.own != nil {
			return errors.Join(err, cursor.own.Publish(&cursor.ownBatch))
		}
		return err
	}
	return cursor.own.Publish(&cursor.ownBatch)
}

func (cursor *paxScanCursor) ownBudget() uint64 {
	budget := cursor.spec.OverlayBlockBytes
	if cursor.spec.Overlay == nil && budget < cursor.spec.MaxBytes {
		budget = cursor.spec.MaxBytes
	}
	return budget
}

func ownFixedOverhead(count int) uint64 {
	return uint64(unsafe.Sizeof(columnar.Builder{})) + uint64(count)*(uint64(unsafe.Sizeof(model.TypeLayout{}))+uint64(unsafe.Sizeof(model.Value{}))+uint64(unsafe.Sizeof(columnar.Vector{}))+uint64(unsafe.Sizeof(int(0)))+uint64(unsafe.Sizeof(model.ColumnID(0))))
}

func (cursor *paxScanCursor) newOwnBuilder(layouts []model.TypeLayout) (*columnar.Builder, columnar.Batch, error) {
	count := len(layouts)
	budget := cursor.ownBudget()
	fixed := ownFixedOverhead(count)
	if fixed > budget {
		return nil, columnar.Batch{}, columnar.ErrBatchBudget
	}
	builder, err := columnar.NewBuilder(layouts, columnar.BuilderOptions{MaxRows: cursor.spec.MaxRows, MaxBytes: budget - fixed})
	if err != nil {
		return nil, columnar.Batch{}, err
	}
	batch := columnar.Batch{Columns: make([]columnar.Vector, count)}
	if err := builder.Publish(&batch); err != nil {
		return nil, columnar.Batch{}, errors.Join(err, builder.Close())
	}
	return builder, batch, nil
}

// recreateOwn rebuilds only the columnar builder and batch after an empty-builder
// ErrBatchBudget so populated cursor.ownValues, cursor.ownIDs, and cursor.ownSlots
// remain intact for the retry Append.
func (cursor *paxScanCursor) recreateOwn() error {
	if cursor.own != nil {
		err := cursor.own.Close()
		cursor.own = nil
		if err != nil {
			return err
		}
	}
	count := len(cursor.ownSlots)
	if ownFixedOverhead(count) > cursor.ownBudget() {
		return columnar.ErrBatchBudget
	}
	layouts := make([]model.TypeLayout, count)
	for i, slot := range cursor.ownSlots {
		column := cursor.spec.Layout[slot]
		layouts[i] = model.TypeLayout{Type: column.Type, Children: column.Children}
	}
	builder, batch, err := cursor.newOwnBuilder(layouts)
	if err != nil {
		return err
	}
	cursor.own = builder
	cursor.ownBatch = batch
	return nil
}

func (cursor *paxScanCursor) initializeOwn() error {
	var predicateIDs []model.ColumnID
	if cursor.spec.Predicate != nil {
		predicateIDs = cursor.spec.Predicate.Columns()
	}
	count := 0
	for _, column := range cursor.spec.Layout {
		if slices.Contains(cursor.spec.Projection, column.ID) || slices.Contains(predicateIDs, column.ID) {
			count++
		}
	}
	if ownFixedOverhead(count) > cursor.ownBudget() {
		return columnar.ErrBatchBudget
	}
	layouts := make([]model.TypeLayout, count)
	ids := make([]model.ColumnID, count)
	slots := make([]int, count)
	next := 0
	for slot, column := range cursor.spec.Layout {
		if !slices.Contains(cursor.spec.Projection, column.ID) && !slices.Contains(predicateIDs, column.ID) {
			continue
		}
		layouts[next] = model.TypeLayout{Type: column.Type, Children: column.Children}
		ids[next] = column.ID
		slots[next] = slot
		next++
	}
	builder, batch, err := cursor.newOwnBuilder(layouts)
	if err != nil {
		return err
	}
	cursor.own = builder
	cursor.ownBatch = batch
	cursor.ownIDs = ids
	cursor.ownSlots = slots
	cursor.ownValues = make([]model.Value, count)
	return nil
}
