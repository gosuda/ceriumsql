package schema

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
)

// Entries returns all index entries produced by a single base row. For B-tree
// indexes this yields zero or one entry; for GIN indexes it yields one posting
// entry per distinct extracted token (zero for NULL or empty documents).
func (p *IndexPlan) Entries(ctx context.Context, row *model.Row) ([]*IndexEntry, error) {
	if p == nil {
		return nil, invalidIndexPlan()
	}
	if !p.isGIN {
		entry, err := p.Entry(ctx, row)
		if err != nil || entry == nil {
			return nil, err
		}
		return []*IndexEntry{entry}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if row == nil || row.Deleted {
		return nil, nil
	}
	values, err := p.resolveRowValues(ctx, row)
	if err != nil {
		return nil, err
	}
	if p.predicate != nil {
		predicate, err := p.predicate.Evaluate(ctx, values, model.ExpressionRuntime{})
		if err != nil {
			return nil, err
		}
		if _, err := model.ValueBytes(ctx, predicate, p.limits.EntryBytes); err != nil {
			return nil, indexPlanLimitError(err)
		}
		column := storage.ColumnLayout{Type: model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}, Nullable: true}
		if err := validateIndexPlanValue(ctx, predicate, column); err != nil {
			return nil, err
		}
		if predicate.IsNull || predicate.IntVal == 0 {
			return nil, ctx.Err()
		}
	}
	val := values[p.ginColumn]
	if val.IsNull {
		return nil, nil
	}
	tokens, err := builtin.ExtractGINDocumentTokens(ctx, p.ginLayout, val, p.opClass, p.encoder, p.limits.EntryBytes)
	if err != nil {
		return nil, err
	}
	if len(tokens) == 0 {
		return nil, nil
	}
	ownerKey := bytes.Clone(row.Key)
	entries := make([]*IndexEntry, 0, len(tokens))
	for _, tok := range tokens {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tokCopy := bytes.Clone(tok)
		values := []model.Value{model.BytesVal(tokCopy), model.BytesVal(ownerKey), model.BytesVal(ownerKey)}
		encodedKey, err := p.encoder.EncodePrefix(ctx, p.keyLayout, values[:2], p.limits.EntryBytes)
		if err != nil {
			return nil, err
		}
		if len(encodedKey) == 0 {
			return nil, &IndexKeyImplementationError{Cause: storage.ErrInvalidEncoding}
		}
		entries = append(entries, &IndexEntry{
			Key:       encodedKey,
			ColumnIDs: []model.ColumnID{1, 2, 3},
			Values:    values,
		})
	}
	return entries, ctx.Err()
}

// Entry borrows a complete base row in increasing ColumnID order. No entry is
// published on failure or cancellation, and neither row nor plan is modified.
func (p *IndexPlan) Entry(ctx context.Context, row *model.Row) (*IndexEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p == nil {
		return nil, invalidIndexPlan()
	}
	if row == nil || row.Deleted {
		return nil, nil
	}
	values, err := p.resolveRowValues(ctx, row)
	if err != nil {
		return nil, err
	}
	if p.predicate != nil {
		predicate, err := p.predicate.Evaluate(ctx, values, model.ExpressionRuntime{})
		if err != nil {
			return nil, err
		}
		if _, err := model.ValueBytes(ctx, predicate, p.limits.EntryBytes); err != nil {
			return nil, indexPlanLimitError(err)
		}
		column := storage.ColumnLayout{Type: model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}, Nullable: true}
		if err := validateIndexPlanValue(ctx, predicate, column); err != nil {
			return nil, err
		}
		if predicate.IsNull || predicate.IntVal == 0 {
			return nil, ctx.Err()
		}
	}
	budget := indexPlanBudget{limit: p.limits.EntryBytes}
	if err := budget.add(1, uint64(unsafe.Sizeof(IndexEntry{}))); err != nil {
		return nil, err
	}
	count := len(p.layout.Columns)
	if err := budget.add(uint64(count), uint64(unsafe.Sizeof(model.Value{}))+uint64(unsafe.Sizeof(model.ColumnID(0)))); err != nil {
		return nil, err
	}
	entry := &IndexEntry{ColumnIDs: make([]model.ColumnID, count), Values: make([]model.Value, count)}
	for i := range entry.ColumnIDs {
		entry.ColumnIDs[i] = model.ColumnID(i + 1)
	}
	hasNull := false
	for i, key := range p.keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var value model.Value
		if key.expression != nil {
			var err error
			value, err = key.expression.Evaluate(ctx, values, model.ExpressionRuntime{})
			if err != nil {
				return nil, err
			}
		} else {
			value = values[key.column]
		}
		owned, err := copyIndexPlanValue(ctx, value, p.layout.Columns[i], &budget)
		if err != nil {
			return nil, err
		}
		entry.Values[i] = owned
		hasNull = hasNull || owned.IsNull
	}
	// Deferred-key storage retains the base owner in the physical key. A
	// pre-publication build still enforces uniqueness separately, while a
	// published deferrable constraint validates the final transaction overlay.
	disambiguator := model.BytesVal(nil)
	if !p.unique || p.deferred || p.disambiguated || (hasNull && !p.nullsNotDistinct) {
		disambiguator.BytesVal = row.Key
	}
	for offset, value := range [...]model.Value{disambiguator, model.BytesVal(row.Key)} {
		slot := len(p.keys) + offset
		owned, err := copyIndexPlanValue(ctx, value, p.layout.Columns[slot], &budget)
		if err != nil {
			return nil, err
		}
		entry.Values[slot] = owned
	}
	for i, source := range p.includes {
		slot := len(p.keys) + 2 + i
		owned, err := copyIndexPlanValue(ctx, values[source], p.layout.Columns[slot], &budget)
		if err != nil {
			return nil, err
		}
		entry.Values[slot] = owned
	}
	key, err := p.encoder.EncodePrefix(ctx, p.keyLayout, entry.Values[:len(p.keyLayout)], budget.limit-budget.used)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(key) == 0 {
		return nil, &IndexKeyImplementationError{Cause: storage.ErrInvalidEncoding}
	}
	if err := budget.add(uint64(cap(key)), 1); err != nil {
		return nil, err
	}
	entry.Key = key
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return entry, nil
}

// resolveRowValues validates row and returns full logical column values (width
// len(p.baseColumns)). Both full logical rows (from foreground DML) and
// persisted physical rows (len(p.baseStoredColumns), from backfill/validation)
// are accepted; virtual generated columns are materialized when reading
// persisted physical rows.
func (p *IndexPlan) resolveRowValues(ctx context.Context, row *model.Row) ([]model.Value, error) {
	if len(row.Key) == 0 {
		return nil, indexPlanValueError(0, storage.ErrUnnormalizedBatch)
	}
	hasVirtual := len(p.baseStoredColumns) != len(p.baseColumns)
	physicalInput := hasVirtual && len(row.Values) == len(p.baseStoredColumns)
	if !physicalInput && len(row.Values) != len(p.baseColumns) {
		return nil, indexPlanValueError(0, storage.ErrUnnormalizedBatch)
	}
	budget := indexPlanBudget{limit: p.limits.EntryBytes}
	if err := budget.add(1, uint64(unsafe.Sizeof(model.Row{}))); err != nil {
		return nil, err
	}
	if err := budget.add(uint64(len(row.Key)), 1); err != nil {
		return nil, err
	}
	if err := budget.add(uint64(len(p.baseColumns)), uint64(unsafe.Sizeof(model.Value{}))); err != nil {
		return nil, err
	}
	values := row.Values
	if physicalInput {
		values = make([]model.Value, len(p.baseColumns))
		for i, column := range p.baseColumns {
			if p.baseVirtual[i] {
				values[i] = model.NullVal(column.Type.Storage)
			}
		}
		for storedIdx, logicalIdx := range p.baseStoredIndex {
			val := row.Values[storedIdx]
			size, err := model.ValueBytes(ctx, val, budget.limit-budget.used)
			if err != nil {
				return nil, indexPlanLimitError(err)
			}
			budget.used += size
			if err := validateIndexPlanValue(ctx, val, p.baseColumns[logicalIdx]); err != nil {
				return nil, err
			}
			values[logicalIdx] = val
		}
		for i, column := range p.baseColumns {
			if !p.baseVirtual[i] {
				continue
			}
			if len(p.baseVirtualExprs) == len(p.baseColumns) && p.baseVirtualExprs[i] != nil {
				evaluated, err := p.baseVirtualExprs[i].Evaluate(ctx, values, model.ExpressionRuntime{})
				if err != nil {
					return nil, err
				}
				size, err := model.ValueBytes(ctx, evaluated, budget.limit-budget.used)
				if err != nil {
					return nil, indexPlanLimitError(err)
				}
				budget.used += size
				if err := validateIndexPlanValue(ctx, evaluated, column); err != nil {
					return nil, err
				}
				values[i] = evaluated
			} else if len(p.referencesVirtual) == len(p.baseColumns) && p.referencesVirtual[i] {
				return nil, errColumnExpressions
			}
		}
	} else {
		for i, value := range values {
			size, err := model.ValueBytes(ctx, value, budget.limit-budget.used)
			if err != nil {
				return nil, indexPlanLimitError(err)
			}
			budget.used += size
			if err := validateIndexPlanValue(ctx, value, p.baseColumns[i]); err != nil {
				return nil, err
			}
		}
	}
	scratch := indexPlanBudget{limit: p.limits.EntryBytes}
	if err := scratch.add(uint64(len(p.baseKeyColumns)), uint64(unsafe.Sizeof(model.Value{}))); err != nil {
		return nil, err
	}
	keyValues := make([]model.Value, len(p.baseKeyColumns))
	for i, column := range p.baseKeyColumns {
		keyValues[i] = values[column]
	}
	key, err := p.encoder.EncodePrefix(ctx, p.baseKeyLayout, keyValues, scratch.limit-scratch.used)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := scratch.add(uint64(cap(key)), 1); err != nil {
		return nil, err
	}
	if !bytes.Equal(key, row.Key) {
		return nil, &model.Error{Code: "XX001", Message: "secondary index source row has an inconsistent primary key", Cause: storage.ErrCorruptStorage}
	}
	return values, ctx.Err()
}

func copyIndexPlanValue(ctx context.Context, value model.Value, column storage.ColumnLayout, budget *indexPlanBudget) (model.Value, error) {
	owned, size, err := model.CopyValue(ctx, value, budget.limit-budget.used)
	if err != nil {
		return model.Value{}, indexPlanLimitError(err)
	}
	budget.used += size
	if err := validateIndexPlanValue(ctx, owned, column); err != nil {
		return model.Value{}, err
	}
	return owned, nil
}

func validateIndexPlanValue(ctx context.Context, value model.Value, column storage.ColumnLayout) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	layout := model.TypeLayout{Type: column.Type, Children: column.Children}
	if err := storage.ValidateStoredValue(ctx, value, layout); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return indexPlanValueError(column.ID, err)
	}
	if value.IsNull && !column.Nullable {
		return &model.Error{Code: "23502", Message: fmt.Sprintf("null value in secondary index column %d", column.ID), Cause: storage.ErrUnnormalizedBatch}
	}
	if err := validateIndexPlanValueShape(ctx, value); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return indexPlanValueError(column.ID, err)
	}
	return nil
}

// CopyValue/ValueBytes has already bounded the complete payload tree, including
// inactive NULL payloads, before storage's layout-directed traversal reaches it.
func validateIndexPlanValueShape(ctx context.Context, value model.Value) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if value.IsNull {
		return nil
	}
	if value.Type == model.TypeBoolean && value.IntVal != 0 && value.IntVal != 1 {
		return storage.ErrUnnormalizedBatch
	}
	if value.Type == model.TypeComposite && len(value.Dimensions) != 0 {
		return storage.ErrUnnormalizedBatch
	}
	if value.Type == model.TypeArray || value.Type == model.TypeComposite {
		for _, child := range value.ArrayVal {
			if err := validateIndexPlanValueShape(ctx, child); err != nil {
				return err
			}
		}
	}
	return nil
}

func indexPlanValueError(column model.ColumnID, cause error) error {
	return &model.Error{Code: "42804", Message: fmt.Sprintf("invalid secondary index input for column %d", column), Cause: errors.Join(storage.ErrUnnormalizedBatch, cause)}
}
