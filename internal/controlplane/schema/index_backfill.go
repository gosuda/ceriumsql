package schema

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/dataplane/txn"
	"github.com/gosuda/supersql-alpha/internal/model"
)

// MaxRows and MaxKeyBytes bound the entire borrowed key chunk. WorkBytes bounds
// row, entry, owner, projection and checkpoint workspace; zero admits nothing.
// Native reads, staged mutations and expression internals retain their own quotas.
type BackfillLimits struct {
	MaxRows     uint64
	MaxKeyBytes uint64
	WorkBytes   uint64
}

var errIndexBackfillChunk = &model.Error{Code: "22023", Message: "invalid index backfill chunk", Cause: storage.ErrInvalidMutation}

// BackfillChunk stages latest-row index entries and their durable checkpoint in
// the caller's statement. Errors require rollback of that statement; the returned
// job is not committed. Resolve an indeterminate commit before retrying a chunk.
// Keys select work at the job's protected snapshot, never supply row values.
func (s *IndexSet) BackfillChunk(ctx context.Context, transaction txn.MutationApplier, jobs *JobStore, expected Job, keys [][]byte, complete bool, limits BackfillLimits) (Job, error) {
	return s.backfillChunk(ctx, transaction, jobs, expected, expected.Attempt, keys, complete, limits)
}

func (s *IndexSet) backfillChunk(ctx context.Context, transaction txn.MutationApplier, jobs *JobStore, expected Job, attempt uint64, keys [][]byte, complete bool, limits BackfillLimits) (Job, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	if s == nil || s.table == nil || transaction == nil || jobs == nil || jobs.normalizer == nil {
		return Job{}, errIndexBackfillChunk
	}
	if limits.MaxRows == 0 || limits.MaxKeyBytes == 0 || limits.WorkBytes == 0 || limits.WorkBytes > math.MaxInt || uint64(len(keys)) > limits.MaxRows {
		return Job{}, errIndexSetLimit
	}
	memory, err := backfillJobWorkspace(jobs, limits.WorkBytes)
	if err != nil {
		return Job{}, err
	}
	current, err := jobs.Get(ctx, transaction, expected.ID)
	if err != nil {
		return Job{}, err
	}
	if !sameBackfillJob(current, expected) {
		return Job{}, ErrJobChanged
	}
	if current.Kind != AddIndexJob || current.State != JobBackfilling || current.Revision == math.MaxUint64 || current.SnapshotTS <= 0 || current.ProtectedTimestamp != current.SnapshotTS {
		return Job{}, ErrJobTransition
	}
	binding, found := s.index(current.MutationID)
	if !found || binding.plan == nil || binding.target != binding.plan.target {
		return Job{}, errIndexSetDescriptor
	}
	physical := s.table.Physical()
	target := storage.ObjectRef{ObjectID: s.table.ID(), Generation: physical.Generation, DescriptorVersion: s.table.Version(), EncodingVersion: physical.EncodingVersion}
	invalidTable := !tableShapedKind(s.table.Kind()) || s.table.State() != model.StatePublic
	wrongTarget := s.target != target || s.target.ObjectID != current.TableID
	wrongPlan := binding.plan.tableID != current.TableID || binding.plan.tableVersion != s.target.DescriptorVersion
	if invalidTable || wrongTarget || wrongPlan {
		return Job{}, errIndexSetDescriptor
	}
	if binding.plan.State() != model.StateWriteOnly && binding.plan.State() != model.StatePublic {
		return Job{}, ErrJobTransition
	}
	if len(keys) == 0 && !complete {
		return Job{}, errIndexBackfillChunk
	}
	remainingKeys := limits.MaxKeyBytes
	previous := current.ResumeKey
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return Job{}, err
		}
		if uint64(len(key)) > remainingKeys {
			return Job{}, errIndexSetLimit
		}
		remainingKeys -= uint64(len(key))
		if len(key) == 0 || bytes.Compare(key, previous) <= 0 {
			return Job{}, errIndexBackfillChunk
		}
		previous = key
	}
	next := current
	next.Revision++
	next.Attempt = attempt
	if complete {
		next.State = JobValidating
	}
	if len(keys) != 0 {
		next.ResumeKey = keys[len(keys)-1]
	}
	if uint64(len(next.ResumeKey)) > jobs.options.KeyBytes || uint64(len(next.FailureKey)) > jobs.options.KeyBytes {
		return Job{}, ErrJobLimit
	}
	if err := validJob(next, jobs.options.RecordBytes); err != nil {
		return Job{}, err
	}
	if err := memory.charge(1, uint64(len(next.ResumeKey))); err != nil {
		return Job{}, err
	}
	if len(keys) != 0 {
		if err := memory.charge(1, s.workspaceBytes); err != nil {
			return Job{}, err
		}
		if err := memory.charge(1, binding.plan.entryBytes()); err != nil {
			return Job{}, err
		}
		if err := memory.charge(uint64(len(binding.plan.baseStoredColumns)), uint64(unsafe.Sizeof(model.ColumnID(0)))); err != nil {
			return Job{}, err
		}
		// The checkpoint cannot alias the scan batch that the caller may reuse.
		next.ResumeKey = bytes.Clone(next.ResumeKey)
		storedColumns := binding.plan.baseStoredColumns
		columns := make([]model.ColumnID, len(storedColumns))
		for i, column := range storedColumns {
			if err := ctx.Err(); err != nil {
				return Job{}, err
			}
			columns[i] = column.ID
		}
		request := storage.ReadRequest{Target: s.target, ColumnIDs: columns, Layout: storedColumns}
		expandPoint := func(key []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			request.Key = key
			row, err := transaction.Get(ctx, request)
			if err != nil {
				if indexRowAbsent(err) {
					return nil
				}
				return indexJobFailure(key, err)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if row.Deleted {
				return nil
			}
			if !bytes.Equal(row.Key, key) {
				return indexJobFailure(key, &model.Error{Code: "XX001", Message: "index backfill read returned a different base key", Cause: storage.ErrCorruptStorage})
			}
			if err := binding.expand(ctx, transaction, nil, &row, s.limits.EntryBytes); err != nil {
				return indexJobFailure(key, err)
			}
			return nil
		}
		viewOpener, hasReadView := transaction.(backfillRangeViewOpener)
		decoder, hasDecoder := binding.plan.encoder.(storage.KeyDecoder)
		rowBufferBudget := memory.remaining / 2
		if hasReadView && hasDecoder && len(keys) > 1 && rowBufferBudget >= binding.plan.entryBytes() {
			for start := 0; start < len(keys); {
				if err := ctx.Err(); err != nil {
					return Job{}, err
				}
				if len(keys)-start == 1 {
					if err := expandPoint(keys[start]); err != nil {
						return Job{}, err
					}
					break
				}
				lowerVals, lowerErr := decoder.DecodeKey(ctx, binding.plan.baseKeyLayout, keys[start], binding.plan.entryBytes())
				upperVals, upperErr := decoder.DecodeKey(ctx, binding.plan.baseKeyLayout, keys[len(keys)-1], binding.plan.entryBytes())
				if lowerErr != nil || upperErr != nil {
					for _, key := range keys[start:] {
						if err := expandPoint(key); err != nil {
							return Job{}, err
						}
					}
					break
				}
				rows, nextStart, usePoint, scanErr := backfillReadRangeWindow(ctx, viewOpener, s.target, binding.plan, columns, keys, start, lowerVals, upperVals, rowBufferBudget)
				if scanErr != nil {
					if err := ctx.Err(); err != nil {
						return Job{}, err
					}
					if errors.Is(scanErr, context.Canceled) || errors.Is(scanErr, context.DeadlineExceeded) {
						return Job{}, scanErr
					}
					if isBackfillRangeBudgetError(scanErr) {
						for _, key := range keys[start:] {
							if err := expandPoint(key); err != nil {
								return Job{}, err
							}
						}
						break
					}
					return Job{}, indexJobFailure(keys[start], scanErr)
				}
				if usePoint {
					if err := expandPoint(keys[nextStart]); err != nil {
						return Job{}, err
					}
					start = nextStart + 1
					continue
				}
				for i := range rows {
					if err := ctx.Err(); err != nil {
						return Job{}, err
					}
					if err := binding.expand(ctx, transaction, nil, &rows[i], s.limits.EntryBytes); err != nil {
						return Job{}, indexJobFailure(rows[i].Key, err)
					}
				}
				start = nextStart
			}
		} else {
			for _, key := range keys {
				if err := expandPoint(key); err != nil {
					return Job{}, err
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	if err := jobs.Update(ctx, transaction, current.Revision, next); err != nil {
		return Job{}, err
	}
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	return next, nil
}

func sameBackfillJob(current, expected Job) bool {
	return current.Revision == expected.Revision &&
		current.ID == expected.ID && current.TableID == expected.TableID && current.MutationID == expected.MutationID &&
		current.Kind == expected.Kind && current.State == expected.State &&
		current.SourceVersion == expected.SourceVersion && current.TargetVersion == expected.TargetVersion &&
		current.SnapshotTS == expected.SnapshotTS && current.ProtectedTimestamp == expected.ProtectedTimestamp &&
		current.Attempt == expected.Attempt && current.ErrorCode == expected.ErrorCode &&
		bytes.Equal(current.ResumeKey, expected.ResumeKey) && bytes.Equal(current.FailureKey, expected.FailureKey)
}

func backfillJobWorkspace(jobs *JobStore, maximum uint64) (indexSetBudget, error) {
	memory := indexSetBudget{remaining: maximum}
	// Update overlaps its encoded successor, locked predecessor and active-job
	// check with this call's owned job. Codec results have separate key limits.
	if err := memory.charge(8, jobs.options.RecordBytes); err != nil {
		return indexSetBudget{}, err
	}
	if err := memory.charge(4, jobs.options.KeyBytes); err != nil {
		return indexSetBudget{}, err
	}
	fixed := 4*uint64(unsafe.Sizeof(Job{})) + 4*uint64(unsafe.Sizeof(model.Row{})) +
		4*uint64(unsafe.Sizeof(storage.ReadRequest{})) + 8*uint64(unsafe.Sizeof(model.Value{})) +
		8*uint64(unsafe.Sizeof(storage.ColumnLayout{})) + 2*uint64(unsafe.Sizeof(storage.Mutation{})) +
		8*uint64(unsafe.Sizeof(model.ColumnID(0))) + 4*9
	if err := memory.charge(1, fixed); err != nil {
		return indexSetBudget{}, err
	}
	return memory, nil
}

type backfillRangeViewOpener interface {
	ReadView(context.Context, []txn.ReadDependency) (txn.ReadView, error)
}

func isBackfillRangeBudgetError(err error) bool {
	if errors.Is(err, columnar.ErrBatchBudget) || errors.Is(err, model.ErrValueBudget) || errors.Is(err, ErrIndexLimit) {
		return true
	}
	var sqlErr *model.Error
	if errors.As(err, &sqlErr) && len(sqlErr.Code) >= 2 {
		prefix := sqlErr.Code[:2]
		return prefix == "53" || prefix == "54"
	}
	return false
}

func backfillReadRangeWindow(ctx context.Context, opener backfillRangeViewOpener, target storage.ObjectRef, plan *IndexPlan, storedIDs []model.ColumnID, keys [][]byte, start int, lowerVals, upperVals []model.Value, budget uint64) (rows []model.Row, nextStart int, fallbackPoint bool, err error) {
	span := storage.KeySpan{
		Lower: storage.KeyBound{Values: lowerVals, Inclusive: true},
		Upper: storage.KeyBound{Values: upperVals, Inclusive: true},
	}
	view, err := opener.ReadView(ctx, []txn.ReadDependency{{Target: target, KeyLayout: plan.baseKeyLayout, Spans: []storage.KeySpan{span}}})
	if err != nil {
		return nil, start, false, err
	}
	defer func() { err = errors.Join(err, view.Close()) }()
	storedCols := plan.baseStoredColumns
	request := storage.PushdownRequest{
		Target:    target,
		Layout:    storedCols,
		KeyLayout: plan.baseKeyLayout,
		ColumnIDs: storedIDs,
		Spans:     []storage.KeySpan{span},
	}
	scanPlan, err := view.PlanScan(ctx, request)
	if scanPlan.Binding != ([32]byte{}) {
		defer func() { err = errors.Join(err, view.ReleasePlan(scanPlan)) }()
	}
	if err != nil {
		return nil, start, false, err
	}
	cursor, err := view.VectorizedScan(ctx, scanPlan)
	if cursor != nil {
		defer func() { err = errors.Join(err, cursor.Close()) }()
	}
	if err != nil {
		return nil, start, false, err
	}
	if cursor == nil {
		return nil, start, false, storage.ErrInvalidScanPlan
	}
	batchRows := min(len(keys)-start, 256)
	batch := columnar.Batch{MaxRows: batchRows, Columns: make([]columnar.Vector, 0, len(storedCols))}
	defer batch.Reset()
	keyValues := make([]model.Value, len(plan.baseStoredKeyColumns))
	keyPos := start
	var usedBytes uint64
	rowFixed := uint64(unsafe.Sizeof(model.Row{})) + uint64(len(storedCols))*uint64(unsafe.Sizeof(model.Value{}))
	for keyPos < len(keys) {
		if err := ctx.Err(); err != nil {
			return nil, start, false, err
		}
		batch.Reset()
		batch.MaxRows = batchRows
		if nextErr := cursor.Next(ctx, &batch); nextErr != nil {
			if nextErr == io.EOF {
				return rows, len(keys), false, nil
			}
			return nil, start, false, nextErr
		}
		if batch.Rows() > batchRows || len(batch.Columns) != len(storedCols) {
			return nil, start, false, columnar.ErrInvalidBatch
		}
		if err := batch.Validate(max(batch.Length, batchRows)); err != nil {
			return nil, start, false, err
		}
		for lane := range batch.Rows() {
			if err := ctx.Err(); err != nil {
				return nil, start, false, err
			}
			rowLane := batch.Lane(lane)
			remaining := plan.entryBytes()
			for i, colIdx := range plan.baseStoredKeyColumns {
				val, used, copyErr := columnar.CopyValue(ctx, &batch.Columns[colIdx], rowLane, remaining)
				if copyErr != nil {
					return nil, start, false, copyErr
				}
				keyValues[i] = val
				remaining -= used
			}
			rowKey, encErr := plan.encoder.EncodePrefix(ctx, plan.baseKeyLayout, keyValues, plan.entryBytes())
			clear(keyValues)
			if encErr != nil {
				return nil, start, false, encErr
			}
			for keyPos < len(keys) && bytes.Compare(keys[keyPos], rowKey) < 0 {
				keyPos++
			}
			if keyPos >= len(keys) {
				return rows, keyPos, false, nil
			}
			if !bytes.Equal(keys[keyPos], rowKey) {
				continue
			}
			rowSize := rowFixed + uint64(cap(rowKey))
			if rowSize > budget {
				if len(rows) > 0 {
					return rows, keyPos, false, nil
				}
				return nil, keyPos, true, nil
			}
			if len(rows) > 0 && rowSize > budget-usedBytes {
				return rows, keyPos, false, nil
			}
			vals := make([]model.Value, len(storedCols))
			valLimit := min(plan.entryBytes(), budget-usedBytes-rowSize)
			var valBytes uint64
			overflow := false
			for i := range storedCols {
				val, used, copyErr := columnar.CopyValue(ctx, &batch.Columns[i], rowLane, valLimit-valBytes)
				if copyErr != nil {
					if errors.Is(copyErr, model.ErrValueBudget) {
						overflow = true
						break
					}
					return nil, start, false, copyErr
				}
				vals[i] = val
				valBytes += used
			}
			if overflow {
				if len(rows) > 0 {
					return rows, keyPos, false, nil
				}
				return nil, keyPos, true, nil
			}
			rows = append(rows, model.Row{Key: rowKey, Values: vals})
			usedBytes += rowSize + valBytes
			keyPos++
		}
	}
	return rows, keyPos, false, nil
}
