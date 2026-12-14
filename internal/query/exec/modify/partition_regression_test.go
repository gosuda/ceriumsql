package modify_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage/neosepia"
	"github.com/gosuda/supersql-alpha/internal/dataplane/txn"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/exec/expr"
	"github.com/gosuda/supersql-alpha/internal/query/exec/modify"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
	logicalpartition "github.com/gosuda/supersql-alpha/internal/query/partition"
)

var (
	boolLayout  = model.TypeLayout{Type: model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}}
	bytesLayout = model.TypeLayout{Type: model.Type{ID: 17, Modifier: -1, Storage: model.TypeBytes}}
	oidLayout   = model.TypeLayout{Type: model.Type{ID: 26, Modifier: -1, Storage: model.TypeInt64}}
)

type multiResolver map[storage.ObjectRef]*txn.RowNormalizer

func (r multiResolver) ResolveMutation(ctx context.Context, target storage.ObjectRef) (*txn.RowNormalizer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normalizer, ok := r[target]
	if !ok {
		return nil, storage.ErrInvalidTarget
	}
	return normalizer, nil
}

type generatedExprFunc func(context.Context, []model.Value, model.ExpressionRuntime) (model.Value, error)

func (f generatedExprFunc) Evaluate(ctx context.Context, row []model.Value, runtime model.ExpressionRuntime) (model.Value, error) {
	return f(ctx, row, runtime)
}

type multiTableSpec struct {
	descriptor *model.Descriptor
	target     storage.ObjectRef
	layout     []storage.ColumnLayout
	keyLayout  []storage.KeyColumn
	columnIDs  []model.ColumnID
	rules      []txn.ColumnRule
}

type multiStore struct {
	backend   *neosepia.Backend
	manager   *txn.Manager
	clock     *testClock
	authority *txn.FenceAuthority
	tx        *txn.Transaction
	query     *runtime.Query
	encoder   *builtin.KeyEncoder
}

func newMultiStore(t *testing.T, tables ...multiTableSpec) *multiStore {
	t.Helper()
	encoder, err := builtin.NewKeyEncoder(950)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := txn.NewFenceAuthority([32]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	s := &multiStore{clock: newClock(), authority: authority, encoder: encoder}
	cfg := neosepia.Config{Directory: t.TempDir(), Scale: s.clock.Scale(), KeyEncoder: encoder, FenceVerifier: authority}
	s.backend, err = neosepia.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.backend.Close(); err != nil {
			t.Error(err)
		}
	})
	state, err := s.backend.State(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s.manager, err = txn.NewManager(t.Context(), txn.ManagerConfig{
		Backend:       s.backend,
		Clock:         s.clock,
		Authority:     s.authority,
		MaxOperations: 32,
		Recovered: txn.RecoveredState{
			LogPosition:  state.LogPosition,
			CommitTS:     state.CommitTS,
			ClosedTS:     state.ClosedTS,
			HistoryFloor: state.HistoryFloor,
			Epoch:        state.Epoch,
			LeapHistory:  state.Scale.LeapHistoryID,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.manager.Close(); err != nil {
			t.Error(err)
		}
	})
	pool, err := runtime.NewPool(runtime.PoolConfig{Parallelism: 1, QueueCapacity: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	})
	budget, err := runtime.NewBudget(256<<20, 4096)
	if err != nil {
		t.Fatal(err)
	}
	s.query, err = runtime.NewQuery(t.Context(), pool, budget, runtime.OSFileSystem{}, runtime.QueryConfig{
		WorkBytes:   128 << 20,
		OutputBytes: 16 << 20,
		SpillBytes:  64 << 20,
		Directory:   t.TempDir(),
		MaxFiles:    16,
		MaxReaders:  16,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.query.Close(); err != nil {
			t.Error(err)
		}
	})
	res := make(multiResolver, len(tables))
	for _, tbl := range tables {
		normalizer, err := txn.NewRowNormalizer(t.Context(), tbl.target, tbl.rules, 4<<20)
		if err != nil {
			t.Fatal(err)
		}
		res[tbl.target] = normalizer
	}
	s.tx, err = s.manager.Begin(t.Context(), txn.TransactionOptions{
		Mode:           txn.ReadWrite,
		Resolver:       res,
		KeyEncoder:     encoder,
		MemoryBytes:    8 << 20,
		SpillBytes:     32 << 20,
		SpillDirectory: t.TempDir(),
		MaxViews:       16,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.tx.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return s
}

func buildTableSpec(t *testing.T, id model.ObjectID, oid model.OID, name string, table *model.TableMetadata, generated map[model.ColumnID]txn.ValueExpression) multiTableSpec {
	t.Helper()
	spec := model.DescriptorSpec{
		ID:       id,
		OID:      oid,
		Name:     model.NamespaceName{Parent: 2, Kind: model.ObjectTable, Name: name},
		Version:  1,
		State:    model.StatePublic,
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table:    table,
	}
	desc, err := model.NewDescriptor(t.Context(), spec, model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 1024, MaxDepth: 64})
	if err != nil {
		t.Fatal(err)
	}
	target := storage.ObjectRef{ObjectID: id, Generation: 1, DescriptorVersion: 1, EncodingVersion: 1}
	layout := make([]storage.ColumnLayout, len(table.Columns))
	columnIDs := make([]model.ColumnID, len(table.Columns))
	rules := make([]txn.ColumnRule, len(table.Columns))
	for i, col := range table.Columns {
		colLayout := storage.ColumnLayout{ID: col.ID, Type: col.Layout.Type, Children: col.Layout.Children, Nullable: col.Nullable}
		layout[i] = colLayout
		columnIDs[i] = col.ID
		rule := txn.ColumnRule{Layout: colLayout, SystemIdentity: col.SystemIdentity}
		if generated != nil {
			rule.Generated = generated[col.ID]
		}
		for pkPos, pk := range table.PrimaryKey {
			if pk.Column == col.ID {
				rule.KeyPosition = uint32(pkPos + 1)
				rule.KeyDescending = pk.Descending
				rule.KeyNullsFirst = pk.NullsFirst
			}
		}
		rules[i] = rule
	}
	keyLayout := make([]storage.KeyColumn, len(table.PrimaryKey))
	for i, pk := range table.PrimaryKey {
		keyLayout[i] = storage.KeyColumn{ColumnID: pk.Column, Type: pk.Type, Children: pk.Children, Descending: pk.Descending, NullsFirst: pk.NullsFirst}
	}
	return multiTableSpec{descriptor: desc, target: target, layout: layout, keyLayout: keyLayout, columnIDs: columnIDs, rules: rules}
}

func int64RangeBound(lower, upper int64, def string) *model.PartitionBound {
	return &model.PartitionBound{
		Strategy:   'r',
		Definition: def,
		Lower:      []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: integer, Value: model.Int64Val(lower)}},
		Upper:      []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: integer, Value: model.Int64Val(upper)}},
	}
}

func int64PartitionKey(column model.ColumnID) model.KeyElement {
	opClass, ok := builtin.LookupDefaultOperatorClass("btree", integer.Type.ID)
	if !ok {
		panic("missing int8 btree operator class")
	}
	return model.KeyElement{Column: column, Type: integer.Type, OperatorClass: opClass.ID}
}

func (s *multiStore) seed(t *testing.T, tbl multiTableSpec, keyValues []model.Value, rowValues []model.Value) {
	t.Helper()
	key, err := s.encoder.EncodePrefix(t.Context(), tbl.keyLayout, keyValues, 1024)
	if err != nil {
		t.Fatal(err)
	}
	cols := make([]model.ColumnID, 0, len(tbl.columnIDs))
	vals := make([]model.Value, 0, len(rowValues))
	for i, id := range tbl.columnIDs {
		if tbl.rules[i].Generated != nil {
			continue
		}
		cols = append(cols, id)
		vals = append(vals, rowValues[i])
	}
	if err := s.tx.ApplyMutations(t.Context(), []storage.Mutation{{
		Op:        storage.MutationInsert,
		Target:    tbl.target,
		Key:       key,
		ColumnIDs: cols,
		Values:    vals,
	}}); err != nil {
		t.Fatal(err)
	}
}

func (s *multiStore) get(t *testing.T, tbl multiTableSpec, keyValues []model.Value) (model.Row, error) {
	t.Helper()
	key, err := s.encoder.EncodePrefix(t.Context(), tbl.keyLayout, keyValues, 1024)
	if err != nil {
		t.Fatal(err)
	}
	return s.tx.Get(t.Context(), storage.ReadRequest{
		Target:    tbl.target,
		Key:       key,
		ColumnIDs: tbl.columnIDs,
		Layout:    tbl.layout,
	})
}

func (s *multiStore) readView(t *testing.T, tables ...multiTableSpec) txn.ReadView {
	t.Helper()
	spans := []storage.KeySpan{{Lower: storage.KeyBound{Unbounded: true}, Upper: storage.KeyBound{Unbounded: true}}}
	deps := make([]txn.ReadDependency, len(tables))
	for i, tbl := range tables {
		deps[i] = txn.ReadDependency{Target: tbl.target, KeyLayout: tbl.keyLayout, Spans: spans}
	}
	view, err := s.tx.ReadView(t.Context(), deps)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := view.Close(); err != nil {
			t.Error(err)
		}
	})
	return view
}

func (s *multiStore) baseOptions(tbl multiTableSpec, inputLayouts []model.TypeLayout) modify.Options {
	return modify.Options{
		TargetKind:       ir.PhysicalModifyTarget,
		Transaction:      s.tx,
		Descriptor:       tbl.descriptor,
		Layout:           tbl.layout,
		KeyLayout:        tbl.keyLayout,
		InputLayouts:     inputLayouts,
		Query:            s.query,
		Encoder:          s.encoder,
		BatchRows:        4,
		BatchBytes:       1 << 20,
		MaxRecordBytes:   1024,
		SpoolMemoryBytes: 0,
		MaxSpoolBytes:    8 << 20,
		MaxRows:          1000,
		WorkBytes:        64 << 20,
		SortRunBytes:     1 << 20,
		SortMaxRuns:      8,
		SortMergeFanIn:   2,
	}
}

type mapFunctionResolver map[model.FunctionID]expr.ScalarCall

func (r mapFunctionResolver) Resolve(fn expr.Function) (expr.ScalarCall, error) {
	call, ok := r[fn.ID]
	if !ok {
		return nil, errors.New("unknown test function")
	}
	return call, nil
}

type callOutputSpec struct {
	resultLayout model.TypeLayout
	argColumns   []int
	call         expr.ScalarCall
}

func callProgram(t *testing.T, inputLayouts []model.TypeLayout, outputs ...callOutputSpec) *expr.Program {
	t.Helper()
	b, err := ir.NewBuilder(ir.Limits{MaxNodes: 128, MaxOperands: 512, MaxSlots: 64, MaxDepth: 64, MaxBytes: 1 << 20, SourceBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	scope, err := b.AddScope(t.Context(), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	slots := make([]model.SlotID, len(inputLayouts))
	layoutIDs := make([]ir.LayoutID, len(inputLayouts))
	expressions := make([]ir.ScalarID, len(inputLayouts))
	inputs := make([]expr.Input, len(inputLayouts))
	for i, layout := range inputLayouts {
		layoutIDs[i], err = b.AddLayout(t.Context(), layout)
		if err != nil {
			t.Fatal(err)
		}
		slots[i], err = b.AddSlot(t.Context(), ir.SlotInfo{Scope: scope, Layout: layoutIDs[i], Nullable: true, Object: 1, Column: model.ColumnID(i + 1)})
		if err != nil {
			t.Fatal(err)
		}
		expressions[i], err = b.AddScalar(t.Context(), ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: scope, Layout: layoutIDs[i], Slot: slots[i], Nullable: true}})
		if err != nil {
			t.Fatal(err)
		}
		inputs[i] = expr.Input{Slot: slots[i], Column: i}
	}
	resolver := make(mapFunctionResolver, len(outputs))
	roots := make([]ir.ScalarID, len(outputs))
	for i, out := range outputs {
		resLayoutID, err := b.AddLayout(t.Context(), out.resultLayout)
		if err != nil {
			t.Fatal(err)
		}
		paramLayouts := make([]ir.LayoutID, len(out.argColumns))
		operands := make([]ir.ScalarID, len(out.argColumns))
		for j, col := range out.argColumns {
			paramLayouts[j] = layoutIDs[col]
			operands[j] = expressions[col]
		}
		fnID := model.FunctionID(910001 + i)
		resolver[fnID] = out.call
		effects := ir.Effects{Volatility: ir.Volatile, MayError: true}
		sig, err := b.AddSignature(t.Context(), ir.SignatureSpec{
			Signature:  ir.Signature{Function: fnID, Result: resLayoutID, Nullable: true, Effects: effects},
			Parameters: paramLayouts,
		})
		if err != nil {
			t.Fatal(err)
		}
		roots[i], err = b.AddScalar(t.Context(), ir.ScalarSpec{
			Scalar:   ir.Scalar{Kind: ir.Call, Scope: scope, Layout: resLayoutID, Signature: sig, Function: fnID, Nullable: true, Effects: effects},
			Operands: operands,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	rel, err := b.AddRel(t.Context(), ir.RelSpec{Rel: ir.Rel{Kind: ir.Scan, Scope: scope, Object: 1, DescriptorVersion: 1, Generation: 1}, Outputs: slots})
	if err != nil {
		t.Fatal(err)
	}
	graph, err := b.Build(t.Context(), rel)
	if err != nil {
		t.Fatal(err)
	}
	p, err := expr.Compile(t.Context(), graph, roots, expr.Options{Limits: expr.DefaultLimits(), Inputs: inputs, Functions: resolver})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func cloneRowValues(row *model.Row) []model.Value {
	if row == nil {
		return nil
	}
	out := make([]model.Value, len(row.Values))
	for i := range out {
		out[i] = row.Values[i].Clone()
	}
	return out
}

type recordedTriggerCall struct {
	tableID model.ObjectID
	event   model.TriggerEvent
	oldVals []model.Value
	newVals []model.Value
}

type recordingTrigger struct {
	before []recordedTriggerCall
	after  []recordedTriggerCall
}

func (*recordingTrigger) BeginStatement(context.Context, *model.Descriptor, model.TriggerEvent, []model.ColumnID) error {
	return nil
}

func (tr *recordingTrigger) BeforeRow(_ context.Context, table *model.Descriptor, event model.TriggerEvent, old, next *model.Row, _ uint64) (*model.Row, bool, error) {
	tr.before = append(tr.before, recordedTriggerCall{
		tableID: table.ID(),
		event:   event,
		oldVals: cloneRowValues(old),
		newVals: cloneRowValues(next),
	})
	if next == nil {
		return nil, true, nil
	}
	return &model.Row{Key: bytes.Clone(next.Key), Values: cloneRowValues(next)}, true, nil
}

func (tr *recordingTrigger) AfterRow(_ context.Context, table *model.Descriptor, event model.TriggerEvent, old, next *model.Row, _ uint64) error {
	tr.after = append(tr.after, recordedTriggerCall{
		tableID: table.ID(),
		event:   event,
		oldVals: cloneRowValues(old),
		newVals: cloneRowValues(next),
	})
	return nil
}

func (*recordingTrigger) FinishStatement(context.Context, *model.Descriptor, model.TriggerEvent) error {
	return nil
}

func (*recordingTrigger) AbortStatement(*model.Descriptor, model.TriggerEvent) {}

func compositeLayout(children ...model.TypeLayout) model.TypeLayout {
	return model.TypeLayout{Type: model.Type{ID: 2249, Modifier: -1, Storage: model.TypeComposite}, Children: children}
}

// WS6-1: Directly targeting an attached partition whose column order differs
// from its partition root must project rows into input (target partition) order
// for RLS checks, freeze/mutate key extraction, and view mutation steps.
func TestAttachedReorderedPartitionDirectTargetRLSFreezeAndView(t *testing.T) {
	rootSpec := buildTableSpec(t, 100, 10100, "part_root", &model.TableMetadata{
		Owner:                 1,
		ColumnIDHighWatermark: 3,
		Columns: []model.ColumnDescriptor{
			{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
			{ID: 2, Name: "owner_id", State: model.StatePublic, Layout: integer},
			{ID: 3, Name: "other_id", State: model.StatePublic, Layout: integer},
		},
		PrimaryKey:        []model.KeyElement{{Column: 1, Type: integer.Type}},
		PartitionStrategy: 'r',
		PartitionKeys:     []model.KeyElement{int64PartitionKey(1)},
	}, nil)
	// Attached partition reverses column order: (other_id, owner_id, id).
	partSpec := buildTableSpec(t, 101, 10101, "part_attached", &model.TableMetadata{
		Owner:                 1,
		ColumnIDHighWatermark: 3,
		Columns: []model.ColumnDescriptor{
			{ID: 1, Name: "other_id", State: model.StatePublic, Layout: integer},
			{ID: 2, Name: "owner_id", State: model.StatePublic, Layout: integer},
			{ID: 3, Name: "id", State: model.StatePublic, Layout: integer},
		},
		PrimaryKey:     []model.KeyElement{{Column: 3, Type: integer.Type}},
		Parents:        []model.ObjectID{100},
		PartitionBound: int64RangeBound(0, 100, "FOR VALUES FROM (0) TO (100)"),
		PartitionState: model.PartitionAttached,
	}, nil)

	s := newMultiStore(t, rootSpec, partSpec)
	plan, err := modify.NewPartitionPlan(t.Context(), modify.PartitionPlanOptions{
		Root:     rootSpec.descriptor,
		Input:    partSpec.descriptor,
		Children: []modify.PartitionChild{{Descriptor: partSpec.descriptor}},
		Encoder:  s.encoder,
		Limits:   logicalpartition.DefaultLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// RLS check compiled for part_attached order (other_id, owner_id, id):
	// requires col[1] (owner_id) == 42 AND col[2] (id) == 5.
	rlsRowLayout := compositeLayout(integer, integer, integer)
	rlsCheck := callProgram(t, []model.TypeLayout{rlsRowLayout}, callOutputSpec{
		resultLayout: boolLayout,
		argColumns:   []int{0},
		call: func(_ context.Context, values []model.Value, _ builtin.CallBudget) (model.Value, error) {
			fields := values[0].ArrayVal
			ok := len(fields) == 3 && fields[1].IntVal == 42 && fields[2].IntVal == 5
			return model.BoolVal(ok), nil
		},
	})

	// RLS insert check compiled for part_attached order (other_id, owner_id, id):
	// requires col[0] (other_id) == 42. Under root order (id, owner_id, other_id),
	// col[0] would read id instead of other_id.
	rlsCheckID := callProgram(t, []model.TypeLayout{rlsRowLayout}, callOutputSpec{
		resultLayout: boolLayout,
		argColumns:   []int{0},
		call: func(_ context.Context, values []model.Value, _ builtin.CallBudget) (model.Value, error) {
			fields := values[0].ArrayVal
			// In part_attached order: col[0]=other_id, col[1]=owner_id, col[2]=id.
			// Require other_id == 42 (col[0]). In root order col[0] would be id!
			return model.BoolVal(len(fields) == 3 && fields[0].IntVal == 42), nil
		},
	})

	// Row (other_id=99, owner_id=7, id=42): in root order col[0] is id=42 (would bypass RLS!),
	// in part_attached order col[0] is other_id=99 (must fail with 42501).
	insOpts := s.baseOptions(partSpec, []model.TypeLayout{integer, integer, integer})
	insOpts.Operation = storage.MutationInsert
	insOpts.Partitions = plan
	insOpts.PartitionTarget = partSpec.descriptor.ID()
	insOpts.AssignmentColumns = []model.ColumnID{1, 2, 3}
	insOpts.Assignment = program(t, insOpts.InputLayouts, []int{0, 1, 2}, nil)
	insOpts.RLSInsertCheck = rlsCheckID

	cur, err := modify.New(t.Context(), newSource(t, insOpts.InputLayouts, [][]model.Value{
		{model.Int64Val(99), model.Int64Val(7), model.Int64Val(42)},
	}), insOpts)
	if err != nil {
		t.Fatal(err)
	}
	err = cur.Complete(t.Context())
	var sqlErr *model.Error
	if !errors.As(err, &sqlErr) || sqlErr.Code != "42501" {
		t.Fatalf("RLS insert on reordered attached partition = %v, want 42501", err)
	}
	_ = cur.Close()

	// Seed row (other_id=700, owner_id=42, id=5) and UPDATE via AutomaticViewModifyTarget
	// with ViewMutationSteps and RLSUpdateCheck, verifying freeze+mutate+partitionViewRow+RETURNING.
	s.seed(t, partSpec, []model.Value{model.Int64Val(5)}, []model.Value{model.Int64Val(700), model.Int64Val(42), model.Int64Val(5)})

	updInputs := []model.TypeLayout{integer, integer, integer} // (old_id, new_other_id, source_object)
	viewLayouts := []model.TypeLayout{integer, integer, integer}
	viewImage := compositeLayout(viewLayouts...)
	retInputs := []model.TypeLayout{viewImage, viewImage, oidLayout, oidLayout}

	updOpts := s.baseOptions(partSpec, updInputs)
	updOpts.Operation = storage.MutationUpdate
	updOpts.TargetKind = ir.AutomaticViewModifyTarget
	updOpts.Source = s.readView(t, partSpec)
	updOpts.Partitions = plan
	updOpts.PartitionTarget = partSpec.descriptor.ID()
	updOpts.OldKeyColumns = []int{0}
	updOpts.SourceObjectColumn = 3
	updOpts.AssignmentColumns = []model.ColumnID{1} // other_id in part_attached
	updOpts.Assignment = program(t, updInputs, []int{1}, nil)
	updOpts.RLSUpdateCheck = rlsCheck
	updOpts.ViewMutationSteps = []modify.ViewMutationStep{{
		View:          900,
		InputColumns:  []model.ColumnID{1, 2, 3}, // part_attached order: other_id, owner_id, id
		OutputColumns: []model.ColumnID{1, 2, 3},
		Projection:    program(t, viewLayouts, []int{0, 1, 2}, nil),
		Predicate: callProgram(t, viewLayouts, callOutputSpec{
			resultLayout: boolLayout,
			argColumns:   []int{0, 1, 2},
			call: func(_ context.Context, values []model.Value, _ builtin.CallBudget) (model.Value, error) {
				// Must receive part_attached order: other_id=701, owner_id=42, id=5.
				return model.BoolVal(values[0].IntVal == 701 && values[1].IntVal == 42 && values[2].IntVal == 5), nil
			},
		}),
		Check: true,
	}}
	updOpts.ReturningTableOIDs = 2
	updOpts.ReturningInputLayouts = retInputs
	updOpts.Returning = program(t, retInputs, []int{0, 1}, nil)

	updCur, err := modify.New(t.Context(), newSource(t, updInputs, [][]model.Value{
		{model.Int64Val(5), model.Int64Val(701), model.Int64Val(int64(partSpec.descriptor.ID()))},
	}), updOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := updCur.Close(); err != nil {
			t.Error(err)
		}
	}()
	rows := returned(t, updCur)
	if len(rows) != 1 {
		t.Fatalf("RETURNING rows = %d, want 1", len(rows))
	}
	oldImg, newImg := rows[0][0].ArrayVal, rows[0][1].ArrayVal
	if len(oldImg) != 3 || oldImg[0].IntVal != 700 || oldImg[1].IntVal != 42 || oldImg[2].IntVal != 5 {
		t.Fatalf("OLD image = %+v, want (700,42,5)", oldImg)
	}
	if len(newImg) != 3 || newImg[0].IntVal != 701 || newImg[1].IntVal != 42 || newImg[2].IntVal != 5 {
		t.Fatalf("NEW image = %+v, want (701,42,5)", newImg)
	}
	got, err := s.get(t, partSpec, []model.Value{model.Int64Val(5)})
	if err != nil {
		t.Fatal(err)
	}
	if got.Values[0].IntVal != 701 || got.Values[1].IntVal != 42 || got.Values[2].IntVal != 5 {
		t.Fatalf("stored row = %+v, want (701,42,5)", got.Values)
	}
}

// WS6-6: visibleRow must project and reorder rows on explicit-PK tables when
// inheritance children have extra/reordered columns or cross-partition moves
// transfer between differently ordered leaf partitions.
func TestVisibleRowExplicitPKInheritanceAndCrossPartitionMove(t *testing.T) {
	t.Run("inheritance extra reordered child", func(t *testing.T) {
		parentSpec := buildTableSpec(t, 200, 10200, "inh_parent", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "value", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: integer.Type}},
		}, nil)
		childSpec := buildTableSpec(t, 201, 10201, "inh_child", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 3,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "value", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "extra", State: model.StatePublic, Layout: integer},
				{ID: 3, Name: "id", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey: []model.KeyElement{{Column: 3, Type: integer.Type}},
			Parents:    []model.ObjectID{200},
		}, nil)

		s := newMultiStore(t, parentSpec, childSpec)
		s.seed(t, childSpec, []model.Value{model.Int64Val(7)}, []model.Value{model.Int64Val(100), model.Int64Val(999), model.Int64Val(7)})

		plan, err := modify.NewInheritancePlan(t.Context(), modify.PartitionChild{
			Descriptor: parentSpec.descriptor,
			Children:   []modify.PartitionChild{{Descriptor: childSpec.descriptor}},
		})
		if err != nil {
			t.Fatal(err)
		}

		inputLayouts := []model.TypeLayout{integer, integer, integer} // (old_id, new_val, source_obj)
		retInputs := []model.TypeLayout{record, record, oidLayout, oidLayout}
		opts := s.baseOptions(parentSpec, inputLayouts)
		opts.Operation = storage.MutationUpdate
		opts.Source = s.readView(t, parentSpec, childSpec)
		opts.Partitions = plan
		opts.OldKeyColumns = []int{0}
		opts.SourceObjectColumn = 3
		opts.AssignmentColumns = []model.ColumnID{2}
		opts.Assignment = program(t, inputLayouts, []int{1}, nil)
		opts.ReturningTableOIDs = 2
		opts.ReturningInputLayouts = retInputs
		opts.Returning = program(t, retInputs, []int{0, 1}, nil)

		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			{model.Int64Val(7), model.Int64Val(200), model.Int64Val(int64(childSpec.descriptor.ID()))},
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cur.Close(); err != nil {
				t.Error(err)
			}
		}()
		rows := returned(t, cur)
		if len(rows) != 1 {
			t.Fatalf("RETURNING rows = %d, want 1", len(rows))
		}
		requireImage(t, rows[0][0], 7, 100)
		requireImage(t, rows[0][1], 7, 200)
		got, err := s.get(t, childSpec, []model.Value{model.Int64Val(7)})
		if err != nil {
			t.Fatal(err)
		}
		if got.Values[0].IntVal != 200 || got.Values[1].IntVal != 999 || got.Values[2].IntVal != 7 {
			t.Fatalf("child row = %+v, want (200,999,7)", got.Values)
		}
	})

	t.Run("cross-partition move with reordered destination", func(t *testing.T) {
		rootSpec := buildTableSpec(t, 210, 10210, "move_root", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "value", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey:        []model.KeyElement{{Column: 1, Type: integer.Type}},
			PartitionStrategy: 'r',
			PartitionKeys:     []model.KeyElement{int64PartitionKey(1)},
		}, nil)
		p1Spec := buildTableSpec(t, 211, 10211, "move_p1", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "value", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey:     []model.KeyElement{{Column: 1, Type: integer.Type}},
			Parents:        []model.ObjectID{210},
			PartitionBound: int64RangeBound(0, 10, "FOR VALUES FROM (0) TO (10)"),
			PartitionState: model.PartitionAttached,
		}, nil)
		// p2 reverses columns: (value, id).
		p2Spec := buildTableSpec(t, 212, 10212, "move_p2", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "value", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "id", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey:     []model.KeyElement{{Column: 2, Type: integer.Type}},
			Parents:        []model.ObjectID{210},
			PartitionBound: int64RangeBound(10, 20, "FOR VALUES FROM (10) TO (20)"),
			PartitionState: model.PartitionAttached,
		}, nil)

		s := newMultiStore(t, rootSpec, p1Spec, p2Spec)
		s.seed(t, p1Spec, []model.Value{model.Int64Val(3)}, []model.Value{model.Int64Val(3), model.Int64Val(30)})

		plan, err := modify.NewPartitionPlan(t.Context(), modify.PartitionPlanOptions{
			Root: rootSpec.descriptor,
			Children: []modify.PartitionChild{
				{Descriptor: p1Spec.descriptor},
				{Descriptor: p2Spec.descriptor},
			},
			Encoder: s.encoder,
			Limits:  logicalpartition.DefaultLimits(),
		})
		if err != nil {
			t.Fatal(err)
		}

		inputLayouts := []model.TypeLayout{integer, integer, integer, integer} // (old_id, new_id, new_val, source_obj)
		retInputs := []model.TypeLayout{record, record, oidLayout, oidLayout}
		opts := s.baseOptions(rootSpec, inputLayouts)
		opts.Operation = storage.MutationUpdate
		opts.Source = s.readView(t, p1Spec, p2Spec)
		opts.Partitions = plan
		opts.OldKeyColumns = []int{0}
		opts.SourceObjectColumn = 4
		opts.AssignmentColumns = []model.ColumnID{1, 2}
		opts.Assignment = program(t, inputLayouts, []int{1, 2}, nil)
		opts.ReturningTableOIDs = 2
		opts.ReturningInputLayouts = retInputs
		opts.Returning = program(t, retInputs, []int{0, 1, 2, 3}, nil)

		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			{model.Int64Val(3), model.Int64Val(13), model.Int64Val(130), model.Int64Val(int64(p1Spec.descriptor.ID()))},
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cur.Close(); err != nil {
				t.Error(err)
			}
		}()
		rows := returned(t, cur)
		if len(rows) != 1 {
			t.Fatalf("RETURNING rows = %d, want 1", len(rows))
		}
		requireImage(t, rows[0][0], 3, 30)
		requireImage(t, rows[0][1], 13, 130)
		if rows[0][2].IntVal != int64(p1Spec.descriptor.OID()) || rows[0][3].IntVal != int64(p2Spec.descriptor.OID()) {
			t.Fatalf("tableoids = (%d,%d), want (%d,%d)", rows[0][2].IntVal, rows[0][3].IntVal, p1Spec.descriptor.OID(), p2Spec.descriptor.OID())
		}
		if _, err := s.get(t, p1Spec, []model.Value{model.Int64Val(3)}); !errors.Is(err, storage.ErrRowNotFound) {
			t.Fatalf("old partition row still exists: %v", err)
		}
		got, err := s.get(t, p2Spec, []model.Value{model.Int64Val(13)})
		if err != nil {
			t.Fatal(err)
		}
		if got.Values[0].IntVal != 130 || got.Values[1].IntVal != 13 {
			t.Fatalf("destination row = %+v, want (130,13)", got.Values)
		}
	})
}

// WS6-7: ON CONFLICT DO UPDATE on a reordered partition must hash the leaf's
// PK columns (not root-position columns) and feed projected OLD/EXCLUDED images
// (including through partitionViewRow when ViewMutationSteps are present).
func TestOnConflictDoUpdateReorderedPartitionAndView(t *testing.T) {
	rootSpec := buildTableSpec(t, 300, 10300, "conf_root", &model.TableMetadata{
		Owner:                 1,
		ColumnIDHighWatermark: 2,
		Columns: []model.ColumnDescriptor{
			{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
			{ID: 2, Name: "value", State: model.StatePublic, Layout: integer},
		},
		PrimaryKey:        []model.KeyElement{{Column: 1, Type: integer.Type}},
		PartitionStrategy: 'r',
		PartitionKeys:     []model.KeyElement{int64PartitionKey(1)},
	}, nil)
	// Reordered leaf partition: (value, id).
	leafSpec := buildTableSpec(t, 301, 10301, "conf_leaf", &model.TableMetadata{
		Owner:                 1,
		ColumnIDHighWatermark: 2,
		Columns: []model.ColumnDescriptor{
			{ID: 1, Name: "value", State: model.StatePublic, Layout: integer},
			{ID: 2, Name: "id", State: model.StatePublic, Layout: integer},
		},
		PrimaryKey:     []model.KeyElement{{Column: 2, Type: integer.Type}},
		Parents:        []model.ObjectID{300},
		PartitionBound: int64RangeBound(0, 100, "FOR VALUES FROM (0) TO (100)"),
		PartitionState: model.PartitionAttached,
	}, nil)

	t.Run("distinct rows sharing value column and proper OLD/EXCLUDED order", func(t *testing.T) {
		s := newMultiStore(t, rootSpec, leafSpec)
		// Seed two distinct PKs (id=5 and id=6) with the SAME value=10.
		// Before WS6-7, conflict identity hashed column 0 (value=10) instead of PK id,
		// causing the second update to falsely fail with SQLSTATE 21000.
		s.seed(t, leafSpec, []model.Value{model.Int64Val(5)}, []model.Value{model.Int64Val(10), model.Int64Val(5)})
		s.seed(t, leafSpec, []model.Value{model.Int64Val(6)}, []model.Value{model.Int64Val(10), model.Int64Val(6)})

		plan, err := modify.NewPartitionPlan(t.Context(), modify.PartitionPlanOptions{
			Root:     rootSpec.descriptor,
			Children: []modify.PartitionChild{{Descriptor: leafSpec.descriptor}},
			Encoder:  s.encoder,
			Limits:   logicalpartition.DefaultLimits(),
		})
		if err != nil {
			t.Fatal(err)
		}

		conflictInputs := []model.TypeLayout{record, record}
		pred := callProgram(t, conflictInputs, callOutputSpec{
			resultLayout: boolLayout,
			argColumns:   []int{0, 1},
			call: func(_ context.Context, values []model.Value, _ builtin.CallBudget) (model.Value, error) {
				oldVals, exclVals := values[0].ArrayVal, values[1].ArrayVal
				// Root order: [0]=id, [1]=value. Must match on id and see old.value==10.
				ok := oldVals[0].IntVal == exclVals[0].IntVal && oldVals[1].IntVal == 10
				return model.BoolVal(ok), nil
			},
		})
		assign := callProgram(t, conflictInputs, callOutputSpec{
			resultLayout: integer,
			argColumns:   []int{0, 1},
			call: func(_ context.Context, values []model.Value, _ builtin.CallBudget) (model.Value, error) {
				oldVals, exclVals := values[0].ArrayVal, values[1].ArrayVal
				return model.Int64Val(oldVals[1].IntVal + exclVals[1].IntVal), nil
			},
		})

		inputLayouts := []model.TypeLayout{integer, integer}
		retInputs := []model.TypeLayout{record, record, oidLayout, oidLayout}
		opts := s.baseOptions(rootSpec, inputLayouts)
		opts.Operation = storage.MutationInsert
		opts.Partitions = plan
		opts.AssignmentColumns = []model.ColumnID{1, 2}
		opts.Assignment = program(t, inputLayouts, []int{0, 1}, nil)
		opts.Conflict = &modify.ConflictPlan{
			Action:            ir.ConflictUpdate,
			Arbiters:          []model.ConflictArbiter{{Primary: true}},
			Predicate:         pred,
			Assignment:        assign,
			AssignmentColumns: []model.ColumnID{2},
		}
		opts.ReturningTableOIDs = 2
		opts.ReturningInputLayouts = retInputs
		opts.Returning = program(t, retInputs, []int{0, 1}, nil)

		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			row(5, 7),
			row(6, 8),
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cur.Close(); err != nil {
				t.Error(err)
			}
		}()
		rows := returned(t, cur)
		if len(rows) != 2 {
			t.Fatalf("RETURNING rows = %d, want 2", len(rows))
		}
		requireImage(t, rows[0][0], 5, 10)
		requireImage(t, rows[0][1], 5, 17)
		requireImage(t, rows[1][0], 6, 10)
		requireImage(t, rows[1][1], 6, 18)

		// Repeating the same PK in one command must still raise SQLSTATE 21000.
		dupCur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			row(7, 10),
			row(7, 200),
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		dupErr := dupCur.Complete(t.Context())
		var sqlErr *model.Error
		if !errors.As(dupErr, &sqlErr) || sqlErr.Code != "21000" {
			t.Fatalf("duplicate PK ON CONFLICT DO UPDATE = %v, want 21000", dupErr)
		}
		_ = dupCur.Close()
	})

	t.Run("automatic view over reordered partition", func(t *testing.T) {
		s := newMultiStore(t, rootSpec, leafSpec)
		s.seed(t, leafSpec, []model.Value{model.Int64Val(5)}, []model.Value{model.Int64Val(10), model.Int64Val(5)})

		plan, err := modify.NewPartitionPlan(t.Context(), modify.PartitionPlanOptions{
			Root:     rootSpec.descriptor,
			Children: []modify.PartitionChild{{Descriptor: leafSpec.descriptor}},
			Encoder:  s.encoder,
			Limits:   logicalpartition.DefaultLimits(),
		})
		if err != nil {
			t.Fatal(err)
		}

		inputLayouts := []model.TypeLayout{integer, integer}
		conflictInputs := []model.TypeLayout{record, record}
		assign := callProgram(t, conflictInputs, callOutputSpec{
			resultLayout: integer,
			argColumns:   []int{0, 1},
			call: func(_ context.Context, values []model.Value, _ builtin.CallBudget) (model.Value, error) {
				oldVals, exclVals := values[0].ArrayVal, values[1].ArrayVal
				if oldVals[0].IntVal != 5 || oldVals[1].IntVal != 10 || exclVals[0].IntVal != 5 || exclVals[1].IntVal != 7 {
					return model.Value{}, errors.New("unprojected view conflict images")
				}
				return model.Int64Val(oldVals[1].IntVal + exclVals[1].IntVal), nil
			},
		})
		retInputs := []model.TypeLayout{record, record, oidLayout, oidLayout}
		opts := s.baseOptions(rootSpec, inputLayouts)
		opts.Operation = storage.MutationInsert
		opts.TargetKind = ir.AutomaticViewModifyTarget
		opts.Partitions = plan
		opts.AssignmentColumns = []model.ColumnID{1, 2}
		opts.Assignment = program(t, inputLayouts, []int{0, 1}, nil)
		opts.ViewMutationSteps = []modify.ViewMutationStep{{
			View:          910,
			InputColumns:  []model.ColumnID{1, 2},
			OutputColumns: []model.ColumnID{1, 2},
			Projection:    program(t, inputLayouts, []int{0, 1}, nil),
		}}
		opts.Conflict = &modify.ConflictPlan{
			Action:            ir.ConflictUpdate,
			Arbiters:          []model.ConflictArbiter{{Primary: true}},
			Assignment:        assign,
			AssignmentColumns: []model.ColumnID{2},
		}
		opts.ReturningTableOIDs = 2
		opts.ReturningInputLayouts = retInputs
		opts.Returning = program(t, retInputs, []int{0, 1}, nil)

		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{row(5, 7)}), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cur.Close(); err != nil {
				t.Error(err)
			}
		}()
		rows := returned(t, cur)
		if len(rows) != 1 {
			t.Fatalf("RETURNING rows = %d, want 1", len(rows))
		}
		requireImage(t, rows[0][0], 5, 10)
		requireImage(t, rows[0][1], 5, 17)
	})
}

// WS6-8: Inherited UPDATE must sort on SourceObjectColumn in addition to
// OldKeyColumns so non-adjacent duplicates are deduplicated, and MERGE must
// include SourceObjectColumn in mutatedTargets so cross-child PK collisions
// do not falsely abort with SQLSTATE 21000.
func TestInheritedUpdateDedupAndMergeCrossChildPKCollision(t *testing.T) {
	parentSpec := buildTableSpec(t, 400, 10400, "dedup_parent", &model.TableMetadata{
		Owner:                 1,
		ColumnIDHighWatermark: 2,
		Columns: []model.ColumnDescriptor{
			{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
			{ID: 2, Name: "value", State: model.StatePublic, Layout: integer},
		},
		PrimaryKey: []model.KeyElement{{Column: 1, Type: integer.Type}},
	}, nil)
	childSpec := buildTableSpec(t, 401, 10401, "dedup_child", &model.TableMetadata{
		Owner:                 1,
		ColumnIDHighWatermark: 2,
		Columns: []model.ColumnDescriptor{
			{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
			{ID: 2, Name: "value", State: model.StatePublic, Layout: integer},
		},
		PrimaryKey: []model.KeyElement{{Column: 1, Type: integer.Type}},
		Parents:    []model.ObjectID{400},
	}, nil)

	t.Run("inherited UPDATE deduplicates interleaved same-PK rows", func(t *testing.T) {
		s := newMultiStore(t, parentSpec, childSpec)
		s.seed(t, parentSpec, []model.Value{model.Int64Val(1)}, row(1, 10))
		s.seed(t, childSpec, []model.Value{model.Int64Val(1)}, row(1, 100))

		plan, err := modify.NewInheritancePlan(t.Context(), modify.PartitionChild{
			Descriptor: parentSpec.descriptor,
			Children:   []modify.PartitionChild{{Descriptor: childSpec.descriptor}},
		})
		if err != nil {
			t.Fatal(err)
		}

		inputLayouts := []model.TypeLayout{integer, integer, integer} // (old_id, new_val, source_obj)
		calls := 0
		opts := s.baseOptions(parentSpec, inputLayouts)
		opts.Operation = storage.MutationUpdate
		opts.Source = s.readView(t, parentSpec, childSpec)
		opts.Partitions = plan
		opts.OldKeyColumns = []int{0}
		opts.SourceObjectColumn = 3
		opts.AssignmentColumns = []model.ColumnID{2}
		opts.Assignment = program(t, inputLayouts, []int{1}, func(ctx context.Context, values []model.Value, _ builtin.CallBudget) (model.Value, error) {
			calls++
			return values[0], ctx.Err()
		})

		// Interleaved duplicates: (parent,1), (child,1), (parent,1), (child,1).
		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			{model.Int64Val(1), model.Int64Val(11), model.Int64Val(400)},
			{model.Int64Val(1), model.Int64Val(101), model.Int64Val(401)},
			{model.Int64Val(1), model.Int64Val(999), model.Int64Val(400)},
			{model.Int64Val(1), model.Int64Val(999), model.Int64Val(401)},
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cur.Close(); err != nil {
				t.Error(err)
			}
		}()
		if err := cur.Complete(t.Context()); err != nil {
			t.Fatal(err)
		}
		if cur.RowsAffected() != 2 || calls != 2 {
			t.Fatalf("affected=%d calls=%d, want 2 and 2", cur.RowsAffected(), calls)
		}
	})

	t.Run("inherited MERGE allows cross-child PK collision and rejects same-child duplicate", func(t *testing.T) {
		s := newMultiStore(t, parentSpec, childSpec)
		s.seed(t, parentSpec, []model.Value{model.Int64Val(1)}, row(1, 10))
		s.seed(t, childSpec, []model.Value{model.Int64Val(1)}, row(1, 100))

		plan, err := modify.NewInheritancePlan(t.Context(), modify.PartitionChild{
			Descriptor: parentSpec.descriptor,
			Children:   []modify.PartitionChild{{Descriptor: childSpec.descriptor}},
		})
		if err != nil {
			t.Fatal(err)
		}

		// Input: (src_present, tgt_present, old_id, source_obj, new_val)
		inputLayouts := []model.TypeLayout{boolLayout, boolLayout, integer, integer, integer}
		opts := s.baseOptions(parentSpec, inputLayouts)
		opts.Operation = 0
		opts.Source = s.readView(t, parentSpec, childSpec)
		opts.Partitions = plan
		opts.OldKeyColumns = []int{2}
		opts.SourceObjectColumn = 4
		opts.Merge = &modify.MergePlan{
			SourcePresent: 0,
			TargetPresent: 1,
			Actions: []modify.MergeAction{{
				Match:             ir.Matched,
				Action:            ir.Update,
				Assignment:        program(t, inputLayouts, []int{4}, nil),
				AssignmentColumns: []model.ColumnID{2},
			}},
		}

		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			{model.BoolVal(true), model.BoolVal(true), model.Int64Val(1), model.Int64Val(400), model.Int64Val(20)},
			{model.BoolVal(true), model.BoolVal(true), model.Int64Val(1), model.Int64Val(401), model.Int64Val(200)},
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := cur.Complete(t.Context()); err != nil {
			t.Fatalf("cross-child MERGE failed: %v", err)
		}
		if cur.RowsAffected() != 2 {
			t.Fatalf("MERGE affected = %d, want 2", cur.RowsAffected())
		}
		_ = cur.Close()

		gotParent, err := s.get(t, parentSpec, []model.Value{model.Int64Val(1)})
		if err != nil || gotParent.Values[1].IntVal != 20 {
			t.Fatalf("parent row = %+v, %v", gotParent, err)
		}
		gotChild, err := s.get(t, childSpec, []model.Value{model.Int64Val(1)})
		if err != nil || gotChild.Values[1].IntVal != 200 {
			t.Fatalf("child row = %+v, %v", gotChild, err)
		}

		// Duplicate on the SAME child (400, id=1) must still fail with 21000.
		opts.Source = s.readView(t, parentSpec, childSpec)
		dupCur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			{model.BoolVal(true), model.BoolVal(true), model.Int64Val(1), model.Int64Val(400), model.Int64Val(30)},
			{model.BoolVal(true), model.BoolVal(true), model.Int64Val(1), model.Int64Val(400), model.Int64Val(31)},
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		dupErr := dupCur.Complete(t.Context())
		var sqlErr *model.Error
		if !errors.As(dupErr, &sqlErr) || sqlErr.Code != "21000" {
			t.Fatalf("duplicate same-child MERGE = %v, want 21000", dupErr)
		}
		_ = dupCur.Close()
	})
}

// WS6-13: Declaratively partitioned UPDATE must fire BeforeRow on source's
// descriptor (stripping SystemIdentity at source's index), re-verify Route and
// RLSUpdateCheck after destination's PrepareInsert in movePartitionRow, and
// project rows to the trigger descriptor's column order for AfterRow.
func TestPartitionedUpdateTriggersAndMovePostPrepareChecks(t *testing.T) {
	t.Run("BeforeRow uses source descriptor and AfterRow projects cross-partition rows", func(t *testing.T) {
		rootSpec := buildTableSpec(t, 500, 10500, "trig_root", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 3,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "value", State: model.StatePublic, Layout: integer},
				{ID: 3, Name: "__sys", State: model.StatePublic, Layout: bytesLayout, SystemIdentity: true},
			},
			PrimaryKey:        []model.KeyElement{{Column: 3, Type: bytesLayout.Type}},
			PartitionStrategy: 'r',
			PartitionKeys:     []model.KeyElement{int64PartitionKey(1)},
		}, nil)
		// p1 places SystemIdentity at index 0 and swaps value/id: (__sys, value, id).
		p1Spec := buildTableSpec(t, 501, 10501, "trig_p1", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 3,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "__sys", State: model.StatePublic, Layout: bytesLayout, SystemIdentity: true},
				{ID: 2, Name: "value", State: model.StatePublic, Layout: integer},
				{ID: 3, Name: "id", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey:     []model.KeyElement{{Column: 1, Type: bytesLayout.Type}},
			Parents:        []model.ObjectID{500},
			PartitionBound: int64RangeBound(0, 10, "FOR VALUES FROM (0) TO (10)"),
			PartitionState: model.PartitionAttached,
		}, nil)
		// p2 places SystemIdentity at index 1: (value, __sys, id).
		p2Spec := buildTableSpec(t, 502, 10502, "trig_p2", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 3,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "value", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "__sys", State: model.StatePublic, Layout: bytesLayout, SystemIdentity: true},
				{ID: 3, Name: "id", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey:     []model.KeyElement{{Column: 2, Type: bytesLayout.Type}},
			Parents:        []model.ObjectID{500},
			PartitionBound: int64RangeBound(10, 20, "FOR VALUES FROM (10) TO (20)"),
			PartitionState: model.PartitionAttached,
		}, nil)

		s := newMultiStore(t, rootSpec, p1Spec, p2Spec)
		sysKey := model.BytesVal([]byte{1, 2, 3, 4})
		s.seed(t, p1Spec, []model.Value{sysKey}, []model.Value{sysKey, model.Int64Val(30), model.Int64Val(3)})

		plan, err := modify.NewPartitionPlan(t.Context(), modify.PartitionPlanOptions{
			Root: rootSpec.descriptor,
			Children: []modify.PartitionChild{
				{Descriptor: p1Spec.descriptor},
				{Descriptor: p2Spec.descriptor},
			},
			Encoder: s.encoder,
			Limits:  logicalpartition.DefaultLimits(),
		})
		if err != nil {
			t.Fatal(err)
		}

		trig := &recordingTrigger{}
		inputLayouts := []model.TypeLayout{bytesLayout, integer, integer, integer} // (__sys, new_id, new_val, source_obj)
		retInputs := []model.TypeLayout{record, record, oidLayout, oidLayout}
		opts := s.baseOptions(rootSpec, inputLayouts)
		opts.Operation = storage.MutationUpdate
		opts.Source = s.readView(t, p1Spec, p2Spec)
		opts.Partitions = plan
		opts.Triggers = trig
		opts.OldKeyColumns = []int{0}
		opts.SourceObjectColumn = 4
		opts.AssignmentColumns = []model.ColumnID{1, 2}
		opts.UpdatedColumns = []model.ColumnID{1, 2}
		opts.Assignment = program(t, inputLayouts, []int{1, 2}, nil)
		opts.ReturningTableOIDs = 2
		opts.ReturningInputLayouts = retInputs
		opts.Returning = program(t, retInputs, []int{0, 1}, nil)

		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			{sysKey, model.Int64Val(13), model.Int64Val(130), model.Int64Val(int64(p1Spec.descriptor.ID()))},
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cur.Close(); err != nil {
				t.Error(err)
			}
		}()
		rows := returned(t, cur)
		if len(rows) != 1 {
			t.Fatalf("RETURNING rows = %d, want 1", len(rows))
		}
		requireImage(t, rows[0][0], 3, 30)
		requireImage(t, rows[0][1], 13, 130)

		if len(trig.before) != 1 {
			t.Fatalf("BeforeRow calls = %d, want 1", len(trig.before))
		}
		before := trig.before[0]
		if before.tableID != p1Spec.descriptor.ID() || before.event != model.TriggerUpdate {
			t.Fatalf("BeforeRow target=(%d,%v), want (%d,UPDATE)", before.tableID, before.event, p1Spec.descriptor.ID())
		}
		// p1 visible order is (value, id) with __sys stripped from index 0.
		if len(before.oldVals) != 2 || before.oldVals[0].IntVal != 30 || before.oldVals[1].IntVal != 3 {
			t.Fatalf("BeforeRow OLD = %+v, want (30,3)", before.oldVals)
		}
		if len(before.newVals) != 2 || before.newVals[0].IntVal != 130 || before.newVals[1].IntVal != 13 {
			t.Fatalf("BeforeRow NEW = %+v, want (130,13)", before.newVals)
		}

		if len(trig.after) != 1 {
			t.Fatalf("AfterRow calls = %d, want 1", len(trig.after))
		}
		after := trig.after[0]
		if after.tableID != rootSpec.descriptor.ID() || after.event != model.TriggerUpdate {
			t.Fatalf("AfterRow target=(%d,%v), want (%d,UPDATE)", after.tableID, after.event, rootSpec.descriptor.ID())
		}
		// root visible order is (id, value) with __sys stripped.
		if len(after.oldVals) != 2 || after.oldVals[0].IntVal != 3 || after.oldVals[1].IntVal != 30 {
			t.Fatalf("AfterRow OLD = %+v, want (3,30)", after.oldVals)
		}
		if len(after.newVals) != 2 || after.newVals[0].IntVal != 13 || after.newVals[1].IntVal != 130 {
			t.Fatalf("AfterRow NEW = %+v, want (13,130)", after.newVals)
		}
	})

	t.Run("movePartitionRow re-verifies Route after destination PrepareInsert", func(t *testing.T) {
		genExpr := &model.ExpressionDefinition{SemanticVersion: 1, SQL: "base"}
		rootSpec := buildTableSpec(t, 510, 10510, "gen_root", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 3,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "part_key", State: model.StatePublic, Layout: integer, Generated: genExpr, GeneratedStored: true, DefaultOID: 50001},
				{ID: 3, Name: "base", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey:        []model.KeyElement{{Column: 1, Type: integer.Type}},
			PartitionStrategy: 'r',
			PartitionKeys:     []model.KeyElement{int64PartitionKey(2)},
		}, map[model.ColumnID]txn.ValueExpression{
			2: generatedExprFunc(func(_ context.Context, row []model.Value, _ model.ExpressionRuntime) (model.Value, error) {
				return row[2], nil
			}),
		})
		p1Spec := buildTableSpec(t, 511, 10511, "gen_p1", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 3,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "part_key", State: model.StatePublic, Layout: integer, Generated: genExpr, GeneratedStored: true, DefaultOID: 50002},
				{ID: 3, Name: "base", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey:     []model.KeyElement{{Column: 1, Type: integer.Type}},
			Parents:        []model.ObjectID{510},
			PartitionBound: int64RangeBound(0, 10, "FOR VALUES FROM (0) TO (10)"),
			PartitionState: model.PartitionAttached,
		}, map[model.ColumnID]txn.ValueExpression{
			2: generatedExprFunc(func(_ context.Context, row []model.Value, _ model.ExpressionRuntime) (model.Value, error) {
				return row[2], nil
			}),
		})
		// p2 recomputes part_key = base + 100, which falls outside [10, 20).
		p2Spec := buildTableSpec(t, 512, 10512, "gen_p2", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 3,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "part_key", State: model.StatePublic, Layout: integer, Generated: genExpr, GeneratedStored: true, DefaultOID: 50003},
				{ID: 3, Name: "base", State: model.StatePublic, Layout: integer},
			},
			PrimaryKey:     []model.KeyElement{{Column: 1, Type: integer.Type}},
			Parents:        []model.ObjectID{510},
			PartitionBound: int64RangeBound(10, 20, "FOR VALUES FROM (10) TO (20)"),
			PartitionState: model.PartitionAttached,
		}, map[model.ColumnID]txn.ValueExpression{
			2: generatedExprFunc(func(_ context.Context, row []model.Value, _ model.ExpressionRuntime) (model.Value, error) {
				return model.Int64Val(row[2].IntVal + 100), nil
			}),
		})

		s := newMultiStore(t, rootSpec, p1Spec, p2Spec)
		s.seed(t, p1Spec, []model.Value{model.Int64Val(1)}, []model.Value{model.Int64Val(1), model.Int64Val(5), model.Int64Val(5)})

		plan, err := modify.NewPartitionPlan(t.Context(), modify.PartitionPlanOptions{
			Root: rootSpec.descriptor,
			Children: []modify.PartitionChild{
				{Descriptor: p1Spec.descriptor},
				{Descriptor: p2Spec.descriptor},
			},
			Encoder: s.encoder,
			Limits:  logicalpartition.DefaultLimits(),
		})
		if err != nil {
			t.Fatal(err)
		}

		inputLayouts := []model.TypeLayout{integer, integer, integer} // (old_id, new_base, source_obj)
		opts := s.baseOptions(rootSpec, inputLayouts)
		opts.Operation = storage.MutationUpdate
		opts.Source = s.readView(t, p1Spec, p2Spec)
		opts.Partitions = plan
		opts.OldKeyColumns = []int{0}
		opts.SourceObjectColumn = 3
		opts.AssignmentColumns = []model.ColumnID{3}
		opts.Assignment = program(t, inputLayouts, []int{1}, nil)

		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			{model.Int64Val(1), model.Int64Val(15), model.Int64Val(int64(p1Spec.descriptor.ID()))},
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		err = cur.Complete(t.Context())
		if !errors.Is(err, logicalpartition.ErrNoPartition) {
			t.Fatalf("post-PrepareInsert route recheck error = %v, want ErrNoPartition", err)
		}
		_ = cur.Close()
	})

	t.Run("movePartitionRow re-verifies RLSUpdateCheck after destination PrepareInsert", func(t *testing.T) {
		genExpr := &model.ExpressionDefinition{SemanticVersion: 1, SQL: "1"}
		rootSpec := buildTableSpec(t, 520, 10520, "rls_move_root", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "tag", State: model.StatePublic, Layout: integer, Generated: genExpr, GeneratedStored: true, DefaultOID: 50011},
			},
			PrimaryKey:        []model.KeyElement{{Column: 1, Type: integer.Type}},
			PartitionStrategy: 'r',
			PartitionKeys:     []model.KeyElement{int64PartitionKey(1)},
		}, map[model.ColumnID]txn.ValueExpression{
			2: generatedExprFunc(func(context.Context, []model.Value, model.ExpressionRuntime) (model.Value, error) {
				return model.Int64Val(1), nil
			}),
		})
		p1Spec := buildTableSpec(t, 521, 10521, "rls_move_p1", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "tag", State: model.StatePublic, Layout: integer, Generated: genExpr, GeneratedStored: true, DefaultOID: 50012},
			},
			PrimaryKey:     []model.KeyElement{{Column: 1, Type: integer.Type}},
			Parents:        []model.ObjectID{520},
			PartitionBound: int64RangeBound(0, 10, "FOR VALUES FROM (0) TO (10)"),
			PartitionState: model.PartitionAttached,
		}, map[model.ColumnID]txn.ValueExpression{
			2: generatedExprFunc(func(context.Context, []model.Value, model.ExpressionRuntime) (model.Value, error) {
				return model.Int64Val(1), nil
			}),
		})
		// p2 recomputes tag = 999, violating RLSUpdateCheck (tag == 1).
		p2Spec := buildTableSpec(t, 522, 10522, "rls_move_p2", &model.TableMetadata{
			Owner:                 1,
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: integer},
				{ID: 2, Name: "tag", State: model.StatePublic, Layout: integer, Generated: genExpr, GeneratedStored: true, DefaultOID: 50013},
			},
			PrimaryKey:     []model.KeyElement{{Column: 1, Type: integer.Type}},
			Parents:        []model.ObjectID{520},
			PartitionBound: int64RangeBound(10, 20, "FOR VALUES FROM (10) TO (20)"),
			PartitionState: model.PartitionAttached,
		}, map[model.ColumnID]txn.ValueExpression{
			2: generatedExprFunc(func(context.Context, []model.Value, model.ExpressionRuntime) (model.Value, error) {
				return model.Int64Val(999), nil
			}),
		})

		s := newMultiStore(t, rootSpec, p1Spec, p2Spec)
		s.seed(t, p1Spec, []model.Value{model.Int64Val(5)}, row(5, 1))

		plan, err := modify.NewPartitionPlan(t.Context(), modify.PartitionPlanOptions{
			Root: rootSpec.descriptor,
			Children: []modify.PartitionChild{
				{Descriptor: p1Spec.descriptor},
				{Descriptor: p2Spec.descriptor},
			},
			Encoder: s.encoder,
			Limits:  logicalpartition.DefaultLimits(),
		})
		if err != nil {
			t.Fatal(err)
		}

		rlsUpdate := callProgram(t, []model.TypeLayout{record}, callOutputSpec{
			resultLayout: boolLayout,
			argColumns:   []int{0},
			call: func(_ context.Context, values []model.Value, _ builtin.CallBudget) (model.Value, error) {
				return model.BoolVal(values[0].ArrayVal[1].IntVal == 1), nil
			},
		})

		inputLayouts := []model.TypeLayout{integer, integer, integer} // (old_id, new_id, source_obj)
		opts := s.baseOptions(rootSpec, inputLayouts)
		opts.Operation = storage.MutationUpdate
		opts.Source = s.readView(t, p1Spec, p2Spec)
		opts.Partitions = plan
		opts.OldKeyColumns = []int{0}
		opts.SourceObjectColumn = 3
		opts.AssignmentColumns = []model.ColumnID{1}
		opts.Assignment = program(t, inputLayouts, []int{1}, nil)
		opts.RLSUpdateCheck = rlsUpdate

		cur, err := modify.New(t.Context(), newSource(t, inputLayouts, [][]model.Value{
			{model.Int64Val(5), model.Int64Val(15), model.Int64Val(int64(p1Spec.descriptor.ID()))},
		}), opts)
		if err != nil {
			t.Fatal(err)
		}
		err = cur.Complete(t.Context())
		var sqlErr *model.Error
		if !errors.As(err, &sqlErr) || sqlErr.Code != "42501" {
			t.Fatalf("post-PrepareInsert RLSUpdateCheck error = %v, want 42501", err)
		}
		_ = cur.Close()
	})
}
