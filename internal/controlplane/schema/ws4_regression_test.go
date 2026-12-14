package schema

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/dataplane/txn"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
)

type ws4DoubleColExpr struct {
	sourceSlot int
}

func (e ws4DoubleColExpr) Evaluate(_ context.Context, values []model.Value, _ model.ExpressionRuntime) (model.Value, error) {
	if e.sourceSlot < 0 || e.sourceSlot >= len(values) || values[e.sourceSlot].IsNull {
		return model.NullVal(model.TypeInt64), nil
	}
	return model.Int64Val(values[e.sourceSlot].IntVal * 2), nil
}

type ws4StubGenerationExpressions struct {
	t                 *testing.T
	sawFullTargetCols bool
}

func (s *ws4StubGenerationExpressions) CompileColumnDefault(context.Context, *model.ExpressionDefinition, model.TypeLayout) (txn.ValueExpression, error) {
	return nil, errors.New("unexpected CompileColumnDefault")
}

func (s *ws4StubGenerationExpressions) CompileStoredGenerated(_ context.Context, _ *model.ExpressionDefinition, target model.ColumnID, columns []storage.ColumnLayout, _ model.TypeLayout) (txn.ValueExpression, error) {
	// Verify two-pass initialization populated columns with ID > target before compiling.
	if target == 2 && len(columns) >= 3 && columns[2].ID == 3 && columns[2].Type.Storage == model.TypeInt64 {
		s.sawFullTargetCols = true
	}
	return ws4DoubleColExpr{sourceSlot: 2}, nil
}

func (s *ws4StubGenerationExpressions) CompileCheck(context.Context, *model.ExpressionDefinition, model.ObjectID, []storage.ColumnLayout) (txn.ValueExpression, error) {
	return nil, errors.New("unexpected CompileCheck")
}

func (s *ws4StubGenerationExpressions) CompileIdentityDefault(context.Context, IdentityDefaultSpec) (txn.ValueExpression, error) {
	return nil, errors.New("unexpected CompileIdentityDefault")
}

func (s *ws4StubGenerationExpressions) CompileGenerationTransform(context.Context, *model.ExpressionDefinition, model.ColumnID, []storage.ColumnLayout, model.TypeLayout) (txn.ValueExpression, error) {
	return nil, errors.New("unexpected CompileGenerationTransform")
}

func TestWS4VirtualGeneratedColumnsInIndexPlanAndGenerationPlan(t *testing.T) {
	ctx := t.Context()
	encoder, err := builtin.NewKeyEncoder(950)
	if err != nil {
		t.Fatal(err)
	}
	int64Type := model.Type{ID: 20, Modifier: -1, Storage: model.TypeInt64}
	descLimits := model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 1024, MaxDepth: 64}
	genDef := &model.ExpressionDefinition{SQL: "x * 2", SemanticVersion: 1, Encoding: []byte{1}}

	// Column 2 (virtual NOT NULL) has a smaller ColumnID than column 3 (x) that it references.
	makeTable := func(version uint64, generation uint64) *model.Descriptor {
		d, err := model.NewDescriptor(ctx, model.DescriptorSpec{
			ID: 10, OID: 10010, Version: version, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: 2, Kind: model.ObjectTable, Name: "virt_tbl"},
			Physical: model.PhysicalIdentity{Generation: generation, EncodingVersion: 1},
			Table: &model.TableMetadata{
				ColumnIDHighWatermark: 3,
				Columns: []model.ColumnDescriptor{
					{ID: 1, Name: "id", State: model.StatePublic, Layout: model.TypeLayout{Type: int64Type}},
					{ID: 2, Name: "v", State: model.StatePublic, Nullable: false, Layout: model.TypeLayout{Type: int64Type}, Generated: genDef, GeneratedStored: false, DefaultOID: 10099},
					{ID: 3, Name: "x", State: model.StatePublic, Nullable: false, Layout: model.TypeLayout{Type: int64Type}},
				},
				PrimaryKey: []model.KeyElement{{Column: 1, Type: int64Type}},
			},
		}, descLimits)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}

	sourceTable := makeTable(1, 1)
	targetTable := makeTable(2, 2)
	idxDesc, err := model.NewDescriptor(ctx, model.DescriptorSpec{
		ID: 11, OID: 10011, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 2, Kind: model.ObjectIndex, Name: "idx_v"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Index: &model.IndexMetadata{
			Table: 10,
			Keys:  []model.KeyElement{{Column: 2, Type: int64Type}},
		},
	}, descLimits)
	if err != nil {
		t.Fatal(err)
	}

	stubExprs := &ws4StubGenerationExpressions{t: t}
	idxLimits := IndexLimits{MetadataBytes: 1 << 20, EntryBytes: 1 << 20, MaxColumns: 64}

	// 1. NewGenerationPlan must initialize all targetLayout entries before compiling generated col 2 -> col 3.
	genPlan, err := NewGenerationPlan(ctx, JobDefinition{
		Operation:   SchemaAlterColumnType,
		SourceTable: sourceTable,
		TargetTable: targetTable,
	}, encoder, stubExprs, nil, idxLimits)
	if err != nil {
		t.Fatalf("NewGenerationPlan: %v", err)
	}
	if !stubExprs.sawFullTargetCols {
		t.Fatal("CompileStoredGenerated did not observe initialized column 3 in targetLayout")
	}

	pk1, err := encoder.EncodePrefix(ctx, []storage.KeyColumn{{ColumnID: 1, Type: int64Type}}, []model.Value{model.Int64Val(1)}, 1024)
	if err != nil {
		t.Fatal(err)
	}

	// 2. GenerationPlan.transformWithRuntime must accept both physical (len=2) and logical (len=3) source rows.
	physRow := &model.Row{Key: pk1, Values: []model.Value{model.Int64Val(1), model.Int64Val(21)}}
	logicalRow := &model.Row{Key: pk1, Values: []model.Value{model.Int64Val(1), model.Int64Val(42), model.Int64Val(21)}}
	outFromPhys, err := genPlan.transformWithRuntime(ctx, physRow, model.ExpressionRuntime{})
	if err != nil {
		t.Fatalf("transformWithRuntime(physical): %v", err)
	}
	outFromLogical, err := genPlan.transformWithRuntime(ctx, logicalRow, model.ExpressionRuntime{})
	if err != nil {
		t.Fatalf("transformWithRuntime(logical): %v", err)
	}
	if outFromPhys.Values[1].IntVal != 42 || outFromLogical.Values[1].IntVal != 42 {
		t.Fatalf("virtual column values = (%+v, %+v), want 42", outFromPhys.Values[1], outFromLogical.Values[1])
	}

	// 3. IndexPlan with ColumnExpressions materializes virtual column from persisted physical row (len=2)
	//    and matches logical foreground row (len=3).
	idxPlan, err := NewIndexPlan(ctx, sourceTable, idxDesc, encoder, combineIndexAndColumnExpressions(nil, stubExprs), idxLimits)
	if err != nil {
		t.Fatalf("NewIndexPlan: %v", err)
	}
	if len(idxPlan.baseStoredColumns) != 2 || len(idxPlan.baseColumns) != 3 {
		t.Fatalf("baseStoredColumns=%d baseColumns=%d, want 2 and 3", len(idxPlan.baseStoredColumns), len(idxPlan.baseColumns))
	}
	entryFromPhys, err := idxPlan.Entry(ctx, physRow)
	if err != nil {
		t.Fatalf("IndexPlan.Entry(physical): %v", err)
	}
	entryFromLogical, err := idxPlan.Entry(ctx, logicalRow)
	if err != nil {
		t.Fatalf("IndexPlan.Entry(logical): %v", err)
	}
	if !bytes.Equal(entryFromPhys.Key, entryFromLogical.Key) || entryFromPhys.Values[0].IntVal != 42 {
		t.Fatalf("IndexPlan physical vs logical mismatch: phys=%+v logical=%+v", entryFromPhys, entryFromLogical)
	}
}

func TestWS4CanonicalValuesEqualHandlesNaNAndEmptyBytes(t *testing.T) {
	hasher := indexValidationHasher{Hash: sha256.New()}
	left := []model.Value{
		model.Float64Val(math.NaN()),
		{Type: model.TypeVectorF32, VectorVal: []float32{1.5, float32(math.NaN())}},
		model.BytesVal(nil),
	}
	right := []model.Value{
		model.Float64Val(math.NaN()),
		{Type: model.TypeVectorF32, VectorVal: []float32{1.5, float32(math.NaN())}},
		model.BytesVal([]byte{}),
	}
	eq, err := canonicalValuesEqual(t.Context(), &hasher, left, right, 1<<20)
	if err != nil || !eq {
		t.Fatalf("canonicalValuesEqual(NaN, empty bytes) = (%v, %v), want (true, nil)", eq, err)
	}
	different := []model.Value{
		model.Float64Val(1.0),
		{Type: model.TypeVectorF32, VectorVal: []float32{1.5, 2.0}},
		model.BytesVal([]byte("x")),
	}
	eq, err = canonicalValuesEqual(t.Context(), &hasher, left, different, 1<<20)
	if err != nil || eq {
		t.Fatalf("canonicalValuesEqual(distinct) = (%v, %v), want (false, nil)", eq, err)
	}
}

func TestWS4FitFailureKeyDropsOversizedKey(t *testing.T) {
	runner := &IndexJobRunner{
		options: IndexJobRunnerOptions{
			Jobs: &JobStore{
				options: JobStoreOptions{
					KeyBytes:    32,
					RecordBytes: uint64(jobHeaderBytes) + 40,
				},
			},
		},
	}
	if got := runner.fitFailureKey(make([]byte, 10), make([]byte, 20)); len(got) != 20 {
		t.Fatalf("fitting key dropped: len=%d", len(got))
	}
	if got := runner.fitFailureKey(make([]byte, 10), make([]byte, 33)); got != nil {
		t.Fatalf("key exceeding KeyBytes not dropped: len=%d", len(got))
	}
	if got := runner.fitFailureKey(make([]byte, 25), make([]byte, 20)); got != nil {
		t.Fatalf("key exceeding remaining RecordBytes not dropped: len=%d", len(got))
	}
}

func TestWS4PruneUnusedPendingDependenciesRetainsReferenced(t *testing.T) {
	keptDep := model.Dependency{Object: 500, Version: 1}
	dropDep := model.Dependency{Object: 501, Version: 1}
	spec := model.DescriptorSpec{
		Name:         model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "t"},
		Dependencies: []model.Dependency{keptDep, dropDep},
		Table: &model.TableMetadata{
			Columns: []model.ColumnDescriptor{
				{
					ID: 1, Name: "c", State: model.StatePublic,
					Default: &model.ExpressionDefinition{SQL: "f()", SemanticVersion: 1, Dependencies: []model.Dependency{keptDep}},
				},
			},
		},
	}
	pruneUnusedPendingDependencies(&spec, []model.Dependency{keptDep, dropDep})
	if len(spec.Dependencies) != 1 || spec.Dependencies[0] != keptDep {
		t.Fatalf("spec.Dependencies = %+v, want [%+v]", spec.Dependencies, keptDep)
	}
}

func TestWS4StripAndRestoreRelationalSystemIdentity(t *testing.T) {
	table := &relationalTable{
		systemIdentityIndex: 2,
		layout: []storage.ColumnLayout{
			{ID: 1, Type: model.Type{ID: 20, Storage: model.TypeInt64}},
			{ID: 2, Type: model.Type{ID: 20, Storage: model.TypeInt64}},
			{ID: 3, Type: model.Type{ID: 20, Storage: model.TypeInt64}},
		},
	}
	row := &model.Row{
		Key:    []byte("k1"),
		Values: []model.Value{model.Int64Val(10), model.Int64Val(20), model.Int64Val(999)},
	}
	stripped, idx, sysVal := stripRelationalSystemIdentity(table, row)
	if idx != 2 || sysVal.IntVal != 999 || len(stripped.Values) != 2 || stripped.Values[0].IntVal != 10 || stripped.Values[1].IntVal != 20 {
		t.Fatalf("stripRelationalSystemIdentity = (%+v, %d, %+v)", stripped, idx, sysVal)
	}
	// Simulate BEFORE UPDATE trigger modifying user column 2 from 20 -> 30.
	modified := &model.Row{Key: stripped.Key, Values: []model.Value{model.Int64Val(10), model.Int64Val(30)}}
	restored := restoreRelationalSystemIdentity(modified, idx, sysVal)
	if len(restored.Values) != 3 || restored.Values[0].IntVal != 10 || restored.Values[1].IntVal != 30 || restored.Values[2].IntVal != 999 {
		t.Fatalf("restoreRelationalSystemIdentity = %+v", restored)
	}
}

type ws4LeakCheckCursor struct {
	closed bool
}

func (c *ws4LeakCheckCursor) Next(context.Context, *columnar.Batch) error {
	return errors.New("unexpected Next")
}
func (c *ws4LeakCheckCursor) Close() error { c.closed = true; return nil }

type ws4LeakCheckReader struct {
	releaseCalls int
	cursor       *ws4LeakCheckCursor
	scanErr      error
}

func (r *ws4LeakCheckReader) Get(context.Context, storage.ReadRequest) (model.Row, error) {
	return model.Row{}, storage.ErrRowNotFound
}

func (r *ws4LeakCheckReader) PlanScan(ctx context.Context, request storage.PushdownRequest) (storage.PushdownPlan, error) {
	ordering := make([]storage.ScanOrdering, len(request.KeyLayout))
	for i, k := range request.KeyLayout {
		ordering[i] = storage.ScanOrdering{KeyOrdinal: uint32(i), Type: k.Type, Descending: k.Descending, NullsFirst: k.NullsFirst}
	}
	return storage.PushdownPlan{
		Request:    request,
		Projection: request.ColumnIDs,
		Ordering:   ordering,
		SnapshotTS: 10,
		Binding:    [32]byte{1},
	}, ctx.Err()
}

func (r *ws4LeakCheckReader) VectorizedScan(context.Context, storage.PushdownPlan) (storage.BatchCursor, error) {
	return r.cursor, r.scanErr
}

func (r *ws4LeakCheckReader) ReleasePlan(storage.PushdownPlan) error {
	r.releaseCalls++
	return nil
}

func (r *ws4LeakCheckReader) Close() error { return nil }

func TestWS4RewriteGenerationInTransactionReleasesScanPlanAndCursor(t *testing.T) {
	ctx := t.Context()
	encoder, err := builtin.NewKeyEncoder(950)
	if err != nil {
		t.Fatal(err)
	}
	int64Type := model.Type{ID: 20, Modifier: -1, Storage: model.TypeInt64}
	descLimits := model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 1024, MaxDepth: 64}
	makeTable := func(version, gen uint64) *model.Descriptor {
		d, err := model.NewDescriptor(ctx, model.DescriptorSpec{
			ID: 10, OID: 10010, Version: version, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: 2, Kind: model.ObjectTable, Name: "t"},
			Physical: model.PhysicalIdentity{Generation: gen, EncodingVersion: 1},
			Table: &model.TableMetadata{
				ColumnIDHighWatermark: 1,
				Columns:               []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: model.TypeLayout{Type: int64Type}}},
				PrimaryKey:            []model.KeyElement{{Column: 1, Type: int64Type}},
			},
		}, descLimits)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	plan, err := NewGenerationPlan(ctx, JobDefinition{
		Operation:   SchemaRewritePrimaryKey,
		SourceTable: makeTable(1, 1),
		TargetTable: makeTable(2, 2),
	}, encoder, nil, nil, IndexLimits{MetadataBytes: 1 << 20, EntryBytes: 1 << 20, MaxColumns: 64})
	if err != nil {
		t.Fatal(err)
	}
	sentinel := errors.New("scan open failed")
	cursor := &ws4LeakCheckCursor{}
	reader := &ws4LeakCheckReader{cursor: cursor, scanErr: sentinel}
	err = RewriteGenerationInTransactionWithRuntime(
		ctx,
		&txn.Transaction{},
		reader,
		10,
		plan,
		encoder,
		BackfillScanLimits{BatchRows: 8, MaxKeyBytes: 1024, WorkBytes: 1 << 20},
		nil,
		model.ExpressionRuntime{},
	)
	if !errors.Is(err, sentinel) {
		t.Fatalf("error = %v, want sentinel", err)
	}
	if reader.releaseCalls != 1 {
		t.Fatalf("ReleasePlan calls = %d, want 1", reader.releaseCalls)
	}
	if !cursor.closed {
		t.Fatal("non-nil cursor returned alongside VectorizedScan error was not closed")
	}
}

func TestWS4PolicyProviderReusesReadViewAndSingleCheckedResolverForGeneration(t *testing.T) {
	f := newIndexRestartFixture(t)
	ctx := t.Context()

	// Verify TablePolicyFromView and catalog.WithReadView reuse the caller's view and policy cache.
	view, err := f.manager.CurrentReadView(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := f.catalog.Snapshot(view, view.Timestamp(), catalog.BorrowReader)
	if err != nil {
		_ = view.Close()
		t.Fatal(err)
	}
	published, err := snap.Descriptor(ctx, 1)
	if err != nil {
		_ = snap.Close()
		_ = view.Close()
		t.Fatal(err)
	}
	_ = snap.Close()

	tableRef := storage.ObjectRef{
		ObjectID:          published.Descriptor.ID(),
		Generation:        published.Descriptor.Physical().Generation,
		DescriptorVersion: published.Descriptor.Version(),
		EncodingVersion:   published.Descriptor.Physical().EncodingVersion,
	}
	if _, err := f.policies.TablePolicyFromView(ctx, view, tableRef); err != nil {
		_ = view.Close()
		t.Fatalf("TablePolicyFromView: %v", err)
	}
	readsAfterFirst := f.catalog.ReadCount()
	if _, err := f.policies.TablePolicy(catalog.WithReadView(ctx, view), tableRef); err != nil {
		_ = view.Close()
		t.Fatalf("TablePolicy(WithReadView): %v", err)
	}
	if f.catalog.ReadCount() != readsAfterFirst {
		_ = view.Close()
		t.Fatalf("policy cache missed on reused ReadView: reads %d -> %d", readsAfterFirst, f.catalog.ReadCount())
	}
	_ = view.Close()

	// Create a RewriteGenerationJob targeting generation 2 of table 1 and advance it to JobWriteOnly.
	targetSpec, err := published.Descriptor.Spec(ctx)
	if err != nil {
		t.Fatal(err)
	}
	targetSpec.Version += 3
	targetSpec.Physical.Generation++
	targetDesc, err := model.NewDescriptor(ctx, targetSpec, f.limits)
	if err != nil {
		t.Fatal(err)
	}

	opts := f.options
	opts.Resolver = f.jobs
	tx, err := f.manager.Begin(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	job := Job{
		ID: 77, TableID: 1, MutationID: 1, Kind: RewriteGenerationJob,
		State: JobPending, SourceVersion: published.Descriptor.Version(), TargetVersion: targetDesc.Version(), Revision: 1,
	}
	def := JobDefinition{
		JobID:       77,
		Operation:   SchemaRewritePrimaryKey,
		SourceTable: published.Descriptor,
		TargetTable: targetDesc,
	}
	if err := tx.Statement(ctx, func(ctx context.Context) error {
		if err := f.jobs.CreateDefined(ctx, tx, job, def); err != nil {
			return err
		}
		for _, state := range []JobState{JobDeleteOnly, JobWriteOnly} {
			next := job
			next.State = state
			next.Revision++
			if err := f.jobs.Update(ctx, tx, job.Revision, next); err != nil {
				return err
			}
			job = next
		}
		return nil
	}); err != nil {
		_ = tx.Close(context.Background())
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		_ = tx.Close(context.Background())
		t.Fatal(err)
	}
	_ = tx.Close(context.Background())

	// Policy(job) must wrap GenerationPlan OUTSIDE CheckedMutationResolver so
	// resolving generation.target succeeds instead of failing with errMutationDescriptorChanged.
	f.policies.generations = func(context.Context, *catalog.CatalogSnapshot, JobDefinition) (GenerationExpressions, error) {
		return &ws4StubGenerationExpressions{t: t}, nil
	}
	policy, err := f.policies.Policy(ctx, job)
	if err != nil {
		t.Fatalf("Policy(RewriteGenerationJob): %v", err)
	}
	if policy.Generation == nil {
		t.Fatal("expected non-nil GenerationPlan")
	}
	if _, err := policy.Resolver.ResolveMutation(ctx, policy.Generation.Target()); err != nil {
		t.Fatalf("ResolveMutation(generation.Target()) failed (double-wrapped CheckedMutationResolver): %v", err)
	}
}

func TestWS4PendingDeferrablePKExpandAndValidate(t *testing.T) {
	f := newIndexRestartFixture(t)
	ctx := t.Context()
	int64Type := model.Type{ID: 20, Modifier: -1, Storage: model.TypeInt64}

	buildSet := func(tableID, indexID, constraintID model.ObjectID, name string) (*IndexSet, storage.ObjectRef, storage.ObjectRef, *txn.RowNormalizer) {
		t.Helper()
		tableDesc, err := model.NewDescriptor(ctx, model.DescriptorSpec{
			ID: tableID, OID: model.OID(10000 + tableID), Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: 2, Kind: model.ObjectTable, Name: name},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Table: &model.TableMetadata{
				ColumnIDHighWatermark: 3,
				Columns: []model.ColumnDescriptor{
					{ID: 1, Name: "id", State: model.StatePublic, Nullable: false, Layout: model.TypeLayout{Type: int64Type}},
					{ID: 2, Name: "val", State: model.StatePublic, Nullable: true, Layout: model.TypeLayout{Type: int64Type}},
					{ID: 3, Name: "note", State: model.StatePublic, Nullable: true, Layout: model.TypeLayout{Type: int64Type}},
				},
				PrimaryKey: []model.KeyElement{{Column: 1, Type: int64Type}},
				Indexes:    []model.ObjectID{indexID},
			},
		}, f.limits)
		if err != nil {
			t.Fatal(err)
		}
		idxDesc, err := model.NewDescriptor(ctx, model.DescriptorSpec{
			ID: indexID, OID: model.OID(10000 + indexID), Version: 1, State: model.StateWriteOnly,
			Name:     model.NamespaceName{Parent: 2, Kind: model.ObjectIndex, Name: name + "_pk_idx"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Index: &model.IndexMetadata{
				Table:          tableID,
				Keys:           []model.KeyElement{{Column: 2, Type: int64Type}},
				Unique:         true,
				DeferredUnique: true,
				Invalid:        true,
				PendingConstraint: &model.ConstraintDescriptor{
					ID:         constraintID,
					Name:       name + "_pk",
					Kind:       model.ConstraintPrimaryKey,
					Columns:    []model.ColumnID{2},
					Index:      indexID,
					Enforced:   true,
					Validated:  true,
					Deferrable: true,
				},
			},
		}, f.limits)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := NewIndexPlan(ctx, tableDesc, idxDesc, f.keys, nil, f.indexLimits)
		if err != nil {
			t.Fatal(err)
		}
		set, err := NewIndexSet(ctx, tableDesc, []*IndexPlan{plan}, f.indexLimits)
		if err != nil {
			t.Fatal(err)
		}
		tableRef := storage.ObjectRef{ObjectID: tableID, Generation: 1, DescriptorVersion: 1, EncodingVersion: 1}
		idxRef := storage.ObjectRef{ObjectID: indexID, Generation: 1, DescriptorVersion: 1, EncodingVersion: 1}
		norm, err := txn.NewRowNormalizer(ctx, tableRef, []txn.ColumnRule{
			{Layout: storage.ColumnLayout{ID: 1, Type: int64Type}, KeyPosition: 1},
			{Layout: storage.ColumnLayout{ID: 2, Type: int64Type, Nullable: true}},
			{Layout: storage.ColumnLayout{ID: 3, Type: int64Type, Nullable: true}},
		}, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		return set, tableRef, idxRef, norm
	}

	encodePK := func(id int64) []byte {
		t.Helper()
		key, err := f.keys.EncodePrefix(ctx, f.keyLayout, []model.Value{model.Int64Val(id)}, 4096)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}

	// Case 1: Duplicate deferrable pending PK caught by Expand (previous.Key == next.Key path) AND ValidateIndex.
	set, tableRef, idxRef, norm := buildSet(100, 101, 102, "dup_pk")
	resolver := set.WithBaseResolver(restartResolvers{tableRef: norm})
	k1, k2 := encodePK(1), encodePK(2)
	row1 := model.Row{Key: k1, Values: []model.Value{model.Int64Val(1), model.Int64Val(10), model.Int64Val(100)}}
	row2 := model.Row{Key: k2, Values: []model.Value{model.Int64Val(2), model.Int64Val(10), model.Int64Val(200)}}
	idxEntry1, err := set.indexes[0].plan.Entry(ctx, &row1)
	if err != nil {
		t.Fatal(err)
	}
	idxEntry2, err := set.indexes[0].plan.Entry(ctx, &row2)
	if err != nil {
		t.Fatal(err)
	}

	// Commit both base rows, but only row 2 in the pending index (row 1 not yet backfilled).
	opts := f.options
	opts.Resolver = resolver
	tx, err := f.manager.Begin(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Statement(ctx, func(ctx context.Context) error {
		return tx.ApplyMutations(ctx, []storage.Mutation{
			{Op: storage.MutationInsert, Target: tableRef, Key: k1, ColumnIDs: []model.ColumnID{1, 2, 3}, Values: row1.Values},
			{Op: storage.MutationInsert, Target: tableRef, Key: k2, ColumnIDs: []model.ColumnID{1, 2, 3}, Values: row2.Values},
			indexEntryMutation(idxRef, storage.MutationInsert, idxEntry2),
		})
	}); err != nil {
		_ = tx.Close(context.Background())
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		_ = tx.Close(context.Background())
		t.Fatal(err)
	}
	_ = tx.Close(context.Background())

	// Non-indexed column UPDATE on row 1 hits bytes.Equal(previous.Key, next.Key) with owner == nil.
	// Must reject with 23505 because row 2 already holds key prefix val=10.
	tx2, err := f.manager.Begin(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	row1Updated := model.Row{Key: k1, Values: []model.Value{model.Int64Val(1), model.Int64Val(10), model.Int64Val(101)}}
	expandErr := tx2.Statement(ctx, func(ctx context.Context) error {
		return set.Expand(ctx, tx2, &row1, &row1Updated)
	})
	_ = tx2.Close(context.Background())
	var sqlErr *model.Error
	if !errors.As(expandErr, &sqlErr) || sqlErr.Code != "23505" {
		t.Fatalf("Expand on non-indexed update with duplicate pending deferrable PK = %v, want SQLSTATE 23505", expandErr)
	}

	// Even if both disambiguated entries (10, k1) and (10, k2) are present 1:1 in storage,
	// ValidateIndex must reject duplicate prefixes with SQLSTATE 23505.
	tx3, err := f.manager.Begin(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx3.Statement(ctx, func(ctx context.Context) error {
		return tx3.ApplyMutations(ctx, []storage.Mutation{indexEntryMutation(idxRef, storage.MutationInsert, idxEntry1)})
	}); err != nil {
		_ = tx3.Close(context.Background())
		t.Fatal(err)
	}
	if _, err := tx3.Commit(ctx); err != nil {
		_ = tx3.Close(context.Background())
		t.Fatal(err)
	}
	_ = tx3.Close(context.Background())

	view, err := f.manager.CurrentReadView(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, valErr := set.ValidateIndex(ctx, view, 101, IndexValidationLimits{BatchRows: 8, MaxRows: 100, MaxBytes: 1 << 20})
	_ = view.Close()
	sqlErr = nil
	if !errors.As(valErr, &sqlErr) || sqlErr.Code != "23505" {
		t.Fatalf("ValidateIndex with duplicate disambiguated prefix = %v, want SQLSTATE 23505", valErr)
	}

	// Case 2: NULL key column for pending deferrable PK caught by both Expand (same-key update) and ValidateIndex (23502).
	setNull, tableRefNull, idxRefNull, normNull := buildSet(200, 201, 202, "null_pk")
	resolverNull := setNull.WithBaseResolver(restartResolvers{tableRefNull: normNull})
	nullRow := model.Row{Key: k1, Values: []model.Value{model.Int64Val(1), model.NullVal(model.TypeInt64), model.Int64Val(1)}}
	nullRowUpdated := model.Row{Key: k1, Values: []model.Value{model.Int64Val(1), model.NullVal(model.TypeInt64), model.Int64Val(2)}}
	nullEntry, err := setNull.indexes[0].plan.Entry(ctx, &nullRow)
	if err != nil {
		t.Fatal(err)
	}

	optsNull := f.options
	optsNull.Resolver = resolverNull
	tx4, err := f.manager.Begin(ctx, optsNull)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx4.Statement(ctx, func(ctx context.Context) error {
		return tx4.ApplyMutations(ctx, []storage.Mutation{
			{Op: storage.MutationInsert, Target: tableRefNull, Key: k1, ColumnIDs: []model.ColumnID{1, 2, 3}, Values: nullRow.Values},
			indexEntryMutation(idxRefNull, storage.MutationInsert, nullEntry),
		})
	}); err != nil {
		_ = tx4.Close(context.Background())
		t.Fatal(err)
	}
	if _, err := tx4.Commit(ctx); err != nil {
		_ = tx4.Close(context.Background())
		t.Fatal(err)
	}
	_ = tx4.Close(context.Background())

	tx5, err := f.manager.Begin(ctx, optsNull)
	if err != nil {
		t.Fatal(err)
	}
	nullExpandErr := tx5.Statement(ctx, func(ctx context.Context) error {
		return setNull.Expand(ctx, tx5, &nullRow, &nullRowUpdated)
	})
	_ = tx5.Close(context.Background())
	sqlErr = nil
	if !errors.As(nullExpandErr, &sqlErr) || sqlErr.Code != "23502" {
		t.Fatalf("Expand on same-key update with NULL pending PK = %v, want SQLSTATE 23502", nullExpandErr)
	}

	viewNull, err := f.manager.CurrentReadView(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, nullValErr := setNull.ValidateIndex(ctx, viewNull, 201, IndexValidationLimits{BatchRows: 8, MaxRows: 100, MaxBytes: 1 << 20})
	_ = viewNull.Close()
	sqlErr = nil
	if !errors.As(nullValErr, &sqlErr) || sqlErr.Code != "23502" {
		t.Fatalf("ValidateIndex with NULL pending PK = %v, want SQLSTATE 23502", nullValErr)
	}
}

func TestWS4GINMultisetDigestOrderIndependentAndDetectsDifferences(t *testing.T) {
	ctx := t.Context()
	v := &indexValidator{
		entryBytes: 1 << 20,
		hasher:     indexValidationHasher{Hash: sha256.New()},
	}
	h1, err := v.entryDigest(ctx, []byte("tokA\x00pk1"), []model.Value{model.StringVal("tokA"), model.BytesVal([]byte("pk1"))})
	if err != nil {
		t.Fatal(err)
	}
	h2, err := v.entryDigest(ctx, []byte("tokB\x00pk1"), []model.Value{model.StringVal("tokB"), model.BytesVal([]byte("pk1"))})
	if err != nil {
		t.Fatal(err)
	}
	h3, err := v.entryDigest(ctx, []byte("tokA\x00pk2"), []model.Value{model.StringVal("tokA"), model.BytesVal([]byte("pk2"))})
	if err != nil {
		t.Fatal(err)
	}
	var forward, reversed, missing, swapped multisetDigest
	forward.add(h1)
	forward.add(h2)
	forward.add(h3)

	reversed.add(h3)
	reversed.add(h1)
	reversed.add(h2)
	if forward != reversed {
		t.Fatal("multisetDigest must be order-independent")
	}

	missing.add(h1)
	missing.add(h2)
	if forward == missing {
		t.Fatal("multisetDigest failed to detect missing posting entry")
	}

	swapped.add(h1)
	swapped.add(h1)
	swapped.add(h3)
	if forward == swapped {
		t.Fatal("multisetDigest failed to detect duplicate/swapped posting entry")
	}
}

func TestWS4RelationalGraphCacheMultiSlot(t *testing.T) {
	f := newIndexRestartFixture(t)
	ctx := t.Context()
	view, err := f.manager.CurrentReadView(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = view.Close() }()
	snap, err := f.catalog.Snapshot(view, view.Timestamp(), catalog.BorrowReader)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()

	var cache relationalGraphCache
	id1 := txn.CatalogReadIdentity{Fixed: 1}
	id2 := txn.CatalogReadIdentity{Fixed: 2}
	if _, err := cache.component(ctx, snap, id1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.component(ctx, snap, id2, 1); err != nil {
		t.Fatal(err)
	}
	readsBefore := f.catalog.ReadCount()
	if _, err := cache.component(ctx, snap, id1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.component(ctx, snap, id2, 1); err != nil {
		t.Fatal(err)
	}
	if f.catalog.ReadCount() != readsBefore {
		t.Fatalf("multi-slot relationalGraphCache thrashed: reads %d -> %d", readsBefore, f.catalog.ReadCount())
	}
}
