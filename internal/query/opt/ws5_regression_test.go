package opt

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
	logicalpartition "github.com/gosuda/supersql-alpha/internal/query/partition"
	"github.com/gosuda/supersql-alpha/internal/query/physical"
)

type partialIndexAccessStub struct {
	predicate AccessExpression
}

func (s partialIndexAccessStub) Access(_ context.Context, req AccessRequest) (Access, error) {
	int8Type := model.Type{ID: 20, Storage: model.TypeInt64}
	boolType := model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}
	baseRef := storage.ObjectRef{ObjectID: req.Object, Generation: req.Generation, DescriptorVersion: req.DescriptorVersion, EncodingVersion: 1}
	idxRef := storage.ObjectRef{ObjectID: 77, Generation: 1, DescriptorVersion: 1, EncodingVersion: 1}
	baseLayout := []storage.ColumnLayout{
		{ID: 1, Type: int8Type},
		{ID: 2, Type: int8Type},
		{ID: 3, Type: int8Type},
		{ID: 4, Type: boolType},
	}
	baseMap := []physical.ScanColumn{
		{Source: 1, Target: 1},
		{Source: 2, Target: 2},
		{Source: 3, Target: 3},
		{Source: 4, Target: 4},
	}
	return Access{
		Target: baseRef,
		Layout: baseLayout,
		Paths: []AccessPath{
			{
				Target:    baseRef,
				Layout:    baseLayout,
				ColumnMap: baseMap,
				Algorithm: physical.TableScan,
				Direction: storage.ScanForward,
			},
			{
				Target:    idxRef,
				Layout:    baseLayout,
				ColumnMap: baseMap,
				Algorithm: physical.SecondaryScan,
				Index:     model.IndexID(idxRef.ObjectID),
				Keys:      []storage.KeyColumn{{ColumnID: 2, Type: int8Type}},
				Operators: []model.OperatorID{412},
				Predicate: s.predicate,
				Direction: storage.ScanForward,
			},
		},
	}, nil
}

func (s partialIndexAccessStub) Negotiate(_ context.Context, req storage.PushdownRequest, _ uint64) (physical.ScanSpec, error) {
	rows := 10000.0
	if req.IndexID != 0 {
		rows = 1.0
	}
	return physical.ScanSpec{
		CapabilityEpoch: 1,
		Request:         req,
		Projection:      slices.Clone(req.ColumnIDs),
		Estimate:        storage.ScanEstimate{Rows: rows, DecodeBytes: rows * 8},
	}, nil
}

func buildActiveTruePredicate(t *testing.T) AccessExpression {
	t.Helper()
	b, err := ir.NewBuilder(testOptions().IR)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := b.AddScope(t.Context(), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	boolLayout, err := b.AddLayout(t.Context(), model.TypeLayout{Type: model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}})
	if err != nil {
		t.Fatal(err)
	}
	param, err := b.AddScalar(t.Context(), ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Param, Scope: scope, Layout: boolLayout, Parameter: 1}})
	if err != nil {
		t.Fatal(err)
	}
	trueConst, err := b.AddScalar(t.Context(), ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: scope, Layout: boolLayout}, Value: model.BoolVal(true)})
	if err != nil {
		t.Fatal(err)
	}
	sig, err := b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 91, Result: boolLayout, Strict: true}, Parameters: []ir.LayoutID{boolLayout, boolLayout}})
	if err != nil {
		t.Fatal(err)
	}
	eq, err := b.AddScalar(t.Context(), ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: scope, Layout: boolLayout, Signature: sig, Operator: 91, Strict: true}, Operands: []ir.ScalarID{param, trueConst}})
	if err != nil {
		t.Fatal(err)
	}
	slot, err := b.AddSlot(t.Context(), ir.SlotInfo{Scope: scope, Layout: boolLayout})
	if err != nil {
		t.Fatal(err)
	}
	rel, err := b.AddRel(t.Context(), ir.RelSpec{Rel: ir.Rel{Kind: ir.Values, Scope: scope, Rows: 1}, Outputs: []model.SlotID{slot}, Expressions: []ir.ScalarID{eq}})
	if err != nil {
		t.Fatal(err)
	}
	graph, err := b.Build(t.Context(), rel)
	if err != nil {
		t.Fatal(err)
	}
	return AccessExpression{
		Graph:      graph,
		Root:       eq,
		Parameters: []AccessExpressionParameter{{Column: 4, Layout: model.TypeLayout{Type: model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}}}},
	}
}

func TestSelfJoinDoesNotLeakForeignPredicateToPartialIndex(t *testing.T) {
	f := newFixture(t)
	activeBool, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}})
	if err != nil {
		t.Fatal(err)
	}
	addScan := func(occ model.ScanOccurrence) (ir.RelID, [4]model.SlotID) {
		var slots [4]model.SlotID
		for i := range 3 {
			s, err := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: model.ColumnID(i + 1)})
			if err != nil {
				t.Fatal(err)
			}
			slots[i] = s
		}
		active, err := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: activeBool, Object: 10, Column: 4})
		if err != nil {
			t.Fatal(err)
		}
		slots[3] = active
		rel := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 10, Occurrence: occ, Generation: 1, DescriptorVersion: 1},
			Outputs: slots[:],
		})
		return rel, slots
	}
	t1Scan, t1 := addScan(1)
	t2Scan, t2 := addScan(2)

	t2IDExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: t2[0]}})
	joinPred := f.comparison(t1[0], t2IDExpr, 410)
	allOutputs := append(slices.Clone(t1[:]), t2[:]...)
	joinRel := f.rel(ir.RelSpec{
		Rel:     ir.Rel{Kind: ir.Join, Scope: f.scope, JoinKind: ir.InnerJoin, Predicate: joinPred},
		Inputs:  []ir.RelID{t1Scan, t2Scan},
		Outputs: allOutputs,
	})

	// Flat 3-way AND: t2.x = 1 AND t2.y = 2 AND t1.active = true.
	c1 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(1)})
	c2 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(2)})
	t2xEq := f.comparison(t2[1], c1, 410)
	t2yEq := f.comparison(t2[2], c2, 410)
	t1ActiveSlot := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: activeBool, Slot: t1[3]}})
	trueConst := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: activeBool}, Value: model.BoolVal(true)})
	boolEqSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 91, Result: activeBool, Strict: true}, Parameters: []ir.LayoutID{activeBool, activeBool}})
	if err != nil {
		t.Fatal(err)
	}
	t1ActiveEq := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: activeBool, Signature: boolEqSig, Operator: 91, Strict: true}, Operands: []ir.ScalarID{t1ActiveSlot, trueConst}})
	wherePred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Bool, Scope: f.scope, Layout: activeBool, BoolOp: ir.And}, Operands: []ir.ScalarID{t2xEq, t2yEq, t1ActiveEq}})
	filter := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: wherePred}, Inputs: []ir.RelID{joinRel}, Outputs: allOutputs})

	opts := testOptions()
	opts.Access = partialIndexAccessStub{predicate: buildActiveTruePredicate(t)}
	res, err := Optimize(t.Context(), f.build(filter), opts)
	if err != nil {
		t.Fatal(err)
	}
	for id := physical.NodeID(1); id <= physical.NodeID(res.Plan.NodeCount()); id++ {
		node, err := res.Plan.CloneNode(t.Context(), id, opts.Plan.MaxBytes)
		if err != nil {
			t.Fatal(err)
		}
		if node.Logical.Rel == t2Scan && node.Algorithm == physical.SecondaryScan {
			t.Fatalf("t2 scan illegally selected partial index WHERE active = true using t1's predicate: %+v", node.Scan)
		}
	}
}

func TestStrictCallDoesNotImplyCompositeIsNotNull(t *testing.T) {
	f := newFixture(t)
	int4 := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	compLayoutModel := model.TypeLayout{Type: model.Type{ID: 2249, Modifier: -1, Storage: model.TypeComposite}, Children: []model.TypeLayout{int4, int4}}
	compLayout, err := f.b.AddLayout(t.Context(), compLayoutModel)
	if err != nil {
		t.Fatal(err)
	}
	cSlot, err := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: compLayout, Nullable: true, Object: 10, Column: 1})
	if err != nil {
		t.Fatal(err)
	}
	scan := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 10, Generation: 1, DescriptorVersion: 1}, Outputs: []model.SlotID{cSlot}})
	cExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: compLayout, Nullable: true, Slot: cSlot}})
	sig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990101, Result: f.boolean, Strict: true, Nullable: true}, Parameters: []ir.LayoutID{compLayout}})
	if err != nil {
		t.Fatal(err)
	}
	strictCall := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Nullable: true, Signature: sig, Function: 990101, Strict: true}, Operands: []ir.ScalarID{cExpr}})
	filter := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: strictCall}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{cSlot}})
	queryGraph := f.build(filter)

	// Build partial-index predicate: $1 IS NOT NULL where $1 is composite column 1.
	pb, err := ir.NewBuilder(testOptions().IR)
	if err != nil {
		t.Fatal(err)
	}
	pScope, _ := pb.AddScope(t.Context(), 0, nil)
	pBool, _ := pb.AddLayout(t.Context(), model.TypeLayout{Type: model.Type{ID: 16, Storage: model.TypeBoolean}})
	pComp, _ := pb.AddLayout(t.Context(), compLayoutModel)
	pParam, _ := pb.AddScalar(t.Context(), ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Param, Scope: pScope, Layout: pComp, Nullable: true, Parameter: 1}})
	pNotNull, _ := pb.AddScalar(t.Context(), ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.NullTest, Scope: pScope, Layout: pBool, Negated: true}, Operands: []ir.ScalarID{pParam}})
	pSlot, _ := pb.AddSlot(t.Context(), ir.SlotInfo{Scope: pScope, Layout: pBool})
	pRel, _ := pb.AddRel(t.Context(), ir.RelSpec{Rel: ir.Rel{Kind: ir.Values, Scope: pScope, Rows: 1}, Outputs: []model.SlotID{pSlot}, Expressions: []ir.ScalarID{pNotNull}})
	predGraph, err := pb.Build(t.Context(), pRel)
	if err != nil {
		t.Fatal(err)
	}

	o := &optimizer{ctx: t.Context(), graph: queryGraph, options: testOptions()}
	req := AccessExpression{
		Graph:      predGraph,
		Root:       pNotNull,
		Parameters: []AccessExpressionParameter{{Column: 1, Layout: compLayoutModel}},
	}
	if o.predicateImplies(10, []model.SlotID{cSlot}, strictCall, req) {
		t.Fatal("strict call on composite column must NOT imply composite IS NOT NULL")
	}
}

type optRangeEncoder struct{}

func (optRangeEncoder) EncodePrefix(ctx context.Context, layout []storage.KeyColumn, values []model.Value, maximum uint64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(values) > len(layout) || uint64(len(values))*9 > maximum {
		return nil, storage.ErrInvalidLayout
	}
	out := make([]byte, 0, len(values)*9)
	for i, v := range values {
		if v.Type != layout[i].Type.Storage {
			return nil, storage.ErrInvalidLayout
		}
		if v.IsNull {
			out = append(out, 0)
			out = append(out, make([]byte, 8)...)
			continue
		}
		out = append(out, 1)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(v.IntVal)^(uint64(1)<<63))
		out = append(out, buf[:]...)
	}
	return out, nil
}

func (optRangeEncoder) ValidateOperatorClass(context.Context, model.TypeLayout, model.OID) error {
	return nil
}

type partitionedAccessStub struct {
	router *logicalpartition.Router
	child  model.ObjectID
}

func (s partitionedAccessStub) Access(_ context.Context, req AccessRequest) (Access, error) {
	int8Type := model.Type{ID: 20, Storage: model.TypeInt64}
	ref := storage.ObjectRef{ObjectID: req.Object, Generation: req.Generation, DescriptorVersion: req.DescriptorVersion, EncodingVersion: 1}
	layout := []storage.ColumnLayout{
		{ID: 1, Type: int8Type},
		{ID: 2, Type: int8Type},
	}
	colMap := []physical.ScanColumn{{Source: 1, Target: 1}, {Source: 2, Target: 2}}
	return Access{
		Target: ref,
		Layout: layout,
		Paths: []AccessPath{{
			Target:    ref,
			Layout:    layout,
			ColumnMap: colMap,
			Algorithm: physical.PrimaryKeyScan,
			Keys:      []storage.KeyColumn{{ColumnID: 1, Type: int8Type}},
			Operators: []model.OperatorID{412},
			Direction: storage.ScanForward,
			Partitions: []PartitionAccess{{
				Router: s.router,
				Child:  s.child,
				Keys:   []storage.KeyColumn{{ColumnID: 2, Type: int8Type}},
			}},
		}},
	}, nil
}

func (s partitionedAccessStub) Negotiate(_ context.Context, req storage.PushdownRequest, _ uint64) (physical.ScanSpec, error) {
	return physical.ScanSpec{CapabilityEpoch: 1, Request: req, Projection: slices.Clone(req.ColumnIDs)}, nil
}

func TestEmptySpanAndOneSidedRangePartitionPruning(t *testing.T) {
	int8Type := model.Type{ID: 20, Modifier: -1, Storage: model.TypeInt64}
	opClass, ok := builtin.LookupDefaultOperatorClass("btree", int8Type.ID)
	if !ok {
		t.Fatal("missing btree int8 opclass")
	}
	keyElem := model.KeyElement{Column: 2, Type: int8Type, OperatorClass: opClass.ID}
	intLayout := model.TypeLayout{Type: int8Type}
	descLimits := model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 1024, MaxDepth: 16}

	makePart := func(id model.ObjectID, oid model.OID, name string, parent model.ObjectID, bound *model.PartitionBound) *model.Descriptor {
		meta := &model.TableMetadata{
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout},
				{ID: 2, Name: "k", State: model.StatePublic, Layout: intLayout},
			},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: int8Type}},
		}
		if parent == 0 {
			meta.PartitionStrategy = 'r'
			meta.PartitionKeys = []model.KeyElement{keyElem}
		} else {
			meta.Parents = []model.ObjectID{parent}
			meta.PartitionBound = bound
			meta.PartitionState = model.PartitionAttached
		}
		d, err := model.NewDescriptor(t.Context(), model.DescriptorSpec{
			ID: id, OID: oid, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: name},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Table:    meta,
		}, descLimits)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}

	lowBound := &model.PartitionBound{
		Strategy:   'r',
		Definition: "FOR VALUES FROM (MINVALUE) TO (100)",
		Lower:      []model.PartitionDatum{{Kind: model.PartitionDatumMin, Layout: intLayout}},
		Upper:      []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: intLayout, Value: model.Int64Val(100)}},
	}
	highBound := &model.PartitionBound{
		Strategy:   'r',
		Definition: "FOR VALUES FROM (100) TO (MAXVALUE)",
		Lower:      []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: intLayout, Value: model.Int64Val(100)}},
		Upper:      []model.PartitionDatum{{Kind: model.PartitionDatumMax, Layout: intLayout}},
	}
	parent := makePart(500, 10500, "p", 0, nil)
	lowPart := makePart(501, 10501, "p_low", parent.ID(), lowBound)
	highPart := makePart(502, 10502, "p_high", parent.ID(), highBound)
	router, err := logicalpartition.NewRouter(t.Context(), logicalpartition.Options{
		Parent:   parent,
		Children: []*model.Descriptor{lowPart, highPart},
		Encoder:  optRangeEncoder{},
		Limits:   logicalpartition.DefaultLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Subtest 1: unsatisfiable k = 1 AND k = 2 must short-circuit empty span before Router.Prune.
	t.Run("unsatisfiable partition predicate prunes to empty spans", func(t *testing.T) {
		f := newFixture(t)
		idSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: lowPart.ID(), Column: 1})
		kSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: lowPart.ID(), Column: 2})
		scan := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: lowPart.ID(), Generation: 1, DescriptorVersion: 1}, Outputs: []model.SlotID{idSlot, kSlot}})
		v1 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(1)})
		v2 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(2)})
		pred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Bool, Scope: f.scope, Layout: f.boolean, BoolOp: ir.And}, Operands: []ir.ScalarID{f.comparison(kSlot, v1, 410), f.comparison(kSlot, v2, 410)}})
		filter := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: pred}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{idSlot, kSlot}})

		opts := testOptions()
		opts.Access = partitionedAccessStub{router: router, child: lowPart.ID()}
		res, err := Optimize(t.Context(), f.build(filter), opts)
		if err != nil {
			t.Fatal(err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[lowPart.ID()]
		if len(scanNode.Scan.Request.Spans) != 0 {
			t.Fatalf("expected empty scan spans for unsatisfiable partition predicate, got %+v", scanNode.Scan.Request.Spans)
		}
	})

	// Subtest 2: one-sided k > 150 must prune lowPart cleanly without ErrInvalidHierarchy.
	t.Run("one-sided RANGE predicate prunes disjoint partition without error", func(t *testing.T) {
		f := newFixture(t)
		idSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: lowPart.ID(), Column: 1})
		kSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: lowPart.ID(), Column: 2})
		scan := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: lowPart.ID(), Generation: 1, DescriptorVersion: 1}, Outputs: []model.SlotID{idSlot, kSlot}})
		v150 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(150)})
		pred := f.comparison(kSlot, v150, 413) // k > 150
		filter := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: pred}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{idSlot, kSlot}})

		opts := testOptions()
		opts.Access = partitionedAccessStub{router: router, child: lowPart.ID()}
		res, err := Optimize(t.Context(), f.build(filter), opts)
		if err != nil {
			t.Fatalf("one-sided RANGE predicate failed planning: %v", err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[lowPart.ID()]
		if len(scanNode.Scan.Request.Spans) != 0 {
			t.Fatalf("expected lowPart [MIN,100) pruned for k > 150, got spans=%+v", scanNode.Scan.Request.Spans)
		}
	})
}

type twoColOrderedAccessStub struct{}

func (twoColOrderedAccessStub) Access(_ context.Context, req AccessRequest) (Access, error) {
	int8Type := model.Type{ID: 20, Storage: model.TypeInt64}
	ref := storage.ObjectRef{ObjectID: req.Object, Generation: req.Generation, DescriptorVersion: req.DescriptorVersion, EncodingVersion: 1}
	layout := []storage.ColumnLayout{{ID: 1, Type: int8Type}, {ID: 2, Type: int8Type}}
	colMap := []physical.ScanColumn{{Source: 1, Target: 1}, {Source: 2, Target: 2}}
	return Access{
		Target: ref,
		Layout: layout,
		Paths: []AccessPath{{
			Target:    ref,
			Layout:    layout,
			ColumnMap: colMap,
			Algorithm: physical.PrimaryKeyScan,
			Keys:      []storage.KeyColumn{{ColumnID: 1, Type: int8Type}, {ColumnID: 2, Type: int8Type}},
			Operators: []model.OperatorID{412, 412},
			Direction: storage.ScanForward,
		}},
	}, nil
}

func (twoColOrderedAccessStub) Negotiate(_ context.Context, req storage.PushdownRequest, _ uint64) (physical.ScanSpec, error) {
	return physical.ScanSpec{
		CapabilityEpoch: 1,
		Request:         req,
		Projection:      slices.Clone(req.ColumnIDs),
		Ordering: []storage.ScanOrdering{
			{KeyOrdinal: 0, Type: req.KeyLayout[0].Type},
			{KeyOrdinal: 1, Type: req.KeyLayout[1].Type},
		},
	}, nil
}

func TestDistinctOnDoesNotEmitInvalidStreamDistinct(t *testing.T) {
	f := newFixture(t)
	aSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 1})
	bSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 2})
	scan := f.rel(ir.RelSpec{
		Rel:     ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 10, Generation: 1, DescriptorVersion: 1},
		Outputs: []model.SlotID{aSlot, bSlot},
	})
	aExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: aSlot}})
	bExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: bSlot}})
	distinct := f.rel(ir.RelSpec{
		Rel:         ir.Rel{Kind: ir.Distinct, Scope: f.scope, DistinctOn: true},
		Inputs:      []ir.RelID{scan},
		Outputs:     []model.SlotID{aSlot, bSlot},
		Expressions: []ir.ScalarID{aExpr},
		Order: []ir.OrderKey{
			{Expr: aExpr, Direction: ir.Ascending, Nulls: ir.NullsLast, Operator: 412},
			{Expr: bExpr, Direction: ir.Descending, Nulls: ir.NullsFirst, Operator: 412},
		},
	})
	opts := testOptions()
	opts.Access = twoColOrderedAccessStub{}
	res, err := Optimize(t.Context(), f.build(distinct), opts)
	if err != nil {
		t.Fatalf("DISTINCT ON with conflicting index order failed planning: %v", err)
	}
	if res.Plan == nil || rootMetadata(t, res.Plan).Algorithm != physical.StreamDistinct {
		t.Fatalf("unexpected plan root for DISTINCT ON")
	}
}

func TestGINRejectsMayErrorRHS(t *testing.T) {
	jsonbType := model.Type{ID: 3802, Modifier: -1, Storage: model.TypeJSONB}
	f := newFixture(t)
	docLayout, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: jsonbType})
	if err != nil {
		t.Fatal(err)
	}
	idSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 1, Column: 1})
	docSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: docLayout, Object: 1, Column: 2, Nullable: true})
	scan := f.rel(ir.RelSpec{
		Rel:     ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 1, Generation: 1, DescriptorVersion: 1},
		Outputs: []model.SlotID{idSlot, docSlot},
	})
	lhs := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: docLayout, Nullable: true, Slot: docSlot}})
	rhsSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990102, Result: docLayout, Effects: ir.Effects{MayError: true}}})
	if err != nil {
		t.Fatal(err)
	}
	rhs := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: docLayout, Function: 990102, Signature: rhsSig, Effects: ir.Effects{MayError: true}}})
	opSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 3246, Result: f.boolean, Strict: true}, Parameters: []ir.LayoutID{docLayout, docLayout}})
	if err != nil {
		t.Fatal(err)
	}
	pred := f.scalar(ir.ScalarSpec{
		Scalar:   ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Nullable: true, Signature: opSig, Operator: 3246, Strict: true, Effects: ir.Effects{MayError: true}},
		Operands: []ir.ScalarID{lhs, rhs},
	})
	filter := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: pred, Effects: ir.Effects{MayError: true}}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{idSlot, docSlot}})

	opts := testOptions()
	opts.Access = ginAccessStub{opClass: "jsonb_ops", colType: jsonbType}
	res, err := Optimize(t.Context(), f.build(filter), opts)
	if err != nil {
		t.Fatal(err)
	}
	for id := physical.NodeID(1); id <= physical.NodeID(res.Plan.NodeCount()); id++ {
		node, err := res.Plan.CloneNode(t.Context(), id, opts.Plan.MaxBytes)
		if err != nil {
			t.Fatal(err)
		}
		if node.Scan.GIN.Enabled {
			t.Fatalf("GIN scan must NOT be selected when RHS query expression has MayError: %+v", node.Scan.GIN)
		}
	}
}

func TestViewMutationStepSubqueryAndCTEJoinPredicateNormalization(t *testing.T) {
	t.Run("reversed join equality inside CTE body is normalized", func(t *testing.T) {
		f := newFixture(t)
		left, leftSlot := f.values(20)
		right, rightSlot := f.values(20)
		leftExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: leftSlot}})
		// Reversed join predicate: rightSlot = leftSlot (LHS in right, RHS in left).
		reversedEq := f.comparison(rightSlot, leftExpr, 410)
		join := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Join, Scope: f.scope, JoinKind: ir.InnerJoin, Predicate: reversedEq},
			Inputs:  []ir.RelID{left, right},
			Outputs: []model.SlotID{leftSlot, rightSlot},
		})
		cte, err := f.b.DeclareCTE(t.Context(), ir.CTESpec{Scope: f.scope, Outputs: []model.SlotID{leftSlot, rightSlot}, Materialization: ir.MaterializeAlways})
		if err != nil {
			t.Fatal(err)
		}
		if err := f.b.BindCTE(t.Context(), cte, join); err != nil {
			t.Fatal(err)
		}
		c1, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout})
		c2, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout})
		consumer := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.CTEConsumer, Scope: f.scope, CTE: cte}, Outputs: []model.SlotID{c1, c2}})

		res, err := Optimize(t.Context(), f.build(consumer), testOptions())
		if err != nil {
			t.Fatal(err)
		}
		planGraph, ok := res.Plan.Graph(1)
		if !ok {
			t.Fatal("missing normalized graph in physical plan")
		}
		planCTE, ok := planGraph.CTE(cte)
		if !ok {
			t.Fatal("missing CTE in normalized graph")
		}
		bodyRel, ok := planGraph.Rel(planCTE.Body)
		if !ok || bodyRel.Kind != ir.Join || bodyRel.Predicate == 0 {
			t.Fatalf("unexpected CTE body relation: %+v", bodyRel)
		}
		lhsID, ok1 := planGraph.Operand(bodyRel.Predicate, 0)
		rhsID, ok2 := planGraph.Operand(bodyRel.Predicate, 1)
		if !ok1 || !ok2 {
			t.Fatalf("missing join predicate operands on CTE body")
		}
		lhs, _ := planGraph.Scalar(lhsID)
		rhs, _ := planGraph.Scalar(rhsID)
		if lhs.Kind != ir.Slot || lhs.Slot != leftSlot || rhs.Kind != ir.Slot || rhs.Slot != rightSlot {
			t.Fatalf("CTE join predicate not normalized to (leftSlot=%d, rightSlot=%d): got (%+v, %+v)", leftSlot, rightSlot, lhs, rhs)
		}
	})

	t.Run("ViewMutationSteps predicate subquery produces valid ScalarSubplan", func(t *testing.T) {
		f := newFixture(t)
		input, inputSlot := f.values(1)
		inputExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: inputSlot}})
		targetSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 1})
		stepSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 1})
		stepExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: stepSlot}})

		subScope, err := f.b.AddScope(t.Context(), f.scope, nil)
		if err != nil {
			t.Fatal(err)
		}
		subSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: subScope, Layout: f.layout})
		subConst := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: subScope, Layout: f.layout}, Value: model.Int64Val(1)})
		subRel := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Values, Scope: subScope, Rows: 1}, Outputs: []model.SlotID{subSlot}, Expressions: []ir.ScalarID{subConst}})
		existsSubq := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Subquery, Scope: f.scope, Layout: f.boolean, SubqueryKind: ir.ExistsSubquery, Relation: subRel}})

		effects := ir.Effects{Volatility: ir.Volatile, MayError: true}
		modify := f.rel(ir.RelSpec{
			Rel: ir.Rel{
				Kind: ir.Modify, Scope: f.scope, Object: 10, LogicalView: 20,
				DescriptorVersion: 1, Generation: 1, EncodingVersion: 1,
				ModifyKind: ir.Insert, ModifyTarget: ir.AutomaticViewModifyTarget, Effects: effects,
			},
			Inputs:      []ir.RelID{input},
			Assignments: []ir.Binding{{Slot: targetSlot, Expr: inputExpr}},
			ViewMutationSteps: []ir.ViewMutationStepSpec{{
				ViewMutationStep: ir.ViewMutationStep{View: 20, Predicate: existsSubq, Check: true},
				Inputs:           []model.SlotID{stepSlot},
				Projections:      []ir.ScalarID{stepExpr},
				OutputColumns:    []model.ColumnID{1},
			}},
		})
		res, err := Optimize(t.Context(), f.build(modify), testOptions())
		if err != nil {
			t.Fatalf("Optimize with ViewMutationSteps subquery failed: %v", err)
		}
		root, err := res.Plan.CloneNode(t.Context(), res.Plan.Root(), testOptions().Plan.MaxBytes)
		if err != nil {
			t.Fatal(err)
		}
		if len(root.ScalarSubplans) != 1 {
			t.Fatalf("expected 1 ScalarSubplan on Modify for ViewMutationSteps predicate, got %d", len(root.ScalarSubplans))
		}
	})
}

func TestNearExhaustedWorkBudgetReturnsOptErrLimit(t *testing.T) {
	f := newFixture(t)
	scan, slot := f.source(10)
	c := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(7)})
	pred := f.comparison(slot, c, 410)
	filter := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: pred}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{slot}})
	graph := f.build(filter)

	opts := testOptions()
	opts.MaxWork = 10
	o := &optimizer{
		ctx:            t.Context(),
		graph:          graph,
		options:        opts,
		work:           8, // MaxWork - work = 2 -> (MaxWork - work)/4 == 0
		predicates:     make([]ir.ScalarID, graph.RelCount()+1),
		predicateSlots: make([][]model.SlotID, graph.RelCount()+1),
	}
	o.predicates[scan] = pred
	o.predicateSlots[scan] = []model.SlotID{slot}

	int8Type := model.Type{ID: 20, Storage: model.TypeInt64}
	outputs := []physical.Slot{{Graph: 1, ID: slot, Layout: f.layout}}
	cols := []storage.KeyColumn{{ColumnID: 1, Type: int8Type}}
	colMap := []physical.ScanColumn{{Source: 1, Target: 1}}
	_, _ = o.predicateSpans(scan, 10, outputs, []model.SlotID{slot}, cols, nil, colMap, nil)
	if !errors.Is(o.err, ErrLimit) {
		t.Fatalf("near-exhausted work budget error = %v, want opt.ErrLimit", o.err)
	}
}

func TestSecurityBarrierSeedsOwnImmutablePredicateOnly(t *testing.T) {
	t.Run("barrier own Immutable && !MayError predicate narrows scan spans", func(t *testing.T) {
		f := newFixture(t)
		scan, slot := f.source(10)
		c := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(42)})
		pred := f.comparison(slot, c, 410)
		barrier := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: pred, SecurityBarrier: true},
			Inputs:  []ir.RelID{scan},
			Outputs: []model.SlotID{slot},
		})
		opts := testOptions()
		opts.Access = accessStub{paths: []physical.Algorithm{physical.PrimaryKeyScan}}
		res, err := Optimize(t.Context(), f.build(barrier), opts)
		if err != nil {
			t.Fatal(err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10]
		if len(scanNode.Scan.Request.Spans) != 1 || scanNode.Scan.Request.Spans[0].Lower.Unbounded || scanNode.Scan.Request.Spans[0].Lower.Values[0].IntVal != 42 {
			t.Fatalf("expected barrier own Immutable && !MayError predicate to narrow scan to 42, got %+v", scanNode.Scan.Request.Spans)
		}
	})

	t.Run("outer predicate above security barrier remains blocked", func(t *testing.T) {
		f := newFixture(t)
		scan, slot := f.source(10)
		// Barrier predicate is Stable (cannot be pushed into scan), outer predicate is Immutable col = 99.
		stableSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990103, Result: f.boolean, Effects: ir.Effects{Volatility: ir.Stable}}, Parameters: []ir.LayoutID{f.layout}})
		if err != nil {
			t.Fatal(err)
		}
		slotExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: slot}})
		barrierPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990103, Signature: stableSig, Effects: ir.Effects{Volatility: ir.Stable}}, Operands: []ir.ScalarID{slotExpr}})
		barrier := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: ir.Effects{Volatility: ir.Stable}},
			Inputs:  []ir.RelID{scan},
			Outputs: []model.SlotID{slot},
		})
		c99 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(99)})
		outerPred := f.comparison(slot, c99, 410)
		outer := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: outerPred, Effects: ir.Effects{Volatility: ir.Stable}},
			Inputs:  []ir.RelID{barrier},
			Outputs: []model.SlotID{slot},
		})
		opts := testOptions()
		opts.Access = accessStub{paths: []physical.Algorithm{physical.PrimaryKeyScan}}
		res, err := Optimize(t.Context(), f.build(outer), opts)
		if err != nil {
			t.Fatal(err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10]
		if len(scanNode.Scan.Request.Spans) != 1 || !scanNode.Scan.Request.Spans[0].Lower.Unbounded || !scanNode.Scan.Request.Spans[0].Upper.Unbounded {
			t.Fatalf("outer predicate crossed SecurityBarrier into scan: %+v", scanNode.Scan.Request.Spans)
		}
	})
}
