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
	"github.com/gosuda/supersql-alpha/internal/query/opt/span"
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

	t.Run("certified leakproof outer predicate narrows scan while keeping barrier intact", func(t *testing.T) {
		f := newFixture(t)
		scan, slot := f.source(10)
		// Barrier predicate is Stable (cannot be pushed into scan), outer predicate is certified leakproof col = 99.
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
		if len(scanNode.Scan.Request.Spans) != 1 || scanNode.Scan.Request.Spans[0].Lower.Unbounded || scanNode.Scan.Request.Spans[0].Lower.Values[0].IntVal != 99 || scanNode.Scan.Request.Spans[0].Upper.Unbounded || scanNode.Scan.Request.Spans[0].Upper.Values[0].IntVal != 99 {
			t.Fatalf("certified leakproof outer predicate did not narrow scan to [99, 99]: %+v", scanNode.Scan.Request.Spans)
		}
		// SecurityBarrier Filter must remain strictly present in the physical plan.
		foundBarrierFilter := false
		for id := physical.NodeID(1); id <= physical.NodeID(res.Plan.NodeCount()); id++ {
			node, err := res.Plan.CloneNode(t.Context(), id, opts.Plan.MaxBytes)
			if err != nil {
				t.Fatal(err)
			}
			if node.Logical.Rel == barrier && node.Algorithm == physical.Filter {
				foundBarrierFilter = true
			}
		}
		if !foundBarrierFilter {
			t.Fatal("SecurityBarrier Filter disappeared from physical plan")
		}
	})
}

type typedPKAccessStub struct {
	columns []storage.ColumnLayout
	keyCol  model.ColumnID
	keyOp   model.OperatorID
}

func (s typedPKAccessStub) Access(_ context.Context, req AccessRequest) (Access, error) {
	ref := storage.ObjectRef{ObjectID: req.Object, Generation: req.Generation, DescriptorVersion: req.DescriptorVersion, EncodingVersion: 1}
	colMap := make([]physical.ScanColumn, len(s.columns))
	var keyType model.Type
	for i, c := range s.columns {
		colMap[i] = physical.ScanColumn{Source: c.ID, Target: c.ID}
		if c.ID == s.keyCol {
			keyType = c.Type
		}
	}
	return Access{
		Target: ref,
		Layout: slices.Clone(s.columns),
		Paths: []AccessPath{{
			Target:    ref,
			Layout:    slices.Clone(s.columns),
			ColumnMap: colMap,
			Algorithm: physical.PrimaryKeyScan,
			Keys:      []storage.KeyColumn{{ColumnID: s.keyCol, Type: keyType}},
			Operators: []model.OperatorID{s.keyOp},
			Direction: storage.ScanForward,
		}},
	}, nil
}

func (s typedPKAccessStub) Negotiate(_ context.Context, req storage.PushdownRequest, _ uint64) (physical.ScanSpec, error) {
	return physical.ScanSpec{CapabilityEpoch: 1, Request: req, Projection: slices.Clone(req.ColumnIDs)}, nil
}

func TestLeakproofSecurityBarrierPushdown(t *testing.T) {
	hasBarrierFilter := func(t *testing.T, plan *physical.Plan, barrierRel ir.RelID, maxBytes uint64) bool {
		t.Helper()
		for id := physical.NodeID(1); id <= physical.NodeID(plan.NodeCount()); id++ {
			node, err := plan.CloneNode(t.Context(), id, maxBytes)
			if err != nil {
				t.Fatal(err)
			}
			if node.Logical.Rel == barrierRel && node.Algorithm == physical.Filter {
				return true
			}
		}
		return false
	}

	assertUnboundedBlocked := func(t *testing.T, scanNode physical.NodeSpec, label string) {
		t.Helper()
		if len(scanNode.Scan.Request.Spans) != 1 || !scanNode.Scan.Request.Spans[0].Lower.Unbounded || !scanNode.Scan.Request.Spans[0].Upper.Unbounded {
			t.Fatalf("%s: non-leakproof predicate illegally narrowed scan spans: %+v", label, scanNode.Scan.Request.Spans)
		}
		if scanNode.Scan.Request.Predicate.NodeCount() != 0 {
			t.Fatalf("%s: non-leakproof predicate illegally pushed storage predicate: %+v", label, scanNode.Scan.Request.Predicate)
		}
	}

	t.Run("positive: id range and parameter push through Stable+MayError RLS barrier", func(t *testing.T) {
		f := newFixture(t)
		scan, idSlot := f.source(10)
		// Barrier predicate mimics tenant = current_setting('app.tenant') (Stable + MayError).
		barrierEffects := ir.Effects{Volatility: ir.Stable, MayError: true}
		barrierSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{
			Signature:  ir.Signature{Function: 990201, Result: f.boolean, Effects: barrierEffects},
			Parameters: []ir.LayoutID{f.layout},
		})
		if err != nil {
			t.Fatal(err)
		}
		idExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: idSlot}})
		barrierPred := f.scalar(ir.ScalarSpec{
			Scalar:   ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990201, Signature: barrierSig, Effects: barrierEffects},
			Operands: []ir.ScalarID{idExpr},
		})
		barrier := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects},
			Inputs:  []ir.RelID{scan},
			Outputs: []model.SlotID{idSlot},
		})
		c10 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(10)})
		c20 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(20)})
		ge := f.comparison(idSlot, c10, 415) // id >= 10
		le := f.comparison(idSlot, c20, 414) // id <= 20
		rangePred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Bool, Scope: f.scope, Layout: f.boolean, BoolOp: ir.And}, Operands: []ir.ScalarID{ge, le}})
		outer := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: rangePred, Effects: barrierEffects},
			Inputs:  []ir.RelID{barrier},
			Outputs: []model.SlotID{idSlot},
		})
		opts := testOptions()
		opts.Access = accessStub{paths: []physical.Algorithm{physical.PrimaryKeyScan}}
		res, err := Optimize(t.Context(), f.build(outer), opts)
		if err != nil {
			t.Fatal(err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10]
		if len(scanNode.Scan.Request.Spans) != 1 ||
			scanNode.Scan.Request.Spans[0].Lower.Unbounded || scanNode.Scan.Request.Spans[0].Lower.Values[0].IntVal != 10 ||
			scanNode.Scan.Request.Spans[0].Upper.Unbounded || scanNode.Scan.Request.Spans[0].Upper.Values[0].IntVal != 20 {
			t.Fatalf("expected [10, 20] scan span across RLS barrier, got %+v", scanNode.Scan.Request.Spans)
		}
		if !hasBarrierFilter(t, res.Plan, barrier, opts.Plan.MaxBytes) {
			t.Fatal("SecurityBarrier Filter must remain intact in plan")
		}
	})

	t.Run("positive: bound parameter tenant_id = $1 pushes through SecurityBarrier", func(t *testing.T) {
		f := newFixture(t)
		textC := model.Type{ID: 25, Modifier: -1, Collation: 950, Storage: model.TypeString}
		textLayout, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: textC})
		if err != nil {
			t.Fatal(err)
		}
		tenantSlot, err := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: textLayout, Object: 10, Column: 1})
		if err != nil {
			t.Fatal(err)
		}
		scan := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 10, Generation: 1, DescriptorVersion: 1},
			Outputs: []model.SlotID{tenantSlot},
		})
		barrierEffects := ir.Effects{Volatility: ir.Stable, MayError: true}
		barrierSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{
			Signature:  ir.Signature{Function: 990202, Result: f.boolean, Effects: barrierEffects},
			Parameters: []ir.LayoutID{textLayout},
		})
		if err != nil {
			t.Fatal(err)
		}
		tenantExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: textLayout, Slot: tenantSlot}})
		barrierPred := f.scalar(ir.ScalarSpec{
			Scalar:   ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990202, Signature: barrierSig, Effects: barrierEffects},
			Operands: []ir.ScalarID{tenantExpr},
		})
		barrier := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects},
			Inputs:  []ir.RelID{scan},
			Outputs: []model.SlotID{tenantSlot},
		})
		param := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Param, Scope: f.scope, Layout: textLayout, Parameter: 1}})
		eqSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{
			Signature:  ir.Signature{Operator: 98, Result: f.boolean, Strict: true, InputCollation: 950},
			Parameters: []ir.LayoutID{textLayout, textLayout},
		})
		if err != nil {
			t.Fatal(err)
		}
		outerPred := f.scalar(ir.ScalarSpec{
			Scalar:   ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: eqSig, Operator: 98, Strict: true},
			Operands: []ir.ScalarID{tenantExpr, param},
		})
		outer := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: outerPred, Effects: barrierEffects},
			Inputs:  []ir.RelID{barrier},
			Outputs: []model.SlotID{tenantSlot},
		})
		opts := testOptions()
		opts.DefaultCollation = 950
		opts.Access = typedPKAccessStub{
			columns: []storage.ColumnLayout{{ID: 1, Type: textC}},
			keyCol:  1,
			keyOp:   664,
		}
		opts.Parameters = []span.Parameter{{Number: 1, Layout: model.TypeLayout{Type: textC}, Value: model.StringVal("acme")}}
		res, err := Optimize(t.Context(), f.build(outer), opts)
		if err != nil {
			t.Fatal(err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10]
		if len(scanNode.Scan.Request.Spans) != 1 || scanNode.Scan.Request.Spans[0].Lower.Unbounded || scanNode.Scan.Request.Spans[0].Lower.Values[0].StrVal != "acme" {
			t.Fatalf("expected tenant_id = $1 to narrow scan to 'acme', got %+v", scanNode.Scan.Request.Spans)
		}
		if !hasBarrierFilter(t, res.Plan, barrier, opts.Plan.MaxBytes) {
			t.Fatal("SecurityBarrier Filter must remain intact in plan")
		}
	})

	t.Run("positive: immutable RLS barrier predicate AND outer leakproof PK predicate combine", func(t *testing.T) {
		f := newFixture(t)
		int8Type := model.Type{ID: 20, Storage: model.TypeInt64}
		idSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 1})
		tenantSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 2})
		scan := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 10, Generation: 1, DescriptorVersion: 1},
			Outputs: []model.SlotID{idSlot, tenantSlot},
		})
		// Immutable RLS policy on non-PK column tenant = 7.
		c7 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(7)})
		barrierPred := f.comparison(tenantSlot, c7, 410)
		barrier := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true},
			Inputs:  []ir.RelID{scan},
			Outputs: []model.SlotID{idSlot, tenantSlot},
		})
		// Outer user WHERE id = 42 on PK column 1 must still narrow the PK scan even though barrier already seeded tenant = 7.
		c42 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(42)})
		outerPred := f.comparison(idSlot, c42, 410)
		outer := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: outerPred},
			Inputs:  []ir.RelID{barrier},
			Outputs: []model.SlotID{idSlot, tenantSlot},
		})
		opts := testOptions()
		opts.Access = typedPKAccessStub{
			columns: []storage.ColumnLayout{{ID: 1, Type: int8Type}, {ID: 2, Type: int8Type}},
			keyCol:  1,
			keyOp:   412,
		}
		res, err := Optimize(t.Context(), f.build(outer), opts)
		if err != nil {
			t.Fatal(err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10]
		if len(scanNode.Scan.Request.Spans) != 1 || scanNode.Scan.Request.Spans[0].Lower.Unbounded || scanNode.Scan.Request.Spans[0].Lower.Values[0].IntVal != 42 {
			t.Fatalf("outer leakproof id = 42 did not combine with immutable RLS barrier predicate: %+v", scanNode.Scan.Request.Spans)
		}
		if !hasBarrierFilter(t, res.Plan, barrier, opts.Plan.MaxBytes) {
			t.Fatal("SecurityBarrier Filter must remain intact in plan")
		}
	})

	t.Run("positive: partition pruning crosses SecurityBarrier for leakproof predicate", func(t *testing.T) {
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
		parent := makePart(600, 10600, "p_rls", 0, nil)
		lowPart := makePart(601, 10601, "p_rls_low", parent.ID(), &model.PartitionBound{
			Strategy: 'r', Definition: "FOR VALUES FROM (MINVALUE) TO (100)",
			Lower: []model.PartitionDatum{{Kind: model.PartitionDatumMin, Layout: intLayout}},
			Upper: []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: intLayout, Value: model.Int64Val(100)}},
		})
		highPart := makePart(602, 10602, "p_rls_high", parent.ID(), &model.PartitionBound{
			Strategy: 'r', Definition: "FOR VALUES FROM (100) TO (MAXVALUE)",
			Lower: []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: intLayout, Value: model.Int64Val(100)}},
			Upper: []model.PartitionDatum{{Kind: model.PartitionDatumMax, Layout: intLayout}},
		})
		router, err := logicalpartition.NewRouter(t.Context(), logicalpartition.Options{
			Parent: parent, Children: []*model.Descriptor{lowPart, highPart}, Encoder: optRangeEncoder{}, Limits: logicalpartition.DefaultLimits(),
		})
		if err != nil {
			t.Fatal(err)
		}
		f := newFixture(t)
		idSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: lowPart.ID(), Column: 1})
		kSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: lowPart.ID(), Column: 2})
		scan := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: lowPart.ID(), Generation: 1, DescriptorVersion: 1},
			Outputs: []model.SlotID{idSlot, kSlot},
		})
		barrierEffects := ir.Effects{Volatility: ir.Stable, MayError: true}
		barrierSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{
			Signature:  ir.Signature{Function: 990203, Result: f.boolean, Effects: barrierEffects},
			Parameters: []ir.LayoutID{f.layout},
		})
		if err != nil {
			t.Fatal(err)
		}
		idExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: idSlot}})
		barrierPred := f.scalar(ir.ScalarSpec{
			Scalar:   ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990203, Signature: barrierSig, Effects: barrierEffects},
			Operands: []ir.ScalarID{idExpr},
		})
		barrier := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects},
			Inputs:  []ir.RelID{scan},
			Outputs: []model.SlotID{idSlot, kSlot},
		})
		v150 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(150)})
		outerPred := f.comparison(kSlot, v150, 413) // k > 150
		outer := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: outerPred, Effects: barrierEffects},
			Inputs:  []ir.RelID{barrier},
			Outputs: []model.SlotID{idSlot, kSlot},
		})
		opts := testOptions()
		opts.Access = partitionedAccessStub{router: router, child: lowPart.ID()}
		res, err := Optimize(t.Context(), f.build(outer), opts)
		if err != nil {
			t.Fatal(err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[lowPart.ID()]
		if len(scanNode.Scan.Request.Spans) != 0 {
			t.Fatalf("expected lowPart [MIN, 100) pruned across SecurityBarrier for k > 150, got %+v", scanNode.Scan.Request.Spans)
		}
		if !hasBarrierFilter(t, res.Plan, barrier, opts.Plan.MaxBytes) {
			t.Fatal("SecurityBarrier Filter must remain intact in plan")
		}
	})

	t.Run("positive+negative: mixed AND pushes ONLY leakproof conjunct and blocks division side-channel", func(t *testing.T) {
		f := newFixture(t)
		int8Type := model.Type{ID: 20, Storage: model.TypeInt64}
		idSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 1})
		secretSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 2})
		scan := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 10, Generation: 1, DescriptorVersion: 1},
			Outputs: []model.SlotID{idSlot, secretSlot},
		})
		barrierEffects := ir.Effects{Volatility: ir.Stable}
		barrierSig, err := f.b.AddSignature(t.Context(), ir.SignatureSpec{
			Signature:  ir.Signature{Function: 990204, Result: f.boolean, Effects: barrierEffects},
			Parameters: []ir.LayoutID{f.layout},
		})
		if err != nil {
			t.Fatal(err)
		}
		idExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: idSlot}})
		barrierPred := f.scalar(ir.ScalarSpec{
			Scalar:   ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990204, Signature: barrierSig, Effects: barrierEffects},
			Operands: []ir.ScalarID{idExpr},
		})
		barrier := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects},
			Inputs:  []ir.RelID{scan},
			Outputs: []model.SlotID{idSlot, secretSlot},
		})
		c42 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(42)})
		c1 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(1)})
		secretExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: secretSlot}})
		mayErr := ir.Effects{MayError: true}
		subSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 685, Result: f.layout, Strict: true, Effects: mayErr}, Parameters: []ir.LayoutID{f.layout, f.layout}})
		divSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 687, Result: f.layout, Strict: true, Effects: mayErr}, Parameters: []ir.LayoutID{f.layout, f.layout}})
		eqSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 410, Result: f.boolean, Strict: true}, Parameters: []ir.LayoutID{f.layout, f.layout}})
		diff := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.layout, Signature: subSig, Operator: 685, Strict: true, Effects: mayErr}, Operands: []ir.ScalarID{secretExpr, c42}})
		quot := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.layout, Signature: divSig, Operator: 687, Strict: true, Effects: mayErr}, Operands: []ir.ScalarID{c1, diff}})
		divPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: eqSig, Operator: 410, Strict: true, Effects: mayErr}, Operands: []ir.ScalarID{quot, c1}})
		idPred := f.comparison(idSlot, c42, 410)
		mixedPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Bool, Scope: f.scope, Layout: f.boolean, BoolOp: ir.And, Effects: mayErr}, Operands: []ir.ScalarID{idPred, divPred}})
		outer := f.rel(ir.RelSpec{
			Rel:     ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: mixedPred, Effects: barrierEffects.Union(mayErr)},
			Inputs:  []ir.RelID{barrier},
			Outputs: []model.SlotID{idSlot, secretSlot},
		})
		opts := testOptions()
		opts.Access = typedPKAccessStub{
			columns: []storage.ColumnLayout{{ID: 1, Type: int8Type}, {ID: 2, Type: int8Type}},
			keyCol:  1,
			keyOp:   412,
		}
		res, err := Optimize(t.Context(), f.build(outer), opts)
		if err != nil {
			t.Fatal(err)
		}
		scanNode := findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10]
		if len(scanNode.Scan.Request.Spans) != 1 || scanNode.Scan.Request.Spans[0].Lower.Unbounded || scanNode.Scan.Request.Spans[0].Lower.Values[0].IntVal != 42 {
			t.Fatalf("expected leakproof id = 42 conjunct to narrow scan to 42, got %+v", scanNode.Scan.Request.Spans)
		}
		// Storage predicate must contain ONLY col 1 (id = 42), never col 2 (secret).
		for i := range scanNode.Scan.Request.Predicate.NodeCount() {
			pn := scanNode.Scan.Request.Predicate.Node(uint32(i))
			if pn.Kind == storage.PredicateColumn && pn.ColumnID == 2 {
				t.Fatalf("unsafe division predicate on secret column crossed SecurityBarrier into storage predicate: %+v", scanNode.Scan.Request.Predicate)
			}
		}
		if !hasBarrierFilter(t, res.Plan, barrier, opts.Plan.MaxBytes) {
			t.Fatal("SecurityBarrier Filter must remain intact in plan")
		}
	})

	t.Run("negative: division 1/(secret-42)=1 blocked at SecurityBarrier", func(t *testing.T) {
		f := newFixture(t)
		scan, secretSlot := f.source(10)
		barrierEffects := ir.Effects{Volatility: ir.Stable}
		barrierSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990205, Result: f.boolean, Effects: barrierEffects}, Parameters: []ir.LayoutID{f.layout}})
		secretExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: secretSlot}})
		barrierPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990205, Signature: barrierSig, Effects: barrierEffects}, Operands: []ir.ScalarID{secretExpr}})
		barrier := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{secretSlot}})

		c42 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(42)})
		c1 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(1)})
		mayErr := ir.Effects{MayError: true}
		subSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 685, Result: f.layout, Strict: true, Effects: mayErr}, Parameters: []ir.LayoutID{f.layout, f.layout}})
		divSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 687, Result: f.layout, Strict: true, Effects: mayErr}, Parameters: []ir.LayoutID{f.layout, f.layout}})
		eqSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 410, Result: f.boolean, Strict: true}, Parameters: []ir.LayoutID{f.layout, f.layout}})
		diff := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.layout, Signature: subSig, Operator: 685, Strict: true, Effects: mayErr}, Operands: []ir.ScalarID{secretExpr, c42}})
		quot := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.layout, Signature: divSig, Operator: 687, Strict: true, Effects: mayErr}, Operands: []ir.ScalarID{c1, diff}})
		outerPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: eqSig, Operator: 410, Strict: true, Effects: mayErr}, Operands: []ir.ScalarID{quot, c1}})
		outer := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: outerPred, Effects: barrierEffects.Union(mayErr)}, Inputs: []ir.RelID{barrier}, Outputs: []model.SlotID{secretSlot}})

		opts := testOptions()
		opts.Access = accessStub{paths: []physical.Algorithm{physical.PrimaryKeyScan}}
		res, err := Optimize(t.Context(), f.build(outer), opts)
		if err != nil {
			t.Fatal(err)
		}
		assertUnboundedBlocked(t, findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10], "division 1/(secret-42)=1")
	})

	t.Run("negative: cast (secret::int4)=1 blocked at SecurityBarrier", func(t *testing.T) {
		f := newFixture(t)
		int4Layout, _ := f.b.AddLayout(t.Context(), model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}})
		scan, secretSlot := f.source(10)
		barrierEffects := ir.Effects{Volatility: ir.Stable}
		barrierSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990206, Result: f.boolean, Effects: barrierEffects}, Parameters: []ir.LayoutID{f.layout}})
		secretExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: secretSlot}})
		barrierPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990206, Signature: barrierSig, Effects: barrierEffects}, Operands: []ir.ScalarID{secretExpr}})
		barrier := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{secretSlot}})

		// Even if Cast had Effects={} (zero MayError), isLeakproofScalar MUST reject ir.Cast unconditionally.
		castSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 480, Result: int4Layout, Strict: true}, Parameters: []ir.LayoutID{f.layout}})
		castExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Cast, Scope: f.scope, Layout: int4Layout, Signature: castSig, Function: 480, Strict: true, CastContext: ir.ExplicitCast}, Operands: []ir.ScalarID{secretExpr}})
		c1 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: int4Layout}, Value: model.Int64Val(1)})
		eqSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 96, Result: f.boolean, Strict: true}, Parameters: []ir.LayoutID{int4Layout, int4Layout}})
		outerPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: eqSig, Operator: 96, Strict: true}, Operands: []ir.ScalarID{castExpr, c1}})
		outer := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: outerPred, Effects: barrierEffects}, Inputs: []ir.RelID{barrier}, Outputs: []model.SlotID{secretSlot}})

		graph := f.build(outer)
		if isLeakproofScalar(graph, outerPred) {
			t.Fatal("ir.Cast predicate must NEVER be classified leakproof")
		}
		opts := testOptions()
		opts.Access = accessStub{paths: []physical.Algorithm{physical.PrimaryKeyScan}}
		res, err := Optimize(t.Context(), graph, opts)
		if err != nil {
			t.Fatal(err)
		}
		assertUnboundedBlocked(t, findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10], "cast (secret::int4)=1")
	})

	t.Run("negative: user_fn(secret)=1 blocked even when marked Immutable && !MayError", func(t *testing.T) {
		f := newFixture(t)
		scan, secretSlot := f.source(10)
		barrierEffects := ir.Effects{Volatility: ir.Stable}
		barrierSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990207, Result: f.boolean, Effects: barrierEffects}, Parameters: []ir.LayoutID{f.layout}})
		secretExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: secretSlot}})
		barrierPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990207, Signature: barrierSig, Effects: barrierEffects}, Operands: []ir.ScalarID{secretExpr}})
		barrier := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{secretSlot}})

		userSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990999, Result: f.layout, Strict: true}, Parameters: []ir.LayoutID{f.layout}})
		userCall := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.layout, Signature: userSig, Function: 990999, Strict: true}, Operands: []ir.ScalarID{secretExpr}})
		c1 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(1)})
		eqSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 410, Result: f.boolean, Strict: true}, Parameters: []ir.LayoutID{f.layout, f.layout}})
		outerPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: eqSig, Operator: 410, Strict: true}, Operands: []ir.ScalarID{userCall, c1}})
		outer := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: outerPred, Effects: barrierEffects}, Inputs: []ir.RelID{barrier}, Outputs: []model.SlotID{secretSlot}})

		graph := f.build(outer)
		if isLeakproofScalar(graph, outerPred) {
			t.Fatal("user-defined function call must NEVER be classified leakproof")
		}
		opts := testOptions()
		opts.Access = accessStub{paths: []physical.Algorithm{physical.PrimaryKeyScan}}
		res, err := Optimize(t.Context(), graph, opts)
		if err != nil {
			t.Fatal(err)
		}
		assertUnboundedBlocked(t, findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10], "user_fn(secret)=1")
	})

	t.Run("negative: regex (~), LIKE, non-binary ICU collation, and numeric comparisons blocked at SecurityBarrier", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			colType   model.Type
			keyOp     model.OperatorID
			op        model.OperatorID
			collation model.CollationID
			rhsVal    model.Value
		}{
			{"regex ~", model.Type{ID: 25, Modifier: -1, Collation: 950, Storage: model.TypeString}, 664, 641, 950, model.StringVal("^a")},
			{"LIKE ~~", model.Type{ID: 25, Modifier: -1, Collation: 950, Storage: model.TypeString}, 664, 1209, 950, model.StringVal("a%")},
			{"ICU non-binary text =", model.Type{ID: 25, Modifier: -1, Collation: builtin.CollationEnUSICU, Storage: model.TypeString}, 664, 98, builtin.CollationEnUSICU, model.StringVal("a")},
			{"numeric =", model.Type{ID: 1700, Modifier: -1, Storage: model.TypeNumeric}, 1754, 1752, 0, model.Value{Type: model.TypeNumeric, StrVal: "42"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := newFixture(t)
				colLayout, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: tc.colType})
				if err != nil {
					t.Fatal(err)
				}
				colSlot, err := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: colLayout, Object: 10, Column: 1})
				if err != nil {
					t.Fatal(err)
				}
				scan := f.rel(ir.RelSpec{
					Rel:     ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 10, Generation: 1, DescriptorVersion: 1},
					Outputs: []model.SlotID{colSlot},
				})
				barrierEffects := ir.Effects{Volatility: ir.Stable}
				barrierSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990208, Result: f.boolean, Effects: barrierEffects}, Parameters: []ir.LayoutID{colLayout}})
				colExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: colLayout, Slot: colSlot}})
				barrierPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990208, Signature: barrierSig, Effects: barrierEffects}, Operands: []ir.ScalarID{colExpr}})
				barrier := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{colSlot}})

				rhs := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: colLayout}, Value: tc.rhsVal})
				opSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{
					Signature:  ir.Signature{Operator: tc.op, Result: f.boolean, Strict: true, InputCollation: tc.collation},
					Parameters: []ir.LayoutID{colLayout, colLayout},
				})
				outerPred := f.scalar(ir.ScalarSpec{
					Scalar:   ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: opSig, Operator: tc.op, Strict: true},
					Operands: []ir.ScalarID{colExpr, rhs},
				})
				outer := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: outerPred, Effects: barrierEffects}, Inputs: []ir.RelID{barrier}, Outputs: []model.SlotID{colSlot}})

				graph := f.build(outer)
				if isLeakproofScalarWithCollation(graph, outerPred, 950, defaultLeakproofMaxDepth) {
					t.Fatalf("%s must NOT be classified leakproof", tc.name)
				}
				opts := testOptions()
				opts.DefaultCollation = 950
				opts.Access = typedPKAccessStub{
					columns: []storage.ColumnLayout{{ID: 1, Type: tc.colType}},
					keyCol:  1,
					keyOp:   tc.keyOp,
				}
				res, err := Optimize(t.Context(), graph, opts)
				if err != nil {
					t.Fatal(err)
				}
				assertUnboundedBlocked(t, findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10], tc.name)
			})
		}
	})

	t.Run("negative: OR with unsafe branch and GIN jsonb @> and Volatile barrier all stay blocked", func(t *testing.T) {
		// 1. OR(id = 42, user_fn(id) = 1) must be completely blocked.
		f := newFixture(t)
		scan, slot := f.source(10)
		barrierEffects := ir.Effects{Volatility: ir.Stable}
		barrierSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990209, Result: f.boolean, Effects: barrierEffects}, Parameters: []ir.LayoutID{f.layout}})
		slotExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: slot}})
		barrierPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Function: 990209, Signature: barrierSig, Effects: barrierEffects}, Operands: []ir.ScalarID{slotExpr}})
		barrier := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: barrierPred, SecurityBarrier: true, Effects: barrierEffects}, Inputs: []ir.RelID{scan}, Outputs: []model.SlotID{slot}})

		c42 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(42)})
		safeBranch := f.comparison(slot, c42, 410)
		userSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990998, Result: f.boolean, Strict: true}, Parameters: []ir.LayoutID{f.layout}})
		unsafeBranch := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: userSig, Function: 990998, Strict: true}, Operands: []ir.ScalarID{slotExpr}})
		orPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Bool, Scope: f.scope, Layout: f.boolean, BoolOp: ir.Or}, Operands: []ir.ScalarID{safeBranch, unsafeBranch}})
		outer := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: orPred, Effects: barrierEffects}, Inputs: []ir.RelID{barrier}, Outputs: []model.SlotID{slot}})
		opts := testOptions()
		opts.Access = accessStub{paths: []physical.Algorithm{physical.PrimaryKeyScan}}
		res, err := Optimize(t.Context(), f.build(outer), opts)
		if err != nil {
			t.Fatal(err)
		}
		assertUnboundedBlocked(t, findPlanScans(t, res.Plan, opts.Plan.MaxBytes)[10], "OR with unsafe branch")

		// 2. Volatile SecurityBarrier must block even leakproof outer id = 42.
		fv := newFixture(t)
		vScan, vSlot := fv.source(10)
		volEffects := ir.Effects{Volatility: ir.Volatile}
		volSig, _ := fv.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990210, Result: fv.boolean, Effects: volEffects}, Parameters: []ir.LayoutID{fv.layout}})
		vSlotExpr := fv.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: fv.scope, Layout: fv.layout, Slot: vSlot}})
		vBarrierPred := fv.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: fv.scope, Layout: fv.boolean, Function: 990210, Signature: volSig, Effects: volEffects}, Operands: []ir.ScalarID{vSlotExpr}})
		vBarrier := fv.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: fv.scope, Predicate: vBarrierPred, SecurityBarrier: true, Effects: volEffects}, Inputs: []ir.RelID{vScan}, Outputs: []model.SlotID{vSlot}})
		vC42 := fv.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: fv.scope, Layout: fv.layout}, Value: model.Int64Val(42)})
		vOuterPred := fv.comparison(vSlot, vC42, 410)
		vOuter := fv.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: fv.scope, Predicate: vOuterPred, Effects: volEffects}, Inputs: []ir.RelID{vBarrier}, Outputs: []model.SlotID{vSlot}})
		vRes, err := Optimize(t.Context(), fv.build(vOuter), opts)
		if err != nil {
			t.Fatal(err)
		}
		assertUnboundedBlocked(t, findPlanScans(t, vRes.Plan, opts.Plan.MaxBytes)[10], "Volatile SecurityBarrier")

		// 2b. SecurityBarrier Project (security_barrier view / predicateJoin barrier) stays strictly blocked.
		fp := newFixture(t)
		pScan, pSlot := fp.source(10)
		pOutSlot, err := fp.b.AddSlot(t.Context(), ir.SlotInfo{Scope: fp.scope, Layout: fp.layout})
		if err != nil {
			t.Fatal(err)
		}
		pSlotExpr := fp.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: fp.scope, Layout: fp.layout, Slot: pSlot}})
		pProj := fp.rel(ir.RelSpec{
			Rel:      ir.Rel{Kind: ir.Project, Scope: fp.scope, SecurityBarrier: true},
			Inputs:   []ir.RelID{pScan},
			Outputs:  []model.SlotID{pOutSlot},
			Bindings: []ir.Binding{{Slot: pOutSlot, Expr: pSlotExpr}},
		})
		pC42 := fp.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: fp.scope, Layout: fp.layout}, Value: model.Int64Val(42)})
		pOuterPred := fp.comparison(pOutSlot, pC42, 410)
		pOuter := fp.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: fp.scope, Predicate: pOuterPred}, Inputs: []ir.RelID{pProj}, Outputs: []model.SlotID{pOutSlot}})
		pRes, err := Optimize(t.Context(), fp.build(pOuter), opts)
		if err != nil {
			t.Fatal(err)
		}
		assertUnboundedBlocked(t, findPlanScans(t, pRes.Plan, opts.Plan.MaxBytes)[10], "SecurityBarrier Project")

		// 3. GIN jsonb @> above SecurityBarrier must NOT select GIN scan.
		jsonbType := model.Type{ID: 3802, Modifier: -1, Storage: model.TypeJSONB}
		fg := newFixture(t)
		docLayout, _ := fg.b.AddLayout(t.Context(), model.TypeLayout{Type: jsonbType})
		gIDSlot, _ := fg.b.AddSlot(t.Context(), ir.SlotInfo{Scope: fg.scope, Layout: fg.layout, Object: 1, Column: 1})
		gDocSlot, _ := fg.b.AddSlot(t.Context(), ir.SlotInfo{Scope: fg.scope, Layout: docLayout, Object: 1, Column: 2, Nullable: true})
		gScan := fg.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Scan, Scope: fg.scope, Object: 1, Generation: 1, DescriptorVersion: 1}, Outputs: []model.SlotID{gIDSlot, gDocSlot}})
		gBarSig, _ := fg.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Function: 990211, Result: fg.boolean, Effects: barrierEffects}, Parameters: []ir.LayoutID{fg.layout}})
		gIDExpr := fg.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: fg.scope, Layout: fg.layout, Slot: gIDSlot}})
		gBarPred := fg.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: fg.scope, Layout: fg.boolean, Function: 990211, Signature: gBarSig, Effects: barrierEffects}, Operands: []ir.ScalarID{gIDExpr}})
		gBar := fg.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: fg.scope, Predicate: gBarPred, SecurityBarrier: true, Effects: barrierEffects}, Inputs: []ir.RelID{gScan}, Outputs: []model.SlotID{gIDSlot, gDocSlot}})
		gLHS := fg.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: fg.scope, Layout: docLayout, Nullable: true, Slot: gDocSlot}})
		gRHS := fg.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: fg.scope, Layout: docLayout}, Value: model.Value{Type: model.TypeJSONB, StrVal: `{"a":1}`}})
		ginOpSig, _ := fg.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 3246, Result: fg.boolean, Strict: true}, Parameters: []ir.LayoutID{docLayout, docLayout}})
		gPred := fg.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: fg.scope, Layout: fg.boolean, Nullable: true, Signature: ginOpSig, Operator: 3246, Strict: true}, Operands: []ir.ScalarID{gLHS, gRHS}})
		gOuter := fg.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: fg.scope, Predicate: gPred, Effects: barrierEffects}, Inputs: []ir.RelID{gBar}, Outputs: []model.SlotID{gIDSlot, gDocSlot}})
		gOpts := testOptions()
		gOpts.Access = ginAccessStub{opClass: "jsonb_ops", colType: jsonbType}
		gRes, err := Optimize(t.Context(), fg.build(gOuter), gOpts)
		if err != nil {
			t.Fatal(err)
		}
		for id := physical.NodeID(1); id <= physical.NodeID(gRes.Plan.NodeCount()); id++ {
			node, err := gRes.Plan.CloneNode(t.Context(), id, gOpts.Plan.MaxBytes)
			if err != nil {
				t.Fatal(err)
			}
			if node.Scan.GIN.Enabled {
				t.Fatalf("non-leakproof GIN operator jsonb @> illegally crossed SecurityBarrier: %+v", node.Scan.GIN)
			}
		}
	})

	t.Run("positive+negative: isLeakproofScalar direct checks (ArrayQuantified, varchar Relabel, NullTest, Case, Coalesce, domain)", func(t *testing.T) {
		f := newFixture(t)
		varcharC := model.Type{ID: 1043, Modifier: -1, Collation: 950, Storage: model.TypeString}
		textC := model.Type{ID: 25, Modifier: -1, Collation: 950, Storage: model.TypeString}
		domInt8 := model.Type{ID: 90099, Storage: model.TypeInt64}
		varcharLayout, _ := f.b.AddLayout(t.Context(), model.TypeLayout{Type: varcharC})
		textLayout, _ := f.b.AddLayout(t.Context(), model.TypeLayout{Type: textC})
		domLayout, _ := f.b.AddLayout(t.Context(), model.TypeLayout{Type: domInt8})
		int8ArrayLayout, _ := f.b.AddLayout(t.Context(), model.TypeLayout{
			Type:     model.Type{ID: 1016, Modifier: -1, Storage: model.TypeArray},
			Children: []model.TypeLayout{{Type: model.Type{ID: 20, Storage: model.TypeInt64}}},
		})
		idSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: f.layout, Object: 10, Column: 1})
		vSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: varcharLayout, Object: 10, Column: 2})
		dSlot, _ := f.b.AddSlot(t.Context(), ir.SlotInfo{Scope: f.scope, Layout: domLayout, Object: 10, Column: 3})
		idExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: f.layout, Slot: idSlot}})
		vExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: varcharLayout, Slot: vSlot}})
		dExpr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Slot, Scope: f.scope, Layout: domLayout, Slot: dSlot}})

		// 1. varchar -> text binary Relabel with C collation + texteq -> leakproof!
		vRelabel := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Relabel, Scope: f.scope, Layout: textLayout, CastContext: ir.ImplicitCast}, Operands: []ir.ScalarID{vExpr}})
		cFoo := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: textLayout}, Value: model.StringVal("foo")})
		textEqSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 98, Result: f.boolean, Strict: true, InputCollation: 950}, Parameters: []ir.LayoutID{textLayout, textLayout}})
		varcharEq := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: textEqSig, Operator: 98, Strict: true}, Operands: []ir.ScalarID{vRelabel, cFoo}})

		// 2. id = ANY(ARRAY[10, 20]) -> leakproof!
		c10 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(10)})
		c20 := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.layout}, Value: model.Int64Val(20)})
		arr := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Array, Scope: f.scope, Layout: int8ArrayLayout}, Operands: []ir.ScalarID{c10, c20}})
		eqSig, _ := f.b.AddSignature(t.Context(), ir.SignatureSpec{Signature: ir.Signature{Operator: 410, Result: f.boolean, Strict: true}, Parameters: []ir.LayoutID{f.layout, f.layout}})
		anyPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.ArrayQuantified, Scope: f.scope, Layout: f.boolean, Nullable: true, SubqueryKind: ir.AnySubquery, Signature: eqSig, Operator: 410, Strict: true}, Operands: []ir.ScalarID{idExpr, arr}})

		// 3. id IS NOT NULL -> leakproof!
		notNull := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.NullTest, Scope: f.scope, Layout: f.boolean, Negated: true}, Operands: []ir.ScalarID{idExpr}})

		// 4. domain relabel -> NOT leakproof!
		dRelabel := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Relabel, Scope: f.scope, Layout: f.layout, CastContext: ir.ImplicitCast}, Operands: []ir.ScalarID{dExpr}})
		domEq := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Call, Scope: f.scope, Layout: f.boolean, Signature: eqSig, Operator: 410, Strict: true}, Operands: []ir.ScalarID{dRelabel, c10}})

		// 5. Case and Coalesce -> NOT leakproof!
		tConst := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.boolean}, Value: model.BoolVal(true)})
		fConst := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Const, Scope: f.scope, Layout: f.boolean}, Value: model.BoolVal(false)})
		casePred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Case, Scope: f.scope, Layout: f.boolean}, Operands: []ir.ScalarID{notNull, tConst, fConst}})
		coalPred := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Coalesce, Scope: f.scope, Layout: f.boolean}, Operands: []ir.ScalarID{notNull, fConst}})

		// Anchor all scalars in a valid graph.
		allBool := f.scalar(ir.ScalarSpec{Scalar: ir.Scalar{Kind: ir.Bool, Scope: f.scope, Layout: f.boolean, Nullable: true, BoolOp: ir.And}, Operands: []ir.ScalarID{varcharEq, anyPred, notNull, domEq, casePred, coalPred}})
		allScan := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Scan, Scope: f.scope, Object: 10, Generation: 1, DescriptorVersion: 1}, Outputs: []model.SlotID{idSlot, vSlot, dSlot}})
		filter := f.rel(ir.RelSpec{Rel: ir.Rel{Kind: ir.Filter, Scope: f.scope, Predicate: allBool}, Inputs: []ir.RelID{allScan}, Outputs: []model.SlotID{idSlot, vSlot, dSlot}})
		graph := f.build(filter)

		if !isLeakproofScalar(graph, varcharEq) {
			t.Fatal("varchar->text C-collation equality should be leakproof")
		}
		if !isLeakproofScalar(graph, anyPred) {
			t.Fatal("id = ANY(ARRAY[10, 20]) should be leakproof")
		}
		if !isLeakproofScalar(graph, notNull) {
			t.Fatal("id IS NOT NULL should be leakproof")
		}
		if isLeakproofScalar(graph, domEq) {
			t.Fatal("domain relabel comparison must NOT be leakproof")
		}
		if isLeakproofScalar(graph, casePred) {
			t.Fatal("ir.Case must NOT be leakproof")
		}
		if isLeakproofScalar(graph, coalPred) {
			t.Fatal("ir.Coalesce must NOT be leakproof")
		}
	})
}
