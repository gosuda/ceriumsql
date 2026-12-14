package aggregate_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/exec/aggregate"
	"github.com/gosuda/supersql-alpha/internal/query/exec/expr"
)

type testUDAResolver struct {
	aggregates map[model.FunctionID]aggregate.AggregateMetadata
	functions  map[model.FunctionID]expr.ScalarCall
	strict     map[model.FunctionID]bool
	initials   map[string]model.Value
	resolved   map[model.FunctionID][]model.TypeLayout
}

func (r *testUDAResolver) ResolveAggregate(_ context.Context, id model.FunctionID) (aggregate.AggregateMetadata, bool, error) {
	meta, ok := r.aggregates[id]
	return meta, ok, nil
}

func (r *testUDAResolver) ResolveFunction(id model.FunctionID, args []model.TypeLayout, _ model.TypeLayout) (expr.ScalarCall, error) {
	if r.resolved != nil {
		r.resolved[id] = append([]model.TypeLayout(nil), args...)
	}
	fn, ok := r.functions[id]
	if !ok {
		return nil, fmt.Errorf("missing test function %d", id)
	}
	return fn, nil
}

func (r *testUDAResolver) FunctionStrict(id model.FunctionID) bool {
	return r.strict[id]
}

func (r *testUDAResolver) InitialValue(_ context.Context, _ model.TypeLayout, raw string) (model.Value, error) {
	v, ok := r.initials[raw]
	if !ok {
		return model.Value{}, fmt.Errorf("missing test initial %q", raw)
	}
	return v, nil
}

func TestHashAggregateLargeCardinalityFitsAndKWaySpills(t *testing.T) {
	t.Run("production limits admit 2000 groups in memory", func(t *testing.T) {
		q, dir := query(t, false, 64<<20)
		const groupCount = 2000
		layouts := []model.TypeLayout{int8, int4}
		rows := make([][]model.Value, 0, groupCount*2)
		for round := range 2 {
			for g := range groupCount {
				rows = append(rows, []model.Value{model.Int64Val(int64(g)), model.Int64Val(int64(round + 1))})
			}
		}
		o := options(t, q, layouts, []model.TypeLayout{int8, int8, int8}, []int{0}, []aggregate.Call{{Function: 2803}, {Function: 2108, Arguments: []int{1}}})
		o.MaxRecordBytes = 64 << 10
		o.GroupBytes = 16 << 20
		o.WorkBytes = 64 << 20
		o.PartitionMemoryBytes = 4 << 20
		o.MaxPartitions = 32
		got, err := drain(t, open(t, newSource(t, layouts, rows), o))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != groupCount {
			t.Fatalf("groups=%d, want %d", len(got), groupCount)
		}
		seen := make(map[int64]bool, groupCount)
		for _, row := range got {
			id := row[0].IntVal
			if id < 0 || id >= groupCount || seen[id] || row[1].IntVal != 2 || row[2].IntVal != 3 {
				t.Fatalf("unexpected group row=%v", row)
			}
			seen[id] = true
		}
		if q.Usage().Spill.Peak != 0 {
			t.Fatalf("2000 small groups unexpectedly spilled under 16 MiB GroupBytes: %+v", q.Usage())
		}
		released(t, q, dir)
	})

	t.Run("k-way hash partitioning handles 2000 groups under tight GroupBytes", func(t *testing.T) {
		q, dir := query(t, false, 64<<20)
		const groupCount = 2000
		layouts := []model.TypeLayout{int8, int4}
		rows := make([][]model.Value, 0, groupCount*2)
		for round := range 2 {
			for g := range groupCount {
				rows = append(rows, []model.Value{model.Int64Val(int64(g)), model.Int64Val(int64(g + round))})
			}
		}
		o := options(t, q, layouts, []model.TypeLayout{int8, int8, int8}, []int{0}, []aggregate.Call{{Function: 2803}, {Function: 2108, Arguments: []int{1}}})
		o.GroupBytes = 32 << 10
		o.MaxPartitions = 16
		got, err := drain(t, open(t, newSource(t, layouts, rows), o))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != groupCount {
			t.Fatalf("groups=%d, want %d", len(got), groupCount)
		}
		seen := make(map[int64]bool, groupCount)
		for _, row := range got {
			id := row[0].IntVal
			wantSum := 2*id + 1
			if id < 0 || id >= groupCount || seen[id] || row[1].IntVal != 2 || row[2].IntVal != wantSum {
				t.Fatalf("group %d=%v, want count=2 sum=%d", id, row, wantSum)
			}
			seen[id] = true
		}
		if q.Usage().Spill.Peak == 0 {
			t.Fatal("expected k-way hash spill for 2000 groups under 32 KiB GroupBytes")
		}
		released(t, q, dir)
	})
}

func TestUserDefinedAggregateThreeArgDistinctNoPanic(t *testing.T) {
	q, dir := query(t, false, 32<<20)
	const aggID, sfuncID model.FunctionID = 900001, 900002
	resolver := &testUDAResolver{
		aggregates: map[model.FunctionID]aggregate.AggregateMetadata{
			aggID: {
				Arguments:        []model.TypeLayout{int8, int8, int8},
				Result:           int8,
				Transition:       sfuncID,
				TransitionLayout: int8,
				HasInitialValue:  true,
				InitialValue:     "0",
			},
		},
		functions: map[model.FunctionID]expr.ScalarCall{
			sfuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
				return model.Int64Val(args[0].IntVal + args[1].IntVal + args[2].IntVal + args[3].IntVal), nil
			},
		},
		strict:   map[model.FunctionID]bool{sfuncID: true},
		initials: map[string]model.Value{"0": model.Int64Val(0)},
	}
	layouts := []model.TypeLayout{int8, int8, int8, int8}
	rows := [][]model.Value{
		{model.Int64Val(1), model.Int64Val(1), model.Int64Val(2), model.Int64Val(3)},
		{model.Int64Val(1), model.Int64Val(1), model.Int64Val(2), model.Int64Val(3)}, // duplicate triple
		{model.Int64Val(1), model.Int64Val(1), model.Int64Val(2), model.Int64Val(4)}, // distinct in 3rd arg
	}
	o := options(t, q, layouts, []model.TypeLayout{int8, int8}, []int{0}, []aggregate.Call{{Function: aggID, Arguments: []int{1, 2, 3}, Distinct: true}})
	o.Aggregates = resolver
	got, err := drain(t, open(t, newSource(t, layouts, rows), o))
	if err != nil {
		t.Fatal(err)
	}
	// Distinct triples: (1,2,3) -> 6 and (1,2,4) -> 7; total = 13.
	if len(got) != 1 || got[0][0].IntVal != 1 || got[0][1].IntVal != 13 {
		t.Fatalf("3-arg DISTINCT UDA=%v, want group 1 sum 13", got)
	}
	released(t, q, dir)
}

func TestUserDefinedAggregateStrictWithoutInitcond(t *testing.T) {
	const aggID, sfuncID model.FunctionID = 900011, 900012
	var calls int
	resolver := &testUDAResolver{
		aggregates: map[model.FunctionID]aggregate.AggregateMetadata{
			aggID: {
				Arguments:        []model.TypeLayout{int8},
				Result:           int8,
				Transition:       sfuncID,
				TransitionLayout: int8,
			},
		},
		functions: map[model.FunctionID]expr.ScalarCall{
			sfuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
				calls++
				// Strict function short-circuits on NULL state, matching session runtime.
				if args[0].IsNull || args[1].IsNull {
					return model.NullVal(model.TypeInt64), nil
				}
				return model.Int64Val(args[0].IntVal + args[1].IntVal), nil
			},
		},
		strict: map[model.FunctionID]bool{sfuncID: true},
	}

	t.Run("grouped cursor", func(t *testing.T) {
		calls = 0
		q, dir := query(t, false, 32<<20)
		layouts := []model.TypeLayout{int8, int8}
		rows := [][]model.Value{
			{model.Int64Val(1), model.NullVal(model.TypeInt64)},
			{model.Int64Val(1), model.Int64Val(10)},
			{model.Int64Val(1), model.NullVal(model.TypeInt64)},
			{model.Int64Val(1), model.Int64Val(20)},
			{model.Int64Val(1), model.Int64Val(30)},
			{model.Int64Val(2), model.NullVal(model.TypeInt64)},
		}
		o := options(t, q, layouts, []model.TypeLayout{int8, int8}, []int{0}, []aggregate.Call{{Function: aggID, Arguments: []int{1}}})
		o.Aggregates = resolver
		got, err := drain(t, open(t, newSource(t, layouts, rows), o))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 {
			t.Fatalf("groups=%d, want 2", len(got))
		}
		for _, row := range got {
			switch row[0].IntVal {
			case 1:
				if row[1].IsNull || row[1].IntVal != 60 {
					t.Fatalf("group 1=%v, want 60", row)
				}
			case 2:
				if !row[1].IsNull {
					t.Fatalf("all-NULL group 2=%v, want NULL", row)
				}
			default:
				t.Fatalf("unexpected group=%v", row)
			}
		}
		// 10 initializes state directly; sfunc is invoked only for 20 and 30.
		if calls != 2 {
			t.Fatalf("strict transition calls=%d, want 2", calls)
		}
		released(t, q, dir)
	})

	t.Run("accumulator", func(t *testing.T) {
		calls = 0
		q, dir := query(t, false, 32<<20)
		o := options(t, q, []model.TypeLayout{int8}, []model.TypeLayout{int8}, nil, nil)
		acc, err := aggregate.NewAccumulator(t.Context(), aggregate.AccumulatorOptions{
			Function:       aggID,
			InputLayouts:   []model.TypeLayout{int8},
			OutputLayout:   int8,
			Encoder:        o.Encoder,
			Query:          q,
			MaxRecordBytes: 1024,
			WorkBytes:      1 << 20,
			Aggregates:     resolver,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = acc.Close() })
		for _, v := range []model.Value{model.NullVal(model.TypeInt64), model.Int64Val(7), model.Int64Val(5)} {
			if err := acc.Advance(t.Context(), []model.Value{v}); err != nil {
				t.Fatal(err)
			}
		}
		got, err := acc.Result(t.Context())
		if err != nil || got.IsNull || got.IntVal != 12 {
			t.Fatalf("accumulator result=%+v err=%v, want 12", got, err)
		}
		if calls != 1 {
			t.Fatalf("accumulator transition calls=%d, want 1", calls)
		}
		if err := acc.Close(); err != nil {
			t.Fatal(err)
		}
		released(t, q, dir)
	})
}

func TestUserDefinedAggregateNoInitcondUsesTransitionStorage(t *testing.T) {
	q, dir := query(t, false, 32<<20)
	const aggID, sfuncID, ffuncID model.FunctionID = 900021, 900022, 900023
	var sawStorage model.DataType
	resolver := &testUDAResolver{
		aggregates: map[model.FunctionID]aggregate.AggregateMetadata{
			aggID: {
				Arguments:        []model.TypeLayout{int8},
				Result:           int8,
				Transition:       sfuncID,
				Final:            ffuncID,
				TransitionLayout: text,
			},
		},
		functions: map[model.FunctionID]expr.ScalarCall{
			sfuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
				if args[0].IsNull {
					sawStorage = args[0].Type
					return model.StringVal("seen"), nil
				}
				return model.StringVal(args[0].StrVal + "+"), nil
			},
			ffuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
				return model.Int64Val(int64(len(args[0].StrVal))), nil
			},
		},
		strict: map[model.FunctionID]bool{},
	}
	layouts := []model.TypeLayout{int8, int8}
	rows := [][]model.Value{{model.Int64Val(1), model.Int64Val(42)}}
	o := options(t, q, layouts, []model.TypeLayout{int8, int8}, []int{0}, []aggregate.Call{{Function: aggID, Arguments: []int{1}}})
	o.Aggregates = resolver
	got, err := drain(t, open(t, newSource(t, layouts, rows), o))
	if err != nil {
		t.Fatal(err)
	}
	if sawStorage != model.TypeString {
		t.Fatalf("first non-strict state storage=%v, want TypeString (%v)", sawStorage, model.TypeString)
	}
	if len(got) != 1 || got[0][1].IntVal != 4 {
		t.Fatalf("got=%v, want length 4", got)
	}
	released(t, q, dir)
}

func TestUserDefinedAggregateArrayInitcondNotCorruptedOnReset(t *testing.T) {
	int4Arr := model.TypeLayout{Type: model.Type{ID: 1007, Storage: model.TypeArray}, Children: []model.TypeLayout{int4}}
	initArr := model.Value{
		Type:       model.TypeArray,
		Dimensions: []model.ArrayDimension{{Length: 2, LowerBound: 1}},
		ArrayVal:   []model.Value{model.Int64Val(10), model.Int64Val(20)},
	}
	const aggID, sfuncID model.FunctionID = 900031, 900032
	resolver := &testUDAResolver{
		aggregates: map[model.FunctionID]aggregate.AggregateMetadata{
			aggID: {
				Arguments:        []model.TypeLayout{int4},
				Result:           int4Arr,
				Transition:       sfuncID,
				TransitionLayout: int4Arr,
				HasInitialValue:  true,
				InitialValue:     "{10,20}",
			},
		},
		functions: map[model.FunctionID]expr.ScalarCall{
			sfuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
				out := args[0].Clone()
				out.ArrayVal = append(out.ArrayVal, args[1])
				out.Dimensions = []model.ArrayDimension{{Length: int32(len(out.ArrayVal)), LowerBound: 1}}
				return out, nil
			},
		},
		strict:   map[model.FunctionID]bool{sfuncID: true},
		initials: map[string]model.Value{"{10,20}": initArr},
	}

	t.Run("accumulator reset after empty frame", func(t *testing.T) {
		q, dir := query(t, false, 32<<20)
		o := options(t, q, []model.TypeLayout{int4}, []model.TypeLayout{int4Arr}, nil, nil)
		acc, err := aggregate.NewAccumulator(t.Context(), aggregate.AccumulatorOptions{
			Function:       aggID,
			InputLayouts:   []model.TypeLayout{int4},
			OutputLayout:   int4Arr,
			Encoder:        o.Encoder,
			Query:          q,
			MaxRecordBytes: 1024,
			WorkBytes:      1 << 20,
			Aggregates:     resolver,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = acc.Close() })
		// Frame 1: no Advance calls; Reset clears the frame's array state.
		if err := acc.Reset(); err != nil {
			t.Fatal(err)
		}
		// Frame 2: INITCOND must still be {10, 20}, not zeroed {0, 0}.
		got, err := acc.Result(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if got.IsNull || len(got.ArrayVal) != 2 || got.ArrayVal[0].IntVal != 10 || got.ArrayVal[1].IntVal != 20 {
			t.Fatalf("after Reset, INITCOND=%+v, want {10,20}", got)
		}
		if err := acc.Close(); err != nil {
			t.Fatal(err)
		}
		released(t, q, dir)
	})

	t.Run("grouped hash spill reset with filtered groups", func(t *testing.T) {
		q, dir := query(t, false, 32<<20)
		layouts := []model.TypeLayout{int8, int4, boolean}
		const groupCount = 80
		rows := make([][]model.Value, 0, groupCount)
		for g := range groupCount {
			// All rows filtered out so every group retains its initial array state until partition reset.
			rows = append(rows, []model.Value{model.Int64Val(int64(g)), model.Int64Val(99), model.BoolVal(false)})
		}
		o := options(t, q, layouts, []model.TypeLayout{int8, int4Arr}, []int{0}, []aggregate.Call{{Function: aggID, Arguments: []int{1}, FilterColumn: new(2)}})
		o.Aggregates = resolver
		o.GroupBytes = 32 << 10
		got, err := drain(t, open(t, newSource(t, layouts, rows), o))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != groupCount {
			t.Fatalf("groups=%d, want %d", len(got), groupCount)
		}
		for _, row := range got {
			v := row[1]
			if v.IsNull || len(v.ArrayVal) != 2 || v.ArrayVal[0].IntVal != 10 || v.ArrayVal[1].IntVal != 20 {
				t.Fatalf("group %d array INITCOND corrupted: %+v", row[0].IntVal, v)
			}
		}
		if q.Usage().Spill.Peak == 0 {
			t.Fatal("expected spill across 80 groups under 32 KiB GroupBytes")
		}
		released(t, q, dir)
	})
}

func TestZeroArgNumericTypmodUDANoPanic(t *testing.T) {
	numTypmod := decimal
	numTypmod.Type.Modifier = (5 << 16) + 2 + 4
	const aggID, sfuncID model.FunctionID = 900041, 900042
	makeResolver := func(result string) *testUDAResolver {
		return &testUDAResolver{
			aggregates: map[model.FunctionID]aggregate.AggregateMetadata{
				aggID: {
					Arguments:        nil,
					Result:           numTypmod,
					Transition:       sfuncID,
					TransitionLayout: numTypmod,
					HasInitialValue:  true,
					InitialValue:     "0",
				},
			},
			functions: map[model.FunctionID]expr.ScalarCall{
				sfuncID: func(_ context.Context, _ []model.Value, _ builtin.CallBudget) (model.Value, error) {
					return number(result), nil
				},
			},
			strict:   map[model.FunctionID]bool{},
			initials: map[string]model.Value{"0": number("0")},
		}
	}

	t.Run("grouped cursor rounds and enforces typmod", func(t *testing.T) {
		q, dir := query(t, false, 32<<20)
		o := options(t, q, []model.TypeLayout{int8}, []model.TypeLayout{numTypmod}, nil, []aggregate.Call{{Function: aggID}})
		o.Aggregates = makeResolver("1.235")
		got, err := drain(t, open(t, newSource(t, []model.TypeLayout{int8}, [][]model.Value{{model.Int64Val(1)}}), o))
		if err != nil || len(got) != 1 {
			t.Fatalf("rows=%v err=%v", got, err)
		}
		exact(t, got[0][0], "1.24")
		released(t, q, dir)
	})

	t.Run("accumulator rounds and enforces typmod", func(t *testing.T) {
		q, dir := query(t, false, 32<<20)
		o := options(t, q, nil, []model.TypeLayout{numTypmod}, nil, nil)
		acc, err := aggregate.NewAccumulator(t.Context(), aggregate.AccumulatorOptions{
			Function:       aggID,
			InputLayouts:   nil,
			OutputLayout:   numTypmod,
			Encoder:        o.Encoder,
			Query:          q,
			MaxRecordBytes: 1024,
			WorkBytes:      16 << 20,
			Aggregates:     makeResolver("1.235"),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = acc.Close() })
		if err := acc.Advance(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		got, err := acc.Result(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		exact(t, got, "1.24")
		if err := acc.Close(); err != nil {
			t.Fatal(err)
		}
		released(t, q, dir)
	})
}

func TestUserDefinedOrderedSetFinalFuncReceivesDirectArgs(t *testing.T) {
	for _, finalExtra := range []bool{false, true} {
		t.Run(fmt.Sprintf("finalExtra=%v", finalExtra), func(t *testing.T) {
			q, dir := query(t, false, 32<<20)
			const aggID, sfuncID, ffuncID model.FunctionID = 900051, 900052, 900053
			var finalArgs []model.Value
			resolver := &testUDAResolver{
				aggregates: map[model.FunctionID]aggregate.AggregateMetadata{
					aggID: {
						Arguments:        []model.TypeLayout{int8, int8}, // 1 direct arg + 1 aggregated arg
						Result:           int8,
						DirectArguments:  1,
						Transition:       sfuncID,
						Final:            ffuncID,
						TransitionLayout: int8,
						HasInitialValue:  true,
						InitialValue:     "0",
						FinalExtra:       finalExtra,
					},
				},
				functions: map[model.FunctionID]expr.ScalarCall{
					sfuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
						return model.Int64Val(args[0].IntVal + args[1].IntVal), nil
					},
					ffuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
						finalArgs = append([]model.Value(nil), args...)
						return model.Int64Val(args[0].IntVal * args[1].IntVal), nil
					},
				},
				strict:   map[model.FunctionID]bool{sfuncID: true},
				initials: map[string]model.Value{"0": model.Int64Val(0)},
				resolved: map[model.FunctionID][]model.TypeLayout{},
			}
			direct := &fixedDirect{values: []model.Value{model.Int64Val(10)}}
			call := aggregate.Call{
				Function:        aggID,
				Arguments:       []int{0},
				DirectLayouts:   []model.TypeLayout{int8},
				DirectEvaluator: direct,
			}
			o := options(t, q, []model.TypeLayout{int8}, []model.TypeLayout{int8}, nil, []aggregate.Call{call})
			o.Aggregates = resolver
			got, err := drain(t, open(t, newSource(t, []model.TypeLayout{int8}, [][]model.Value{{model.Int64Val(2)}, {model.Int64Val(3)}}), o))
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got[0][0].IntVal != 50 {
				t.Fatalf("ordered-set UDA=%v, want 50", got)
			}
			wantFinalArgCount := 2
			if finalExtra {
				wantFinalArgCount = 3
			}
			if len(resolver.resolved[ffuncID]) != wantFinalArgCount {
				t.Fatalf("resolved final arg layouts=%d, want %d", len(resolver.resolved[ffuncID]), wantFinalArgCount)
			}
			if len(finalArgs) != wantFinalArgCount || finalArgs[0].IntVal != 5 || finalArgs[1].IntVal != 10 {
				t.Fatalf("final args=%+v, want count=%d state=5 direct=10", finalArgs, wantFinalArgCount)
			}
			if finalExtra && !finalArgs[2].IsNull {
				t.Fatalf("final extra placeholder=%+v, want NULL", finalArgs[2])
			}
			released(t, q, dir)
		})
	}
}

func TestPercentileContinuousInterpolateInfAndOverflow(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rows  []float64
		check func(*testing.T, model.Value)
	}{
		{
			name: "positive infinities",
			rows: []float64{math.Inf(1), math.Inf(1)},
			check: func(t *testing.T, v model.Value) {
				if v.IsNull || !math.IsInf(v.FloatVal, 1) {
					t.Fatalf("got %+v, want +Inf", v)
				}
			},
		},
		{
			name: "negative infinities",
			rows: []float64{math.Inf(-1), math.Inf(-1)},
			check: func(t *testing.T, v model.Value) {
				if v.IsNull || !math.IsInf(v.FloatVal, -1) {
					t.Fatalf("got %+v, want -Inf", v)
				}
			},
		},
		{
			name: "finite difference overflow",
			rows: []float64{-1e308, 1e308},
			check: func(t *testing.T, v model.Value) {
				if v.IsNull || v.FloatVal != 0 {
					t.Fatalf("got %+v, want 0", v)
				}
			},
		},
		{
			name: "neg inf and finite",
			rows: []float64{math.Inf(-1), 10},
			check: func(t *testing.T, v model.Value) {
				if v.IsNull || !math.IsInf(v.FloatVal, -1) {
					t.Fatalf("got %+v, want -Inf", v)
				}
			},
		},
		{
			name: "finite and pos inf",
			rows: []float64{10, math.Inf(1)},
			check: func(t *testing.T, v model.Value) {
				if v.IsNull || !math.IsInf(v.FloatVal, 1) {
					t.Fatalf("got %+v, want +Inf", v)
				}
			},
		},
		{
			name: "opposing infinities yield NaN",
			rows: []float64{math.Inf(-1), math.Inf(1)},
			check: func(t *testing.T, v model.Value) {
				if v.IsNull || !math.IsNaN(v.FloatVal) {
					t.Fatalf("got %+v, want NaN", v)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, dir := query(t, false, 8<<20)
			rows := make([][]model.Value, len(tc.rows))
			for i, f := range tc.rows {
				rows[i] = []model.Value{model.Float64Val(f)}
			}
			call := aggregate.Call{
				Function:        3974,
				Arguments:       []int{0},
				OrderBy:         []aggregate.OrderKey{{Column: 0}},
				DirectLayouts:   []model.TypeLayout{float8},
				DirectEvaluator: &fixedDirect{values: []model.Value{model.Float64Val(0.5)}},
			}
			got, err := drain(t, open(t, newSource(t, []model.TypeLayout{float8}, rows), options(t, q, []model.TypeLayout{float8}, []model.TypeLayout{float8}, nil, []aggregate.Call{call})))
			if err != nil || len(got) != 1 {
				t.Fatalf("rows=%v err=%v", got, err)
			}
			tc.check(t, got[0][0])
			released(t, q, dir)
		})
	}
}

func TestJSONObjectAggMapIndexSortAndWindowReuse(t *testing.T) {
	jsonbLayout := model.TypeLayout{Type: model.Type{ID: 3802, Storage: model.TypeJSONB}}
	jsonLayout := model.TypeLayout{Type: model.Type{ID: 114, Storage: model.TypeJSONB}}

	t.Run("jsonb_object_agg sorts once and overwrites duplicates", func(t *testing.T) {
		q, dir := query(t, false, 32<<20)
		layouts := []model.TypeLayout{text, int4}
		rows := make([][]model.Value, 0, 120)
		for i := 99; i >= 0; i-- {
			rows = append(rows, []model.Value{model.StringVal(fmt.Sprintf("k%03d", i)), model.Int64Val(int64(i))})
		}
		// Overwrite k000 and k050 with new values.
		rows = append(rows,
			[]model.Value{model.StringVal("k000"), model.Int64Val(999)},
			[]model.Value{model.StringVal("k050"), model.Int64Val(555)},
		)
		o := options(t, q, layouts, []model.TypeLayout{jsonbLayout}, nil, []aggregate.Call{{Function: 3270, Arguments: []int{0, 1}}})
		o.MaxRecordBytes = 16 << 10
		got, err := drain(t, open(t, newSource(t, layouts, rows), o))
		if err != nil || len(got) != 1 || got[0][0].IsNull {
			t.Fatalf("jsonb_object_agg=%v err=%v", got, err)
		}
		s := got[0][0].StrVal
		if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' || !strings.Contains(s, `"k000": 999`) || !strings.Contains(s, `"k050": 555`) || !strings.Contains(s, `"k099": 99`) {
			t.Fatalf("unexpected jsonb output: %q", s)
		}
		released(t, q, dir)
	})

	t.Run("accumulator reused after Result preserves map index on overwrite", func(t *testing.T) {
		q, dir := query(t, false, 32<<20)
		o := options(t, q, []model.TypeLayout{text, int4}, []model.TypeLayout{jsonbLayout}, nil, nil)
		acc, err := aggregate.NewAccumulator(t.Context(), aggregate.AccumulatorOptions{
			Function:       3270,
			InputLayouts:   []model.TypeLayout{text, int4},
			OutputLayout:   jsonbLayout,
			Encoder:        o.Encoder,
			Query:          q,
			MaxRecordBytes: 4096,
			WorkBytes:      1 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = acc.Close() })
		// Insert out-of-order so Result() sorts s.entries and must refresh s.index.
		if err := acc.Advance(t.Context(), []model.Value{model.StringVal("b"), model.Int64Val(1)}); err != nil {
			t.Fatal(err)
		}
		if err := acc.Advance(t.Context(), []model.Value{model.StringVal("a"), model.Int64Val(2)}); err != nil {
			t.Fatal(err)
		}
		r1, err := acc.Result(t.Context())
		if err != nil || r1.StrVal != `{"a": 2, "b": 1}` {
			t.Fatalf("first Result=%+v err=%v, want {\"a\": 2, \"b\": 1}", r1, err)
		}
		// Overwrite "b" after sorting: stale index would overwrite "a" instead of "b".
		if err := acc.Advance(t.Context(), []model.Value{model.StringVal("b"), model.Int64Val(9)}); err != nil {
			t.Fatal(err)
		}
		r2, err := acc.Result(t.Context())
		if err != nil || r2.StrVal != `{"a": 2, "b": 9}` {
			t.Fatalf("second Result=%+v err=%v, want {\"a\": 2, \"b\": 9}", r2, err)
		}
		if err := acc.Close(); err != nil {
			t.Fatal(err)
		}
		released(t, q, dir)
	})

	t.Run("unique duplicate errors preserved", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			fn     model.FunctionID
			output model.TypeLayout
		}{
			{"json_object_agg_unique", 6281, jsonLayout},
			{"jsonb_object_agg_unique", 6289, jsonbLayout},
		} {
			t.Run(tc.name, func(t *testing.T) {
				q, dir := query(t, false, 32<<20)
				layouts := []model.TypeLayout{text, int4}
				rows := [][]model.Value{
					{model.StringVal("dup"), model.Int64Val(1)},
					{model.StringVal("dup"), model.Int64Val(2)},
				}
				o := options(t, q, layouts, []model.TypeLayout{tc.output}, nil, []aggregate.Call{{Function: tc.fn, Arguments: []int{0, 1}}})
				_, err := drain(t, open(t, newSource(t, layouts, rows), o))
				var sqlErr *model.Error
				if !errors.As(err, &sqlErr) || sqlErr.Code != "22030" {
					t.Fatalf("duplicate key error=%v, want SQLSTATE 22030", err)
				}
				released(t, q, dir)
			})
		}
	})

	t.Run("jsonb_object_agg enforces state budget", func(t *testing.T) {
		q, dir := query(t, false, 32<<20)
		layouts := []model.TypeLayout{text, int4}
		rows := make([][]model.Value, 0, 200)
		for i := range 200 {
			rows = append(rows, []model.Value{model.StringVal(fmt.Sprintf("key_%04d", i)), model.Int64Val(int64(i))})
		}
		o := options(t, q, layouts, []model.TypeLayout{jsonbLayout}, nil, []aggregate.Call{{Function: 3270, Arguments: []int{0, 1}}})
		o.MaxRecordBytes = 256
		_, err := drain(t, open(t, newSource(t, layouts, rows), o))
		if !errors.Is(err, runtime.ErrBudget) {
			t.Fatalf("oversized jsonb state error=%v, want budget error", err)
		}
		released(t, q, dir)
	})
}

func TestHashAggregateGrowingStateSpillsWithinGroupBudget(t *testing.T) {
	t.Run("string_agg reserves per-group growth headroom and spills", func(t *testing.T) {
		q, dir := query(t, false, 64<<20)
		const groupCount = 100
		const rounds = 15
		chunk := strings.Repeat("a", 48)
		layouts := []model.TypeLayout{int8, text, text}
		rows := make([][]model.Value, 0, groupCount*(rounds+1))
		// Round 0 inserts tiny 1-byte strings so every group starts small.
		for g := range groupCount {
			rows = append(rows, []model.Value{model.Int64Val(int64(g)), model.StringVal("x"), model.StringVal(",")})
		}
		// Subsequent rounds grow every group close to MaxRecordBytes (736 B <= 1024 B).
		for range rounds {
			for g := range groupCount {
				rows = append(rows, []model.Value{model.Int64Val(int64(g)), model.StringVal(chunk), model.StringVal(",")})
			}
		}
		o := options(t, q, layouts, []model.TypeLayout{int8, text}, []int{0}, []aggregate.Call{{Function: 3538, Arguments: []int{1, 2}}})
		o.MaxRecordBytes = 1024
		o.GroupBytes = 64 << 10
		o.MaxPartitions = 16
		got, err := drain(t, open(t, newSource(t, layouts, rows), o))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != groupCount {
			t.Fatalf("groups=%d, want %d", len(got), groupCount)
		}
		want := "x" + strings.Repeat(","+chunk, rounds)
		seen := make(map[int64]bool, groupCount)
		for _, row := range got {
			id := row[0].IntVal
			if id < 0 || id >= groupCount || seen[id] || row[1].IsNull || row[1].StrVal != want {
				t.Fatalf("group %d=%v, want len=%d", id, row, len(want))
			}
			seen[id] = true
		}
		usage := q.Usage()
		if usage.Spill.Peak == 0 {
			t.Fatalf("growing string_agg over %d groups did not spill within 64 KiB GroupBytes: %+v", groupCount, usage)
		}
		if usage.Work.Peak > usage.Work.Limit {
			t.Fatalf("work memory exceeded limit: %+v", usage.Work)
		}
		released(t, q, dir)
	})

	t.Run("array_agg reserves per-group growth headroom and spills", func(t *testing.T) {
		q, dir := query(t, false, 64<<20)
		const groupCount = 32
		const rounds = 7
		chunk := strings.Repeat("b", 64)
		textArr := model.TypeLayout{Type: model.Type{ID: 1009, Storage: model.TypeArray, Modifier: -1, Collation: 950}, Children: []model.TypeLayout{text}}
		layouts := []model.TypeLayout{int8, text}
		rows := make([][]model.Value, 0, groupCount*(rounds+1))
		for g := range groupCount {
			rows = append(rows, []model.Value{model.Int64Val(int64(g)), model.StringVal("a")})
		}
		for range rounds {
			for g := range groupCount {
				rows = append(rows, []model.Value{model.Int64Val(int64(g)), model.StringVal(chunk)})
			}
		}
		o := options(t, q, layouts, []model.TypeLayout{int8, textArr}, []int{0}, []aggregate.Call{{Function: 2335, Arguments: []int{1}}})
		o.MaxRecordBytes = 1024
		o.GroupBytes = 64 << 10
		o.MaxPartitions = 16
		got, err := drain(t, open(t, newSource(t, layouts, rows), o))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != groupCount {
			t.Fatalf("groups=%d, want %d", len(got), groupCount)
		}
		seen := make(map[int64]bool, groupCount)
		for _, row := range got {
			id := row[0].IntVal
			if id < 0 || id >= groupCount || seen[id] || row[1].IsNull || len(row[1].ArrayVal) != rounds+1 || row[1].ArrayVal[0].StrVal != "a" || row[1].ArrayVal[rounds].StrVal != chunk {
				t.Fatalf("group %d=%v, want %d array elements", id, row, rounds+1)
			}
			seen[id] = true
		}
		if q.Usage().Spill.Peak == 0 {
			t.Fatalf("growing array_agg over %d groups did not spill within 64 KiB GroupBytes: %+v", groupCount, q.Usage())
		}
		released(t, q, dir)
	})
}

func TestHashAggregateDegradedOneWaySpillHonorsMaxPartitions(t *testing.T) {
	dir := t.TempDir()
	pool, err := runtime.NewPool(runtime.PoolConfig{Parallelism: 1, QueueCapacity: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	})
	budget, err := runtime.NewBudget(192<<20, 2048)
	if err != nil {
		t.Fatal(err)
	}
	// MaxFiles=2 forces HashAggregate into degraded 1-way spilling. With 350
	// groups under 32 KiB GroupBytes (~36 groups/pass), execution requires ~10
	// sequential passes (>5 passes, within MaxPartitions=16).
	q, err := runtime.NewQuery(t.Context(), pool, budget, runtime.OSFileSystem{}, runtime.QueryConfig{
		WorkBytes:   96 << 20,
		OutputBytes: 16 << 20,
		SpillBytes:  32 << 20,
		Directory:   dir,
		MaxFiles:    2,
		MaxReaders:  4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Error(err)
		}
	})

	const groupCount = 350
	layouts := []model.TypeLayout{int8, int4}
	rows := make([][]model.Value, 0, groupCount*2)
	for round := range 2 {
		for g := range groupCount {
			rows = append(rows, []model.Value{model.Int64Val(int64(g)), model.Int64Val(int64(g + round))})
		}
	}
	o := options(t, q, layouts, []model.TypeLayout{int8, int8, int8}, []int{0}, []aggregate.Call{{Function: 2803}, {Function: 2108, Arguments: []int{1}}})
	o.GroupBytes = 32 << 10
	o.MaxPartitions = 16
	got, err := drain(t, open(t, newSource(t, layouts, rows), o))
	if err != nil {
		t.Fatalf("degraded 1-way spill failed: %v", err)
	}
	if len(got) != groupCount {
		t.Fatalf("groups=%d, want %d", len(got), groupCount)
	}
	seen := make(map[int64]bool, groupCount)
	for _, row := range got {
		id := row[0].IntVal
		wantSum := 2*id + 1
		if id < 0 || id >= groupCount || seen[id] || row[1].IntVal != 2 || row[2].IntVal != wantSum {
			t.Fatalf("group %d=%v, want count=2 sum=%d", id, row, wantSum)
		}
		seen[id] = true
	}
	usage := q.Usage()
	if usage.Spill.Peak == 0 {
		t.Fatal("expected spill under 32 KiB GroupBytes")
	}
	if usage.PeakFiles > 2 {
		t.Fatalf("PeakFiles=%d, want <= 2", usage.PeakFiles)
	}
	released(t, q, dir)
}
