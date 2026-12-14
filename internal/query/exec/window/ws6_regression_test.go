package window_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/exec/aggregate"
	"github.com/gosuda/supersql-alpha/internal/query/exec/expr"
	"github.com/gosuda/supersql-alpha/internal/query/exec/window"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
)

type testWindowUDAResolver struct {
	aggregates map[model.FunctionID]aggregate.AggregateMetadata
	functions  map[model.FunctionID]expr.ScalarCall
	strict     map[model.FunctionID]bool
	initials   map[string]model.Value
}

func (r *testWindowUDAResolver) ResolveAggregate(_ context.Context, id model.FunctionID) (aggregate.AggregateMetadata, bool, error) {
	meta, ok := r.aggregates[id]
	return meta, ok, nil
}

func (r *testWindowUDAResolver) ResolveFunction(id model.FunctionID, _ []model.TypeLayout, _ model.TypeLayout) (expr.ScalarCall, error) {
	fn, ok := r.functions[id]
	if !ok {
		return nil, fmt.Errorf("missing test function %d", id)
	}
	return fn, nil
}

func (r *testWindowUDAResolver) FunctionStrict(id model.FunctionID) bool {
	return r.strict[id]
}

func (r *testWindowUDAResolver) InitialValue(_ context.Context, _ model.TypeLayout, raw string) (model.Value, error) {
	v, ok := r.initials[raw]
	if !ok {
		return model.Value{}, fmt.Errorf("missing test initial %q", raw)
	}
	return v, nil
}

func TestWindowOrderKeyInputCollation(t *testing.T) {
	t.Run("ICU ordering overrides C column collation", func(t *testing.T) {
		q, dir := query(t, false)
		// Column carries C collation (950), where "B" < "a" < "c".
		// OrderKey overrides with en-US-x-icu, where "a" < "B" < "c" (primary weights).
		o := options(t, q, []model.TypeLayout{text}, []model.TypeLayout{int8, int8}, []window.Call{
			{Function: 3101}, // rank()
			{Function: 3102}, // dense_rank()
		})
		o.OrderBy = []window.OrderKey{{Column: 0, InputCollation: builtin.CollationEnUSICU}}
		input := newSource(t, o.InputLayouts, [][]model.Value{
			{model.StringVal("a")},
			{model.StringVal("B")},
			{model.StringVal("c")},
		})
		assertRows(t, open(t, input, o), [][]model.Value{
			{iv(1), iv(1)},
			{iv(2), iv(2)},
			{iv(3), iv(3)},
		})
		released(t, q, dir)
	})

	t.Run("case-insensitive ICU collation forms equal peer groups", func(t *testing.T) {
		q, dir := query(t, false)
		// Column carries C collation (950), where "A" < "a" (distinct and reversed from ["a", "A"]).
		// OrderKey overrides with und-u-ks-level2 (CI), where "a" and "A" are equal peers before "b".
		o := options(t, q, []model.TypeLayout{text}, []model.TypeLayout{int8, int8}, []window.Call{
			{Function: 3101}, // rank()
			{Function: 3102}, // dense_rank()
		})
		o.OrderBy = []window.OrderKey{{Column: 0, InputCollation: builtin.CollationUndCI}}
		input := newSource(t, o.InputLayouts, [][]model.Value{
			{model.StringVal("a")},
			{model.StringVal("A")},
			{model.StringVal("b")},
		})
		assertRows(t, open(t, input, o), [][]model.Value{
			{iv(1), iv(1)},
			{iv(1), iv(1)},
			{iv(3), iv(2)},
		})
		released(t, q, dir)
	})
}

func TestWindowPolymorphicAndThreeArgUDA(t *testing.T) {
	anyElement := model.TypeLayout{Type: model.Type{ID: 2283, Modifier: -1, Storage: model.TypeAny}}
	const polyAggID, polySfuncID model.FunctionID = 910001, 910002
	const wideAggID, wideSfuncID model.FunctionID = 910011, 910012

	resolver := &testWindowUDAResolver{
		aggregates: map[model.FunctionID]aggregate.AggregateMetadata{
			polyAggID: {
				Arguments:        []model.TypeLayout{anyElement},
				Result:           anyElement,
				Transition:       polySfuncID,
				TransitionLayout: anyElement,
			},
			wideAggID: {
				Arguments:        []model.TypeLayout{int8, int8, int8},
				Result:           int8,
				Transition:       wideSfuncID,
				TransitionLayout: int8,
				HasInitialValue:  true,
				InitialValue:     "0",
			},
		},
		functions: map[model.FunctionID]expr.ScalarCall{
			polySfuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
				if args[0].IsNull || args[1].IsNull {
					return model.NullVal(model.TypeInt64), nil
				}
				return model.Int64Val(args[0].IntVal + args[1].IntVal), nil
			},
			wideSfuncID: func(_ context.Context, args []model.Value, _ builtin.CallBudget) (model.Value, error) {
				return model.Int64Val(args[0].IntVal + args[1].IntVal + args[2].IntVal + args[3].IntVal), nil
			},
		},
		strict: map[model.FunctionID]bool{
			polySfuncID: true,
			wideSfuncID: true,
		},
		initials: map[string]model.Value{
			"0": model.Int64Val(0),
		},
	}

	t.Run("polymorphic anyelement UDA over concrete int4", func(t *testing.T) {
		q, dir := query(t, false)
		o := options(t, q, []model.TypeLayout{int8, int4}, []model.TypeLayout{int4}, []window.Call{
			{Function: polyAggID, Arguments: []int{1}},
		})
		o.OrderBy = []window.OrderKey{{Column: 0}}
		o.Frame = ir.Frame{Mode: ir.RowsFrame, Start: ir.FrameBound{Kind: ir.UnboundedPreceding}, End: ir.FrameBound{Kind: ir.CurrentRow}}
		o.Aggregates = resolver
		if err := window.CheckSupport(t.Context(), o); err != nil {
			t.Fatalf("CheckSupport polymorphic UDA: %v", err)
		}
		input := newSource(t, o.InputLayouts, [][]model.Value{
			{iv(1), null()},
			{iv(2), iv(10)},
			{iv(3), iv(25)},
		})
		assertRows(t, open(t, input, o), [][]model.Value{
			{null()},
			{iv(10)},
			{iv(35)},
		})
		released(t, q, dir)
	})

	t.Run("three-argument UDA window function", func(t *testing.T) {
		q, dir := query(t, false)
		o := options(t, q, []model.TypeLayout{int8, int8, int8}, []model.TypeLayout{int8}, []window.Call{
			{Function: wideAggID, Arguments: []int{0, 1, 2}},
		})
		o.OrderBy = []window.OrderKey{{Column: 0}}
		o.Frame = ir.Frame{Mode: ir.RowsFrame, Start: ir.FrameBound{Kind: ir.UnboundedPreceding}, End: ir.FrameBound{Kind: ir.CurrentRow}}
		o.Aggregates = resolver
		if err := window.CheckSupport(t.Context(), o); err != nil {
			t.Fatalf("CheckSupport 3-arg UDA: %v", err)
		}
		input := newSource(t, o.InputLayouts, [][]model.Value{
			{iv(1), iv(2), iv(3)},
			{iv(4), iv(5), iv(6)},
		})
		assertRows(t, open(t, input, o), [][]model.Value{
			{iv(6)},
			{iv(21)},
		})
		released(t, q, dir)
	})
}
