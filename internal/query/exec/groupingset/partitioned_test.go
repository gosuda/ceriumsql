package groupingset_test

import (
	"context"
	"errors"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/exec/aggregate"
	"github.com/gosuda/supersql-alpha/internal/query/exec/groupingset"
)

type trackingDirectEvaluator struct {
	closed int
}

func (e *trackingDirectEvaluator) Evaluate(_ context.Context, _ []model.Value, _ []int, out []model.Value) error {
	for i := range out {
		out[i] = model.Float64Val(0.5)
	}
	return nil
}

func (e *trackingDirectEvaluator) Close() error {
	e.closed++
	return nil
}

type partitionedSource struct {
	*source
	partition uint32
}

func (s *partitionedSource) Partition() uint32 { return s.partition }

func partitionedOptionsWithDirect(t *testing.T) (groupingset.Options, *partitionedSource, *trackingDirectEvaluator, string) {
	t.Helper()
	options, input, dir := setup(t)
	float8 := model.TypeLayout{Type: model.Type{ID: 701, Storage: model.TypeFloat64}}
	eval := &trackingDirectEvaluator{}
	options.Aggregate.InputLayouts = []model.TypeLayout{int4, int4}
	options.Aggregate.OutputLayouts = []model.TypeLayout{int4, int4, int4}
	options.Aggregate.GroupColumns = []int{0, 1}
	options.Aggregate.Calls = []aggregate.Call{{
		Function:        3972, // percentile_disc
		Arguments:       []int{1},
		DirectLayouts:   []model.TypeLayout{float8},
		DirectEvaluator: eval,
		OrderBy:         []aggregate.OrderKey{{Column: 1}},
	}}
	options.Aggregate.OwnDirectEvaluators = true
	options.Sets = [][]uint32{{0, 1}, {0}}
	options.Groupings = nil
	return options, &partitionedSource{source: input}, eval, dir
}

func TestPartitionedCheckSupportDoesNotCloseCallerDirectEvaluators(t *testing.T) {
	for _, valid := range []bool{true, false} {
		name := "valid"
		if !valid {
			name = "invalid"
		}
		t.Run(name, func(t *testing.T) {
			options, _, eval, dir := partitionedOptionsWithDirect(t)
			partitioning := aggregate.Partitioning{Count: 2, KeyIndices: []int{0}}
			if !valid {
				// Invalid partitioning count fails inside inspectPartitioned.
				partitioning.Count = 1
			}
			err := groupingset.CheckPartitionedSupport(t.Context(), partitioning, options)
			if valid && err != nil {
				t.Fatalf("CheckPartitionedSupport valid error=%v", err)
			}
			if !valid && err == nil {
				t.Fatal("CheckPartitionedSupport invalid unexpectedly succeeded")
			}
			if eval.closed != 0 {
				t.Fatalf("CheckPartitionedSupport closed caller evaluator %d times, want 0", eval.closed)
			}
			released(t, options.Aggregate.Query, dir)
		})
	}
}

func TestPartitionedNewClosesDirectEvaluatorsOnAllErrors(t *testing.T) {
	t.Run("nil input", func(t *testing.T) {
		options, _, eval, dir := partitionedOptionsWithDirect(t)
		c, err := groupingset.NewPartitioned(t.Context(), nil, aggregate.Partitioning{Count: 2, KeyIndices: []int{0}}, options)
		if c != nil || !errors.Is(err, runtime.ErrInvalidConfig) {
			t.Fatalf("NewPartitioned(nil) = %v, %v; want ErrInvalidConfig", c, err)
		}
		if eval.closed != 1 {
			t.Fatalf("evaluator closed=%d, want 1", eval.closed)
		}
		released(t, options.Aggregate.Query, dir)
	})

	t.Run("inspectPartitioned error", func(t *testing.T) {
		options, input, eval, dir := partitionedOptionsWithDirect(t)
		// Grouping set omits distribution key 0 -> inspectPartitioned returns 0A000.
		options.Sets = [][]uint32{{1}}
		c, err := groupingset.NewPartitioned(t.Context(), input, aggregate.Partitioning{Count: 2, KeyIndices: []int{0}}, options)
		if c != nil || err == nil {
			t.Fatalf("NewPartitioned invalid set = %v, %v; want error", c, err)
		}
		if eval.closed != 1 {
			t.Fatalf("evaluator closed=%d, want 1", eval.closed)
		}
		if !input.closed {
			t.Fatal("input was not closed on inspectPartitioned error")
		}
		released(t, options.Aggregate.Query, dir)
	})

	t.Run("work memory Reserve error", func(t *testing.T) {
		options, input, eval, dir := partitionedOptionsWithDirect(t)
		// Pin almost all query work memory so Reserve(plan.owned) fails with ErrBudget.
		pin, err := options.Aggregate.Query.Allocator(runtime.WorkMemory).Reserve(96<<20 - 1)
		if err != nil {
			t.Fatal(err)
		}
		c, err := groupingset.NewPartitioned(t.Context(), input, aggregate.Partitioning{Count: 2, KeyIndices: []int{0}}, options)
		pin.Release()
		if c != nil || !errors.Is(err, runtime.ErrBudget) {
			t.Fatalf("NewPartitioned under exhausted work budget = %v, %v; want ErrBudget", c, err)
		}
		if eval.closed != 1 {
			t.Fatalf("evaluator closed=%d, want 1", eval.closed)
		}
		if !input.closed {
			t.Fatal("input was not closed on Reserve error")
		}
		released(t, options.Aggregate.Query, dir)
	})
}
