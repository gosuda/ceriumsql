package projectset_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/exec/projectset"
)

type singleRowInput struct {
	sent bool
}

func (s *singleRowInput) Next(_ context.Context, out *columnar.Batch) error {
	out.Reset()
	if s.sent {
		return io.EOF
	}
	s.sent = true
	out.Columns = append(out.Columns, columnar.Vector{Type: model.Type{ID: 20, Storage: model.TypeInt64}, Length: 1, Int64: []int64{1}})
	out.Length = 1
	return nil
}

func (s *singleRowInput) Close() error { return nil }

type blockingRowSourcePlan struct {
	entered chan struct{}
}

func (p *blockingRowSourcePlan) OwnedBytes() uint64 { return 64 }

func (p *blockingRowSourcePlan) Open(ctx context.Context, _ []model.Value, _ builtin.RowSourceOptions) (builtin.RowSourceIterator, error) {
	close(p.entered)
	<-ctx.Done()
	return nil, context.Cause(ctx)
}

func TestProjectSetOpenOuterHonorsNextContextCancellation(t *testing.T) {
	pool, err := runtime.NewPool(runtime.PoolConfig{Parallelism: 1, QueueCapacity: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	budget, err := runtime.NewBudget(4<<20, 64)
	if err != nil {
		t.Fatal(err)
	}
	query, err := runtime.NewQuery(t.Context(), pool, budget, nil, runtime.QueryConfig{WorkBytes: 1 << 20, OutputBytes: 1 << 20, SpillMode: runtime.SpillDisabled})
	if err != nil {
		t.Fatal(err)
	}
	defer query.Close()

	plan := &blockingRowSourcePlan{entered: make(chan struct{})}
	intLayout := model.TypeLayout{Type: model.Type{ID: 20, Storage: model.TypeInt64}}
	cursor, err := projectset.New(t.Context(), projectset.Options{
		Input:      &singleRowInput{},
		Sources:    []projectset.Source{{Rows: plan, Result: intLayout, Output: 0}},
		Output:     []model.TypeLayout{intLayout},
		Query:      query,
		BatchRows:  4,
		BatchBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close()

	callCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		var batch columnar.Batch
		done <- cursor.Next(callCtx, &batch)
	}()
	<-plan.entered
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Next with canceled context = %v, want context.Canceled", err)
	}
}
