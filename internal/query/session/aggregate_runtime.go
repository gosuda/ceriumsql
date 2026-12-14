package session

import (
	"context"
	"errors"
	"sync"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	exaggregate "github.com/gosuda/supersql-alpha/internal/query/exec/aggregate"
	"github.com/gosuda/supersql-alpha/internal/query/exec/expr"
)

const defaultAggregateInitBudget = 1 << 20

// aggregateRuntime resolves SQL-defined aggregates and their support routines
// against one catalog snapshot. It implements exaggregate.AggregateResolver, so
// the executor can run a declared aggregate without importing the catalog
// encoding.
//
// The snapshot is borrowed: the frame that owns it outlives every plan built
// from it, which is the same lifetime the relation and sequence runtimes rely on.
type aggregateRuntime struct {
	ctx       context.Context
	snapshot  *catalog.CatalogSnapshot
	functions expr.Resolver
	builtin   builtin.ResolveOptions
	maxOutput int64
	maxMemory uint64

	mu     sync.Mutex
	strict map[model.FunctionID]bool
}

// newAggregateRuntime builds the resolver for one capability frame.
func newAggregateRuntime(ctx context.Context, snapshot *catalog.CatalogSnapshot, functions expr.Resolver, builtins builtin.ResolveOptions, maxOutput int64, maxMemory uint64) *aggregateRuntime {
	return &aggregateRuntime{
		ctx:       ctx,
		snapshot:  snapshot,
		functions: functions,
		builtin:   builtins,
		maxOutput: maxOutput,
		maxMemory: maxMemory,
	}
}

// ResolveAggregate returns the declaration of one SQL-defined aggregate.
// A pinned aggregate identity is reported as absent so the builtin inventory
// remains the single source of truth for builtins.
func (r *aggregateRuntime) ResolveAggregate(ctx context.Context, function model.FunctionID) (exaggregate.AggregateMetadata, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return exaggregate.AggregateMetadata{}, false, err
		}
	}
	if r == nil || r.snapshot == nil {
		return exaggregate.AggregateMetadata{}, false, nil
	}
	if _, pinned := builtin.LookupSignature(function); pinned {
		return exaggregate.AggregateMetadata{}, false, nil
	}
	descriptor, err := r.snapshot.ResolveOID(ctx, model.OID(function))
	if errors.Is(err, catalog.ErrUnknownObject) {
		return exaggregate.AggregateMetadata{}, false, nil
	}
	if err != nil {
		return exaggregate.AggregateMetadata{}, false, err
	}
	if descriptor.Descriptor == nil {
		return exaggregate.AggregateMetadata{}, false, nil
	}
	metadata, ok := descriptor.Descriptor.Aggregate()
	if !ok {
		return exaggregate.AggregateMetadata{}, false, nil
	}
	r.setContext(ctx)
	for _, support := range [...]model.FunctionID{metadata.Transition, metadata.Final, metadata.Combine} {
		if support == 0 {
			continue
		}
		if _, err := r.functionStrict(ctx, support); err != nil {
			return exaggregate.AggregateMetadata{}, false, err
		}
	}
	return exaggregate.AggregateMetadata{
		Owner:            metadata.Owner,
		Kind:             uint8(metadata.Kind),
		Arguments:        metadata.Arguments,
		Result:           metadata.Result,
		DirectArguments:  metadata.DirectArguments,
		Transition:       metadata.Transition,
		Final:            metadata.Final,
		Combine:          metadata.Combine,
		TransitionLayout: metadata.TransitionLayout,
		HasInitialValue:  metadata.HasInitialValue,
		InitialValue:     metadata.InitialValue,
		FinalExtra:       metadata.FinalExtra,
		FinalModify:      uint8(metadata.FinalModify),
	}, true, nil
}

// ResolveFunction resolves one support routine into an executable call through
// the procedural resolver, so the routine runs with the statement's transaction,
// capabilities, cancellation, and resource limits.
func (r *aggregateRuntime) ResolveFunction(id model.FunctionID, arguments []model.TypeLayout, result model.TypeLayout) (expr.ScalarCall, error) {
	if r == nil || r.functions == nil {
		return nil, columnar.ErrValueLayout
	}
	strict, err := r.functionStrict(r.activeContext(), id)
	if err != nil {
		return nil, err
	}
	return r.functions.Resolve(expr.Function{ID: id, Arguments: arguments, Result: result, Strict: strict})
}

func (r *aggregateRuntime) setContext(ctx context.Context) {
	if r == nil || ctx == nil {
		return
	}
	r.mu.Lock()
	r.ctx = ctx
	r.mu.Unlock()
}

func (r *aggregateRuntime) activeContext() context.Context {
	if r == nil {
		return context.Background()
	}
	r.mu.Lock()
	ctx := r.ctx
	r.mu.Unlock()
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

// functionStrict resolves routine strictness with caller context and error
// propagation, caching resolved user routines for subsequent FunctionStrict
// queries made through the errorless AggregateResolver interface.
func (r *aggregateRuntime) functionStrict(ctx context.Context, id model.FunctionID) (bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if r == nil || id == 0 {
		return false, nil
	}
	if signature, pinned := builtin.LookupSignature(id); pinned {
		return signature.Strict, nil
	}
	r.mu.Lock()
	if strict, cached := r.strict[id]; cached {
		r.mu.Unlock()
		return strict, nil
	}
	r.mu.Unlock()
	if r.snapshot == nil {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	descriptor, err := r.snapshot.ResolveOID(ctx, model.OID(id))
	if errors.Is(err, catalog.ErrUnknownObject) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if descriptor.Descriptor == nil {
		return false, nil
	}
	routine, ok := descriptor.Descriptor.Routine()
	strict := ok && routine.Strict
	r.mu.Lock()
	if r.strict == nil {
		r.strict = make(map[model.FunctionID]bool)
	}
	r.strict[id] = strict
	r.mu.Unlock()
	return strict, nil
}

// FunctionStrict reports whether a routine skips NULL inputs. The pinned
// inventory answers for builtins; a user routine answers from the cache
// pre-populated during ResolveAggregate/ResolveFunction or from its descriptor.
func (r *aggregateRuntime) FunctionStrict(id model.FunctionID) bool {
	strict, err := r.functionStrict(r.activeContext(), id)
	if err != nil {
		return false
	}
	return strict
}

// InitialValue parses a declared INITCOND into the transition state by invoking
// the state type's own input function, so the value is a real instance of that
// type rather than a textual placeholder. An empty INITCOND is a legitimate
// explicit empty string.
func (r *aggregateRuntime) InitialValue(ctx context.Context, layout model.TypeLayout, text string) (model.Value, error) {
	if err := ctx.Err(); err != nil {
		return model.Value{}, err
	}
	if layout.Type.ID == 2281 {
		// The `internal` pseudo-type has no SQL input syntax; PostgreSQL allows
		// INITCOND only for states with a textual representation, so declaring one
		// for `internal` is a declaration error rather than an empty value. Storage
		// alone cannot decide this: jsonb, uuid, and arrays share a byte storage
		// class, so the pseudo-type identity is what matters.
		return model.Value{}, &model.Error{Code: "42P13", Message: "initcond is not supported for the internal transition state"}
	}
	if err := layout.Validate(); err != nil {
		return model.Value{}, err
	}
	outputBudget, memoryBudget := r.initialValueBudgets(text)
	call, err := r.resolveInput(ctx, layout, memoryBudget)
	if err != nil {
		return model.Value{}, err
	}
	return call(ctx, []model.Value{{Type: model.TypeString, StrVal: text}}, builtin.CallBudget{OutputBytes: outputBudget, MemoryBytes: memoryBudget})
}

func (r *aggregateRuntime) initialValueBudgets(text string) (int64, uint64) {
	var outputBudget int64
	var memoryBudget uint64
	if r != nil {
		outputBudget = r.maxOutput
		memoryBudget = r.maxMemory
	}
	if outputBudget <= 0 {
		outputBudget = defaultAggregateInitBudget
		if need := int64(len(text)) + 4096; need > outputBudget {
			outputBudget = need
		}
	}
	if memoryBudget == 0 {
		memoryBudget = defaultAggregateInitBudget
		if need := uint64(len(text)) + 4096; need > memoryBudget {
			memoryBudget = need
		}
	}
	return outputBudget, memoryBudget
}

// resolveInput resolves the text input codec of the transition state type using
// the same resolver as ordinary type input, so a declared INITCOND is parsed by
// the state type's real input function (including its typmod contract) rather
// than by a hand-rolled call shape. The codec's callable and expr.ScalarCall
// share an identical underlying signature, so it converts directly.
func (r *aggregateRuntime) resolveInput(ctx context.Context, layout model.TypeLayout, maximum uint64) (expr.ScalarCall, error) {
	codec, err := builtin.ResolveTypeTextCodec(ctx, layout, r.builtin, maximum)
	if err != nil {
		return nil, err
	}
	return expr.ScalarCall(codec.Input), nil
}
