package schema

import (
	"context"
	"errors"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/dataplane/txn"
	"github.com/gosuda/supersql-alpha/internal/model"
)

type tablePolicyBinding struct {
	target     storage.ObjectRef
	normalizer *txn.RowNormalizer
	fallback   txn.MutationResolver
}

func (r tablePolicyBinding) ResolveMutation(ctx context.Context, target storage.ObjectRef) (*txn.RowNormalizer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if target == r.target {
		return r.normalizer, nil
	}
	return r.fallback.ResolveMutation(ctx, target)
}
func (p *IndexPolicyProvider) tableNormalizer(ctx context.Context, snapshot *catalog.CatalogSnapshot, descriptor *model.Descriptor) (*txn.RowNormalizer, error) {
	encoder, err := p.keyEncoder(ctx, snapshot)
	if err != nil {
		return nil, err
	}
	var expressions ColumnExpressions
	if p.columns != nil {
		expressions, err = p.columns(ctx, snapshot)
		if err != nil {
			return nil, err
		}
		if mutationPolicyNil(expressions) {
			return nil, errColumnExpressions
		}
	}
	return NewTablePolicy(ctx, TablePolicyOptions{Descriptor: descriptor, Encoder: encoder, Expressions: expressions, MetadataBytes: p.limits.MetadataBytes, RowBytes: p.limits.EntryBytes, MaxColumns: p.limits.MaxColumns})
}

// ResolveMutation compiles only the requested target. Transaction target caching
// owns its bounded retention; the provider maintains a bounded CatalogReadIdentity
// cache and reuses any ReadView attached via catalog.WithReadView.
// The caller holds schema intent through transaction completion.
func (p *IndexPolicyProvider) ResolveMutation(ctx context.Context, target storage.ObjectRef) (*txn.RowNormalizer, error) {
	return p.ResolveMutationFromView(ctx, nil, target)
}

// ResolveMutationFromView resolves target using the caller-owned view without
// certifying a new CurrentReadView fence. If view is nil, it falls back to any
// ReadView attached via catalog.WithReadView or p.views.CurrentReadView.
func (p *IndexPolicyProvider) ResolveMutationFromView(ctx context.Context, borrowed txn.ReadView, target storage.ObjectRef) (normalizer *txn.RowNormalizer, err error) {
	if p == nil {
		return nil, errIndexPolicyOptions
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := target.Validate(); err != nil {
		return nil, errors.Join(errMutationDescriptorChanged, err)
	}
	for _, internal := range p.internal {
		if internal.ObjectID != target.ObjectID {
			continue
		}
		if internal != target {
			return nil, errMutationDescriptorChanged
		}
		return p.base.ResolveMutation(ctx, target)
	}
	if mutationPolicyNil(borrowed) {
		borrowed = catalog.ReadViewFromContext(ctx)
	}
	var view txn.ReadView
	ownsView := false
	if !mutationPolicyNil(borrowed) {
		view = borrowed
	} else {
		view, err = p.views.CurrentReadView(ctx)
		if err != nil {
			return nil, err
		}
		ownsView = true
	}
	defer func() {
		if ownsView {
			err = errors.Join(err, view.Close())
		}
	}()
	snapshot, err := p.catalog.Snapshot(view, view.Timestamp(), catalog.BorrowReader)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, snapshot.Close()) }()
	var cacheKey normalizerCacheKey
	canCache := false
	if !isDependencyCheckedView(view) {
		if live, fixed, version, ok := policyIdentityKey(snapshot.CatalogIdentity()); ok {
			cacheKey = normalizerCacheKey{live: live, fixed: fixed, version: version, target: target}
			canCache = true
			if cached, hit := p.policyCache.lookupNormalizer(cacheKey); hit {
				return cached, nil
			}
		}
	}
	published, err := snapshot.Descriptor(ctx, target.ObjectID)
	if err != nil {
		return nil, errors.Join(errMutationDescriptorChanged, err)
	}
	descriptor := published.Descriptor
	if err := validateMutationDescriptor(descriptor, target); err != nil {
		return nil, err
	}
	if tableShapedKind(descriptor.Kind()) {
		result, err := p.tableNormalizer(ctx, snapshot, descriptor)
		if err == nil && canCache {
			p.policyCache.storeNormalizer(cacheKey, result)
		}
		return result, err
	}
	spec, err := descriptor.SpecWithin(ctx, model.DescriptorLimits{MaxBytes: p.limits.MetadataBytes, MaxItems: metadataMaxItems(p.limits.MetadataBytes), MaxDepth: 64})
	if err != nil {
		return nil, err
	}
	table, err := snapshot.Descriptor(ctx, spec.Index.Table)
	if err != nil {
		return nil, err
	}
	if table.Descriptor.State() != model.StatePublic {
		return nil, errMutationDescriptorChanged
	}
	encoder, err := p.keyEncoder(ctx, snapshot)
	if err != nil {
		return nil, err
	}
	var expressions IndexExpressions
	if p.expressions != nil {
		expressions, err = p.expressions(ctx, snapshot)
		if err != nil {
			return nil, err
		}
		if mutationPolicyNil(expressions) {
			return nil, errIndexPolicyOptions
		}
	}
	var columnExpressions ColumnExpressions
	if p.columns != nil {
		columnExpressions, err = p.columns(ctx, snapshot)
		if err != nil {
			return nil, err
		}
		if mutationPolicyNil(columnExpressions) {
			return nil, errColumnExpressions
		}
	}
	plan, err := NewIndexPlan(ctx, table.Descriptor, descriptor, encoder, combineIndexAndColumnExpressions(expressions, columnExpressions), p.limits)
	if err != nil {
		return nil, err
	}
	budget := indexSetBudget{remaining: p.limits.MetadataBytes}
	binding, err := newIndexBinding(ctx, plan, p.limits, &budget)
	if err != nil {
		return nil, err
	}
	if canCache {
		p.policyCache.storeNormalizer(cacheKey, binding.normalizer)
	}
	return binding.normalizer, nil
}
