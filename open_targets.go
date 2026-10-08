package supersql

import (
	"context"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/controlplane/schema"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/query/catalogrel"
	"github.com/gosuda/supersql-alpha/internal/query/exec"
)

// newStackMutationTargets resolves one physical mutation target from the current
// catalog. It is the production replacement for the per-fixture target maps:
// the descriptor comes from a certified current read and the expansion from the
// same index policy provider that owns every published index.
type newStackMutationTargets struct {
	descriptors *catalog.CurrentDescriptors
	policies    *schema.IndexPolicyProvider
}

func (targets newStackMutationTargets) ResolveMutationTarget(ctx context.Context, ref storage.ObjectRef) (exec.MutationTarget, error) {
	if err := ctx.Err(); err != nil {
		return exec.MutationTarget{}, err
	}
	if targets.descriptors == nil || targets.policies == nil {
		return exec.MutationTarget{}, storage.ErrInvalidTarget
	}
	descriptor, err := targets.descriptors.Descriptor(ctx, ref.ObjectID)
	if err != nil {
		return exec.MutationTarget{}, err
	}
	policy, err := targets.policies.TablePolicy(ctx, ref)
	if err != nil {
		return exec.MutationTarget{}, err
	}
	return exec.MutationTarget{Descriptor: descriptor, Expansion: policy.Indexes}, nil
}

// newStackSQLMetadata reports the SQL feature/standards inventory of this build.
// The native catalog publishes no feature inventory of its own, so the honest
// answer is an empty one; the information_schema views that consume it stay
// queryable and report no rows rather than fabricating claims.
type newStackSQLMetadata struct{}

func (newStackSQLMetadata) CatalogFeatures(ctx context.Context) ([]catalogrel.SQLFeature, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, nil
}

func (newStackSQLMetadata) CatalogSQLParts(ctx context.Context) ([]catalogrel.SQLPart, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, nil
}

func (newStackSQLMetadata) CatalogSQLSizing(ctx context.Context) ([]catalogrel.SQLSizing, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, nil
}

var (
	_ exec.MutationTargets       = newStackMutationTargets{}
	_ catalogrel.FeatureSource   = newStackSQLMetadata{}
	_ catalogrel.StandardsSource = newStackSQLMetadata{}
)
