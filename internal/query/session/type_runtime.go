package session

import (
	"context"
	"crypto/sha256"
	"slices"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/controlplane/schema"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/bind"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/exec/expr"
	"github.com/gosuda/supersql-alpha/internal/query/procedural"
)

type DeclaredTypeRuntimeOptions struct {
	Descriptors model.DescriptorLimits
	Expressions ColumnExpressionOptions
	Routines    procedural.Limits
}

// sessionTypeResolver delegates declared-type lookups to the runtime pinned by
// the session's active statement. The transaction key encoder holds it so row
// keys, index keys, and dependency spans resolve enum, domain, and composite
// layouts against the same snapshot the statement bound.
type sessionTypeResolver struct {
	owner *Transactions
}

func (r *sessionTypeResolver) ResolveType(id model.TypeID) (*builtin.ResolvedType, bool) {
	if r == nil || r.owner == nil || r.owner.statementTypes == nil {
		return nil, false
	}
	return r.owner.statementTypes.ResolveType(id)
}

func (r *sessionTypeResolver) SemanticFingerprint() [sha256.Size]byte {
	if r == nil || r.owner == nil || r.owner.statementTypes == nil {
		return [sha256.Size]byte{}
	}
	return r.owner.statementTypes.SemanticFingerprint()
}

// KeyEncoder is the session's statement-pinned key encoder. It resolves
// declared types through the runtime the active statement installed, so it is
// safe to capture for snapshot-scoped planning collaborators.
func (transactions *Transactions) KeyEncoder() storage.KeyEncoder {
	if transactions == nil {
		return nil
	}
	return transactions.options.KeyEncoder
}

// activateDeclaredTypes pins declared-type resolution for the statement to its
// own snapshot. Statement bodies that bind or admit keys outside the prepared
// pipeline call it once their catalog snapshot exists; the session key encoder
// delegates to it for every subsequent encode in the statement.
func (transactions *Transactions) activateDeclaredTypes(ctx context.Context, snapshot *catalog.CatalogSnapshot, builtins builtin.ResolveOptions) error {
	if transactions == nil || transactions.typeRuntime == nil {
		return nil
	}
	options := *transactions.typeRuntime
	options.Expressions.Builtin = builtins
	if options.Expressions.Builtin.InformationSchemaTypes == nil {
		options.Expressions.Builtin.InformationSchemaTypes = transactions.typeRuntime.Expressions.Builtin.InformationSchemaTypes
	}
	if options.Expressions.Builtin.InformationSchemaFunctions == nil {
		options.Expressions.Builtin.InformationSchemaFunctions = transactions.typeRuntime.Expressions.Builtin.InformationSchemaFunctions
	}
	types, err := NewDeclaredTypeRuntime(ctx, snapshot, options)
	if err != nil {
		return err
	}
	transactions.statementTypes = types
	return nil
}

// NewDeclaredTypeKeyEncoderFactory pins key semantics to each policy snapshot.
func NewDeclaredTypeKeyEncoderFactory(base *builtin.KeyEncoder, options DeclaredTypeRuntimeOptions) (schema.KeyEncoderFactory, error) {
	if base == nil {
		return nil, errPreparedInvocation
	}
	if err := options.Descriptors.Validate(); err != nil {
		return nil, err
	}
	return func(ctx context.Context, snapshot *catalog.CatalogSnapshot) (schema.KeyCodec, error) {
		types, err := NewDeclaredTypeRuntime(ctx, snapshot, options)
		if err != nil {
			return nil, err
		}
		resolvers := options.Expressions.Builtin
		resolvers.Types = types
		return base.WithResolveOptions(resolvers), nil
	}, nil
}

func NewDeclaredTypeRuntime(ctx context.Context, snapshot *catalog.CatalogSnapshot, options DeclaredTypeRuntimeOptions) (builtin.TypeResolver, error) {
	return newDeclaredTypeRuntime(ctx, snapshot, options, nil)
}

func NewDeclaredTypeRuntimeWithUpdates(ctx context.Context, snapshot *catalog.CatalogSnapshot, options DeclaredTypeRuntimeOptions, updates []catalog.TypeUpdate) (builtin.TypeResolver, error) {
	replacements := make(map[model.ObjectID]*model.Descriptor, len(updates))
	for _, update := range updates {
		if update.Base == nil || update.Next == nil || update.Base.ID() != update.Next.ID() {
			return nil, model.ErrInvalidDescriptor
		}
		if update.Next.Kind() == model.ObjectType {
			replacements[update.Base.ID()] = update.Next
		}
	}
	return newDeclaredTypeRuntime(ctx, snapshot, options, replacements)
}

func newDeclaredTypeRuntime(ctx context.Context, snapshot *catalog.CatalogSnapshot, options DeclaredTypeRuntimeOptions, replacements map[model.ObjectID]*model.Descriptor) (builtin.TypeResolver, error) {
	if snapshot == nil {
		return nil, errPreparedInvocation
	}
	if err := options.Descriptors.Validate(); err != nil {
		return nil, err
	}
	definitions := make([]builtin.TypeDefinition, 0, min(options.Descriptors.MaxItems, 64))
	if err := snapshot.ScanNamespace(ctx, 0, model.ObjectSchema, func(schema catalog.PublishedDescriptor) error {
		_ = snapshot.ScanNamespaceReferences(ctx, schema.Descriptor.ID(), model.ObjectType, func(reference catalog.NamespaceReference) error {
			return nil
		})
		return snapshot.ScanNamespace(ctx, schema.Descriptor.ID(), model.ObjectType, func(published catalog.PublishedDescriptor) error {
			if len(definitions) == options.Descriptors.MaxItems {
				return &model.Error{Code: "54000", Message: "declared type descriptor limit exceeded"}
			}
			descriptor := published.Descriptor
			committed := published.PublishedAt != 0
			if replacement := replacements[descriptor.ID()]; replacement != nil {
				descriptor = replacement
				committed = false
			}
			definitions = append(definitions, builtin.TypeDefinition{Descriptor: descriptor, Published: committed})
			return nil
		})
	}); err != nil {
		return nil, err
	}
	routines, err := declaredTypeRoutineResolver(ctx, snapshot, definitions, options)
	if err != nil {
		return nil, err
	}
	options.Expressions.Functions = routines
	compiler := &declaredTypeCompiler{snapshot: snapshot, options: options}
	resolver, err := builtin.NewDeclaredTypeResolver(ctx, definitions, compiler, options.Descriptors)
	if err != nil {
	}
	return resolver, err
}

func declaredTypeRoutineResolver(ctx context.Context, snapshot *catalog.CatalogSnapshot, types []builtin.TypeDefinition, options DeclaredTypeRuntimeOptions) (expr.Resolver, error) {
	objects := make(map[model.ObjectID]struct{})
	queue := make([]model.ObjectID, 0, min(options.Descriptors.MaxItems, 64))
	appendObject := func(object model.ObjectID) error {
		if object == 0 {
			return nil
		}
		if _, exists := objects[object]; exists {
			return nil
		}
		if len(objects) == options.Descriptors.MaxItems {
			return &model.Error{Code: "54000", Message: "declared type routine dependency limit exceeded"}
		}
		objects[object] = struct{}{}
		queue = append(queue, object)
		return nil
	}
	for _, definition := range types {
		spec, err := definition.Descriptor.SpecWithin(ctx, options.Descriptors)
		if err != nil {
			return nil, err
		}
		for _, dependency := range spec.Dependencies {
			if err := appendObject(dependency.Object); err != nil {
				return nil, err
			}
		}
	}
	slices.Sort(queue)
	definitions := make([]procedural.Definition, 0, len(queue))
	for cursor := 0; cursor < len(queue); cursor++ {
		published, err := snapshot.Descriptor(ctx, queue[cursor])
		if err != nil {
			return nil, err
		}
		if published.Descriptor.Kind() != model.ObjectRoutine {
			continue
		}
		spec, err := published.Descriptor.SpecWithin(ctx, options.Descriptors)
		if err != nil {
			return nil, err
		}
		if spec.Routine == nil {
			return nil, model.ErrInvalidDescriptor
		}
		definitions = append(definitions, procedural.Definition{ID: model.FunctionID(published.Descriptor.OID()), Object: published.Descriptor.ID(), Metadata: *spec.Routine})
		for _, dependency := range spec.Dependencies {
			if err := appendObject(dependency.Object); err != nil {
				return nil, err
			}
		}
	}
	if len(definitions) == 0 {
		return options.Expressions.Functions, nil
	}
	return procedural.NewResolver(ctx, definitions, options.Expressions.Functions, options.Routines)
}

type declaredTypeCompiler struct {
	snapshot *catalog.CatalogSnapshot
	options  DeclaredTypeRuntimeOptions
}

func (c *declaredTypeCompiler) InformationSchemaTypeResolver() builtin.InformationSchemaTypeResolver {
	if c == nil {
		return nil
	}
	return c.options.Expressions.Builtin.InformationSchemaTypes
}

func (c *declaredTypeCompiler) CompileDomainCheck(ctx context.Context, types builtin.TypeResolver, domain *model.Descriptor, constraint model.ConstraintDescriptor, base model.TypeLayout) (builtin.TypeScalarCall, error) {
	if domain == nil || constraint.ID == 0 || constraint.Expression == nil {
		return nil, model.ErrInvalidDescriptor
	}
	options := c.options.Expressions
	options.Builtin.Types = types
	compiler, err := NewColumnExpressionCompiler(c.snapshot, options)
	if err != nil {
		return nil, err
	}
	binding, err := bind.BindDomainCheck(ctx, constraint.Expression, domain.ID(), constraint.ID, base, c.snapshot, options.Binding)
	if err != nil {
		return nil, err
	}
	columns := []storage.ColumnLayout{{ID: 1, Type: base.Type, Children: base.Children, Nullable: true}}
	program, err := compiler.compile(ctx, binding, columns, columnCheck)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, arguments []model.Value, budget builtin.CallBudget) (model.Value, error) {
		if len(arguments) != 1 || arguments[0].Type != base.Type.Storage {
			return model.Value{}, &model.Error{Code: "42804", Message: "domain CHECK value differs from its base type"}
		}
		result, err := program.evaluateWithin(ctx, arguments, budget)
		if err != nil {
			return model.Value{}, err
		}
		if result.IsNull || result.Type == model.TypeBoolean {
			return result, nil
		}
		return model.Value{}, &model.Error{Code: "42804", Message: "domain CHECK returned a non-boolean value"}
	}, nil
}

func (c *declaredTypeCompiler) ResolveTypeFunction(ctx context.Context, types builtin.TypeResolver, object model.ObjectID, id model.FunctionID, arguments []model.TypeLayout, result model.TypeLayout) (builtin.TypeScalarCall, error) {
	options := c.options.Expressions.Builtin
	options.Types = types
	if object == 0 {
		callable, err := builtin.ResolveTyped(ctx, id, arguments, result, options, c.options.Expressions.Evaluation.MaxBytes)
		if err != nil {
			return nil, err
		}
		return callable.Call, nil
	}
	published, err := c.snapshot.Descriptor(ctx, object)
	if err != nil {
		return nil, err
	}
	descriptor := published.Descriptor
	if descriptor.Kind() != model.ObjectRoutine || model.FunctionID(descriptor.OID()) != id {
		return nil, model.ErrInvalidDescriptor
	}
	spec, err := descriptor.SpecWithin(ctx, c.options.Descriptors)
	if err != nil {
		return nil, err
	}
	if spec.Routine == nil || c.options.Expressions.Functions == nil {
		return nil, &model.Error{Code: "42883", Message: "range support routine is unavailable in the pinned runtime"}
	}
	call, err := c.options.Expressions.Functions.Resolve(expr.Function{ID: id, Arguments: arguments, Result: result, Strict: spec.Routine.Strict})
	if err != nil {
		return nil, err
	}
	return builtin.TypeScalarCall(call), nil
}
