package ceriumsql

import (
	"context"
	"errors"
	"slices"
	"sync"

	"gosuda.org/ceriumsql/internal/controlplane/catalog"
	"gosuda.org/ceriumsql/internal/controlplane/schema"
	"gosuda.org/ceriumsql/internal/dataplane/storage"
	"gosuda.org/ceriumsql/internal/dataplane/txn"
	"gosuda.org/ceriumsql/internal/model"
	"gosuda.org/ceriumsql/internal/query/catalogrel"
	"gosuda.org/ceriumsql/internal/query/exec"
	"gosuda.org/ceriumsql/internal/query/exec/expr"
	exmodify "gosuda.org/ceriumsql/internal/query/exec/modify"
	"gosuda.org/ceriumsql/internal/query/session"
)

const maxCachedHierarchyTargets = 256

type hierarchyCacheKey struct {
	objectID model.ObjectID
	identity txn.CatalogReadIdentity
}

type cachedHierarchyNode struct {
	descriptor *model.Descriptor
	partExprs  []txn.ValueExpression
	children   []cachedHierarchyNode
}

type cachedHierarchyEntry struct {
	root        cachedHierarchyNode
	hasFallback bool
	fallback    cachedHierarchyNode
}

// hierarchyTargetCache memoizes immutable partition/inheritance topology and
// compiled partition expressions per (ObjectID, CatalogReadIdentity), avoiding
// full-database catalog scans on every DML while still refreshing live
// TablePolicy expansions per view so active online index jobs stay visible.
type hierarchyTargetCache struct {
	mu          sync.RWMutex
	liveVersion uint64
	entries     map[hierarchyCacheKey]cachedHierarchyEntry
	order       []hierarchyCacheKey
}

func newHierarchyTargetCache() *hierarchyTargetCache {
	return &hierarchyTargetCache{
		entries: make(map[hierarchyCacheKey]cachedHierarchyEntry),
	}
}

func isCacheableHierarchyIdentity(identity txn.CatalogReadIdentity) bool {
	if identity == (txn.CatalogReadIdentity{}) {
		return false
	}
	if identity.Overlay != 0 || identity.OverlayOwner != (model.TxnID{}) || identity.SnapshotOverlay != 0 {
		return false
	}
	return identity.Live || identity.Fixed > 0
}

func isDependencyCheckedView(view txn.ReadView) bool {
	if view == nil {
		return false
	}
	_, depChecked := view.(interface {
		ProvisionalBinding(uint64) (*model.ProvisionalBinding, error)
	})
	return depChecked
}

func hierarchyViewCacheIdentity(view txn.ReadView) (txn.CatalogReadIdentity, bool) {
	if view == nil {
		return txn.CatalogReadIdentity{}, false
	}
	// Never bypass Strict-2PL read-dependency tracking or ErrClosed checks on
	// transactional read views (matches schema.IndexPolicyProvider).
	if isDependencyCheckedView(view) {
		return txn.CatalogReadIdentity{}, false
	}
	identified, ok := view.(interface {
		CatalogIdentity() txn.CatalogReadIdentity
	})
	if !ok {
		return txn.CatalogReadIdentity{}, false
	}
	identity := identified.CatalogIdentity()
	if !isCacheableHierarchyIdentity(identity) {
		return txn.CatalogReadIdentity{}, false
	}
	return identity, true
}

func (c *hierarchyTargetCache) get(key hierarchyCacheKey) (cachedHierarchyEntry, bool) {
	if c == nil || !isCacheableHierarchyIdentity(key.identity) {
		return cachedHierarchyEntry{}, false
	}
	c.mu.RLock()
	entry, ok := c.entries[key]
	c.mu.RUnlock()
	return entry, ok
}

func (c *hierarchyTargetCache) put(key hierarchyCacheKey, entry cachedHierarchyEntry) {
	if c == nil || !isCacheableHierarchyIdentity(key.identity) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if key.identity.Live {
		if key.identity.Version < c.liveVersion {
			return
		}
		if key.identity.Version > c.liveVersion {
			c.liveVersion = key.identity.Version
			kept := c.order[:0]
			for _, k := range c.order {
				if k.identity.Live && k.identity.Version < c.liveVersion {
					delete(c.entries, k)
					continue
				}
				kept = append(kept, k)
			}
			c.order = kept
		}
	}
	if _, exists := c.entries[key]; exists {
		c.entries[key] = entry
		return
	}
	if len(c.entries) >= maxCachedHierarchyTargets && len(c.order) > 0 {
		evict := c.order[0]
		copy(c.order, c.order[1:])
		c.order = c.order[:len(c.order)-1]
		delete(c.entries, evict)
	}
	c.entries[key] = entry
	c.order = append(c.order, key)
}

// newStackMutationTargets resolves one physical mutation target from the current
// catalog. It is the production replacement for the per-fixture target maps:
// the descriptor comes from a certified current read and the expansion from the
// same index policy provider that owns every published index.
type newStackMutationTargets struct {
	database    *Catalog
	descriptors *catalog.CurrentDescriptors
	policies    *schema.IndexPolicyProvider
}

func (targets newStackMutationTargets) ResolveMutationTarget(ctx context.Context, ref storage.ObjectRef) (target exec.MutationTarget, err error) {
	if err := ctx.Err(); err != nil {
		return exec.MutationTarget{}, err
	}
	if targets.descriptors == nil || targets.policies == nil {
		return exec.MutationTarget{}, storage.ErrInvalidTarget
	}
	var view txn.ReadView
	ownsView := false
	if borrowed := catalog.ReadViewFromContext(ctx); borrowed != nil && !isDependencyCheckedView(borrowed) {
		view = borrowed
	} else if targets.database != nil && targets.database.manager != nil {
		view, err = targets.database.manager.CurrentReadView(ctx)
		if err != nil {
			return exec.MutationTarget{}, err
		}
		ownsView = true
		defer func() {
			if ownsView {
				err = errors.Join(err, view.Close())
			}
		}()
	}
	descriptor, err := targets.descriptors.DescriptorFromView(ctx, view, ref.ObjectID)
	if err != nil {
		return exec.MutationTarget{}, err
	}
	if descriptor.Kind() == model.ObjectView {
		return exec.MutationTarget{Descriptor: descriptor}.ResolveMutationTarget(ctx, ref)
	}
	policy, err := targets.policies.TablePolicyFromView(ctx, view, ref)
	if err != nil {
		return exec.MutationTarget{}, err
	}
	table, hasTable := descriptor.Table()
	needsHierarchy := hasTable && targets.database != nil && (table.PartitionStrategy != 0 || table.InheritanceChildren != 0 || len(table.Parents) != 0)
	if !needsHierarchy {
		return exec.MutationTarget{Descriptor: descriptor, Expansion: policy.Indexes}, nil
	}
	return targets.resolveHierarchyTarget(ctx, view, descriptor, policy.Indexes)
}

func (targets newStackMutationTargets) resolveHierarchyTarget(ctx context.Context, view txn.ReadView, requested *model.Descriptor, requestedExpansion exmodify.Expansion) (target exec.MutationTarget, err error) {
	identity, cacheable := hierarchyViewCacheIdentity(view)
	var entry cachedHierarchyEntry
	var hit bool
	if cacheable {
		entry, hit = targets.database.hierarchyTargets.get(hierarchyCacheKey{objectID: requested.ID(), identity: identity})
	}
	if !hit {
		ownsView := false
		if view == nil {
			view, err = targets.database.manager.CurrentReadView(ctx)
			if err != nil {
				return exec.MutationTarget{}, err
			}
			ownsView = true
			defer func() {
				if ownsView {
					err = errors.Join(err, view.Close())
				}
			}()
			identity, cacheable = hierarchyViewCacheIdentity(view)
		}
		entry, err = targets.loadHierarchyTopology(ctx, view, requested)
		if err != nil {
			return exec.MutationTarget{}, err
		}
		if cacheable {
			targets.database.hierarchyTargets.put(hierarchyCacheKey{objectID: requested.ID(), identity: identity}, entry)
		}
	}

	var materialize func(cachedHierarchyNode) (exec.MutationTarget, error)
	materialize = func(node cachedHierarchyNode) (exec.MutationTarget, error) {
		d := node.descriptor
		var exp exmodify.Expansion
		if d.ID() == requested.ID() {
			exp = requestedExpansion
		} else {
			phys := d.Physical()
			dRef := storage.ObjectRef{ObjectID: d.ID(), DescriptorVersion: d.Version(), Generation: phys.Generation, EncodingVersion: phys.EncodingVersion}
			pol, pErr := targets.policies.TablePolicyFromView(ctx, view, dRef)
			if pErr != nil {
				return exec.MutationTarget{}, pErr
			}
			exp = pol.Indexes
		}
		var childTargets []exec.MutationTarget
		if len(node.children) > 0 {
			childTargets = make([]exec.MutationTarget, 0, len(node.children))
			for _, kid := range node.children {
				ct, cErr := materialize(kid)
				if cErr != nil {
					return exec.MutationTarget{}, cErr
				}
				childTargets = append(childTargets, ct)
			}
		}
		return exec.MutationTarget{
			Descriptor:           d,
			Expansion:            exp,
			PartitionExpressions: node.partExprs,
			PartitionChildren:    childTargets,
		}, nil
	}

	rootTarget, err := materialize(entry.root)
	if err != nil {
		return exec.MutationTarget{}, err
	}
	if entry.root.descriptor.ID() == requested.ID() {
		return rootTarget, nil
	}
	// Locate requested inside rootTarget's subtree and attach PartitionRouting = &rootTarget.
	var find func(exec.MutationTarget) (exec.MutationTarget, bool)
	find = func(node exec.MutationTarget) (exec.MutationTarget, bool) {
		if node.Descriptor != nil && node.Descriptor.ID() == requested.ID() {
			node.PartitionRouting = &rootTarget
			return node, true
		}
		for _, child := range node.PartitionChildren {
			if found, ok := find(child); ok {
				return found, true
			}
		}
		return exec.MutationTarget{}, false
	}
	if found, ok := find(rootTarget); ok {
		return found, nil
	}
	if entry.hasFallback {
		reqTarget, fErr := materialize(entry.fallback)
		if fErr != nil {
			return exec.MutationTarget{}, fErr
		}
		reqTarget.PartitionRouting = &rootTarget
		return reqTarget, nil
	}
	return exec.MutationTarget{}, model.ErrInvalidDescriptor
}

func (targets newStackMutationTargets) loadHierarchyTopology(ctx context.Context, view txn.ReadView, requested *model.Descriptor) (entry cachedHierarchyEntry, err error) {
	snapshot, err := targets.database.catalog.TransactionSnapshot(view, catalog.BorrowReader)
	if err != nil {
		return cachedHierarchyEntry{}, err
	}
	defer func() { err = errors.Join(err, snapshot.Close()) }()

	allTables := make(map[model.ObjectID]*model.Descriptor)
	childrenByParent := make(map[model.ObjectID][]*model.Descriptor)
	scanErr := snapshot.ScanNamespace(ctx, 0, model.ObjectSchema, func(schemaPub catalog.PublishedDescriptor) error {
		if schemaPub.Descriptor == nil || schemaPub.Descriptor.State() != model.StatePublic {
			return nil
		}
		return snapshot.ScanNamespace(ctx, schemaPub.Descriptor.ID(), model.ObjectTable, func(pub catalog.PublishedDescriptor) error {
			d := pub.Descriptor
			if d == nil || d.State() != model.StatePublic {
				return nil
			}
			allTables[d.ID()] = d
			if tbl, ok := d.Table(); ok && (tbl.PartitionBound == nil || tbl.PartitionState == model.PartitionAttached) {
				for _, p := range tbl.Parents {
					childrenByParent[p] = append(childrenByParent[p], d)
				}
			}
			return nil
		})
	})
	if scanErr != nil {
		return cachedHierarchyEntry{}, scanErr
	}
	for parentID := range childrenByParent {
		slices.SortFunc(childrenByParent[parentID], func(a, b *model.Descriptor) int {
			if a.ID() < b.ID() {
				return -1
			}
			if a.ID() > b.ID() {
				return 1
			}
			return 0
		})
	}

	// Find partition root if requested is an attached partition.
	rootDesc := requested
	seenUp := map[model.ObjectID]bool{rootDesc.ID(): true}
	for {
		tbl, ok := rootDesc.Table()
		if !ok || tbl.PartitionBound == nil || tbl.PartitionState != model.PartitionAttached || len(tbl.Parents) != 1 {
			break
		}
		parentDesc := allTables[tbl.Parents[0]]
		if parentDesc == nil || seenUp[parentDesc.ID()] {
			break
		}
		seenUp[parentDesc.ID()] = true
		rootDesc = parentDesc
	}

	builtins := targets.database.settings.BuiltinOptions(defaultCollation, defaultCollation)
	runtimeOpts := *targets.database.typeRuntimeOptions(builtins)
	types, typeErr := targets.database.declaredTypes.Runtime(ctx, snapshot, runtimeOpts)
	if typeErr != nil {
		return cachedHierarchyEntry{}, typeErr
	}
	resolved := runtimeOpts.Expressions.Builtin
	resolved.Types = types
	compiler, err := session.NewIndexExpressionCompiler(snapshot, session.IndexExpressionOptions{
		Binding:     targets.database.irLimits(),
		Evaluation:  expr.DefaultLimits(),
		InputBytes:  1 << 20,
		ResultBytes: 1 << 20,
		Builtin:     resolved,
	})
	if err != nil {
		return cachedHierarchyEntry{}, err
	}

	var build func(*model.Descriptor) (cachedHierarchyNode, error)
	visiting := make(map[model.ObjectID]bool)
	containsRequested := false
	build = func(d *model.Descriptor) (cachedHierarchyNode, error) {
		if visiting[d.ID()] {
			return cachedHierarchyNode{}, model.ErrInvalidDescriptor
		}
		visiting[d.ID()] = true
		defer delete(visiting, d.ID())
		if d.ID() == requested.ID() {
			containsRequested = true
		}

		var partExprs []txn.ValueExpression
		if tbl, ok := d.Table(); ok && tbl.PartitionStrategy != 0 {
			var cErr error
			partExprs, cErr = compiler.CompilePartitionExpressions(ctx, d)
			if cErr != nil {
				return cachedHierarchyNode{}, cErr
			}
		}
		kids := childrenByParent[d.ID()]
		var childNodes []cachedHierarchyNode
		if len(kids) > 0 {
			childNodes = make([]cachedHierarchyNode, 0, len(kids))
			for _, kid := range kids {
				cn, cErr := build(kid)
				if cErr != nil {
					return cachedHierarchyNode{}, cErr
				}
				childNodes = append(childNodes, cn)
			}
		}
		return cachedHierarchyNode{
			descriptor: d,
			partExprs:  partExprs,
			children:   childNodes,
		}, nil
	}

	rootNode, err := build(rootDesc)
	if err != nil {
		return cachedHierarchyEntry{}, err
	}
	entry.root = rootNode
	if !containsRequested {
		fallbackNode, fErr := build(requested)
		if fErr != nil {
			return cachedHierarchyEntry{}, fErr
		}
		entry.hasFallback = true
		entry.fallback = fallbackNode
	}
	return entry, nil
}

// newStackSQLMetadata reports the SQL feature/standards inventory of the
// embedded_pg18 profile for information_schema.sql_features, sql_parts, and
// sql_sizing.
type newStackSQLMetadata struct{}

func int32Value(v int32) *int32 { return &v }

var (
	embeddedSQLFeatures = []catalogrel.SQLFeature{
		{ID: "B011", Name: "Embedded Ada", Supported: false},
		{ID: "B012", Name: "Embedded C", Supported: false},
		{ID: "B013", Name: "Embedded COBOL", Supported: false},
		{ID: "B014", Name: "Embedded Fortran", Supported: false},
		{ID: "B015", Name: "Embedded MUMPS", Supported: false},
		{ID: "B016", Name: "Embedded Pascal", Supported: false},
		{ID: "B017", Name: "Embedded PL/I", Supported: false},
		{ID: "E011", Name: "Numeric data types", Supported: true},
		{ID: "E011", Name: "Numeric data types", SubfeatureID: "01", SubfeatureName: "INTEGER and SMALLINT data types", Supported: true},
		{ID: "E011", Name: "Numeric data types", SubfeatureID: "02", SubfeatureName: "REAL, DOUBLE PRECISION, and FLOAT data types", Supported: true},
		{ID: "E011", Name: "Numeric data types", SubfeatureID: "03", SubfeatureName: "DECIMAL and NUMERIC data types", Supported: true},
		{ID: "E011", Name: "Numeric data types", SubfeatureID: "04", SubfeatureName: "Arithmetic operators", Supported: true},
		{ID: "E011", Name: "Numeric data types", SubfeatureID: "05", SubfeatureName: "Numeric comparison", Supported: true},
		{ID: "E011", Name: "Numeric data types", SubfeatureID: "06", SubfeatureName: "Implicit casting among the numeric data types", Supported: true},
		{ID: "E021", Name: "Character string types", Supported: true},
		{ID: "E031", Name: "Identifiers", Supported: true},
		{ID: "E051", Name: "Basic query specification", Supported: true},
		{ID: "E061", Name: "Basic predicates and search conditions", Supported: true},
		{ID: "E071", Name: "Basic query expressions", Supported: true},
		{ID: "E081", Name: "Basic Privileges", Supported: false},
		{ID: "E091", Name: "Set functions", Supported: true},
		{ID: "E101", Name: "Basic data manipulation", Supported: true},
		{ID: "E111", Name: "Single row SELECT statement", Supported: true},
		{ID: "E121", Name: "Basic cursor support", Supported: true},
		{ID: "E131", Name: "Null value support (nulls in lieu of values)", Supported: true},
		{ID: "E141", Name: "Basic integrity constraints", Supported: true},
		{ID: "E151", Name: "Transaction support", Supported: true},
		{ID: "E152", Name: "Basic SET TRANSACTION statement", Supported: true},
		{ID: "E153", Name: "Updatable queries with subqueries", Supported: true},
		{ID: "E161", Name: "SQL comments using leading double minus", Supported: true},
		{ID: "E171", Name: "SQLSTATE support", Supported: true},
		{ID: "E182", Name: "Host language binding", Supported: false},
		{ID: "F021", Name: "Basic information schema", Supported: true},
		{ID: "F031", Name: "Basic schema manipulation", Supported: true},
		{ID: "F041", Name: "Basic joined table", Supported: true},
		{ID: "F051", Name: "Basic date and time", Supported: true},
		{ID: "F081", Name: "UNION and EXCEPT in views", Supported: true},
		{ID: "F131", Name: "Grouped operations", Supported: true},
		{ID: "F201", Name: "CAST function", Supported: true},
		{ID: "F221", Name: "Explicit defaults", Supported: true},
		{ID: "F261", Name: "CASE expression", Supported: true},
		{ID: "F302", Name: "INTERSECT table operator", Supported: true},
		{ID: "F311", Name: "Schema definition statement", Supported: true},
		{ID: "F401", Name: "Extended joined table", Supported: true},
		{ID: "F471", Name: "Scalar subquery values", Supported: true},
		{ID: "F491", Name: "Constraint management", Supported: true},
		{ID: "F501", Name: "Features and conformance views", Supported: true},
		{ID: "F591", Name: "Derived tables", Supported: true},
		{ID: "F850", Name: "Top-level <order by clause> in <query expression>", Supported: true},
		{ID: "T121", Name: "WITH (excluding RECURSIVE) in query expression", Supported: true},
		{ID: "T131", Name: "Recursive query", Supported: true},
		{ID: "T321", Name: "Basic SQL-invoked routines", Supported: true},
		{ID: "T611", Name: "Elementary OLAP operations", Supported: true},
		{ID: "T631", Name: "IN predicate with one list element", Supported: true},
	}

	embeddedSQLParts = []catalogrel.SQLPart{
		{ID: "1", Name: "Framework (SQL/Framework)", Supported: false},
		{ID: "2", Name: "Foundation (SQL/Foundation)", Supported: false},
		{ID: "3", Name: "Call-Level Interface (SQL/CLI)", Supported: false},
		{ID: "4", Name: "Persistent Stored Modules (SQL/PSM)", Supported: false},
		{ID: "9", Name: "Management of External Data (SQL/MED)", Supported: false},
		{ID: "10", Name: "Object Language Bindings (SQL/OLB)", Supported: false},
		{ID: "11", Name: "Information and Definition Schemas (SQL/Schemata)", Supported: false},
		{ID: "13", Name: "Java Routines and Types (SQL/JRT)", Supported: false},
		{ID: "14", Name: "XML-Related Specifications (SQL/XML)", Supported: false},
	}

	embeddedSQLSizing = []catalogrel.SQLSizing{
		{ID: 34, Name: "MAXIMUM CATALOG NAME LENGTH", SupportedValue: int32Value(63)},
		{ID: 30, Name: "MAXIMUM COLUMN NAME LENGTH", SupportedValue: int32Value(63)},
		{ID: 97, Name: "MAXIMUM COLUMNS IN GROUP BY", SupportedValue: int32Value(0)},
		{ID: 99, Name: "MAXIMUM COLUMNS IN ORDER BY", SupportedValue: int32Value(0)},
		{ID: 100, Name: "MAXIMUM COLUMNS IN SELECT", SupportedValue: int32Value(1664)},
		{ID: 101, Name: "MAXIMUM COLUMNS IN TABLE", SupportedValue: int32Value(1600)},
		{ID: 1, Name: "MAXIMUM CONCURRENT ACTIVITIES", SupportedValue: int32Value(0)},
		{ID: 31, Name: "MAXIMUM CURSOR NAME LENGTH", SupportedValue: int32Value(63)},
		{ID: 0, Name: "MAXIMUM DRIVER CONNECTIONS", SupportedValue: nil},
		{ID: 10005, Name: "MAXIMUM IDENTIFIER LENGTH", SupportedValue: int32Value(63)},
		{ID: 32, Name: "MAXIMUM SCHEMA NAME LENGTH", SupportedValue: int32Value(63)},
		{ID: 20000, Name: "MAXIMUM STATEMENT OCTETS", SupportedValue: int32Value(0)},
		{ID: 20001, Name: "MAXIMUM STATEMENT OCTETS DATA", SupportedValue: int32Value(0)},
		{ID: 20002, Name: "MAXIMUM STATEMENT OCTETS SCHEMA", SupportedValue: int32Value(0)},
		{ID: 35, Name: "MAXIMUM TABLE NAME LENGTH", SupportedValue: int32Value(63)},
		{ID: 106, Name: "MAXIMUM TABLES IN SELECT", SupportedValue: int32Value(0)},
		{ID: 107, Name: "MAXIMUM USER NAME LENGTH", SupportedValue: int32Value(63)},
		{ID: 25000, Name: "MAXIMUM CURRENT DEFAULT TRANSFORM GROUP LENGTH", SupportedValue: nil},
		{ID: 25001, Name: "MAXIMUM CURRENT TRANSFORM GROUP LENGTH", SupportedValue: nil},
		{ID: 25002, Name: "MAXIMUM CURRENT PATH LENGTH", SupportedValue: int32Value(0)},
		{ID: 25003, Name: "MAXIMUM CURRENT ROLE LENGTH", SupportedValue: nil},
		{ID: 25004, Name: "MAXIMUM SESSION USER LENGTH", SupportedValue: int32Value(63)},
		{ID: 25005, Name: "MAXIMUM SYSTEM USER LENGTH", SupportedValue: int32Value(63)},
	}
)

func (newStackSQLMetadata) CatalogFeatures(ctx context.Context) ([]catalogrel.SQLFeature, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return embeddedSQLFeatures, nil
}

func (newStackSQLMetadata) CatalogSQLParts(ctx context.Context) ([]catalogrel.SQLPart, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return embeddedSQLParts, nil
}

func (newStackSQLMetadata) CatalogSQLSizing(ctx context.Context) ([]catalogrel.SQLSizing, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return embeddedSQLSizing, nil
}

var (
	_ exec.MutationTargets       = newStackMutationTargets{}
	_ catalogrel.FeatureSource   = newStackSQLMetadata{}
	_ catalogrel.StandardsSource = newStackSQLMetadata{}
)
