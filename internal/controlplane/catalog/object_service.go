package catalog

import (
	"cmp"
	"context"
	"math"
	"slices"

	"gosuda.org/ceriumsql/internal/dataplane/txn"
	"gosuda.org/ceriumsql/internal/model"
)

type ObjectUpdate struct {
	Base *model.Descriptor
	Next *model.Descriptor
}

type ObjectChangeSet struct {
	Creates        []*model.Descriptor
	Updates        []ObjectUpdate
	Drops          []*model.Descriptor
	Cascade        bool
	MaxDescriptors uint32
}

func (s *Store) ApplyObjectChanges(ctx context.Context, snapshot *CatalogSnapshot, set ObjectChangeSet) ([]Change, []txn.ReadDependency, error) {
	changes, dependencies, _, err := s.ApplyObjectChangesDetailed(ctx, snapshot, set)
	return changes, dependencies, err
}

func (s *Store) ApplyObjectChangesDetailed(ctx context.Context, snapshot *CatalogSnapshot, set ObjectChangeSet) ([]Change, []txn.ReadDependency, []ObjectUpdate, error) {
	if err := s.checkSnapshot(snapshot); err != nil {
		return nil, nil, nil, err
	}
	if set.MaxDescriptors == 0 {
		return nil, nil, nil, &model.Error{Code: "22023", Message: "object change descriptor limit is zero"}
	}
	count := uint64(len(set.Creates)) + uint64(len(set.Updates)) + uint64(len(set.Drops))
	if count > uint64(set.MaxDescriptors) {
		return nil, nil, nil, &model.Error{Code: "54000", Message: "object change descriptor limit exceeded"}
	}
	changes := make([]Change, 0, count)
	dependencies := make([]txn.ReadDependency, 0, count*3)
	for _, descriptor := range set.Creates {
		if descriptor == nil || !ordinaryObjectKind(descriptor.Kind()) || descriptor.Version() != 1 {
			return nil, nil, nil, model.ErrInvalidDescriptor
		}
		reads, err := s.CreateDependencies(ctx, descriptor)
		if err != nil {
			return nil, nil, nil, err
		}
		change, err := s.Create(ctx, snapshot, descriptor)
		if err != nil {
			return nil, nil, nil, err
		}
		changes = append(changes, change)
		dependencies = append(dependencies, reads...)
	}
	ordered, err := s.objectDropOrder(ctx, snapshot, set.Drops, set.Updates, set.Cascade, set.MaxDescriptors)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(set.Drops) != 0 {
		scanDependencies, scanErr := s.TypeCascadeScanDependencies(ctx, snapshot)
		if scanErr != nil {
			return nil, nil, nil, scanErr
		}
		dependencies = append(dependencies, scanDependencies...)
	}
	dropped := make(map[model.ObjectID]bool, len(ordered))
	for _, descriptor := range ordered {
		dropped[descriptor.ID()] = true
	}
	requestedDrops := make(map[model.ObjectID]bool, len(set.Drops))
	for _, descriptor := range set.Drops {
		if descriptor != nil {
			requestedDrops[descriptor.ID()] = true
		}
	}
	effectiveUpdates := make([]ObjectUpdate, 0, len(set.Updates))
	updateIndex := make(map[model.ObjectID]int, len(set.Updates))
	for _, update := range set.Updates {
		if update.Base != nil && dropped[update.Base.ID()] {
			continue
		}
		if update.Base != nil {
			updateIndex[update.Base.ID()] = len(effectiveUpdates)
		}
		effectiveUpdates = append(effectiveUpdates, update)
	}
	if len(ordered) > len(requestedDrops) {
		type cascadedParent struct {
			children map[model.ObjectID]bool
		}
		parentDrops := make(map[model.ObjectID]*cascadedParent)
		for _, descriptor := range ordered {
			if requestedDrops[descriptor.ID()] {
				continue
			}
			table, ok := descriptor.Table()
			if !ok || len(table.Parents) == 0 || table.PartitionState == model.PartitionDetachPending {
				continue
			}
			for _, parentID := range table.Parents {
				if dropped[parentID] {
					continue
				}
				entry := parentDrops[parentID]
				if entry == nil {
					entry = &cascadedParent{children: make(map[model.ObjectID]bool)}
					parentDrops[parentID] = entry
				}
				entry.children[descriptor.ID()] = true
			}
		}
		if len(parentDrops) != 0 {
			parentIDs := make([]model.ObjectID, 0, len(parentDrops))
			for id := range parentDrops {
				parentIDs = append(parentIDs, id)
			}
			slices.Sort(parentIDs)
			for _, parentID := range parentIDs {
				entry := parentDrops[parentID]
				idx, hasExisting := updateIndex[parentID]
				var base, current *model.Descriptor
				if hasExisting {
					base, current = effectiveUpdates[idx].Base, effectiveUpdates[idx].Next
				} else {
					published, resolveErr := snapshot.Descriptor(ctx, parentID)
					if resolveErr != nil {
						return nil, nil, nil, resolveErr
					}
					base, current = published.Descriptor, published.Descriptor
				}
				spec, specErr := current.SpecWithin(ctx, s.limits.Descriptor)
				if specErr != nil || spec.Table == nil || uint32(len(entry.children)) > spec.Table.InheritanceChildren {
					if specErr != nil {
						return nil, nil, nil, specErr
					}
					return nil, nil, nil, model.ErrInvalidDescriptor
				}
				nextTable := *spec.Table
				nextTable.InheritanceChildren -= uint32(len(entry.children))
				if nextTable.PartitionDefault != 0 && entry.children[nextTable.PartitionDefault] {
					nextTable.PartitionDefault = 0
				}
				spec.Table = &nextTable
				spec.Version = base.Version() + 1
				nextDesc, descErr := model.NewDescriptor(ctx, spec, s.limits.Descriptor)
				if descErr != nil {
					return nil, nil, nil, descErr
				}
				if hasExisting {
					effectiveUpdates[idx].Next = nextDesc
				} else {
					updateIndex[parentID] = len(effectiveUpdates)
					effectiveUpdates = append(effectiveUpdates, ObjectUpdate{Base: base, Next: nextDesc})
				}
			}
		}
	}
	for _, update := range effectiveUpdates {
		if update.Base == nil || update.Next == nil || !ordinaryObjectKind(update.Base.Kind()) || update.Base.Kind() != update.Next.Kind() || update.Base.ID() != update.Next.ID() || update.Next.Version() != update.Base.Version()+1 {
			return nil, nil, nil, model.ErrInvalidDescriptor
		}
		change, err := s.Update(ctx, snapshot, update.Base.Version(), update.Next)
		if err != nil {
			return nil, nil, nil, err
		}
		changes = append(changes, change)
		dependencies = append(dependencies, s.DescriptorDependency(update.Base.ID()))
		if update.Base.Name() != update.Next.Name() {
			nameDep, depErr := s.NamespaceDependency(ctx, update.Next.Name())
			if depErr != nil {
				return nil, nil, nil, depErr
			}
			dependencies = append(dependencies, nameDep)
		}
	}
	for _, descriptor := range ordered {
		change, err := s.Drop(ctx, snapshot, descriptor.ID(), descriptor.Version())
		if err != nil {
			return nil, nil, nil, err
		}
		changes = append(changes, change)
		dependencies = append(dependencies, s.DescriptorDependency(descriptor.ID()))
	}
	return changes, dependencies, effectiveUpdates, ctx.Err()
}
func (s *Store) PlanObjectDrops(ctx context.Context, snapshot *CatalogSnapshot, requested []*model.Descriptor, cascade bool, maximum uint32) ([]*model.Descriptor, error) {
	return s.PlanObjectDropsWithUpdates(ctx, snapshot, requested, nil, cascade, maximum)
}

func (s *Store) PlanObjectDropsWithUpdates(ctx context.Context, snapshot *CatalogSnapshot, requested []*model.Descriptor, updates []ObjectUpdate, cascade bool, maximum uint32) ([]*model.Descriptor, error) {
	if err := s.checkSnapshot(snapshot); err != nil {
		return nil, err
	}
	if maximum == 0 {
		return nil, &model.Error{Code: "22023", Message: "object change descriptor limit is zero"}
	}
	return s.objectDropOrder(ctx, snapshot, requested, updates, cascade, maximum)
}

// ordinaryObjectKind lists the descriptor kinds this generic lifecycle accepts.
// Triggers are nested metadata and aggregates are ObjectRoutine descriptors, so
// neither appears here; their dependents are reached through the parent
// descriptor's dependencies instead.
func ordinaryObjectKind(kind model.ObjectKind) bool {
	switch kind {
	case model.ObjectSchema, model.ObjectTable, model.ObjectIndex, model.ObjectSequence, model.ObjectView, model.ObjectMaterializedView, model.ObjectCompositeRelation, model.ObjectType, model.ObjectRoutine, model.ObjectOperator, model.ObjectCast, model.ObjectTextSearchDictionary, model.ObjectTextSearchConfiguration, model.ObjectRole, model.ObjectCollation:
		return true
	default:
		return false
	}
}

func (s *Store) catalogScanLimit() uint32 {
	if s.limits.Descriptor.MaxItems <= 0 {
		return 0
	}
	return uint32(min(uint64(s.limits.Descriptor.MaxItems), uint64(math.MaxUint32)))
}

func (s *Store) objectDropOrder(ctx context.Context, snapshot *CatalogSnapshot, requested []*model.Descriptor, updates []ObjectUpdate, cascade bool, maximum uint32) ([]*model.Descriptor, error) {
	return s.dropOrder(ctx, snapshot, requested, updates, cascade, maximum, objectScanKinds, "object dependency scan limit exceeded", ordinaryObjectKind,
		"object dependency cycle prevents drop", "cannot drop object because other objects depend on it", "object cascade descriptor limit exceeded")
}

// dropOrder is the shared closure-expansion plus topological ordering used by
// the generic object and type drop planners. Callers differ only in the kinds
// they scan, the kind predicate they accept, and the error text they report.
// The full-catalog scan is bounded by the store's descriptor population limit
// (Limits.Descriptor.MaxItems), while maximum bounds only the affected targets.
func (s *Store) dropOrder(ctx context.Context, snapshot *CatalogSnapshot, requested []*model.Descriptor, updates []ObjectUpdate, cascade bool, maximum uint32, kinds []model.ObjectKind, scanMsg string, allowed func(model.ObjectKind) bool, cycleMsg, depMsg, limitMsg string) ([]*model.Descriptor, error) {
	if len(requested) == 0 {
		return nil, nil
	}
	targets := make(map[model.ObjectID]*model.Descriptor, len(requested))
	for _, descriptor := range requested {
		if descriptor == nil || !allowed(descriptor.Kind()) {
			return nil, model.ErrInvalidDescriptor
		}
		targets[descriptor.ID()] = descriptor
	}
	if uint64(len(targets)) > uint64(maximum) {
		return nil, &model.Error{Code: "54000", Message: limitMsg}
	}
	updatedByID := make(map[model.ObjectID]*model.Descriptor, len(updates))
	for _, update := range updates {
		if update.Base != nil && update.Next != nil {
			updatedByID[update.Base.ID()] = update.Next
		}
	}
	dependents := make(map[model.ObjectID][]*model.Descriptor)
	depsByID := make(map[model.ObjectID][]model.Dependency)
	byID := make(map[model.ObjectID]*model.Descriptor)
	autoChildren := make(map[model.ObjectID][]*model.Descriptor)
	tableRowType := make(map[model.ObjectID]model.ObjectID)
	err := scanDescriptors(ctx, snapshot, s.catalogScanLimit(), kinds, scanMsg, func(descriptor *model.Descriptor) error {
		if descriptor == nil {
			return nil
		}
		id := descriptor.ID()
		effective := descriptor
		if replacement := updatedByID[id]; replacement != nil {
			effective = replacement
		}
		spec, err := effective.SpecWithin(ctx, s.limits.Descriptor)
		if err != nil {
			return err
		}
		byID[id] = descriptor
		depsByID[id] = spec.Dependencies
		if spec.Table != nil {
			if spec.Table.RowType != 0 {
				tableRowType[id] = spec.Table.RowType
			}
			if spec.Table.PartitionBound != nil && spec.Table.PartitionState != model.PartitionDetachPending && len(spec.Table.Parents) == 1 {
				autoChildren[spec.Table.Parents[0]] = append(autoChildren[spec.Table.Parents[0]], descriptor)
			}
		}
		if spec.Index != nil && spec.Index.Table != 0 {
			autoChildren[spec.Index.Table] = append(autoChildren[spec.Index.Table], descriptor)
		}
		if spec.Sequence != nil && spec.Sequence.OwnerTable != 0 {
			autoChildren[spec.Sequence.OwnerTable] = append(autoChildren[spec.Sequence.OwnerTable], descriptor)
		}
		if spec.Type != nil {
			if spec.Type.Relation != 0 {
				autoChildren[spec.Type.Relation] = append(autoChildren[spec.Type.Relation], descriptor)
			}
			if spec.Type.DeclaredKind() == model.TypeKindArray && spec.Type.Base != 0 {
				autoChildren[spec.Type.Base] = append(autoChildren[spec.Type.Base], descriptor)
			}
		}
		var seenDep map[model.ObjectID]struct{}
		for _, dependency := range spec.Dependencies {
			if dependency.Object == id || dependency.Object == 0 {
				continue
			}
			if len(spec.Dependencies) > 1 {
				if seenDep == nil {
					seenDep = make(map[model.ObjectID]struct{}, len(spec.Dependencies))
				}
				if _, dup := seenDep[dependency.Object]; dup {
					continue
				}
				seenDep[dependency.Object] = struct{}{}
			}
			dependents[dependency.Object] = append(dependents[dependency.Object], descriptor)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Phase 2: BFS-expand DEPENDENCY_AUTO owned objects (declarative partitions,
	// owned indexes, owned sequences, and companion row/array types) into targets.
	autoQueue := make([]model.ObjectID, 0, len(targets))
	for id := range targets {
		autoQueue = append(autoQueue, id)
	}
	slices.Sort(autoQueue)
	for head := 0; head < len(autoQueue); head++ {
		current := autoQueue[head]
		children := slices.Clone(autoChildren[current])
		if rowTypeID := tableRowType[current]; rowTypeID != 0 {
			if rowType := byID[rowTypeID]; rowType != nil {
				children = append(children, rowType)
			}
		}
		slices.SortFunc(children, func(left, right *model.Descriptor) int {
			return cmp.Compare(left.ID(), right.ID())
		})
		for _, child := range children {
			if child == nil || !allowed(child.Kind()) || targets[child.ID()] != nil {
				continue
			}
			if uint64(len(targets)) >= uint64(maximum) {
				return nil, &model.Error{Code: "54000", Message: limitMsg}
			}
			targets[child.ID()] = child
			autoQueue = append(autoQueue, child.ID())
		}
	}
	// Phase 3: under RESTRICT, reject any non-target dependent of the expanded target set.
	if !cascade {
		for id, deps := range depsByID {
			if targets[id] != nil {
				continue
			}
			for _, dependency := range deps {
				if dependency.Object != id && targets[dependency.Object] != nil {
					return nil, &model.Error{Code: "2BP01", Message: depMsg}
				}
			}
		}
	}
	if cascade {
		queue := make([]model.ObjectID, 0, len(targets))
		for id := range targets {
			queue = append(queue, id)
		}
		slices.Sort(queue)
		for head := 0; head < len(queue); head++ {
			current := queue[head]
			children := dependents[current]
			slices.SortFunc(children, func(left, right *model.Descriptor) int {
				return cmp.Compare(left.ID(), right.ID())
			})
			for _, child := range children {
				if targets[child.ID()] != nil {
					continue
				}
				if uint64(len(targets)) >= uint64(maximum) {
					return nil, &model.Error{Code: "54000", Message: limitMsg}
				}
				targets[child.ID()] = child
				queue = append(queue, child.ID())
			}
		}
	}
	ids := make([]model.ObjectID, 0, len(targets))
	for id := range targets {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	targetDependents := make(map[model.ObjectID][]model.ObjectID, len(ids))
	for _, candidateID := range ids {
		deps, known := depsByID[candidateID]
		if !known {
			spec, err := targets[candidateID].SpecWithin(ctx, s.limits.Descriptor)
			if err != nil {
				return nil, err
			}
			deps = spec.Dependencies
		}
		var seen map[model.ObjectID]struct{}
		for _, dependency := range deps {
			if dependency.Object == candidateID || targets[dependency.Object] == nil {
				continue
			}
			if len(deps) > 1 {
				if seen == nil {
					seen = make(map[model.ObjectID]struct{}, len(deps))
				}
				if _, dup := seen[dependency.Object]; dup {
					continue
				}
				seen[dependency.Object] = struct{}{}
			}
			targetDependents[dependency.Object] = append(targetDependents[dependency.Object], candidateID)
		}
	}
	ordered := make([]*model.Descriptor, 0, len(targets))
	visiting := make(map[model.ObjectID]bool, len(targets))
	visited := make(map[model.ObjectID]bool, len(targets))
	var visit func(model.ObjectID) error
	visit = func(id model.ObjectID) error {
		if visited[id] {
			return nil
		}
		if visiting[id] {
			// Intra-target cycles (e.g. table <-> serial sequence or mutual FKs)
			// are dropped atomically in the same MVCC transaction.
			return nil
		}
		visiting[id] = true
		for _, dependentID := range targetDependents[id] {
			if err := visit(dependentID); err != nil {
				return err
			}
		}
		visiting[id] = false
		visited[id] = true
		ordered = append(ordered, targets[id])
		return nil
	}
	for _, id := range ids {
		if err := visit(id); err != nil {
			return nil, err
		}
	}
	return ordered, nil
}

// objectScanKinds is the complete inventory of standalone descriptor kinds.
// Triggers are nested metadata and aggregates are ObjectRoutine descriptors, so
// neither is scanned: a nested trigger's routine dependency is recorded on its
// parent descriptor, which is scanned here, so CASCADE closure still reaches
// every dependent.
var objectScanKinds = []model.ObjectKind{model.ObjectTable, model.ObjectIndex, model.ObjectSequence, model.ObjectView, model.ObjectMaterializedView, model.ObjectRoutine, model.ObjectType, model.ObjectCompositeRelation, model.ObjectTextSearchDictionary, model.ObjectTextSearchConfiguration, model.ObjectTextSearchTemplate, model.ObjectCast, model.ObjectOperator, model.ObjectCollation}

// scanDescriptors walks every published schema, the requested standalone
// descriptor kinds under each schema, and cluster-wide role descriptors,
// enforcing the shared scan budget and reporting limitMsg on overflow so each
// caller keeps its own error text.
func scanDescriptors(ctx context.Context, snapshot *CatalogSnapshot, maximum uint32, kinds []model.ObjectKind, limitMsg string, visit func(*model.Descriptor) error) error {
	var count uint32
	step := func(descriptor *model.Descriptor) error {
		if count == maximum {
			return &model.Error{Code: "54000", Message: limitMsg}
		}
		count++
		return visit(descriptor)
	}
	if err := snapshot.ScanNamespace(ctx, 0, model.ObjectSchema, func(schema PublishedDescriptor) error {
		if err := step(schema.Descriptor); err != nil {
			return err
		}
		for _, kind := range kinds {
			if err := snapshot.ScanNamespace(ctx, schema.Descriptor.ID(), kind, func(published PublishedDescriptor) error {
				return step(published.Descriptor)
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	return snapshot.ScanNamespace(ctx, 0, model.ObjectRole, func(published PublishedDescriptor) error {
		return step(published.Descriptor)
	})
}
