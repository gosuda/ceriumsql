package opt

import (
	"slices"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
	"github.com/gosuda/supersql-alpha/internal/query/physical"
)

func (o *optimizer) inventory() {
	parents := allocate[uint32](o, uint64(o.graph.RelCount())+1)
	if o.err != nil {
		return
	}
	for id := ir.RelID(1); id <= ir.RelID(o.graph.RelCount()) && o.step(1); id++ {
		r, _ := o.graph.Rel(id)
		if r.OutputCount() > o.options.MaxOutputColumns || r.InputCount() > o.options.IR.MaxOperands || r.ExpressionCount() > o.options.IR.MaxOperands {
			o.err = ErrLimit
			return
		}
		for i := range r.InputCount() {
			child, _ := o.graph.Input(id, i)
			parents[child]++
		}
		var countScalar func(ir.ScalarID, uint32)
		countScalar = func(scalar ir.ScalarID, depth uint32) {
			if scalar == 0 || !o.step(1) {
				return
			}
			if depth >= o.options.IR.MaxDepth {
				o.err = ErrLimit
				return
			}
			s, _ := o.graph.Scalar(scalar)
			if s.Kind == ir.Subquery {
				parents[s.Relation]++
			}
			for j := range s.OperandCount() {
				child, _ := o.graph.Operand(scalar, j)
				countScalar(child, depth+1)
			}
		}
		o.relationScalars(&r, id, func(scalar ir.ScalarID) { countScalar(scalar, 0) })
	}
	for id := ir.RelID(1); id <= ir.RelID(o.graph.RelCount()) && o.step(1); id++ {
		r, _ := o.graph.Rel(id)
		if r.Kind != ir.Filter {
			continue
		}
		child, _ := o.graph.Input(id, 0)
		if parents[child] != 1 {
			continue
		}
		outputs := allocate[model.SlotID](o, uint64(r.OutputCount()))
		if o.err != nil {
			return
		}
		for i := range outputs {
			outputs[i], _ = o.graph.Output(id, uint32(i))
		}
		if r.SecurityBarrier {
			// Phase 2A safe RLS pushdown: a security barrier's own level-0
			// Immutable && !MayError conjuncts may seed scan/GIN/partition
			// access paths below the barrier. Non-leakproof barrier conjuncts
			// remain blocked from crossing any inner barrier, while certified
			// leakproof conjuncts may cross inner barriers as well.
			matched := false
			o.visitPredicatesForOutputs(r.Predicate, outputs, false, false, 0, func(sub ir.ScalarID) {
				matched = true
				subLeakproof := o.isLeakproofScalar(sub, 0)
				blocked := o.propagateScanPredicate(child, sub, outputs, parents, 0, subLeakproof)
				if blocked && !subLeakproof {
					o.visitPredicatesForOutputs(sub, outputs, true, false, 0, func(lp ir.ScalarID) {
						o.propagateScanPredicate(child, lp, outputs, parents, 0, true)
					})
				}
			})
			if !matched && r.Effects.Volatility == ir.Immutable && !r.Effects.MayError {
				if ps, ok := o.graph.Scalar(r.Predicate); ok && ps.Kind == ir.Const {
					o.propagateScanPredicate(child, r.Predicate, outputs, parents, 0, true)
				}
			}
			continue
		}
		wholeLeakproof := r.Predicate != 0 && o.isLeakproofScalar(r.Predicate, 0)
		if r.Effects.Volatility == ir.Immutable && !r.Effects.MayError {
			blocked := o.propagateScanPredicate(child, r.Predicate, outputs, parents, 0, wholeLeakproof)
			if blocked && !wholeLeakproof {
				o.visitPredicatesForOutputs(r.Predicate, outputs, true, true, 0, func(sub ir.ScalarID) {
					o.propagateScanPredicate(child, sub, outputs, parents, 0, true)
				})
			}
		} else if r.Predicate != 0 && r.Effects.Volatility != ir.Volatile {
			// Phase 2B certified leakproof pushdown: an outer filter above a
			// Stable/MayError SecurityBarrier (e.g. current_user / current_setting
			// RLS policies) or alongside non-leakproof sibling conjuncts inherits
			// those effects on Rel.Effects, yet its certified leakproof conjuncts
			// may safely cross non-volatile SecurityBarrier Filters to seed scan
			// bounds and partition pruning while keeping the SecurityBarrier
			// Filter intact.
			if wholeLeakproof {
				o.propagateScanPredicate(child, r.Predicate, outputs, parents, 0, true)
			} else {
				o.visitPredicatesForOutputs(r.Predicate, outputs, true, true, 0, func(sub ir.ScalarID) {
					o.propagateScanPredicate(child, sub, outputs, parents, 0, true)
				})
			}
		}
		if r.Effects.Volatility != ir.Volatile {
			o.propagateGINPredicate(child, r.Predicate, outputs, parents, 0)
		}
	}
	for id := ir.RelID(1); id <= ir.RelID(o.graph.RelCount()) && o.step(1); id++ {
		r, _ := o.graph.Rel(id)
		if r.Kind != ir.Join || r.Predicate == 0 || r.InputCount() != 2 || r.SecurityBarrier || r.Effects.Volatility == ir.Volatile {
			continue
		}
		pushLeft, pushRight := false, false
		switch r.JoinKind {
		case ir.InnerJoin, ir.SemiJoin:
			pushLeft, pushRight = true, true
		case ir.LeftJoin, ir.AntiJoin:
			pushRight = true
		case ir.RightJoin:
			pushLeft = true
		}
		requireLeakproof := r.Effects.Volatility != ir.Immutable || r.Effects.MayError
		if pushLeft {
			o.propagateJoinOnPredicate(id, 0, r.Predicate, parents, 0, requireLeakproof)
		}
		if pushRight {
			o.propagateJoinOnPredicate(id, 1, r.Predicate, parents, 0, requireLeakproof)
		}
	}
}

func (o *optimizer) propagateJoinOnPredicate(joinID ir.RelID, inputIndex uint32, predicate ir.ScalarID, parents []uint32, depth uint32, requireLeakproof bool) {
	child, ok := o.graph.Input(joinID, inputIndex)
	if !ok || child == 0 || parents[child] != 1 {
		return
	}
	childRel, _ := o.graph.Rel(child)
	childSlots := allocate[model.SlotID](o, uint64(childRel.OutputCount()))
	if o.err != nil {
		return
	}
	for i := range childSlots {
		childSlots[i], _ = o.graph.Output(child, uint32(i))
	}
	o.visitPredicatesForOutputs(predicate, childSlots, requireLeakproof, false, 0, func(sub ir.ScalarID) {
		subLeakproof := requireLeakproof || o.isLeakproofScalar(sub, 0)
		blocked := o.propagateScanPredicate(child, sub, childSlots, parents, depth+1, subLeakproof)
		if blocked && !subLeakproof {
			o.visitPredicatesForOutputs(sub, childSlots, true, false, 0, func(lp ir.ScalarID) {
				o.propagateScanPredicate(child, lp, childSlots, parents, depth+1, true)
			})
		}
	})
}

func (o *optimizer) propagateJoinChildPredicate(joinID ir.RelID, inputIndex uint32, predicate ir.ScalarID, outputs []model.SlotID, parents []uint32, depth uint32, leakproof bool) bool {
	child, ok := o.graph.Input(joinID, inputIndex)
	if !ok || child == 0 || parents[child] != 1 {
		return false
	}
	leftID, _ := o.graph.Input(joinID, 0)
	leftRel, _ := o.graph.Rel(leftID)
	childRel, _ := o.graph.Rel(child)
	offset := uint32(0)
	if inputIndex == 1 {
		offset = leftRel.OutputCount()
	}
	if uint64(offset)+uint64(childRel.OutputCount()) > uint64(len(outputs)) {
		return false
	}
	mapped := allocate[model.SlotID](o, uint64(childRel.OutputCount()))
	if o.err != nil {
		return false
	}
	for k := range childRel.OutputCount() {
		mapped[k] = outputs[offset+k]
	}
	blocked := false
	o.visitPredicatesForOutputs(predicate, mapped, leakproof, false, 0, func(sub ir.ScalarID) {
		subLeakproof := leakproof || o.isLeakproofScalar(sub, 0)
		if o.propagateScanPredicate(child, sub, mapped, parents, depth, subLeakproof) {
			blocked = true
		}
	})
	return blocked
}

func (o *optimizer) scalarUsesOnlySlots(id ir.ScalarID, allowed []model.SlotID, depth uint32) (usesOnly bool, refsSlot bool) {
	if id == 0 || depth >= o.options.IR.MaxDepth || !o.step(1) {
		return false, false
	}
	s, ok := o.graph.Scalar(id)
	if !ok || s.Effects.Volatility != ir.Immutable || s.Effects.MayError || s.Kind == ir.Subquery {
		return false, false
	}
	if s.Kind == ir.Slot {
		if s.Slot == 0 || !slices.Contains(allowed, s.Slot) {
			return false, true
		}
		return true, true
	}
	for i := range s.OperandCount() {
		child, _ := o.graph.Operand(id, i)
		okChild, childRefs := o.scalarUsesOnlySlots(child, allowed, depth+1)
		if !okChild {
			return false, refsSlot || childRefs
		}
		refsSlot = refsSlot || childRefs
	}
	return true, refsSlot
}

func (o *optimizer) visitPredicatesForOutputs(predicate ir.ScalarID, allowed []model.SlotID, requireLeakproof, allowConst bool, depth uint32, visit func(ir.ScalarID)) {
	if predicate == 0 || depth >= o.options.IR.MaxDepth || !o.step(1) {
		return
	}
	if usesOnly, refsSlot := o.scalarUsesOnlySlots(predicate, allowed, 0); usesOnly && (refsSlot || allowConst) {
		if !requireLeakproof || o.isLeakproofScalar(predicate, 0) {
			visit(predicate)
			return
		}
	}
	s, ok := o.graph.Scalar(predicate)
	if !ok || s.Kind != ir.Bool || s.BoolOp != ir.And {
		return
	}
	for i := range s.OperandCount() {
		child, _ := o.graph.Operand(predicate, i)
		o.visitPredicatesForOutputs(child, allowed, requireLeakproof, allowConst, depth+1, visit)
	}
}

func (o *optimizer) recordScanPredicate(id ir.RelID, predicate ir.ScalarID, outputs []model.SlotID) {
	if predicate == 0 {
		return
	}
	if o.predicates[id] == 0 {
		o.predicates[id] = predicate
		o.predicateSlots[id] = outputs
		return
	}
	if o.predicates[id] == predicate && slices.Equal(o.predicateSlots[id], outputs) {
		return
	}
	if int(id) >= len(o.extraPredicates) {
		return
	}
	for _, existing := range o.extraPredicates[id] {
		if existing.predicate == predicate && slices.Equal(existing.slots, outputs) {
			return
		}
	}
	if !o.charge(1, uint64(unsafe.Sizeof(scanPredicateEntry{}))) {
		return
	}
	o.extraPredicates[id] = append(o.extraPredicates[id], scanPredicateEntry{predicate: predicate, slots: outputs})
}

func (o *optimizer) propagateScanPredicate(id ir.RelID, predicate ir.ScalarID, outputs []model.SlotID, parents []uint32, depth uint32, leakproof bool) bool {
	if id == 0 || parents[id] != 1 || depth >= o.options.IR.MaxDepth || !o.step(1) {
		return false
	}
	relation, _ := o.graph.Rel(id)
	if relation.Effects.Volatility == ir.Volatile {
		return false
	}
	if relation.SecurityBarrier {
		// Certified leakproof predicates may cross a non-volatile
		// SecurityBarrier Filter (RLS policy) to seed scan/partition bounds
		// while leaving the SecurityBarrier Filter intact in the physical plan.
		// SecurityBarrier Projects (security_barrier views and predicateJoin
		// subquery barriers) remain strict pushdown boundaries.
		if !leakproof || relation.Kind != ir.Filter {
			return true
		}
	} else if !leakproof && (relation.Effects.Volatility != ir.Immutable || relation.Effects.MayError) {
		return false
	}
	if int(relation.OutputCount()) != len(outputs) {
		return false
	}
	switch relation.Kind {
	case ir.Scan:
		o.recordScanPredicate(id, predicate, outputs)
		return false
	case ir.Filter:
		child, _ := o.graph.Input(id, 0)
		return o.propagateScanPredicate(child, predicate, outputs, parents, depth+1, leakproof)
	case ir.SetOp:
		blocked := false
		for i := range relation.InputCount() {
			child, _ := o.graph.Input(id, i)
			if o.propagateScanPredicate(child, predicate, outputs, parents, depth+1, leakproof) {
				blocked = true
			}
		}
		return blocked
	case ir.Project:
		child, _ := o.graph.Input(id, 0)
		input, _ := o.graph.Rel(child)
		mapped := allocate[model.SlotID](o, uint64(input.OutputCount()))
		if o.err != nil {
			return false
		}
		for i := range outputs {
			output, _ := o.graph.Output(id, uint32(i))
			for j := range relation.BindingCount() {
				binding, _ := o.graph.Binding(id, j)
				if binding.Slot != output {
					continue
				}
				scalar, _ := o.graph.Scalar(binding.Expr)
				if scalar.Kind != ir.Slot {
					break
				}
				for k := range input.OutputCount() {
					slot, _ := o.graph.Output(child, k)
					if slot == scalar.Slot {
						mapped[k] = outputs[i]
						break
					}
				}
				break
			}
		}
		return o.propagateScanPredicate(child, predicate, mapped, parents, depth+1, leakproof)
	case ir.Join:
		if relation.InputCount() != 2 {
			return false
		}
		// Only push predicates from above a join onto sides preserved without
		// NULL-extension by the join semantics.
		pushLeft, pushRight := false, false
		switch relation.JoinKind {
		case ir.InnerJoin, ir.CrossJoin:
			pushLeft, pushRight = true, true
		case ir.LeftJoin, ir.SemiJoin, ir.AntiJoin, ir.MarkJoin:
			pushLeft = true
		case ir.RightJoin:
			pushRight = true
		}
		blocked := false
		if pushLeft {
			if o.propagateJoinChildPredicate(id, 0, predicate, outputs, parents, depth+1, leakproof) {
				blocked = true
			}
		}
		if pushRight {
			if o.propagateJoinChildPredicate(id, 1, predicate, outputs, parents, depth+1, leakproof) {
				blocked = true
			}
		}
		return blocked
	}
	return false
}
func (o *optimizer) base(id ir.RelID) physical.NodeSpec {
	r, _ := o.graph.Rel(id)
	n := physical.NodeSpec{Logical: physical.RelRef{Graph: 1, Rel: id}, Break: physical.Streaming}
	n.Output = allocate[physical.Slot](o, uint64(r.OutputCount()))
	n.Delivered = physical.Properties{Distribution: physical.Distribution{Kind: physical.SingleNode, Partitions: 1}, Rewindability: physical.OnePass}
	n.Delivered.Parameters = allocate[physical.Slot](o, uint64(o.graph.CaptureCount(r.Scope)))
	if o.err != nil {
		return n
	}
	for i := range n.Output {
		slot, _ := o.graph.Output(id, uint32(i))
		n.Output[i] = o.slot(slot)
	}
	for i := range n.Delivered.Parameters {
		slot, _ := o.graph.Capture(r.Scope, uint32(i))
		n.Delivered.Parameters[i] = o.slot(slot)
	}
	// References remain in their original graph. Every scalar-bearing relation
	// payload is still available through Logical; this list is not a new IR.
	o.relationScalars(&r, id, func(scalar ir.ScalarID) { o.addScalar(&n, scalar, 0) })
	return n
}
func (o *optimizer) addScalar(n *physical.NodeSpec, id ir.ScalarID, depth uint32) {
	if id == 0 || !o.step(1) {
		return
	}
	if depth >= o.options.IR.MaxDepth {
		o.err = ErrLimit
		return
	}
	s, _ := o.graph.Scalar(id)
	if s.Kind == ir.Subquery {
		ref := physical.ScalarRef{Graph: 1, Scalar: id}
		found := false
		for _, subplan := range n.ScalarSubplans {
			found = found || subplan.Scalar == ref
		}
		if !found {
			if !o.charge(2, uint64(unsafe.Sizeof(physical.ScalarSubplan{}))) {
				return
			}
			n.ScalarSubplans = append(n.ScalarSubplans, physical.ScalarSubplan{Scalar: ref})
		}
	}
	for i := range s.OperandCount() {
		child, _ := o.graph.Operand(id, i)
		o.addScalar(n, child, depth+1)
	}
	if depth != 0 {
		return
	}
	if !o.charge(2, uint64(unsafe.Sizeof(physical.ScalarRef{}))) {
		return
	}
	n.Expressions = append(n.Expressions, physical.ScalarRef{Graph: 1, Scalar: id})
}
func (o *optimizer) distinctOrdering(id ir.RelID, r ir.Rel) []physical.OrderKey {
	if order := o.order(id); len(order) != 0 {
		return order
	}
	order := allocate[physical.OrderKey](o, uint64(r.ExpressionCount()))
	if o.err != nil {
		return nil
	}
	for i := range order {
		scalar, _ := o.graph.Expression(id, uint32(i))
		expr, _ := o.graph.Scalar(scalar)
		if expr.Kind != ir.Slot {
			o.unsupported(id, "computed DISTINCT ON key requires a logical projection")
			return nil
		}
		key := o.key(expr.Slot)
		op := orderingOperator(key.Type)
		if op == 0 {
			o.unsupported(id, "DISTINCT ON type lacks ordering evidence")
			return nil
		}
		order[i] = physical.OrderKey{Key: key, Operator: op, Direction: ir.Ascending, Nulls: ir.NullsLast}
	}
	return order
}

func (o *optimizer) seed(id ir.RelID, depth uint32) *expression {
	if !o.step(1) {
		return nil
	}
	if depth >= o.options.IR.MaxDepth {
		o.err = ErrLimit
		return nil
	}
	g := &o.groups[id]
	if g.seed != nil {
		return g.seed
	}
	if g.active {
		o.unsupported(id, "cyclic ordinary CTE dependency")
		return nil
	}
	g.active = true
	r, _ := o.graph.Rel(id)
	n := o.base(id)
	children := allocate[*expression](o, uint64(r.InputCount()))
	if o.err != nil {
		return nil
	}
	for i := range children {
		child, _ := o.graph.Input(id, uint32(i))
		children[i] = o.seed(child, depth+1)
		if o.err != nil {
			return nil
		}
	}
	for _, subplan := range n.ScalarSubplans {
		scalar, _ := o.graph.Scalar(subplan.Scalar.Scalar)
		o.seed(scalar.Relation, depth+1)
		if o.err != nil {
			return nil
		}
	}
	var producer *expression
	switch r.Kind {
	case ir.Scan:
		paths := o.scans(id, n)
		if o.err != nil {
			return nil
		}
		g.seed = paths[0]
	case ir.CatalogScan:
		n.Algorithm = physical.CatalogScan
		n.Catalog.Relation = r.Catalog
		n.Catalog.Columns = allocate[model.ColumnID](o, uint64(len(n.Output)))
		for i, output := range n.Output {
			slot, _ := o.graph.Slot(output.ID)
			n.Catalog.Columns[i] = slot.Column
		}
	case ir.Values:
		n.Algorithm = physical.Values
		if r.Effects.Volatility == ir.Immutable {
			n.Delivered.Rewindability = physical.Rewindable
		}
	case ir.GenerateSeries:
		n.Algorithm = physical.GenerateSeries
	case ir.GenerateSubscripts:
		n.Algorithm = physical.GenerateSubscripts
	case ir.Unnest:
		n.Algorithm = physical.Unnest
	case ir.RowsFrom:
		n.Algorithm = physical.RowsFrom
		for i, child := range children {
			required := child.node.Delivered
			required.Distribution = physical.Distribution{Kind: physical.SingleNode, Partitions: 1}
			required.Ordering = nil
			required.Rewindability = physical.OnePass
			children[i] = o.enforce(child, required)
			if o.err != nil {
				return nil
			}
		}
	case ir.Filter:
		n.Algorithm = physical.Filter
	case ir.Project:
		n.Algorithm = physical.Project
	case ir.ProjectSet:
		n.Algorithm = physical.ProjectSet
	case ir.Join:
		n.Algorithm = physical.NestedLoopJoin
		needed := children[1].node.Delivered
		needed.Rewindability = physical.Rewindable
		children[1] = o.enforce(children[1], needed)
		n.Join.MarkKind = r.MarkKind
		n.Join.NullAware = r.JoinKind == ir.MarkJoin && (r.MarkKind == ir.AnySubquery || r.MarkKind == ir.AllSubquery)
	case ir.Apply:
		n.Algorithm = physical.Apply
	case ir.Sort:
		n.Algorithm = physical.Sort
		n.Delivered.Ordering = o.order(id)
	case ir.Limit:
		n.Algorithm = physical.Limit
		n.Limit = o.limit(r)
		if r.WithTies {
			n.Algorithm = physical.TopK
			n.Delivered.Ordering = children[0].node.Delivered.Ordering
			if r.OrderCount() != 0 {
				n.Delivered.Ordering = o.order(id)
			}
		}
	case ir.Aggregate:
		n.Algorithm = physical.HashAggregate
		n.Aggregate.Phase = physical.CompleteAggregate
		n.Aggregate.GroupKeys = allocate[physical.Key](o, uint64(r.ExpressionCount()))
		if o.err != nil {
			return nil
		}
		for i := range n.Aggregate.GroupKeys {
			exprID, _ := o.graph.Expression(id, uint32(i))
			expr, _ := o.graph.Scalar(exprID)
			if expr.Kind != ir.Slot {
				o.unsupported(id, "computed grouping key requires an explicit logical projection")
				return nil
			}
			n.Aggregate.GroupKeys[i] = o.key(expr.Slot)
		}
	case ir.Distinct:
		n.Algorithm = physical.HashDistinct
		if r.DistinctOn {
			n.Algorithm = physical.StreamDistinct
			order := o.distinctOrdering(id, r)
			if o.err != nil {
				return nil
			}
			required := children[0].node.Delivered
			required.Ordering = order
			children[0] = o.enforce(children[0], required)
		}
	case ir.Window:
		n.Algorithm = physical.Window
		order := allocate[physical.OrderKey](o, uint64(r.PartitionCount()+r.OrderCount()))
		if o.err != nil {
			return nil
		}
		for i := uint32(0); i < r.PartitionCount(); i++ {
			scalar, _ := o.graph.Partition(id, i)
			expr, _ := o.graph.Scalar(scalar)
			if expr.Kind != ir.Slot {
				o.unsupported(id, "computed window partition key requires an explicit logical projection")
				return nil
			}
			key := o.key(expr.Slot)
			op := orderingOperator(key.Type)
			if op == 0 {
				o.unsupported(id, "window partition type lacks a resolved ordering operator")
				return nil
			}
			order[i] = physical.OrderKey{Key: key, Direction: ir.Ascending, Nulls: ir.NullsLast, Operator: op}
		}
		copy(order[r.PartitionCount():], o.order(id))
		required := children[0].node.Delivered
		required.Ordering = order
		children[0] = o.enforce(children[0], required)
	case ir.SetOp:
		n.Algorithm = physical.UnionAll
		if !r.All || r.SetKind != ir.Union {
			n.Algorithm = physical.HashSetOp
		}
	case ir.CTEProducer:
		n.Algorithm = physical.CTEMaterialize
		n.Worktable = physical.WorktableSpec{Graph: 1, CTE: r.CTE}
	case ir.CTEConsumer:
		n.Worktable = physical.WorktableSpec{Graph: 1, CTE: r.CTE}
		if r.RecursiveReference {
			n.Algorithm = physical.WorktableScan
		} else {
			n.Algorithm = physical.CTEScan
			for other := ir.RelID(1); other <= ir.RelID(o.graph.RelCount()) && o.step(1); other++ {
				candidate, _ := o.graph.Rel(other)
				if candidate.Kind == ir.CTEProducer && candidate.CTE == r.CTE {
					producer = o.seed(other, depth+1)
					break
				}
			}
			if producer == nil && o.err == nil {
				o.unsupported(id, "CTE consumer has no logical producer relation")
			}
		}
	case ir.RecursiveUnion:
		n.Algorithm = physical.RecursiveUnion
		n.Worktable = physical.WorktableSpec{Graph: 1, CTE: r.CTE}
	case ir.LockRows:
		n.Algorithm = physical.LockRows
	case ir.Sample:
		n.Algorithm = physical.Sample
	case ir.Modify:
		n.Algorithm = physical.Modify
	default:
		o.unsupported(id, "logical relation has no physical algorithm")
	}
	if o.err != nil {
		return nil
	}
	if g.seed == nil {
		g.seed = o.newExpression(n, children, producer)
	}
	if o.err != nil {
		return nil
	}
	g.logical = id
	g.properties = logicalProperties{output: g.seed.node.Output, parameters: g.seed.node.Delivered.Parameters, estimate: g.seed.node.Estimate}
	g.properties.keys = o.deriveKeys(id)
	g.alternatives = allocate[*expression](o, 1)
	if o.err != nil {
		return nil
	}
	g.alternatives[0] = g.seed
	g.active = false
	if r.Kind == ir.RecursiveUnion {
		o.producers[r.CTE] = g.seed
	}
	return g.seed
}
func (o *optimizer) order(id ir.RelID) []physical.OrderKey {
	r, _ := o.graph.Rel(id)
	result := allocate[physical.OrderKey](o, uint64(r.OrderCount()))
	if o.err != nil {
		return nil
	}
	for i := range result {
		key, _ := o.graph.Order(id, uint32(i))
		expr, _ := o.graph.Scalar(key.Expr)
		if expr.Kind != ir.Slot {
			o.unsupported(id, "computed ordering key requires an explicit logical projection")
			return nil
		}
		result[i] = physical.OrderKey{Key: o.key(expr.Slot), Direction: key.Direction, Nulls: key.Nulls, Operator: key.Operator}
	}
	return result
}
func orderingOperator(typ model.Type) model.OperatorID {
	var compatible model.OperatorID
	for operator := range builtin.OperatorsNamed("<") {
		if operator.Left != operator.Right || operator.Result != 16 {
			continue
		}
		if operator.Left == typ.ID {
			return operator.ID
		}
		if compatible == 0 && builtin.KeyOrderingEquivalent(typ, operator.Left) {
			compatible = operator.ID
		}
	}
	return compatible
}
func (o *optimizer) limit(r ir.Rel) physical.LimitSpec {
	offset, offsetOK := o.constantCount(r.Offset, true)
	count, countOK := o.constantCount(r.Count, false)
	if !offsetOK || !countOK {
		return physical.LimitSpec{Scope: physical.GlobalLimit, RuntimeBounds: true, WithTies: r.WithTies}
	}
	if count > ^uint64(0)-offset {
		return physical.LimitSpec{Scope: physical.GlobalLimit, RuntimeBounds: true, WithTies: r.WithTies}
	}
	return physical.LimitSpec{Scope: physical.GlobalLimit, Offset: offset, Count: count, WithTies: r.WithTies}
}
func (o *optimizer) constantCount(id ir.ScalarID, absent bool) (uint64, bool) {
	if id == 0 {
		return 0, absent
	}
	s, _ := o.graph.Scalar(id)
	if s.Kind != ir.Const {
		return 0, false
	}
	v, err := o.graph.CloneConstant(o.ctx, id, 1)
	if err != nil {
		o.err = err
		return 0, false
	}
	if v.IsNull || v.Type != model.TypeInt64 || v.IntVal < 0 {
		return 0, false
	}
	return uint64(v.IntVal), true
}
func outputOrder(order []physical.OrderKey, output []physical.Slot) []physical.OrderKey {
	for i, key := range order {
		if !slices.Contains(output, key.Key.Slot) {
			return order[:i]
		}
	}
	return order
}
