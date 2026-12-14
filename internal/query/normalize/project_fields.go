package normalize

import (
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
)

func (n *normalizer) composeProjection(id ir.RelID, source ir.Rel, first relResult, depth uint32) (ir.RelID, relResult) {
	if source.Kind != ir.Project || source.SecurityBarrier || source.InputCount() != 1 || source.BindingCount() != source.OutputCount() {
		return 0, first
	}
	input, _ := n.g.Input(id, 0)
	project, _ := n.g.Rel(input)
	if project.Kind != ir.Project || project.SecurityBarrier || project.Scope != source.Scope || project.BindingCount() != project.OutputCount() {
		return 0, first
	}
	fieldRowSlots := n.directFieldRowSlots(id, source, input, depth+1)
	for i := range source.BindingCount() {
		binding, _ := n.g.Binding(id, i)
		allowRowMayError := n.isDirectFieldOfProjectedRow(binding.Expr, input)
		if allowRowMayError {
			operand, _ := n.g.Operand(binding.Expr, 0)
			parent, _ := n.g.Scalar(operand)
			allowRowMayError = fieldRowSlots[parent.Slot]
		}
		safe, _ := n.projectionScalar(binding.Expr, source.Scope, input, depth+1, allowRowMayError)
		if !safe {
			return 0, first
		}
	}
	if !n.simpleProjectionInput(input, source.Scope, depth+1, fieldRowSlots) {
		return 0, first
	}
	base, _ := n.g.Input(input, 0)
	return input, n.rels[base]
}

func (n *normalizer) isDirectFieldOfProjectedRow(exprID ir.ScalarID, input ir.RelID) bool {
	if exprID == 0 || input == 0 {
		return false
	}
	s, _ := n.g.Scalar(exprID)
	if s.Kind != ir.Field || s.OperandCount() != 1 {
		return false
	}
	operand, _ := n.g.Operand(exprID, 0)
	parent, _ := n.g.Scalar(operand)
	if parent.Kind != ir.Slot {
		return false
	}
	binding := n.projectedExpression(input, parent.Slot)
	row, _ := n.g.Scalar(binding)
	return row.Kind == ir.Row && row.Effects.Volatility == ir.Immutable
}

func (n *normalizer) directFieldRowSlots(id ir.RelID, source ir.Rel, input ir.RelID, depth uint32) map[model.SlotID]bool {
	var direct map[model.SlotID]bool
	var disallowed map[model.SlotID]bool
	var scanNonDirect func(ir.ScalarID, uint32) bool
	scanNonDirect = func(scalarID ir.ScalarID, d uint32) bool {
		if scalarID == 0 {
			return true
		}
		if !n.step(1) {
			return false
		}
		if d >= n.o.Limits.MaxDepth {
			n.err = resourceError()
			return false
		}
		s, _ := n.g.Scalar(scalarID)
		if s.Kind == ir.Slot {
			if disallowed == nil {
				disallowed = make(map[model.SlotID]bool)
			}
			disallowed[s.Slot] = true
			return true
		}
		for i := range s.OperandCount() {
			child, _ := n.g.Operand(scalarID, i)
			if !scanNonDirect(child, d+1) {
				return false
			}
		}
		return true
	}
	for i := range source.BindingCount() {
		binding, _ := n.g.Binding(id, i)
		if n.isDirectFieldOfProjectedRow(binding.Expr, input) {
			operand, _ := n.g.Operand(binding.Expr, 0)
			parent, _ := n.g.Scalar(operand)
			if direct == nil {
				direct = make(map[model.SlotID]bool)
			}
			direct[parent.Slot] = true
			continue
		}
		if !scanNonDirect(binding.Expr, depth) {
			return nil
		}
	}
	for slot := range disallowed {
		delete(direct, slot)
	}
	return direct
}

// Only error-free immutable target lists may be substituted: composition can
// otherwise duplicate or discard observable evaluation. As a narrow exception
// matching PostgreSQL's FieldSelect(RowExpr) simplification, an immutable Row
// binding projected directly via Field may still be composed.
func (n *normalizer) simpleProjectionInput(id ir.RelID, scope ir.ScopeID, depth uint32, fieldRowSlots map[model.SlotID]bool) bool {
	if !n.step(1) {
		return false
	}
	if depth >= n.o.Limits.MaxDepth {
		n.err = resourceError()
		return false
	}
	r, _ := n.g.Rel(id)
	if r.Kind != ir.Project || r.SecurityBarrier || r.Scope != scope || r.Effects.Volatility != ir.Immutable {
		return false
	}
	if r.Effects.MayError && len(fieldRowSlots) == 0 {
		return false
	}
	for i := range r.BindingCount() {
		binding, _ := n.g.Binding(id, i)
		expr, _ := n.g.Scalar(binding.Expr)
		allowRowMayError := fieldRowSlots[binding.Slot] && expr.Kind == ir.Row && expr.Effects.Volatility == ir.Immutable
		if !allowRowMayError && expr.Effects.MayError {
			return false
		}
		if safe, _ := n.projectionScalar(binding.Expr, scope, 0, depth+1, allowRowMayError); !safe {
			return false
		}
	}
	return true
}

func (n *normalizer) projectionScalar(id ir.ScalarID, scope ir.ScopeID, input ir.RelID, depth uint32, allowMayError bool) (bool, bool) {
	if id == 0 {
		return true, false
	}
	if !n.step(1) {
		return false, false
	}
	if depth >= n.o.Limits.MaxDepth {
		n.err = resourceError()
		return false, false
	}
	s, _ := n.g.Scalar(id)
	if s.Scope != scope || s.Relation != 0 || s.Kind == ir.Once || s.Effects.Volatility != ir.Immutable || (!allowMayError && s.Effects.MayError) {
		return false, false
	}
	found := false
	if input != 0 && s.Kind == ir.Slot {
		binding := n.projectedExpression(input, s.Slot)
		projected, _ := n.g.Scalar(binding)
		found = binding != 0 && (projected.Kind != ir.Slot || projected.Slot != s.Slot)
	}
	if input != 0 && s.Kind == ir.Field {
		operand, _ := n.g.Operand(id, 0)
		parent, _ := n.g.Scalar(operand)
		if parent.Kind == ir.Slot {
			binding := n.projectedExpression(input, parent.Slot)
			row, _ := n.g.Scalar(binding)
			found = row.Kind == ir.Row
		}
	}
	for i := range s.OperandCount() {
		operand, _ := n.g.Operand(id, i)
		safe, field := n.projectionScalar(operand, scope, input, depth+1, allowMayError)
		if !safe {
			return false, false
		}
		found = found || field
	}
	return true, found
}

func (n *normalizer) projectedExpression(input ir.RelID, slot model.SlotID) ir.ScalarID {
	project, _ := n.g.Rel(input)
	for i := range project.BindingCount() {
		if !n.step(1) {
			return 0
		}
		binding, _ := n.g.Binding(input, i)
		if binding.Slot == slot {
			return binding.Expr
		}
	}
	return 0
}

func (n *normalizer) projectedSlot(slot model.SlotID, depth uint32) (scalarResult, bool) {
	if n.projectInput == 0 {
		return scalarResult{}, false
	}
	expression := n.projectedExpression(n.projectInput, slot)
	if expression == 0 {
		return scalarResult{}, false
	}
	source, _ := n.g.Scalar(expression)
	if source.Kind == ir.Slot && source.Slot == slot {
		return scalarResult{}, false
	}
	input := n.projectInput
	n.projectInput = 0
	result := n.scalar(expression, depth+1)
	n.projectInput = input
	return result, true
}
