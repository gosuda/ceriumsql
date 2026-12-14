package opt

import (
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
)

const defaultLeakproofMaxDepth uint32 = 64

// isLeakproofScalar reports whether scalar id in graph g is strictly certified
// leakproof (matching PostgreSQL's proleakproof security model):
//   - Immutable, non-volatile, and guaranteed free of runtime SQL errors on all
//     valid inputs of its declared types (no division/modulo/arithmetic, no
//     casts, no LIKE/ILIKE/SIMILAR/regex, no user-defined functions/operators,
//     no subqueries, no domains, no Case/Coalesce, no GIN/JSONPath operators).
//   - Text/varchar/bpchar comparisons require a resolved deterministic binary
//     C or POSIX collation (OID 950 or 951).
//
// Predicates satisfying isLeakproofScalar may safely seed index/partition scan
// bounds and storage pushdown below a SecurityBarrier without eliminating or
// reordering the SecurityBarrier Filter itself.
func isLeakproofScalar(g *ir.Graph, id ir.ScalarID) bool {
	return isLeakproofScalarWithCollation(g, id, 0, defaultLeakproofMaxDepth)
}

func isLeakproofScalarWithCollation(g *ir.Graph, id ir.ScalarID, defaultCollation model.CollationID, maxDepth uint32) bool {
	return checkLeakproofScalar(g, id, defaultCollation, 0, maxDepth, nil)
}

func (o *optimizer) isLeakproofScalar(id ir.ScalarID, depth uint32) bool {
	return checkLeakproofScalar(o.graph, id, o.options.DefaultCollation, depth, o.options.IR.MaxDepth, o.step)
}

func checkLeakproofScalar(g *ir.Graph, id ir.ScalarID, defaultCollation model.CollationID, depth, maxDepth uint32, step func(uint64) bool) bool {
	if g == nil || id == 0 || depth >= maxDepth {
		return false
	}
	if step != nil && !step(1) {
		return false
	}
	s, ok := g.Scalar(id)
	if !ok {
		return false
	}
	if s.Effects.Volatility != ir.Immutable || s.Effects.MayError {
		return false
	}
	switch s.Kind {
	case ir.Slot:
		return s.Slot != 0 && s.OperandCount() == 0
	case ir.Const:
		return s.OperandCount() == 0
	case ir.Param:
		return s.Parameter != 0 && s.OperandCount() == 0
	case ir.Once:
		if s.OperandCount() != 1 {
			return false
		}
		child, ok := g.Operand(id, 0)
		return ok && checkLeakproofScalar(g, child, defaultCollation, depth+1, maxDepth, step)
	case ir.Relabel:
		if s.OperandCount() != 1 {
			return false
		}
		outerType, ok := g.Type(s.Layout)
		if !ok {
			return false
		}
		child, ok := g.Operand(id, 0)
		if !ok {
			return false
		}
		inner, ok := g.Scalar(child)
		if !ok {
			return false
		}
		innerType, ok := g.Type(inner.Layout)
		if !ok {
			return false
		}
		if !isLeakproofRelabel(innerType, outerType, defaultCollation) {
			return false
		}
		return checkLeakproofScalar(g, child, defaultCollation, depth+1, maxDepth, step)
	case ir.NullTest:
		if s.OperandCount() != 1 {
			return false
		}
		child, ok := g.Operand(id, 0)
		return ok && checkLeakproofScalar(g, child, defaultCollation, depth+1, maxDepth, step)
	case ir.Bool:
		switch s.BoolOp {
		case ir.Not:
			if s.OperandCount() != 1 {
				return false
			}
			child, ok := g.Operand(id, 0)
			return ok && checkLeakproofScalar(g, child, defaultCollation, depth+1, maxDepth, step)
		case ir.And, ir.Or:
			if s.OperandCount() == 0 {
				return false
			}
			for i := range s.OperandCount() {
				child, ok := g.Operand(id, i)
				if !ok || !checkLeakproofScalar(g, child, defaultCollation, depth+1, maxDepth, step) {
					return false
				}
			}
			return true
		default:
			return false
		}
	case ir.Call:
		return checkLeakproofCall(g, id, s, defaultCollation, depth, maxDepth, step)
	case ir.ArrayQuantified:
		return checkLeakproofArrayQuantified(g, id, s, defaultCollation, depth, maxDepth, step)
	default:
		// Strictly reject ir.Cast, ir.Case, ir.Coalesce, ir.Subquery, ir.Collate,
		// ir.Field, ir.Row, ir.RowCompare, ir.Least, ir.Greatest, ir.SQLJSON,
		// array construction/coercion/subscripting, and all other scalar kinds.
		return false
	}
}

func checkLeakproofCall(g *ir.Graph, id ir.ScalarID, s ir.Scalar, defaultCollation model.CollationID, depth, maxDepth uint32, step func(uint64) bool) bool {
	if s.OperandCount() != 2 || !s.Strict {
		return false
	}
	resType, ok := g.Type(s.Layout)
	if !ok || resType.ID != 16 || resType.Storage != model.TypeBoolean {
		return false
	}
	sig, ok := resolveLeakproofComparisonSignature(g, s, defaultCollation)
	if !ok {
		return false
	}
	isString := isStringComparisonFn(sig.ID)
	for i := range uint32(2) {
		argID, ok := g.Operand(id, i)
		if !ok {
			return false
		}
		argScalar, ok := g.Scalar(argID)
		if !ok {
			return false
		}
		argType, ok := g.Type(argScalar.Layout)
		if !ok || argType.ID != sig.Arguments[i] {
			return false
		}
		if isString {
			if argType.Storage != model.TypeString || !isBinaryLeakproofCollation(argType.Collation, defaultCollation) {
				return false
			}
		} else if argType.Collation != 0 {
			return false
		}
		if !checkLeakproofScalar(g, argID, defaultCollation, depth+1, maxDepth, step) {
			return false
		}
	}
	return true
}

func checkLeakproofArrayQuantified(g *ir.Graph, id ir.ScalarID, s ir.Scalar, defaultCollation model.CollationID, depth, maxDepth uint32, step func(uint64) bool) bool {
	if (s.SubqueryKind != ir.AnySubquery && s.SubqueryKind != ir.AllSubquery) || s.OperandCount() != 2 || !s.Strict || s.Operator == 0 {
		return false
	}
	resType, ok := g.Type(s.Layout)
	if !ok || resType.ID != 16 || resType.Storage != model.TypeBoolean {
		return false
	}
	sig, ok := resolveLeakproofComparisonSignature(g, s, defaultCollation)
	if !ok {
		return false
	}
	isString := isStringComparisonFn(sig.ID)
	leftID, ok := g.Operand(id, 0)
	if !ok {
		return false
	}
	leftScalar, ok := g.Scalar(leftID)
	if !ok {
		return false
	}
	leftType, ok := g.Type(leftScalar.Layout)
	if !ok || leftType.ID != sig.Arguments[0] {
		return false
	}
	if isString {
		if leftType.Storage != model.TypeString || !isBinaryLeakproofCollation(leftType.Collation, defaultCollation) {
			return false
		}
	} else if leftType.Collation != 0 {
		return false
	}
	if !checkLeakproofScalar(g, leftID, defaultCollation, depth+1, maxDepth, step) {
		return false
	}
	rightID, ok := g.Operand(id, 1)
	if !ok {
		return false
	}
	rightScalar, ok := g.Scalar(rightID)
	if !ok || g.LayoutChildCount(rightScalar.Layout) != 1 {
		return false
	}
	elemLayout, ok := g.LayoutChild(rightScalar.Layout, 0)
	if !ok {
		return false
	}
	elemType, ok := g.Type(elemLayout)
	if !ok || elemType.ID != sig.Arguments[1] {
		return false
	}
	if isString {
		if elemType.Storage != model.TypeString || !isBinaryLeakproofCollation(elemType.Collation, defaultCollation) {
			return false
		}
	} else if elemType.Collation != 0 {
		return false
	}
	return checkLeakproofArraySource(g, rightID, elemType, defaultCollation, depth+1, maxDepth, step)
}

func checkLeakproofArraySource(g *ir.Graph, id ir.ScalarID, elemType model.Type, defaultCollation model.CollationID, depth, maxDepth uint32, step func(uint64) bool) bool {
	if id == 0 || depth >= maxDepth {
		return false
	}
	if step != nil && !step(1) {
		return false
	}
	s, ok := g.Scalar(id)
	if !ok || s.Effects.Volatility != ir.Immutable || s.Effects.MayError {
		return false
	}
	switch s.Kind {
	case ir.Const:
		return s.OperandCount() == 0
	case ir.Param:
		return s.Parameter != 0 && s.OperandCount() == 0
	case ir.Once:
		if s.OperandCount() != 1 {
			return false
		}
		child, ok := g.Operand(id, 0)
		return ok && checkLeakproofArraySource(g, child, elemType, defaultCollation, depth+1, maxDepth, step)
	case ir.Array:
		for i := range s.OperandCount() {
			elemID, ok := g.Operand(id, i)
			if !ok {
				return false
			}
			elemScalar, ok := g.Scalar(elemID)
			if !ok {
				return false
			}
			gotType, ok := g.Type(elemScalar.Layout)
			if !ok || gotType.ID != elemType.ID {
				return false
			}
			if elemType.Storage == model.TypeString {
				if gotType.Storage != model.TypeString || !isBinaryLeakproofCollation(gotType.Collation, defaultCollation) {
					return false
				}
			} else if gotType.Collation != 0 {
				return false
			}
			if !checkLeakproofScalar(g, elemID, defaultCollation, depth+1, maxDepth, step) {
				return false
			}
		}
		return true
	default:
		// Reject ArrayStack, ArrayCoerce, Cast, Call, Subquery, etc.
		return false
	}
}

func resolveLeakproofComparisonSignature(g *ir.Graph, s ir.Scalar, defaultCollation model.CollationID) (builtin.Signature, bool) {
	fnID := s.Function
	if s.Operator != 0 {
		op, ok := builtin.LookupOperator(s.Operator)
		if !ok || op.Result != 16 {
			return builtin.Signature{}, false
		}
		if s.Function != 0 && s.Function != op.Function {
			return builtin.Signature{}, false
		}
		fnID = op.Function
	}
	if !isCertifiedLeakproofComparisonFn(fnID) {
		return builtin.Signature{}, false
	}
	sig, ok := builtin.LookupSignature(fnID)
	if !ok || !sig.Leakproof || !sig.Strict || sig.Volatility != 'i' || sig.ReturnsSet || sig.ArgumentCount != 2 || sig.Result != 16 {
		return builtin.Signature{}, false
	}
	if s.Signature != 0 {
		irSig, ok := g.Signature(s.Signature)
		if !ok || !irSig.Strict || irSig.SetReturning || irSig.Effects.Volatility != ir.Immutable || irSig.Effects.MayError {
			return builtin.Signature{}, false
		}
		if irSig.Operator != s.Operator || irSig.Function != s.Function {
			return builtin.Signature{}, false
		}
		if isStringComparisonFn(fnID) && !isBinaryLeakproofCollation(irSig.InputCollation, defaultCollation) {
			return builtin.Signature{}, false
		}
	} else if isStringComparisonFn(fnID) {
		// String comparisons without a bound signature cannot prove a resolved
		// C/POSIX collation (builtin.Resolve raises 42P22 on indeterminate 0).
		return builtin.Signature{}, false
	}
	return sig, true
}

func resolveLeakproofCollation(collation, defaultCollation model.CollationID) model.CollationID {
	if collation == 100 && defaultCollation != 0 {
		return defaultCollation
	}
	return collation
}

func isBinaryLeakproofCollation(collation, defaultCollation model.CollationID) bool {
	resolved := resolveLeakproofCollation(collation, defaultCollation)
	return resolved == 950 || resolved == 951
}

// isLeakproofRelabel permits only non-domain binary-coercible relabels that
// cannot error and cannot alter comparison semantics:
//   - varchar (1043) <-> text (25) under matching resolved C/POSIX collation
//   - same-type typmod relabels on certified built-in base types
func isLeakproofRelabel(inner, outer model.Type, defaultCollation model.CollationID) bool {
	if inner.Storage != outer.Storage {
		return false
	}
	if !isCertifiedLeakproofBaseType(inner.ID) || !isCertifiedLeakproofBaseType(outer.ID) {
		return false
	}
	if inner.Storage == model.TypeString {
		if !isBinaryLeakproofCollation(inner.Collation, defaultCollation) {
			return false
		}
		if resolveLeakproofCollation(inner.Collation, defaultCollation) != resolveLeakproofCollation(outer.Collation, defaultCollation) {
			return false
		}
	} else if inner.Collation != 0 || outer.Collation != 0 {
		return false
	}
	if inner.ID == outer.ID {
		return true
	}
	return (inner.ID == 1043 && outer.ID == 25) || (inner.ID == 25 && outer.ID == 1043)
}

func isCertifiedLeakproofBaseType(id model.TypeID) bool {
	switch id {
	case 16, // bool
		17,   // bytea
		20,   // int8
		21,   // int2
		23,   // int4
		25,   // text
		26,   // oid
		700,  // float4
		701,  // float8
		1042, // bpchar
		1043, // varchar
		1082, // date
		1083, // time
		1114, // timestamp
		1184, // timestamptz
		2950: // uuid
		return true
	default:
		return false
	}
}

func isStringComparisonFn(id model.FunctionID) bool {
	switch id {
	case 67, 157, 740, 741, 742, 743, // text (=, <>, <, <=, >, >=)
		1048, 1053, 1049, 1050, 1051, 1052: // bpchar (=, <>, <, <=, >, >=)
		return true
	default:
		return false
	}
}

// isCertifiedLeakproofComparisonFn is the explicit, audited allowlist of 138
// built-in comparison functions verified directly against both PostgreSQL 18.4's
// proleakproof metadata (builtin.Signature.Leakproof == true) and SuperSQL's
// internal/query/builtin/ kernel implementations to have zero SQL error paths
// and zero side effects.
//
// Explicitly excluded (non-exhaustive):
//   - numeric comparisons (1718..1723): proleakproof = false in PG 18.4 and
//     builtin/numeric_kernel.go allocates a decimalint.Workspace (54000) and
//     checks numericMaxScale / parseNumeric error paths.
//   - cross-type date/timestamp/timestamptz comparisons (2338..2382, 2520..2532):
//     proleakproof = false in PG 18.4 (date->timestamp overflow 22008; TZ-stable).
//   - LIKE / ILIKE / SIMILAR / regex (~, ~*, !~, !~*): can error on invalid
//     escape sequences (22025) or regex patterns (2201B).
//   - All GIN operators (jsonb_ops, jsonb_path_ops, array_ops, tsvector_ops):
//     proleakproof = false in PG 18.4.
//   - All arithmetic, division, casts, user-defined functions/operators, domains.
func isCertifiedLeakproofComparisonFn(id model.FunctionID) bool {
	switch id {
	// bool (=, <>, <, <=, >, >=) -> scalar.go pure int64 compare
	case 60, 84, 56, 1691, 57, 1692:
		return true
	// int2 (=, <>, <, <=, >, >=) -> scalar.go pure int64 compare
	case 63, 145, 64, 148, 146, 151:
		return true
	// int4 (=, <>, <, <=, >, >=) -> scalar.go pure int64 compare
	case 65, 144, 66, 149, 147, 150:
		return true
	// int8 (=, <>, <, <=, >, >=) -> scalar.go pure int64 compare
	case 467, 468, 469, 471, 470, 472:
		return true
	// int2 vs int4 (=, <>, <, <=, >, >=) -> exact widening int64 compare
	case 158, 164, 160, 166, 162, 168:
		return true
	// int4 vs int2 (=, <>, <, <=, >, >=) -> exact widening int64 compare
	case 159, 165, 161, 167, 163, 169:
		return true
	// int2 vs int8 (=, <>, <, <=, >, >=) -> exact widening int64 compare
	case 1850, 1851, 1852, 1854, 1853, 1855:
		return true
	// int8 vs int2 (=, <>, <, <=, >, >=) -> exact widening int64 compare
	case 1856, 1857, 1858, 1860, 1859, 1861:
		return true
	// int4 vs int8 (=, <>, <, <=, >, >=) -> exact widening int64 compare
	case 852, 853, 854, 856, 855, 857:
		return true
	// int8 vs int4 (=, <>, <, <=, >, >=) -> exact widening int64 compare
	case 474, 475, 476, 478, 477, 479:
		return true
	// oid (=, <>, <, <=, >, >=) -> btree_compare.go / native_scalar_basic.go pure int64 compare
	case 184, 185, 716, 717, 1638, 1639:
		return true
	// float4 (=, <>, <, <=, >, >=) -> float.go total-order compareFloat (NaN/±Inf safe)
	case 287, 288, 289, 290, 291, 292:
		return true
	// float8 (=, <>, <, <=, >, >=) -> float.go total-order compareFloat (NaN/±Inf safe)
	case 293, 294, 295, 296, 297, 298:
		return true
	// float4 vs float8 (=, <>, <, <=, >, >=) -> exact widening compareFloat
	case 299, 300, 301, 302, 303, 304:
		return true
	// float8 vs float4 (=, <>, <, <=, >, >=) -> exact widening compareFloat
	case 305, 306, 307, 308, 309, 310:
		return true
	// date (=, <>, <, <=, >, >=) -> date.go pure int64 compare on validated dates
	case 1086, 1091, 1087, 1088, 1089, 1090:
		return true
	// time (=, <>, <, <=, >, >=) -> time.go pure int64 compare on validated times
	case 1145, 1106, 1102, 1103, 1104, 1105:
		return true
	// timestamp (=, <>, <, <=, >, >=) -> timestamp_convert.go pure int64 compare
	case 2052, 2053, 2054, 2055, 2057, 2056:
		return true
	// timestamptz (=, <>, <, <=, >, >=) -> timestamp_convert.go pure int64 compare
	case 1152, 1153, 1154, 1155, 1157, 1156:
		return true
	// uuid (=, <>, <, <=, >, >=) -> uuid.go 16-byte compare on validated UUIDs
	case 2956, 2959, 2954, 2955, 2958, 2957:
		return true
	// bytea (=, <>, <, <=, >, >=) -> text.go pure bytes.Compare
	case 1948, 1953, 1949, 1950, 1951, 1952:
		return true
	// text (=, <>, <, <=, >, >=) -> text.go pure strings.Compare (C/POSIX collation enforced above)
	case 67, 157, 740, 741, 742, 743:
		return true
	// bpchar (=, <>, <, <=, >, >=) -> character.go space-trim + strings.Compare (C/POSIX collation enforced above)
	case 1048, 1053, 1049, 1050, 1051, 1052:
		return true
	default:
		return false
	}
}
