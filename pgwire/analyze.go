package pgwire

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

var parseOpts = zpgparse.ParseOptions{
	AllowSystemTime: true,
	AllowOnlineDDL:  true,
}

type parsedSimpleStmt struct {
	sql    string
	raw    *zpgparse.RawStmt
	parsed *zpgparse.ExtendedParseResult
}

// splitSimpleQueryExtended parses a PostgreSQL Simple Query ('Q') string once
// into individual non-empty statements, retaining single-statement pre-parsed
// ExtendedParseResult values so the driver can skip redundant SQL re-parsing.
func splitSimpleQueryExtended(input string) ([]parsedSimpleStmt, error) {
	if strings.TrimSpace(input) == "" {
		return nil, nil
	}
	ext, err := zpgparse.ParseExtended(input, parseOpts)
	if err != nil {
		return nil, err
	}
	if ext == nil || ext.ParseResult == nil || len(ext.ParseResult.Stmts) == 0 {
		return nil, nil
	}
	if len(ext.ParseResult.Stmts) == 1 {
		raw := ext.ParseResult.Stmts[0]
		if raw == nil || raw.Stmt == nil {
			return nil, nil
		}
		return []parsedSimpleStmt{{
			sql:    input,
			raw:    raw,
			parsed: ext,
		}}, nil
	}
	hasExtensions := len(ext.TemporalClauses) > 0 || len(ext.OnlineDDLClauses) > 0
	out := make([]parsedSimpleStmt, 0, len(ext.ParseResult.Stmts))
	for _, raw := range ext.ParseResult.Stmts {
		if raw == nil || raw.Stmt == nil {
			continue
		}
		start := int(raw.StmtLocation)
		if start < 0 || start > len(input) {
			continue
		}
		end := len(input)
		if raw.StmtLen > 0 && int(raw.StmtLen) <= len(input)-start {
			end = start + int(raw.StmtLen)
		}
		text := strings.TrimSpace(input[start:end])
		if text == "" {
			continue
		}
		var singleParsed *zpgparse.ExtendedParseResult
		if !hasExtensions {
			singleParsed = &zpgparse.ExtendedParseResult{
				ParseResult: &zpgparse.ParseResult{
					Version: ext.ParseResult.Version,
					Stmts: []*zpgparse.RawStmt{{
						Stmt:         raw.Stmt,
						StmtLocation: 0,
						StmtLen:      int32(len(text)),
					}},
				},
				LexicalPolicy: ext.LexicalPolicy,
			}
		}
		out = append(out, parsedSimpleStmt{
			sql:    text,
			raw:    raw,
			parsed: singleParsed,
		})
	}
	return out, nil
}

// parseSingleStatementExtended parses an Extended Query ('P') statement string
// once, returning both the full ExtendedParseResult and its single RawStmt.
// Returns (nil, nil, nil) for an empty query string (valid in PostgreSQL).
func parseSingleStatementExtended(input string) (*zpgparse.ExtendedParseResult, *zpgparse.RawStmt, error) {
	if strings.TrimSpace(input) == "" {
		return nil, nil, nil
	}
	ext, err := zpgparse.ParseExtended(input, parseOpts)
	if err != nil {
		return nil, nil, err
	}
	if ext == nil || ext.ParseResult == nil || len(ext.ParseResult.Stmts) == 0 {
		return nil, nil, nil
	}
	if len(ext.ParseResult.Stmts) > 1 {
		return nil, nil, &wireError{
			Severity: "ERROR",
			Code:     "42601",
			Message:  "cannot insert multiple commands into a prepared statement",
		}
	}
	return ext, ext.ParseResult.Stmts[0], nil
}

// parseSingleStatement parses an Extended Query ('P') statement string.
// Returns (nil, nil) for an empty query string (which is valid in PostgreSQL).
func parseSingleStatement(input string) (*zpgparse.RawStmt, error) {
	_, raw, err := parseSingleStatementExtended(input)
	return raw, err
}

// stmtReturnsRows reports whether a parsed statement produces a result row set
// (RowDescription + DataRows) rather than NoData.
func stmtReturnsRows(raw *zpgparse.RawStmt) bool {
	if raw == nil || raw.Stmt == nil {
		return false
	}
	n := raw.Stmt
	if sel := n.GetSelectStmt(); sel != nil {
		return sel.IntoClause == nil
	}
	if ins := n.GetInsertStmt(); ins != nil {
		return ins.ReturningClause != nil && len(ins.ReturningClause.Exprs) > 0
	}
	if upd := n.GetUpdateStmt(); upd != nil {
		return upd.ReturningClause != nil && len(upd.ReturningClause.Exprs) > 0
	}
	if del := n.GetDeleteStmt(); del != nil {
		return del.ReturningClause != nil && len(del.ReturningClause.Exprs) > 0
	}
	if mrg := n.GetMergeStmt(); mrg != nil {
		return mrg.ReturningClause != nil && len(mrg.ReturningClause.Exprs) > 0
	}
	if n.GetVariableShowStmt() != nil || n.GetExplainStmt() != nil {
		return true
	}
	if fetch := n.GetFetchStmt(); fetch != nil {
		return !fetch.Ismove
	}
	return false
}

// stmtCommandVerb returns the PostgreSQL command tag verb for row-returning
// statements.
func stmtCommandVerb(raw *zpgparse.RawStmt) string {
	if raw == nil || raw.Stmt == nil {
		return "SELECT"
	}
	n := raw.Stmt
	switch {
	case n.GetSelectStmt() != nil:
		return "SELECT"
	case n.GetInsertStmt() != nil:
		return "INSERT"
	case n.GetUpdateStmt() != nil:
		return "UPDATE"
	case n.GetDeleteStmt() != nil:
		return "DELETE"
	case n.GetMergeStmt() != nil:
		return "MERGE"
	case n.GetVariableShowStmt() != nil:
		return "SHOW"
	case n.GetExplainStmt() != nil:
		return "EXPLAIN"
	case n.GetFetchStmt() != nil:
		if n.GetFetchStmt().Ismove {
			return "MOVE"
		}
		return "FETCH"
	default:
		return "SELECT"
	}
}

func formatRowCommandTag(verb string, rowCount int64) string {
	switch verb {
	case "SHOW", "EXPLAIN":
		return verb
	case "INSERT":
		return fmt.Sprintf("INSERT 0 %d", rowCount)
	case "UPDATE", "DELETE", "SELECT", "MOVE", "FETCH", "MERGE":
		return fmt.Sprintf("%s %d", verb, rowCount)
	default:
		return fmt.Sprintf("SELECT %d", rowCount)
	}
}

type txStmtKind int

const (
	txStmtNone txStmtKind = iota
	txStmtBegin
	txStmtCommit
	txStmtRollback
	txStmtRollbackTo
	txStmtSavepoint
	txStmtRelease
	txStmtPrepareTx
)

type txStmtInfo struct {
	kind  txStmtKind
	chain bool
}

func classifyTxStmt(raw *zpgparse.RawStmt) txStmtInfo {
	if raw == nil || raw.Stmt == nil {
		return txStmtInfo{}
	}
	tx := raw.Stmt.GetTransactionStmt()
	if tx == nil {
		return txStmtInfo{}
	}
	switch tx.Kind {
	case zpgparse.TransactionStmtKind_TRANS_STMT_BEGIN,
		zpgparse.TransactionStmtKind_TRANS_STMT_START:
		return txStmtInfo{kind: txStmtBegin}
	case zpgparse.TransactionStmtKind_TRANS_STMT_COMMIT:
		return txStmtInfo{kind: txStmtCommit, chain: tx.Chain}
	case zpgparse.TransactionStmtKind_TRANS_STMT_ROLLBACK:
		return txStmtInfo{kind: txStmtRollback, chain: tx.Chain}
	case zpgparse.TransactionStmtKind_TRANS_STMT_ROLLBACK_TO:
		return txStmtInfo{kind: txStmtRollbackTo}
	case zpgparse.TransactionStmtKind_TRANS_STMT_SAVEPOINT:
		return txStmtInfo{kind: txStmtSavepoint}
	case zpgparse.TransactionStmtKind_TRANS_STMT_RELEASE:
		return txStmtInfo{kind: txStmtRelease}
	case zpgparse.TransactionStmtKind_TRANS_STMT_PREPARE:
		return txStmtInfo{kind: txStmtPrepareTx}
	default:
		return txStmtInfo{}
	}
}

type tableRef struct {
	schema string
	table  string
	alias  string
}

func (r tableRef) qualifiedSQL() string {
	if r.schema != "" {
		return quoteIdent(r.schema) + "." + quoteIdent(r.table)
	}
	return quoteIdent(r.table)
}

func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

type paramColHint struct {
	table    tableRef
	colName  string // empty if positional (e.g. INSERT without column list)
	colIndex int    // 0-based position when colName == ""
}

type paramAnalysis struct {
	maxParam     int
	explicitOIDs map[int]uint32
	colHints     map[int]paramColHint
}

const (
	maxWireParams     = 65535
	maxProtoWalkDepth = 1024
	maxProtoWalkNodes = 100_000
)

var (
	errProtoWalkDepth = &wireError{
		Severity: "ERROR",
		Code:     "54001",
		Message:  fmt.Sprintf("statement nesting depth exceeds maximum %d", maxProtoWalkDepth),
	}
	errProtoWalkNodes = &wireError{
		Severity: "ERROR",
		Code:     "54001",
		Message:  fmt.Sprintf("statement AST node count exceeds maximum %d", maxProtoWalkNodes),
	}
)

func tooManyParametersError(paramNum int) error {
	return &wireError{
		Severity: "ERROR",
		Code:     "54000",
		Message:  fmt.Sprintf("too many parameters: $%d exceeds maximum %d", paramNum, maxWireParams),
	}
}

func analyzeParams(raw *zpgparse.RawStmt) (paramAnalysis, error) {
	out := paramAnalysis{
		explicitOIDs: make(map[int]uint32),
		colHints:     make(map[int]paramColHint),
	}
	if raw == nil || raw.Stmt == nil {
		return out, nil
	}

	// 1. Walk the entire AST iteratively to discover all ParamRef numbers and direct TypeCasts.
	var paramErr error
	if err := walkProtoMessage(raw.Stmt.ProtoReflect(), func(msg protoreflect.Message) bool {
		switch node := msg.Interface().(type) {
		case *zpgparse.ParamRef:
			n := int(node.Number)
			if n <= 0 || n > maxWireParams {
				paramErr = tooManyParametersError(n)
				return false
			}
			if n > out.maxParam {
				out.maxParam = n
			}
		case *zpgparse.TypeCast:
			if node.Arg != nil {
				if pr := node.Arg.GetParamRef(); pr != nil && pr.Number > 0 && int(pr.Number) <= maxWireParams {
					if oid := extractTypeNameOID(node.TypeName); oid != 0 {
						if _, exists := out.explicitOIDs[int(pr.Number)]; !exists {
							out.explicitOIDs[int(pr.Number)] = oid
						}
					}
				}
			}
		case *zpgparse.SelectStmt:
			if node.LimitCount != nil {
				if pr := node.LimitCount.GetParamRef(); pr != nil && pr.Number > 0 && int(pr.Number) <= maxWireParams {
					if _, exists := out.explicitOIDs[int(pr.Number)]; !exists {
						out.explicitOIDs[int(pr.Number)] = oidInt8
					}
				}
			}
			if node.LimitOffset != nil {
				if pr := node.LimitOffset.GetParamRef(); pr != nil && pr.Number > 0 && int(pr.Number) <= maxWireParams {
					if _, exists := out.explicitOIDs[int(pr.Number)]; !exists {
						out.explicitOIDs[int(pr.Number)] = oidInt8
					}
				}
			}
		}
		return true
	}); err != nil {
		return paramAnalysis{}, err
	}
	if paramErr != nil {
		return paramAnalysis{}, paramErr
	}

	if out.maxParam == 0 {
		return out, nil
	}

	// 2. Collect table-column hints for DML/SELECT statements so Describe('S')
	// can resolve exact column OIDs for parameters without explicit casts.
	if err := collectTableHints(raw.Stmt, &out); err != nil {
		return paramAnalysis{}, err
	}
	return out, nil
}

type protoWalkFrame struct {
	msg   protoreflect.Message
	depth int
}

// walkProtoMessage performs a bounded iterative depth-first traversal of root.
// Returning false from visit stops traversal early without error. Exceeding
// maxProtoWalkDepth or maxProtoWalkNodes returns a statement_too_complex error.
func walkProtoMessage(root protoreflect.Message, visit func(protoreflect.Message) bool) error {
	if !root.IsValid() {
		return nil
	}
	stack := make([]protoWalkFrame, 1, 64)
	stack[0] = protoWalkFrame{msg: root, depth: 0}
	visited := 0

	for len(stack) > 0 {
		frame := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if !frame.msg.IsValid() {
			continue
		}
		if frame.depth > maxProtoWalkDepth {
			return errProtoWalkDepth
		}
		visited++
		if visited > maxProtoWalkNodes {
			return errProtoWalkNodes
		}
		if !visit(frame.msg) {
			return nil
		}

		nextDepth := frame.depth + 1
		var depthExceeded bool
		var nodesExceeded bool
		var children []protoreflect.Message
		frame.msg.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			switch {
			case fd.IsList():
				if fd.Kind() == protoreflect.MessageKind {
					list := v.List()
					if list.Len() > 0 && nextDepth > maxProtoWalkDepth {
						depthExceeded = true
						return false
					}
					for i := 0; i < list.Len(); i++ {
						if child := list.Get(i).Message(); child.IsValid() {
							children = append(children, child)
							if visited+len(stack)+len(children) > maxProtoWalkNodes {
								nodesExceeded = true
								return false
							}
						}
					}
				}
			case fd.IsMap():
				if fd.MapValue().Kind() == protoreflect.MessageKind {
					v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
						if nextDepth > maxProtoWalkDepth {
							depthExceeded = true
							return false
						}
						if child := mv.Message(); child.IsValid() {
							children = append(children, child)
							if visited+len(stack)+len(children) > maxProtoWalkNodes {
								nodesExceeded = true
								return false
							}
						}
						return true
					})
					if depthExceeded || nodesExceeded {
						return false
					}
				}
			case fd.Kind() == protoreflect.MessageKind:
				if child := v.Message(); child.IsValid() {
					if nextDepth > maxProtoWalkDepth {
						depthExceeded = true
						return false
					}
					children = append(children, child)
					if visited+len(stack)+len(children) > maxProtoWalkNodes {
						nodesExceeded = true
						return false
					}
				}
			}
			return true
		})
		if depthExceeded {
			return errProtoWalkDepth
		}
		if nodesExceeded {
			return errProtoWalkNodes
		}
		for i := len(children) - 1; i >= 0; i-- {
			stack = append(stack, protoWalkFrame{msg: children[i], depth: nextDepth})
		}
	}
	return nil
}

func extractTypeNameOID(tn *zpgparse.TypeName) uint32 {
	if tn == nil || len(tn.Names) == 0 {
		return 0
	}
	isArray := len(tn.ArrayBounds) > 0
	var lastName string
	for _, n := range tn.Names {
		if s := n.GetString_(); s != nil {
			lastName = s.Sval
		}
	}
	if lastName == "" {
		return 0
	}
	return typeNameToOID(lastName, isArray)
}

func rangeVarRef(rv *zpgparse.RangeVar) (tableRef, bool) {
	if rv == nil || rv.Relname == "" {
		return tableRef{}, false
	}
	alias := rv.Relname
	if rv.Alias != nil && rv.Alias.Aliasname != "" {
		alias = rv.Alias.Aliasname
	}
	return tableRef{
		schema: rv.Schemaname,
		table:  rv.Relname,
		alias:  alias,
	}, true
}

func collectTableHints(node *zpgparse.Node, out *paramAnalysis) error {
	if node == nil {
		return nil
	}
	if ins := node.GetInsertStmt(); ins != nil {
		ref, ok := rangeVarRef(ins.Relation)
		if !ok {
			return nil
		}
		colNames := make([]string, 0, len(ins.Cols))
		for _, c := range ins.Cols {
			if rt := c.GetResTarget(); rt != nil {
				colNames = append(colNames, rt.Name)
			}
		}
		if ins.SelectStmt != nil {
			if sel := ins.SelectStmt.GetSelectStmt(); sel != nil {
				for _, rowList := range sel.ValuesLists {
					lst := rowList.GetList()
					if lst == nil {
						continue
					}
					for idx, item := range lst.Items {
						if pr := item.GetParamRef(); pr != nil && pr.Number > 0 && int(pr.Number) <= maxWireParams {
							pnum := int(pr.Number)
							if _, has := out.explicitOIDs[pnum]; has {
								continue
							}
							if idx < len(colNames) {
								out.colHints[pnum] = paramColHint{table: ref, colName: colNames[idx]}
							} else if len(colNames) == 0 {
								out.colHints[pnum] = paramColHint{table: ref, colIndex: idx}
							}
						}
					}
				}
			}
		}
		return nil
	}
	if upd := node.GetUpdateStmt(); upd != nil {
		ref, ok := rangeVarRef(upd.Relation)
		if !ok {
			return nil
		}
		tables := map[string]tableRef{strings.ToLower(ref.alias): ref}
		for _, f := range upd.FromClause {
			if err := collectFromTables(f, tables); err != nil {
				return err
			}
		}
		for _, tgt := range upd.TargetList {
			rt := tgt.GetResTarget()
			if rt == nil || rt.Val == nil {
				continue
			}
			if pr := rt.Val.GetParamRef(); pr != nil && pr.Number > 0 && int(pr.Number) <= maxWireParams {
				pnum := int(pr.Number)
				if _, has := out.explicitOIDs[pnum]; !has {
					out.colHints[pnum] = paramColHint{table: ref, colName: rt.Name}
				}
			}
		}
		if upd.WhereClause != nil {
			return collectExprColHints(upd.WhereClause, tables, ref, out)
		}
		return nil
	}
	if del := node.GetDeleteStmt(); del != nil {
		ref, ok := rangeVarRef(del.Relation)
		if !ok {
			return nil
		}
		tables := map[string]tableRef{strings.ToLower(ref.alias): ref}
		for _, u := range del.UsingClause {
			if err := collectFromTables(u, tables); err != nil {
				return err
			}
		}
		if del.WhereClause != nil {
			return collectExprColHints(del.WhereClause, tables, ref, out)
		}
		return nil
	}
	if sel := node.GetSelectStmt(); sel != nil {
		tables := make(map[string]tableRef)
		var single tableRef
		for _, f := range sel.FromClause {
			if err := collectFromTables(f, tables); err != nil {
				return err
			}
		}
		if len(tables) == 1 {
			for _, ref := range tables {
				single = ref
			}
		}
		if sel.WhereClause != nil && len(tables) > 0 {
			return collectExprColHints(sel.WhereClause, tables, single, out)
		}
	}
	return nil
}

func collectFromTables(root *zpgparse.Node, tables map[string]tableRef) error {
	if root == nil {
		return nil
	}
	type joinFrame struct {
		node  *zpgparse.Node
		depth int
	}
	stack := []joinFrame{{node: root, depth: 0}}
	visited := 0
	for len(stack) > 0 {
		frame := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if frame.node == nil {
			continue
		}
		if frame.depth > maxProtoWalkDepth {
			return errProtoWalkDepth
		}
		visited++
		if visited > maxProtoWalkNodes {
			return errProtoWalkNodes
		}
		if rv := frame.node.GetRangeVar(); rv != nil {
			if ref, ok := rangeVarRef(rv); ok {
				tables[strings.ToLower(ref.alias)] = ref
				tables[strings.ToLower(ref.table)] = ref
			}
			continue
		}
		if je := frame.node.GetJoinExpr(); je != nil {
			if je.Rarg != nil {
				stack = append(stack, joinFrame{node: je.Rarg, depth: frame.depth + 1})
			}
			if je.Larg != nil {
				stack = append(stack, joinFrame{node: je.Larg, depth: frame.depth + 1})
			}
		}
	}
	return nil
}

func collectExprColHints(exprNode *zpgparse.Node, tables map[string]tableRef, defaultTable tableRef, out *paramAnalysis) error {
	if exprNode == nil {
		return nil
	}
	return walkProtoMessage(exprNode.ProtoReflect(), func(msg protoreflect.Message) bool {
		ae, ok := msg.Interface().(*zpgparse.A_Expr)
		if !ok || ae.Lexpr == nil || ae.Rexpr == nil {
			return true
		}
		// Check col <op> $N or $N <op> col.
		if cr := ae.Lexpr.GetColumnRef(); cr != nil {
			if pr := ae.Rexpr.GetParamRef(); pr != nil && pr.Number > 0 && int(pr.Number) <= maxWireParams {
				recordColRefHint(int(pr.Number), cr, tables, defaultTable, out)
			}
		} else if cr := ae.Rexpr.GetColumnRef(); cr != nil {
			if pr := ae.Lexpr.GetParamRef(); pr != nil && pr.Number > 0 && int(pr.Number) <= maxWireParams {
				recordColRefHint(int(pr.Number), cr, tables, defaultTable, out)
			}
		}
		return true
	})
}

func recordColRefHint(pnum int, cr *zpgparse.ColumnRef, tables map[string]tableRef, defaultTable tableRef, out *paramAnalysis) {
	if pnum <= 0 || pnum > maxWireParams {
		return
	}
	if _, has := out.explicitOIDs[pnum]; has {
		return
	}
	if _, has := out.colHints[pnum]; has {
		return
	}
	var parts []string
	for _, f := range cr.Fields {
		if s := f.GetString_(); s != nil {
			parts = append(parts, s.Sval)
		}
	}
	if len(parts) == 1 && defaultTable.table != "" {
		out.colHints[pnum] = paramColHint{table: defaultTable, colName: parts[0]}
	} else if len(parts) >= 2 {
		tblAlias := strings.ToLower(parts[len(parts)-2])
		colName := parts[len(parts)-1]
		if ref, ok := tables[tblAlias]; ok {
			out.colHints[pnum] = paramColHint{table: ref, colName: colName}
		}
	}
}

func staticDescribeColumns(raw *zpgparse.RawStmt) ([]columnDesc, bool) {
	if raw == nil || raw.Stmt == nil {
		return nil, false
	}
	n := raw.Stmt
	if show := n.GetVariableShowStmt(); show != nil {
		if strings.EqualFold(show.Name, "all") {
			return []columnDesc{
				{Name: "name", TypeOID: oidText, TypeSize: -1, TypeMod: -1},
				{Name: "setting", TypeOID: oidText, TypeSize: -1, TypeMod: -1},
				{Name: "description", TypeOID: oidText, TypeSize: -1, TypeMod: -1},
			}, true
		}
		return []columnDesc{
			{Name: strings.ToLower(show.Name), TypeOID: oidText, TypeSize: -1, TypeMod: -1},
		}, true
	}
	if n.GetExplainStmt() != nil {
		return []columnDesc{
			{Name: "QUERY PLAN", TypeOID: oidText, TypeSize: -1, TypeMod: -1},
		}, true
	}
	return nil, false
}

func selectHasLockingClause(sel *zpgparse.SelectStmt) (bool, error) {
	if sel == nil {
		return false, nil
	}
	found := false
	err := walkProtoMessage(sel.ProtoReflect(), func(msg protoreflect.Message) bool {
		if sub, ok := msg.Interface().(*zpgparse.SelectStmt); ok && len(sub.LockingClause) > 0 {
			found = true
			return false
		}
		return true
	})
	return found, err
}

func stripSelectLockingClauses(sel *zpgparse.SelectStmt) error {
	if sel == nil {
		return nil
	}
	return walkProtoMessage(sel.ProtoReflect(), func(msg protoreflect.Message) bool {
		if sub, ok := msg.Interface().(*zpgparse.SelectStmt); ok && len(sub.LockingClause) > 0 {
			sub.LockingClause = nil
		}
		return true
	})
}

// buildDirectDescribeSQL prepares SQL for bind-only queryDescriber.DescribeQuery.
// Unlike the fallback SELECT-wrapper probe, DescribeQuery binds SELECT,
// data-modifying CTEs, and DML RETURNING statements directly without executing
// or taking data locks; only SelectStmt LockingClause (FOR UPDATE/SHARE),
// including inside nested CTEs/subqueries, needs to be stripped if present.
// FETCH statements are excluded (ok=false).
func buildDirectDescribeSQL(raw *zpgparse.RawStmt, rawSQL string) (string, bool) {
	if raw == nil || raw.Stmt == nil {
		return "", false
	}
	n := raw.Stmt
	if sel := n.GetSelectStmt(); sel != nil && sel.IntoClause == nil {
		hasLock, err := selectHasLockingClause(sel)
		if err != nil {
			return "", false
		}
		if hasLock {
			cloned := proto.Clone(sel).(*zpgparse.SelectStmt)
			if err := stripSelectLockingClauses(cloned); err != nil {
				return "", false
			}
			deparsed, err := zpgparse.Deparse(&zpgparse.ParseResult{
				Stmts: []*zpgparse.RawStmt{{Stmt: &zpgparse.Node{Node: &zpgparse.Node_SelectStmt{SelectStmt: cloned}}}},
			})
			if err != nil || deparsed == "" {
				return "", false
			}
			return deparsed, true
		}
		return rawSQL, true
	}
	if ins := n.GetInsertStmt(); ins != nil && ins.ReturningClause != nil && len(ins.ReturningClause.Exprs) > 0 {
		return rawSQL, true
	}
	if upd := n.GetUpdateStmt(); upd != nil && upd.ReturningClause != nil && len(upd.ReturningClause.Exprs) > 0 {
		return rawSQL, true
	}
	if del := n.GetDeleteStmt(); del != nil && del.ReturningClause != nil && len(del.ReturningClause.Exprs) > 0 {
		return rawSQL, true
	}
	if mrg := n.GetMergeStmt(); mrg != nil && mrg.ReturningClause != nil && len(mrg.ReturningClause.Exprs) > 0 {
		return rawSQL, true
	}
	return "", false
}

func isSQLIdentByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '$' || b >= 0x80
}

func matchDollarQuoteTag(s string, start int) (string, bool) {
	if start >= len(s) || s[start] != '$' {
		return "", false
	}
	if start > 0 && isSQLIdentByte(s[start-1]) {
		return "", false
	}
	end := start + 1
	if end < len(s) && s[end] == '$' {
		return "$$", true
	}
	if end >= len(s) {
		return "", false
	}
	first := s[end]
	if !((first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || first == '_' || first >= 0x80) {
		return "", false
	}
	end++
	for end < len(s) {
		b := s[end]
		if b == '$' {
			return s[start : end+1], true
		}
		if !((b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b >= 0x80) {
			return "", false
		}
		end++
	}
	return "", false
}

// stripTrailingSemicolonsSQL strips trailing top-level ';' statement terminators
// outside string literals, identifiers, dollar-quotes, and SQL comments while
// preserving trailing comments (e.g. "SELECT 1; -- comment" -> "SELECT 1 -- comment").
func stripTrailingSemicolonsSQL(s string) string {
	var trailingSemis []int
	for i := 0; i < len(s); {
		b := s[i]
		switch b {
		case ' ', '\t', '\n', '\r', '\f', '\v':
			i++
		case ';':
			trailingSemis = append(trailingSemis, i)
			i++
		case '-':
			if i+1 < len(s) && s[i+1] == '-' {
				i += 2
				for i < len(s) && s[i] != '\n' {
					i++
				}
				continue
			}
			trailingSemis = trailingSemis[:0]
			i++
		case '/':
			if i+1 < len(s) && s[i+1] == '*' {
				depth := 1
				i += 2
				for i < len(s) && depth > 0 {
					if i+1 < len(s) && s[i] == '/' && s[i+1] == '*' {
						depth++
						i += 2
					} else if i+1 < len(s) && s[i] == '*' && s[i+1] == '/' {
						depth--
						i += 2
					} else {
						i++
					}
				}
				continue
			}
			trailingSemis = trailingSemis[:0]
			i++
		case '\'':
			trailingSemis = trailingSemis[:0]
			isEscape := i > 0 && (s[i-1] == 'E' || s[i-1] == 'e') && (i == 1 || !isSQLIdentByte(s[i-2]))
			i++
			for i < len(s) {
				if isEscape && s[i] == '\\' {
					i += 2
					continue
				}
				if s[i] == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case '"':
			trailingSemis = trailingSemis[:0]
			i++
			for i < len(s) {
				if s[i] == '"' {
					if i+1 < len(s) && s[i+1] == '"' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case '$':
			trailingSemis = trailingSemis[:0]
			if tag, ok := matchDollarQuoteTag(s, i); ok {
				i += len(tag)
				if closeIdx := strings.Index(s[i:], tag); closeIdx >= 0 {
					i += closeIdx + len(tag)
				} else {
					i = len(s)
				}
			} else {
				i++
			}
		default:
			trailingSemis = trailingSemis[:0]
			i++
		}
	}
	if len(trailingSemis) == 0 {
		return strings.TrimSpace(s)
	}
	var out strings.Builder
	out.Grow(len(s) - len(trailingSemis))
	prev := 0
	for _, pos := range trailingSemis {
		out.WriteString(s[prev:pos])
		prev = pos + 1
	}
	out.WriteString(s[prev:])
	return strings.TrimSpace(out.String())
}

// buildDescribeProbe constructs a side-effect-free 0-row SELECT probe query
// that discovers exact result column names, OIDs, and modifiers through
// SuperSQL's binder for non-queryDescriber drivers. For SHOW and EXPLAIN it
// returns static columns directly.
func buildDescribeProbe(raw *zpgparse.RawStmt, rawSQL string) (staticCols []columnDesc, probeSQL string, ok bool) {
	if raw == nil || raw.Stmt == nil {
		return nil, "", false
	}
	if cols, isStatic := staticDescribeColumns(raw); isStatic {
		return cols, "", true
	}
	n := raw.Stmt
	if sel := n.GetSelectStmt(); sel != nil && sel.IntoClause == nil {
		innerSQL := stripTrailingSemicolonsSQL(rawSQL)
		hasLock, err := selectHasLockingClause(sel)
		if err != nil {
			return nil, "", false
		}
		if hasLock {
			cloned := proto.Clone(sel).(*zpgparse.SelectStmt)
			if err := stripSelectLockingClauses(cloned); err != nil {
				return nil, "", false
			}
			deparsed, err := zpgparse.Deparse(&zpgparse.ParseResult{
				Stmts: []*zpgparse.RawStmt{{Stmt: &zpgparse.Node{Node: &zpgparse.Node_SelectStmt{SelectStmt: cloned}}}},
			})
			if err != nil || deparsed == "" {
				return nil, "", false
			}
			innerSQL = deparsed
		}
		return nil, "SELECT * FROM (" + innerSQL + "\n) AS _pgwire_desc WHERE false", true
	}
	// DML with RETURNING: synthesize SELECT <returning> FROM <relations...> WHERE false.
	var rel *zpgparse.RangeVar
	var extraFrom []*zpgparse.Node
	var returning *zpgparse.ReturningClause
	var withClause *zpgparse.WithClause
	switch {
	case n.GetInsertStmt() != nil:
		s := n.GetInsertStmt()
		rel, returning, withClause = s.Relation, s.ReturningClause, s.WithClause
	case n.GetUpdateStmt() != nil:
		s := n.GetUpdateStmt()
		rel, returning, withClause = s.Relation, s.ReturningClause, s.WithClause
		extraFrom = s.FromClause
	case n.GetDeleteStmt() != nil:
		s := n.GetDeleteStmt()
		rel, returning, withClause = s.Relation, s.ReturningClause, s.WithClause
		extraFrom = s.UsingClause
	case n.GetMergeStmt() != nil:
		s := n.GetMergeStmt()
		rel, returning, withClause = s.Relation, s.ReturningClause, s.WithClause
		if s.SourceRelation != nil {
			extraFrom = []*zpgparse.Node{s.SourceRelation}
		}
	}
	if rel != nil && returning != nil && len(returning.Exprs) > 0 {
		fromClause := make([]*zpgparse.Node, 0, 1+len(extraFrom))
		fromClause = append(fromClause, &zpgparse.Node{Node: &zpgparse.Node_RangeVar{RangeVar: rel}})
		fromClause = append(fromClause, extraFrom...)
		synth := &zpgparse.SelectStmt{
			TargetList: returning.Exprs,
			FromClause: fromClause,
			WithClause: withClause,
			WhereClause: &zpgparse.Node{
				Node: &zpgparse.Node_AConst{
					AConst: &zpgparse.A_Const{
						Val: &zpgparse.A_Const_Boolval{
							Boolval: &zpgparse.Boolean{Boolval: false},
						},
					},
				},
			},
		}
		deparsed, err := zpgparse.Deparse(&zpgparse.ParseResult{
			Stmts: []*zpgparse.RawStmt{{Stmt: &zpgparse.Node{Node: &zpgparse.Node_SelectStmt{SelectStmt: synth}}}},
		})
		if err == nil && deparsed != "" {
			return nil, deparsed, true
		}
	}
	return nil, "", false
}
