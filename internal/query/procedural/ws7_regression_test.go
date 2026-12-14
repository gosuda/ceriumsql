package procedural

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

type ws7CatalogSnapshot struct {
	descriptors []*model.Descriptor
}

func (s ws7CatalogSnapshot) Timestamp() model.Timestamp { return 1 }

func (s ws7CatalogSnapshot) Resolve(_ context.Context, name model.NamespaceName) (catalog.PublishedDescriptor, error) {
	for _, d := range s.descriptors {
		if d.Name() == name {
			return catalog.PublishedDescriptor{Descriptor: d, PublishedAt: 1}, nil
		}
	}
	return catalog.PublishedDescriptor{}, catalog.ErrUnknownObject
}

func (s ws7CatalogSnapshot) Descriptor(_ context.Context, id model.ObjectID) (catalog.PublishedDescriptor, error) {
	for _, d := range s.descriptors {
		if d.ID() == id {
			return catalog.PublishedDescriptor{Descriptor: d, PublishedAt: 1}, nil
		}
	}
	return catalog.PublishedDescriptor{}, catalog.ErrUnknownObject
}

func (s ws7CatalogSnapshot) ScanNamespace(_ context.Context, parent model.ObjectID, kind model.ObjectKind, fn func(catalog.PublishedDescriptor) error) error {
	for _, d := range s.descriptors {
		if d.Name().Parent == parent && d.Kind() == kind {
			if err := fn(catalog.PublishedDescriptor{Descriptor: d, PublishedAt: 1}); err != nil {
				return err
			}
		}
	}
	return nil
}

func ws7TestDescriptor(t *testing.T, spec model.DescriptorSpec) *model.Descriptor {
	t.Helper()
	d, err := model.NewDescriptor(t.Context(), spec, model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 64, MaxDepth: 64})
	if err != nil {
		t.Fatalf("NewDescriptor: %v", err)
	}
	return d
}

func ws7TableSnapshot(t *testing.T) ws7CatalogSnapshot {
	t.Helper()
	int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	textLayout := model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1, Collation: 950}}
	schema := ws7TestDescriptor(t, model.DescriptorSpec{
		ID:      10,
		OID:     10010,
		Version: 1,
		State:   model.StatePublic,
		Name:    model.NamespaceName{Kind: model.ObjectSchema, Name: "public"},
		Schema:  &model.SchemaMetadata{Owner: 10},
	})
	table := ws7TestDescriptor(t, model.DescriptorSpec{
		ID:       11,
		OID:      10011,
		Version:  3,
		State:    model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "t"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner:                 10,
			ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: int4Layout, Nullable: true},
				{ID: 2, Name: "name", State: model.StatePublic, Layout: textLayout, Nullable: true},
			},
		},
	})
	return ws7CatalogSnapshot{descriptors: []*model.Descriptor{schema, table}}
}

type ws7Executor struct {
	onSQL        func(context.Context, SQLRequest) (SQLResult, error)
	onTxControl  func(context.Context, TransactionCommand) error
	onSubtx      func(context.Context, func(context.Context) error) error
	onRunRoutine func(context.Context, RoutineInvocation, func(context.Context) (SQLResult, error)) (SQLResult, error)
}

func (e *ws7Executor) RunRoutine(ctx context.Context, inv RoutineInvocation, fn func(context.Context) (SQLResult, error)) (SQLResult, error) {
	if e.onRunRoutine != nil {
		return e.onRunRoutine(ctx, inv, fn)
	}
	return fn(ctx)
}

func (e *ws7Executor) ExecuteSQL(ctx context.Context, req SQLRequest) (SQLResult, error) {
	if e.onSQL != nil {
		return e.onSQL(ctx, req)
	}
	return SQLResult{}, fmt.Errorf("unexpected ExecuteSQL")
}

func (e *ws7Executor) RunSubtransaction(ctx context.Context, fn func(context.Context) error) error {
	if e.onSubtx != nil {
		return e.onSubtx(ctx, fn)
	}
	return fn(ctx)
}

func (e *ws7Executor) ValidateRoutineValue(context.Context, model.TypeLayout, model.Value) error {
	return nil
}

func (e *ws7Executor) TransactionControl(ctx context.Context, cmd TransactionCommand) error {
	if e.onTxControl != nil {
		return e.onTxControl(ctx, cmd)
	}
	return nil
}

func (e *ws7Executor) DeferTrigger(context.Context, DeferredTrigger) error { return nil }
func (e *ws7Executor) TriggerDeferred(context.Context, model.TriggerDescriptor) (bool, error) {
	return false, nil
}
func (e *ws7Executor) InvokeNativeTrigger(context.Context, model.FunctionID, TriggerContext) (*model.Row, bool, error) {
	return nil, false, nil
}
func (e *ws7Executor) Report(context.Context, model.Error) {}

func ws7Deparse(t *testing.T, raw *zpgparse.RawStmt) string {
	t.Helper()
	text, err := zpgparse.Deparse(&zpgparse.ParseResult{Stmts: []*zpgparse.RawStmt{raw}})
	if err != nil {
		t.Fatalf("Deparse: %v", err)
	}
	return text
}

func ws7DeparseQuery(t *testing.T, p *Program, index int) string {
	t.Helper()
	raw, err := p.rawStatement(index)
	if err != nil {
		t.Fatalf("rawStatement(%d): %v", index, err)
	}
	return ws7Deparse(t, raw)
}

func ws7MarshalNode(t *testing.T, sql string) queryEncoding {
	t.Helper()
	parsed, err := zpgparse.Parse(sql)
	if err != nil || len(parsed.Stmts) != 1 {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	data, err := proto.Marshal(parsed.Stmts[0].Stmt)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return queryEncoding{Node: data}
}

// WS7-3: ExecuteTrigger must enforce callDepthKey against MaxDepth and pass
// the incremented context into RunRoutine so recursive triggers cannot overflow
// the Go stack even if TriggerRuntime is bypassed or re-entered.
func TestExecuteTriggerEnforcesCallDepth(t *testing.T) {
	limits := DefaultLimits()
	limits.MaxDepth = 2

	rowLayout := model.TypeLayout{
		Type:       model.Type{ID: 2249, Storage: model.TypeComposite, Modifier: -1},
		Children:   []model.TypeLayout{{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}},
		FieldNames: []string{"id"},
	}
	def, err := encodeProgram(t.Context(), programEncoding{
		Format:   programFormat,
		Language: "plpgsql",
		Result:   model.TypeLayout{Type: model.Type{ID: 2279, Storage: model.TypeAny, Modifier: -1}},
		Datums:   []datum{{Kind: datumRecord, Name: "new", Layout: rowLayout}},
		NewDatum: 1,
		Queries:  []queryEncoding{ws7MarshalNode(t, "SELECT 1")},
		Statements: []statement{{
			Kind: stmtBlock,
			Body: []statement{
				{Kind: stmtPerform, Query: 1},
				{Kind: stmtReturn, Target: 1},
			},
		}},
	}, limits)
	if err != nil {
		t.Fatalf("encodeProgram: %v", err)
	}
	program, err := Decode(t.Context(), def, limits)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}

	trigger := TriggerContext{
		Name:   "rec_trig",
		Timing: "before",
		Event:  "INSERT",
		Level:  "row",
		Layout: rowLayout,
		New:    &model.Row{Values: []model.Value{model.Int64Val(1)}},
	}

	calls := 0
	exec := &ws7Executor{}
	exec.onSQL = func(ctx context.Context, _ SQLRequest) (SQLResult, error) {
		calls++
		_, _, err := program.ExecuteTrigger(ctx, trigger)
		if err != nil {
			return SQLResult{}, err
		}
		return SQLResult{}, nil
	}

	ctx := WithSQLExecutor(t.Context(), exec)
	_, _, err = program.ExecuteTrigger(ctx, trigger)
	if !errors.Is(err, ErrLimit) {
		t.Fatalf("ExecuteTrigger err = %v, want ErrLimit", err)
	}
	if calls != limits.MaxDepth {
		t.Fatalf("recursive calls before ErrLimit = %d, want %d", calls, limits.MaxDepth)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = program.ExecuteTrigger(canceled, trigger)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ExecuteTrigger err = %v, want context.Canceled", err)
	}
}

// WS7-3: SetResolver updates only the resolver while keeping live trigger depth
// and statement stack intact across capability frame reloads.
func TestTriggerRuntimeSetResolverPreservesDepthAndStack(t *testing.T) {
	r1, err := NewResolver(t.Context(), nil, nil, DefaultLimits())
	if err != nil {
		t.Fatalf("NewResolver r1: %v", err)
	}
	r2, err := NewResolver(t.Context(), nil, nil, DefaultLimits())
	if err != nil {
		t.Fatalf("NewResolver r2: %v", err)
	}

	var nilRuntime *TriggerRuntime
	if err := nilRuntime.SetResolver(r1); !errors.Is(err, ErrInvalidProgram) {
		t.Fatalf("nil.SetResolver err = %v, want ErrInvalidProgram", err)
	}

	runtime, err := NewTriggerRuntime(r1, DefaultLimits())
	if err != nil {
		t.Fatalf("NewTriggerRuntime: %v", err)
	}
	if err := runtime.SetResolver(nil); !errors.Is(err, ErrInvalidProgram) {
		t.Fatalf("SetResolver(nil) err = %v, want ErrInvalidProgram", err)
	}

	runtime.depth = 3
	runtime.stack = []triggerStatement{{table: 42, event: model.TriggerInsert}}

	if err := runtime.SetResolver(r2); err != nil {
		t.Fatalf("SetResolver(r2): %v", err)
	}
	if runtime.resolver != r2 {
		t.Fatal("resolver was not updated")
	}
	depth, err := runtime.TriggerDepth(t.Context())
	if err != nil || depth != 3 {
		t.Fatalf("TriggerDepth = (%d, %v), want (3, nil)", depth, err)
	}
	if len(runtime.stack) != 1 || runtime.stack[0].table != 42 || runtime.stack[0].event != model.TriggerInsert {
		t.Fatalf("stack mutated across SetResolver: %+v", runtime.stack)
	}
}

// WS7-12: Simple CASE evaluates its test expression, updates the case variable's
// layout and value, and matches the right WHEN branch for both int and text.
func TestSimpleCaseEvaluatesAndAssignsTestExpression(t *testing.T) {
	t.Run("int4", func(t *testing.T) {
		parsed, err := zpgparse.Parse(`DO $$
			DECLARE
				x int;
				res int;
			BEGIN
				CASE x
					WHEN 1 THEN res := 10;
					WHEN 2 THEN res := 20;
					ELSE res := 30;
				END CASE;
			END
		$$`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		program, _, err := (Compiler{Limits: DefaultLimits()}).CompileInline(t.Context(), parsed.Stmts[0].Stmt.GetDoStmt(), ws7CatalogSnapshot{}, loopTestBindOptions())
		if err != nil {
			t.Fatalf("CompileInline: %v", err)
		}
		caseStmt := program.statements[0].Body[0]
		if caseStmt.Kind != stmtCase || caseStmt.Query == 0 || caseStmt.Target <= 0 {
			t.Fatalf("unexpected case statement: %+v", caseStmt)
		}
		xIdx := loopTestDatumIndex(t, program, "x")
		resIdx := loopTestDatumIndex(t, program, "res")
		caseVarIdx := caseStmt.Target - 1

		testKey := ws7DeparseQuery(t, program, caseStmt.Query)
		when1Key := ws7DeparseQuery(t, program, caseStmt.Branches[0].Query)
		when2Key := ws7DeparseQuery(t, program, caseStmt.Branches[1].Query)
		assign20Key := ws7DeparseQuery(t, program, caseStmt.Branches[1].Body[0].Query)

		int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
		boolLayout := model.TypeLayout{Type: model.Type{ID: 16, Storage: model.TypeBoolean, Modifier: -1}}

		exec := &ws7Executor{
			onSQL: func(_ context.Context, req SQLRequest) (SQLResult, error) {
				switch ws7Deparse(t, req.Statement) {
				case testKey:
					return SQLResult{Columns: []model.TypeLayout{int4Layout}, Rows: [][]model.Value{{req.Parameters[xIdx].Value}}}, nil
				case when1Key:
					v := req.Parameters[caseVarIdx].Value
					return SQLResult{Columns: []model.TypeLayout{boolLayout}, Rows: [][]model.Value{{model.BoolVal(!v.IsNull && v.IntVal == 1)}}}, nil
				case when2Key:
					v := req.Parameters[caseVarIdx].Value
					return SQLResult{Columns: []model.TypeLayout{boolLayout}, Rows: [][]model.Value{{model.BoolVal(!v.IsNull && v.IntVal == 2)}}}, nil
				case assign20Key:
					return SQLResult{Columns: []model.TypeLayout{int4Layout}, Rows: [][]model.Value{{model.Int64Val(20)}}}, nil
				default:
					return SQLResult{}, fmt.Errorf("unexpected query %q", ws7Deparse(t, req.Statement))
				}
			},
		}
		f := program.newTestFrame(exec)
		f.values[xIdx], f.assigned[xIdx] = model.Int64Val(2), true
		if _, err := f.runStatement(t.Context(), caseStmt); err != nil {
			t.Fatalf("runStatement: %v", err)
		}
		if f.values[resIdx].IntVal != 20 {
			t.Fatalf("res = %+v, want 20", f.values[resIdx])
		}
		if f.values[caseVarIdx].IsNull || f.values[caseVarIdx].IntVal != 2 {
			t.Fatalf("case variable = %+v, want 2", f.values[caseVarIdx])
		}
	})

	t.Run("text", func(t *testing.T) {
		parsed, err := zpgparse.Parse(`DO $$
			DECLARE
				s text;
				res int;
			BEGIN
				CASE s
					WHEN 'a' THEN res := 1;
					WHEN 'b' THEN res := 2;
				END CASE;
			END
		$$`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		program, _, err := (Compiler{Limits: DefaultLimits()}).CompileInline(t.Context(), parsed.Stmts[0].Stmt.GetDoStmt(), ws7CatalogSnapshot{}, loopTestBindOptions())
		if err != nil {
			t.Fatalf("CompileInline (text CASE): %v", err)
		}
		caseStmt := program.statements[0].Body[0]
		sIdx := loopTestDatumIndex(t, program, "s")
		resIdx := loopTestDatumIndex(t, program, "res")
		caseVarIdx := caseStmt.Target - 1

		testKey := ws7DeparseQuery(t, program, caseStmt.Query)
		whenAKey := ws7DeparseQuery(t, program, caseStmt.Branches[0].Query)
		whenBKey := ws7DeparseQuery(t, program, caseStmt.Branches[1].Query)
		assign2Key := ws7DeparseQuery(t, program, caseStmt.Branches[1].Body[0].Query)

		textLayout := model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1, Collation: 950}}
		int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
		boolLayout := model.TypeLayout{Type: model.Type{ID: 16, Storage: model.TypeBoolean, Modifier: -1}}

		exec := &ws7Executor{
			onSQL: func(_ context.Context, req SQLRequest) (SQLResult, error) {
				switch ws7Deparse(t, req.Statement) {
				case testKey:
					return SQLResult{Columns: []model.TypeLayout{textLayout}, Rows: [][]model.Value{{req.Parameters[sIdx].Value}}}, nil
				case whenAKey:
					v := req.Parameters[caseVarIdx].Value
					return SQLResult{Columns: []model.TypeLayout{boolLayout}, Rows: [][]model.Value{{model.BoolVal(!v.IsNull && v.StrVal == "a")}}}, nil
				case whenBKey:
					v := req.Parameters[caseVarIdx].Value
					return SQLResult{Columns: []model.TypeLayout{boolLayout}, Rows: [][]model.Value{{model.BoolVal(!v.IsNull && v.StrVal == "b")}}}, nil
				case assign2Key:
					return SQLResult{Columns: []model.TypeLayout{int4Layout}, Rows: [][]model.Value{{model.Int64Val(2)}}}, nil
				default:
					return SQLResult{}, fmt.Errorf("unexpected query %q", ws7Deparse(t, req.Statement))
				}
			},
		}
		f := program.newTestFrame(exec)
		f.values[sIdx], f.assigned[sIdx] = model.StringVal("b"), true
		if _, err := f.runStatement(t.Context(), caseStmt); err != nil {
			t.Fatalf("runStatement: %v", err)
		}
		if f.values[resIdx].IntVal != 2 {
			t.Fatalf("res = %+v, want 2", f.values[resIdx])
		}
		if f.layouts[caseVarIdx].Type.ID != 25 || f.values[caseVarIdx].StrVal != "b" {
			t.Fatalf("case var layout=%+v value=%+v, want text 'b'", f.layouts[caseVarIdx], f.values[caseVarIdx])
		}
	})
}

// WS7-12: Bound-cursor FOR r IN cur(...) LOOP binds arguments into CursorArgRow,
// executes CursorQuery, tracks open cursor state while iterating, closes cursor
// on exit/EXIT/error, and rejects already-open cursors with 42P03.
func TestBoundCursorForLoopExecutesCursorQueryAndCloses(t *testing.T) {
	int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}

	t.Run("parameterized", func(t *testing.T) {
		parsed, err := zpgparse.Parse(`DO $$
			DECLARE
				cur CURSOR (n int) FOR SELECT n + 1 AS val;
				total int;
			BEGIN
				FOR r IN cur(5) LOOP
					total := 1;
				END LOOP;
			END
		$$`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		program, _, err := (Compiler{Limits: DefaultLimits()}).CompileInline(t.Context(), parsed.Stmts[0].Stmt.GetDoStmt(), ws7CatalogSnapshot{}, loopTestBindOptions())
		if err != nil {
			t.Fatalf("CompileInline: %v", err)
		}
		loop := program.statements[0].Body[0]
		curIdx := loopTestDatumIndex(t, program, "cur")
		argIdx := loopTestDatumIndex(t, program, "n")
		if loop.Kind != stmtLoop || loop.LoopKind != "forc" || loop.Cursor != curIdx+1 {
			t.Fatalf("compiled forc loop = %+v, want Cursor=%d", loop, curIdx+1)
		}
		curDef := program.datums[curIdx]
		argKey := ws7DeparseQuery(t, program, loop.Parameters[5])
		cursorKey := ws7DeparseQuery(t, program, curDef.CursorQuery)
		bodyKey := ws7DeparseQuery(t, program, loop.Body[0].Query)

		var f *frame
		sawOpenInBody := 0
		sawBoundArg := int64(0)
		exec := &ws7Executor{
			onSQL: func(_ context.Context, req SQLRequest) (SQLResult, error) {
				switch ws7Deparse(t, req.Statement) {
				case argKey:
					return SQLResult{Columns: []model.TypeLayout{int4Layout}, Rows: [][]model.Value{{model.Int64Val(5)}}}, nil
				case cursorKey:
					sawBoundArg = req.Parameters[argIdx].Value.IntVal
					return SQLResult{
						Columns:     []model.TypeLayout{int4Layout},
						ColumnNames: []string{"val"},
						Rows:        [][]model.Value{{model.Int64Val(6)}, {model.Int64Val(7)}},
					}, nil
				case bodyKey:
					if f.cursors != nil && f.cursors[curIdx] != nil {
						sawOpenInBody++
					}
					return SQLResult{Columns: []model.TypeLayout{int4Layout}, Rows: [][]model.Value{{model.Int64Val(1)}}}, nil
				default:
					return SQLResult{}, fmt.Errorf("unexpected SQL %q", ws7Deparse(t, req.Statement))
				}
			},
		}
		f = program.newTestFrame(exec)
		if _, err := f.runLoop(t.Context(), loop); err != nil {
			t.Fatalf("runLoop: %v", err)
		}
		if sawBoundArg != 5 {
			t.Fatalf("bound cursor argument n = %d, want 5", sawBoundArg)
		}
		if sawOpenInBody != 2 {
			t.Fatalf("cursor observed open in %d body iterations, want 2", sawOpenInBody)
		}
		if f.cursors != nil && f.cursors[curIdx] != nil {
			t.Fatal("cursor remained open after FOR loop completion")
		}
		foundIdx := loopTestDatumIndex(t, program, "found")
		if f.values[foundIdx].IntVal != 1 {
			t.Fatalf("FOUND = %+v, want true", f.values[foundIdx])
		}
	})

	t.Run("unparameterized_exit_and_already_open", func(t *testing.T) {
		parsed, err := zpgparse.Parse(`DO $$
			DECLARE
				cur CURSOR FOR SELECT 1 AS val;
			BEGIN
				FOR r IN cur LOOP
					EXIT;
				END LOOP;
			END
		$$`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		program, _, err := (Compiler{Limits: DefaultLimits()}).CompileInline(t.Context(), parsed.Stmts[0].Stmt.GetDoStmt(), ws7CatalogSnapshot{}, loopTestBindOptions())
		if err != nil {
			t.Fatalf("CompileInline: %v", err)
		}
		loop := program.statements[0].Body[0]
		curIdx := loopTestDatumIndex(t, program, "cur")
		if loop.LoopKind != "forc" || loop.Cursor != curIdx+1 {
			t.Fatalf("compiled forc loop = %+v, want Cursor=%d", loop, curIdx+1)
		}
		cursorKey := ws7DeparseQuery(t, program, program.datums[curIdx].CursorQuery)
		exec := &ws7Executor{
			onSQL: func(_ context.Context, req SQLRequest) (SQLResult, error) {
				if ws7Deparse(t, req.Statement) == cursorKey {
					return SQLResult{
						Columns:     []model.TypeLayout{int4Layout},
						ColumnNames: []string{"val"},
						Rows:        [][]model.Value{{model.Int64Val(1)}, {model.Int64Val(2)}},
					}, nil
				}
				return SQLResult{}, fmt.Errorf("unexpected SQL %q", ws7Deparse(t, req.Statement))
			},
		}
		f := program.newTestFrame(exec)
		if _, err := f.runLoop(t.Context(), loop); err != nil {
			t.Fatalf("runLoop with EXIT: %v", err)
		}
		if f.cursors != nil && f.cursors[curIdx] != nil {
			t.Fatal("cursor remained open after EXIT")
		}

		// Already-open cursor must raise 42P03 without disturbing the open cursor.
		existing := &routineCursor{name: "cur", columns: []model.TypeLayout{int4Layout}, rows: [][]model.Value{{model.Int64Val(9)}}}
		f.cursors = map[int]*routineCursor{curIdx: existing}
		_, err = f.runLoop(t.Context(), loop)
		loopTestAssertError(t, err, "42P03")
		if f.cursors[curIdx] != existing {
			t.Fatal("failed forc loop clobbered already-open cursor")
		}
	})
}

// WS7-13: setRecordLayout must clone Children/FieldNames rather than mutating
// backing arrays shared with Program.datums or peer/outer frames.
func TestSetRecordLayoutDoesNotMutateProgramDatums(t *testing.T) {
	int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	textLayout := model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1, Collation: 950}}

	origChildren := make([]model.TypeLayout, 1, 4)
	origChildren[0] = int4Layout
	origNames := make([]string, 1, 4)
	origNames[0] = "orig"

	program := &Program{
		datums: []datum{{
			Kind: datumRecord,
			Name: "r",
			Layout: model.TypeLayout{
				Type:       model.Type{ID: 2249, Storage: model.TypeComposite, Modifier: -1},
				Children:   origChildren,
				FieldNames: origNames,
			},
		}},
		limits: DefaultLimits(),
	}

	f1 := program.newTestFrame(nil)
	f2 := program.newTestFrame(nil)

	f1.setRecordLayout(0, []model.TypeLayout{textLayout}, []string{"changed"})

	if program.datums[0].Layout.Children[0].Type.ID != 23 || program.datums[0].Layout.FieldNames[0] != "orig" {
		t.Fatalf("Program.datums[0].Layout was mutated: %+v", program.datums[0].Layout)
	}
	if f2.layouts[0].Children[0].Type.ID != 23 || f2.layouts[0].FieldNames[0] != "orig" {
		t.Fatalf("peer frame layout was corrupted: %+v", f2.layouts[0])
	}
	if f1.layouts[0].Children[0].Type.ID != 25 || f1.layouts[0].FieldNames[0] != "changed" {
		t.Fatalf("target frame layout = %+v, want text/changed", f1.layouts[0])
	}
}

// WS7-14: LANGUAGE SQL parameter rewriting must reject out-of-range $N, let
// table/CTE/subquery columns shadow bare parameter names, support funcname.param
// when funcname is not an alias in scope, and handle INSERT VALUES / LIMIT scopes.
func TestSQLRewriteParametersPrecedenceAndBounds(t *testing.T) {
	snapshot := ws7TableSnapshot(t)
	int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}

	compileSQLFunc := func(t *testing.T, ddl string, params []model.RoutineParameter, result model.TypeLayout) (*Program, error) {
		t.Helper()
		parsed, err := zpgparse.Parse(ddl)
		if err != nil {
			t.Fatalf("Parse(%q): %v", ddl, err)
		}
		create := parsed.Stmts[0].Stmt.GetCreateFunctionStmt()
		if create == nil {
			t.Fatalf("not a CreateFunctionStmt: %q", ddl)
		}
		meta := model.RoutineMetadata{
			Language:   "sql",
			Parameters: params,
			Result:     result,
		}
		compiled, err := CompileRoutine(t.Context(), create, meta, snapshot, CompileOptions{
			Bind:        loopTestBindOptions(),
			Limits:      DefaultLimits(),
			CheckBodies: true,
		})
		if err != nil {
			return nil, err
		}
		return Decode(t.Context(), compiled.Body, DefaultLimits())
	}

	t.Run("rejects_out_of_range_positional_param", func(t *testing.T) {
		_, err := compileSQLFunc(
			t,
			`CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS $$ SELECT $2 $$`,
			[]model.RoutineParameter{{Name: "a", Mode: "in", Layout: int4Layout}},
			int4Layout,
		)
		loopTestAssertError(t, err, "42P02")
	})

	t.Run("rejects_out_of_range_when_out_precedes_in", func(t *testing.T) {
		_, err := compileSQLFunc(
			t,
			`CREATE FUNCTION f(OUT a int, IN b int) LANGUAGE sql AS $$ SELECT $2 $$`,
			[]model.RoutineParameter{
				{Name: "a", Mode: "out", Layout: int4Layout},
				{Name: "b", Mode: "in", Layout: int4Layout},
			},
			int4Layout,
		)
		loopTestAssertError(t, err, "42P02")
	})

	t.Run("table_columns_shadow_params_and_funcname_qualifies_param", func(t *testing.T) {
		program, err := compileSQLFunc(
			t,
			`CREATE FUNCTION f(id int, x int) RETURNS int LANGUAGE sql AS $$ SELECT id + x + f.id FROM t WHERE id = f.id LIMIT id $$`,
			[]model.RoutineParameter{
				{Name: "id", Mode: "in", Layout: int4Layout},
				{Name: "x", Mode: "in", Layout: int4Layout},
			},
			int4Layout,
		)
		if err != nil {
			t.Fatalf("compileSQLFunc: %v", err)
		}
		raw, err := program.rawStatement(1)
		if err != nil {
			t.Fatalf("rawStatement: %v", err)
		}
		sel := raw.Stmt.GetSelectStmt()
		if sel == nil {
			t.Fatalf("expected SelectStmt, got %+v", raw.Stmt)
		}
		// LIMIT id must rewrite to $1 even though table t has column id.
		if lim := sel.LimitCount.GetParamRef(); lim == nil || lim.Number != 1 {
			t.Fatalf("LIMIT clause = %+v, want ParamRef $1", sel.LimitCount)
		}
		// WHERE id = f.id must keep LHS column id and rewrite RHS f.id to $1.
		where := sel.WhereClause.GetAExpr()
		if where == nil {
			t.Fatalf("WHERE clause = %+v, want A_Expr", sel.WhereClause)
		}
		if lhs := where.Lexpr.GetColumnRef(); lhs == nil || len(lhs.Fields) != 1 || lhs.Fields[0].GetString_().GetSval() != "id" {
			t.Fatalf("WHERE LHS = %+v, want ColumnRef id", where.Lexpr)
		}
		if rhs := where.Rexpr.GetParamRef(); rhs == nil || rhs.Number != 1 {
			t.Fatalf("WHERE RHS = %+v, want ParamRef $1", where.Rexpr)
		}
	})

	t.Run("relation_alias_shadows_same_named_function", func(t *testing.T) {
		program, err := compileSQLFunc(
			t,
			`CREATE FUNCTION t(id int) RETURNS int LANGUAGE sql AS $$ SELECT t.id FROM t $$`,
			[]model.RoutineParameter{{Name: "id", Mode: "in", Layout: int4Layout}},
			int4Layout,
		)
		if err != nil {
			t.Fatalf("compileSQLFunc: %v", err)
		}
		raw, err := program.rawStatement(1)
		if err != nil {
			t.Fatalf("rawStatement: %v", err)
		}
		rt := raw.Stmt.GetSelectStmt().TargetList[0].GetResTarget()
		col := rt.Val.GetColumnRef()
		if col == nil || len(col.Fields) != 2 || col.Fields[0].GetString_().GetSval() != "t" || col.Fields[1].GetString_().GetSval() != "id" {
			t.Fatalf("SELECT t.id target = %+v, want ColumnRef t.id", rt.Val)
		}
	})

	t.Run("cte_shadows_param_and_insert_values_uses_param", func(t *testing.T) {
		program, err := compileSQLFunc(
			t,
			`CREATE FUNCTION f(id int) RETURNS int LANGUAGE sql AS $$ WITH c(id) AS (SELECT f.id) SELECT id FROM c $$`,
			[]model.RoutineParameter{{Name: "id", Mode: "in", Layout: int4Layout}},
			int4Layout,
		)
		if err != nil {
			t.Fatalf("compileSQLFunc (CTE): %v", err)
		}
		raw, err := program.rawStatement(1)
		if err != nil {
			t.Fatalf("rawStatement: %v", err)
		}
		sel := raw.Stmt.GetSelectStmt()
		if col := sel.TargetList[0].GetResTarget().Val.GetColumnRef(); col == nil || col.Fields[0].GetString_().GetSval() != "id" {
			t.Fatalf("outer SELECT id from CTE = %+v, want ColumnRef id", sel.TargetList[0].GetResTarget().Val)
		}

		insProg, err := compileSQLFunc(
			t,
			`CREATE FUNCTION f(id int) RETURNS int LANGUAGE sql AS $$ INSERT INTO t (id) VALUES (id) RETURNING id $$`,
			[]model.RoutineParameter{{Name: "id", Mode: "in", Layout: int4Layout}},
			int4Layout,
		)
		if err != nil {
			t.Fatalf("compileSQLFunc (INSERT): %v", err)
		}
		insRaw, err := insProg.rawStatement(1)
		if err != nil {
			t.Fatalf("rawStatement: %v", err)
		}
		ins := insRaw.Stmt.GetInsertStmt()
		valExpr := ins.SelectStmt.GetSelectStmt().ValuesLists[0].GetList().Items[0]
		if param := valExpr.GetParamRef(); param == nil || param.Number != 1 {
			t.Fatalf("INSERT VALUES (id) = %+v, want ParamRef $1", valExpr)
		}
		retExpr := ins.ReturningClause.Exprs[0].GetResTarget().Val
		if col := retExpr.GetColumnRef(); col == nil || col.Fields[0].GetString_().GetSval() != "id" {
			t.Fatalf("INSERT RETURNING id = %+v, want ColumnRef id", retExpr)
		}
	})

	compileSQLUnchecked := func(t *testing.T, ddl string, params []model.RoutineParameter, result model.TypeLayout) (*Program, error) {
		t.Helper()
		parsed, err := zpgparse.Parse(ddl)
		if err != nil {
			t.Fatalf("Parse(%q): %v", ddl, err)
		}
		create := parsed.Stmts[0].Stmt.GetCreateFunctionStmt()
		meta := model.RoutineMetadata{Language: "sql", Parameters: params, Result: result}
		compiled, err := CompileRoutine(t.Context(), create, meta, snapshot, CompileOptions{
			Bind:        loopTestBindOptions(),
			Limits:      DefaultLimits(),
			CheckBodies: false,
		})
		if err != nil {
			return nil, err
		}
		return Decode(t.Context(), compiled.Body, DefaultLimits())
	}

	t.Run("update_from_does_not_leak_target_columns", func(t *testing.T) {
		prog, err := compileSQLUnchecked(
			t,
			`CREATE FUNCTION f(id int) RETURNS void LANGUAGE sql AS $$ UPDATE t SET name = 'x' FROM generate_series(1, id) AS g WHERE t.id = g $$`,
			[]model.RoutineParameter{{Name: "id", Mode: "in", Layout: int4Layout}},
			int4Layout,
		)
		if err != nil {
			t.Fatalf("compileSQLUnchecked: %v", err)
		}
		raw, err := prog.rawStatement(1)
		if err != nil {
			t.Fatalf("rawStatement: %v", err)
		}
		upd := raw.Stmt.GetUpdateStmt()
		rf := upd.FromClause[0].GetRangeFunction()
		fn := rf.Functions[0].GetList().Items[0].GetFuncCall()
		if p := fn.Args[1].GetParamRef(); p == nil || p.Number != 1 {
			t.Fatalf("UPDATE FROM generate_series(1, id) arg 2 = %+v, want ParamRef $1", fn.Args[1])
		}
	})

	t.Run("catalog_relation_whole_row_correlated_cte_and_srf_columns", func(t *testing.T) {
		// pg_class column relname must shadow param relname.
		catProg, err := compileSQLUnchecked(
			t,
			`CREATE FUNCTION f(relname text) RETURNS int LANGUAGE sql AS $$ SELECT 1 FROM pg_class WHERE relname = f.relname $$`,
			[]model.RoutineParameter{{Name: "relname", Mode: "in", Layout: model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1}}}},
			int4Layout,
		)
		if err != nil {
			t.Fatalf("pg_class compile: %v", err)
		}
		catRaw, _ := catProg.rawStatement(1)
		catWhere := catRaw.Stmt.GetSelectStmt().WhereClause.GetAExpr()
		if lhs := catWhere.Lexpr.GetColumnRef(); lhs == nil || lhs.Fields[0].GetString_().GetSval() != "relname" {
			t.Fatalf("pg_class WHERE relname = %+v, want ColumnRef relname", catWhere.Lexpr)
		}
		if rhs := catWhere.Rexpr.GetParamRef(); rhs == nil || rhs.Number != 1 {
			t.Fatalf("pg_class WHERE f.relname = %+v, want ParamRef $1", catWhere.Rexpr)
		}

		// Whole-row table reference (t).name must not rewrite alias t to param $1.
		wrProg, err := compileSQLUnchecked(
			t,
			`CREATE FUNCTION f(t int) RETURNS text LANGUAGE sql AS $$ SELECT (t).name FROM t $$`,
			[]model.RoutineParameter{{Name: "t", Mode: "in", Layout: int4Layout}},
			model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1}},
		)
		if err != nil {
			t.Fatalf("whole-row compile: %v", err)
		}
		wrRaw, _ := wrProg.rawStatement(1)
		ind := wrRaw.Stmt.GetSelectStmt().TargetList[0].GetResTarget().Val.GetAIndirection()
		if ind == nil || ind.Arg.GetColumnRef() == nil || ind.Arg.GetColumnRef().Fields[0].GetString_().GetSval() != "t" {
			t.Fatalf("(t).name arg = %+v, want ColumnRef t", ind)
		}

		// Built-in multi-column SRF jsonb_each_text exposes key/value columns.
		srfProg, err := compileSQLUnchecked(
			t,
			`CREATE FUNCTION f(key text) RETURNS text LANGUAGE sql AS $$ SELECT value FROM jsonb_each_text('{}'::jsonb) WHERE key = f.key $$`,
			[]model.RoutineParameter{{Name: "key", Mode: "in", Layout: model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1}}}},
			model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1}},
		)
		if err != nil {
			t.Fatalf("jsonb_each_text compile: %v", err)
		}
		srfRaw, _ := srfProg.rawStatement(1)
		srfWhere := srfRaw.Stmt.GetSelectStmt().WhereClause.GetAExpr()
		if lhs := srfWhere.Lexpr.GetColumnRef(); lhs == nil || lhs.Fields[0].GetString_().GetSval() != "key" {
			t.Fatalf("jsonb_each_text WHERE key = %+v, want ColumnRef key", srfWhere.Lexpr)
		}
		if rhs := srfWhere.Rexpr.GetParamRef(); rhs == nil || rhs.Number != 1 {
			t.Fatalf("jsonb_each_text WHERE f.key = %+v, want ParamRef $1", srfWhere.Rexpr)
		}

		// Correlated subquery CTE inherits outer table columns.
		cteProg, err := compileSQLUnchecked(
			t,
			`CREATE FUNCTION f(id int) RETURNS int LANGUAGE sql AS $$ SELECT (WITH c AS (SELECT id AS cid) SELECT cid FROM c) FROM t $$`,
			[]model.RoutineParameter{{Name: "id", Mode: "in", Layout: int4Layout}},
			int4Layout,
		)
		if err != nil {
			t.Fatalf("correlated CTE compile: %v", err)
		}
		cteRaw, _ := cteProg.rawStatement(1)
		subSel := cteRaw.Stmt.GetSelectStmt().TargetList[0].GetResTarget().Val.GetSubLink().Subselect.GetSelectStmt()
		cteTarget := subSel.WithClause.Ctes[0].GetCommonTableExpr().Ctequery.GetSelectStmt().TargetList[0].GetResTarget().Val
		if col := cteTarget.GetColumnRef(); col == nil || col.Fields[0].GetString_().GetSval() != "id" {
			t.Fatalf("correlated CTE SELECT id = %+v, want ColumnRef id", cteTarget)
		}

		// INSERT column indirection rewrites parameter references.
		insIndProg, err := compileSQLUnchecked(
			t,
			`CREATE FUNCTION f(idx int) RETURNS void LANGUAGE sql AS $$ INSERT INTO t (arr[idx]) VALUES (1) $$`,
			[]model.RoutineParameter{{Name: "idx", Mode: "in", Layout: int4Layout}},
			int4Layout,
		)
		if err != nil {
			t.Fatalf("INSERT indirection compile: %v", err)
		}
		insIndRaw, _ := insIndProg.rawStatement(1)
		indElem := insIndRaw.Stmt.GetInsertStmt().Cols[0].GetResTarget().Indirection[0].GetAIndices()
		if indElem == nil || indElem.Uidx.GetParamRef() == nil || indElem.Uidx.GetParamRef().Number != 1 {
			t.Fatalf("INSERT (arr[idx]) subscript = %+v, want ParamRef $1", indElem)
		}
	})
}

// WS7-14: runBlock with EXCEPTION handlers must consume labeled EXIT matching
// the block label on both the normal body exit path and the exception handler path.
func TestRunBlockConsumesLabeledExitWithExceptions(t *testing.T) {
	voidLayout := model.TypeLayout{Type: model.Type{ID: 2278, Storage: model.TypeAny, Modifier: -1}}
	program := &Program{result: voidLayout, limits: DefaultLimits()}
	exec := &ws7Executor{}

	// Path 1: EXIT blk inside the protected body.
	f := program.newTestFrame(exec)
	blkBodyExit := statement{
		Kind:  stmtBlock,
		Label: "blk",
		Body:  []statement{{Kind: stmtExit, Label: "blk"}},
		Exceptions: []exceptionHandler{{
			Conditions: []string{"others"},
			Body:       nil,
		}},
	}
	sig, err := f.runBlock(t.Context(), blkBodyExit)
	if err != nil || sig.kind != controlNone {
		t.Fatalf("body labeled EXIT = (%+v, %v), want (controlNone, nil)", sig, err)
	}

	// Path 2: EXIT blk inside the exception handler.
	blkHandlerExit := statement{
		Kind:  stmtBlock,
		Label: "blk",
		Body:  []statement{{Kind: stmtRaise, Level: 21, Message: "boom"}},
		Exceptions: []exceptionHandler{{
			Conditions: []string{"others"},
			Body:       []statement{{Kind: stmtExit, Label: "blk"}},
		}},
	}
	sig, err = f.runBlock(t.Context(), blkHandlerExit)
	if err != nil || sig.kind != controlNone {
		t.Fatalf("handler labeled EXIT = (%+v, %v), want (controlNone, nil)", sig, err)
	}

	// Path 3: EXIT outer inside the exception handler still propagates upward.
	blkOuterExit := statement{
		Kind:  stmtBlock,
		Label: "blk",
		Body:  []statement{{Kind: stmtRaise, Level: 21, Message: "boom"}},
		Exceptions: []exceptionHandler{{
			Conditions: []string{"others"},
			Body:       []statement{{Kind: stmtExit, Label: "outer"}},
		}},
	}
	sig, err = f.runBlock(t.Context(), blkOuterExit)
	if err != nil || sig.kind != controlExit || sig.label != "outer" {
		t.Fatalf("handler outer EXIT = (%+v, %v), want (controlExit outer, nil)", sig, err)
	}
}

// WS7-14: stmtTransaction must call TransactionControl before clearCursors, and
// clearCursors must not zero *routineCursor structs referenced by outer savepoints.
func TestStmtTransactionPreservesCursorsOnFailure(t *testing.T) {
	int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	refcursorLayout := model.TypeLayout{Type: model.Type{ID: 1790, Storage: model.TypeString, Modifier: -1, Collation: 950}}
	program := &Program{
		datums: []datum{
			{Kind: datumScalar, Name: "c", Layout: refcursorLayout},
			{Kind: datumScalar, Name: "v", Layout: int4Layout},
		},
		limits: DefaultLimits(),
	}
	exec := &ws7Executor{
		onTxControl: func(context.Context, TransactionCommand) error {
			return sqlError("2D000", "invalid transaction termination", nil)
		},
	}
	f := program.newTestFrame(exec)
	cursor := &routineCursor{
		columns: []model.TypeLayout{int4Layout},
		names:   []string{"x"},
		rows:    [][]model.Value{{model.Int64Val(42)}},
		name:    "c",
	}
	f.cursors = map[int]*routineCursor{0: cursor}

	blk := statement{
		Kind: stmtBlock,
		Body: []statement{{Kind: stmtTransaction}},
		Exceptions: []exceptionHandler{{
			Conditions: []string{"invalid_transaction_termination"},
			Body:       []statement{{Kind: stmtFetch, Cursor: 1, Target: 2, Count: 1}},
		}},
	}
	if _, err := f.runBlock(t.Context(), blk); err != nil {
		t.Fatalf("runBlock: %v", err)
	}
	if f.values[1].IsNull || f.values[1].IntVal != 42 {
		t.Fatalf("fetched value after caught failed COMMIT = %+v, want 42", f.values[1])
	}

	// Directly verify clearCursors detaches without zeroing outer savepoint structs.
	saved := f.saveCursors()
	f.clearCursors()
	if f.cursors != nil {
		t.Fatal("clearCursors did not detach f.cursors")
	}
	f.restoreCursors(saved)
	if len(f.cursors[0].rows) != 1 || f.cursors[0].rows[0][0].IntVal != 42 || len(f.cursors[0].columns) != 1 {
		t.Fatalf("cursor state was zeroed across clearCursors/restoreCursors: %+v", f.cursors[0])
	}
}

// WS7-15: Composite/record assign must avoid double-wrapping single composite or
// NULL values, materialize NULL declared composites on field assignment, and
// reject field mutations on CONSTANT composite variables.
func TestAssignCompositeRowAndFields(t *testing.T) {
	int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	textLayout := model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1, Collation: 950}}
	pairLayout := model.TypeLayout{
		Type:       model.Type{ID: 50001, Storage: model.TypeComposite, Modifier: -1},
		Children:   []model.TypeLayout{int4Layout, textLayout},
		FieldNames: []string{"x", "y"},
	}

	program := &Program{
		datums: []datum{
			{Kind: datumScalar, Name: "p", Layout: pairLayout, FieldNames: []string{"x", "y"}},
			{Kind: datumRow, Name: "row_p", Layout: pairLayout, Fields: []int{0}},
			{Kind: datumField, Name: "x", Parent: 1, Field: "x"},
			{Kind: datumScalar, Name: "cp", Layout: pairLayout, FieldNames: []string{"x", "y"}, Constant: true},
			{Kind: datumField, Name: "x", Parent: 4, Field: "x"},
		},
		limits: DefaultLimits(),
	}

	f := program.newTestFrame(nil)

	// 1. Single composite column INTO composite variable must not double-wrap.
	comp := model.Value{Type: model.TypeComposite, ArrayVal: []model.Value{model.Int64Val(1), model.StringVal("ok")}}
	if err := f.assign(1, model.Value{}, []model.Value{comp}); err != nil {
		t.Fatalf("assign single composite row: %v", err)
	}
	if f.values[0].IsNull || f.values[0].Type != model.TypeComposite || len(f.values[0].ArrayVal) != 2 || f.values[0].ArrayVal[0].IntVal != 1 || f.values[0].ArrayVal[1].StrVal != "ok" {
		t.Fatalf("composite variable after single-composite INTO = %+v, want (1, ok)", f.values[0])
	}

	// 2. Single NULL::pair INTO composite variable must stay NULL (not [NULL]).
	if err := f.assign(1, model.Value{}, []model.Value{model.NullVal(model.TypeComposite)}); err != nil {
		t.Fatalf("assign NULL composite row: %v", err)
	}
	if !f.values[0].IsNull || f.values[0].Type != model.TypeComposite {
		t.Fatalf("composite variable after NULL INTO = %+v, want NULL composite", f.values[0])
	}

	// 3a. Field assignment on an assigned-NULL declared composite materializes a
	// NULL-filled row (step 2 assigned NULL::pair so f.assigned[0] is true).
	if err := f.assign(2, model.Int64Val(7), nil); err != nil {
		t.Fatalf("assign field on assigned-NULL composite: %v", err)
	}
	if !f.assigned[0] || f.values[0].IsNull || len(f.values[0].ArrayVal) != 2 {
		t.Fatalf("materialized composite = %+v assigned=%v", f.values[0], f.assigned[0])
	}
	if f.values[0].ArrayVal[0].IntVal != 7 || !f.values[0].ArrayVal[1].IsNull || f.values[0].ArrayVal[1].Type != model.TypeString {
		t.Fatalf("materialized composite fields = %+v, want (7, NULL::text)", f.values[0].ArrayVal)
	}

	// 3b. Field assignment on an unassigned %ROWTYPE/composite variable fails
	// with 55000 "record ... is not assigned yet".
	f.values[0] = model.NullVal(model.TypeComposite)
	f.assigned[0] = false
	errUnassigned := f.assign(2, model.Int64Val(7), nil)
	loopTestAssertError(t, errUnassigned, "55000")
	if !strings.Contains(errUnassigned.Error(), "not assigned") {
		t.Fatalf("unassigned composite field error = %v, want 'not assigned'", errUnassigned)
	}

	// 4. Field assignment on CONSTANT composite variable must fail with 22005.
	f.values[3] = model.Value{Type: model.TypeComposite, ArrayVal: []model.Value{model.Int64Val(1), model.StringVal("fixed")}}
	f.assigned[3] = true
	err := f.assign(4, model.Int64Val(9), nil)
	loopTestAssertError(t, err, "22005")
	if f.values[3].ArrayVal[0].IntVal != 1 {
		t.Fatalf("CONSTANT composite mutated to %+v", f.values[3])
	}
}

// TestAssignOneColNestedCompositeAndTypedNullRowtype verifies disambiguation
// when assigning a 1-column row into a 1-field %ROWTYPE/composite target:
//   - Outer composite value / NULL assigns directly without double-wrapping.
//   - Nested inner composite value / NULL wraps as the single field of outer_t.
//   - Typed or untyped non-composite NULL into a 1-col %ROWTYPE produces a
//     1-field composite `(NULL)` rather than a top-level NULL row, while an
//     empty (0-row) result still produces a top-level NULL row.
//   - Covers executeStatement, runQueryLoop, fetchCursor, and direct assign.
func TestAssignOneColNestedCompositeAndTypedNullRowtype(t *testing.T) {
	int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	textLayout := model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1, Collation: 950}}
	unknownLayout := model.TypeLayout{Type: model.Type{ID: 705, Storage: model.TypeString, Modifier: -1}}
	refcursorLayout := model.TypeLayout{Type: model.Type{ID: 1790, Storage: model.TypeString, Modifier: -1, Collation: 950}}

	innerLayout := model.TypeLayout{
		Type:       model.Type{ID: 50010, Storage: model.TypeComposite, Modifier: -1},
		Children:   []model.TypeLayout{int4Layout},
		FieldNames: []string{"a"},
	}
	outerLayout := model.TypeLayout{
		Type:       model.Type{ID: 50020, Storage: model.TypeComposite, Modifier: -1},
		Children:   []model.TypeLayout{innerLayout},
		FieldNames: []string{"x"},
	}
	inner2Layout := model.TypeLayout{
		Type:       model.Type{ID: 50011, Storage: model.TypeComposite, Modifier: -1},
		Children:   []model.TypeLayout{int4Layout, textLayout},
		FieldNames: []string{"a", "b"},
	}
	outer2Layout := model.TypeLayout{
		Type:       model.Type{ID: 50021, Storage: model.TypeComposite, Modifier: -1},
		Children:   []model.TypeLayout{inner2Layout},
		FieldNames: []string{"x"},
	}
	oneIntLayout := model.TypeLayout{
		Type:       model.Type{ID: 50030, Storage: model.TypeComposite, Modifier: -1},
		Children:   []model.TypeLayout{int4Layout},
		FieldNames: []string{"a"},
	}
	anonInnerLayout := model.TypeLayout{
		Type:     model.Type{ID: 2249, Storage: model.TypeComposite, Modifier: -1},
		Children: []model.TypeLayout{int4Layout},
	}
	anonOuterLayout := model.TypeLayout{
		Type:     model.Type{ID: 2249, Storage: model.TypeComposite, Modifier: -1},
		Children: []model.TypeLayout{innerLayout},
	}

	parsedSel, err := zpgparse.Parse("SELECT 1")
	if err != nil || len(parsedSel.Stmts) != 1 {
		t.Fatalf("Parse SELECT 1: %v", err)
	}

	var nextResult SQLResult
	exec := &ws7Executor{
		onSQL: func(context.Context, SQLRequest) (SQLResult, error) {
			return nextResult, nil
		},
	}

	program := &Program{
		datums: []datum{
			{Kind: datumScalar, Name: "outer_var", Layout: outerLayout, FieldNames: []string{"x"}},   // 0
			{Kind: datumRow, Name: "row_outer", Layout: outerLayout, Fields: []int{0}},               // 1
			{Kind: datumScalar, Name: "outer2_var", Layout: outer2Layout, FieldNames: []string{"x"}}, // 2
			{Kind: datumRow, Name: "row_outer2", Layout: outer2Layout, Fields: []int{2}},             // 3
			{Kind: datumScalar, Name: "one_int", Layout: oneIntLayout, FieldNames: []string{"a"}},    // 4
			{Kind: datumRow, Name: "row_one_int", Layout: oneIntLayout, Fields: []int{4}},            // 5
			{Kind: datumScalar, Name: "cur", Layout: refcursorLayout},                                // 6
		},
		queries: []queryPlan{{node: parsedSel.Stmts[0].Stmt}},
		limits:  DefaultLimits(),
	}
	f := program.newTestFrame(exec)

	innerVal := model.Value{Type: model.TypeComposite, ArrayVal: []model.Value{model.Int64Val(7)}}
	outerVal := model.Value{Type: model.TypeComposite, ArrayVal: []model.Value{innerVal.Clone()}}

	// 1a. Outer composite assigned directly via executeStatement (no double-wrap).
	nextResult = SQLResult{Columns: []model.TypeLayout{outerLayout}, ColumnNames: []string{"o"}, Rows: [][]model.Value{{outerVal}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 2}); err != nil {
		t.Fatalf("executeStatement outer into outer_var: %v", err)
	}
	if f.values[0].IsNull || len(f.values[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].Type != model.TypeComposite ||
		len(f.values[0].ArrayVal[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].ArrayVal[0].IntVal != 7 {
		t.Fatalf("outer into outer_var = %+v, want ((7))", f.values[0])
	}

	// 1b. Nested inner_t wrapped as single field of outer_var via executeStatement.
	nextResult = SQLResult{Columns: []model.TypeLayout{innerLayout}, ColumnNames: []string{"x"}, Rows: [][]model.Value{{innerVal}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 2}); err != nil {
		t.Fatalf("executeStatement inner into outer_var: %v", err)
	}
	if f.values[0].IsNull || len(f.values[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].Type != model.TypeComposite ||
		len(f.values[0].ArrayVal[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].ArrayVal[0].IntVal != 7 {
		t.Fatalf("inner into outer_var = %+v, want wrapped ((7))", f.values[0])
	}

	// 1c. NULL::outer_t produces top-level NULL composite.
	nextResult = SQLResult{Columns: []model.TypeLayout{outerLayout}, ColumnNames: []string{"o"}, Rows: [][]model.Value{{model.NullVal(model.TypeComposite)}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 2}); err != nil {
		t.Fatalf("executeStatement NULL::outer_t into outer_var: %v", err)
	}
	if !f.values[0].IsNull || f.values[0].Type != model.TypeComposite {
		t.Fatalf("NULL::outer_t into outer_var = %+v, want top-level NULL composite", f.values[0])
	}

	// 1d. NULL::inner_t wraps into 1-field composite (NULL::inner_t).
	nextResult = SQLResult{Columns: []model.TypeLayout{innerLayout}, ColumnNames: []string{"x"}, Rows: [][]model.Value{{model.NullVal(model.TypeComposite)}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 2}); err != nil {
		t.Fatalf("executeStatement NULL::inner_t into outer_var: %v", err)
	}
	if f.values[0].IsNull || len(f.values[0].ArrayVal) != 1 || !f.values[0].ArrayVal[0].IsNull || f.values[0].ArrayVal[0].Type != model.TypeComposite {
		t.Fatalf("NULL::inner_t into outer_var = %+v, want (NULL::inner_t)", f.values[0])
	}

	// 1e. Anonymous ROW(7) wraps into outer_var, while anonymous ROW(ROW(7)::inner_t) assigns directly.
	if err := f.assignWithColumns(1, model.Value{}, []model.Value{innerVal}, []model.TypeLayout{anonInnerLayout}); err != nil {
		t.Fatalf("assignWithColumns anon inner: %v", err)
	}
	if f.values[0].IsNull || len(f.values[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].Type != model.TypeComposite ||
		len(f.values[0].ArrayVal[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].ArrayVal[0].IntVal != 7 {
		t.Fatalf("anon ROW(7) into outer_var = %+v, want ((7))", f.values[0])
	}
	if err := f.assignWithColumns(1, model.Value{}, []model.Value{outerVal}, []model.TypeLayout{anonOuterLayout}); err != nil {
		t.Fatalf("assignWithColumns anon outer: %v", err)
	}
	if f.values[0].IsNull || len(f.values[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].Type != model.TypeComposite ||
		len(f.values[0].ArrayVal[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].ArrayVal[0].IntVal != 7 {
		t.Fatalf("anon ROW(ROW(7)::inner_t) into outer_var = %+v, want ((7))", f.values[0])
	}

	// 1f. Direct assign without column layouts still disambiguates via value structure.
	if err := f.assign(1, model.Value{}, []model.Value{innerVal}); err != nil {
		t.Fatalf("direct assign inner into outer_var: %v", err)
	}
	if f.values[0].IsNull || len(f.values[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].Type != model.TypeComposite ||
		len(f.values[0].ArrayVal[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].ArrayVal[0].IntVal != 7 {
		t.Fatalf("direct assign inner into outer_var = %+v, want ((7))", f.values[0])
	}
	if err := f.assign(1, model.Value{}, []model.Value{outerVal}); err != nil {
		t.Fatalf("direct assign outer into outer_var: %v", err)
	}
	if f.values[0].IsNull || len(f.values[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].Type != model.TypeComposite ||
		len(f.values[0].ArrayVal[0].ArrayVal) != 1 || f.values[0].ArrayVal[0].ArrayVal[0].IntVal != 7 {
		t.Fatalf("direct assign outer into outer_var = %+v, want ((7))", f.values[0])
	}

	// 1g. Multi-field nested composite inner2_t(a int, b text) wrapped into 1-col outer2_t(x inner2_t)
	// via FOR-over-query (runQueryLoop) and FETCH (fetchCursor).
	inner2Val := model.Value{Type: model.TypeComposite, ArrayVal: []model.Value{model.Int64Val(1), model.StringVal("ok")}}
	loopRes := SQLResult{Columns: []model.TypeLayout{inner2Layout}, ColumnNames: []string{"x"}, Rows: [][]model.Value{{inner2Val}}}
	if _, err := f.runQueryLoop(t.Context(), statement{Target: 4}, loopRes, func() (bool, signal, error) {
		return true, signal{}, nil
	}); err != nil {
		t.Fatalf("runQueryLoop inner2 into outer2_var: %v", err)
	}
	if f.values[2].IsNull || len(f.values[2].ArrayVal) != 1 || f.values[2].ArrayVal[0].Type != model.TypeComposite ||
		len(f.values[2].ArrayVal[0].ArrayVal) != 2 || f.values[2].ArrayVal[0].ArrayVal[1].StrVal != "ok" {
		t.Fatalf("runQueryLoop inner2 into outer2_var = %+v, want ((1, ok))", f.values[2])
	}

	f.cursors = map[int]*routineCursor{
		6: {
			columns: []model.TypeLayout{inner2Layout},
			names:   []string{"x"},
			rows:    [][]model.Value{{inner2Val}},
			name:    "cur",
		},
	}
	f.values[2] = model.NullVal(model.TypeComposite)
	if err := f.fetchCursor(t.Context(), statement{Cursor: 7, Target: 4, Count: 1}); err != nil {
		t.Fatalf("fetchCursor inner2 into outer2_var: %v", err)
	}
	if f.values[2].IsNull || len(f.values[2].ArrayVal) != 1 || f.values[2].ArrayVal[0].Type != model.TypeComposite ||
		len(f.values[2].ArrayVal[0].ArrayVal) != 2 || f.values[2].ArrayVal[0].ArrayVal[0].IntVal != 1 {
		t.Fatalf("fetchCursor inner2 into outer2_var = %+v, want ((1, ok))", f.values[2])
	}

	// 2a. Typed scalar NULL::int into 1-col %ROWTYPE one_int(a int) produces 1-field composite (NULL::int).
	nextResult = SQLResult{Columns: []model.TypeLayout{int4Layout}, ColumnNames: []string{"a"}, Rows: [][]model.Value{{model.NullVal(model.TypeInt64)}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 6}); err != nil {
		t.Fatalf("executeStatement NULL::int into one_int: %v", err)
	}
	if f.values[4].IsNull || f.values[4].Type != model.TypeComposite || len(f.values[4].ArrayVal) != 1 ||
		!f.values[4].ArrayVal[0].IsNull || f.values[4].ArrayVal[0].Type != model.TypeInt64 {
		t.Fatalf("NULL::int into one_int = %+v, want (NULL::int4)", f.values[4])
	}

	// 2b. Untyped NULL (OID 705) into 1-col %ROWTYPE one_int(a int) produces (NULL::int) with normalized storage tag.
	nextResult = SQLResult{Columns: []model.TypeLayout{unknownLayout}, ColumnNames: []string{"a"}, Rows: [][]model.Value{{model.NullVal(model.TypeString)}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 6}); err != nil {
		t.Fatalf("executeStatement untyped NULL into one_int: %v", err)
	}
	if f.values[4].IsNull || f.values[4].Type != model.TypeComposite || len(f.values[4].ArrayVal) != 1 ||
		!f.values[4].ArrayVal[0].IsNull || f.values[4].ArrayVal[0].Type != model.TypeInt64 {
		t.Fatalf("untyped NULL into one_int = %+v, want (NULL::int4)", f.values[4])
	}

	// 2c. Composite NULL::one_int into one_int stays top-level NULL.
	nextResult = SQLResult{Columns: []model.TypeLayout{oneIntLayout}, ColumnNames: []string{"r"}, Rows: [][]model.Value{{model.NullVal(model.TypeComposite)}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 6}); err != nil {
		t.Fatalf("executeStatement NULL::one_int into one_int: %v", err)
	}
	if !f.values[4].IsNull || f.values[4].Type != model.TypeComposite {
		t.Fatalf("NULL::one_int into one_int = %+v, want top-level NULL composite", f.values[4])
	}

	// 2d. Non-null composite ROW(42)::one_int assigns directly without double-wrapping,
	// while scalar 42 wraps as (42), and 0-row query produces top-level NULL.
	oneIntVal := model.Value{Type: model.TypeComposite, ArrayVal: []model.Value{model.Int64Val(42)}}
	nextResult = SQLResult{Columns: []model.TypeLayout{oneIntLayout}, ColumnNames: []string{"r"}, Rows: [][]model.Value{{oneIntVal}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 6}); err != nil {
		t.Fatalf("executeStatement ROW(42)::one_int into one_int: %v", err)
	}
	if f.values[4].IsNull || len(f.values[4].ArrayVal) != 1 || f.values[4].ArrayVal[0].Type != model.TypeInt64 || f.values[4].ArrayVal[0].IntVal != 42 {
		t.Fatalf("ROW(42)::one_int into one_int = %+v, want (42)", f.values[4])
	}

	nextResult = SQLResult{Columns: []model.TypeLayout{int4Layout}, ColumnNames: []string{"a"}, Rows: [][]model.Value{{model.Int64Val(99)}}}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 6}); err != nil {
		t.Fatalf("executeStatement 99 into one_int: %v", err)
	}
	if f.values[4].IsNull || len(f.values[4].ArrayVal) != 1 || f.values[4].ArrayVal[0].IntVal != 99 {
		t.Fatalf("99 into one_int = %+v, want (99)", f.values[4])
	}

	nextResult = SQLResult{Columns: []model.TypeLayout{int4Layout}, ColumnNames: []string{"a"}, Rows: nil}
	if _, err := f.executeStatement(t.Context(), statement{Kind: stmtExecute, Query: 1, Target: 6}); err != nil {
		t.Fatalf("executeStatement 0 rows into one_int: %v", err)
	}
	if !f.values[4].IsNull || f.values[4].Type != model.TypeComposite {
		t.Fatalf("0 rows into one_int = %+v, want top-level NULL composite", f.values[4])
	}
}

// WS7-26: Program.validate and validateStatements must enforce MaxDatums,
// MaxDepth, MaxStatements, stmtRaise option/param lengths, and stmtLoop invariants.
func TestProgramValidateEnforcesLimitsAndStatementInvariants(t *testing.T) {
	voidLayout := model.TypeLayout{Type: model.Type{ID: 2278, Storage: model.TypeAny, Modifier: -1}}
	int4Layout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}

	encodeAndDecode := func(t *testing.T, enc programEncoding, limits Limits) error {
		t.Helper()
		enc.Format = programFormat
		if enc.Language == "" {
			enc.Language = "plpgsql"
		}
		if enc.Result.Type.ID == 0 {
			enc.Result = voidLayout
		}
		def, err := encodeProgram(t.Context(), enc, limits)
		if err != nil {
			return err
		}
		_, err = Decode(t.Context(), def, limits)
		return err
	}

	t.Run("max_datums", func(t *testing.T) {
		limits := DefaultLimits()
		limits.MaxDatums = 1
		err := encodeAndDecode(t, programEncoding{
			Datums: []datum{
				{Kind: datumScalar, Name: "a", Layout: int4Layout},
				{Kind: datumScalar, Name: "b", Layout: int4Layout},
			},
			Statements: []statement{{Kind: stmtBlock}},
		}, limits)
		if !errors.Is(err, ErrLimit) {
			t.Fatalf("MaxDatums err = %v, want ErrLimit", err)
		}
	})

	t.Run("max_depth", func(t *testing.T) {
		limits := DefaultLimits()
		limits.MaxDepth = 2
		err := encodeAndDecode(t, programEncoding{
			Statements: []statement{{
				Kind: stmtBlock,
				Body: []statement{{
					Kind: stmtBlock,
					Body: []statement{{
						Kind: stmtBlock,
						Body: []statement{{Kind: stmtBlock}},
					}},
				}},
			}},
		}, limits)
		if !errors.Is(err, ErrLimit) {
			t.Fatalf("MaxDepth err = %v, want ErrLimit", err)
		}
	})

	t.Run("max_statements", func(t *testing.T) {
		limits := DefaultLimits()
		limits.MaxStatements = 2
		err := encodeAndDecode(t, programEncoding{
			Statements: []statement{{
				Kind: stmtBlock,
				Body: []statement{{Kind: stmtBlock}, {Kind: stmtBlock}},
			}},
		}, limits)
		if !errors.Is(err, ErrLimit) {
			t.Fatalf("MaxStatements err = %v, want ErrLimit", err)
		}
	})

	t.Run("raise_option_kinds_exceed_parameters", func(t *testing.T) {
		err := encodeAndDecode(t, programEncoding{
			Statements: []statement{{
				Kind:        stmtRaise,
				OptionKinds: []int{0, 1},
				Parameters:  []int{0},
			}},
		}, DefaultLimits())
		if !errors.Is(err, ErrInvalidProgram) {
			t.Fatalf("stmtRaise invariant err = %v, want ErrInvalidProgram", err)
		}
	})

	t.Run("loop_parameters_length", func(t *testing.T) {
		err := encodeAndDecode(t, programEncoding{
			Statements: []statement{{
				Kind:       stmtLoop,
				LoopKind:   "while",
				Parameters: []int{0, 0},
			}},
		}, DefaultLimits())
		if !errors.Is(err, ErrInvalidProgram) {
			t.Fatalf("stmtLoop parameters len err = %v, want ErrInvalidProgram", err)
		}
	})

	t.Run("forc_requires_valid_cursor", func(t *testing.T) {
		err := encodeAndDecode(t, programEncoding{
			Datums: []datum{{Kind: datumRecord, Name: "r", Layout: model.TypeLayout{Type: model.Type{ID: 2249, Storage: model.TypeComposite, Modifier: -1}}}},
			Statements: []statement{{
				Kind:       stmtLoop,
				LoopKind:   "forc",
				Target:     1,
				Cursor:     0,
				Parameters: []int{0, 0, 0, 0, 0, 0},
			}},
		}, DefaultLimits())
		if !errors.Is(err, ErrInvalidProgram) {
			t.Fatalf("forc missing cursor err = %v, want ErrInvalidProgram", err)
		}
	})
}
