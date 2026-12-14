package procedural

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/bind"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/catalogrel"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

type CompileOptions struct {
	Bind        bind.Options
	Limits      Limits
	CheckBodies bool
}
type Compiler struct {
	Limits Limits
}

func (frontend Compiler) Compile(ctx context.Context, statement *zpgparse.CreateFunctionStmt, metadata model.RoutineMetadata, snapshot bind.CatalogSnapshot, options bind.Options, checkBodies bool) (model.RoutineMetadata, error) {
	return CompileRoutine(ctx, statement, metadata, snapshot, CompileOptions{Bind: options, Limits: frontend.Limits, CheckBodies: checkBodies})
}
func (frontend Compiler) CompileInline(ctx context.Context, statement *zpgparse.DoStmt, snapshot bind.CatalogSnapshot, options bind.Options) (*Program, []model.Dependency, error) {
	if statement == nil || snapshot == nil {
		return nil, nil, sqlError("22023", "inline routine compilation requires a statement and catalog snapshot", nil)
	}
	limits := frontend.Limits
	if err := limits.Validate(); err != nil {
		return nil, nil, err
	}
	function, err := zpgparse.ParsePLpgSQLDO(statement)
	if err != nil {
		return nil, nil, err
	}
	metadata := model.RoutineMetadata{Language: "plpgsql", Procedure: true, Result: model.TypeLayout{Type: model.Type{ID: 2278, Storage: model.TypeAny, Modifier: -1}}}
	c := &compiler{ctx: ctx, snapshot: snapshot, options: CompileOptions{Bind: options, Limits: limits, CheckBodies: true}, metadata: metadata, parameterMap: make(map[string]int), parameterNumbers: make(map[int]int)}
	c.encoding = programEncoding{Format: programFormat, Language: metadata.Language, Procedure: true, Result: metadata.Result}
	if err := c.compilePLpgSQLFunction(function); err != nil {
		return nil, nil, err
	}
	definition, err := encodeProgram(ctx, c.encoding, limits)
	if err != nil {
		return nil, nil, err
	}
	slices.SortFunc(c.dependencies, func(a, b model.Dependency) int {
		if a.Object != b.Object {
			return int64Compare(uint64(a.Object), uint64(b.Object))
		}
		if a.Column != b.Column {
			return int64Compare(uint64(a.Column), uint64(b.Column))
		}
		return int64Compare(a.Version, b.Version)
	})
	dependencies := slices.Compact(c.dependencies)
	program, err := Decode(ctx, definition, limits)
	return program, slices.Clone(dependencies), err
}

type compiler struct {
	ctx              context.Context
	snapshot         bind.CatalogSnapshot
	options          CompileOptions
	metadata         model.RoutineMetadata
	routineName      string
	encoding         programEncoding
	parameterMap     map[string]int
	parameterNumbers map[int]int
	dependencies     []model.Dependency
}

// CompileRoutine compiles every static SQL fragment before returning a durable,
// versioned body. The supplied metadata is copied into the result.
func CompileRoutine(ctx context.Context, statement *zpgparse.CreateFunctionStmt, metadata model.RoutineMetadata, snapshot bind.CatalogSnapshot, options CompileOptions) (model.RoutineMetadata, error) {
	if statement == nil || snapshot == nil {
		return model.RoutineMetadata{}, sqlError("22023", "routine compilation requires a statement and catalog snapshot", nil)
	}
	if err := options.Limits.Validate(); err != nil {
		return model.RoutineMetadata{}, err
	}
	if err := ctx.Err(); err != nil {
		return model.RoutineMetadata{}, err
	}
	routineName := ""
	if len(statement.Funcname) > 0 {
		routineName = statement.Funcname[len(statement.Funcname)-1].GetString_().GetSval()
	}
	c := &compiler{ctx: ctx, snapshot: snapshot, options: options, metadata: metadata, routineName: routineName, parameterMap: make(map[string]int), parameterNumbers: make(map[int]int)}
	c.encoding = programEncoding{Format: programFormat, Language: metadata.Language, Procedure: metadata.Procedure, Atomic: metadata.Atomic, ReturnsSet: metadata.ReturnsSet, Result: metadata.Result, Settings: slices.Clone(metadata.Settings)}
	input := 0
	for i, parameter := range metadata.Parameters {
		if parameter.Mode != "in" && parameter.Mode != "inout" && parameter.Mode != "variadic" {
			continue
		}
		input++
		c.parameterNumbers[input] = i + 1
		if parameter.Name != "" {
			c.parameterMap[parameter.Name] = i + 1
		}
	}
	var err error
	switch metadata.Language {
	case "plpgsql":
		err = c.compilePLpgSQL(statement)
	case "sql":
		err = c.compileSQL(statement)
	default:
		return model.RoutineMetadata{}, sqlError("0A000", "unsupported procedural language", nil)
	}
	if err != nil {
		return model.RoutineMetadata{}, err
	}
	definition, err := encodeProgram(ctx, c.encoding, options.Limits)
	if err != nil {
		return model.RoutineMetadata{}, err
	}
	if metadata.Atomic && statement.SqlBody != nil {
		sql, deparseErr := zpgparse.DeparseFunctionSQLBody(statement.SqlBody)
		if deparseErr != nil {
			return model.RoutineMetadata{}, deparseErr
		}
		definition.SQL = sql
	}
	slices.SortFunc(c.dependencies, func(a, b model.Dependency) int {
		if a.Object != b.Object {
			return int64Compare(uint64(a.Object), uint64(b.Object))
		}
		if a.Column != b.Column {
			return int64Compare(uint64(a.Column), uint64(b.Column))
		}
		return int64Compare(a.Version, b.Version)
	})
	c.dependencies = slices.Compact(c.dependencies)
	definition.Dependencies = slices.Clone(c.dependencies)
	metadata.Body = definition
	return metadata, nil
}

func int64Compare(left, right uint64) int {
	if left < right {
		return -1
	}
	if left > right {
		return 1
	}
	return 0
}

func (c *compiler) compilePLpgSQL(statement *zpgparse.CreateFunctionStmt) error {
	function, err := zpgparse.ParsePLpgSQLFunction(statement)
	if err != nil {
		return err
	}
	return c.compilePLpgSQLFunction(function)
}

func (c *compiler) compilePLpgSQLFunction(function *zpgparse.PLpgSQLFunction) error {
	if len(function.Datums) > c.options.Limits.MaxDatums {
		return ErrLimit
	}
	c.encoding.Datums = make([]datum, len(function.Datums))
	c.encoding.NewDatum = function.NewVarno + 1
	c.encoding.OldDatum = function.OldVarno + 1
	var err error
	for i, source := range function.Datums {
		target := &c.encoding.Datums[i]
		target.Kind = datumKind(source.Kind + 1)
		target.Name, target.Constant, target.NotNull = source.Name, source.Constant, source.NotNull
		if source.Kind == zpgparse.PLpgSQLRecordField {
			target.Parent, target.Field = source.Parent+1, source.Name
		} else {
			var layout model.TypeLayout
			switch {
			case source.Kind == zpgparse.PLpgSQLRow:
				layout, err = c.rowDatumLayout(source, i)
				if err != nil {
					return err
				}
			case i < len(c.metadata.Parameters):
				// Routine argument datums carry the declared signature layout,
				// including pseudo-type markers the parser cannot name.
				layout = c.metadata.Parameters[i].Layout
			case source.Name == "$0":
				layout = c.metadata.Result
			default:
				layout, err = c.resolveDatumType(source.Type, i)
				if err != nil {
					return fmt.Errorf("resolve PL/pgSQL datum %q: %w", source.Name, err)
				}
			}
			target.Layout = layout
		}
		for _, field := range source.Fields {
			target.FieldNames = append(target.FieldNames, field.Name)
			target.Fields = append(target.Fields, field.Varno)
		}
		// The durable layout codec strips FieldNames; a declared composite's
		// field names must ride the datum so runtime field references and
		// fixed row shapes survive serialization.
		if len(target.FieldNames) == 0 && len(target.Layout.FieldNames) != 0 && len(target.Layout.FieldNames) == len(target.Layout.Children) {
			target.FieldNames = slices.Clone(target.Layout.FieldNames)
		}
	}
	// Expression defaults and cursor queries bind against datumLayouts, which
	// must be complete before any of them compile: a row datum created by a
	// later INTO/FOR target would otherwise present a zero layout and fail
	// the bind.
	for i, source := range function.Datums {
		target := &c.encoding.Datums[i]
		if source.Default != nil {
			target.Default, err = c.addExpression(source.Default)
			if err != nil {
				return err
			}
		}
		if source.CursorQuery != nil {
			target.CursorOptions = source.CursorOptions
			target.CursorQuery, err = c.addExpression(source.CursorQuery)
			if err != nil {
				return err
			}
			if source.CursorArgRow >= 0 {
				target.CursorArgRow = source.CursorArgRow + 1
			}
		}
	}
	for i, parameter := range c.metadata.Parameters {
		if i >= len(c.encoding.Datums) {
			return ErrInvalidProgram
		}
		switch parameter.Mode {
		case "in", "inout", "variadic":
			c.encoding.Inputs = append(c.encoding.Inputs, i)
		}
		if parameter.Mode == "out" || parameter.Mode == "inout" || parameter.Mode == "table" {
			c.encoding.Outputs = append(c.encoding.Outputs, i)
		}
	}
	statements, err := c.compileStatements(function.Action.Body, 1)
	if err != nil {
		return err
	}
	root := statement{Kind: stmtBlock, Body: statements}
	for _, handler := range function.Action.Exceptions {
		body, err := c.compileStatements(handler.Action, 1)
		if err != nil {
			return err
		}
		root.Exceptions = append(root.Exceptions, exceptionHandler{Conditions: slices.Clone(handler.Conditions), Body: body})
	}
	c.encoding.Statements = []statement{root}
	return nil
}

// rowDatumLayout builds the anonymous composite layout for a Row datum. Row
// datums gather earlier datums into an unnamed record: routine outputs, cursor
// argument rows, and multi-variable INTO/FOR targets. The row has no nameable
// type of its own, so its layout is the composite of the datums it references.
// index is the row datum's own position: its fields must all precede it.
func (c *compiler) rowDatumLayout(source *zpgparse.PLpgSQLDatum, index int) (model.TypeLayout, error) {
	layout := model.TypeLayout{
		Type:       model.Type{ID: 2249, Storage: model.TypeComposite, Modifier: -1},
		Children:   make([]model.TypeLayout, len(source.Fields)),
		FieldNames: make([]string, len(source.Fields)),
	}
	for j, field := range source.Fields {
		if field.Varno < 0 || field.Varno >= index {
			return model.TypeLayout{}, fmt.Errorf("resolve PL/pgSQL datum %q: %w", source.Name, ErrInvalidProgram)
		}
		if c.encoding.Datums[field.Varno].Kind == datumField {
			// RecordField datums resolve through their parent record at
			// runtime and carry no static layout; the row falls back to a
			// bare record, which the INTO/FOR target paths refine via
			// setRecordLayout.
			return model.TypeLayout{Type: model.Type{ID: 2249, Storage: model.TypeComposite, Modifier: -1}}, nil
		}
		layout.Children[j] = c.encoding.Datums[field.Varno].Layout
		layout.FieldNames[j] = field.Name
	}
	return layout, nil
}

// resolveDatumType resolves a declared variable type: a plain type name, a
// plpgsql variable reference (name%TYPE or record%rowtype), or a catalog
// column/rowtype reference (rel.col%TYPE, rel%rowtype). before bounds the
// datum name space to declarations already resolved — PostgreSQL declares
// variables in order, so a %TYPE reference cannot see later datums.
func (c *compiler) resolveDatumType(name string, before int) (model.TypeLayout, error) {
	if name == "record" {
		return model.TypeLayout{Type: model.Type{ID: 2249, Storage: model.TypeComposite, Modifier: -1}}, nil
	}
	if name == "refcursor" {
		return model.TypeLayout{Type: model.Type{ID: 1790, Storage: model.TypeString, Modifier: -1, Collation: c.options.Bind.DefaultCollation}}, nil
	}
	if ref, ok := strings.CutSuffix(name, "%rowtype"); ok {
		return c.datumRowType(ref, before)
	}
	if ref, ok := strings.CutSuffix(name, "%TYPE"); ok {
		return c.datumColumnType(ref, before)
	}
	return c.bindDatumType(name)
}

// bindDatumType resolves a type name by binding a synthetic cast; the bound
// statement's dependencies record the type the routine now depends on.
func (c *compiler) bindDatumType(name string) (model.TypeLayout, error) {
	query := "SELECT NULL::" + name
	return c.bindDatumColumn(query)
}

func (c *compiler) bindDatumColumn(query string) (model.TypeLayout, error) {
	parsed, err := zpgparse.Parse(query)
	if err != nil || len(parsed.Stmts) != 1 {
		return model.TypeLayout{}, errors.Join(err, ErrInvalidProgram)
	}
	// The statement is synthesized here and has no source extent in the caller's
	// text, so its own length is the bound. The builder rejects zero.
	options := c.options.Bind
	options.Limits.SourceBytes = uint32(len(query))
	bound, err := bind.Bind(c.ctx, parsed.Stmts[0], c.snapshot, options, nil)
	if err != nil {
		return model.TypeLayout{}, err
	}
	c.dependencies = append(c.dependencies, bound.Dependencies()...)
	columns := bound.Columns()
	if len(columns) != 1 {
		return model.TypeLayout{}, ErrInvalidProgram
	}
	return columns[0].Layout, nil
}

// datumByName finds the most recent declared datum with name among the first
// before datums, matching PostgreSQL's innermost-declaration shadowing.
func (c *compiler) datumByName(name string, before int) (model.TypeLayout, bool) {
	for i := before - 1; i >= 0; i-- {
		if datum := c.encoding.Datums[i]; datum.Name == name {
			return datum.Layout, true
		}
	}
	return model.TypeLayout{}, false
}

// datumFieldType walks a composite/record datum layout through field names;
// a bare record has no static fields, so field %TYPE references on it fail at
// compile time exactly as PostgreSQL reports.
func datumFieldType(base model.TypeLayout, fields []string) (model.TypeLayout, error) {
	layout := base
	for _, field := range fields {
		if layout.Type.Storage != model.TypeComposite || len(layout.Children) == 0 {
			return model.TypeLayout{}, sqlError("42703", fmt.Sprintf("record has no field %q", field), nil)
		}
		index := slices.Index(layout.FieldNames, field)
		if index < 0 || index >= len(layout.Children) {
			return model.TypeLayout{}, sqlError("42703", fmt.Sprintf("record has no field %q", field), nil)
		}
		layout = layout.Children[index]
	}
	return layout, nil
}

// datumReferenceLayout resolves parts[0] as a declared datum and walks any
// remaining parts as composite fields. A nil layout means parts[0] is not a
// declared datum, so the caller falls back to the catalog reference path.
func (c *compiler) datumReferenceLayout(parts []typeRefPart, before int) (model.TypeLayout, error) {
	base, ok := c.datumByName(parts[0].name, before)
	if !ok {
		return model.TypeLayout{}, nil
	}
	fields := make([]string, len(parts)-1)
	for i, part := range parts[1:] {
		fields[i] = part.name
	}
	return datumFieldType(base, fields)
}

// datumColumnType resolves rel.col%TYPE and var%TYPE: the plpgsql name space
// shadows relations, so a leading datum name wins; otherwise the tail is a
// catalog column of the relation named by the head.
func (c *compiler) datumColumnType(ref string, before int) (model.TypeLayout, error) {
	parts, ok := splitTypeReference(ref)
	if !ok || len(parts) == 0 || len(parts) > 3 {
		return model.TypeLayout{}, sqlError("42601", fmt.Sprintf("invalid %%TYPE reference %q", ref), nil)
	}
	if len(parts) == 1 {
		if layout, found := c.datumByName(parts[0].name, before); found {
			return layout, nil
		}
		return model.TypeLayout{}, sqlError("42703", fmt.Sprintf("%q is not a known variable", parts[0].name), nil)
	}
	if layout, err := c.datumReferenceLayout(parts, before); err != nil {
		return model.TypeLayout{}, err
	} else if layout.Type.ID != 0 {
		return layout, nil
	}
	// rel.col%TYPE: the leading parts name a relation and the last a public
	// column. Resolving through the catalog records a column-scoped
	// dependency so altering or dropping the column invalidates the routine.
	relation, err := c.datumRelation(parts[:len(parts)-1])
	if err != nil {
		return model.TypeLayout{}, err
	}
	spec, err := relation.SpecWithin(c.ctx, c.descriptorLimits())
	if err != nil {
		return model.TypeLayout{}, err
	}
	var columns []model.ColumnDescriptor
	switch relation.Name().Kind {
	case model.ObjectTable:
		if spec.Table != nil {
			columns = spec.Table.Columns
		}
	case model.ObjectView, model.ObjectMaterializedView:
		if spec.View != nil {
			columns = spec.View.Columns
		}
	case model.ObjectCompositeRelation:
		if spec.CompositeRelation != nil {
			columns = spec.CompositeRelation.Columns
		}
	}
	column := parts[len(parts)-1].name
	for _, candidate := range columns {
		if candidate.SystemIdentity || candidate.State != model.StatePublic {
			continue
		}
		if candidate.Name == column {
			c.dependencies = append(c.dependencies,
				model.Dependency{Object: relation.ID(), Version: relation.Version(), Column: candidate.ID})
			return candidate.Layout, nil
		}
	}
	return model.TypeLayout{}, sqlError("42703", fmt.Sprintf("column %q does not exist", column), nil)
}

func (c *compiler) descriptorLimits() model.DescriptorLimits {
	return model.DescriptorLimits{
		MaxBytes: c.options.Bind.Limits.MaxBytes,
		MaxItems: int(c.options.Bind.Limits.MaxOperands),
		MaxDepth: int(min(c.options.Bind.Limits.MaxDepth, 64)),
	}
}

// datumRelation resolves the relation part of a %TYPE reference in
// search-path order over every row-carrying object kind, mirroring how
// PostgreSQL reads relation.column in a type reference.
func (c *compiler) datumRelation(parts []typeRefPart) (*model.Descriptor, error) {
	if len(parts) == 0 || len(parts) > 2 {
		return nil, sqlError("42P01", "relation does not exist", nil)
	}
	path := c.options.Bind.SearchPath
	if len(parts) == 2 {
		path = []string{parts[0].name}
	}
	name := parts[len(parts)-1].name
	for _, schema := range path {
		namespace, err := c.snapshot.Resolve(c.ctx, model.NamespaceName{Kind: model.ObjectSchema, Name: schema})
		if errors.Is(err, catalog.ErrUnknownObject) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, kind := range []model.ObjectKind{model.ObjectTable, model.ObjectView, model.ObjectMaterializedView, model.ObjectCompositeRelation} {
			published, err := c.snapshot.Resolve(c.ctx, model.NamespaceName{Parent: namespace.Descriptor.ID(), Kind: kind, Name: name})
			if errors.Is(err, catalog.ErrUnknownObject) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if published.Descriptor.State() != model.StatePublic {
				continue
			}
			c.dependencies = append(c.dependencies, model.Dependency{Object: namespace.Descriptor.ID(), Version: namespace.Descriptor.Version()})
			return published.Descriptor, nil
		}
	}
	return nil, sqlError("42P01", fmt.Sprintf("relation %q does not exist", name), nil)
}

// datumRowType resolves rel%rowtype and composite datum references. A declared
// datum shadows the catalog name; otherwise the reference is a type name —
// PostgreSQL resolves table, view, and composite-type names identically here.
func (c *compiler) datumRowType(ref string, before int) (model.TypeLayout, error) {
	parts, ok := splitTypeReference(ref)
	if !ok || len(parts) == 0 || len(parts) > 3 {
		return model.TypeLayout{}, sqlError("42601", fmt.Sprintf("invalid %%rowtype reference %q", ref), nil)
	}
	if layout, err := c.datumReferenceLayout(parts, before); err != nil {
		return model.TypeLayout{}, err
	} else if layout.Type.ID != 0 {
		if layout.Type.Storage != model.TypeComposite {
			return model.TypeLayout{}, sqlError("42809", fmt.Sprintf("type %q is not composite", ref), nil)
		}
		return layout, nil
	}
	layout, err := c.bindDatumType(qualifiedName(parts))
	if err != nil {
		return model.TypeLayout{}, err
	}
	if layout.Type.Storage != model.TypeComposite {
		return model.TypeLayout{}, sqlError("42809", fmt.Sprintf("type %q is not composite", ref), nil)
	}
	return layout, nil
}

// typeRefPart is one identifier in a %TYPE/%ROWTYPE reference. The quoted
// flag records how the source spelled it: builtin type aliases only resolve
// for unquoted names, so the flag must reach the synthesized SQL unchanged.
type typeRefPart struct {
	name   string
	quoted bool
}

// splitTypeReference parses a possibly-qualified identifier chain, honoring
// double-quoted parts so a delimited identifier containing a dot stays whole.
func splitTypeReference(ref string) ([]typeRefPart, bool) {
	var parts []typeRefPart
	for {
		var part strings.Builder
		quoted := false
		if len(ref) != 0 && ref[0] == '"' {
			quoted = true
			i := 1
			closed := false
			for i < len(ref) {
				if ref[i] != '"' {
					part.WriteByte(ref[i])
					i++
					continue
				}
				if i+1 < len(ref) && ref[i+1] == '"' {
					part.WriteByte('"')
					i += 2
					continue
				}
				closed = true
				i++
				break
			}
			if !closed {
				return nil, false
			}
			ref = ref[i:]
		} else if i := strings.IndexByte(ref, '.'); i < 0 {
			part.WriteString(ref)
			ref = ""
		} else {
			part.WriteString(ref[:i])
			ref = ref[i:]
		}
		if part.Len() == 0 {
			return nil, false
		}
		parts = append(parts, typeRefPart{name: part.String(), quoted: quoted})
		if ref == "" {
			return parts, true
		}
		if ref[0] != '.' || len(ref) == 1 {
			return nil, false
		}
		ref = ref[1:]
	}
}

func quoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// qualifiedName rebuilds a dotted reference for synthesized SQL, re-quoting
// only parts the source quoted: "t"."col" stays delimited while folded
// names stay bare so builtin aliases and folded catalog names resolve.
func qualifiedName(parts []typeRefPart) string {
	var b strings.Builder
	for i, part := range parts {
		if i != 0 {
			b.WriteByte('.')
		}
		if part.quoted {
			b.WriteString(quoteIdentifier(part.name))
		} else {
			b.WriteString(part.name)
		}
	}
	return b.String()
}

func (c *compiler) compileSQL(declaration *zpgparse.CreateFunctionStmt) error {
	if len(c.metadata.Parameters) > c.options.Limits.MaxDatums {
		return ErrLimit
	}
	c.encoding.Datums = make([]datum, len(c.metadata.Parameters))
	for i, parameter := range c.metadata.Parameters {
		c.encoding.Datums[i] = datum{Kind: datumScalar, Name: parameter.Name, Layout: parameter.Layout}
		if parameter.Mode == "in" || parameter.Mode == "inout" || parameter.Mode == "variadic" {
			c.encoding.Inputs = append(c.encoding.Inputs, i)
		}
		if parameter.Mode == "out" || parameter.Mode == "inout" || parameter.Mode == "table" {
			c.encoding.Outputs = append(c.encoding.Outputs, i)
		}
	}
	nodes, err := sqlBodyStatements(declaration)
	if err != nil {
		return err
	}
	if len(nodes) > c.options.Limits.MaxStatements {
		return ErrLimit
	}
	for _, node := range nodes {
		clone, ok := proto.Clone(node).(*zpgparse.Node)
		if !ok || clone == nil {
			return ErrInvalidProgram
		}
		if err := c.rewriteSQLParameters(clone); err != nil {
			return err
		}
		if transaction := clone.GetTransactionStmt(); transaction != nil {
			if !c.metadata.Procedure || c.metadata.Atomic {
				return sqlError("2D000", "invalid transaction termination", nil)
			}
			switch transaction.Kind {
			case zpgparse.TransactionStmtKind_TRANS_STMT_COMMIT:
				c.encoding.Statements = append(c.encoding.Statements, statement{Kind: stmtTransaction, Chain: transaction.Chain})
				continue
			case zpgparse.TransactionStmtKind_TRANS_STMT_ROLLBACK:
				c.encoding.Statements = append(c.encoding.Statements, statement{Kind: stmtTransaction, Rollback: true, Chain: transaction.Chain})
				continue
			}
		}
		query, err := c.addNode(clone)
		if err != nil {
			return err
		}
		kind := stmtExecute
		if clone.GetCallStmt() != nil || clone.GetDoStmt() != nil {
			kind = stmtCall
		}
		c.encoding.Statements = append(c.encoding.Statements, statement{Kind: kind, Query: query})
	}
	if len(c.encoding.Statements) == 0 {
		return sqlError("42P13", "SQL routine body is empty", nil)
	}
	return nil
}

func sqlBodyStatements(statement *zpgparse.CreateFunctionStmt) ([]*zpgparse.Node, error) {
	if statement.SqlBody != nil {
		return flattenSQLBody(statement.SqlBody), nil
	}
	body := ""
	for _, option := range statement.Options {
		definition := option.GetDefElem()
		if definition == nil || definition.Defname != "as" {
			continue
		}
		if list := definition.Arg.GetList(); list != nil {
			if len(list.Items) != 0 {
				body = list.Items[0].GetString_().GetSval()
			}
		} else if value := definition.Arg.GetString_(); value != nil {
			body = value.Sval
		}
	}
	if body == "" {
		return nil, sqlError("42P13", "routine body is missing", nil)
	}
	parsed, err := zpgparse.Parse(body)
	if err != nil {
		return nil, err
	}
	nodes := make([]*zpgparse.Node, len(parsed.Stmts))
	for i, raw := range parsed.Stmts {
		nodes[i] = raw.Stmt
	}
	return nodes, nil
}

func flattenSQLBody(node *zpgparse.Node) []*zpgparse.Node {
	if node == nil {
		return nil
	}
	if result := node.GetReturnStmt(); result != nil {
		selectNode := &zpgparse.SelectStmt{TargetList: []*zpgparse.Node{{Node: &zpgparse.Node_ResTarget{ResTarget: &zpgparse.ResTarget{Val: result.Returnval}}}}}
		return []*zpgparse.Node{{Node: &zpgparse.Node_SelectStmt{SelectStmt: selectNode}}}
	}
	list := node.GetList()
	if list == nil {
		return []*zpgparse.Node{node}
	}
	var result []*zpgparse.Node
	for _, item := range list.Items {
		if nested := item.GetList(); nested != nil {
			for _, child := range nested.Items {
				result = append(result, flattenSQLBody(child)...)
			}
			continue
		}
		result = append(result, flattenSQLBody(item)...)
	}
	return result
}

func (c *compiler) addExpression(expression *zpgparse.PLpgSQLExpression) (int, error) {
	query, _, _, err := c.addExpressionWithLayout(expression)
	return query, err
}

func (c *compiler) addExpressionWithLayout(expression *zpgparse.PLpgSQLExpression) (int, model.TypeLayout, bool, error) {
	if expression == nil || expression.SQL == nil || len(expression.SQL.Stmts) != 1 {
		return 0, model.TypeLayout{}, false, ErrInvalidProgram
	}
	node := expression.SQL.Stmts[0].Stmt
	if assignment := node.GetPlassignStmt(); assignment != nil {
		node = &zpgparse.Node{Node: &zpgparse.Node_SelectStmt{SelectStmt: assignment.Val}}
	}
	return c.addNodeWithLayout(node)
}

func (c *compiler) addNode(node *zpgparse.Node) (int, error) {
	query, _, _, err := c.addNodeWithLayout(node)
	return query, err
}

func (c *compiler) addNodeWithLayout(node *zpgparse.Node) (int, model.TypeLayout, bool, error) {
	if len(c.encoding.Queries) >= c.options.Limits.MaxStatements {
		return 0, model.TypeLayout{}, false, ErrLimit
	}
	var layout model.TypeLayout
	hasLayout := false
	if c.options.CheckBodies {
		// Routine body statements are parsed from the function definition rather
		// than from caller-supplied text, so their spans are not within the
		// caller's source. The routine's own byte budget is the bound; the IR
		// builder rejects a zero SourceBytes.
		//
		// Only query statements bind here. Utility commands, object DDL, and
		// statistics commands are executed by the session against the services
		// they need, so binding them as query statements would reject valid
		// PostgreSQL bodies such as CREATE TABLE inside DO.
		if bind.IsStatement(node) {
			options := c.options.Bind
			options.Limits.SourceBytes = uint32(min(c.options.Limits.MaxProgramBytes, uint64(math.MaxUint32)))
			// Routine bodies bind against signature layouts that may still be
			// declared pseudo-type markers; call sites resolve them per call.
			options.AdmitPseudoTypes()
			bound, err := bind.Bind(c.ctx, &zpgparse.RawStmt{Stmt: node}, c.snapshot, options, c.datumLayouts())
			if err != nil {
				return 0, model.TypeLayout{}, false, err
			}
			c.dependencies = append(c.dependencies, bound.Dependencies()...)
			if columns := bound.Columns(); len(columns) == 1 {
				layout = columns[0].Layout
				hasLayout = true
			}
		}
	}
	data, err := proto.Marshal(node)
	if err != nil || uint64(len(data)) > c.options.Limits.MaxProgramBytes {
		return 0, model.TypeLayout{}, false, errors.Join(err, ErrLimit)
	}
	c.encoding.Queries = append(c.encoding.Queries, queryEncoding{Node: data})
	return len(c.encoding.Queries), layout, hasLayout, nil
}

func (c *compiler) datumLayouts() []model.TypeLayout {
	layouts := make([]model.TypeLayout, len(c.encoding.Datums))
	for i := range layouts {
		layouts[i] = c.encoding.Datums[i].Layout
	}
	return layouts
}

type sqlRewriteScope struct {
	parent         *sqlRewriteScope
	aliases        map[string]struct{}
	columns        map[string]struct{}
	aliasColumns   map[string][]string
	orderedColumns []string
	ctes           map[string][]string
}

func newSQLRewriteScope(parent *sqlRewriteScope) *sqlRewriteScope {
	return &sqlRewriteScope{parent: parent}
}

func (s *sqlRewriteScope) addAlias(alias string, columns []string, systemColumns ...string) {
	if alias != "" {
		if s.aliases == nil {
			s.aliases = make(map[string]struct{})
		}
		s.aliases[alias] = struct{}{}
		if len(columns) != 0 {
			if s.aliasColumns == nil {
				s.aliasColumns = make(map[string][]string)
			}
			s.aliasColumns[alias] = slices.Clone(columns)
		}
	}
	if len(columns) != 0 || len(systemColumns) != 0 {
		if s.columns == nil {
			s.columns = make(map[string]struct{}, len(columns)+len(systemColumns))
		}
		for _, col := range columns {
			if col != "" {
				s.columns[col] = struct{}{}
				s.orderedColumns = append(s.orderedColumns, col)
			}
		}
		for _, col := range systemColumns {
			if col != "" {
				s.columns[col] = struct{}{}
			}
		}
	}
}

func (s *sqlRewriteScope) mergeFrom(other *sqlRewriteScope) {
	if other == nil {
		return
	}
	for alias := range other.aliases {
		if s.aliases == nil {
			s.aliases = make(map[string]struct{}, len(other.aliases))
		}
		s.aliases[alias] = struct{}{}
	}
	for alias, cols := range other.aliasColumns {
		if s.aliasColumns == nil {
			s.aliasColumns = make(map[string][]string, len(other.aliasColumns))
		}
		s.aliasColumns[alias] = slices.Clone(cols)
	}
	for col := range other.columns {
		if s.columns == nil {
			s.columns = make(map[string]struct{}, len(other.columns))
		}
		s.columns[col] = struct{}{}
	}
	s.orderedColumns = append(s.orderedColumns, other.orderedColumns...)
}

func (s *sqlRewriteScope) hasColumn(name string) bool {
	for cur := s; cur != nil; cur = cur.parent {
		if _, ok := cur.columns[name]; ok {
			return true
		}
	}
	return false
}

func (s *sqlRewriteScope) hasAlias(name string) bool {
	for cur := s; cur != nil; cur = cur.parent {
		if _, ok := cur.aliases[name]; ok {
			return true
		}
	}
	return false
}

func (s *sqlRewriteScope) lookupCTE(name string) ([]string, bool) {
	for cur := s; cur != nil; cur = cur.parent {
		if cols, ok := cur.ctes[name]; ok {
			return cols, true
		}
	}
	return nil, false
}

func (s *sqlRewriteScope) setCTE(name string, columns []string) {
	if name == "" {
		return
	}
	if s.ctes == nil {
		s.ctes = make(map[string][]string)
	}
	s.ctes[name] = slices.Clone(columns)
}

func (c *compiler) isCompositeDatum(index int) bool {
	return index >= 0 && index < len(c.encoding.Datums) && c.encoding.Datums[index].Layout.Type.Storage == model.TypeComposite
}

func (c *compiler) rewriteSQLParameters(node *zpgparse.Node) error {
	_, err := c.rewriteStatementNode(node, newSQLRewriteScope(nil))
	return err
}

func (c *compiler) rewriteStatementNode(node *zpgparse.Node, outer *sqlRewriteScope) ([]string, error) {
	if node == nil {
		return nil, nil
	}
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	switch {
	case node.GetSelectStmt() != nil:
		return c.rewriteSelectStmt(node.GetSelectStmt(), outer)
	case node.GetInsertStmt() != nil:
		return c.rewriteInsertStmt(node.GetInsertStmt(), outer)
	case node.GetUpdateStmt() != nil:
		return c.rewriteUpdateStmt(node.GetUpdateStmt(), outer)
	case node.GetDeleteStmt() != nil:
		return c.rewriteDeleteStmt(node.GetDeleteStmt(), outer)
	case node.GetMergeStmt() != nil:
		return c.rewriteMergeStmt(node.GetMergeStmt(), outer)
	default:
		return nil, c.rewriteExprNode(node, outer)
	}
}

func (c *compiler) rewriteWithClause(with *zpgparse.WithClause, outer *sqlRewriteScope) (*sqlRewriteScope, error) {
	if with == nil || len(with.Ctes) == 0 {
		return outer, nil
	}
	cteScope := newSQLRewriteScope(outer)
	for _, item := range with.Ctes {
		cte := item.GetCommonTableExpr()
		if cte == nil {
			continue
		}
		var outCols []string
		var err error
		var sel *zpgparse.SelectStmt
		if cte.Ctequery != nil {
			sel = cte.Ctequery.GetSelectStmt()
		}
		if with.Recursive && sel != nil && isSetOpSelect(sel) {
			outCols, err = c.rewriteRecursiveSelectCTE(sel, cte.Ctename, cte.Aliascolnames, cteScope)
			if err != nil {
				return nil, err
			}
		} else {
			if with.Recursive {
				initialCols := applyColumnAliases(nil, &zpgparse.Alias{Colnames: cte.Aliascolnames})
				cteScope.setCTE(cte.Ctename, initialCols)
			}
			if cte.Ctequery != nil {
				outCols, err = c.rewriteStatementNode(cte.Ctequery, cteScope)
				if err != nil {
					return nil, err
				}
			}
			if len(cte.Aliascolnames) > 0 {
				outCols = applyColumnAliases(outCols, &zpgparse.Alias{Colnames: cte.Aliascolnames})
			}
		}
		if cte.SearchClause != nil && cte.SearchClause.SearchSeqColumn != "" {
			outCols = append(outCols, cte.SearchClause.SearchSeqColumn)
		}
		if cte.CycleClause != nil {
			if err := c.rewriteExprNode(cte.CycleClause.CycleMarkValue, cteScope); err != nil {
				return nil, err
			}
			if err := c.rewriteExprNode(cte.CycleClause.CycleMarkDefault, cteScope); err != nil {
				return nil, err
			}
			if cte.CycleClause.CycleMarkColumn != "" {
				outCols = append(outCols, cte.CycleClause.CycleMarkColumn)
			}
			if cte.CycleClause.CyclePathColumn != "" {
				outCols = append(outCols, cte.CycleClause.CyclePathColumn)
			}
		}
		cteScope.setCTE(cte.Ctename, outCols)
	}
	mainScope := newSQLRewriteScope(outer)
	for name, cols := range cteScope.ctes {
		mainScope.setCTE(name, cols)
	}
	return mainScope, nil
}

func isSetOpSelect(sel *zpgparse.SelectStmt) bool {
	return sel != nil &&
		sel.Op != zpgparse.SetOperation_SETOP_NONE &&
		sel.Op != zpgparse.SetOperation_SET_OPERATION_UNDEFINED &&
		sel.Larg != nil &&
		sel.Rarg != nil
}

func (c *compiler) rewriteRecursiveSelectCTE(sel *zpgparse.SelectStmt, cteName string, aliasColnames []*zpgparse.Node, cteScope *sqlRewriteScope) ([]string, error) {
	baseScope, err := c.rewriteWithClause(sel.WithClause, cteScope)
	if err != nil {
		return nil, err
	}
	leftCols, err := c.rewriteSelectStmt(sel.Larg, baseScope)
	if err != nil {
		return nil, err
	}
	recursiveCols := leftCols
	if len(aliasColnames) > 0 {
		recursiveCols = applyColumnAliases(leftCols, &zpgparse.Alias{Colnames: aliasColnames})
	}
	cteScope.setCTE(cteName, recursiveCols)
	if baseScope != cteScope {
		baseScope.setCTE(cteName, recursiveCols)
	}
	if _, err := c.rewriteSelectStmt(sel.Rarg, baseScope); err != nil {
		return nil, err
	}
	if err := c.rewriteSortClause(sel.SortClause, baseScope, aliasSet(recursiveCols)); err != nil {
		return nil, err
	}
	if err := c.rewriteExprNode(sel.LimitOffset, baseScope); err != nil {
		return nil, err
	}
	if err := c.rewriteExprNode(sel.LimitCount, baseScope); err != nil {
		return nil, err
	}
	return recursiveCols, nil
}

func (c *compiler) rewriteSelectStmt(sel *zpgparse.SelectStmt, outer *sqlRewriteScope) ([]string, error) {
	if sel == nil {
		return nil, nil
	}
	baseScope, err := c.rewriteWithClause(sel.WithClause, outer)
	if err != nil {
		return nil, err
	}
	if isSetOpSelect(sel) {
		leftCols, err := c.rewriteSelectStmt(sel.Larg, baseScope)
		if err != nil {
			return nil, err
		}
		if _, err := c.rewriteSelectStmt(sel.Rarg, baseScope); err != nil {
			return nil, err
		}
		if err := c.rewriteSortClause(sel.SortClause, baseScope, aliasSet(leftCols)); err != nil {
			return nil, err
		}
		if err := c.rewriteExprNode(sel.LimitOffset, baseScope); err != nil {
			return nil, err
		}
		if err := c.rewriteExprNode(sel.LimitCount, baseScope); err != nil {
			return nil, err
		}
		return leftCols, nil
	}
	if len(sel.ValuesLists) > 0 {
		maxWidth := 0
		for _, rowNode := range sel.ValuesLists {
			if list := rowNode.GetList(); list != nil {
				maxWidth = max(maxWidth, len(list.Items))
				for _, item := range list.Items {
					if err := c.rewriteExprNode(item, baseScope); err != nil {
						return nil, err
					}
				}
				continue
			}
			if err := c.rewriteExprNode(rowNode, baseScope); err != nil {
				return nil, err
			}
		}
		outCols := make([]string, maxWidth)
		for i := range outCols {
			outCols[i] = fmt.Sprintf("column%d", i+1)
		}
		if err := c.rewriteSortClause(sel.SortClause, baseScope, aliasSet(outCols)); err != nil {
			return nil, err
		}
		if err := c.rewriteExprNode(sel.LimitOffset, baseScope); err != nil {
			return nil, err
		}
		if err := c.rewriteExprNode(sel.LimitCount, baseScope); err != nil {
			return nil, err
		}
		return outCols, nil
	}
	selectScope := newSQLRewriteScope(baseScope)
	for _, fromNode := range sel.FromClause {
		if err := c.rewriteFromItem(fromNode, selectScope, baseScope); err != nil {
			return nil, err
		}
	}
	if err := c.rewriteExprNode(sel.WhereClause, selectScope); err != nil {
		return nil, err
	}
	var outCols []string
	var outputAliases map[string]struct{}
	for _, targetNode := range sel.TargetList {
		rt := targetNode.GetResTarget()
		if rt == nil {
			if err := c.rewriteExprNode(targetNode, selectScope); err != nil {
				return nil, err
			}
			continue
		}
		if err := c.rewriteExprNode(rt.Val, selectScope); err != nil {
			return nil, err
		}
		for _, ind := range rt.Indirection {
			if err := c.rewriteExprNode(ind, selectScope); err != nil {
				return nil, err
			}
		}
		if rt.Name != "" {
			if outputAliases == nil {
				outputAliases = make(map[string]struct{})
			}
			outputAliases[rt.Name] = struct{}{}
		}
		outCols = append(outCols, selectTargetOutputColumns(rt, selectScope)...)
	}
	for _, item := range sel.DistinctClause {
		if err := c.rewriteExprNode(item, selectScope); err != nil {
			return nil, err
		}
	}
	for _, item := range sel.GroupClause {
		if name, ok := bareColumnRefName(item); ok {
			if _, isAlias := outputAliases[name]; isAlias {
				continue
			}
		}
		if err := c.rewriteExprNode(item, selectScope); err != nil {
			return nil, err
		}
	}
	if err := c.rewriteExprNode(sel.HavingClause, selectScope); err != nil {
		return nil, err
	}
	for _, win := range sel.WindowClause {
		if err := c.rewriteExprNode(win, selectScope); err != nil {
			return nil, err
		}
	}
	if err := c.rewriteSortClause(sel.SortClause, selectScope, outputAliases); err != nil {
		return nil, err
	}
	if err := c.rewriteExprNode(sel.LimitOffset, baseScope); err != nil {
		return nil, err
	}
	if err := c.rewriteExprNode(sel.LimitCount, baseScope); err != nil {
		return nil, err
	}
	return outCols, nil
}

func (c *compiler) rewriteInsertStmt(ins *zpgparse.InsertStmt, outer *sqlRewriteScope) ([]string, error) {
	baseScope, err := c.rewriteWithClause(ins.WithClause, outer)
	if err != nil {
		return nil, err
	}
	for _, colNode := range ins.Cols {
		if rt := colNode.GetResTarget(); rt != nil {
			for _, ind := range rt.Indirection {
				if err := c.rewriteExprNode(ind, baseScope); err != nil {
					return nil, err
				}
			}
		}
	}
	if ins.SelectStmt != nil {
		if _, err := c.rewriteStatementNode(ins.SelectStmt, baseScope); err != nil {
			return nil, err
		}
	}
	targetScope := newSQLRewriteScope(baseScope)
	if err := c.addRangeVarToScope(ins.Relation, targetScope); err != nil {
		return nil, err
	}
	targetCols := slices.Clone(targetScope.orderedColumns)
	if ins.OnConflictClause != nil {
		if ins.OnConflictClause.Infer != nil {
			for _, elemNode := range ins.OnConflictClause.Infer.IndexElems {
				if elem := elemNode.GetIndexElem(); elem != nil {
					if err := c.rewriteExprNode(elem.Expr, targetScope); err != nil {
						return nil, err
					}
					continue
				}
				if err := c.rewriteExprNode(elemNode, targetScope); err != nil {
					return nil, err
				}
			}
			if err := c.rewriteExprNode(ins.OnConflictClause.Infer.WhereClause, targetScope); err != nil {
				return nil, err
			}
		}
		conflictScope := newSQLRewriteScope(targetScope)
		conflictScope.addAlias("excluded", targetCols)
		if err := c.rewriteAssignmentTargets(ins.OnConflictClause.TargetList, conflictScope); err != nil {
			return nil, err
		}
		if err := c.rewriteExprNode(ins.OnConflictClause.WhereClause, conflictScope); err != nil {
			return nil, err
		}
	}
	return c.rewriteReturningClause(ins.ReturningClause, targetScope, targetCols)
}

func (c *compiler) rewriteUpdateStmt(upd *zpgparse.UpdateStmt, outer *sqlRewriteScope) ([]string, error) {
	baseScope, err := c.rewriteWithClause(upd.WithClause, outer)
	if err != nil {
		return nil, err
	}
	targetScope := newSQLRewriteScope(baseScope)
	if err := c.addRangeVarToScope(upd.Relation, targetScope); err != nil {
		return nil, err
	}
	targetCols := slices.Clone(targetScope.orderedColumns)
	fromScope := newSQLRewriteScope(baseScope)
	for _, fromNode := range upd.FromClause {
		if err := c.rewriteFromItem(fromNode, fromScope, baseScope); err != nil {
			return nil, err
		}
	}
	updateScope := newSQLRewriteScope(baseScope)
	updateScope.mergeFrom(targetScope)
	updateScope.mergeFrom(fromScope)
	if err := c.rewriteAssignmentTargets(upd.TargetList, updateScope); err != nil {
		return nil, err
	}
	if err := c.rewriteExprNode(upd.WhereClause, updateScope); err != nil {
		return nil, err
	}
	return c.rewriteReturningClause(upd.ReturningClause, updateScope, targetCols)
}

func (c *compiler) rewriteDeleteStmt(del *zpgparse.DeleteStmt, outer *sqlRewriteScope) ([]string, error) {
	baseScope, err := c.rewriteWithClause(del.WithClause, outer)
	if err != nil {
		return nil, err
	}
	targetScope := newSQLRewriteScope(baseScope)
	if err := c.addRangeVarToScope(del.Relation, targetScope); err != nil {
		return nil, err
	}
	targetCols := slices.Clone(targetScope.orderedColumns)
	usingScope := newSQLRewriteScope(baseScope)
	for _, usingNode := range del.UsingClause {
		if err := c.rewriteFromItem(usingNode, usingScope, baseScope); err != nil {
			return nil, err
		}
	}
	deleteScope := newSQLRewriteScope(baseScope)
	deleteScope.mergeFrom(targetScope)
	deleteScope.mergeFrom(usingScope)
	if err := c.rewriteExprNode(del.WhereClause, deleteScope); err != nil {
		return nil, err
	}
	return c.rewriteReturningClause(del.ReturningClause, deleteScope, targetCols)
}

func (c *compiler) rewriteMergeStmt(merge *zpgparse.MergeStmt, outer *sqlRewriteScope) ([]string, error) {
	baseScope, err := c.rewriteWithClause(merge.WithClause, outer)
	if err != nil {
		return nil, err
	}
	targetScope := newSQLRewriteScope(baseScope)
	if err := c.addRangeVarToScope(merge.Relation, targetScope); err != nil {
		return nil, err
	}
	targetCols := slices.Clone(targetScope.orderedColumns)
	sourceScope := newSQLRewriteScope(baseScope)
	if merge.SourceRelation != nil {
		if err := c.rewriteFromItem(merge.SourceRelation, sourceScope, baseScope); err != nil {
			return nil, err
		}
	}
	mergeScope := newSQLRewriteScope(baseScope)
	mergeScope.mergeFrom(targetScope)
	mergeScope.mergeFrom(sourceScope)
	if err := c.rewriteExprNode(merge.JoinCondition, mergeScope); err != nil {
		return nil, err
	}
	for _, whenNode := range merge.MergeWhenClauses {
		when := whenNode.GetMergeWhenClause()
		if when == nil {
			if err := c.rewriteExprNode(whenNode, mergeScope); err != nil {
				return nil, err
			}
			continue
		}
		whenScope := mergeScope
		switch when.MatchKind {
		case zpgparse.MergeMatchKind_MERGE_WHEN_NOT_MATCHED_BY_TARGET:
			whenScope = sourceScope
		case zpgparse.MergeMatchKind_MERGE_WHEN_NOT_MATCHED_BY_SOURCE:
			whenScope = targetScope
		}
		if err := c.rewriteExprNode(when.Condition, whenScope); err != nil {
			return nil, err
		}
		if err := c.rewriteAssignmentTargets(when.TargetList, whenScope); err != nil {
			return nil, err
		}
		for _, value := range when.Values {
			if err := c.rewriteExprNode(value, whenScope); err != nil {
				return nil, err
			}
		}
	}
	return c.rewriteReturningClause(merge.ReturningClause, mergeScope, targetCols)
}

func (c *compiler) rewriteAssignmentTargets(targets []*zpgparse.Node, scope *sqlRewriteScope) error {
	for _, targetNode := range targets {
		if rt := targetNode.GetResTarget(); rt != nil {
			if err := c.rewriteExprNode(rt.Val, scope); err != nil {
				return err
			}
			for _, ind := range rt.Indirection {
				if err := c.rewriteExprNode(ind, scope); err != nil {
					return err
				}
			}
			continue
		}
		if err := c.rewriteExprNode(targetNode, scope); err != nil {
			return err
		}
	}
	return nil
}

func (c *compiler) rewriteReturningClause(ret *zpgparse.ReturningClause, scope *sqlRewriteScope, targetCols []string) ([]string, error) {
	if ret == nil {
		return nil, nil
	}
	retScope := newSQLRewriteScope(scope)
	retScope.orderedColumns = slices.Clone(scope.orderedColumns)
	oldAlias, newAlias := "old", "new"
	for _, optNode := range ret.Options {
		opt := optNode.GetReturningOption()
		if opt == nil || opt.Value == "" {
			continue
		}
		switch opt.Option {
		case zpgparse.ReturningOptionKind_RETURNING_OPTION_OLD:
			oldAlias = opt.Value
		case zpgparse.ReturningOptionKind_RETURNING_OPTION_NEW:
			newAlias = opt.Value
		}
	}
	retScope.aliases = map[string]struct{}{oldAlias: {}, newAlias: {}}
	if len(targetCols) != 0 {
		retScope.aliasColumns = map[string][]string{
			oldAlias: slices.Clone(targetCols),
			newAlias: slices.Clone(targetCols),
		}
	}
	var outCols []string
	for _, exprNode := range ret.Exprs {
		rt := exprNode.GetResTarget()
		if rt == nil {
			if err := c.rewriteExprNode(exprNode, retScope); err != nil {
				return nil, err
			}
			continue
		}
		if err := c.rewriteExprNode(rt.Val, retScope); err != nil {
			return nil, err
		}
		for _, ind := range rt.Indirection {
			if err := c.rewriteExprNode(ind, retScope); err != nil {
				return nil, err
			}
		}
		outCols = append(outCols, selectTargetOutputColumns(rt, retScope)...)
	}
	return outCols, nil
}

func (c *compiler) rewriteSortClause(sortClause []*zpgparse.Node, scope *sqlRewriteScope, outputAliases map[string]struct{}) error {
	for _, item := range sortClause {
		if sb := item.GetSortBy(); sb != nil {
			if name, ok := bareColumnRefName(sb.Node); ok {
				if _, isAlias := outputAliases[name]; isAlias {
					continue
				}
			}
			if err := c.rewriteExprNode(sb.Node, scope); err != nil {
				return err
			}
			continue
		}
		if err := c.rewriteExprNode(item, scope); err != nil {
			return err
		}
	}
	return nil
}

func (c *compiler) rewriteFromItem(node *zpgparse.Node, scope *sqlRewriteScope, outer *sqlRewriteScope) error {
	if node == nil {
		return nil
	}
	switch {
	case node.GetRangeVar() != nil:
		return c.addRangeVarToScope(node.GetRangeVar(), scope)
	case node.GetRangeSubselect() != nil:
		sub := node.GetRangeSubselect()
		subParent := outer
		if sub.Lateral {
			subParent = scope
		}
		outCols, err := c.rewriteStatementNode(sub.Subquery, subParent)
		if err != nil {
			return err
		}
		alias := ""
		if sub.Alias != nil {
			alias = sub.Alias.Aliasname
		}
		scope.addAlias(alias, applyColumnAliases(outCols, sub.Alias))
		return nil
	case node.GetJoinExpr() != nil:
		join := node.GetJoinExpr()
		joinScope := newSQLRewriteScope(outer)
		if err := c.rewriteFromItem(join.Larg, joinScope, outer); err != nil {
			return err
		}
		if err := c.rewriteFromItem(join.Rarg, joinScope, outer); err != nil {
			return err
		}
		if join.JoinUsingAlias != nil && join.JoinUsingAlias.Aliasname != "" {
			var usingCols []string
			for _, u := range join.UsingClause {
				if name := u.GetString_(); name != nil {
					usingCols = append(usingCols, name.Sval)
				}
			}
			joinScope.addAlias(join.JoinUsingAlias.Aliasname, usingCols)
		}
		if err := c.rewriteExprNode(join.Quals, joinScope); err != nil {
			return err
		}
		if join.Alias != nil && join.Alias.Aliasname != "" {
			scope.addAlias(join.Alias.Aliasname, applyColumnAliases(joinScope.orderedColumns, join.Alias))
		} else {
			scope.mergeFrom(joinScope)
		}
		return nil
	case node.GetRangeFunction() != nil:
		rf := node.GetRangeFunction()
		var cols []string
		defaultAlias := ""
		hasInnerColDef := false
		allScalar := true
		for _, fnEntry := range rf.Functions {
			var fnExpr *zpgparse.Node
			var colDefList *zpgparse.List
			if pair := fnEntry.GetList(); pair != nil {
				if len(pair.Items) > 0 {
					fnExpr = pair.Items[0]
				}
				if len(pair.Items) > 1 {
					colDefList = pair.Items[1].GetList()
				}
			} else {
				fnExpr = fnEntry
			}
			if err := c.rewriteExprNode(fnExpr, scope); err != nil {
				return err
			}
			if colDefList != nil && len(colDefList.Items) > 0 {
				hasInnerColDef = true
				allScalar = false
				for _, defNode := range colDefList.Items {
					if def := defNode.GetColumnDef(); def != nil && def.Colname != "" {
						cols = append(cols, def.Colname)
					}
				}
			} else if fn := fnExpr.GetFuncCall(); fn != nil && len(fn.Funcname) > 0 {
				fnCols, isScalar, fnErr := c.resolveRangeFunctionColumns(fn)
				if fnErr != nil {
					return fnErr
				}
				if !isScalar {
					allScalar = false
				}
				cols = append(cols, fnCols...)
				if len(rf.Functions) == 1 {
					if name := fn.Funcname[len(fn.Funcname)-1].GetString_(); name != nil && name.Sval != "" {
						defaultAlias = name.Sval
					}
				}
			}
		}
		for _, defNode := range rf.Coldeflist {
			if def := defNode.GetColumnDef(); def != nil && def.Colname != "" {
				cols = append(cols, def.Colname)
			}
		}
		if len(rf.Functions) == 1 && len(rf.Coldeflist) == 0 && !hasInnerColDef && allScalar && rf.Alias != nil && rf.Alias.Aliasname != "" && len(rf.Alias.Colnames) == 0 && len(cols) == 1 {
			cols[0] = rf.Alias.Aliasname
		}
		if rf.Ordinality {
			cols = append(cols, "ordinality")
		}
		alias := defaultAlias
		if rf.Alias != nil && rf.Alias.Aliasname != "" {
			alias = rf.Alias.Aliasname
		}
		scope.addAlias(alias, applyColumnAliases(cols, rf.Alias))
		return nil
	case node.GetRangeTableSample() != nil:
		rts := node.GetRangeTableSample()
		if err := c.rewriteFromItem(rts.Relation, scope, outer); err != nil {
			return err
		}
		for _, arg := range rts.Args {
			if err := c.rewriteExprNode(arg, outer); err != nil {
				return err
			}
		}
		return c.rewriteExprNode(rts.Repeatable, outer)
	case node.GetRangeTableFunc() != nil:
		rtf := node.GetRangeTableFunc()
		if err := c.rewriteExprNode(rtf.Docexpr, scope); err != nil {
			return err
		}
		if err := c.rewriteExprNode(rtf.Rowexpr, scope); err != nil {
			return err
		}
		for _, ns := range rtf.Namespaces {
			if err := c.rewriteExprNode(ns, scope); err != nil {
				return err
			}
		}
		var cols []string
		for _, colNode := range rtf.Columns {
			if col := colNode.GetRangeTableFuncCol(); col != nil {
				if col.Colname != "" {
					cols = append(cols, col.Colname)
				}
				if err := c.rewriteExprNode(col.Colexpr, scope); err != nil {
					return err
				}
				if err := c.rewriteExprNode(col.Coldefexpr, scope); err != nil {
					return err
				}
			}
		}
		alias := ""
		if rtf.Alias != nil {
			alias = rtf.Alias.Aliasname
		}
		scope.addAlias(alias, applyColumnAliases(cols, rtf.Alias))
		return nil
	case node.GetJsonTable() != nil:
		jt := node.GetJsonTable()
		if jt.ContextItem != nil {
			if err := c.rewriteExprMessage(jt.ContextItem.ProtoReflect(), scope); err != nil {
				return err
			}
		}
		for _, passing := range jt.Passing {
			if err := c.rewriteExprNode(passing, scope); err != nil {
				return err
			}
		}
		if jt.OnError != nil {
			if err := c.rewriteExprMessage(jt.OnError.ProtoReflect(), scope); err != nil {
				return err
			}
		}
		var cols []string
		if err := c.rewriteJsonTableColumns(jt.Columns, scope, &cols); err != nil {
			return err
		}
		alias := ""
		if jt.Alias != nil {
			alias = jt.Alias.Aliasname
		}
		scope.addAlias(alias, applyColumnAliases(cols, jt.Alias))
		return nil
	default:
		return c.rewriteExprNode(node, outer)
	}
}

func (c *compiler) rewriteJsonTableColumns(columns []*zpgparse.Node, scope *sqlRewriteScope, out *[]string) error {
	for _, colNode := range columns {
		col := colNode.GetJsonTableColumn()
		if col == nil {
			if err := c.rewriteExprNode(colNode, scope); err != nil {
				return err
			}
			continue
		}
		if col.Name != "" {
			*out = append(*out, col.Name)
		}
		if col.OnEmpty != nil {
			if err := c.rewriteExprMessage(col.OnEmpty.ProtoReflect(), scope); err != nil {
				return err
			}
		}
		if col.OnError != nil {
			if err := c.rewriteExprMessage(col.OnError.ProtoReflect(), scope); err != nil {
				return err
			}
		}
		if err := c.rewriteJsonTableColumns(col.Columns, scope, out); err != nil {
			return err
		}
	}
	return nil
}

func (c *compiler) addRangeVarToScope(rv *zpgparse.RangeVar, scope *sqlRewriteScope) error {
	if rv == nil {
		return nil
	}
	alias := rv.Relname
	if rv.Alias != nil && rv.Alias.Aliasname != "" {
		alias = rv.Alias.Aliasname
	}
	var cols []string
	var sysCols []string
	if rv.Schemaname == "" && rv.Catalogname == "" {
		if cteCols, ok := scope.lookupCTE(rv.Relname); ok {
			cols = cteCols
		} else {
			resolved, isTable, err := c.resolveRangeVarColumns(rv)
			if err != nil {
				return err
			}
			cols = resolved
			if isTable {
				sysCols = []string{"tableoid"}
			}
		}
	} else {
		resolved, isTable, err := c.resolveRangeVarColumns(rv)
		if err != nil {
			return err
		}
		cols = resolved
		if isTable {
			sysCols = []string{"tableoid"}
		}
	}
	cols = applyColumnAliases(cols, rv.Alias)
	scope.addAlias(alias, cols, sysCols...)
	return nil
}

func (c *compiler) resolveSearchPath(explicitSchema string) []string {
	if explicitSchema != "" {
		return []string{explicitSchema}
	}
	base := c.options.Bind.SearchPath
	hasCatalog := slices.Contains(base, "pg_catalog")
	path := make([]string, 0, len(base)+1)
	if !hasCatalog {
		path = append(path, "pg_catalog")
	}
	for _, entry := range base {
		if entry == "$user" {
			role := strings.TrimSpace(c.options.Bind.CurrentRole)
			if role == "" {
				continue
			}
			path = append(path, role)
			continue
		}
		path = append(path, entry)
	}
	return path
}

func (c *compiler) lookupCatalogRelationColumns(schema, name string) ([]string, bool) {
	if schema != "pg_catalog" && schema != "information_schema" {
		return nil, false
	}
	var rel catalogrel.Relation
	var ok bool
	if c.options.Bind.CatalogRelations != nil {
		rel, ok = c.options.Bind.CatalogRelations.Lookup(schema, name)
	} else {
		rel, ok = catalogrel.Lookup(schema, name)
	}
	if !ok {
		return nil, false
	}
	names := make([]string, len(rel.Columns))
	for i, col := range rel.Columns {
		names[i] = col.Name
	}
	return names, true
}

func (c *compiler) resolveRangeFunctionColumns(fn *zpgparse.FuncCall) ([]string, bool, error) {
	if fn == nil || len(fn.Funcname) == 0 {
		return nil, true, nil
	}
	var funcSchema, funcName string
	if len(fn.Funcname) >= 2 {
		if s := fn.Funcname[len(fn.Funcname)-2].GetString_(); s != nil {
			funcSchema = s.Sval
		}
	}
	if s := fn.Funcname[len(fn.Funcname)-1].GetString_(); s != nil {
		funcName = s.Sval
	}
	if funcName == "" {
		return nil, true, nil
	}
	argCount := len(fn.Args)
	path := c.resolveSearchPath(funcSchema)
	limits := c.descriptorLimits()
	if limits.MaxBytes == 0 {
		limits.MaxBytes = c.options.Limits.MaxProgramBytes
	}
	if limits.MaxItems <= 0 {
		limits.MaxItems = 4096
	}
	if limits.MaxDepth <= 0 {
		limits.MaxDepth = 64
	}
	for _, schema := range path {
		if schema == "pg_catalog" {
			if cols, scalar, found := lookupBuiltinRangeFunctionColumns(funcName, argCount); found {
				return cols, scalar, nil
			}
			if funcSchema == "pg_catalog" {
				return []string{funcName}, true, nil
			}
			continue
		}
		if c.snapshot == nil {
			continue
		}
		namespace, err := c.snapshot.Resolve(c.ctx, model.NamespaceName{Kind: model.ObjectSchema, Name: schema})
		if err != nil {
			if ctxErr := c.ctx.Err(); ctxErr != nil {
				return nil, true, ctxErr
			}
			continue
		}
		if namespace.Descriptor == nil {
			continue
		}
		var exactCols []string
		exactFound, exactScalar := false, true
		var fallbackCols []string
		fallbackFound, fallbackScalar := false, true
		err = c.snapshot.ScanNamespace(c.ctx, namespace.Descriptor.ID(), model.ObjectRoutine, func(published catalog.PublishedDescriptor) error {
			desc := published.Descriptor
			if desc == nil || desc.State() != model.StatePublic || desc.Name().Name != funcName {
				return nil
			}
			spec, specErr := desc.SpecWithin(c.ctx, limits)
			if specErr != nil {
				if ctxErr := c.ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				return nil
			}
			if spec.Routine == nil {
				return nil
			}
			cols, scalar, minIn, maxIn, variadic := routineOutputColumns(funcName, spec.Routine)
			arityMatch := argCount >= minIn && (variadic || argCount <= maxIn)
			if arityMatch {
				if !exactFound {
					exactFound, exactScalar = true, scalar
				} else if !scalar {
					exactScalar = false
				}
				for _, col := range cols {
					if col != "" && !slices.Contains(exactCols, col) {
						exactCols = append(exactCols, col)
					}
				}
			} else {
				if !fallbackFound {
					fallbackFound, fallbackScalar = true, scalar
				} else if !scalar {
					fallbackScalar = false
				}
				for _, col := range cols {
					if col != "" && !slices.Contains(fallbackCols, col) {
						fallbackCols = append(fallbackCols, col)
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, true, err
		}
		if exactFound {
			return exactCols, exactScalar, nil
		}
		if fallbackFound {
			return fallbackCols, fallbackScalar, nil
		}
	}
	return []string{funcName}, true, nil
}

func routineOutputColumns(funcName string, routine *model.RoutineMetadata) (cols []string, scalar bool, minIn, maxIn int, variadic bool) {
	if routine == nil {
		return []string{funcName}, true, 0, 0, false
	}
	var outCols []string
	hasOutParams := false
	for _, p := range routine.Parameters {
		switch p.Mode {
		case "", "in":
			maxIn++
			if p.Default == nil {
				minIn++
			}
		case "inout":
			maxIn++
			if p.Default == nil {
				minIn++
			}
			hasOutParams = true
			if p.Name != "" {
				outCols = append(outCols, p.Name)
			}
		case "variadic":
			variadic = true
			if p.Default == nil {
				minIn++
			}
		case "out", "table":
			hasOutParams = true
			if p.Name != "" {
				outCols = append(outCols, p.Name)
			}
		}
	}
	if hasOutParams {
		if len(outCols) == 0 {
			return []string{funcName}, false, minIn, maxIn, variadic
		}
		return outCols, false, minIn, maxIn, variadic
	}
	if routine.Result.Type.Storage == model.TypeComposite {
		if len(routine.Result.FieldNames) != 0 {
			return slices.Clone(routine.Result.FieldNames), false, minIn, maxIn, variadic
		}
		return []string{funcName}, false, minIn, maxIn, variadic
	}
	return []string{funcName}, true, minIn, maxIn, variadic
}

func lookupBuiltinRangeFunctionColumns(funcName string, argCount int) ([]string, bool, bool) {
	var exactCols []string
	exactFound, exactScalar := false, true
	var fallbackCols []string
	fallbackFound, fallbackScalar := false, true
	for sig := range builtin.SignaturesNamed(funcName) {
		var outCols []string
		isScalar := true
		minIn := int(sig.ArgumentCount)
		maxIn := int(sig.ArgumentCount)
		variadic := sig.Variadic != 0
		if params, ok := builtin.LookupFunctionParameters(sig.ID); ok {
			if params.ArgumentCount() > 0 {
				minIn = params.RequiredCount()
				maxIn = params.ArgumentCount()
			}
			if params.HasAllArgumentModes() {
				for i := range params.AllArgumentCount() {
					_, mode, name, valid := params.AllArgument(i)
					if !valid {
						continue
					}
					if mode == 'o' || mode == 't' || mode == 'b' {
						isScalar = false
						if name != "" {
							outCols = append(outCols, name)
						}
					}
				}
			}
		}
		if len(outCols) == 0 {
			outCols = []string{funcName}
		}
		arityMatch := argCount >= minIn && (variadic || argCount <= maxIn)
		if arityMatch {
			if !exactFound {
				exactFound, exactScalar = true, isScalar
			} else if !isScalar {
				exactScalar = false
			}
			for _, col := range outCols {
				if col != "" && !slices.Contains(exactCols, col) {
					exactCols = append(exactCols, col)
				}
			}
		} else {
			if !fallbackFound {
				fallbackFound, fallbackScalar = true, isScalar
			} else if !isScalar {
				fallbackScalar = false
			}
			for _, col := range outCols {
				if col != "" && !slices.Contains(fallbackCols, col) {
					fallbackCols = append(fallbackCols, col)
				}
			}
		}
	}
	if exactFound {
		return exactCols, exactScalar, true
	}
	if fallbackFound {
		return fallbackCols, fallbackScalar, true
	}
	return nil, true, false
}

func (c *compiler) resolveRangeVarColumns(rv *zpgparse.RangeVar) ([]string, bool, error) {
	if rv == nil || rv.Relname == "" {
		return nil, false, nil
	}
	path := c.resolveSearchPath(rv.Schemaname)
	limits := c.descriptorLimits()
	if limits.MaxBytes == 0 {
		limits.MaxBytes = c.options.Limits.MaxProgramBytes
	}
	if limits.MaxItems <= 0 {
		limits.MaxItems = 4096
	}
	if limits.MaxDepth <= 0 {
		limits.MaxDepth = 64
	}
	for _, schema := range path {
		if schema == "pg_catalog" || schema == "information_schema" {
			if cols, ok := c.lookupCatalogRelationColumns(schema, rv.Relname); ok {
				return cols, false, nil
			}
			if rv.Schemaname != "" {
				return nil, false, nil
			}
			continue
		}
		if c.snapshot == nil {
			continue
		}
		namespace, err := c.snapshot.Resolve(c.ctx, model.NamespaceName{Kind: model.ObjectSchema, Name: schema})
		if err != nil {
			if ctxErr := c.ctx.Err(); ctxErr != nil {
				return nil, false, ctxErr
			}
			continue
		}
		if namespace.Descriptor == nil {
			continue
		}
		for _, kind := range []model.ObjectKind{model.ObjectTable, model.ObjectView, model.ObjectMaterializedView} {
			published, err := c.snapshot.Resolve(c.ctx, model.NamespaceName{Parent: namespace.Descriptor.ID(), Kind: kind, Name: rv.Relname})
			if err != nil {
				if ctxErr := c.ctx.Err(); ctxErr != nil {
					return nil, false, ctxErr
				}
				continue
			}
			if published.Descriptor == nil || published.Descriptor.State() != model.StatePublic {
				continue
			}
			spec, err := published.Descriptor.SpecWithin(c.ctx, limits)
			if err != nil {
				if ctxErr := c.ctx.Err(); ctxErr != nil {
					return nil, false, ctxErr
				}
				return nil, false, nil
			}
			var columns []model.ColumnDescriptor
			switch kind {
			case model.ObjectTable:
				if spec.Table != nil {
					columns = spec.Table.Columns
				}
			case model.ObjectView, model.ObjectMaterializedView:
				if spec.View != nil {
					columns = spec.View.Columns
				}
			}
			names := make([]string, 0, len(columns))
			for _, candidate := range columns {
				if candidate.SystemIdentity || candidate.State != model.StatePublic {
					continue
				}
				names = append(names, candidate.Name)
			}
			return names, kind == model.ObjectTable, nil
		}
	}
	return nil, false, nil
}

func (c *compiler) rewriteExprNode(node *zpgparse.Node, scope *sqlRewriteScope) error {
	if node == nil {
		return nil
	}
	if err := c.ctx.Err(); err != nil {
		return err
	}
	if ref := node.GetParamRef(); ref != nil {
		number := c.parameterNumbers[int(ref.Number)]
		if ref.Number <= 0 || number == 0 {
			return sqlError("42P02", fmt.Sprintf("there is no parameter $%d", ref.Number), nil)
		}
		ref.Number = int32(number)
		return nil
	}
	if ref := node.GetColumnRef(); ref != nil {
		switch len(ref.Fields) {
		case 1:
			if name := ref.Fields[0].GetString_(); name != nil {
				if !scope.hasColumn(name.Sval) && !scope.hasAlias(name.Sval) {
					if number := c.parameterMap[name.Sval]; number != 0 {
						node.Node = &zpgparse.Node_ParamRef{ParamRef: &zpgparse.ParamRef{Number: int32(number), Location: ref.Location}}
					}
				}
			}
		case 2:
			qual := ref.Fields[0].GetString_()
			if qual != nil && !scope.hasAlias(qual.Sval) {
				if field := ref.Fields[1].GetString_(); field != nil && c.routineName != "" && qual.Sval == c.routineName {
					if number := c.parameterMap[field.Sval]; number != 0 {
						node.Node = &zpgparse.Node_ParamRef{ParamRef: &zpgparse.ParamRef{Number: int32(number), Location: ref.Location}}
						return nil
					}
				}
				if number := c.parameterMap[qual.Sval]; number != 0 && c.isCompositeDatum(number-1) {
					node.Node = &zpgparse.Node_AIndirection{AIndirection: &zpgparse.A_Indirection{
						Arg:         &zpgparse.Node{Node: &zpgparse.Node_ParamRef{ParamRef: &zpgparse.ParamRef{Number: int32(number), Location: ref.Location}}},
						Indirection: ref.Fields[1:],
					}}
				}
			}
		default:
			if len(ref.Fields) >= 3 {
				qual := ref.Fields[0].GetString_()
				if qual != nil && !scope.hasAlias(qual.Sval) {
					if param := ref.Fields[1].GetString_(); param != nil && c.routineName != "" && qual.Sval == c.routineName {
						if number := c.parameterMap[param.Sval]; number != 0 && c.isCompositeDatum(number-1) {
							node.Node = &zpgparse.Node_AIndirection{AIndirection: &zpgparse.A_Indirection{
								Arg:         &zpgparse.Node{Node: &zpgparse.Node_ParamRef{ParamRef: &zpgparse.ParamRef{Number: int32(number), Location: ref.Location}}},
								Indirection: ref.Fields[2:],
							}}
							return nil
						}
					}
					if number := c.parameterMap[qual.Sval]; number != 0 && c.isCompositeDatum(number-1) {
						node.Node = &zpgparse.Node_AIndirection{AIndirection: &zpgparse.A_Indirection{
							Arg:         &zpgparse.Node{Node: &zpgparse.Node_ParamRef{ParamRef: &zpgparse.ParamRef{Number: int32(number), Location: ref.Location}}},
							Indirection: ref.Fields[1:],
						}}
					}
				}
			}
		}
		return nil
	}
	if sub := node.GetSubLink(); sub != nil {
		if err := c.rewriteExprNode(sub.Testexpr, scope); err != nil {
			return err
		}
		if sub.Subselect != nil {
			if _, err := c.rewriteStatementNode(sub.Subselect, scope); err != nil {
				return err
			}
		}
		return nil
	}
	switch {
	case node.GetSelectStmt() != nil,
		node.GetInsertStmt() != nil,
		node.GetUpdateStmt() != nil,
		node.GetDeleteStmt() != nil,
		node.GetMergeStmt() != nil:
		_, err := c.rewriteStatementNode(node, scope)
		return err
	}
	return c.rewriteExprMessage(node.ProtoReflect(), scope)
}

func (c *compiler) rewriteExprMessage(message protoreflect.Message, scope *sqlRewriteScope) error {
	if message == nil || !message.IsValid() {
		return nil
	}
	fields := message.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		if field.IsMap() || (field.Kind() != protoreflect.MessageKind && field.Kind() != protoreflect.GroupKind) {
			continue
		}
		if field.IsList() {
			list := message.Get(field).List()
			for j := range list.Len() {
				child := list.Get(j).Message()
				if node, ok := child.Interface().(*zpgparse.Node); ok {
					if err := c.rewriteExprNode(node, scope); err != nil {
						return err
					}
				} else if err := c.rewriteExprMessage(child, scope); err != nil {
					return err
				}
			}
		} else if message.Has(field) {
			child := message.Get(field).Message()
			if node, ok := child.Interface().(*zpgparse.Node); ok {
				if err := c.rewriteExprNode(node, scope); err != nil {
					return err
				}
			} else if err := c.rewriteExprMessage(child, scope); err != nil {
				return err
			}
		}
	}
	return nil
}

func applyColumnAliases(base []string, alias *zpgparse.Alias) []string {
	if alias == nil || len(alias.Colnames) == 0 {
		return slices.Clone(base)
	}
	n := max(len(base), len(alias.Colnames))
	result := make([]string, n)
	copy(result, base)
	for i, node := range alias.Colnames {
		if name := node.GetString_(); name != nil {
			result[i] = name.Sval
		}
	}
	return result
}

func (s *sqlRewriteScope) lookupAliasColumns(alias string) []string {
	for cur := s; cur != nil; cur = cur.parent {
		if cols, ok := cur.aliasColumns[alias]; ok {
			return cols
		}
	}
	return nil
}

func selectTargetOutputColumns(rt *zpgparse.ResTarget, scope *sqlRewriteScope) []string {
	if rt == nil {
		return nil
	}
	if rt.Name != "" {
		return []string{rt.Name}
	}
	if ref := rt.Val.GetColumnRef(); ref != nil && len(ref.Fields) > 0 {
		if ref.Fields[len(ref.Fields)-1].GetAStar() != nil {
			if len(ref.Fields) == 1 {
				return slices.Clone(scope.orderedColumns)
			}
			if qual := ref.Fields[0].GetString_(); qual != nil {
				return slices.Clone(scope.lookupAliasColumns(qual.Sval))
			}
			return nil
		}
		if name := ref.Fields[len(ref.Fields)-1].GetString_(); name != nil {
			return []string{name.Sval}
		}
	}
	if fn := rt.Val.GetFuncCall(); fn != nil && len(fn.Funcname) > 0 {
		if name := fn.Funcname[len(fn.Funcname)-1].GetString_(); name != nil {
			return []string{name.Sval}
		}
	}
	return []string{""}
}

func bareColumnRefName(node *zpgparse.Node) (string, bool) {
	if node == nil {
		return "", false
	}
	ref := node.GetColumnRef()
	if ref == nil || len(ref.Fields) != 1 {
		return "", false
	}
	name := ref.Fields[0].GetString_()
	if name == nil {
		return "", false
	}
	return name.Sval, true
}

func aliasSet(names []string) map[string]struct{} {
	if len(names) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name != "" {
			set[name] = struct{}{}
		}
	}
	return set
}

func (c *compiler) compileStatements(source []zpgparse.PLpgSQLStatement, depth int) ([]statement, error) {
	if depth > c.options.Limits.MaxDepth {
		return nil, ErrLimit
	}
	result := make([]statement, 0, len(source))
	for _, raw := range source {
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
		stmt, err := c.compileStatement(raw, depth)
		if err != nil {
			return nil, err
		}
		result = append(result, stmt)
	}
	return result, nil
}

func (c *compiler) compileStatement(raw zpgparse.PLpgSQLStatement, depth int) (statement, error) {
	var result statement
	var err error
	switch source := raw.(type) {
	case *zpgparse.PLpgSQLBlock:
		result = statement{Kind: stmtBlock, Line: source.Line, Label: source.Label}
		result.Body, err = c.compileStatements(source.Body, depth+1)
		for _, handler := range source.Exceptions {
			body, compileErr := c.compileStatements(handler.Action, depth+1)
			if compileErr != nil {
				return result, compileErr
			}
			result.Exceptions = append(result.Exceptions, exceptionHandler{Conditions: slices.Clone(handler.Conditions), Body: body})
		}
	case *zpgparse.PLpgSQLAssign:
		result = statement{Kind: stmtAssign, Line: source.Line, Target: source.Varno + 1}
		result.Query, err = c.addExpression(source.Expr)
	case *zpgparse.PLpgSQLIf:
		result = statement{Kind: stmtIf, Line: source.Line}
		result.Query, err = c.addExpression(source.Cond)
		if err == nil {
			result.Body, err = c.compileStatements(source.Then, depth+1)
		}
		for _, sourceBranch := range source.Elsifs {
			query, compileErr := c.addExpression(sourceBranch.Cond)
			if compileErr != nil {
				return result, compileErr
			}
			body, compileErr := c.compileStatements(sourceBranch.Body, depth+1)
			if compileErr != nil {
				return result, compileErr
			}
			result.Branches = append(result.Branches, branch{Query: query, Body: body})
		}
		if err == nil {
			result.Else, err = c.compileStatements(source.Else, depth+1)
		}
	case *zpgparse.PLpgSQLCase:
		result = statement{Kind: stmtCase, Line: source.Line, Strict: source.HaveElse}
		if source.Test != nil {
			result.Target = source.Varno + 1
			var testLayout model.TypeLayout
			var hasLayout bool
			result.Query, testLayout, hasLayout, err = c.addExpressionWithLayout(source.Test)
			if err != nil {
				return result, err
			}
			if hasLayout && source.Varno >= 0 && source.Varno < len(c.encoding.Datums) && testLayout.ValidateDeclaredLayout() == nil {
				c.encoding.Datums[source.Varno].Layout = testLayout
				if len(testLayout.FieldNames) != 0 && len(testLayout.FieldNames) == len(testLayout.Children) {
					c.encoding.Datums[source.Varno].FieldNames = slices.Clone(testLayout.FieldNames)
				}
			}
		}
		for _, sourceBranch := range source.Whens {
			query, compileErr := c.addExpression(sourceBranch.Expr)
			if compileErr != nil {
				return result, compileErr
			}
			body, compileErr := c.compileStatements(sourceBranch.Body, depth+1)
			if compileErr != nil {
				return result, compileErr
			}
			result.Branches = append(result.Branches, branch{Query: query, Body: body})
		}
		result.Else, err = c.compileStatements(source.Else, depth+1)
	case *zpgparse.PLpgSQLLoop:
		target := source.Varno
		if source.Var != nil {
			target = source.Var.Number
		}
		cursor := 0
		if source.Kind == "forc" {
			cursor = source.Curvar + 1
		}
		result = statement{Kind: stmtLoop, Line: source.Line, Label: source.Label, LoopKind: source.Kind, Target: target + 1, Cursor: cursor, Reverse: source.Reverse, Slice: source.Slice}
		for _, expression := range []*zpgparse.PLpgSQLExpression{source.Cond, source.Lower, source.Upper, source.Step, source.Query, source.Argquery} {
			if expression == nil {
				result.Parameters = append(result.Parameters, 0)
				continue
			}
			query, compileErr := c.addExpression(expression)
			if compileErr != nil {
				return result, compileErr
			}
			result.Parameters = append(result.Parameters, query)
		}
		for _, parameter := range source.Params {
			query, compileErr := c.addExpression(parameter)
			if compileErr != nil {
				return result, compileErr
			}
			result.Using = append(result.Using, query)
		}
		result.Body, err = c.compileStatements(source.Body, depth+1)
	case *zpgparse.PLpgSQLExit:
		kind := stmtContinue
		if source.IsExit {
			kind = stmtExit
		}
		result = statement{Kind: kind, Line: source.Line, Label: source.Label}
		if source.Cond != nil {
			result.Query, err = c.addExpression(source.Cond)
		}
	case *zpgparse.PLpgSQLReturn:
		kind := stmtReturn
		if source.Kind == "return_next" {
			kind = stmtReturnNext
		} else if source.Kind == "return_query" {
			kind = stmtReturnQuery
		}
		result = statement{Kind: kind, Line: source.Line}
		if source.Retvarno >= 0 {
			result.Target = source.Retvarno + 1
		}
		if source.Expr != nil {
			result.Query, err = c.addExpression(source.Expr)
		} else if source.Query != nil {
			result.Query, err = c.addExpression(source.Query)
		} else if source.Dynquery != nil {
			result.Auxiliary, err = c.addExpression(source.Dynquery)
		}
		for _, parameter := range source.Params {
			query, compileErr := c.addExpression(parameter)
			if compileErr != nil {
				return result, compileErr
			}
			result.Parameters = append(result.Parameters, query)
		}
	case *zpgparse.PLpgSQLExecute:
		result = statement{Kind: stmtExecute, Line: source.Line, Target: datumNumber(source.Target), Strict: source.Strict, SetsFound: plpgsqlExecuteSetsFound(source)}
		if source.Dynamic {
			result.Auxiliary, err = c.addExpression(source.Query)
		} else {
			result.Query, err = c.addExpression(source.Query)
			if source.Query != nil && source.Query.SQL != nil && len(source.Query.SQL.Stmts) == 1 && source.Query.SQL.Stmts[0].Stmt.GetDoStmt() != nil {
				result.Kind = stmtCall
			}
		}
		for _, parameter := range source.Params {
			query, compileErr := c.addExpression(parameter)
			if compileErr != nil {
				return result, compileErr
			}
			result.Parameters = append(result.Parameters, query)
		}
	case *zpgparse.PLpgSQLPerform:
		result = statement{Kind: stmtPerform, Line: source.Line}
		result.Query, err = c.addExpression(source.Expr)
	case *zpgparse.PLpgSQLCall:
		result = statement{Kind: stmtCall, Line: source.Line, Target: datumNumber(source.Target)}
		result.Query, err = c.addExpression(source.Expr)
	case *zpgparse.PLpgSQLRaise:
		result = statement{Kind: stmtRaise, Line: source.Line, Level: source.Level, Condition: source.Condition}
		if source.Message != nil {
			result.Message = *source.Message
		}
		for _, parameter := range source.Params {
			query, compileErr := c.addExpression(parameter)
			if compileErr != nil {
				return result, compileErr
			}
			result.Parameters = append(result.Parameters, query)
		}
		for _, option := range source.Options {
			query, compileErr := c.addExpression(option.Expr)
			if compileErr != nil {
				return result, compileErr
			}
			result.Parameters = append(result.Parameters, query)
			result.OptionKinds = append(result.OptionKinds, option.Kind)
		}
	case *zpgparse.PLpgSQLAssert:
		result = statement{Kind: stmtAssert, Line: source.Line}
		result.Query, err = c.addExpression(source.Cond)
		if err == nil && source.Message != nil {
			result.Auxiliary, err = c.addExpression(source.Message)
		}
	case *zpgparse.PLpgSQLGetDiagnostics:
		result = statement{Kind: stmtGetDiagnostics, Line: source.Line, Stacked: source.Stacked}
		for _, item := range source.Items {
			result.Diagnostics = append(result.Diagnostics, diagnostic{Kind: item.Kind, Target: item.Target + 1})
		}
	case *zpgparse.PLpgSQLOpen:
		result = statement{Kind: stmtOpen, Line: source.Line, Target: source.Curvar + 1, CursorOptions: source.Options}
		if source.Args != nil {
			result.Argument, err = c.addExpression(source.Args)
		}
		if err == nil && source.Query != nil {
			result.Query, err = c.addExpression(source.Query)
		}
		if err == nil && source.Dynamic != nil {
			result.Auxiliary, err = c.addExpression(source.Dynamic)
		}
		if err == nil {
			for _, parameter := range source.Params {
				query, compileErr := c.addExpression(parameter)
				if compileErr != nil {
					return result, compileErr
				}
				result.Parameters = append(result.Parameters, query)
			}
		}
	case *zpgparse.PLpgSQLFetch:
		result = statement{Kind: stmtFetch, Line: source.Line, Target: datumNumber(source.Target), Cursor: source.Curvar + 1, Direction: source.Direction, Count: source.Count, Move: source.Move}
		if source.Expr != nil {
			result.Query, err = c.addExpression(source.Expr)
		}
	case *zpgparse.PLpgSQLClose:
		result = statement{Kind: stmtClose, Line: source.Line, Cursor: source.Curvar + 1}
	case *zpgparse.PLpgSQLTransaction:
		result = statement{Kind: stmtTransaction, Line: source.Line, Rollback: source.Rollback, Chain: source.Chain}
	default:
		return result, ErrInvalidProgram
	}
	return result, err
}

func datumNumber(value *zpgparse.PLpgSQLDatum) int {
	if value == nil {
		return 0
	}
	return value.Number + 1
}

func plpgsqlExecuteSetsFound(source *zpgparse.PLpgSQLExecute) bool {
	if source == nil || source.Dynamic {
		return false
	}
	if source.Into {
		return true
	}
	if source.Query == nil || source.Query.SQL == nil || len(source.Query.SQL.Stmts) != 1 {
		return false
	}
	node := source.Query.SQL.Stmts[0].Stmt
	return node.GetInsertStmt() != nil || node.GetUpdateStmt() != nil || node.GetDeleteStmt() != nil || node.GetMergeStmt() != nil
}
