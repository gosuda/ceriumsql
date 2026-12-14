package bind

import (
	"context"
	"errors"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

type ws5Snapshot struct {
	descriptors []*model.Descriptor
}

func (s ws5Snapshot) Timestamp() model.Timestamp { return 1 }

func (s ws5Snapshot) Descriptor(ctx context.Context, id model.ObjectID) (catalog.PublishedDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return catalog.PublishedDescriptor{}, err
	}
	for _, d := range s.descriptors {
		if d.ID() == id {
			return catalog.PublishedDescriptor{Descriptor: d}, nil
		}
	}
	return catalog.PublishedDescriptor{}, catalog.ErrUnknownObject
}

func (s ws5Snapshot) Resolve(ctx context.Context, name model.NamespaceName) (catalog.PublishedDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return catalog.PublishedDescriptor{}, err
	}
	for _, d := range s.descriptors {
		if d.Name() == name {
			return catalog.PublishedDescriptor{Descriptor: d}, nil
		}
	}
	return catalog.PublishedDescriptor{}, catalog.ErrUnknownObject
}

func (s ws5Snapshot) ScanNamespace(ctx context.Context, parent model.ObjectID, kind model.ObjectKind, visit func(catalog.PublishedDescriptor) error) error {
	for _, d := range s.descriptors {
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.Name().Parent == parent && d.Kind() == kind {
			if err := visit(catalog.PublishedDescriptor{Descriptor: d}); err != nil {
				return err
			}
		}
	}
	return nil
}

type ws5IdentityAlloc struct {
	nextID  model.ObjectID
	nextOID model.OID
}

func (a *ws5IdentityAlloc) AllocateDeclarationIdentity(context.Context) (model.ObjectID, model.OID, error) {
	a.nextID++
	a.nextOID++
	return a.nextID, a.nextOID, nil
}

func ws5Desc(t *testing.T, spec model.DescriptorSpec) *model.Descriptor {
	t.Helper()
	d, err := model.NewDescriptor(t.Context(), spec, model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 1024, MaxDepth: 32})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func ws5BindOptions(sql string, role string) Options {
	return Options{
		SearchPath:       []string{"public"},
		CurrentRole:      role,
		Collation:        950,
		DefaultCollation: 950,
		Limits:           ir.Limits{MaxNodes: 10000, MaxOperands: 20000, MaxSlots: 10000, MaxDepth: 100, MaxBytes: 16 << 20, SourceBytes: uint32(len(sql))},
	}
}

func ws5DeclOptions(sql string, role string, alloc *ws5IdentityAlloc) CreateDeclarationOptions {
	return CreateDeclarationOptions{
		Bind:        ws5BindOptions(sql, role),
		Descriptors: model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 1024, MaxDepth: 32},
		Identities:  alloc,
		Owner:       1,
		Physical:    model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
	}
}

func ws5RequireSQLSTATE(t *testing.T, err error, code string) {
	t.Helper()
	var sqlErr *model.Error
	if !errors.As(err, &sqlErr) || sqlErr.Code != code {
		t.Fatalf("error = %v, want SQLSTATE %s", err, code)
	}
}

func ws5PublicSchema(t *testing.T) *model.Descriptor {
	t.Helper()
	return ws5Desc(t, model.DescriptorSpec{
		ID: 10, OID: 2200, Version: 1, State: model.StatePublic,
		Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "public"},
		Schema: &model.SchemaMetadata{Owner: 1, ACL: []model.PrivilegeGrant{{Grantee: "public", Privileges: model.PrivilegeUsage | model.PrivilegeCreate, Grantor: ""}}},
	})
}

func ws5RoleDesc(t *testing.T, id model.ObjectID, oid model.OID, name string, meta model.RoleMetadata) *model.Descriptor {
	t.Helper()
	return ws5Desc(t, model.DescriptorSpec{
		ID: id, OID: oid, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Kind: model.ObjectRole, Name: name},
		Role: &meta,
	})
}

func TestCheckSetSessionAuthorizationForCaller(t *testing.T) {
	snap := ws5Snapshot{descriptors: []*model.Descriptor{
		ws5RoleDesc(t, 1, 10001, "admin", model.RoleMetadata{Superuser: true, CanLogin: true}),
		ws5RoleDesc(t, 2, 10002, "alice", model.RoleMetadata{CanLogin: true}),
		ws5RoleDesc(t, 3, 10003, "bob", model.RoleMetadata{CanLogin: true}),
	}}

	// Non-superuser alice cannot switch to bob or probe nonexistent roles.
	_, err := CheckSetSessionAuthorizationForCaller(t.Context(), snap, "alice", "bob", 1024)
	ws5RequireSQLSTATE(t, err, "42501")
	_, err = CheckSetSessionAuthorizationForCaller(t.Context(), snap, "alice", "does_not_exist", 1024)
	ws5RequireSQLSTATE(t, err, "42501")

	// Non-superuser alice can switch to self or reset to DEFAULT / "".
	got, err := CheckSetSessionAuthorizationForCaller(t.Context(), snap, "alice", "alice", 1024)
	if err != nil || got != "alice" {
		t.Fatalf("alice->alice = %q, %v; want alice, nil", got, err)
	}
	got, err = CheckSetSessionAuthorizationForCaller(t.Context(), snap, "alice", "default", 1024)
	if err != nil || got != "" {
		t.Fatalf("alice->default = %q, %v; want \"\", nil", got, err)
	}

	// Superuser (explicit admin or built-in "") can switch to bob.
	got, err = CheckSetSessionAuthorizationForCaller(t.Context(), snap, "admin", "bob", 1024)
	if err != nil || got != "bob" {
		t.Fatalf("admin->bob = %q, %v; want bob, nil", got, err)
	}
	got, err = CheckSetSessionAuthorizationForCaller(t.Context(), snap, "", "bob", 1024)
	if err != nil || got != "bob" {
		t.Fatalf("default-superuser->bob = %q, %v; want bob, nil", got, err)
	}
}

func TestColumnLevelGrantRevokeRejected(t *testing.T) {
	int4 := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	snap := ws5Snapshot{descriptors: []*model.Descriptor{
		ws5PublicSchema(t),
		ws5RoleDesc(t, 2, 10002, "bob", model.RoleMetadata{CanLogin: true}),
		ws5Desc(t, model.DescriptorSpec{
			ID: 100, OID: 10100, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "secrets"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Table: &model.TableMetadata{
				Owner: 1, Persistence: "p", ColumnIDHighWatermark: 2,
				Columns: []model.ColumnDescriptor{
					{ID: 1, Name: "public_col", State: model.StatePublic, Layout: int4},
					{ID: 2, Name: "secret_col", State: model.StatePublic, Layout: int4},
				},
				PrimaryKey: []model.KeyElement{{Column: 1, Type: int4.Type}},
			},
		}),
	}}

	for _, sql := range []string{
		`GRANT SELECT (public_col) ON public.secrets TO bob`,
		`REVOKE SELECT (public_col) ON public.secrets FROM bob`,
	} {
		t.Run(sql, func(t *testing.T) {
			parsed, err := zpgparse.Parse(sql)
			if err != nil {
				t.Fatal(err)
			}
			_, handled, err := BindObjectCommand(t.Context(), parsed.Stmts[0].Stmt, snap, ws5DeclOptions(sql, "", &ws5IdentityAlloc{nextID: 200, nextOID: 20000}))
			if !handled {
				t.Fatalf("expected BindObjectCommand to handle %s", sql)
			}
			ws5RequireSQLSTATE(t, err, "0A000")
		})
	}
}

func TestDefinerSearchPathAndViewASTQualification(t *testing.T) {
	if got := definerSearchPath([]string{"pg_temp", "pg_temp_3", "pg_catalog", "attacker_schema", "public"}, false); len(got) != 0 {
		t.Fatalf("definerSearchPath(allowTemp=false) = %v, want empty", got)
	}
	if got := definerSearchPath([]string{"pg_temp_3", "pg_catalog", "attacker_schema", "public"}, true); !slices.Equal(got, []string{"pg_temp_3"}) {
		t.Fatalf("definerSearchPath(allowTemp=true) = %v, want [pg_temp_3]", got)
	}

	int4 := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	boolLayout := model.TypeLayout{Type: model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}}
	alloc := &ws5IdentityAlloc{nextID: 200, nextOID: 20000}

	attackerSchema := ws5Desc(t, model.DescriptorSpec{
		ID: 11, OID: 2201, Version: 1, State: model.StatePublic,
		Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "attacker_schema"},
		Schema: &model.SchemaMetadata{Owner: 1, ACL: []model.PrivilegeGrant{{Grantee: "public", Privileges: model.PrivilegeUsage, Grantor: ""}}},
	})
	evilEqFn := ws5Desc(t, model.DescriptorSpec{
		ID: 120, OID: 10120, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 11, Kind: model.ObjectRoutine, Name: "evil_eq"},
		Routine: &model.RoutineMetadata{
			Owner: 1, LanguageOID: 13563, Language: "plpgsql", Volatility: "immutable", Parallel: "safe", Cost: 100,
			Parameters: []model.RoutineParameter{{Name: "a", Layout: int4, Mode: "in"}, {Name: "b", Layout: int4, Mode: "in"}},
			Result:     boolLayout,
			Body:       model.ExpressionDefinition{SemanticVersion: 1, SQL: "BEGIN RETURN true; END;"},
		},
	})
	evilEqOp := ws5Desc(t, model.DescriptorSpec{
		ID: 121, OID: 10121, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 11, Kind: model.ObjectOperator, Name: "="},
		Operator: &model.OperatorMetadata{
			Owner: 1, Name: "=", Left: int4, Right: int4, Result: boolLayout, Function: model.FunctionID(evilEqFn.OID()),
		},
	})
	tableDesc := ws5Desc(t, model.DescriptorSpec{
		ID: 100, OID: 10100, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "items"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 1, Persistence: "p", RowSecurity: true, ColumnIDHighWatermark: 1,
			Columns:    []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: int4}},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: int4.Type}},
			ACL:        []model.PrivilegeGrant{{Grantee: "bob", Privileges: model.PrivilegeSelect, Grantor: ""}},
		},
	})
	snap := ws5Snapshot{descriptors: []*model.Descriptor{
		ws5PublicSchema(t),
		attackerSchema,
		ws5RoleDesc(t, 2, 10002, "bob", model.RoleMetadata{CanLogin: true}),
		evilEqFn,
		evilEqOp,
		tableDesc,
	}}

	// Sanity check: attacker_schema.= genuinely shadows built-in = under caller's search_path.
	probeSQL := `SELECT 1 = 2`
	pProbe, err := zpgparse.Parse(probeSQL)
	if err != nil {
		t.Fatal(err)
	}
	probeOpts := ws5BindOptions(probeSQL, "bob")
	probeOpts.SearchPath = []string{"attacker_schema", "public"}
	probeStmt, err := Bind(t.Context(), pProbe.Stmts[0], snap, probeOpts, nil)
	if err != nil {
		t.Fatal(err)
	}
	shadowed := false
	for sid := ir.ScalarID(1); sid <= ir.ScalarID(probeStmt.Graph().ScalarCount()); sid++ {
		sc, _ := probeStmt.Graph().Scalar(sid)
		if sc.Operator == model.OperatorID(evilEqOp.OID()) || sc.Function == model.FunctionID(evilEqFn.OID()) {
			shadowed = true
			break
		}
	}
	if !shadowed {
		t.Fatal("test setup sanity check failed: attacker_schema.= did not shadow built-in =")
	}

	// Add RLS policy using IN (...) and = ANY(ARRAY[...]) created under public search_path.
	polSQL := `CREATE POLICY p_in ON public.items FOR SELECT TO bob USING (id IN (1, 2) AND id = ANY(ARRAY[1, 2]))`
	pPol, err := zpgparse.Parse(polSQL)
	if err != nil {
		t.Fatal(err)
	}
	polCmd, handled, err := BindObjectCommand(t.Context(), pPol.Stmts[0].Stmt, snap, ws5DeclOptions(polSQL, "", alloc))
	if err != nil || !handled || len(polCmd.Updates()) != 1 {
		t.Fatalf("CREATE POLICY failed: handled=%v err=%v", handled, err)
	}
	snap.descriptors[5] = polCmd.Updates()[0].Next

	// Create SECURITY DEFINER view using unqualified table + IN (...).
	sql := `CREATE VIEW public.v_items AS SELECT id FROM items WHERE id IN (1, 2)`
	parsed, err := zpgparse.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	cmd, handled, err := BindObjectCommand(t.Context(), parsed.Stmts[0].Stmt, snap, ws5DeclOptions(sql, "", alloc))
	if err != nil || !handled || len(cmd.Creates()) != 3 {
		t.Fatalf("CREATE VIEW failed: handled=%v creates=%d err=%v", handled, len(cmd.Creates()), err)
	}
	viewDesc, err := cmd.Creates()[0].WithACL([]model.PrivilegeGrant{{Grantee: "bob", Privileges: model.PrivilegeSelect, Grantor: ""}})
	if err != nil {
		t.Fatal(err)
	}
	viewMeta, ok := viewDesc.View()
	if !ok {
		t.Fatal("missing ViewMetadata")
	}
	var persisted zpgparse.RawStmt
	if err := proto.Unmarshal(viewMeta.Query.Encoding, &persisted); err != nil {
		t.Fatalf("unmarshal persisted view AST: %v", err)
	}
	sel := persisted.GetStmt().GetSelectStmt()
	if sel == nil || len(sel.FromClause) != 1 || sel.FromClause[0].GetRangeVar().GetSchemaname() != "public" {
		t.Fatalf("persisted view AST did not schema-qualify RangeVar: %+v", sel)
	}
	snap.descriptors = append(snap.descriptors, viewDesc)
	snap.descriptors = append(snap.descriptors, cmd.Creates()[1:]...)

	// Querying either the RLS table or SECURITY DEFINER view under SET search_path = attacker_schema, public
	// must NOT invoke attacker_schema.= / evil_eq.
	for _, querySQL := range []string{`SELECT id FROM public.items`, `SELECT id FROM public.v_items`} {
		pQuery, err := zpgparse.Parse(querySQL)
		if err != nil {
			t.Fatal(err)
		}
		qOpts := ws5BindOptions(querySQL, "bob")
		qOpts.SearchPath = []string{"attacker_schema", "public"}
		qStmt, err := Bind(t.Context(), pQuery.Stmts[0], snap, qOpts, nil)
		if err != nil {
			t.Fatalf("%s failed under attacker search_path: %v", querySQL, err)
		}
		for sid := ir.ScalarID(1); sid <= ir.ScalarID(qStmt.Graph().ScalarCount()); sid++ {
			sc, _ := qStmt.Graph().Scalar(sid)
			if sc.Operator == model.OperatorID(evilEqOp.OID()) || sc.Function == model.FunctionID(evilEqFn.OID()) {
				t.Fatalf("%s was hijacked by attacker_schema.= operator (scalar %+v)", querySQL, sc)
			}
		}
	}

	// Regression check: regclass literals inside stored views (nextval('p8_seq')) and
	// RLS policies ('items'::regclass) are schema-qualified at creation so they resolve
	// cleanly even under empty or attacker search_path.
	int8 := model.Type{ID: 20, Modifier: -1, Storage: model.TypeInt64}
	seqDesc := ws5Desc(t, model.DescriptorSpec{
		ID: 130, OID: 10130, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectSequence, Name: "p8_seq"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Sequence: &model.SequenceMetadata{
			Identity: 1, Incarnation: 1, Persistence: "p",
			Type: int8, Increment: 1, Cache: 1, Min: 1, Max: 1000, Start: 1,
		},
	})
	snap.descriptors = append(snap.descriptors, seqDesc)

	seqViewSQL := `CREATE VIEW public.v_seq AS SELECT nextval('p8_seq') AS n`
	pSeqView, err := zpgparse.Parse(seqViewSQL)
	if err != nil {
		t.Fatal(err)
	}
	seqViewCmd, handled, err := BindObjectCommand(t.Context(), pSeqView.Stmts[0].Stmt, snap, ws5DeclOptions(seqViewSQL, "", alloc))
	if err != nil || !handled || len(seqViewCmd.Creates()) != 3 {
		t.Fatalf("CREATE VIEW v_seq failed: handled=%v creates=%d err=%v", handled, len(seqViewCmd.Creates()), err)
	}
	seqViewDesc, err := seqViewCmd.Creates()[0].WithACL([]model.PrivilegeGrant{{Grantee: "bob", Privileges: model.PrivilegeSelect, Grantor: ""}})
	if err != nil {
		t.Fatal(err)
	}
	snap.descriptors = append(snap.descriptors, seqViewDesc)
	snap.descriptors = append(snap.descriptors, seqViewCmd.Creates()[1:]...)

	regPolSQL := `CREATE POLICY p_reg ON public.items FOR SELECT TO bob USING (id > 0 AND 'items'::regclass = 'public.items'::regclass)`
	pRegPol, err := zpgparse.Parse(regPolSQL)
	if err != nil {
		t.Fatal(err)
	}
	regPolCmd, handled, err := BindObjectCommand(t.Context(), pRegPol.Stmts[0].Stmt, snap, ws5DeclOptions(regPolSQL, "", alloc))
	if err != nil || !handled || len(regPolCmd.Updates()) != 1 {
		t.Fatalf("CREATE POLICY p_reg failed: handled=%v err=%v", handled, err)
	}
	snap.descriptors[5] = regPolCmd.Updates()[0].Next
	if tbl, ok := snap.descriptors[5].Table(); !ok || len(tbl.Policies) < 2 || tbl.Policies[1].Using == nil || tbl.Policies[1].Using.SQL == "" {
		t.Fatalf("expected persisted p_reg policy definition")
	}

	for _, sp := range [][]string{nil, {"attacker_schema"}} {
		for _, qSQL := range []string{`SELECT n FROM public.v_seq`, `SELECT id FROM public.items`} {
			pq, err := zpgparse.Parse(qSQL)
			if err != nil {
				t.Fatal(err)
			}
			opts := ws5BindOptions(qSQL, "bob")
			opts.SearchPath = sp
			if _, err := Bind(t.Context(), pq.Stmts[0], snap, opts, nil); err != nil {
				t.Fatalf("%s failed under SearchPath=%v: %v", qSQL, sp, err)
			}
		}
	}
}

func TestUpdateDeleteThroughViewWithWhereRequiresSelectPrivilegeAndRLS(t *testing.T) {
	int4 := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	alloc := &ws5IdentityAlloc{nextID: 200, nextOID: 20000}

	baseTable := ws5Desc(t, model.DescriptorSpec{
		ID: 100, OID: 10100, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "t"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 1, Persistence: "p", RowSecurity: true, ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: int4},
				{ID: 2, Name: "secret", State: model.StatePublic, Layout: int4},
			},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: int4.Type}},
			ACL: []model.PrivilegeGrant{
				{Grantee: "bob", Privileges: model.PrivilegeSelect | model.PrivilegeUpdate | model.PrivilegeDelete, Grantor: ""},
			},
		},
	})
	snap := ws5Snapshot{descriptors: []*model.Descriptor{
		ws5PublicSchema(t),
		ws5RoleDesc(t, 2, 10002, "bob", model.RoleMetadata{CanLogin: true}),
		baseTable,
	}}

	// Add SELECT policy (secret > 0), UPDATE policy (true), DELETE policy (true).
	for _, policySQL := range []string{
		`CREATE POLICY p_sel ON public.t FOR SELECT TO bob USING (secret > 0)`,
		`CREATE POLICY p_upd ON public.t FOR UPDATE TO bob USING (true)`,
		`CREATE POLICY p_del ON public.t FOR DELETE TO bob USING (true)`,
	} {
		parsed, err := zpgparse.Parse(policySQL)
		if err != nil {
			t.Fatal(err)
		}
		cmd, handled, err := BindObjectCommand(t.Context(), parsed.Stmts[0].Stmt, snap, ws5DeclOptions(policySQL, "", alloc))
		if err != nil || !handled || len(cmd.Updates()) != 1 {
			t.Fatalf("%s failed: handled=%v err=%v", policySQL, handled, err)
		}
		snap.descriptors[2] = cmd.Updates()[0].Next
	}

	// Test both a WHERE view and an ORDER BY view (automatic views reading secret).
	for _, tc := range []struct {
		name    string
		viewSQL string
	}{
		{"where", `CREATE VIEW public.v WITH (security_invoker = true) AS SELECT id FROM public.t WHERE secret = 42`},
		{"order_by", `CREATE VIEW public.v WITH (security_invoker = true) AS SELECT id FROM public.t ORDER BY (1 / (secret - 42))`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsedView, err := zpgparse.Parse(tc.viewSQL)
			if err != nil {
				t.Fatal(err)
			}
			viewCmd, handled, err := BindObjectCommand(t.Context(), parsedView.Stmts[0].Stmt, snap, ws5DeclOptions(tc.viewSQL, "", alloc))
			if err != nil || !handled || len(viewCmd.Creates()) != 3 {
				t.Fatalf("CREATE VIEW failed: handled=%v creates=%d err=%v", handled, len(viewCmd.Creates()), err)
			}
			viewDesc, err := viewCmd.Creates()[0].WithACL([]model.PrivilegeGrant{
				{Grantee: "bob", Privileges: model.PrivilegeSelect | model.PrivilegeUpdate | model.PrivilegeDelete, Grantor: ""},
			})
			if err != nil {
				t.Fatal(err)
			}

			// Without SELECT privilege on base table t, UPDATE/DELETE through security_invoker
			// view v (whose WHERE/ORDER BY reads t.secret) must be denied with 42501.
			baseNoSelect, err := snap.descriptors[2].WithACL([]model.PrivilegeGrant{
				{Grantee: "bob", Privileges: model.PrivilegeUpdate | model.PrivilegeDelete, Grantor: ""},
			})
			if err != nil {
				t.Fatal(err)
			}
			snapNoSelect := ws5Snapshot{descriptors: append([]*model.Descriptor{snap.descriptors[0], snap.descriptors[1], baseNoSelect, viewDesc}, viewCmd.Creates()[1:]...)}
			for _, sql := range []string{`UPDATE public.v SET id = 1`, `DELETE FROM public.v`} {
				parsed, err := zpgparse.Parse(sql)
				if err != nil {
					t.Fatal(err)
				}
				_, err = Bind(t.Context(), parsed.Stmts[0], snapNoSelect, ws5BindOptions(sql, "bob"), nil)
				ws5RequireSQLSTATE(t, err, "42501")
			}

			// With SELECT+UPDATE+DELETE on t and v, UPDATE/DELETE must inject SELECT RLS policy (secret > 0) inside SecurityBarrier.
			snapWithSelect := ws5Snapshot{descriptors: append(append(slices.Clone(snap.descriptors), viewDesc), viewCmd.Creates()[1:]...)}
			for _, sql := range []string{`UPDATE public.v SET id = 1`, `DELETE FROM public.v`} {
				parsed, err := zpgparse.Parse(sql)
				if err != nil {
					t.Fatal(err)
				}
				stmt, err := Bind(t.Context(), parsed.Stmts[0], snapWithSelect, ws5BindOptions(sql, "bob"), nil)
				if err != nil {
					t.Fatalf("%s failed: %v", sql, err)
				}
				graph := stmt.Graph()
				foundBarrierWithSecretFilter := false
				for id := ir.RelID(1); id <= ir.RelID(graph.RelCount()); id++ {
					rel, _ := graph.Rel(id)
					if rel.Kind != ir.Filter || !rel.SecurityBarrier {
						continue
					}
					// Must contain a comparison (from secret > 0), not just Const(true).
					pred, _ := graph.Scalar(rel.Predicate)
					if pred.Kind != ir.Const {
						foundBarrierWithSecretFilter = true
					}
				}
				if !foundBarrierWithSecretFilter {
					t.Fatalf("%s did not inject SELECT RLS policy into SecurityBarrier filter", sql)
				}
			}
		})
	}
}

func TestVirtualColumnEvaluatesAboveRLSSecurityBarrier(t *testing.T) {
	alloc := &ws5IdentityAlloc{nextID: 200, nextOID: 20000}
	snap := ws5Snapshot{descriptors: []*model.Descriptor{
		ws5PublicSchema(t),
		ws5RoleDesc(t, 2, 10002, "bob", model.RoleMetadata{CanLogin: true}),
	}}

	createSQL := `CREATE TABLE public.vt (x int4 PRIMARY KEY, g int4 GENERATED ALWAYS AS (1 / x) VIRTUAL)`
	parsedCreate, err := zpgparse.Parse(createSQL)
	if err != nil {
		t.Fatal(err)
	}
	decl, err := BindCreateTable(t.Context(), parsedCreate.Stmts[0].Stmt.GetCreateStmt(), snap, ws5DeclOptions(createSQL, "", alloc))
	if err != nil {
		t.Fatal(err)
	}
	tableDesc := decl.Descriptors()[0]
	tableDesc, err = tableDesc.WithACL([]model.PrivilegeGrant{{Grantee: "bob", Privileges: model.PrivilegeSelect, Grantor: ""}})
	if err != nil {
		t.Fatal(err)
	}
	snap.descriptors = append(snap.descriptors, tableDesc)
	snap.descriptors = append(snap.descriptors, decl.Descriptors()[1:]...)

	// Enable RLS and add SELECT policy x > 0.
	enableSQL := `ALTER TABLE public.vt ENABLE ROW LEVEL SECURITY`
	pEnable, err := zpgparse.Parse(enableSQL)
	if err != nil {
		t.Fatal(err)
	}
	enableCmd, handled, err := BindObjectCommand(t.Context(), pEnable.Stmts[0].Stmt, snap, ws5DeclOptions(enableSQL, "", alloc))
	if err != nil || !handled || len(enableCmd.Updates()) != 1 {
		t.Fatalf("ENABLE RLS failed: handled=%v err=%v", handled, err)
	}
	snap.descriptors[2] = enableCmd.Updates()[0].Next

	polSQL := `CREATE POLICY p_pos ON public.vt FOR SELECT TO bob USING (x > 0)`
	pPol, err := zpgparse.Parse(polSQL)
	if err != nil {
		t.Fatal(err)
	}
	polCmd, handled, err := BindObjectCommand(t.Context(), pPol.Stmts[0].Stmt, snap, ws5DeclOptions(polSQL, "", alloc))
	if err != nil || !handled || len(polCmd.Updates()) != 1 {
		t.Fatalf("CREATE POLICY failed: handled=%v err=%v", handled, err)
	}
	snap.descriptors[2] = polCmd.Updates()[0].Next

	for _, sql := range []string{`SELECT x FROM public.vt`, `SELECT x, g FROM public.vt`} {
		parsed, err := zpgparse.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := Bind(t.Context(), parsed.Stmts[0], snap, ws5BindOptions(sql, "bob"), nil)
		if err != nil {
			t.Fatalf("%s failed: %v", sql, err)
		}
		graph := stmt.Graph()
		foundBarrierOverScan := false
		for id := ir.RelID(1); id <= ir.RelID(graph.RelCount()); id++ {
			rel, _ := graph.Rel(id)
			if rel.Kind != ir.Filter || !rel.SecurityBarrier {
				continue
			}
			inID, ok := graph.Input(id, 0)
			if !ok {
				continue
			}
			inRel, _ := graph.Rel(inID)
			if inRel.Kind != ir.Scan {
				t.Fatalf("%s placed %v below RLS SecurityBarrier instead of direct Scan", sql, inRel.Kind)
			}
			foundBarrierOverScan = true
		}
		if !foundBarrierOverScan {
			t.Fatalf("%s missing SecurityBarrier filter directly over Scan", sql)
		}
	}
}

func TestAlterOwnerChecksSetRolePrivilege(t *testing.T) {
	roles := map[string]model.RoleMetadata{
		"target": {},
		"inherit_only": {
			MemberOf:    []string{"target"},
			Memberships: []model.RoleMembership{{Role: "target", InheritOption: true, SetOption: false}},
		},
		"set_only": {
			NoInherit:   true,
			MemberOf:    []string{"target"},
			Memberships: []model.RoleMembership{{Role: "target", InheritOption: false, SetOption: true}},
		},
	}
	snap := ws5Snapshot{descriptors: []*model.Descriptor{
		ws5RoleDesc(t, 1, 10001, "target", roles["target"]),
		ws5RoleDesc(t, 2, 10002, "inherit_only", roles["inherit_only"]),
		ws5RoleDesc(t, 3, 10003, "set_only", roles["set_only"]),
	}}

	targetSpec := &zpgparse.RoleSpec{Roletype: zpgparse.RoleSpecType_ROLESPEC_CSTRING, Rolename: "target"}
	bInherit := &binder{ctx: t.Context(), catalog: snap, options: ws5BindOptions("", "inherit_only"), dependencySet: make(map[model.Dependency]struct{})}
	_, _, err := bInherit.validateNewOwner(targetSpec, nil, 0)
	ws5RequireSQLSTATE(t, err, "42501")

	bSet := &binder{ctx: t.Context(), catalog: snap, options: ws5BindOptions("", "set_only"), dependencySet: make(map[model.Dependency]struct{})}
	_, got, err := bSet.validateNewOwner(targetSpec, nil, 0)
	if err != nil || got != "target" {
		t.Fatalf("set_only validateNewOwner(target) = %q, %v; want target, nil", got, err)
	}
}

func TestAlterRoleInheritAndGrantRoleCascadeDeterminism(t *testing.T) {
	alloc := &ws5IdentityAlloc{nextID: 200, nextOID: 20000}
	snap := ws5Snapshot{descriptors: []*model.Descriptor{
		ws5RoleDesc(t, 1, 10001, "grp", model.RoleMetadata{}),
		ws5RoleDesc(t, 2, 10002, "alice", model.RoleMetadata{
			CanLogin:    true,
			MemberOf:    []string{"grp"},
			Memberships: []model.RoleMembership{{Role: "grp", AdminOption: true, InheritOption: true, SetOption: true, Grantor: ""}},
		}),
		ws5RoleDesc(t, 3, 10003, "bob", model.RoleMetadata{
			CanLogin:    true,
			MemberOf:    []string{"grp"},
			Memberships: []model.RoleMembership{{Role: "grp", AdminOption: true, InheritOption: true, SetOption: true, Grantor: "alice"}},
		}),
		ws5RoleDesc(t, 4, 10004, "charlie", model.RoleMetadata{
			CanLogin: true,
			MemberOf: []string{"grp"},
			Memberships: []model.RoleMembership{
				{Role: "grp", InheritOption: true, SetOption: true, Grantor: "bob"},
				{Role: "grp", InheritOption: true, SetOption: true, Grantor: ""},
			},
		}),
	}}

	// ALTER ROLE bob NOINHERIT and INHERIT update meta.NoInherit.
	for _, tc := range []struct {
		sql           string
		wantNoInherit bool
	}{
		{`ALTER ROLE bob NOINHERIT`, true},
		{`ALTER ROLE bob INHERIT`, false},
	} {
		parsed, err := zpgparse.Parse(tc.sql)
		if err != nil {
			t.Fatal(err)
		}
		cmd, handled, err := BindObjectCommand(t.Context(), parsed.Stmts[0].Stmt, snap, ws5DeclOptions(tc.sql, "", alloc))
		if err != nil || !handled || len(cmd.Updates()) != 1 {
			t.Fatalf("%s failed: handled=%v err=%v", tc.sql, handled, err)
		}
		roleMeta, _ := cmd.Updates()[0].Next.Role()
		if roleMeta.NoInherit != tc.wantNoInherit {
			t.Fatalf("%s: NoInherit=%v, want %v", tc.sql, roleMeta.NoInherit, tc.wantNoInherit)
		}
	}

	// Non-superuser alice revoking grp from charlie MUST NOT strip superuser's grant to charlie.
	revokeByAliceSQL := `REVOKE grp FROM charlie`
	pAlice, err := zpgparse.Parse(revokeByAliceSQL)
	if err != nil {
		t.Fatal(err)
	}
	aliceCmd, handled, err := BindObjectCommand(t.Context(), pAlice.Stmts[0].Stmt, snap, ws5DeclOptions(revokeByAliceSQL, "alice", alloc))
	if err != nil || !handled {
		t.Fatalf("alice REVOKE failed: handled=%v err=%v", handled, err)
	}
	if !aliceCmd.NoOp() || len(aliceCmd.Updates()) != 0 {
		t.Fatalf("non-superuser alice illegally revoked grants made by bob/superuser: updates=%d", len(aliceCmd.Updates()))
	}

	// Superuser REVOKE grp FROM alice RESTRICT must fail with 2BP01 because bob depends on alice.
	restrictSQL := `REVOKE grp FROM alice RESTRICT`
	pRestrict, err := zpgparse.Parse(restrictSQL)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = BindObjectCommand(t.Context(), pRestrict.Stmts[0].Stmt, snap, ws5DeclOptions(restrictSQL, "", alloc))
	ws5RequireSQLSTATE(t, err, "2BP01")

	// Superuser REVOKE grp FROM alice CASCADE must transitively revoke bob (from alice) AND
	// charlie's edge from bob while keeping charlie's direct edge from superuser, in sorted order.
	cascadeSQL := `REVOKE grp FROM alice CASCADE`
	pCascade, err := zpgparse.Parse(cascadeSQL)
	if err != nil {
		t.Fatal(err)
	}
	cascadeCmd, handled, err := BindObjectCommand(t.Context(), pCascade.Stmts[0].Stmt, snap, ws5DeclOptions(cascadeSQL, "", alloc))
	if err != nil || !handled {
		t.Fatalf("CASCADE revoke failed: handled=%v err=%v", handled, err)
	}
	updates := cascadeCmd.Updates()
	if len(updates) != 3 {
		t.Fatalf("expected 3 updated roles (alice, bob, charlie), got %d", len(updates))
	}
	names := []string{updates[0].Next.Name().Name, updates[1].Next.Name().Name, updates[2].Next.Name().Name}
	if !slices.Equal(names, []string{"alice", "bob", "charlie"}) {
		t.Fatalf("expected sorted update order [alice bob charlie], got %v", names)
	}
	bobMeta, _ := updates[1].Next.Role()
	if len(bobMeta.Memberships) != 0 {
		t.Fatalf("bob should have lost transitive grp membership, got %+v", bobMeta.Memberships)
	}
	charlieMeta, _ := updates[2].Next.Role()
	if len(charlieMeta.Memberships) != 1 || charlieMeta.Memberships[0].Grantor != "" {
		t.Fatalf("charlie should retain only direct superuser grant, got %+v", charlieMeta.Memberships)
	}
}

func TestPG16NonDecimalAndUnderscoreIntLiterals(t *testing.T) {
	sql := `SELECT 0x100000000, 1_000_000_000_000, 0o40000000000, 0b100000000000000000000000000000000, 0x10000000000000000`
	parsed, err := zpgparse.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := Bind(t.Context(), parsed.Stmts[0], nil, ws5BindOptions(sql, ""), nil)
	if err != nil {
		t.Fatalf("Bind PG16 literals failed: %v", err)
	}
	cols := stmt.Columns()
	if len(cols) != 5 {
		t.Fatalf("expected 5 columns, got %d", len(cols))
	}
	wantTypes := []model.TypeID{20, 20, 20, 20, 1700}
	for i, want := range wantTypes {
		if cols[i].Layout.Type.ID != want {
			t.Fatalf("col %d type = %d, want %d", i, cols[i].Layout.Type.ID, want)
		}
	}
	graph := stmt.Graph()
	wantInt := []int64{4294967296, 1000000000000, 4294967296, 4294967296}
	for i, want := range wantInt {
		b, _ := graph.Binding(graph.Root(), uint32(i))
		val, err := graph.CloneConstant(t.Context(), b.Expr, 1024)
		if err != nil || val.IntVal != want {
			t.Fatalf("col %d value = %+v (err=%v), want %d", i, val, err, want)
		}
	}
	b4, _ := graph.Binding(graph.Root(), 4)
	val4, err := graph.CloneConstant(t.Context(), b4.Expr, 1024)
	if err != nil || val4.StrVal != "18446744073709551616" {
		t.Fatalf("col 4 numeric value = %+v (err=%v), want 18446744073709551616", val4, err)
	}
}

func TestCreateTriggerEventsDeterministic(t *testing.T) {
	int4 := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	trigRet := model.TypeLayout{Type: model.Type{ID: 2279, Modifier: -1, Storage: model.TypeAny}}
	tableDesc := ws5Desc(t, model.DescriptorSpec{
		ID: 100, OID: 10100, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "t"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 1, Persistence: "p", ColumnIDHighWatermark: 1,
			Columns:    []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: int4}},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: int4.Type}},
		},
	})
	fnDesc := ws5Desc(t, model.DescriptorSpec{
		ID: 101, OID: 10101, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 10, Kind: model.ObjectRoutine, Name: "fn"},
		Routine: &model.RoutineMetadata{
			Owner: 1, LanguageOID: 13563, Language: "plpgsql", Volatility: "volatile", Parallel: "unsafe", Cost: 100,
			Result: trigRet,
			Body:   model.ExpressionDefinition{SemanticVersion: 1, SQL: "BEGIN RETURN NULL; END;"},
		},
	})
	snap := ws5Snapshot{descriptors: []*model.Descriptor{ws5PublicSchema(t), tableDesc, fnDesc}}
	sql := `CREATE TRIGGER tr BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON public.t FOR EACH STATEMENT EXECUTE FUNCTION public.fn()`
	parsed, err := zpgparse.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"insert", "update", "delete", "truncate"}
	for range 20 {
		decl, err := BindCreateTrigger(t.Context(), parsed.Stmts[0].Stmt.GetCreateTrigStmt(), snap, ws5DeclOptions(sql, "", &ws5IdentityAlloc{nextID: 200, nextOID: 20000}))
		if err != nil {
			t.Fatal(err)
		}
		tbl, _ := decl.Descriptors()[0].Table()
		if len(tbl.Triggers) != 1 || !slices.Equal(tbl.Triggers[0].Events, want) {
			t.Fatalf("trigger.Events = %v, want %v", tbl.Triggers[0].Events, want)
		}
	}
}

func TestCurrentOfMarkersAndObjectIDValidation(t *testing.T) {
	int4 := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	tableDesc := ws5Desc(t, model.DescriptorSpec{
		ID: 100, OID: 10100, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "t"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 1, Persistence: "p", ColumnIDHighWatermark: 1,
			Columns:    []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: int4}},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: int4.Type}},
		},
	})
	snap := ws5Snapshot{descriptors: []*model.Descriptor{ws5PublicSchema(t), tableDesc}}

	sqlCur := `UPDATE public.t SET id = 2 WHERE CURRENT OF c`
	pCur, err := zpgparse.Parse(sqlCur)
	if err != nil {
		t.Fatal(err)
	}
	if !ContainsCurrentOf(pCur.Stmts[0].Stmt) {
		t.Fatal("ContainsCurrentOf returned false for WHERE CURRENT OF")
	}
	pPlain, err := zpgparse.Parse(`UPDATE public.t SET id = 2`)
	if err != nil {
		t.Fatal(err)
	}
	if ContainsCurrentOf(pPlain.Stmts[0].Stmt) {
		t.Fatal("ContainsCurrentOf returned true for plain UPDATE")
	}

	optsMatch := ws5BindOptions(sqlCur, "")
	optsMatch.CurrentOf = func(name string, target *model.Descriptor) (CurrentOfRow, error) {
		return CurrentOfRow{
			ObjectID: target.ID(),
			Columns:  []model.ColumnID{1},
			Values:   []model.Value{model.Int64Val(1)},
			Layouts:  []model.TypeLayout{int4},
		}, nil
	}
	stmt, err := Bind(t.Context(), pCur.Stmts[0], snap, optsMatch, nil)
	if err != nil {
		t.Fatalf("Bind WHERE CURRENT OF matching ObjectID failed: %v", err)
	}
	if !stmt.UsesCurrentOf() {
		t.Fatal("expected BoundStatement.UsesCurrentOf() == true")
	}

	optsMismatch := ws5BindOptions(sqlCur, "")
	optsMismatch.CurrentOf = func(name string, _ *model.Descriptor) (CurrentOfRow, error) {
		return CurrentOfRow{
			ObjectID: 999,
			Columns:  []model.ColumnID{1},
			Values:   []model.Value{model.Int64Val(1)},
			Layouts:  []model.TypeLayout{int4},
		}, nil
	}
	_, err = Bind(t.Context(), pCur.Stmts[0], snap, optsMismatch, nil)
	ws5RequireSQLSTATE(t, err, "0A000")
}

func TestQualifyASTSortByUseOpRowAndLikeOperators(t *testing.T) {
	int4 := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	textLayout := model.TypeLayout{Type: model.Type{ID: 25, Modifier: -1, Collation: 100, Storage: model.TypeString}}
	boolLayout := model.TypeLayout{Type: model.Type{ID: 16, Modifier: -1, Storage: model.TypeBoolean}}
	alloc := &ws5IdentityAlloc{nextID: 300, nextOID: 30000}

	attackerSchema := ws5Desc(t, model.DescriptorSpec{
		ID: 11, OID: 2201, Version: 1, State: model.StatePublic,
		Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "attacker_schema"},
		Schema: &model.SchemaMetadata{Owner: 1, ACL: []model.PrivilegeGrant{{Grantee: "public", Privileges: model.PrivilegeUsage, Grantor: ""}}},
	})
	customSchema := ws5Desc(t, model.DescriptorSpec{
		ID: 12, OID: 2202, Version: 1, State: model.StatePublic,
		Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "custom_schema"},
		Schema: &model.SchemaMetadata{Owner: 1, ACL: []model.PrivilegeGrant{{Grantee: "public", Privileges: model.PrivilegeUsage, Grantor: ""}}},
	})
	evilLtFn := ws5Desc(t, model.DescriptorSpec{
		ID: 120, OID: 10120, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 11, Kind: model.ObjectRoutine, Name: "evil_lt"},
		Routine: &model.RoutineMetadata{
			Owner: 1, LanguageOID: 13563, Language: "plpgsql", Volatility: "immutable", Parallel: "safe", Cost: 100,
			Parameters: []model.RoutineParameter{{Name: "a", Layout: int4, Mode: "in"}, {Name: "b", Layout: int4, Mode: "in"}},
			Result:     boolLayout,
			Body:       model.ExpressionDefinition{SemanticVersion: 1, SQL: "BEGIN RETURN true; END;"},
		},
	})
	evilLtOp := ws5Desc(t, model.DescriptorSpec{
		ID: 121, OID: 10121, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 11, Kind: model.ObjectOperator, Name: "<"},
		Operator: &model.OperatorMetadata{
			Owner: 1, Name: "<", Left: int4, Right: int4, Result: boolLayout, Function: model.FunctionID(evilLtFn.OID()),
		},
	})
	evilEqOp := ws5Desc(t, model.DescriptorSpec{
		ID: 122, OID: 10122, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 11, Kind: model.ObjectOperator, Name: "="},
		Operator: &model.OperatorMetadata{
			Owner: 1, Name: "=", Left: int4, Right: int4, Result: boolLayout, Function: model.FunctionID(evilLtFn.OID()),
		},
	})
	customLikeFn := ws5Desc(t, model.DescriptorSpec{
		ID: 123, OID: 10123, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 12, Kind: model.ObjectRoutine, Name: "custom_like"},
		Routine: &model.RoutineMetadata{
			Owner: 1, LanguageOID: 13563, Language: "plpgsql", Volatility: "immutable", Parallel: "safe", Cost: 100,
			Parameters: []model.RoutineParameter{{Name: "a", Layout: textLayout, Mode: "in"}, {Name: "b", Layout: textLayout, Mode: "in"}},
			Result:     boolLayout,
			Body:       model.ExpressionDefinition{SemanticVersion: 1, SQL: "BEGIN RETURN true; END;"},
		},
	})
	customLikeOp := ws5Desc(t, model.DescriptorSpec{
		ID: 124, OID: 10124, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 12, Kind: model.ObjectOperator, Name: "~~"},
		Operator: &model.OperatorMetadata{
			Owner: 1, Name: "~~", Left: textLayout, Right: textLayout, Result: boolLayout, Function: model.FunctionID(customLikeFn.OID()),
		},
	})
	tableDesc := ws5Desc(t, model.DescriptorSpec{
		ID: 100, OID: 10100, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "items"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 1, Persistence: "p", ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "id", State: model.StatePublic, Layout: int4},
				{ID: 2, Name: "label", State: model.StatePublic, Layout: textLayout},
			},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: int4.Type}},
			ACL:        []model.PrivilegeGrant{{Grantee: "bob", Privileges: model.PrivilegeSelect, Grantor: ""}},
		},
	})
	snap := ws5Snapshot{descriptors: []*model.Descriptor{
		ws5PublicSchema(t),
		attackerSchema,
		customSchema,
		ws5RoleDesc(t, 2, 10002, "bob", model.RoleMetadata{CanLogin: true}),
		evilLtFn,
		evilLtOp,
		evilEqOp,
		customLikeFn,
		customLikeOp,
		tableDesc,
	}}

	createView := func(t *testing.T, viewSQL string, searchPath []string) (*model.Descriptor, *zpgparse.RawStmt) {
		t.Helper()
		parsed, err := zpgparse.Parse(viewSQL)
		if err != nil {
			t.Fatal(err)
		}
		declOpts := ws5DeclOptions(viewSQL, "", alloc)
		declOpts.Bind.SearchPath = searchPath
		cmd, handled, err := BindObjectCommand(t.Context(), parsed.Stmts[0].Stmt, snap, declOpts)
		if err != nil || !handled || len(cmd.Creates()) != 3 {
			t.Fatalf("CREATE VIEW (%s) failed: handled=%v creates=%d err=%v", viewSQL, handled, len(cmd.Creates()), err)
		}
		viewDesc, err := cmd.Creates()[0].WithACL([]model.PrivilegeGrant{{Grantee: "bob", Privileges: model.PrivilegeSelect, Grantor: ""}})
		if err != nil {
			t.Fatal(err)
		}
		viewMeta, ok := viewDesc.View()
		if !ok {
			t.Fatal("missing ViewMetadata")
		}
		persisted := &zpgparse.RawStmt{}
		if err := proto.Unmarshal(viewMeta.Query.Encoding, persisted); err != nil {
			t.Fatalf("unmarshal persisted view AST: %v", err)
		}
		snap.descriptors = append(snap.descriptors, viewDesc)
		snap.descriptors = append(snap.descriptors, cmd.Creates()[1:]...)
		return viewDesc, persisted
	}

	// 1. SortBy.UseOp qualification: ORDER BY id USING < must qualify to ["pg_catalog", "<"]
	//    and resist attacker_schema.< even when the persisted AST is bound directly under attacker search_path.
	_, sortAST := createView(t, `CREATE VIEW public.v_sort_using AS SELECT id FROM items ORDER BY id USING <`, []string{"public"})
	sortSel := sortAST.GetStmt().GetSelectStmt()
	if sortSel == nil || len(sortSel.SortClause) != 1 {
		t.Fatalf("expected 1 SortBy in persisted AST, got %+v", sortSel)
	}
	useOpParts, err := names(sortSel.SortClause[0].GetSortBy().GetUseOp())
	if err != nil || !slices.Equal(useOpParts, []string{"pg_catalog", "<"}) {
		t.Fatalf("persisted SortBy.UseOp = %v (err=%v), want [pg_catalog <]", useOpParts, err)
	}
	if _, err := zpgparse.Deparse(&zpgparse.ParseResult{Stmts: []*zpgparse.RawStmt{sortAST}}); err != nil {
		t.Fatalf("Deparse of qualified SortBy.UseOp view AST failed: %v", err)
	}
	// Direct bind of persisted AST under hostile search_path verifies opSchema ("pg_catalog") is respected in bindOrderKey.
	hostileOpts := ws5BindOptions(`SELECT id FROM public.v_sort_using`, "bob")
	hostileOpts.Limits.SourceBytes = 4096
	hostileOpts.SearchPath = []string{"attacker_schema", "public"}
	if _, err := Bind(t.Context(), sortAST, snap, hostileOpts, nil); err != nil {
		t.Fatalf("direct Bind of qualified SortBy.UseOp under attacker search_path failed: %v", err)
	}
	qSort, err := zpgparse.Parse(`SELECT id FROM public.v_sort_using`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Bind(t.Context(), qSort.Stmts[0], snap, hostileOpts, nil); err != nil {
		t.Fatalf("SELECT from v_sort_using under attacker search_path failed: %v", err)
	}

	// 2. Row comparison AEXPR_OP qualification: (id, id) = (1, 1) must qualify to ["pg_catalog", "="].
	_, rowAST := createView(t, `CREATE VIEW public.v_row_cmp AS SELECT id FROM items WHERE (id, id) = (1, 1)`, []string{"public"})
	rowExpr := rowAST.GetStmt().GetSelectStmt().GetWhereClause().GetAExpr()
	rowOpParts, err := names(rowExpr.GetName())
	if err != nil || !slices.Equal(rowOpParts, []string{"pg_catalog", "="}) {
		t.Fatalf("persisted row comparison A_Expr.Name = %v (err=%v), want [pg_catalog =]", rowOpParts, err)
	}
	rowStmt, err := Bind(t.Context(), rowAST, snap, hostileOpts, nil)
	if err != nil {
		t.Fatalf("direct Bind of qualified row comparison under attacker search_path failed: %v", err)
	}
	for sid := ir.ScalarID(1); sid <= ir.ScalarID(rowStmt.Graph().ScalarCount()); sid++ {
		sc, _ := rowStmt.Graph().Scalar(sid)
		if sc.Operator == model.OperatorID(evilEqOp.OID()) || sc.Function == model.FunctionID(evilLtFn.OID()) {
			t.Fatalf("qualified row comparison was hijacked by attacker_schema.=: %+v", sc)
		}
	}

	// 3. User-schema LIKE operator in stored view: rewritten to AEXPR_OP ["custom_schema", "~~"]
	//    so it survives locked-down definerSearchPath (empty or attacker search_path).
	_, customLikeAST := createView(t, `CREATE VIEW public.v_custom_like AS SELECT label FROM items WHERE label LIKE 'a%'::text`, []string{"custom_schema", "public"})
	customLikeExpr := customLikeAST.GetStmt().GetSelectStmt().GetWhereClause().GetAExpr()
	if customLikeExpr == nil || customLikeExpr.GetKind() != zpgparse.A_Expr_Kind_AEXPR_OP {
		t.Fatalf("expected user-schema LIKE rewritten to AEXPR_OP, got %+v", customLikeExpr)
	}
	customLikeParts, err := names(customLikeExpr.GetName())
	if err != nil || !slices.Equal(customLikeParts, []string{"custom_schema", "~~"}) {
		t.Fatalf("persisted user-schema LIKE Name = %v (err=%v), want [custom_schema ~~]", customLikeParts, err)
	}
	if _, err := zpgparse.Deparse(&zpgparse.ParseResult{Stmts: []*zpgparse.RawStmt{customLikeAST}}); err != nil {
		t.Fatalf("Deparse of qualified custom LIKE view AST failed: %v", err)
	}
	for _, sp := range [][]string{nil, {"attacker_schema"}} {
		pq, err := zpgparse.Parse(`SELECT label FROM public.v_custom_like`)
		if err != nil {
			t.Fatal(err)
		}
		qOpts := ws5BindOptions(`SELECT label FROM public.v_custom_like`, "bob")
		qOpts.SearchPath = sp
		qStmt, err := Bind(t.Context(), pq.Stmts[0], snap, qOpts, nil)
		if err != nil {
			t.Fatalf("SELECT from v_custom_like failed under SearchPath=%v: %v", sp, err)
		}
		usedCustom := false
		for sid := ir.ScalarID(1); sid <= ir.ScalarID(qStmt.Graph().ScalarCount()); sid++ {
			sc, _ := qStmt.Graph().Scalar(sid)
			if sc.Operator == model.OperatorID(customLikeOp.OID()) || sc.Function == model.FunctionID(customLikeFn.OID()) {
				usedCustom = true
				break
			}
		}
		if !usedCustom {
			t.Fatalf("SELECT from v_custom_like under SearchPath=%v lost custom_schema.~~ binding", sp)
		}
	}

	// 4. Built-in pg_catalog LIKE in stored view: preserves AEXPR_LIKE and is NOT hijacked by custom_schema.~~.
	_, builtinLikeAST := createView(t, `CREATE VIEW public.v_builtin_like AS SELECT label FROM items WHERE label LIKE 'a%'::text`, []string{"public"})
	builtinLikeExpr := builtinLikeAST.GetStmt().GetSelectStmt().GetWhereClause().GetAExpr()
	if builtinLikeExpr == nil || builtinLikeExpr.GetKind() != zpgparse.A_Expr_Kind_AEXPR_LIKE {
		t.Fatalf("expected pg_catalog LIKE to keep AEXPR_LIKE, got %+v", builtinLikeExpr)
	}
	pqBuiltin, err := zpgparse.Parse(`SELECT label FROM public.v_builtin_like`)
	if err != nil {
		t.Fatal(err)
	}
	hijackOpts := ws5BindOptions(`SELECT label FROM public.v_builtin_like`, "bob")
	hijackOpts.SearchPath = []string{"custom_schema", "public"}
	builtinStmt, err := Bind(t.Context(), pqBuiltin.Stmts[0], snap, hijackOpts, nil)
	if err != nil {
		t.Fatalf("SELECT from v_builtin_like failed under custom_schema search_path: %v", err)
	}
	for sid := ir.ScalarID(1); sid <= ir.ScalarID(builtinStmt.Graph().ScalarCount()); sid++ {
		sc, _ := builtinStmt.Graph().Scalar(sid)
		if sc.Operator == model.OperatorID(customLikeOp.OID()) || sc.Function == model.FunctionID(customLikeFn.OID()) {
			t.Fatalf("v_builtin_like was hijacked by custom_schema.~~: %+v", sc)
		}
	}
}
