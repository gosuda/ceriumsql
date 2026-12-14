package catalogrel

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/controlplane/schema"
	"github.com/gosuda/supersql-alpha/internal/controlplane/statistics"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
)

type testSequenceLookup struct {
	states map[schema.SequenceIncarnation]schema.SequenceState
}

func (l testSequenceLookup) Get(_ context.Context, _ schema.JobReader, inc schema.SequenceIncarnation) (schema.SequenceState, error) {
	if st, ok := l.states[inc]; ok {
		return st, nil
	}
	return schema.SequenceState{}, nil
}

func ws7ColIndex(t *testing.T, rel Relation, name string) int {
	t.Helper()
	for i, col := range rel.Columns {
		if col.Name == name {
			return i
		}
	}
	t.Fatalf("%s.%s column not found", rel.Name, name)
	return -1
}

func ws7MustDesc(t *testing.T, spec model.DescriptorSpec, limits model.DescriptorLimits) *model.Descriptor {
	t.Helper()
	d, err := model.NewDescriptor(t.Context(), spec, limits)
	if err != nil {
		t.Fatalf("NewDescriptor(%s): %v", spec.Name.Name, err)
	}
	return d
}

func TestWS7NoInheritAndWithInheritFalseCatalogSecurity(t *testing.T) {
	manifest := nativeCatalogFixture(t)
	bootstrap, err := NewBootstrapRegistry(manifest.RegistryConfig())
	if err != nil {
		t.Fatal(err)
	}
	limits := model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 128, MaxDepth: 16}

	const (
		publicSchemaID  model.ObjectID = 940000
		publicSchemaOID model.OID      = 940000
		plainTableID    model.ObjectID = 940001
		plainTableOID   model.OID      = 940001
		plainRowTypeID  model.ObjectID = 940002
		plainRowTypeOID model.OID      = 940002
		rlsTableID      model.ObjectID = 940003
		rlsTableOID     model.OID      = 940003
		rlsRowTypeID    model.ObjectID = 940004
		rlsRowTypeOID   model.OID      = 940004
		seqID           model.ObjectID = 940005
		seqOID          model.OID      = 940005

		roleOwnerID           model.ObjectID = 940010
		roleOwnerOID          model.OID      = 940010
		roleNoInheritID       model.ObjectID = 940011
		roleNoInheritOID      model.OID      = 940011
		roleInheritFalseID    model.ObjectID = 940012
		roleInheritFalseOID   model.OID      = 940012
		roleInheritTrueOverID model.ObjectID = 940013
		roleInheritTrueOID    model.OID      = 940013
		roleMidBlockedID      model.ObjectID = 940014
		roleMidBlockedOID     model.OID      = 940014
		roleTransBlockedID    model.ObjectID = 940015
		roleTransBlockedOID   model.OID      = 940015
		roleMidAllowedID      model.ObjectID = 940016
		roleMidAllowedOID     model.OID      = 940016
		roleTransAllowedID    model.ObjectID = 940017
		roleTransAllowedOID   model.OID      = 940017
	)

	intLayout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	makeRowType := func(id model.ObjectID, oid model.OID, relID model.ObjectID, name string) *model.Descriptor {
		compLayout := model.TypeLayout{
			Type:       model.Type{ID: model.TypeID(oid), Storage: model.TypeComposite, Modifier: -1},
			FieldNames: []string{"id"},
			Children:   []model.TypeLayout{intLayout},
		}
		return ws7MustDesc(t, model.DescriptorSpec{
			ID: id, OID: oid, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: name},
			Dependencies: []model.Dependency{{Object: relID, Version: 1}},
			Type: &model.TypeMetadata{
				Kind: model.TypeKindComposite, Owner: 10, Layout: compLayout,
				Array: id + 1000, Relation: relID, FieldIDHighWatermark: 1,
				Fields: []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout}},
			},
		}, limits)
	}

	snapshot := nativeTypeCatalogSnapshot{descriptors: []*model.Descriptor{
		ws7MustDesc(t, model.DescriptorSpec{
			ID: manifest.InformationSchema.ObjectID, OID: manifest.InformationSchema.OID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "information_schema"},
			Schema: &model.SchemaMetadata{Owner: 10},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: publicSchemaID, OID: publicSchemaOID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "public"},
			Schema: &model.SchemaMetadata{Owner: 10},
		}, limits),
		makeRowType(plainRowTypeID, plainRowTypeOID, plainTableID, "plain_tbl"),
		makeRowType(rlsRowTypeID, rlsRowTypeOID, rlsTableID, "rls_tbl"),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: plainTableID, OID: plainTableOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectTable, Name: "plain_tbl"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Table: &model.TableMetadata{
				Owner: 10, RowType: plainRowTypeID, ColumnIDHighWatermark: 1,
				Columns: []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout}},
				ACL:     []model.PrivilegeGrant{{Grantee: "owner_role", Privileges: model.PrivilegeSelect}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: rlsTableID, OID: rlsTableOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectTable, Name: "rls_tbl"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Table: &model.TableMetadata{
				Owner: roleOwnerOID, OwnerName: "owner_role", RowType: rlsRowTypeID, ColumnIDHighWatermark: 1,
				Columns:     []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout}},
				RowSecurity: true,
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: seqID, OID: seqOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectSequence, Name: "priv_seq"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Sequence: &model.SequenceMetadata{
				Owner: roleOwnerOID, OwnerName: "owner_role",
				Identity: 1, Incarnation: 101,
				Type:  model.Type{ID: 20, Storage: model.TypeInt64, Modifier: -1},
				Start: 1, Increment: 1, Min: 1, Max: 1000, Cache: 1,
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: roleOwnerID, OID: roleOwnerOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "owner_role"},
			Role: &model.RoleMetadata{CanLogin: true},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: roleNoInheritID, OID: roleNoInheritOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "noinherit_member"},
			Role: &model.RoleMetadata{CanLogin: true, NoInherit: true, MemberOf: []string{"owner_role"}},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: roleInheritFalseID, OID: roleInheritFalseOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "explicit_noinherit"},
			Role: &model.RoleMetadata{
				CanLogin:    true,
				MemberOf:    []string{"owner_role"},
				Memberships: []model.RoleMembership{{Role: "owner_role", InheritOption: false, SetOption: true}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: roleInheritTrueOverID, OID: roleInheritTrueOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "explicit_inherit"},
			Role: &model.RoleMetadata{
				CanLogin:    true,
				NoInherit:   true,
				MemberOf:    []string{"owner_role"},
				Memberships: []model.RoleMembership{{Role: "owner_role", InheritOption: true, SetOption: true}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: roleMidBlockedID, OID: roleMidBlockedOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "mid_blocked"},
			Role: &model.RoleMetadata{
				MemberOf:    []string{"owner_role"},
				Memberships: []model.RoleMembership{{Role: "owner_role", InheritOption: false, SetOption: true}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: roleTransBlockedID, OID: roleTransBlockedOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "trans_blocked"},
			Role: &model.RoleMetadata{
				CanLogin:    true,
				MemberOf:    []string{"mid_blocked"},
				Memberships: []model.RoleMembership{{Role: "mid_blocked", InheritOption: true, SetOption: true}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: roleMidAllowedID, OID: roleMidAllowedOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "mid_allowed"},
			Role: &model.RoleMetadata{
				MemberOf:    []string{"owner_role"},
				Memberships: []model.RoleMembership{{Role: "owner_role", InheritOption: true, SetOption: true}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: roleTransAllowedID, OID: roleTransAllowedOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "trans_allowed"},
			Role: &model.RoleMetadata{
				CanLogin:    true,
				MemberOf:    []string{"mid_allowed"},
				Memberships: []model.RoleMembership{{Role: "mid_allowed", InheritOption: true, SetOption: true}},
			},
		}, limits),
	}}

	statsReader := testStatsReader{
		ts: 42,
		tables: map[model.ObjectID]*statistics.Table{
			plainTableID: {LiveRows: statistics.Count{Known: true, Value: 10}, Columns: []statistics.Column{{ID: 1, Layout: intLayout, Distinct: 10}}},
			rlsTableID:   {LiveRows: statistics.Count{Known: true, Value: 20}, Columns: []statistics.Column{{ID: 1, Layout: intLayout, Distinct: 20}}},
		},
	}
	seqLookup := testSequenceLookup{
		states: map[schema.SequenceIncarnation]schema.SequenceState{
			101: {Incarnation: 101, Last: 77, Called: true},
		},
	}
	baseOptions := SourceOptions{
		Snapshot:           SnapshotFactoryFunc(func(context.Context, ReadView) (Snapshot, error) { return snapshot, nil }),
		Registry:           bootstrap,
		Statistics:         testStatsFactory{reader: statsReader},
		Sequences:          seqLookup,
		Database:           Database{Name: "testdb", RoleOID: 10, RoleName: "embedded", RoleInherit: true, RoleCanLogin: true, RoleConnectionLimit: -1},
		MaxDescriptors:     128,
		MaxDescriptorBytes: limits.MaxBytes,
		MaxDescriptorItems: limits.MaxItems,
		MaxDescriptorDepth: limits.MaxDepth,
		MaxBytes:           1 << 20,
	}
	view := testReadView{ts: 42}

	// 1. pg_roles emits rolinherit = !role.NoInherit.
	pgRoles, ok := bootstrap.Lookup("pg_catalog", "pg_roles")
	if !ok {
		t.Fatal("pg_roles missing")
	}
	rolNameIdx := ws7ColIndex(t, pgRoles, "rolname")
	rolInheritIdx := ws7ColIndex(t, pgRoles, "rolinherit")
	gotInherit := make(map[string]bool)
	if err := generateRows(t.Context(), snapshot, view, pgRoles, baseOptions, func(row []model.Value) error {
		gotInherit[row[rolNameIdx].StrVal] = row[rolInheritIdx].IntVal != 0
		return nil
	}); err != nil {
		t.Fatalf("pg_roles: %v", err)
	}
	if !gotInherit["owner_role"] || gotInherit["noinherit_member"] || !gotInherit["explicit_noinherit"] || gotInherit["explicit_inherit"] {
		t.Fatalf("pg_roles rolinherit mismatch: %+v", gotInherit)
	}

	// 2. pg_stats, pg_sequences, and Source.SequenceData enforce InheritOption / !NoInherit.
	pgStats, ok := bootstrap.Lookup("pg_catalog", "pg_stats")
	if !ok {
		t.Fatal("pg_stats missing")
	}
	statsTableIdx := ws7ColIndex(t, pgStats, "tablename")

	pgSequences, ok := bootstrap.Lookup("pg_catalog", "pg_sequences")
	if !ok {
		t.Fatal("pg_sequences missing")
	}
	seqLastValIdx := ws7ColIndex(t, pgSequences, "last_value")

	bothTables := []string{"plain_tbl", "rls_tbl"}
	for _, tc := range []struct {
		role         string
		wantStats    []string
		wantSeqValue bool
	}{
		{"owner_role", bothTables, true},
		{"noinherit_member", nil, false},
		{"explicit_noinherit", nil, false},
		{"explicit_inherit", bothTables, true},
		{"trans_blocked", nil, false},
		{"trans_allowed", bothTables, true},
	} {
		opts := baseOptions
		opts.Settings = testRoleSettings{role: tc.role}

		var gotTables []string
		if err := generateRows(t.Context(), snapshot, view, pgStats, opts, func(row []model.Value) error {
			gotTables = append(gotTables, row[statsTableIdx].StrVal)
			return nil
		}); err != nil {
			t.Fatalf("pg_stats(%s): %v", tc.role, err)
		}
		slices.Sort(gotTables)
		if !slices.Equal(gotTables, tc.wantStats) {
			t.Errorf("pg_stats(role=%q) = %v, want %v", tc.role, gotTables, tc.wantStats)
		}

		var lastVal model.Value
		seenSeq := false
		if err := generateRows(t.Context(), snapshot, view, pgSequences, opts, func(row []model.Value) error {
			seenSeq = true
			lastVal = row[seqLastValIdx]
			return nil
		}); err != nil {
			t.Fatalf("pg_sequences(%s): %v", tc.role, err)
		}
		if !seenSeq {
			t.Fatalf("pg_sequences(%s): sequence row missing", tc.role)
		}
		if tc.wantSeqValue {
			if lastVal.IsNull || lastVal.IntVal != 77 {
				t.Errorf("pg_sequences(%s) last_value = %+v, want 77", tc.role, lastVal)
			}
		} else if !lastVal.IsNull {
			t.Errorf("pg_sequences(%s) leaked last_value = %+v, want NULL", tc.role, lastVal)
		}

		src := &Source{options: opts, view: view}
		val, err := src.SequenceData(t.Context(), seqOID)
		if tc.wantSeqValue {
			if err != nil {
				t.Errorf("SequenceData(%s) unexpected error: %v", tc.role, err)
			} else if len(val.ArrayVal) != 2 || val.ArrayVal[0].IntVal != 77 || val.ArrayVal[1].IntVal == 0 {
				t.Errorf("SequenceData(%s) = %+v, want (77, true)", tc.role, val)
			}
		} else {
			var sqlErr *model.Error
			if !errors.As(err, &sqlErr) || sqlErr.Code != "42501" {
				t.Errorf("SequenceData(%s) err = %v, want 42501", tc.role, err)
			}
		}
	}
}

func TestWS7NonDefaultOwnersMatviewIndexesAndGINMetadata(t *testing.T) {
	manifest := nativeCatalogFixture(t)
	bootstrap, err := NewBootstrapRegistry(manifest.RegistryConfig())
	if err != nil {
		t.Fatal(err)
	}
	limits := model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 128, MaxDepth: 16}

	ginOps, ok := builtin.LookupOperatorClassName("gin", "jsonb_ops")
	if !ok {
		t.Fatal("builtin gin jsonb_ops operator class missing")
	}
	btreeIntOps, ok := builtin.LookupDefaultOperatorClass("btree", 23)
	if !ok {
		t.Fatal("builtin btree int4 default operator class missing")
	}

	const (
		aliceRoleID     model.ObjectID = 941001
		aliceRoleOID    model.OID      = 941001
		bobRoleID       model.ObjectID = 941002
		bobRoleOID      model.OID      = 941002
		aliceSchemaID   model.ObjectID = 941010
		aliceSchemaOID  model.OID      = 941010
		bobSchemaID     model.ObjectID = 941011
		bobSchemaOID    model.OID      = 941011
		viewAliceID     model.ObjectID = 941020
		viewAliceOID    model.OID      = 941020
		viewAliceRowID  model.ObjectID = 941021
		viewAliceRowOID model.OID      = 941021
		viewBobID       model.ObjectID = 941022
		viewBobOID      model.OID      = 941022
		viewBobRowID    model.ObjectID = 941023
		viewBobRowOID   model.OID      = 941023
		seqAliceID      model.ObjectID = 941030
		seqAliceOID     model.OID      = 941030
		seqBobID        model.ObjectID = 941031
		seqBobOID       model.OID      = 941031
		mvID            model.ObjectID = 941040
		mvOID           model.OID      = 941040
		mvRowID         model.ObjectID = 941041
		mvRowOID        model.OID      = 941041
		mvIdxID         model.ObjectID = 941042
		mvIdxOID        model.OID      = 941042
		docTableID      model.ObjectID = 941050
		docTableOID     model.OID      = 941050
		docRowID        model.ObjectID = 941051
		docRowOID       model.OID      = 941051
		ginIdxID        model.ObjectID = 941052
		ginIdxOID       model.OID      = 941052
		btreeIdxID      model.ObjectID = 941053
		btreeIdxOID     model.OID      = 941053
	)

	intLayout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	jsonbLayout := model.TypeLayout{Type: model.Type{ID: 3802, Storage: model.TypeJSONB, Modifier: -1}}

	makeRowType := func(schemaID model.ObjectID, id model.ObjectID, oid model.OID, relID model.ObjectID, name string, cols []model.ColumnDescriptor) *model.Descriptor {
		children := make([]model.TypeLayout, len(cols))
		fieldNames := make([]string, len(cols))
		for i, c := range cols {
			children[i] = c.Layout
			fieldNames[i] = c.Name
		}
		compLayout := model.TypeLayout{
			Type:       model.Type{ID: model.TypeID(oid), Storage: model.TypeComposite, Modifier: -1},
			FieldNames: fieldNames,
			Children:   children,
		}
		return ws7MustDesc(t, model.DescriptorSpec{
			ID: id, OID: oid, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: schemaID, Kind: model.ObjectType, Name: name},
			Dependencies: []model.Dependency{{Object: relID, Version: 1}},
			Type: &model.TypeMetadata{
				Kind: model.TypeKindComposite, Owner: 10, Layout: compLayout,
				Array: id + 1000, Relation: relID, FieldIDHighWatermark: model.ColumnID(len(cols)),
				Fields: cols,
			},
		}, limits)
	}

	idCol := []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout}}
	docCols := []model.ColumnDescriptor{
		{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout},
		{ID: 2, Name: "doc", State: model.StatePublic, Layout: jsonbLayout},
	}

	snapshot := nativeTypeCatalogSnapshot{descriptors: []*model.Descriptor{
		ws7MustDesc(t, model.DescriptorSpec{
			ID: manifest.InformationSchema.ObjectID, OID: manifest.InformationSchema.OID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "information_schema"},
			Schema: &model.SchemaMetadata{Owner: 10},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: aliceRoleID, OID: aliceRoleOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "alice"},
			Role: &model.RoleMetadata{CanLogin: true},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: bobRoleID, OID: bobRoleOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "bob"},
			Role: &model.RoleMetadata{CanLogin: true},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: aliceSchemaID, OID: aliceSchemaOID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "s_alice"},
			Schema: &model.SchemaMetadata{Owner: aliceRoleOID, OwnerName: "alice"},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: bobSchemaID, OID: bobSchemaOID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "s_bob"},
			Schema: &model.SchemaMetadata{Owner: bobRoleOID},
		}, limits),
		makeRowType(aliceSchemaID, viewAliceRowID, viewAliceRowOID, viewAliceID, "v_alice", idCol),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: viewAliceID, OID: viewAliceOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: aliceSchemaID, Kind: model.ObjectView, Name: "v_alice"},
			View: &model.ViewMetadata{
				Owner: aliceRoleOID, OwnerName: "alice", RowType: viewAliceRowID,
				Columns: idCol, Definition: "SELECT 1 AS id",
				Query: model.ExpressionDefinition{SemanticVersion: 1, Encoding: []byte{1}},
			},
		}, limits),
		makeRowType(bobSchemaID, viewBobRowID, viewBobRowOID, viewBobID, "v_bob", idCol),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: viewBobID, OID: viewBobOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: bobSchemaID, Kind: model.ObjectView, Name: "v_bob"},
			View: &model.ViewMetadata{
				Owner: bobRoleOID, RowType: viewBobRowID,
				Columns: idCol, Definition: "SELECT 2 AS id",
				Query: model.ExpressionDefinition{SemanticVersion: 1, Encoding: []byte{1}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: seqAliceID, OID: seqAliceOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: aliceSchemaID, Kind: model.ObjectSequence, Name: "seq_alice"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Sequence: &model.SequenceMetadata{
				Owner: aliceRoleOID, OwnerName: "alice", Identity: 1, Incarnation: 1,
				Type:  model.Type{ID: 20, Storage: model.TypeInt64, Modifier: -1},
				Start: 1, Increment: 1, Min: 1, Max: 1000, Cache: 1,
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: seqBobID, OID: seqBobOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: bobSchemaID, Kind: model.ObjectSequence, Name: "seq_bob"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Sequence: &model.SequenceMetadata{
				Owner: bobRoleOID, Identity: 2, Incarnation: 2,
				Type:  model.Type{ID: 20, Storage: model.TypeInt64, Modifier: -1},
				Start: 1, Increment: 1, Min: 1, Max: 1000, Cache: 1,
			},
		}, limits),
		makeRowType(aliceSchemaID, mvRowID, mvRowOID, mvID, "mv_alice", idCol),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: mvID, OID: mvOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: aliceSchemaID, Kind: model.ObjectMaterializedView, Name: "mv_alice"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Table: &model.TableMetadata{
				Owner: aliceRoleOID, OwnerName: "alice", RowType: mvRowID, ColumnIDHighWatermark: 1,
				Columns: idCol, Indexes: []model.ObjectID{mvIdxID},
			},
			View: &model.ViewMetadata{
				Owner: aliceRoleOID, OwnerName: "alice", RowType: mvRowID,
				Columns: idCol, Definition: "SELECT 1 AS id", Populated: true,
				Query: model.ExpressionDefinition{SemanticVersion: 1, Encoding: []byte{1}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: mvIdxID, OID: mvIdxOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: aliceSchemaID, Kind: model.ObjectIndex, Name: "mv_alice_id_idx"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Index: &model.IndexMetadata{
				Owner: aliceRoleOID, Table: mvID,
				Keys: []model.KeyElement{{Column: 1, Type: intLayout.Type, OperatorClass: btreeIntOps.ID}},
			},
		}, limits),
		makeRowType(aliceSchemaID, docRowID, docRowOID, docTableID, "docs", docCols),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: docTableID, OID: docTableOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: aliceSchemaID, Kind: model.ObjectTable, Name: "docs"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Table: &model.TableMetadata{
				Owner: aliceRoleOID, OwnerName: "alice", RowType: docRowID, ColumnIDHighWatermark: 2,
				Columns: docCols, Indexes: []model.ObjectID{ginIdxID, btreeIdxID},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: ginIdxID, OID: ginIdxOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: aliceSchemaID, Kind: model.ObjectIndex, Name: "docs_doc_gin_idx"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Index: &model.IndexMetadata{
				Owner: aliceRoleOID, Table: docTableID, Method: "gin", OpClass: "jsonb_ops",
				Keys: []model.KeyElement{{Column: 2, Type: jsonbLayout.Type, OperatorClass: ginOps.ID}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: btreeIdxID, OID: btreeIdxOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: aliceSchemaID, Kind: model.ObjectIndex, Name: "docs_id_btree_idx"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Index: &model.IndexMetadata{
				Owner: aliceRoleOID, Table: docTableID,
				Keys: []model.KeyElement{{Column: 1, Type: intLayout.Type, OperatorClass: btreeIntOps.ID, Descending: true, NullsFirst: true}},
			},
		}, limits),
	}}

	statsReader := testStatsReader{ts: 1, tables: map[model.ObjectID]*statistics.Table{}}
	opts := SourceOptions{
		Registry:           bootstrap,
		Statistics:         testStatsFactory{reader: statsReader},
		Sequences:          testSequenceLookup{},
		Database:           Database{Name: "testdb", RoleOID: 10, RoleName: "embedded", RoleInherit: true, RoleCanLogin: true, RoleConnectionLimit: -1},
		MaxDescriptors:     128,
		MaxDescriptorBytes: limits.MaxBytes,
		MaxDescriptorItems: limits.MaxItems,
		MaxDescriptorDepth: limits.MaxDepth,
		MaxBytes:           1 << 20,
	}
	view := testReadView{ts: 1}

	// 1. information_schema.schemata resolves non-default owners via OwnerName and ObjectRole OID lookup.
	schemata, ok := bootstrap.Lookup("information_schema", "schemata")
	if !ok {
		t.Fatal("information_schema.schemata missing")
	}
	schNameIdx := ws7ColIndex(t, schemata, "schema_name")
	schOwnerIdx := ws7ColIndex(t, schemata, "schema_owner")
	gotSchemaOwners := make(map[string]string)
	if err := generateRows(t.Context(), snapshot, view, schemata, opts, func(row []model.Value) error {
		gotSchemaOwners[row[schNameIdx].StrVal] = row[schOwnerIdx].StrVal
		return nil
	}); err != nil {
		t.Fatalf("information_schema.schemata: %v", err)
	}
	if gotSchemaOwners["s_alice"] != "alice" || gotSchemaOwners["s_bob"] != "bob" {
		t.Fatalf("schemata owners mismatch: %+v", gotSchemaOwners)
	}

	// 2. pg_views resolves non-default owners for regular views (Table == nil).
	pgViews, ok := bootstrap.Lookup("pg_catalog", "pg_views")
	if !ok {
		t.Fatal("pg_views missing")
	}
	vNameIdx := ws7ColIndex(t, pgViews, "viewname")
	vOwnerIdx := ws7ColIndex(t, pgViews, "viewowner")
	gotViewOwners := make(map[string]string)
	if err := generateRows(t.Context(), snapshot, view, pgViews, opts, func(row []model.Value) error {
		gotViewOwners[row[vNameIdx].StrVal] = row[vOwnerIdx].StrVal
		return nil
	}); err != nil {
		t.Fatalf("pg_views: %v", err)
	}
	if gotViewOwners["v_alice"] != "alice" || gotViewOwners["v_bob"] != "bob" {
		t.Fatalf("pg_views owners mismatch: %+v", gotViewOwners)
	}

	// 3. pg_sequences resolves non-default owners via OwnerName and ObjectRole OID lookup.
	pgSeqs, ok := bootstrap.Lookup("pg_catalog", "pg_sequences")
	if !ok {
		t.Fatal("pg_sequences missing")
	}
	sNameIdx := ws7ColIndex(t, pgSeqs, "sequencename")
	sOwnerIdx := ws7ColIndex(t, pgSeqs, "sequenceowner")
	gotSeqOwners := make(map[string]string)
	if err := generateRows(t.Context(), snapshot, view, pgSeqs, opts, func(row []model.Value) error {
		gotSeqOwners[row[sNameIdx].StrVal] = row[sOwnerIdx].StrVal
		return nil
	}); err != nil {
		t.Fatalf("pg_sequences: %v", err)
	}
	if gotSeqOwners["seq_alice"] != "alice" || gotSeqOwners["seq_bob"] != "bob" {
		t.Fatalf("pg_sequences owners mismatch: %+v", gotSeqOwners)
	}

	// 4. pg_class reports relam=2742 for GIN indexes and relam=403 for btree indexes.
	pgClass, ok := bootstrap.Lookup("pg_catalog", "pg_class")
	if !ok {
		t.Fatal("pg_class missing")
	}
	relNameIdx := ws7ColIndex(t, pgClass, "relname")
	relAmIdx := ws7ColIndex(t, pgClass, "relam")
	gotRelAm := make(map[string]int64)
	if err := generateRows(t.Context(), snapshot, view, pgClass, opts, func(row []model.Value) error {
		gotRelAm[row[relNameIdx].StrVal] = row[relAmIdx].IntVal
		return nil
	}); err != nil {
		t.Fatalf("pg_class: %v", err)
	}
	if gotRelAm["docs_doc_gin_idx"] != 2742 {
		t.Fatalf("GIN index relam = %d, want 2742", gotRelAm["docs_doc_gin_idx"])
	}
	if gotRelAm["docs_id_btree_idx"] != 403 || gotRelAm["mv_alice_id_idx"] != 403 {
		t.Fatalf("btree index relam mismatch: btree=%d mv=%d", gotRelAm["docs_id_btree_idx"], gotRelAm["mv_alice_id_idx"])
	}

	// 5. pg_index and pg_indexes include materialized view indexes and omit btree sort/nulls on GIN indexdef.
	pgIndex, ok := bootstrap.Lookup("pg_catalog", "pg_index")
	if !ok {
		t.Fatal("pg_index missing")
	}
	indRelIdx := ws7ColIndex(t, pgIndex, "indexrelid")
	indTargetIdx := ws7ColIndex(t, pgIndex, "indrelid")
	gotIndTargets := make(map[model.OID]model.OID)
	if err := generateRows(t.Context(), snapshot, view, pgIndex, opts, func(row []model.Value) error {
		gotIndTargets[model.OID(row[indRelIdx].IntVal)] = model.OID(row[indTargetIdx].IntVal)
		return nil
	}); err != nil {
		t.Fatalf("pg_index: %v", err)
	}
	if gotIndTargets[mvIdxOID] != mvOID {
		t.Fatalf("pg_index matview index target = %d, want %d", gotIndTargets[mvIdxOID], mvOID)
	}

	pgIndexes, ok := bootstrap.Lookup("pg_catalog", "pg_indexes")
	if !ok {
		t.Fatal("pg_indexes missing")
	}
	ixNameIdx := ws7ColIndex(t, pgIndexes, "indexname")
	ixTableIdx := ws7ColIndex(t, pgIndexes, "tablename")
	ixDefIdx := ws7ColIndex(t, pgIndexes, "indexdef")
	gotIndexDefs := make(map[string]string)
	gotIndexTables := make(map[string]string)
	if err := generateRows(t.Context(), snapshot, view, pgIndexes, opts, func(row []model.Value) error {
		gotIndexDefs[row[ixNameIdx].StrVal] = row[ixDefIdx].StrVal
		gotIndexTables[row[ixNameIdx].StrVal] = row[ixTableIdx].StrVal
		return nil
	}); err != nil {
		t.Fatalf("pg_indexes: %v", err)
	}
	if gotIndexTables["mv_alice_id_idx"] != "mv_alice" {
		t.Fatalf("pg_indexes matview tablename = %q, want mv_alice", gotIndexTables["mv_alice_id_idx"])
	}
	ginDef := gotIndexDefs["docs_doc_gin_idx"]
	if !strings.Contains(ginDef, `USING "gin"`) {
		t.Fatalf("GIN indexdef = %q, want USING \"gin\"", ginDef)
	}
	if strings.Contains(ginDef, "DESC") || strings.Contains(ginDef, "NULLS FIRST") || strings.Contains(ginDef, "NULLS LAST") {
		t.Fatalf("GIN indexdef must not emit btree ordering/nulls: %q", ginDef)
	}
	btreeDef := gotIndexDefs["docs_id_btree_idx"]
	if !strings.Contains(btreeDef, `USING "btree"`) || !strings.Contains(btreeDef, "DESC NULLS FIRST") {
		t.Fatalf("btree indexdef = %q, want USING \"btree\" with DESC NULLS FIRST", btreeDef)
	}
}

func TestWS7NestedDomainsAndInformationSchemaUsageViews(t *testing.T) {
	manifest := nativeCatalogFixture(t)
	bootstrap, err := NewBootstrapRegistry(manifest.RegistryConfig())
	if err != nil {
		t.Fatal(err)
	}
	limits := model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 128, MaxDepth: 16}

	btreeIntOps, ok := builtin.LookupDefaultOperatorClass("btree", 23)
	if !ok {
		t.Fatal("builtin btree int4 default operator class missing")
	}

	const (
		publicSchemaID   model.ObjectID = 942000
		publicSchemaOID  model.OID      = 942000
		d1ID             model.ObjectID = 942001
		d1OID            model.OID      = 942001
		d1ArrID          model.ObjectID = 942002
		d1ArrOID         model.OID      = 942002
		d2ID             model.ObjectID = 942003
		d2OID            model.OID      = 942003
		d2ArrID          model.ObjectID = 942004
		d2ArrOID         model.OID      = 942004
		compTypeID       model.ObjectID = 942010
		compTypeOID      model.OID      = 942010
		compArrID        model.ObjectID = 942011
		compArrOID       model.OID      = 942011
		compRelID        model.ObjectID = 942012
		compRelOID       model.OID      = 942012
		typedTableID     model.ObjectID = 942020
		typedTableOID    model.OID      = 942020
		typedRowID       model.ObjectID = 942021
		typedRowOID      model.OID      = 942021
		typedRowArrID    model.ObjectID = 942022
		typedRowArrOID   model.OID      = 942022
		baseTableID      model.ObjectID = 942030
		baseTableOID     model.OID      = 942030
		baseRowID        model.ObjectID = 942031
		baseRowOID       model.OID      = 942031
		baseRowArrID     model.ObjectID = 942032
		baseRowArrOID    model.OID      = 942032
		pkIdxID          model.ObjectID = 942033
		pkIdxOID         model.OID      = 942033
		uniqIdxID        model.ObjectID = 942034
		uniqIdxOID       model.OID      = 942034
		uniqNndIdxID     model.ObjectID = 942035
		uniqNndIdxOID    model.OID      = 942035
		seqID            model.ObjectID = 942040
		seqOID           model.OID      = 942040
		calleeRoutineID  model.ObjectID = 942050
		calleeRoutineOID model.OID      = 942050
		callerRoutineID  model.ObjectID = 942051
		callerRoutineOID model.OID      = 942051
		viewID           model.ObjectID = 942060
		viewOID          model.OID      = 942060
		viewRowID        model.ObjectID = 942061
		viewRowOID       model.OID      = 942061
		viewRowArrID     model.ObjectID = 942062
		viewRowArrOID    model.OID      = 942062
	)

	intLayout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	d1Layout := model.TypeLayout{Type: model.Type{ID: model.TypeID(d1OID), Storage: model.TypeInt64, Modifier: -1}}
	d1ArrLayout := model.TypeLayout{Type: model.Type{ID: model.TypeID(d1ArrOID), Storage: model.TypeArray, Modifier: -1}, Children: []model.TypeLayout{d1Layout}}
	d2Layout := model.TypeLayout{Type: model.Type{ID: model.TypeID(d2OID), Storage: model.TypeInt64, Modifier: -1}}
	d2ArrLayout := model.TypeLayout{Type: model.Type{ID: model.TypeID(d2ArrOID), Storage: model.TypeArray, Modifier: -1}, Children: []model.TypeLayout{d2Layout}}

	compCols := []model.ColumnDescriptor{{ID: 1, Name: "a", State: model.StatePublic, Layout: intLayout}}
	compLayout := model.TypeLayout{Type: model.Type{ID: model.TypeID(compTypeOID), Storage: model.TypeComposite, Modifier: -1}, FieldNames: []string{"a"}, Children: []model.TypeLayout{intLayout}}
	compArrLayout := model.TypeLayout{Type: model.Type{ID: model.TypeID(compArrOID), Storage: model.TypeArray, Modifier: -1}, Children: []model.TypeLayout{compLayout}}

	makeRowTypePair := func(rowID model.ObjectID, rowOID model.OID, arrID model.ObjectID, arrOID model.OID, relID model.ObjectID, name string, cols []model.ColumnDescriptor) (*model.Descriptor, *model.Descriptor) {
		children := make([]model.TypeLayout, len(cols))
		fieldNames := make([]string, len(cols))
		for i, c := range cols {
			children[i] = c.Layout
			fieldNames[i] = c.Name
		}
		rowLayout := model.TypeLayout{Type: model.Type{ID: model.TypeID(rowOID), Storage: model.TypeComposite, Modifier: -1}, FieldNames: fieldNames, Children: children}
		arrLayout := model.TypeLayout{Type: model.Type{ID: model.TypeID(arrOID), Storage: model.TypeArray, Modifier: -1}, Children: []model.TypeLayout{rowLayout}}
		rowDesc := ws7MustDesc(t, model.DescriptorSpec{
			ID: rowID, OID: rowOID, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: name},
			Dependencies: []model.Dependency{{Object: relID, Version: 1}},
			Type: &model.TypeMetadata{
				Kind: model.TypeKindComposite, Owner: 10, Layout: rowLayout,
				Array: arrID, Relation: relID, FieldIDHighWatermark: model.ColumnID(len(cols)),
				Fields: cols,
			},
		}, limits)
		arrDesc := ws7MustDesc(t, model.DescriptorSpec{
			ID: arrID, OID: arrOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: "_" + name},
			Type: &model.TypeMetadata{Kind: model.TypeKindArray, Owner: 10, Layout: arrLayout, Base: rowID, BaseLayout: rowLayout},
		}, limits)
		return rowDesc, arrDesc
	}

	baseCols := []model.ColumnDescriptor{
		{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout, Nullable: false},
		{ID: 2, Name: "d2col", State: model.StatePublic, Layout: d2Layout, Nullable: true},
		{ID: 3, Name: "u2", State: model.StatePublic, Layout: intLayout, Nullable: true},
	}
	viewCols := []model.ColumnDescriptor{{ID: 1, Name: "v", State: model.StatePublic, Layout: intLayout, Nullable: true}}
	typedRowDesc, typedArrDesc := makeRowTypePair(typedRowID, typedRowOID, typedRowArrID, typedRowArrOID, typedTableID, "typed_tbl", compCols)
	baseRowDesc, baseArrDesc := makeRowTypePair(baseRowID, baseRowOID, baseRowArrID, baseRowArrOID, baseTableID, "base_tbl", baseCols)
	viewRowDesc, viewArrDesc := makeRowTypePair(viewRowID, viewRowOID, viewRowArrID, viewRowArrOID, viewID, "base_view", viewCols)

	snapshot := nativeTypeCatalogSnapshot{descriptors: []*model.Descriptor{
		ws7MustDesc(t, model.DescriptorSpec{
			ID: manifest.InformationSchema.ObjectID, OID: manifest.InformationSchema.OID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "information_schema"},
			Schema: &model.SchemaMetadata{Owner: 10},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: publicSchemaID, OID: publicSchemaOID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "public"},
			Schema: &model.SchemaMetadata{Owner: 10},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: d1ID, OID: d1OID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: "d1"},
			Type: &model.TypeMetadata{Kind: model.TypeKindDomain, Owner: 10, Layout: d1Layout, Array: d1ArrID, BaseLayout: intLayout, NotNull: true},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: d1ArrID, OID: d1ArrOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: "_d1"},
			Type: &model.TypeMetadata{Kind: model.TypeKindArray, Owner: 10, Layout: d1ArrLayout, Base: d1ID, BaseLayout: d1Layout},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: d2ID, OID: d2OID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: "d2"},
			Type: &model.TypeMetadata{Kind: model.TypeKindDomain, Owner: 10, Layout: d2Layout, Array: d2ArrID, Base: d1ID, BaseLayout: d1Layout, NotNull: false},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: d2ArrID, OID: d2ArrOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: "_d2"},
			Type: &model.TypeMetadata{Kind: model.TypeKindArray, Owner: 10, Layout: d2ArrLayout, Base: d2ID, BaseLayout: d2Layout},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: compRelID, OID: compRelOID, Version: 1, State: model.StatePublic,
			Name:              model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectCompositeRelation, Name: "my_comp"},
			CompositeRelation: &model.CompositeRelationMetadata{Owner: 10, RowType: compTypeID, FieldIDHighWatermark: 1, Columns: compCols},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: compTypeID, OID: compTypeOID, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: "my_comp"},
			Dependencies: []model.Dependency{{Object: compRelID, Version: 1}},
			Type:         &model.TypeMetadata{Kind: model.TypeKindComposite, Owner: 10, Layout: compLayout, Array: compArrID, Relation: compRelID, FieldIDHighWatermark: 1, Fields: compCols},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: compArrID, OID: compArrOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: "_my_comp"},
			Type: &model.TypeMetadata{Kind: model.TypeKindArray, Owner: 10, Layout: compArrLayout, Base: compTypeID, BaseLayout: compLayout},
		}, limits),
		typedRowDesc, typedArrDesc,
		ws7MustDesc(t, model.DescriptorSpec{
			ID: typedTableID, OID: typedTableOID, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectTable, Name: "typed_tbl"},
			Physical:     model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Dependencies: []model.Dependency{{Object: compTypeID, Version: 1}},
			Table: &model.TableMetadata{
				Owner: 10, RowType: typedRowID, TypedOf: compTypeID,
				TypedColumns:          []model.TypedColumnMapping{{Field: 1, Column: 1}},
				ColumnIDHighWatermark: 1, Columns: compCols,
			},
		}, limits),
		baseRowDesc, baseArrDesc,
		ws7MustDesc(t, model.DescriptorSpec{
			ID: pkIdxID, OID: pkIdxOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectIndex, Name: "base_tbl_pkey"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Index:    &model.IndexMetadata{Owner: 10, Table: baseTableID, Unique: true, Keys: []model.KeyElement{{Column: 1, Type: intLayout.Type, OperatorClass: btreeIntOps.ID}}},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: uniqIdxID, OID: uniqIdxOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectIndex, Name: "base_tbl_d2_key"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Index:    &model.IndexMetadata{Owner: 10, Table: baseTableID, Unique: true, Keys: []model.KeyElement{{Column: 2, Type: d2Layout.Type, OperatorClass: btreeIntOps.ID}}},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: uniqNndIdxID, OID: uniqNndIdxOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectIndex, Name: "base_tbl_u2_key"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Index:    &model.IndexMetadata{Owner: 10, Table: baseTableID, Unique: true, NullsNotDistinct: true, Keys: []model.KeyElement{{Column: 3, Type: intLayout.Type, OperatorClass: btreeIntOps.ID}}},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: baseTableID, OID: baseTableOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectTable, Name: "base_tbl"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Table: &model.TableMetadata{
				Owner: 10, RowType: baseRowID, ColumnIDHighWatermark: 3, Columns: baseCols,
				Indexes: []model.ObjectID{pkIdxID, uniqIdxID, uniqNndIdxID},
				Constraints: []model.ConstraintDescriptor{
					{ID: 942101, OID: 942101, Name: "base_tbl_pkey", Kind: model.ConstraintPrimaryKey, Columns: []model.ColumnID{1}, Index: pkIdxID, Enforced: true, Validated: true},
					{ID: 942102, OID: 942102, Name: "base_tbl_d2_key", Kind: model.ConstraintUnique, Columns: []model.ColumnID{2}, Index: uniqIdxID, Enforced: true, Validated: true},
					{ID: 942103, OID: 942103, Name: "base_tbl_u2_key", Kind: model.ConstraintUnique, Columns: []model.ColumnID{3}, Index: uniqNndIdxID, Enforced: true, Validated: true},
				},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: seqID, OID: seqOID, Version: 1, State: model.StatePublic,
			Name:     model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectSequence, Name: "base_seq"},
			Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Sequence: &model.SequenceMetadata{
				Owner: 10, Identity: 1, Incarnation: 1,
				Type:  model.Type{ID: 20, Storage: model.TypeInt64, Modifier: -1},
				Start: 1, Increment: 1, Min: 1, Max: 1000, Cache: 1,
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: calleeRoutineID, OID: calleeRoutineOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectRoutine, Name: "callee", Signature: "()"},
			Routine: &model.RoutineMetadata{
				Owner: 10, Language: "sql", LanguageOID: 14, Volatility: "immutable", Parallel: "safe",
				Cost: 100, Result: intLayout, Source: "SELECT 1",
				Body: model.ExpressionDefinition{SemanticVersion: 1, SQL: "SELECT 1", Encoding: []byte{1}},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: callerRoutineID, OID: callerRoutineOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectRoutine, Name: "caller", Signature: "()"},
			Dependencies: []model.Dependency{
				{Object: baseTableID, Version: 1, Column: 1},
				{Object: seqID, Version: 1, Column: 0},
				{Object: calleeRoutineID, Version: 1, Column: 0},
			},
			Routine: &model.RoutineMetadata{
				Owner: 10, Language: "sql", LanguageOID: 14, Volatility: "volatile", Parallel: "safe",
				Cost: 100, Result: intLayout, Source: "SELECT callee()",
				Body: model.ExpressionDefinition{SemanticVersion: 1, SQL: "SELECT callee()", Encoding: []byte{1}},
			},
		}, limits),
		viewRowDesc, viewArrDesc,
		ws7MustDesc(t, model.DescriptorSpec{
			ID: viewID, OID: viewOID, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectView, Name: "base_view"},
			Dependencies: []model.Dependency{{Object: calleeRoutineID, Version: 1, Column: 0}},
			View: &model.ViewMetadata{
				Owner: 10, RowType: viewRowID, Columns: viewCols, Definition: "SELECT callee() AS v",
				Query: model.ExpressionDefinition{SemanticVersion: 1, Encoding: []byte{1}},
			},
		}, limits),
	}}

	opts := SourceOptions{
		Registry:           bootstrap,
		Database:           Database{Name: "testdb", RoleOID: 10, RoleName: "embedded", RoleInherit: true, RoleCanLogin: true, RoleConnectionLimit: -1},
		MaxDescriptors:     128,
		MaxDescriptorBytes: limits.MaxBytes,
		MaxDescriptorItems: limits.MaxItems,
		MaxDescriptorDepth: limits.MaxDepth,
		MaxBytes:           1 << 20,
	}
	view := testReadView{ts: 1}

	// 1. Nested domain in pg_type succeeds and inherits underlying base output function.
	pgType, ok := bootstrap.Lookup("pg_catalog", "pg_type")
	if !ok {
		t.Fatal("pg_type missing")
	}
	typOidIdx := ws7ColIndex(t, pgType, "oid")
	typBaseIdx := ws7ColIndex(t, pgType, "typbasetype")
	typInIdx := ws7ColIndex(t, pgType, "typinput")
	typOutIdx := ws7ColIndex(t, pgType, "typoutput")
	foundD2 := false
	if err := generateRows(t.Context(), snapshot, view, pgType, opts, func(row []model.Value) error {
		if model.OID(row[typOidIdx].IntVal) == d2OID {
			foundD2 = true
			if model.OID(row[typBaseIdx].IntVal) != d1OID || row[typInIdx].IntVal != 2597 || row[typOutIdx].IntVal != 43 {
				t.Errorf("pg_type d2 mismatch: base=%d in=%d out=%d", row[typBaseIdx].IntVal, row[typInIdx].IntVal, row[typOutIdx].IntVal)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("pg_type with nested domain: %v", err)
	}
	if !foundD2 {
		t.Fatal("pg_type missing nested domain d2")
	}

	// 2. Nested domain unwraps fully in information_schema.columns and information_schema.domains.
	infoCols, ok := bootstrap.Lookup("information_schema", "columns")
	if !ok {
		t.Fatal("information_schema.columns missing")
	}
	colTblIdx := ws7ColIndex(t, infoCols, "table_name")
	colNameIdx := ws7ColIndex(t, infoCols, "column_name")
	colDomIdx := ws7ColIndex(t, infoCols, "domain_name")
	colDataIdx := ws7ColIndex(t, infoCols, "data_type")
	colUdtIdx := ws7ColIndex(t, infoCols, "udt_name")
	colNullIdx := ws7ColIndex(t, infoCols, "is_nullable")
	foundD2Col := false
	if err := generateRows(t.Context(), snapshot, view, infoCols, opts, func(row []model.Value) error {
		if row[colTblIdx].StrVal == "base_tbl" && row[colNameIdx].StrVal == "d2col" {
			foundD2Col = true
			if row[colDomIdx].StrVal != "d2" || row[colDataIdx].StrVal != "integer" || row[colUdtIdx].StrVal != "int4" || row[colNullIdx].StrVal != "NO" {
				t.Errorf("information_schema.columns d2col mismatch: dom=%q data=%q udt=%q nullable=%q",
					row[colDomIdx].StrVal, row[colDataIdx].StrVal, row[colUdtIdx].StrVal, row[colNullIdx].StrVal)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("information_schema.columns: %v", err)
	}
	if !foundD2Col {
		t.Fatal("information_schema.columns missing d2col")
	}

	infoDoms, ok := bootstrap.Lookup("information_schema", "domains")
	if !ok {
		t.Fatal("information_schema.domains missing")
	}
	domNameIdx := ws7ColIndex(t, infoDoms, "domain_name")
	domDataIdx := ws7ColIndex(t, infoDoms, "data_type")
	domUdtIdx := ws7ColIndex(t, infoDoms, "udt_name")
	foundDomD2 := false
	if err := generateRows(t.Context(), snapshot, view, infoDoms, opts, func(row []model.Value) error {
		if row[domNameIdx].StrVal == "d2" {
			foundDomD2 = true
			if row[domDataIdx].StrVal != "integer" || row[domUdtIdx].StrVal != "int4" {
				t.Errorf("information_schema.domains d2 mismatch: data=%q udt=%q", row[domDataIdx].StrVal, row[domUdtIdx].StrVal)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("information_schema.domains: %v", err)
	}
	if !foundDomD2 {
		t.Fatal("information_schema.domains missing d2")
	}

	// 3. information_schema.tables reports is_typed = YES for typed tables and NO for untyped tables.
	infoTables, ok := bootstrap.Lookup("information_schema", "tables")
	if !ok {
		t.Fatal("information_schema.tables missing")
	}
	tNameIdx := ws7ColIndex(t, infoTables, "table_name")
	tTypedIdx := ws7ColIndex(t, infoTables, "is_typed")
	tUdtNameIdx := ws7ColIndex(t, infoTables, "user_defined_type_name")
	gotIsTyped := make(map[string]string)
	gotTypedUdt := make(map[string]string)
	if err := generateRows(t.Context(), snapshot, view, infoTables, opts, func(row []model.Value) error {
		gotIsTyped[row[tNameIdx].StrVal] = row[tTypedIdx].StrVal
		if !row[tUdtNameIdx].IsNull {
			gotTypedUdt[row[tNameIdx].StrVal] = row[tUdtNameIdx].StrVal
		}
		return nil
	}); err != nil {
		t.Fatalf("information_schema.tables: %v", err)
	}
	if gotIsTyped["typed_tbl"] != "YES" || gotTypedUdt["typed_tbl"] != "my_comp" || gotIsTyped["base_tbl"] != "NO" {
		t.Fatalf("information_schema.tables is_typed mismatch: typed=%q udt=%q base=%q", gotIsTyped["typed_tbl"], gotTypedUdt["typed_tbl"], gotIsTyped["base_tbl"])
	}

	// 4. information_schema.table_constraints leaves nulls_distinct NULL for PRIMARY KEY and YES/NO for UNIQUE.
	infoConstraints, ok := bootstrap.Lookup("information_schema", "table_constraints")
	if !ok {
		t.Fatal("information_schema.table_constraints missing")
	}
	cNameIdx := ws7ColIndex(t, infoConstraints, "constraint_name")
	cNullsIdx := ws7ColIndex(t, infoConstraints, "nulls_distinct")
	gotNullsDistinct := make(map[string]model.Value)
	if err := generateRows(t.Context(), snapshot, view, infoConstraints, opts, func(row []model.Value) error {
		gotNullsDistinct[row[cNameIdx].StrVal] = row[cNullsIdx]
		return nil
	}); err != nil {
		t.Fatalf("information_schema.table_constraints: %v", err)
	}
	if !gotNullsDistinct["base_tbl_pkey"].IsNull {
		t.Errorf("PRIMARY KEY nulls_distinct = %+v, want NULL", gotNullsDistinct["base_tbl_pkey"])
	}
	if gotNullsDistinct["base_tbl_d2_key"].IsNull || gotNullsDistinct["base_tbl_d2_key"].StrVal != "YES" {
		t.Errorf("UNIQUE nulls_distinct = %+v, want YES", gotNullsDistinct["base_tbl_d2_key"])
	}
	if gotNullsDistinct["base_tbl_u2_key"].IsNull || gotNullsDistinct["base_tbl_u2_key"].StrVal != "NO" {
		t.Errorf("UNIQUE NULLS NOT DISTINCT nulls_distinct = %+v, want NO", gotNullsDistinct["base_tbl_u2_key"])
	}

	// 5. information_schema usage views populate source/target columns accurately.
	wantCallerSpecific := informationSpecificName("caller", callerRoutineOID)
	wantCalleeSpecific := informationSpecificName("callee", calleeRoutineOID)

	rcu, _ := bootstrap.Lookup("information_schema", "routine_column_usage")
	rcuRows := 0
	if err := generateRows(t.Context(), snapshot, view, rcu, opts, func(row []model.Value) error {
		rcuRows++
		if row[ws7ColIndex(t, rcu, "specific_name")].StrVal != wantCallerSpecific ||
			row[ws7ColIndex(t, rcu, "routine_name")].StrVal != "caller" ||
			row[ws7ColIndex(t, rcu, "table_name")].StrVal != "base_tbl" ||
			row[ws7ColIndex(t, rcu, "column_name")].StrVal != "id" {
			t.Errorf("routine_column_usage mismatch: %+v", row)
		}
		return nil
	}); err != nil {
		t.Fatalf("routine_column_usage: %v", err)
	}
	if rcuRows != 1 {
		t.Fatalf("routine_column_usage rows = %d, want 1", rcuRows)
	}

	rtu, _ := bootstrap.Lookup("information_schema", "routine_table_usage")
	rtuRows := 0
	if err := generateRows(t.Context(), snapshot, view, rtu, opts, func(row []model.Value) error {
		rtuRows++
		if row[ws7ColIndex(t, rtu, "specific_name")].StrVal != wantCallerSpecific ||
			row[ws7ColIndex(t, rtu, "routine_name")].StrVal != "caller" ||
			row[ws7ColIndex(t, rtu, "table_name")].StrVal != "base_tbl" {
			t.Errorf("routine_table_usage mismatch: %+v", row)
		}
		return nil
	}); err != nil {
		t.Fatalf("routine_table_usage: %v", err)
	}
	if rtuRows != 1 {
		t.Fatalf("routine_table_usage rows = %d, want 1", rtuRows)
	}

	rsu, _ := bootstrap.Lookup("information_schema", "routine_sequence_usage")
	rsuRows := 0
	if err := generateRows(t.Context(), snapshot, view, rsu, opts, func(row []model.Value) error {
		rsuRows++
		if row[ws7ColIndex(t, rsu, "specific_name")].StrVal != wantCallerSpecific ||
			row[ws7ColIndex(t, rsu, "routine_name")].StrVal != "caller" ||
			row[ws7ColIndex(t, rsu, "sequence_name")].StrVal != "base_seq" {
			t.Errorf("routine_sequence_usage mismatch: %+v", row)
		}
		return nil
	}); err != nil {
		t.Fatalf("routine_sequence_usage: %v", err)
	}
	if rsuRows != 1 {
		t.Fatalf("routine_sequence_usage rows = %d, want 1", rsuRows)
	}

	rru, _ := bootstrap.Lookup("information_schema", "routine_routine_usage")
	rruRows := 0
	if err := generateRows(t.Context(), snapshot, view, rru, opts, func(row []model.Value) error {
		rruRows++
		if row[ws7ColIndex(t, rru, "specific_name")].StrVal != wantCallerSpecific ||
			row[ws7ColIndex(t, rru, "routine_name")].StrVal != wantCalleeSpecific {
			t.Errorf("routine_routine_usage mismatch: specific=%q routine=%q, want %q / %q",
				row[ws7ColIndex(t, rru, "specific_name")].StrVal,
				row[ws7ColIndex(t, rru, "routine_name")].StrVal,
				wantCallerSpecific, wantCalleeSpecific)
		}
		return nil
	}); err != nil {
		t.Fatalf("routine_routine_usage: %v", err)
	}
	if rruRows != 1 {
		t.Fatalf("routine_routine_usage rows = %d, want 1", rruRows)
	}

	vru, _ := bootstrap.Lookup("information_schema", "view_routine_usage")
	vruRows := 0
	if err := generateRows(t.Context(), snapshot, view, vru, opts, func(row []model.Value) error {
		vruRows++
		if row[ws7ColIndex(t, vru, "table_name")].StrVal != "base_view" ||
			row[ws7ColIndex(t, vru, "specific_name")].StrVal != wantCalleeSpecific {
			t.Errorf("view_routine_usage mismatch: table=%q specific=%q, want base_view / %q",
				row[ws7ColIndex(t, vru, "table_name")].StrVal,
				row[ws7ColIndex(t, vru, "specific_name")].StrVal,
				wantCalleeSpecific)
		}
		return nil
	}); err != nil {
		t.Fatalf("view_routine_usage: %v", err)
	}
	if vruRows != 1 {
		t.Fatalf("view_routine_usage rows = %d, want 1", vruRows)
	}
}

func TestWS7UserCollationsStatisticValuesAndVariadicProc(t *testing.T) {
	manifest := nativeCatalogFixture(t)
	bootstrap, err := NewBootstrapRegistry(manifest.RegistryConfig())
	if err != nil {
		t.Fatal(err)
	}
	limits := model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 128, MaxDepth: 16}

	const (
		publicSchemaID  model.ObjectID = 943000
		publicSchemaOID model.OID      = 943000
		collID          model.ObjectID = 943001
		collOID         model.OID      = 943001
		tblID           model.ObjectID = 943010
		tblOID          model.OID      = 943010
		tblRowID        model.ObjectID = 943011
		tblRowOID       model.OID      = 943011
		varProcID       model.ObjectID = 943020
		varProcOID      model.OID      = 943020
		inProcID        model.ObjectID = 943021
		inProcOID       model.OID      = 943021
	)

	intLayout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	textWithUserColl := model.TypeLayout{Type: model.Type{ID: 25, Storage: model.TypeString, Modifier: -1, Collation: model.CollationID(collOID)}}
	numericLayout := model.TypeLayout{Type: model.Type{ID: 1700, Storage: model.TypeNumeric, Modifier: -1}}
	tsLayout := model.TypeLayout{Type: model.Type{ID: 1114, Storage: model.TypeTimestamp, Modifier: -1}}
	dateLayout := model.TypeLayout{Type: model.Type{ID: 1082, Storage: model.TypeTimestamp, Modifier: -1}}
	intervalLayout := model.TypeLayout{Type: model.Type{ID: 1186, Storage: model.TypeInterval, Modifier: -1}}
	uuidLayout := model.TypeLayout{Type: model.Type{ID: 2950, Storage: model.TypeUUID, Modifier: -1}}
	jsonbLayout := model.TypeLayout{Type: model.Type{ID: 3802, Storage: model.TypeJSONB, Modifier: -1}}
	textArrayLayout := catalogLayout(1009, -1)

	tblCols := []model.ColumnDescriptor{
		{ID: 1, Name: "label", State: model.StatePublic, Layout: textWithUserColl, Nullable: true},
		{ID: 2, Name: "amount", State: model.StatePublic, Layout: numericLayout, Nullable: true},
		{ID: 3, Name: "created_at", State: model.StatePublic, Layout: tsLayout, Nullable: true},
		{ID: 4, Name: "day", State: model.StatePublic, Layout: dateLayout, Nullable: true},
		{ID: 5, Name: "span", State: model.StatePublic, Layout: intervalLayout, Nullable: true},
		{ID: 6, Name: "uid", State: model.StatePublic, Layout: uuidLayout, Nullable: true},
		{ID: 7, Name: "payload", State: model.StatePublic, Layout: jsonbLayout, Nullable: true},
	}
	rowChildren := make([]model.TypeLayout, len(tblCols))
	rowNames := make([]string, len(tblCols))
	for i, c := range tblCols {
		rowChildren[i] = c.Layout
		rowNames[i] = c.Name
	}
	rowLayout := model.TypeLayout{Type: model.Type{ID: model.TypeID(tblRowOID), Storage: model.TypeComposite, Modifier: -1}, FieldNames: rowNames, Children: rowChildren}

	snapshot := nativeTypeCatalogSnapshot{descriptors: []*model.Descriptor{
		ws7MustDesc(t, model.DescriptorSpec{
			ID: manifest.InformationSchema.ObjectID, OID: manifest.InformationSchema.OID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "information_schema"},
			Schema: &model.SchemaMetadata{Owner: 10},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: publicSchemaID, OID: publicSchemaOID, Version: 1, State: model.StatePublic,
			Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "public"},
			Schema: &model.SchemaMetadata{Owner: 10},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: collID, OID: collOID, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectCollation, Name: "ci_coll"},
			Description:  "case-insensitive collation",
			Dependencies: []model.Dependency{{Object: publicSchemaID, Version: 1}},
			Collation:    &model.CollationMetadata{Owner: 10, Provider: 'i', Locale: "und-u-ks-level2", Deterministic: false},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: tblRowID, OID: tblRowOID, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectType, Name: "rich_tbl"},
			Dependencies: []model.Dependency{{Object: tblID, Version: 1}},
			Type: &model.TypeMetadata{
				Kind: model.TypeKindComposite, Owner: 10, Layout: rowLayout,
				Array: tblRowID + 1000, Relation: tblID, FieldIDHighWatermark: model.ColumnID(len(tblCols)),
				Fields: tblCols,
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: tblID, OID: tblOID, Version: 1, State: model.StatePublic,
			Name:         model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectTable, Name: "rich_tbl"},
			Physical:     model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
			Dependencies: []model.Dependency{{Object: collID, Version: 1}},
			Table:        &model.TableMetadata{Owner: 10, RowType: tblRowID, ColumnIDHighWatermark: model.ColumnID(len(tblCols)), Columns: tblCols},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: varProcID, OID: varProcOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectRoutine, Name: "var_fn", Signature: "(int4,variadic _text)"},
			Routine: &model.RoutineMetadata{
				Owner: 10, Language: "sql", LanguageOID: 14, Volatility: "immutable", Parallel: "safe",
				Cost: 100, Result: intLayout, Source: "SELECT $1",
				Body: model.ExpressionDefinition{SemanticVersion: 1, SQL: "SELECT $1", Encoding: []byte{1}},
				Parameters: []model.RoutineParameter{
					{Name: "a", Layout: intLayout, Mode: "in"},
					{Name: "items", Layout: textArrayLayout, Mode: "variadic"},
				},
			},
		}, limits),
		ws7MustDesc(t, model.DescriptorSpec{
			ID: inProcID, OID: inProcOID, Version: 1, State: model.StatePublic,
			Name: model.NamespaceName{Parent: publicSchemaID, Kind: model.ObjectRoutine, Name: "in_fn", Signature: "(int4)"},
			Routine: &model.RoutineMetadata{
				Owner: 10, Language: "sql", LanguageOID: 14, Volatility: "immutable", Parallel: "safe",
				Cost: 100, Result: intLayout, Source: "SELECT $1",
				Body: model.ExpressionDefinition{SemanticVersion: 1, SQL: "SELECT $1", Encoding: []byte{1}},
				Parameters: []model.RoutineParameter{
					{Name: "a", Layout: intLayout, Mode: "in"},
				},
			},
		}, limits),
	}}

	statsReader := testStatsReader{
		ts: 7,
		tables: map[model.ObjectID]*statistics.Table{
			tblID: {
				LiveRows: statistics.Count{Known: true, Value: 5},
				Columns: []statistics.Column{
					{
						ID: 2, Layout: numericLayout, Distinct: 2,
						MostCommon: []statistics.Frequency{{Value: model.Value{Type: model.TypeNumeric, StrVal: "123.450"}, Fraction: 0.5}},
					},
					{
						ID: 3, Layout: tsLayout, Distinct: 2,
						MostCommon: []statistics.Frequency{{Value: model.Value{Type: model.TypeTimestamp, IntVal: 0}, Fraction: 0.5}},
					},
					{
						ID: 4, Layout: dateLayout, Distinct: 2,
						MostCommon: []statistics.Frequency{{Value: model.Value{Type: model.TypeTimestamp, IntVal: 0}, Fraction: 0.5}},
					},
					{
						ID: 5, Layout: intervalLayout, Distinct: 2,
						MostCommon: []statistics.Frequency{{Value: model.Value{Type: model.TypeInterval, IntervalVal: model.Interval{Months: 14, Days: 3, Microseconds: 3_661_000_000}}, Fraction: 0.5}},
					},
					{
						ID: 6, Layout: uuidLayout, Distinct: 2,
						MostCommon: []statistics.Frequency{{Value: model.Value{Type: model.TypeUUID, StrVal: "550e8400-e29b-41d4-a716-446655440000"}, Fraction: 0.5}},
					},
					{
						ID: 7, Layout: jsonbLayout, Distinct: 2,
						MostCommon: []statistics.Frequency{{Value: model.Value{Type: model.TypeJSONB, StrVal: `{"a":1}`}, Fraction: 0.5}},
					},
				},
			},
		},
	}

	opts := SourceOptions{
		Registry:           bootstrap,
		Statistics:         testStatsFactory{reader: statsReader},
		Database:           Database{Name: "testdb", RoleOID: 10, RoleName: "embedded", RoleInherit: true, RoleCanLogin: true, RoleConnectionLimit: -1},
		MaxDescriptors:     128,
		MaxDescriptorBytes: limits.MaxBytes,
		MaxDescriptorItems: limits.MaxItems,
		MaxDescriptorDepth: limits.MaxDepth,
		MaxBytes:           1 << 20,
	}
	view := testReadView{ts: 7}

	// 1. User-created collations appear in pg_collation, information_schema.collations, pg_depend, pg_description, and kindCatalogOID.
	if got := kindCatalogOID(model.ObjectCollation); got != 3456 {
		t.Fatalf("kindCatalogOID(ObjectCollation) = %d, want 3456", got)
	}

	pgCollation, _ := bootstrap.Lookup("pg_catalog", "pg_collation")
	foundPgColl := false
	if err := generateRows(t.Context(), snapshot, view, pgCollation, opts, func(row []model.Value) error {
		if model.OID(row[ws7ColIndex(t, pgCollation, "oid")].IntVal) == collOID {
			foundPgColl = true
			if row[ws7ColIndex(t, pgCollation, "collname")].StrVal != "ci_coll" ||
				row[ws7ColIndex(t, pgCollation, "collprovider")].StrVal != "i" ||
				row[ws7ColIndex(t, pgCollation, "collisdeterministic")].IntVal != 0 ||
				row[ws7ColIndex(t, pgCollation, "colllocale")].StrVal != "und-u-ks-level2" {
				t.Errorf("pg_collation row mismatch: %+v", row)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("pg_collation: %v", err)
	}
	if !foundPgColl {
		t.Fatal("pg_collation missing user-created collation ci_coll")
	}

	infoCollations, _ := bootstrap.Lookup("information_schema", "collations")
	foundInfoColl := false
	if err := generateRows(t.Context(), snapshot, view, infoCollations, opts, func(row []model.Value) error {
		if row[ws7ColIndex(t, infoCollations, "collation_schema")].StrVal == "public" &&
			row[ws7ColIndex(t, infoCollations, "collation_name")].StrVal == "ci_coll" {
			foundInfoColl = true
		}
		return nil
	}); err != nil {
		t.Fatalf("information_schema.collations: %v", err)
	}
	if !foundInfoColl {
		t.Fatal("information_schema.collations missing user-created collation ci_coll")
	}

	infoCols, _ := bootstrap.Lookup("information_schema", "columns")
	foundUserCollCol := false
	if err := generateRows(t.Context(), snapshot, view, infoCols, opts, func(row []model.Value) error {
		if row[ws7ColIndex(t, infoCols, "table_name")].StrVal == "rich_tbl" &&
			row[ws7ColIndex(t, infoCols, "column_name")].StrVal == "label" {
			foundUserCollCol = true
			if row[ws7ColIndex(t, infoCols, "collation_schema")].StrVal != "public" ||
				row[ws7ColIndex(t, infoCols, "collation_name")].StrVal != "ci_coll" {
				t.Errorf("columns user collation mismatch: schema=%q name=%q",
					row[ws7ColIndex(t, infoCols, "collation_schema")].StrVal,
					row[ws7ColIndex(t, infoCols, "collation_name")].StrVal)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("information_schema.columns: %v", err)
	}
	if !foundUserCollCol {
		t.Fatal("information_schema.columns missing rich_tbl.label")
	}

	pgDepend, _ := bootstrap.Lookup("pg_catalog", "pg_depend")
	seenCollAsSource, seenCollAsTarget := false, false
	if err := generateRows(t.Context(), snapshot, view, pgDepend, opts, func(row []model.Value) error {
		classID := model.OID(row[ws7ColIndex(t, pgDepend, "classid")].IntVal)
		objID := model.OID(row[ws7ColIndex(t, pgDepend, "objid")].IntVal)
		refClassID := model.OID(row[ws7ColIndex(t, pgDepend, "refclassid")].IntVal)
		refObjID := model.OID(row[ws7ColIndex(t, pgDepend, "refobjid")].IntVal)
		if classID == 3456 && objID == collOID && refClassID == 2615 && refObjID == publicSchemaOID {
			seenCollAsSource = true
		}
		if classID == 1259 && objID == tblOID && refClassID == 3456 && refObjID == collOID {
			seenCollAsTarget = true
		}
		return nil
	}); err != nil {
		t.Fatalf("pg_depend: %v", err)
	}
	if !seenCollAsSource || !seenCollAsTarget {
		t.Fatalf("pg_depend collation edges missing: asSource=%v asTarget=%v", seenCollAsSource, seenCollAsTarget)
	}

	pgDesc, _ := bootstrap.Lookup("pg_catalog", "pg_description")
	seenCollDesc := false
	if err := generateRows(t.Context(), snapshot, view, pgDesc, opts, func(row []model.Value) error {
		if model.OID(row[ws7ColIndex(t, pgDesc, "classoid")].IntVal) == 3456 &&
			model.OID(row[ws7ColIndex(t, pgDesc, "objoid")].IntVal) == collOID &&
			row[ws7ColIndex(t, pgDesc, "description")].StrVal == "case-insensitive collation" {
			seenCollDesc = true
		}
		return nil
	}); err != nil {
		t.Fatalf("pg_description: %v", err)
	}
	if !seenCollDesc {
		t.Fatal("pg_description missing user collation description with classoid 3456")
	}

	// 2. pg_stats formats numeric, timestamp, date, interval, uuid, jsonb cleanly (no Go struct dumps).
	pgStats, _ := bootstrap.Lookup("pg_catalog", "pg_stats")
	attIdx := ws7ColIndex(t, pgStats, "attname")
	mcvIdx := ws7ColIndex(t, pgStats, "most_common_vals")
	gotMCV := make(map[string]string)
	if err := generateRows(t.Context(), snapshot, view, pgStats, opts, func(row []model.Value) error {
		mcv := row[mcvIdx]
		if !mcv.IsNull && len(mcv.ArrayVal) > 0 {
			gotMCV[row[attIdx].StrVal] = mcv.ArrayVal[0].StrVal
		}
		return nil
	}); err != nil {
		t.Fatalf("pg_stats: %v", err)
	}
	wantMCV := map[string]string{
		"amount":     "123.450",
		"created_at": "2000-01-01 00:00:00",
		"day":        "2000-01-01",
		"span":       "1 year 2 mons 3 days 01:01:01",
		"uid":        "550e8400-e29b-41d4-a716-446655440000",
		"payload":    `{"a": 1}`,
	}
	for col, want := range wantMCV {
		if gotMCV[col] != want {
			t.Errorf("pg_stats %s MCV = %q, want %q", col, gotMCV[col], want)
		}
	}

	// Direct statisticValueText fallback coverage for array, composite, vector, numeric, interval, uuid, jsonb.
	if got := statisticValueText(model.Value{
		Type: model.TypeArray,
		ArrayVal: []model.Value{
			model.StringVal("a,b"),
			model.NullVal(model.TypeString),
		},
		Dimensions: []model.ArrayDimension{{Length: 2, LowerBound: 1}},
	}); got != `{"a,b",NULL}` {
		t.Errorf("statisticValueText(array) = %q, want %q", got, `{"a,b",NULL}`)
	}
	if got := statisticValueText(model.Value{
		Type: model.TypeComposite,
		ArrayVal: []model.Value{
			model.Int64Val(42),
			model.StringVal("hello, world"),
			model.NullVal(model.TypeString),
		},
	}); got != `(42,"hello, world",)` {
		t.Errorf("statisticValueText(composite) = %q, want %q", got, `(42,"hello, world",)`)
	}
	if got := statisticValueText(model.Value{Type: model.TypeVectorF32, VectorVal: []float32{1.5, 2.25}}); got != "[1.5,2.25]" {
		t.Errorf("statisticValueText(vector) = %q, want [1.5,2.25]", got)
	}

	// 3. emitRoutineProcedure emits proallargtypes and proargmodes for VARIADIC-only routines.
	pgProc, _ := bootstrap.Lookup("pg_catalog", "pg_proc")
	procOidIdx := ws7ColIndex(t, pgProc, "oid")
	procAllTypesIdx := ws7ColIndex(t, pgProc, "proallargtypes")
	procModesIdx := ws7ColIndex(t, pgProc, "proargmodes")
	procVarIdx := ws7ColIndex(t, pgProc, "provariadic")
	foundVarProc, foundInProc := false, false
	if err := generateRows(t.Context(), snapshot, view, pgProc, opts, func(row []model.Value) error {
		oid := model.OID(row[procOidIdx].IntVal)
		switch oid {
		case varProcOID:
			foundVarProc = true
			if row[procVarIdx].IntVal != 25 {
				t.Errorf("var_fn provariadic = %d, want 25", row[procVarIdx].IntVal)
			}
			allTypes := row[procAllTypesIdx]
			modes := row[procModesIdx]
			if allTypes.IsNull || len(allTypes.ArrayVal) != 2 || allTypes.ArrayVal[0].IntVal != 23 || allTypes.ArrayVal[1].IntVal != 1009 {
				t.Errorf("var_fn proallargtypes = %+v, want [23, 1009]", allTypes)
			}
			if modes.IsNull || len(modes.ArrayVal) != 2 || modes.ArrayVal[0].StrVal != "i" || modes.ArrayVal[1].StrVal != "v" {
				t.Errorf("var_fn proargmodes = %+v, want [i, v]", modes)
			}
		case inProcOID:
			foundInProc = true
			if !row[procAllTypesIdx].IsNull || !row[procModesIdx].IsNull {
				t.Errorf("in_fn should have NULL proallargtypes/proargmodes: types=%+v modes=%+v", row[procAllTypesIdx], row[procModesIdx])
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("pg_proc: %v", err)
	}
	if !foundVarProc || !foundInProc {
		t.Fatalf("pg_proc missing routines: var=%v in=%v", foundVarProc, foundInProc)
	}
}
