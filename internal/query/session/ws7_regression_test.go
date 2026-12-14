package session

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/dataplane/notify"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/dataplane/txn"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/bind"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/exec"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

type ws7RelationCatalog struct {
	descriptors []*model.Descriptor
	descErr     error
	nilDescID   model.ObjectID
}

func (c *ws7RelationCatalog) Timestamp() model.Timestamp { return 1 }

func (c *ws7RelationCatalog) Resolve(_ context.Context, name model.NamespaceName) (catalog.PublishedDescriptor, error) {
	for _, d := range c.descriptors {
		if d.Name() == name {
			return catalog.PublishedDescriptor{Descriptor: d, PublishedAt: 1}, nil
		}
	}
	return catalog.PublishedDescriptor{}, catalog.ErrUnknownObject
}

func (c *ws7RelationCatalog) Descriptor(_ context.Context, id model.ObjectID) (catalog.PublishedDescriptor, error) {
	if c.descErr != nil {
		return catalog.PublishedDescriptor{}, c.descErr
	}
	if c.nilDescID != 0 && id == c.nilDescID {
		return catalog.PublishedDescriptor{}, nil
	}
	for _, d := range c.descriptors {
		if d.ID() == id {
			return catalog.PublishedDescriptor{Descriptor: d, PublishedAt: 1}, nil
		}
	}
	return catalog.PublishedDescriptor{}, catalog.ErrUnknownObject
}

func (c *ws7RelationCatalog) ResolveOID(_ context.Context, oid model.OID) (catalog.PublishedDescriptor, error) {
	for _, d := range c.descriptors {
		if d.OID() == oid {
			return catalog.PublishedDescriptor{Descriptor: d, PublishedAt: 1}, nil
		}
	}
	return catalog.PublishedDescriptor{}, catalog.ErrUnknownObject
}

func (c *ws7RelationCatalog) ScanNamespace(_ context.Context, parent model.ObjectID, kind model.ObjectKind, fn func(catalog.PublishedDescriptor) error) error {
	for _, d := range c.descriptors {
		if d.Name().Parent == parent && d.Kind() == kind {
			if err := fn(catalog.PublishedDescriptor{Descriptor: d, PublishedAt: 1}); err != nil {
				return err
			}
		}
	}
	return nil
}

func ws7MustDescriptor(t *testing.T, spec model.DescriptorSpec) *model.Descriptor {
	t.Helper()
	d, err := model.NewDescriptor(t.Context(), spec, model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 64, MaxDepth: 16})
	if err != nil {
		t.Fatalf("NewDescriptor(%s): %v", spec.Name.Name, err)
	}
	return d
}

// WS7-1 (Contract D): Immutable authenticatedUser, ResetSessionUser,
// SetSessionUser hardening, and CaptureResetBaseline / ResetAllSessionState.
func TestWS7AuthenticatedUserAndResetBaseline(t *testing.T) {
	ctx := t.Context()
	s := newTestSettings(t)

	s.SetAuthenticatedUser("  Alice ")
	if got := s.AuthenticatedUser(); got != "alice" {
		t.Fatalf("AuthenticatedUser() = %q, want alice", got)
	}
	if got := s.SessionUser(); got != "alice" {
		t.Fatalf("SessionUser() = %q, want alice", got)
	}
	if got := s.CurrentRole(); got != "alice" {
		t.Fatalf("CurrentRole() = %q, want alice", got)
	}

	// Empty, "default", and "none" must restore authenticatedUser, never escalate to "".
	requireSuccess(t, s.SetRole(ctx, "member_role", false))
	for _, target := range []string{"", "default", "DEFAULT", "none", "NONE"} {
		requireSuccess(t, s.SetSessionUser(ctx, target, false))
		if s.SessionUser() != "alice" || s.CurrentRole() != "alice" {
			t.Fatalf("SetSessionUser(%q) escalated/corrupted state: session=%q current=%q", target, s.SessionUser(), s.CurrentRole())
		}
	}

	// ResetSessionUser restores authenticatedUser even after switching session user.
	requireSuccess(t, s.SetSessionUser(ctx, "bob", false))
	requireSuccess(t, s.SetRole(ctx, "sub", false))
	requireSuccess(t, s.ResetSessionUser(ctx, false))
	if s.SessionUser() != "alice" || s.CurrentRole() != "alice" || s.AuthenticatedUser() != "alice" {
		t.Fatalf("after ResetSessionUser: auth=%q session=%q current=%q", s.AuthenticatedUser(), s.SessionUser(), s.CurrentRole())
	}

	// ResetAllSessionState without baseline restores authenticatedUser, not "".
	requireSuccess(t, s.SetSessionUser(ctx, "bob", false))
	requireSetting(t, s, "app.tmp", "1", SessionScope)
	requireSuccess(t, s.ResetAllSessionState(ctx))
	if s.SessionUser() != "alice" || s.CurrentRole() != "alice" {
		t.Fatalf("ResetAllSessionState without baseline: session=%q current=%q", s.SessionUser(), s.CurrentRole())
	}

	// CaptureResetBaseline preserves AfterConnect custom GUCs and settings across pool resets.
	requireSetting(t, s, "application_name", "pool_init", SessionScope)
	requireSetting(t, s, "app.tenant", "base_tenant", SessionScope)
	requireSuccess(t, s.SetRole(ctx, "app_role", false))
	s.CaptureResetBaseline()

	// Mutate session state during pool checkout.
	requireSetting(t, s, "application_name", "checkout_req", SessionScope)
	requireSetting(t, s, "app.tenant", "other_tenant", SessionScope)
	requireSetting(t, s, "app.ephemeral", "leak", SessionScope)
	requireSuccess(t, s.SetSessionUser(ctx, "bob", false))

	// Staging clone preserves authenticatedUser and baseline.
	staged := s.cloneForStaging()
	if staged.AuthenticatedUser() != "alice" || staged.baseline == nil {
		t.Fatalf("cloneForStaging lost auth=%q or baseline=%v", staged.AuthenticatedUser(), staged.baseline != nil)
	}

	requireSuccess(t, s.ResetAllSessionState(ctx))
	requireShow(t, s, "application_name", "pool_init")
	tenantVal, err := s.CurrentSetting("app.tenant", false)
	requireSuccess(t, err)
	if tenantVal.StrVal != "base_tenant" {
		t.Fatalf("app.tenant after baseline reset = %q, want base_tenant", tenantVal.StrVal)
	}
	ephemeralVal, err := s.CurrentSetting("app.ephemeral", true)
	requireSuccess(t, err)
	if !ephemeralVal.IsNull {
		t.Fatalf("app.ephemeral survived baseline reset: %+v", ephemeralVal)
	}
	if s.SessionUser() != "alice" || s.CurrentRole() != "app_role" || s.AuthenticatedUser() != "alice" {
		t.Fatalf("role state after baseline reset: auth=%q session=%q current=%q", s.AuthenticatedUser(), s.SessionUser(), s.CurrentRole())
	}
}

// WS7-1 (Contract D): TxStatusByte reports 'I' (idle), 'T' (active), 'E' (failed).
func TestWS7TxStatusByte(t *testing.T) {
	var nilTx *Transactions
	if got := nilTx.TxStatusByte(); got != 'I' {
		t.Fatalf("nil.TxStatusByte() = %q, want 'I'", got)
	}

	tx := &Transactions{gate: make(chan struct{}, 1)}
	if got := tx.TxStatusByte(); got != 'I' {
		t.Fatalf("idle TxStatusByte() = %q, want 'I'", got)
	}

	activeTxn := activeConstraintModeTransaction(t)
	defer func() { _ = activeTxn.Rollback(t.Context()) }()
	tx.active = true
	tx.transaction = activeTxn
	if got := tx.TxStatusByte(); got != 'T' {
		t.Fatalf("active TxStatusByte() = %q, want 'T'", got)
	}

	tx.MarkFailed(errors.New("boom"))
	if got := tx.TxStatusByte(); got != 'E' {
		t.Fatalf("failed TxStatusByte() = %q, want 'E'", got)
	}

	tx.active = false
	tx.failure = nil
	tx.transaction = nil
	if got := tx.TxStatusByte(); got != 'I' {
		t.Fatalf("reset TxStatusByte() = %q, want 'I'", got)
	}
}

// WS7-6: Subtransaction mark rollback restores failure, custom GUCs, roles,
// uncommitted targets, and pending notifications; routine settings restore custom GUCs.
func TestWS7SubtransactionMarkRestoresFailureAndCustomGUCs(t *testing.T) {
	ctx := t.Context()
	s := newTestSettings(t)
	requireSuccess(t, s.Begin(BeginOptions{}))
	requireSetting(t, s, "app.outer", "before", SessionScope)
	requireSuccess(t, s.SetRole(ctx, "alice", false))

	tx := &Transactions{
		gate:     make(chan struct{}, 1),
		settings: s,
		active:   true,
	}
	mark, err := tx.captureSubtransactionMark()
	requireSuccess(t, err)

	// Simulate mutations inside a failing PL/pgSQL EXCEPTION block.
	requireSetting(t, s, "app.outer", "mutated", SessionScope)
	requireSetting(t, s, "app.inner_only", "secret", SessionScope)
	requireSuccess(t, s.SetRole(ctx, "bob", false))
	tx.uncommittedTargets = append(tx.uncommittedTargets, exec.MutationTarget{})
	tx.pendingNotifications = append(tx.pendingNotifications, notify.PendingNotification{Channel: "ch", Payload: "p"})
	tx.failure = &model.Error{Code: "22012", Message: "division by zero"}

	requireSuccess(t, tx.rollbackSubtransactionMark(ctx, mark, true))
	if tx.failure != nil {
		t.Fatalf("transactions.failure not restored: %v", tx.failure)
	}
	if s.CurrentRole() != "alice" {
		t.Fatalf("CurrentRole after subtx rollback = %q, want alice", s.CurrentRole())
	}
	outerVal, err := s.CurrentSetting("app.outer", false)
	requireSuccess(t, err)
	if outerVal.StrVal != "before" {
		t.Fatalf("app.outer = %q, want before", outerVal.StrVal)
	}
	innerVal, err := s.CurrentSetting("app.inner_only", true)
	requireSuccess(t, err)
	if !innerVal.IsNull {
		t.Fatalf("app.inner_only leaked across subtx rollback: %+v", innerVal)
	}
	if len(tx.uncommittedTargets) != 0 || len(tx.pendingNotifications) != 0 {
		t.Fatalf("subtx rollback leaked targets=%d notifications=%d", len(tx.uncommittedTargets), len(tx.pendingNotifications))
	}

	// CREATE FUNCTION ... SET custom GUC cleanup via routineSettingsSnapshot / restoreRoutineSettings.
	beforeRoutine := s.routineSettingsSnapshot()
	requireSetting(t, s, "app.fn_guc", "inside", SessionScope)
	s.restoreRoutineSettings(beforeRoutine)
	fnGuc, err := s.CurrentSetting("app.fn_guc", true)
	requireSuccess(t, err)
	if !fnGuc.IsNull {
		t.Fatalf("routine custom GUC leaked after restoreRoutineSettings: %+v", fnGuc)
	}
}

// WS7-7 & WS7-8: Plan cache keys track sessionUser, rowSecurity, temporaryVersion,
// and searchPath; WHERE CURRENT OF is excluded from routine statement caches.
func TestWS7PlanCacheKeysAndCurrentOfExclusion(t *testing.T) {
	id := txn.CatalogReadIdentity{Live: true, Version: 1}
	selParsed, err := zpgparse.Parse("SELECT 1")
	if err != nil || len(selParsed.Stmts) != 1 {
		t.Fatalf("Parse SELECT: %v", err)
	}
	k1, ok := makeRoutineStatementCacheKey(selParsed.Stmts[0], false, id, 1, []string{"public"}, "alice", "alice", true, builtin.ResolveOptions{}, 1024, nil)
	if !ok {
		t.Fatal("plain SELECT should be cacheable")
	}
	k2, ok := makeRoutineStatementCacheKey(selParsed.Stmts[0], false, id, 1, []string{"public"}, "alice", "bob", true, builtin.ResolveOptions{}, 1024, nil)
	if !ok || k1.equal(k2) {
		t.Fatal("routine cache key must distinguish sessionUser")
	}
	k3, ok := makeRoutineStatementCacheKey(selParsed.Stmts[0], false, id, 1, []string{"public"}, "alice", "alice", false, builtin.ResolveOptions{}, 1024, nil)
	if !ok || k1.equal(k3) {
		t.Fatal("routine cache key must distinguish rowSecurity")
	}

	curParsed, err := zpgparse.Parse("UPDATE t SET x = 1 WHERE CURRENT OF c")
	if err != nil || len(curParsed.Stmts) != 1 {
		t.Fatalf("Parse WHERE CURRENT OF: %v", err)
	}
	if _, cacheable := makeRoutineStatementCacheKey(curParsed.Stmts[0], false, id, 1, []string{"public"}, "alice", "alice", true, builtin.ResolveOptions{}, 1024, nil); cacheable {
		t.Fatal("WHERE CURRENT OF statement must not be cached in routine statement cache")
	}

	entry := &namedPreparedStatement{
		searchPath:       []string{"public"},
		currentRole:      "alice",
		sessionUser:      "alice",
		rowSecurity:      true,
		temporaryVersion: 3,
	}
	if namedPreparedSettingsChanged(entry, []string{"public"}, "alice", "alice", true, 3, builtin.ResolveOptions{}) {
		t.Fatal("unchanged settings reported as changed")
	}
	if !namedPreparedSettingsChanged(entry, []string{"public"}, "alice", "bob", true, 3, builtin.ResolveOptions{}) {
		t.Fatal("sessionUser change was not detected")
	}
	if !namedPreparedSettingsChanged(entry, []string{"public"}, "alice", "alice", false, 3, builtin.ResolveOptions{}) {
		t.Fatal("rowSecurity change was not detected")
	}
	if !namedPreparedSettingsChanged(entry, []string{"public"}, "alice", "alice", true, 4, builtin.ResolveOptions{}) {
		t.Fatal("temporaryVersion change was not detected")
	}
	if !namedPreparedSettingsChanged(entry, []string{"pg_temp_1", "public"}, "alice", "alice", true, 3, builtin.ResolveOptions{}) {
		t.Fatal("searchPath change was not detected")
	}
}

// WS7-8 & WS7-21: ResolveCurrentOf validates exact ObjectID & key columns;
// newFetchSource rejects invalid scroll directions with 55000 (matching PG18
// PortalRunFetch where fetchCursor transitions the portal to PORTAL_FAILED).
func TestWS7ResolveCurrentOfAndCursorValidation(t *testing.T) {
	intLayout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	table1 := ws7MustDescriptor(t, model.DescriptorSpec{
		ID: 100, OID: 10100, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "items"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 10, ColumnIDHighWatermark: 1,
			Columns:    []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout}},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: intLayout.Type}},
		},
	})
	table2SameName := ws7MustDescriptor(t, model.DescriptorSpec{
		ID: 200, OID: 10200, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 20, Kind: model.ObjectTable, Name: "items"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 10, ColumnIDHighWatermark: 1,
			Columns:    []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout}},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: intLayout.Type}},
		},
	})

	cursor := &namedCursor{
		name:                "c1",
		scrollable:          false,
		layouts:             []model.TypeLayout{intLayout},
		currentOfSimple:     true,
		currentOfObjectID:   100,
		currentOfKeyColumns: []cursorKeyColumn{{columnID: 1, pos: 0, layout: intLayout}},
		currentOfRow:        []model.Value{model.Int64Val(42)},
		currentOfOnRow:      true,
	}
	tx := &Transactions{
		named: sessionNamedObjects{cursors: map[string]*namedCursor{"c1": cursor}},
	}

	// Same table name in another schema (different ObjectID) must be rejected with 0A000.
	_, err := tx.ResolveCurrentOf("c1", table2SameName)
	requireCode(t, err, "0A000")

	// Exact ObjectID resolves cleanly and returns bound ObjectID and PK value.
	resolved, err := tx.ResolveCurrentOf("c1", table1)
	requireSuccess(t, err)
	if resolved.ObjectID != 100 || len(resolved.Columns) != 1 || resolved.Columns[0] != 1 || resolved.Values[0].IntVal != 42 {
		t.Fatalf("ResolveCurrentOf = %+v, want ObjectID=100 col=1 val=42", resolved)
	}

	// Invalid backward fetch on NO SCROLL cursor fails with 55000 (fetchCursor
	// transitions the portal to PORTAL_FAILED per PG18 PortalRunFetch semantics).
	_, err = cursor.newFetchSource(t.Context(), bind.FetchCursorCommand{
		Direction: zpgparse.FetchDirection_FETCH_BACKWARD,
		Count:     1,
	})
	requireCode(t, err, "55000")

	// Zero-column cursor with hidden PK columns still strips hidden columns cleanly.
	zeroVis := &namedCursor{
		visiblePrepared: &Prepared{},
		visibleCols:     0,
		layouts:         []model.TypeLayout{intLayout},
	}
	if got := zeroVis.visibleColumnCount(); got != 0 {
		t.Fatalf("zero-column visibleColumnCount() = %d, want 0", got)
	}
}

// WS7-9: sequenceRuntime.checkPrivilege fails closed on parent schema lookup errors.
func TestWS7SequenceCheckPrivilegeFailsClosed(t *testing.T) {
	seq := ws7MustDescriptor(t, model.DescriptorSpec{
		ID: 50, OID: 10050, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectSequence, Name: "s"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Sequence: &model.SequenceMetadata{
			Owner: 10, Identity: 1, Incarnation: 1,
			Type:  model.Type{ID: 20, Storage: model.TypeInt64, Modifier: -1},
			Start: 1, Increment: 1, Min: 1, Max: 100, Cache: 1,
		},
	})

	sentinel := errors.New("undeclared read")
	rErr := &sequenceRuntime{
		authSnapshot: &ws7RelationCatalog{descErr: sentinel},
		currentRole:  func() string { return "alice" },
	}
	if err := rErr.checkPrivilege(t.Context(), seq, model.PrivilegeUsage, false); !errors.Is(err, sentinel) {
		t.Fatalf("checkPrivilege on parent error = %v, want %v", err, sentinel)
	}

	rNil := &sequenceRuntime{
		authSnapshot: &ws7RelationCatalog{nilDescID: 10},
		currentRole:  func() string { return "alice" },
	}
	if err := rNil.checkPrivilege(t.Context(), seq, model.PrivilegeUsage, false); !errors.Is(err, model.ErrInvalidDescriptor) {
		t.Fatalf("checkPrivilege on nil parent = %v, want ErrInvalidDescriptor", err)
	}
}

// WS7-10: constrainEnvironment clamps Join.PartitionBytes and Window.MaxPartitionBytes
// to spill rather than work_mem, while remaining valid when spill == 0.
func TestWS7ConstrainEnvironmentSpillCaps(t *testing.T) {
	var env exec.Environment
	env.Join.WorkBytes = 16 << 20
	env.Join.HashBytes = 8 << 20
	env.Join.MemoryBytes = 1 << 20
	env.Join.PartitionBytes = 64 << 20
	env.Window.WorkBytes = 16 << 20
	env.Window.PartitionMemoryBytes = 4 << 20
	env.Window.MaxPartitionBytes = 64 << 20
	env.Set.MaxSpillBytes = 64 << 20
	env.Spool.MaxBytes = 64 << 20

	constrainEnvironment(&env, 64<<10, 32<<20)
	if env.Join.PartitionBytes != 32<<20 {
		t.Fatalf("Join.PartitionBytes = %d, want %d", env.Join.PartitionBytes, uint64(32<<20))
	}
	if env.Window.MaxPartitionBytes != 32<<20 {
		t.Fatalf("Window.MaxPartitionBytes = %d, want %d", env.Window.MaxPartitionBytes, uint64(32<<20))
	}
	if env.Join.MemoryBytes > 64<<10 {
		t.Fatalf("Join.MemoryBytes = %d, want <= %d", env.Join.MemoryBytes, uint64(64<<10))
	}

	// spill == 0 keeps PartitionBytes / MaxPartitionBytes >= in-memory allowance.
	var zeroSpill exec.Environment
	zeroSpill.Join.MemoryBytes = 1 << 20
	zeroSpill.Join.PartitionBytes = 64 << 20
	zeroSpill.Window.PartitionMemoryBytes = 4 << 20
	zeroSpill.Window.MaxPartitionBytes = 64 << 20
	constrainEnvironment(&zeroSpill, 1<<20, 0)
	if zeroSpill.Join.PartitionBytes < zeroSpill.Join.MemoryBytes || zeroSpill.Join.PartitionBytes == 0 {
		t.Fatalf("spill=0 Join.PartitionBytes=%d < MemoryBytes=%d", zeroSpill.Join.PartitionBytes, zeroSpill.Join.MemoryBytes)
	}
	if zeroSpill.Window.MaxPartitionBytes < zeroSpill.Window.PartitionMemoryBytes || zeroSpill.Window.MaxPartitionBytes == 0 {
		t.Fatalf("spill=0 Window.MaxPartitionBytes=%d < PartitionMemoryBytes=%d", zeroSpill.Window.MaxPartitionBytes, zeroSpill.Window.PartitionMemoryBytes)
	}
}

// WS7-20: aggregateRuntime.InitialValue uses configured/default budgets instead
// of len(text), enabling array/composite INITCOND, and respects ctx cancellation.
func TestWS7AggregateInitialValueBudgetAndCancellation(t *testing.T) {
	ctx := t.Context()
	r := newAggregateRuntime(ctx, nil, nil, builtin.ResolveOptions{}, 0, 0)
	intArrayLayout := model.TypeLayout{
		Type:     model.Type{ID: 1007, Storage: model.TypeArray, Modifier: -1},
		Children: []model.TypeLayout{{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}},
	}
	val, err := r.InitialValue(ctx, intArrayLayout, "{1,2,3}")
	requireSuccess(t, err)
	if val.IsNull || val.Type != model.TypeArray || len(val.ArrayVal) != 3 || val.ArrayVal[2].IntVal != 3 {
		t.Fatalf("InitialValue({1,2,3}) = %+v, want int4[] [1,2,3]", val)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.InitialValue(canceled, intArrayLayout, "{1}"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled InitialValue err = %v, want context.Canceled", err)
	}
	if _, err := r.functionStrict(canceled, 999999); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled functionStrict err = %v, want context.Canceled", err)
	}
}

// WS7-22 & WS7-28: relationRuntime resolves user-created ObjectRole descriptors;
// splitInputTypeName handles timestamp(p)/time(p) with/without time zone;
// resolveDeclaredType enforces schema USAGE privilege.
func TestWS7RelationRuntimeRolesAndTypeInput(t *testing.T) {
	ctx := t.Context()
	aliceRole := ws7MustDescriptor(t, model.DescriptorSpec{
		ID: 500, OID: 16500, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 0, Kind: model.ObjectRole, Name: "alice"},
		Role: &model.RoleMetadata{CanLogin: true},
	})
	privateSchema := ws7MustDescriptor(t, model.DescriptorSpec{
		ID: 501, OID: 16501, Version: 1, State: model.StatePublic,
		Name:   model.NamespaceName{Kind: model.ObjectSchema, Name: "priv"},
		Schema: &model.SchemaMetadata{Owner: 10},
	})
	enumLayout := model.TypeLayout{Type: model.Type{ID: 16502, Storage: model.TypeInt64, Modifier: -1}}
	privEnum := ws7MustDescriptor(t, model.DescriptorSpec{
		ID: 502, OID: 16502, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 501, Kind: model.ObjectType, Name: "mood"},
		Type: &model.TypeMetadata{Kind: model.TypeKindEnum, Owner: 10, Layout: enumLayout, Array: 503, Elements: []string{"ok"}, ElementOIDs: []model.OID{16503}},
	})
	cat := &ws7RelationCatalog{descriptors: []*model.Descriptor{aliceRole, privateSchema, privEnum}}

	relRT, err := NewRelationRuntime(cat, nil, []string{"priv", "public"}, 4096)
	requireSuccess(t, err)
	roleRT := relRT.(model.RoleIntrospection)

	oid, ok, err := roleRT.ResolveRole(ctx, "alice")
	requireSuccess(t, err)
	if !ok || oid != 16500 {
		t.Fatalf("ResolveRole(alice) = (%d, %v), want (16500, true)", oid, ok)
	}
	name, ok, err := roleRT.RoleName(ctx, 16500)
	requireSuccess(t, err)
	if !ok || name != "alice" {
		t.Fatalf("RoleName(16500) = (%q, %v), want (alice, true)", name, ok)
	}

	// splitInputTypeName with embedded typmods before time zone phrases.
	for _, tc := range []struct {
		in        string
		canonical string
		mods      []string
		array     bool
	}{
		{"timestamp(3) with time zone", "timestamptz", []string{"3"}, false},
		{"timestamp(6) without time zone", "timestamp", []string{"6"}, false},
		{"time(4) with time zone[]", "timetz", []string{"4"}, true},
		{"TIME(2) WITHOUT TIME ZONE", "time", []string{"2"}, false},
		{"timestamp(3)with time zone", "timestamptz", []string{"3"}, false},
		{"numeric(10, 2)[]", "numeric", []string{"10", "2"}, true},
	} {
		base, mods, array, splitErr := splitInputTypeName(tc.in)
		requireSuccess(t, splitErr)
		if got := canonicalInputTypeName(base); got != tc.canonical || !slices.Equal(mods, tc.mods) || array != tc.array {
			t.Errorf("splitInputTypeName(%q) = (%q -> %q, %v, %v), want (%q, %v, %v)", tc.in, base, got, mods, array, tc.canonical, tc.mods, tc.array)
		}
	}

	// resolveDeclaredType enforces schema USAGE: qualified -> 42501; unqualified -> skips schema.
	typeRT := newTypeInputRuntime(relRT, builtin.ResolveOptions{}, nil, model.NativeScalarRuntime{}, func() string { return "alice" }).(*typeInputRuntime)
	_, _, _, qualErr := typeRT.resolveDeclaredType(ctx, []string{"priv", "mood"})
	requireCode(t, qualErr, "42501")

	_, _, foundUnqual, unqualErr := typeRT.resolveDeclaredType(ctx, []string{"mood"})
	requireSuccess(t, unqualErr)
	if foundUnqual {
		t.Fatal("unqualified resolveDeclaredType must skip schemas without USAGE")
	}
}

// WS7-23 & WS7-25 & WS7-4: Caches release mutex across build() I/O;
// dedupReadDependencies collapses duplicates; sessionMutationTargets is dynamic.
func TestWS7CachesUnlockDuringIOAndDedupDependencies(t *testing.T) {
	key1 := declaredTypeDefinitionsKey{identity: txn.CatalogReadIdentity{Version: 1}}
	key2 := declaredTypeDefinitionsKey{identity: txn.CatalogReadIdentity{Version: 2}}
	var defCache declaredTypeDefinitionsCache
	_, err := defCache.load(key1, nil, func() ([]builtin.TypeDefinition, error) { return nil, nil })
	requireSuccess(t, err)

	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, loadErr := defCache.load(key2, nil, func() ([]builtin.TypeDefinition, error) {
			close(entered)
			<-release
			return nil, nil
		})
		done <- loadErr
	}()
	<-entered
	// Concurrent cache hit on key1 must complete without blocking on key2's build() I/O.
	if _, err := defCache.load(key1, nil, func() ([]builtin.TypeDefinition, error) {
		t.Error("expected cache hit for key1")
		return nil, nil
	}); err != nil {
		t.Fatalf("concurrent cache hit failed: %v", err)
	}
	close(release)
	requireSuccess(t, <-done)

	// Same non-blocking guarantee for catalogCollationCache.
	ck1 := catalogCollationKey{identity: txn.CatalogReadIdentity{Version: 1}}
	ck2 := catalogCollationKey{identity: txn.CatalogReadIdentity{Version: 2}}
	var collCache catalogCollationCache
	_, err = collCache.load(ck1, nil, func() (*cachedCatalogCollations, error) { return nil, nil })
	requireSuccess(t, err)
	entered2 := make(chan struct{})
	release2 := make(chan struct{})
	done2 := make(chan error, 1)
	go func() {
		_, loadErr := collCache.load(ck2, nil, func() (*cachedCatalogCollations, error) {
			close(entered2)
			<-release2
			return nil, nil
		})
		done2 <- loadErr
	}()
	<-entered2
	if _, err := collCache.load(ck1, nil, func() (*cachedCatalogCollations, error) {
		t.Error("expected cache hit for ck1")
		return nil, nil
	}); err != nil {
		t.Fatalf("concurrent collation cache hit failed: %v", err)
	}
	close(release2)
	requireSuccess(t, <-done2)

	// dedupReadDependencies collapses identical dependencies while retaining distinct spans.
	depA := txn.ReadDependency{
		Target: storage.ObjectRef{ObjectID: 10},
		Spans: []storage.KeySpan{{
			Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(1)}, Inclusive: true},
			Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(5)}, Inclusive: true},
		}},
	}
	depB := txn.ReadDependency{
		Target: storage.ObjectRef{ObjectID: 10},
		Spans: []storage.KeySpan{{
			Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(6)}, Inclusive: true},
			Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(10)}, Inclusive: true},
		}},
	}
	deduped := dedupReadDependencies([]txn.ReadDependency{depA, depA, depB, depA})
	if len(deduped) != 2 {
		t.Fatalf("dedupReadDependencies len = %d, want 2", len(deduped))
	}

	// Dynamic sessionMutationTargets observes targets appended after wrapper construction.
	owner := &Transactions{}
	wrapped := wrapSessionMutationTargets(owner, nil)
	intLayout := model.TypeLayout{Type: model.Type{ID: 23, Storage: model.TypeInt64, Modifier: -1}}
	dynTable := ws7MustDescriptor(t, model.DescriptorSpec{
		ID: 777, OID: 10777, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "dyn_t"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 10, ColumnIDHighWatermark: 1,
			Columns: []model.ColumnDescriptor{{ID: 1, Name: "id", State: model.StatePublic, Layout: intLayout}},
		},
	})
	ref := storage.ObjectRef{ObjectID: 777, Generation: 1, DescriptorVersion: 1, EncodingVersion: 1}
	if _, err := wrapped.ResolveMutationTarget(t.Context(), ref); !errors.Is(err, storage.ErrInvalidTarget) {
		t.Fatalf("before append: err = %v, want ErrInvalidTarget", err)
	}
	owner.uncommittedTargets = append(owner.uncommittedTargets, exec.MutationTarget{Descriptor: dynTable})
	gotTarget, err := wrapped.ResolveMutationTarget(t.Context(), ref)
	requireSuccess(t, err)
	if gotTarget.Descriptor == nil || gotTarget.Descriptor.ID() != 777 {
		t.Fatalf("dynamic target descriptor = %+v, want ID=777", gotTarget.Descriptor)
	}
}
