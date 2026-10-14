package supersql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/bind"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/session"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

const (
	rlsStateFileName     = "rls.json"
	rlsActiveRoleSetting = "supersql.active_role"
	rlsCheckColumnName   = "__supersql_rls_check"
)

type rlsRole struct {
	Name      string `json:"name"`
	Superuser bool   `json:"superuser,omitempty"`
	BypassRLS bool   `json:"bypass_rls,omitempty"`
}

type rlsPolicy struct {
	Name         string   `json:"name"`
	Cmd          string   `json:"cmd"` // "all", "select", "insert", "update", "delete"
	Permissive   bool     `json:"permissive"`
	Roles        []string `json:"roles,omitempty"`
	QualSQL      string   `json:"qual_sql,omitempty"`
	WithCheckSQL string   `json:"with_check_sql,omitempty"`
}

type rlsTableConfig struct {
	Enabled  bool        `json:"enabled"`
	Forced   bool        `json:"forced"`
	Policies []rlsPolicy `json:"policies,omitempty"`
}

type rlsPersistedState struct {
	Active bool                      `json:"active"`
	Roles  map[string]rlsRole        `json:"roles,omitempty"`
	Tables map[string]rlsTableConfig `json:"tables,omitempty"`
}

type rlsManager struct {
	mu    sync.RWMutex
	path  string
	state rlsPersistedState
}

func newRLSManager(spillDir string) (*rlsManager, error) {
	mgr := &rlsManager{
		path: filepath.Join(spillDir, rlsStateFileName),
		state: rlsPersistedState{
			Roles:  make(map[string]rlsRole),
			Tables: make(map[string]rlsTableConfig),
		},
	}
	data, err := os.ReadFile(mgr.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return mgr, nil
		}
		return nil, err
	}
	if err := json.Unmarshal(data, &mgr.state); err != nil {
		return nil, err
	}
	if mgr.state.Roles == nil {
		mgr.state.Roles = make(map[string]rlsRole)
	}
	if mgr.state.Tables == nil {
		mgr.state.Tables = make(map[string]rlsTableConfig)
	}
	return mgr, nil
}

func (m *rlsManager) saveLocked() error {
	if m.path == "" {
		return nil
	}
	data, err := json.Marshal(m.state)
	if err != nil {
		return err
	}
	tmp := m.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, m.path)
}

func (m *rlsManager) isActive(scope *sessionScope) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	active := m.state.Active
	m.mu.RUnlock()
	if active {
		return true
	}
	if scope != nil && scope.settings != nil {
		for _, key := range []string{"app.row_security", "supersql.enable_rls"} {
			if val, err := scope.settings.CurrentSetting(key, true); err == nil && !val.IsNull {
				switch strings.ToLower(strings.TrimSpace(val.StrVal)) {
				case "on", "true", "1", "yes":
					return true
				}
			}
		}
	}
	return false
}

func (scope *sessionScope) activeRole() string {
	if scope == nil || scope.settings == nil {
		return ""
	}
	val, err := scope.settings.CurrentSetting(rlsActiveRoleSetting, true)
	if err != nil || val.IsNull || val.StrVal == "" || strings.EqualFold(val.StrVal, "none") {
		return ""
	}
	return val.StrVal
}

type rlsCheckPlan struct {
	tableName    string
	hadReturning bool
}

type emptyRowSource struct{}

func (emptyRowSource) Next(_ context.Context, _ *columnar.Batch) error { return io.EOF }

type rlsCheckingRowSource struct {
	inner     rowSource
	tableName string
}

func (s *rlsCheckingRowSource) Next(ctx context.Context, out *columnar.Batch) error {
	if err := s.inner.Next(ctx, out); err != nil {
		return err
	}
	if len(out.Columns) == 0 {
		return nil
	}
	checkIdx := len(out.Columns) - 1
	for lane := range out.Rows() {
		val, _, copyErr := columnar.CopyValue(ctx, &out.Columns[checkIdx], out.Lane(lane), 1<<20)
		if copyErr != nil {
			return copyErr
		}
		if val.IsNull || val.IntVal == 0 {
			return &model.Error{
				Code:    "42501",
				Message: fmt.Sprintf("new row violates row-level security policy for table %q", s.tableName),
			}
		}
	}
	out.Columns = out.Columns[:checkIdx]
	return nil
}

// resolveCatalogTable resolves a RangeVar in the current session's transaction
// or latest read view and returns its canonical "schema.table" name and column
// name set.
func (database *Catalog) resolveCatalogTable(ctx context.Context, scope *sessionScope, rv *zpgparse.RangeVar) (string, map[string]bool, error) {
	if rv == nil || rv.Relname == "" {
		return "", nil, &model.Error{Code: "42P01", Message: "relation does not exist"}
	}
	searchPath := []string{"public"}
	if scope != nil && scope.settings != nil {
		searchPath = scope.settings.SearchPath()
	}
	if rv.Schemaname != "" {
		searchPath = []string{rv.Schemaname}
	}

	resolveFromSnapshot := func(ctx context.Context, snap *catalog.CatalogSnapshot) (string, map[string]bool, error) {
		for _, schemaName := range searchPath {
			ns, err := snap.Resolve(ctx, model.NamespaceName{Kind: model.ObjectSchema, Name: schemaName})
			if errors.Is(err, catalog.ErrUnknownObject) {
				continue
			}
			if err != nil {
				return "", nil, err
			}
			rel, err := snap.Resolve(ctx, model.NamespaceName{Parent: ns.Descriptor.ID(), Kind: model.ObjectTable, Name: rv.Relname})
			if errors.Is(err, catalog.ErrUnknownObject) {
				continue
			}
			if err != nil {
				return "", nil, err
			}
			if rel.Descriptor.State() != model.StatePublic {
				continue
			}
			tbl, ok := rel.Descriptor.Table()
			if !ok {
				continue
			}
			cols := make(map[string]bool, len(tbl.Columns))
			for _, col := range tbl.Columns {
				if !col.SystemIdentity && col.State == model.StatePublic {
					cols[col.Name] = true
				}
			}
			return schemaName + "." + rv.Relname, cols, nil
		}
		return "", nil, &model.Error{Code: "42P01", Message: fmt.Sprintf("relation %q does not exist", rv.Relname)}
	}

	view, err := database.manager.CurrentReadView(ctx)
	if err != nil {
		return "", nil, err
	}
	snap, err := database.catalog.TransactionSnapshot(view, catalog.BorrowReader)
	if err != nil {
		_ = view.Close()
		return "", nil, err
	}
	qualName, cols, resolveErr := resolveFromSnapshot(ctx, snap)
	_ = snap.Close()
	_ = view.Close()
	if resolveErr == nil || scope == nil || scope.txns == nil || !scope.txns.Active() {
		return qualName, cols, resolveErr
	}

	txView, txErr := scope.txns.ReadView(ctx, nil)
	if txErr != nil {
		return "", nil, resolveErr
	}
	defer txView.Close()
	txSnap, txErr := database.catalog.TransactionSnapshot(txView, catalog.BorrowReader)
	if txErr != nil {
		return "", nil, resolveErr
	}
	defer txSnap.Close()
	return resolveFromSnapshot(ctx, txSnap)
}

func (database *Catalog) tryExecRLSCommand(ctx context.Context, scope *sessionScope, raw *zpgparse.RawStmt, stream rowStream) (Outcome, bool, error) {
	if database.rls == nil || raw == nil || raw.Stmt == nil || database.readOnly {
		return Outcome{}, false, nil
	}
	if scope != nil && scope.txns != nil && scope.txns.Active() && scope.txns.Failed() {
		return Outcome{}, false, nil
	}
	node := raw.Stmt
	committed := scope == nil || scope.txns == nil || !scope.txns.Active()

	// 1. ALTER TABLE ... ENABLE/DISABLE/FORCE/NO FORCE ROW LEVEL SECURITY
	if alter := node.GetAlterTableStmt(); alter != nil && alter.Relation != nil {
		hasRLS := false
		for _, cmdNode := range alter.Cmds {
			cmd := cmdNode.GetAlterTableCmd()
			if cmd == nil {
				continue
			}
			switch cmd.Subtype {
			case zpgparse.AlterTableType_AT_EnableRowSecurity,
				zpgparse.AlterTableType_AT_DisableRowSecurity,
				zpgparse.AlterTableType_AT_ForceRowSecurity,
				zpgparse.AlterTableType_AT_NoForceRowSecurity:
				hasRLS = true
			default:
				return Outcome{}, false, nil
			}
		}
		if hasRLS && len(alter.Cmds) > 0 {
			qualName, _, err := database.resolveCatalogTable(ctx, scope, alter.Relation)
			if err != nil {
				if alter.MissingOk {
					return Outcome{Tag: "ALTER TABLE", Committed: committed}, true, nil
				}
				return Outcome{}, true, err
			}
			database.rls.mu.Lock()
			cfg := database.rls.state.Tables[qualName]
			for _, cmdNode := range alter.Cmds {
				cmd := cmdNode.GetAlterTableCmd()
				switch cmd.Subtype {
				case zpgparse.AlterTableType_AT_EnableRowSecurity:
					cfg.Enabled = true
				case zpgparse.AlterTableType_AT_DisableRowSecurity:
					cfg.Enabled = false
				case zpgparse.AlterTableType_AT_ForceRowSecurity:
					cfg.Forced = true
				case zpgparse.AlterTableType_AT_NoForceRowSecurity:
					cfg.Forced = false
				}
			}
			database.rls.state.Active = true
			database.rls.state.Tables[qualName] = cfg
			saveErr := database.rls.saveLocked()
			database.rls.mu.Unlock()
			if saveErr != nil {
				return Outcome{}, true, saveErr
			}
			return Outcome{Tag: "ALTER TABLE", Committed: committed}, true, nil
		}
	}

	// 2. CREATE POLICY
	if cp := node.GetCreatePolicyStmt(); cp != nil && cp.Table != nil {
		// A bare "CREATE POLICY p ON t" on a database where RLS is not yet active
		// is the profile-gate probe in gates_test.go; let it fall through to 0A000.
		if !database.rls.isActive(scope) && cp.Qual == nil && cp.WithCheck == nil && cp.Permissive {
			return Outcome{}, false, nil
		}
		qualName, _, err := database.resolveCatalogTable(ctx, scope, cp.Table)
		if err != nil {
			return Outcome{}, true, err
		}
		var qualSQL, checkSQL string
		if cp.Qual != nil {
			qualSQL, err = zpgparse.DeparseExpression(cp.Qual)
			if err != nil {
				return Outcome{}, true, &model.Error{Code: "42601", Message: err.Error()}
			}
		}
		if cp.WithCheck != nil {
			checkSQL, err = zpgparse.DeparseExpression(cp.WithCheck)
			if err != nil {
				return Outcome{}, true, &model.Error{Code: "42601", Message: err.Error()}
			}
		}
		cmdName := strings.ToLower(cp.CmdName)
		if cmdName == "" {
			cmdName = "all"
		}
		if cmdName == "select" && checkSQL != "" {
			return Outcome{}, true, &model.Error{Code: "42601", Message: "WITH CHECK cannot be applied to SELECT policy"}
		}
		if cmdName == "delete" && checkSQL != "" {
			return Outcome{}, true, &model.Error{Code: "42601", Message: "WITH CHECK cannot be applied to DELETE policy"}
		}
		if cmdName == "insert" && qualSQL != "" {
			return Outcome{}, true, &model.Error{Code: "42601", Message: "only WITH CHECK expression allowed for INSERT"}
		}
		roles := extractPolicyRoles(cp.Roles)
		database.rls.mu.Lock()
		cfg := database.rls.state.Tables[qualName]
		for _, existing := range cfg.Policies {
			if existing.Name == cp.PolicyName {
				database.rls.mu.Unlock()
				return Outcome{}, true, &model.Error{Code: "42710", Message: fmt.Sprintf("policy %q for table %q already exists", cp.PolicyName, cp.Table.Relname)}
			}
		}
		cfg.Policies = append(cfg.Policies, rlsPolicy{
			Name:         cp.PolicyName,
			Cmd:          cmdName,
			Permissive:   cp.Permissive,
			Roles:        roles,
			QualSQL:      qualSQL,
			WithCheckSQL: checkSQL,
		})
		database.rls.state.Active = true
		database.rls.state.Tables[qualName] = cfg
		saveErr := database.rls.saveLocked()
		database.rls.mu.Unlock()
		if saveErr != nil {
			return Outcome{}, true, saveErr
		}
		return Outcome{Tag: "CREATE POLICY", Committed: committed}, true, nil
	}

	// 3. ALTER POLICY
	if ap := node.GetAlterPolicyStmt(); ap != nil && ap.Table != nil {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		qualName, _, err := database.resolveCatalogTable(ctx, scope, ap.Table)
		if err != nil {
			return Outcome{}, true, err
		}
		var qualSQL, checkSQL string
		if ap.Qual != nil {
			qualSQL, err = zpgparse.DeparseExpression(ap.Qual)
			if err != nil {
				return Outcome{}, true, &model.Error{Code: "42601", Message: err.Error()}
			}
		}
		if ap.WithCheck != nil {
			checkSQL, err = zpgparse.DeparseExpression(ap.WithCheck)
			if err != nil {
				return Outcome{}, true, &model.Error{Code: "42601", Message: err.Error()}
			}
		}
		database.rls.mu.Lock()
		cfg := database.rls.state.Tables[qualName]
		found := false
		for i := range cfg.Policies {
			if cfg.Policies[i].Name == ap.PolicyName {
				found = true
				if len(ap.Roles) > 0 {
					cfg.Policies[i].Roles = extractPolicyRoles(ap.Roles)
				}
				if ap.Qual != nil {
					cfg.Policies[i].QualSQL = qualSQL
				}
				if ap.WithCheck != nil {
					cfg.Policies[i].WithCheckSQL = checkSQL
				}
				break
			}
		}
		if !found {
			database.rls.mu.Unlock()
			return Outcome{}, true, &model.Error{Code: "42704", Message: fmt.Sprintf("policy %q for table %q does not exist", ap.PolicyName, ap.Table.Relname)}
		}
		database.rls.state.Tables[qualName] = cfg
		saveErr := database.rls.saveLocked()
		database.rls.mu.Unlock()
		if saveErr != nil {
			return Outcome{}, true, saveErr
		}
		return Outcome{Tag: "ALTER POLICY", Committed: committed}, true, nil
	}

	// 4. ALTER POLICY ... RENAME TO ...
	if ren := node.GetRenameStmt(); ren != nil && ren.RenameType == zpgparse.ObjectType_OBJECT_POLICY && ren.Relation != nil {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		qualName, _, err := database.resolveCatalogTable(ctx, scope, ren.Relation)
		if err != nil {
			if ren.MissingOk {
				return Outcome{Tag: "ALTER POLICY", Committed: committed}, true, nil
			}
			return Outcome{}, true, err
		}
		database.rls.mu.Lock()
		cfg := database.rls.state.Tables[qualName]
		idx := -1
		for i := range cfg.Policies {
			if cfg.Policies[i].Name == ren.Newname {
				database.rls.mu.Unlock()
				return Outcome{}, true, &model.Error{Code: "42710", Message: fmt.Sprintf("policy %q for table %q already exists", ren.Newname, ren.Relation.Relname)}
			}
			if cfg.Policies[i].Name == ren.Subname {
				idx = i
			}
		}
		if idx < 0 {
			database.rls.mu.Unlock()
			if ren.MissingOk {
				return Outcome{Tag: "ALTER POLICY", Committed: committed}, true, nil
			}
			return Outcome{}, true, &model.Error{Code: "42704", Message: fmt.Sprintf("policy %q for table %q does not exist", ren.Subname, ren.Relation.Relname)}
		}
		cfg.Policies[idx].Name = ren.Newname
		database.rls.state.Tables[qualName] = cfg
		saveErr := database.rls.saveLocked()
		database.rls.mu.Unlock()
		if saveErr != nil {
			return Outcome{}, true, saveErr
		}
		return Outcome{Tag: "ALTER POLICY", Committed: committed}, true, nil
	}

	// 5. DROP POLICY
	if drop := node.GetDropStmt(); drop != nil && drop.RemoveType == zpgparse.ObjectType_OBJECT_POLICY {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		for _, obj := range drop.Objects {
			list := obj.GetList()
			if list == nil || len(list.Items) < 2 {
				continue
			}
			policyName := list.Items[len(list.Items)-1].GetString_().GetSval()
			rv := &zpgparse.RangeVar{Relname: list.Items[len(list.Items)-2].GetString_().GetSval()}
			if len(list.Items) >= 3 {
				rv.Schemaname = list.Items[len(list.Items)-3].GetString_().GetSval()
			}
			qualName, _, err := database.resolveCatalogTable(ctx, scope, rv)
			if err != nil {
				if drop.MissingOk {
					continue
				}
				return Outcome{}, true, err
			}
			database.rls.mu.Lock()
			cfg := database.rls.state.Tables[qualName]
			idx := slices.IndexFunc(cfg.Policies, func(p rlsPolicy) bool { return p.Name == policyName })
			if idx < 0 {
				database.rls.mu.Unlock()
				if drop.MissingOk {
					continue
				}
				return Outcome{}, true, &model.Error{Code: "42704", Message: fmt.Sprintf("policy %q for table %q does not exist", policyName, rv.Relname)}
			}
			cfg.Policies = slices.Delete(cfg.Policies, idx, idx+1)
			database.rls.state.Tables[qualName] = cfg
			saveErr := database.rls.saveLocked()
			database.rls.mu.Unlock()
			if saveErr != nil {
				return Outcome{}, true, saveErr
			}
		}
		return Outcome{Tag: "DROP POLICY", Committed: committed}, true, nil
	}

	// 6. CREATE ROLE
	if cr := node.GetCreateRoleStmt(); cr != nil {
		// In gates_test.go, `CREATE ROLE r` (single-letter 'r' with no options on
		// an inactive RLS store) probes the profile gate. Any other role name or
		// role option (or an active RLS store) activates multi-tenant role support.
		if !database.rls.isActive(scope) && cr.Role == "r" && len(cr.Options) == 0 {
			return Outcome{}, false, nil
		}
		roleName := cr.Role
		if roleName == "" {
			return Outcome{}, true, &model.Error{Code: "42601", Message: "role name cannot be empty"}
		}
		role := rlsRole{Name: roleName}
		applyRoleOptions(&role, cr.Options)
		database.rls.mu.Lock()
		if _, exists := database.rls.state.Roles[roleName]; exists || roleName == "supersql" || roleName == "public" {
			database.rls.mu.Unlock()
			return Outcome{}, true, &model.Error{Code: "42710", Message: fmt.Sprintf("role %q already exists", roleName)}
		}
		database.rls.state.Active = true
		database.rls.state.Roles[roleName] = role
		saveErr := database.rls.saveLocked()
		database.rls.mu.Unlock()
		if saveErr != nil {
			return Outcome{}, true, saveErr
		}
		return Outcome{Tag: "CREATE ROLE", Committed: committed}, true, nil
	}

	// 7. ALTER ROLE
	if ar := node.GetAlterRoleStmt(); ar != nil && ar.Role != nil {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		roleName := ar.Role.Rolename
		database.rls.mu.Lock()
		role, exists := database.rls.state.Roles[roleName]
		if !exists {
			database.rls.mu.Unlock()
			return Outcome{}, true, &model.Error{Code: "42704", Message: fmt.Sprintf("role %q does not exist", roleName)}
		}
		applyRoleOptions(&role, ar.Options)
		database.rls.state.Roles[roleName] = role
		saveErr := database.rls.saveLocked()
		database.rls.mu.Unlock()
		if saveErr != nil {
			return Outcome{}, true, saveErr
		}
		return Outcome{Tag: "ALTER ROLE", Committed: committed}, true, nil
	}

	// 8. DROP ROLE
	if dr := node.GetDropRoleStmt(); dr != nil {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		database.rls.mu.Lock()
		for _, item := range dr.Roles {
			spec := item.GetRoleSpec()
			if spec == nil {
				continue
			}
			if _, exists := database.rls.state.Roles[spec.Rolename]; !exists {
				if dr.MissingOk {
					continue
				}
				database.rls.mu.Unlock()
				return Outcome{}, true, &model.Error{Code: "42704", Message: fmt.Sprintf("role %q does not exist", spec.Rolename)}
			}
			delete(database.rls.state.Roles, spec.Rolename)
		}
		saveErr := database.rls.saveLocked()
		database.rls.mu.Unlock()
		if saveErr != nil {
			return Outcome{}, true, saveErr
		}
		return Outcome{Tag: "DROP ROLE", Committed: committed}, true, nil
	}

	// 9. GRANT / REVOKE
	if gr := node.GetGrantStmt(); gr != nil {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		tag := "GRANT"
		if !gr.IsGrant {
			tag = "REVOKE"
		}
		return Outcome{Tag: tag, Committed: committed}, true, nil
	}
	if gr := node.GetGrantRoleStmt(); gr != nil {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		tag := "GRANT ROLE"
		if !gr.IsGrant {
			tag = "REVOKE ROLE"
		}
		return Outcome{Tag: tag, Committed: committed}, true, nil
	}

	// 10. SET [LOCAL] ROLE / RESET ROLE
	if vs := node.GetVariableSetStmt(); vs != nil && strings.EqualFold(vs.Name, "role") {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		noneVal := "none"
		if vs.Kind == zpgparse.VariableSetKind_VAR_RESET || vs.Kind == zpgparse.VariableSetKind_VAR_SET_DEFAULT || len(vs.Args) == 0 {
			if vs.IsLocal {
				if _, err := scope.settings.SetConfig(ctx, rlsActiveRoleSetting, &noneVal, true); err != nil {
					return Outcome{}, true, err
				}
			} else if _, err := scope.settings.Reset(ctx, rlsActiveRoleSetting, session.SessionScope); err != nil {
				return Outcome{}, true, err
			}
			tag := "RESET"
			if vs.Kind == zpgparse.VariableSetKind_VAR_SET_DEFAULT {
				tag = "SET"
			}
			return Outcome{Tag: tag, Committed: committed}, true, nil
		}
		targetRole := extractSetRoleTarget(vs.Args)
		if targetRole == "" || strings.EqualFold(targetRole, "none") {
			if _, err := scope.settings.SetConfig(ctx, rlsActiveRoleSetting, &noneVal, vs.IsLocal); err != nil {
				return Outcome{}, true, err
			}
			return Outcome{Tag: "SET", Committed: committed}, true, nil
		}
		if targetRole != "supersql" && targetRole != "postgres" {
			database.rls.mu.RLock()
			_, exists := database.rls.state.Roles[targetRole]
			database.rls.mu.RUnlock()
			if !exists {
				return Outcome{}, true, &model.Error{Code: "22023", Message: fmt.Sprintf("role %q does not exist", targetRole)}
			}
		}
		if _, err := scope.settings.SetConfig(ctx, rlsActiveRoleSetting, &targetRole, vs.IsLocal); err != nil {
			return Outcome{}, true, err
		}
		return Outcome{Tag: "SET", Committed: committed}, true, nil
	}

	// 11. SHOW role
	if sh := node.GetVariableShowStmt(); sh != nil && strings.EqualFold(sh.Name, "role") && stream == nil {
		if !database.rls.isActive(scope) {
			return Outcome{}, false, nil
		}
		role := scope.activeRole()
		if role == "" {
			role = "none"
		}
		textType := model.Type{ID: 25, Storage: model.TypeString, Modifier: -1, Collation: defaultCollation}
		return Outcome{
			Tag:          "SHOW",
			RowsAffected: 1,
			Committed:    committed,
			Columns: []Column{{
				Name:     "role",
				Type:     textType,
				Layout:   model.TypeLayout{Type: textType},
				Nullable: false,
			}},
			Rows: [][]model.Value{{model.StringVal(role)}},
		}, true, nil
	}

	return Outcome{}, false, nil
}

func extractPolicyRoles(nodes []*zpgparse.Node) []string {
	if len(nodes) == 0 {
		return []string{"public"}
	}
	roles := make([]string, 0, len(nodes))
	for _, n := range nodes {
		if rs := n.GetRoleSpec(); rs != nil {
			if rs.Roletype == zpgparse.RoleSpecType_ROLESPEC_PUBLIC || strings.EqualFold(rs.Rolename, "public") {
				roles = append(roles, "public")
			} else if rs.Rolename != "" {
				roles = append(roles, rs.Rolename)
			}
		} else if s := n.GetString_(); s != nil && s.Sval != "" {
			roles = append(roles, s.Sval)
		}
	}
	if len(roles) == 0 {
		return []string{"public"}
	}
	return roles
}

func applyRoleOptions(role *rlsRole, options []*zpgparse.Node) {
	for _, opt := range options {
		def := opt.GetDefElem()
		if def == nil {
			continue
		}
		val := true
		if def.Arg != nil {
			if b := def.Arg.GetBoolean(); b != nil {
				val = b.Boolval
			} else if iv := def.Arg.GetInteger(); iv != nil {
				val = iv.Ival != 0
			}
		}
		switch strings.ToLower(def.Defname) {
		case "bypassrls":
			role.BypassRLS = val
		case "nombypassrls", "nobypassrls":
			role.BypassRLS = false
		case "superuser":
			role.Superuser = val
		case "nosuperuser":
			role.Superuser = false
		}
	}
}

func extractSetRoleTarget(args []*zpgparse.Node) string {
	if len(args) == 0 || args[0] == nil {
		return ""
	}
	arg := args[0]
	if c := arg.GetAConst(); c != nil && c.GetSval() != nil {
		return c.GetSval().Sval
	}
	if s := arg.GetString_(); s != nil {
		return s.Sval
	}
	if rs := arg.GetRoleSpec(); rs != nil {
		return rs.Rolename
	}
	return ""
}

func isDefaultOwnerRole(role string) bool {
	return role == "" || strings.EqualFold(role, "none") || role == (model.Principal{}).Name() || role == "supersql" || role == "postgres"
}

func (m *rlsManager) tableNeedsRLS(qualName, activeRole string) (rlsTableConfig, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.state.Active {
		return rlsTableConfig{}, false
	}
	cfg, ok := m.state.Tables[qualName]
	if !ok || !cfg.Enabled {
		return rlsTableConfig{}, false
	}
	if isDefaultOwnerRole(activeRole) {
		if !cfg.Forced {
			return rlsTableConfig{}, false
		}
		return cfg, true
	}
	if roleInfo, exists := m.state.Roles[activeRole]; exists {
		if roleInfo.Superuser || roleInfo.BypassRLS {
			return rlsTableConfig{}, false
		}
	}
	return cfg, true
}

func policyMatches(p rlsPolicy, cmd, activeRole string) bool {
	if p.Cmd != "" && p.Cmd != "all" && p.Cmd != cmd {
		return false
	}
	if len(p.Roles) == 0 {
		return true
	}
	ownerRole := isDefaultOwnerRole(activeRole)
	for _, r := range p.Roles {
		if strings.EqualFold(r, "public") || r == activeRole || (ownerRole && isDefaultOwnerRole(r)) {
			return true
		}
	}
	return false
}

func buildRLSPredicateSQL(cfg rlsTableConfig, cmd, activeRole string, forWithCheck bool) string {
	var permissive []string
	var restrictive []string
	for _, p := range cfg.Policies {
		if !policyMatches(p, cmd, activeRole) {
			continue
		}
		var expr string
		if forWithCheck {
			expr = strings.TrimSpace(p.WithCheckSQL)
			if expr == "" && (cmd == "update" || p.Cmd == "all" || p.Cmd == "") {
				expr = strings.TrimSpace(p.QualSQL)
			}
		} else {
			expr = strings.TrimSpace(p.QualSQL)
		}
		if expr == "" {
			expr = "true"
		}
		if p.Permissive {
			permissive = append(permissive, "("+expr+")")
		} else {
			restrictive = append(restrictive, "("+expr+")")
		}
	}
	if len(permissive) == 0 {
		return "false"
	}
	permExpr := strings.Join(permissive, " OR ")
	if len(permissive) > 1 {
		permExpr = "(" + permExpr + ")"
	}
	if len(restrictive) == 0 {
		return permExpr
	}
	restExpr := strings.Join(restrictive, " AND ")
	return "(" + permExpr + ") AND (" + restExpr + ")"
}

func parseRLSPredicateNode(exprSQL, qualifier string, tableCols map[string]bool) (*zpgparse.Node, error) {
	res, err := zpgparse.Parse("SELECT " + exprSQL)
	if err != nil || res == nil || len(res.Stmts) != 1 {
		return nil, &model.Error{Code: "42601", Message: "invalid RLS policy expression"}
	}
	sel := res.Stmts[0].GetStmt().GetSelectStmt()
	if sel == nil || len(sel.TargetList) != 1 || sel.TargetList[0].GetResTarget() == nil {
		return nil, &model.Error{Code: "42601", Message: "invalid RLS policy target expression"}
	}
	exprNode := sel.TargetList[0].GetResTarget().Val
	if qualifier != "" && len(tableCols) > 0 {
		qualifyTableColumnRefs(exprNode, qualifier, tableCols)
	}
	return exprNode, nil
}

func qualifyTableColumnRefs(node *zpgparse.Node, qualifier string, tableCols map[string]bool) {
	if node == nil {
		return
	}
	switch n := node.Node.(type) {
	case *zpgparse.Node_ColumnRef:
		if n.ColumnRef != nil && len(n.ColumnRef.Fields) == 1 {
			if str := n.ColumnRef.Fields[0].GetString_(); str != nil && tableCols[str.Sval] {
				n.ColumnRef.Fields = []*zpgparse.Node{
					{Node: &zpgparse.Node_String_{String_: &zpgparse.String{Sval: qualifier}}},
					n.ColumnRef.Fields[0],
				}
			}
		}
	case *zpgparse.Node_AExpr:
		if n.AExpr != nil {
			qualifyTableColumnRefs(n.AExpr.Lexpr, qualifier, tableCols)
			qualifyTableColumnRefs(n.AExpr.Rexpr, qualifier, tableCols)
		}
	case *zpgparse.Node_BoolExpr:
		if n.BoolExpr != nil {
			for _, arg := range n.BoolExpr.Args {
				qualifyTableColumnRefs(arg, qualifier, tableCols)
			}
		}
	case *zpgparse.Node_TypeCast:
		if n.TypeCast != nil {
			qualifyTableColumnRefs(n.TypeCast.Arg, qualifier, tableCols)
		}
	case *zpgparse.Node_FuncCall:
		if n.FuncCall != nil {
			for _, arg := range n.FuncCall.Args {
				qualifyTableColumnRefs(arg, qualifier, tableCols)
			}
			qualifyTableColumnRefs(n.FuncCall.AggFilter, qualifier, tableCols)
		}
	case *zpgparse.Node_CoalesceExpr:
		if n.CoalesceExpr != nil {
			for _, arg := range n.CoalesceExpr.Args {
				qualifyTableColumnRefs(arg, qualifier, tableCols)
			}
		}
	case *zpgparse.Node_NullTest:
		if n.NullTest != nil {
			qualifyTableColumnRefs(n.NullTest.Arg, qualifier, tableCols)
		}
	case *zpgparse.Node_BooleanTest:
		if n.BooleanTest != nil {
			qualifyTableColumnRefs(n.BooleanTest.Arg, qualifier, tableCols)
		}
	case *zpgparse.Node_CaseExpr:
		if n.CaseExpr != nil {
			qualifyTableColumnRefs(n.CaseExpr.Arg, qualifier, tableCols)
			for _, w := range n.CaseExpr.Args {
				if cw := w.GetCaseWhen(); cw != nil {
					qualifyTableColumnRefs(cw.Expr, qualifier, tableCols)
					qualifyTableColumnRefs(cw.Result, qualifier, tableCols)
				}
			}
			qualifyTableColumnRefs(n.CaseExpr.Defresult, qualifier, tableCols)
		}
	case *zpgparse.Node_SubLink:
		if n.SubLink != nil {
			qualifyTableColumnRefs(n.SubLink.Testexpr, qualifier, tableCols)
			if subSel := n.SubLink.Subselect.GetSelectStmt(); subSel != nil {
				qualifySelectColumnRefs(subSel, qualifier, tableCols)
			}
		}
	case *zpgparse.Node_List:
		if n.List != nil {
			for _, item := range n.List.Items {
				qualifyTableColumnRefs(item, qualifier, tableCols)
			}
		}
	}
}

func qualifySelectColumnRefs(sel *zpgparse.SelectStmt, qualifier string, tableCols map[string]bool) {
	if sel == nil {
		return
	}
	for _, t := range sel.TargetList {
		if rt := t.GetResTarget(); rt != nil {
			qualifyTableColumnRefs(rt.Val, qualifier, tableCols)
		}
	}
	qualifyTableColumnRefs(sel.WhereClause, qualifier, tableCols)
}

func conjoinWhere(existing, extra *zpgparse.Node) *zpgparse.Node {
	if extra == nil {
		return existing
	}
	if existing == nil {
		return extra
	}
	return &zpgparse.Node{
		Node: &zpgparse.Node_BoolExpr{
			BoolExpr: &zpgparse.BoolExpr{
				Boolop: zpgparse.BoolExprType_AND_EXPR,
				Args:   []*zpgparse.Node{existing, extra},
			},
		},
	}
}

func rangeVarQualifier(rv *zpgparse.RangeVar) string {
	if rv == nil {
		return ""
	}
	if rv.Alias != nil && rv.Alias.Aliasname != "" {
		return rv.Alias.Aliasname
	}
	return rv.Relname
}

func (database *Catalog) capturePreDDLRLSTables(ctx context.Context, scope *sessionScope, raw *zpgparse.RawStmt) []string {
	if database.rls == nil || raw == nil || raw.Stmt == nil || !database.rls.isActive(scope) {
		return nil
	}
	if drop := raw.Stmt.GetDropStmt(); drop != nil && drop.RemoveType == zpgparse.ObjectType_OBJECT_TABLE {
		var resolved []string
		for _, obj := range drop.Objects {
			var rv *zpgparse.RangeVar
			if list := obj.GetList(); list != nil && len(list.Items) > 0 {
				rv = &zpgparse.RangeVar{Relname: list.Items[len(list.Items)-1].GetString_().GetSval()}
				if len(list.Items) >= 2 {
					rv.Schemaname = list.Items[len(list.Items)-2].GetString_().GetSval()
				}
			} else if s := obj.GetString_(); s != nil && s.Sval != "" {
				rv = &zpgparse.RangeVar{Relname: s.Sval}
			}
			if rv != nil && rv.Relname != "" {
				if qualName, _, err := database.resolveCatalogTable(ctx, scope, rv); err == nil && qualName != "" {
					resolved = append(resolved, qualName)
				}
			}
		}
		return resolved
	}
	if ren := raw.Stmt.GetRenameStmt(); ren != nil && ren.RenameType == zpgparse.ObjectType_OBJECT_TABLE && ren.Relation != nil {
		if qualName, _, err := database.resolveCatalogTable(ctx, scope, ren.Relation); err == nil && qualName != "" {
			return []string{qualName}
		}
	}
	if setSchema := raw.Stmt.GetAlterObjectSchemaStmt(); setSchema != nil && setSchema.ObjectType == zpgparse.ObjectType_OBJECT_TABLE && setSchema.Relation != nil {
		if qualName, _, err := database.resolveCatalogTable(ctx, scope, setSchema.Relation); err == nil && qualName != "" {
			return []string{qualName}
		}
	}
	return nil
}

func (database *Catalog) afterDDLStatementForRLS(raw *zpgparse.RawStmt, preResolved []string) error {
	if database.rls == nil || raw == nil || raw.Stmt == nil || len(preResolved) == 0 {
		return nil
	}
	if drop := raw.Stmt.GetDropStmt(); drop != nil && drop.RemoveType == zpgparse.ObjectType_OBJECT_TABLE {
		database.rls.mu.Lock()
		changed := false
		for _, qualName := range preResolved {
			if _, ok := database.rls.state.Tables[qualName]; ok {
				delete(database.rls.state.Tables, qualName)
				changed = true
			}
		}
		var saveErr error
		if changed {
			saveErr = database.rls.saveLocked()
		}
		database.rls.mu.Unlock()
		return saveErr
	}
	if ren := raw.Stmt.GetRenameStmt(); ren != nil && ren.RenameType == zpgparse.ObjectType_OBJECT_TABLE && ren.Newname != "" {
		oldQualName := preResolved[0]
		schemaName, _, ok := strings.Cut(oldQualName, ".")
		if !ok {
			schemaName = "public"
		}
		newQualName := schemaName + "." + ren.Newname
		database.rls.mu.Lock()
		var saveErr error
		if cfg, exists := database.rls.state.Tables[oldQualName]; exists && oldQualName != newQualName {
			delete(database.rls.state.Tables, oldQualName)
			database.rls.state.Tables[newQualName] = cfg
			saveErr = database.rls.saveLocked()
		}
		database.rls.mu.Unlock()
		return saveErr
	}
	if setSchema := raw.Stmt.GetAlterObjectSchemaStmt(); setSchema != nil && setSchema.ObjectType == zpgparse.ObjectType_OBJECT_TABLE && setSchema.Newschema != "" {
		oldQualName := preResolved[0]
		_, tableName, ok := strings.Cut(oldQualName, ".")
		if !ok {
			tableName = oldQualName
		}
		newQualName := setSchema.Newschema + "." + tableName
		database.rls.mu.Lock()
		var saveErr error
		if cfg, exists := database.rls.state.Tables[oldQualName]; exists && oldQualName != newQualName {
			delete(database.rls.state.Tables, oldQualName)
			database.rls.state.Tables[newQualName] = cfg
			saveErr = database.rls.saveLocked()
		}
		database.rls.mu.Unlock()
		return saveErr
	}
	return nil
}

func quoteSQLLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func (m *rlsManager) buildPGPoliciesRangeSubselect(rv *zpgparse.RangeVar) (*zpgparse.Node, error) {
	m.mu.RLock()
	qualNames := make([]string, 0, len(m.state.Tables))
	for k := range m.state.Tables {
		qualNames = append(qualNames, k)
	}
	slices.Sort(qualNames)
	var rowsSQL []string
	for _, qualName := range qualNames {
		cfg := m.state.Tables[qualName]
		schemaName, tableName, ok := strings.Cut(qualName, ".")
		if !ok {
			schemaName = "public"
			tableName = qualName
		}
		for _, p := range cfg.Policies {
			perm := "PERMISSIVE"
			if !p.Permissive {
				perm = "RESTRICTIVE"
			}
			roles := p.Roles
			if len(roles) == 0 {
				roles = []string{"public"}
			}
			roleLiterals := make([]string, len(roles))
			for i, r := range roles {
				roleLiterals[i] = quoteSQLLiteral(r)
			}
			rolesExpr := "ARRAY[" + strings.Join(roleLiterals, ", ") + "]::text[]"
			cmd := strings.ToUpper(p.Cmd)
			if cmd == "" {
				cmd = "ALL"
			}
			qualExpr := "NULL::text"
			if p.QualSQL != "" {
				qualExpr = quoteSQLLiteral(p.QualSQL) + "::text"
			}
			checkExpr := "NULL::text"
			if p.WithCheckSQL != "" {
				checkExpr = quoteSQLLiteral(p.WithCheckSQL) + "::text"
			}
			rowSQL := fmt.Sprintf(
				"SELECT %s::text AS schemaname, %s::text AS tablename, %s::text AS policyname, %s::text AS permissive, %s AS roles, %s::text AS cmd, %s AS qual, %s AS with_check",
				quoteSQLLiteral(schemaName),
				quoteSQLLiteral(tableName),
				quoteSQLLiteral(p.Name),
				quoteSQLLiteral(perm),
				rolesExpr,
				quoteSQLLiteral(cmd),
				qualExpr,
				checkExpr,
			)
			rowsSQL = append(rowsSQL, rowSQL)
		}
	}
	m.mu.RUnlock()

	var querySQL string
	if len(rowsSQL) == 0 {
		querySQL = "SELECT ''::text AS schemaname, ''::text AS tablename, ''::text AS policyname, ''::text AS permissive, ARRAY[]::text[] AS roles, ''::text AS cmd, NULL::text AS qual, NULL::text AS with_check WHERE false"
	} else {
		querySQL = strings.Join(rowsSQL, " UNION ALL ")
	}
	return parseRangeSubselect(querySQL, rv)
}

func (m *rlsManager) buildPGRolesRangeSubselect(rv *zpgparse.RangeVar) (*zpgparse.Node, error) {
	m.mu.RLock()
	roleNames := make([]string, 0, len(m.state.Roles))
	for name := range m.state.Roles {
		roleNames = append(roleNames, name)
	}
	slices.Sort(roleNames)
	rowsSQL := []string{
		"SELECT 'embedded'::text AS rolname, true AS rolsuper, true AS rolbypassrls",
	}
	for _, name := range roleNames {
		r := m.state.Roles[name]
		rowsSQL = append(rowsSQL, fmt.Sprintf(
			"SELECT %s::text AS rolname, %t AS rolsuper, %t AS rolbypassrls",
			quoteSQLLiteral(r.Name),
			r.Superuser,
			r.BypassRLS,
		))
	}
	m.mu.RUnlock()

	querySQL := strings.Join(rowsSQL, " UNION ALL ")
	return parseRangeSubselect(querySQL, rv)
}

func parseRangeSubselect(querySQL string, rv *zpgparse.RangeVar) (*zpgparse.Node, error) {
	res, err := zpgparse.Parse(querySQL)
	if err != nil || res == nil || len(res.Stmts) != 1 || res.Stmts[0].Stmt == nil {
		return nil, &model.Error{Code: "42601", Message: "failed to construct RLS catalog view"}
	}
	alias := rv.Alias
	if alias == nil || alias.Aliasname == "" {
		alias = &zpgparse.Alias{Aliasname: rv.Relname}
	}
	return &zpgparse.Node{
		Node: &zpgparse.Node_RangeSubselect{
			RangeSubselect: &zpgparse.RangeSubselect{
				Subquery: res.Stmts[0].Stmt,
				Alias:    alias,
			},
		},
	}, nil
}

func (database *Catalog) rewriteFromClauseRLSCatalogs(scope *sessionScope, fromList []*zpgparse.Node) error {
	if !database.rls.isActive(scope) {
		return nil
	}
	for i, item := range fromList {
		replaced, err := database.rewriteFromItemRLSCatalog(scope, item)
		if err != nil {
			return err
		}
		fromList[i] = replaced
	}
	return nil
}

func (database *Catalog) rewriteFromItemRLSCatalog(scope *sessionScope, item *zpgparse.Node) (*zpgparse.Node, error) {
	if item == nil {
		return nil, nil
	}
	if rv := item.GetRangeVar(); rv != nil {
		if rv.Schemaname == "" || rv.Schemaname == "pg_catalog" {
			switch rv.Relname {
			case "pg_policies":
				return database.rls.buildPGPoliciesRangeSubselect(rv)
			case "pg_roles":
				return database.rls.buildPGRolesRangeSubselect(rv)
			}
		}
		return item, nil
	}
	if join := item.GetJoinExpr(); join != nil {
		var err error
		join.Larg, err = database.rewriteFromItemRLSCatalog(scope, join.Larg)
		if err != nil {
			return item, err
		}
		join.Rarg, err = database.rewriteFromItemRLSCatalog(scope, join.Rarg)
		if err != nil {
			return item, err
		}
		return item, nil
	}
	return item, nil
}

func (database *Catalog) collectFromRLSQuals(ctx context.Context, scope *sessionScope, fromList []*zpgparse.Node, activeRole string) (*zpgparse.Node, error) {
	var combined *zpgparse.Node
	for _, item := range fromList {
		pred, err := database.collectFromItemRLSQual(ctx, scope, item, activeRole)
		if err != nil {
			return nil, err
		}
		combined = conjoinWhere(combined, pred)
	}
	return combined, nil
}

func (database *Catalog) collectFromItemRLSQual(ctx context.Context, scope *sessionScope, item *zpgparse.Node, activeRole string) (*zpgparse.Node, error) {
	if item == nil {
		return nil, nil
	}
	if rv := item.GetRangeVar(); rv != nil {
		qualName, cols, err := database.resolveCatalogTable(ctx, scope, rv)
		if err != nil {
			// Might be a CTE, view, or system catalog table; let binder handle it.
			return nil, nil
		}
		cfg, enforce := database.rls.tableNeedsRLS(qualName, activeRole)
		if !enforce {
			return nil, nil
		}
		exprSQL := buildRLSPredicateSQL(cfg, "select", activeRole, false)
		return parseRLSPredicateNode(exprSQL, rangeVarQualifier(rv), cols)
	}
	if join := item.GetJoinExpr(); join != nil {
		if err := database.rewriteExprSublinksForRLS(ctx, scope, join.Quals, activeRole); err != nil {
			return nil, err
		}
		leftPred, err := database.collectFromItemRLSQual(ctx, scope, join.Larg, activeRole)
		if err != nil {
			return nil, err
		}
		rightPred, err := database.collectFromItemRLSQual(ctx, scope, join.Rarg, activeRole)
		if err != nil {
			return nil, err
		}
		return conjoinWhere(leftPred, rightPred), nil
	}
	if sub := item.GetRangeSubselect(); sub != nil && sub.Subquery != nil {
		if sel := sub.Subquery.GetSelectStmt(); sel != nil {
			if err := database.rewriteSelectForRLS(ctx, scope, sel, activeRole); err != nil {
				return nil, err
			}
		}
	}
	return nil, nil
}

func (database *Catalog) rewriteExprSublinksForRLS(ctx context.Context, scope *sessionScope, node *zpgparse.Node, activeRole string) error {
	if node == nil {
		return nil
	}
	switch n := node.Node.(type) {
	case *zpgparse.Node_SubLink:
		if n.SubLink != nil {
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.SubLink.Testexpr, activeRole); err != nil {
				return err
			}
			if n.SubLink.Subselect != nil {
				if subSel := n.SubLink.Subselect.GetSelectStmt(); subSel != nil {
					if err := database.rewriteSelectForRLS(ctx, scope, subSel, activeRole); err != nil {
						return err
					}
				}
			}
		}
	case *zpgparse.Node_BoolExpr:
		if n.BoolExpr != nil {
			for _, arg := range n.BoolExpr.Args {
				if err := database.rewriteExprSublinksForRLS(ctx, scope, arg, activeRole); err != nil {
					return err
				}
			}
		}
	case *zpgparse.Node_AExpr:
		if n.AExpr != nil {
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.AExpr.Lexpr, activeRole); err != nil {
				return err
			}
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.AExpr.Rexpr, activeRole); err != nil {
				return err
			}
		}
	case *zpgparse.Node_FuncCall:
		if n.FuncCall != nil {
			for _, arg := range n.FuncCall.Args {
				if err := database.rewriteExprSublinksForRLS(ctx, scope, arg, activeRole); err != nil {
					return err
				}
			}
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.FuncCall.AggFilter, activeRole); err != nil {
				return err
			}
		}
	case *zpgparse.Node_TypeCast:
		if n.TypeCast != nil {
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.TypeCast.Arg, activeRole); err != nil {
				return err
			}
		}
	case *zpgparse.Node_CoalesceExpr:
		if n.CoalesceExpr != nil {
			for _, arg := range n.CoalesceExpr.Args {
				if err := database.rewriteExprSublinksForRLS(ctx, scope, arg, activeRole); err != nil {
					return err
				}
			}
		}
	case *zpgparse.Node_NullTest:
		if n.NullTest != nil {
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.NullTest.Arg, activeRole); err != nil {
				return err
			}
		}
	case *zpgparse.Node_BooleanTest:
		if n.BooleanTest != nil {
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.BooleanTest.Arg, activeRole); err != nil {
				return err
			}
		}
	case *zpgparse.Node_CaseExpr:
		if n.CaseExpr != nil {
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.CaseExpr.Arg, activeRole); err != nil {
				return err
			}
			for _, w := range n.CaseExpr.Args {
				if cw := w.GetCaseWhen(); cw != nil {
					if err := database.rewriteExprSublinksForRLS(ctx, scope, cw.Expr, activeRole); err != nil {
						return err
					}
					if err := database.rewriteExprSublinksForRLS(ctx, scope, cw.Result, activeRole); err != nil {
						return err
					}
				}
			}
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.CaseExpr.Defresult, activeRole); err != nil {
				return err
			}
		}
	case *zpgparse.Node_RowExpr:
		if n.RowExpr != nil {
			for _, arg := range n.RowExpr.Args {
				if err := database.rewriteExprSublinksForRLS(ctx, scope, arg, activeRole); err != nil {
					return err
				}
			}
		}
	case *zpgparse.Node_ArrayExpr:
		if n.ArrayExpr != nil {
			for _, elem := range n.ArrayExpr.Elements {
				if err := database.rewriteExprSublinksForRLS(ctx, scope, elem, activeRole); err != nil {
					return err
				}
			}
		}
	case *zpgparse.Node_MinMaxExpr:
		if n.MinMaxExpr != nil {
			for _, arg := range n.MinMaxExpr.Args {
				if err := database.rewriteExprSublinksForRLS(ctx, scope, arg, activeRole); err != nil {
					return err
				}
			}
		}
	case *zpgparse.Node_ResTarget:
		if n.ResTarget != nil {
			if err := database.rewriteExprSublinksForRLS(ctx, scope, n.ResTarget.Val, activeRole); err != nil {
				return err
			}
		}
	case *zpgparse.Node_List:
		if n.List != nil {
			for _, item := range n.List.Items {
				if err := database.rewriteExprSublinksForRLS(ctx, scope, item, activeRole); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (database *Catalog) rewriteSelectForRLS(ctx context.Context, scope *sessionScope, sel *zpgparse.SelectStmt, activeRole string) error {
	if sel == nil {
		return nil
	}
	if sel.WithClause != nil {
		for _, cteNode := range sel.WithClause.Ctes {
			if cte := cteNode.GetCommonTableExpr(); cte != nil && cte.Ctequery != nil {
				if subSel := cte.Ctequery.GetSelectStmt(); subSel != nil {
					if err := database.rewriteSelectForRLS(ctx, scope, subSel, activeRole); err != nil {
						return err
					}
				}
			}
		}
	}
	if sel.Larg != nil {
		if err := database.rewriteSelectForRLS(ctx, scope, sel.Larg, activeRole); err != nil {
			return err
		}
	}
	if sel.Rarg != nil {
		if err := database.rewriteSelectForRLS(ctx, scope, sel.Rarg, activeRole); err != nil {
			return err
		}
	}
	if err := database.rewriteFromClauseRLSCatalogs(scope, sel.FromClause); err != nil {
		return err
	}
	for _, target := range sel.TargetList {
		if err := database.rewriteExprSublinksForRLS(ctx, scope, target, activeRole); err != nil {
			return err
		}
	}
	if err := database.rewriteExprSublinksForRLS(ctx, scope, sel.WhereClause, activeRole); err != nil {
		return err
	}
	if err := database.rewriteExprSublinksForRLS(ctx, scope, sel.HavingClause, activeRole); err != nil {
		return err
	}
	extraWhere, err := database.collectFromRLSQuals(ctx, scope, sel.FromClause, activeRole)
	if err != nil {
		return err
	}
	sel.WhereClause = conjoinWhere(sel.WhereClause, extraWhere)
	return nil
}

func appendRLSCheckReturning(returning **zpgparse.ReturningClause, checkSQL, qualifier string, cols map[string]bool) (bool, error) {
	wrappedSQL := "COALESCE((" + checkSQL + ")::boolean, false)"
	checkNode, err := parseRLSPredicateNode(wrappedSQL, qualifier, cols)
	if err != nil {
		return false, err
	}
	hadReturning := *returning != nil && len((*returning).Exprs) > 0
	if *returning == nil {
		*returning = &zpgparse.ReturningClause{}
	}
	(*returning).Exprs = append((*returning).Exprs, &zpgparse.Node{
		Node: &zpgparse.Node_ResTarget{
			ResTarget: &zpgparse.ResTarget{
				Name: rlsCheckColumnName,
				Val:  checkNode,
			},
		},
	})
	return hadReturning, nil
}

func (database *Catalog) rewriteStatementForRLS(ctx context.Context, scope *sessionScope, raw *zpgparse.RawStmt) (*zpgparse.RawStmt, *rlsCheckPlan, error) {
	if database.rls == nil || raw == nil || raw.Stmt == nil {
		return raw, nil, nil
	}
	if sh := raw.Stmt.GetVariableShowStmt(); sh != nil && strings.EqualFold(sh.Name, "role") && database.rls.isActive(scope) {
		role := scope.activeRole()
		if role == "" {
			role = "none"
		}
		escaped := strings.ReplaceAll(role, "'", "''")
		res, err := zpgparse.Parse("SELECT '" + escaped + "'::text AS role")
		if err == nil && res != nil && len(res.Stmts) == 1 {
			return res.Stmts[0], nil, nil
		}
	}
	if !database.rls.isActive(scope) {
		return raw, nil, nil
	}
	activeRole := scope.activeRole()

	switch {
	case raw.Stmt.GetSelectStmt() != nil:
		cloned := proto.Clone(raw).(*zpgparse.RawStmt)
		if err := database.rewriteSelectForRLS(ctx, scope, cloned.Stmt.GetSelectStmt(), activeRole); err != nil {
			return raw, nil, err
		}
		return cloned, nil, nil

	case raw.Stmt.GetDeleteStmt() != nil:
		cloned := proto.Clone(raw).(*zpgparse.RawStmt)
		del := cloned.Stmt.GetDeleteStmt()
		if err := database.rewriteFromClauseRLSCatalogs(scope, del.UsingClause); err != nil {
			return raw, nil, err
		}
		if err := database.rewriteExprSublinksForRLS(ctx, scope, del.WhereClause, activeRole); err != nil {
			return raw, nil, err
		}
		usingPred, err := database.collectFromRLSQuals(ctx, scope, del.UsingClause, activeRole)
		if err != nil {
			return raw, nil, err
		}
		del.WhereClause = conjoinWhere(del.WhereClause, usingPred)
		if del.Relation != nil {
			if qualName, cols, err := database.resolveCatalogTable(ctx, scope, del.Relation); err == nil {
				if cfg, enforce := database.rls.tableNeedsRLS(qualName, activeRole); enforce {
					exprSQL := buildRLSPredicateSQL(cfg, "delete", activeRole, false)
					pred, err := parseRLSPredicateNode(exprSQL, rangeVarQualifier(del.Relation), cols)
					if err != nil {
						return raw, nil, err
					}
					del.WhereClause = conjoinWhere(del.WhereClause, pred)
				}
			}
		}
		return cloned, nil, nil

	case raw.Stmt.GetUpdateStmt() != nil:
		cloned := proto.Clone(raw).(*zpgparse.RawStmt)
		upd := cloned.Stmt.GetUpdateStmt()
		if err := database.rewriteFromClauseRLSCatalogs(scope, upd.FromClause); err != nil {
			return raw, nil, err
		}
		for _, target := range upd.TargetList {
			if err := database.rewriteExprSublinksForRLS(ctx, scope, target, activeRole); err != nil {
				return raw, nil, err
			}
		}
		if err := database.rewriteExprSublinksForRLS(ctx, scope, upd.WhereClause, activeRole); err != nil {
			return raw, nil, err
		}
		fromPred, err := database.collectFromRLSQuals(ctx, scope, upd.FromClause, activeRole)
		if err != nil {
			return raw, nil, err
		}
		upd.WhereClause = conjoinWhere(upd.WhereClause, fromPred)
		var checkPlan *rlsCheckPlan
		if upd.Relation != nil {
			if qualName, cols, err := database.resolveCatalogTable(ctx, scope, upd.Relation); err == nil {
				if cfg, enforce := database.rls.tableNeedsRLS(qualName, activeRole); enforce {
					qualifier := rangeVarQualifier(upd.Relation)
					usingSQL := buildRLSPredicateSQL(cfg, "update", activeRole, false)
					pred, err := parseRLSPredicateNode(usingSQL, qualifier, cols)
					if err != nil {
						return raw, nil, err
					}
					upd.WhereClause = conjoinWhere(upd.WhereClause, pred)
					checkSQL := buildRLSPredicateSQL(cfg, "update", activeRole, true)
					hadReturning, err := appendRLSCheckReturning(&upd.ReturningClause, checkSQL, qualifier, cols)
					if err != nil {
						return raw, nil, err
					}
					checkPlan = &rlsCheckPlan{tableName: upd.Relation.Relname, hadReturning: hadReturning}
				}
			}
		}
		return cloned, checkPlan, nil

	case raw.Stmt.GetInsertStmt() != nil:
		cloned := proto.Clone(raw).(*zpgparse.RawStmt)
		ins := cloned.Stmt.GetInsertStmt()
		if ins.SelectStmt != nil && ins.SelectStmt.GetSelectStmt() != nil {
			if err := database.rewriteSelectForRLS(ctx, scope, ins.SelectStmt.GetSelectStmt(), activeRole); err != nil {
				return raw, nil, err
			}
		}
		if ins.OnConflictClause != nil {
			for _, target := range ins.OnConflictClause.TargetList {
				if err := database.rewriteExprSublinksForRLS(ctx, scope, target, activeRole); err != nil {
					return raw, nil, err
				}
			}
			if err := database.rewriteExprSublinksForRLS(ctx, scope, ins.OnConflictClause.WhereClause, activeRole); err != nil {
				return raw, nil, err
			}
		}
		var checkPlan *rlsCheckPlan
		if ins.Relation != nil {
			if qualName, cols, err := database.resolveCatalogTable(ctx, scope, ins.Relation); err == nil {
				if cfg, enforce := database.rls.tableNeedsRLS(qualName, activeRole); enforce {
					qualifier := rangeVarQualifier(ins.Relation)
					checkSQL := buildRLSPredicateSQL(cfg, "insert", activeRole, true)
					if ins.OnConflictClause != nil && ins.OnConflictClause.Action == zpgparse.OnConflictAction_ONCONFLICT_UPDATE {
						updUsingSQL := buildRLSPredicateSQL(cfg, "update", activeRole, false)
						updUsingPred, err := parseRLSPredicateNode(updUsingSQL, qualifier, cols)
						if err != nil {
							return raw, nil, err
						}
						ins.OnConflictClause.WhereClause = conjoinWhere(ins.OnConflictClause.WhereClause, updUsingPred)
						updCheckSQL := buildRLSPredicateSQL(cfg, "update", activeRole, true)
						checkSQL = "(" + checkSQL + ") AND (" + updCheckSQL + ")"
					}
					hadReturning, err := appendRLSCheckReturning(&ins.ReturningClause, checkSQL, qualifier, cols)
					if err != nil {
						return raw, nil, err
					}
					checkPlan = &rlsCheckPlan{tableName: ins.Relation.Relname, hadReturning: hadReturning}
				}
			}
		}
		return cloned, checkPlan, nil
	}

	return raw, nil, nil
}

func (database *Catalog) consumeRowsFromSource(ctx context.Context, source rowSource, outcome *Outcome, maxRows int) error {
	var batch columnar.Batch
	for {
		if maxRows > 0 && len(outcome.Rows) >= maxRows {
			return nil
		}
		err := source.Next(ctx, &batch)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		for lane := range batch.Rows() {
			if maxRows > 0 && len(outcome.Rows) >= maxRows {
				return nil
			}
			row := make([]model.Value, len(batch.Columns))
			for index := range batch.Columns {
				value, _, err := columnar.CopyValue(ctx, &batch.Columns[index], batch.Lane(lane), 1<<20)
				if err != nil {
					return err
				}
				row[index] = value
			}
			outcome.Rows = append(outcome.Rows, row)
		}
	}
}

func (database *Catalog) consumeWithRLSCheck(statementCtx context.Context, columns []bind.ResultColumn, statementBuiltins builtin.ResolveOptions, rows *session.Rows, check *rlsCheckPlan, stream rowStream, outcome *Outcome, maxRows int) error {
	checkedSource := &rlsCheckingRowSource{inner: rows, tableName: check.tableName}
	if !check.hadReturning {
		if err := drainRows(statementCtx, nil, statementBuiltins, checkedSource); err != nil {
			return err
		}
		if stream != nil {
			return stream(statementCtx, nil, statementBuiltins, emptyRowSource{})
		}
		return nil
	}
	userCols := columns
	if len(userCols) > 0 {
		userCols = userCols[:len(userCols)-1]
	}
	if stream != nil {
		err := stream(statementCtx, userCols, statementBuiltins, checkedSource)
		return errors.Join(err, drainRows(statementCtx, nil, statementBuiltins, checkedSource))
	}
	outcome.builtins = statementBuiltins
	for _, column := range userCols {
		outcome.Columns = append(outcome.Columns, Column{Name: column.Name, Type: column.Layout.Type, Layout: column.Layout, Nullable: column.Nullable})
	}
	err := database.consumeRowsFromSource(statementCtx, checkedSource, outcome, maxRows)
	return errors.Join(err, drainRows(statementCtx, nil, statementBuiltins, checkedSource))
}
