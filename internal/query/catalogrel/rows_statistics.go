package catalogrel

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/controlplane/statistics"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
)

func emitStatistics(ctx context.Context, snapshot Snapshot, view ReadView, relation Relation, options SourceOptions, emit rowEmitter) error {
	if relation.ID == IDPgStatisticExt {
		return emitExtendedStatisticDefinitions(ctx, snapshot, relation, options, emit)
	}
	if relation.ID == IDPgStatisticExtData {
		return emitExtendedStatisticData(ctx, snapshot, view, relation, options, emit)
	}
	if options.Statistics == nil {
		return &model.Error{Code: "55000", Message: "statistics catalog is not configured"}
	}
	reader, err := options.Statistics.OpenCatalogStatistics(ctx, view)
	if err != nil {
		return err
	}
	if reader == nil {
		return &model.Error{Code: "55000", Message: "statistics catalog returned no snapshot"}
	}
	if reader.Timestamp() != view.Timestamp() {
		return &model.Error{Code: "55000", Message: "statistics snapshot timestamp mismatch"}
	}
	activeRole, roleOK := resolveCatalogRole(options)
	if !roleOK {
		return nil
	}
	var cachedRoles map[string]model.RoleMetadata
	rolesLoaded := false
	if relation.ID == IDPgStatistic {
		superuser, err := isCatalogSuperuser(ctx, snapshot, options, activeRole, &cachedRoles, &rolesLoaded)
		if err != nil {
			return err
		}
		if !superuser {
			return nil
		}
	}
	var cachedTypes map[model.TypeID]objectDescriptor
	typesLoaded := false
	return scanObjects(ctx, snapshot, options, []model.ObjectKind{model.ObjectTable}, func(object objectDescriptor) error {
		if relation.ID == IDPgStats {
			visible, err := statsVisibleForRole(ctx, snapshot, options, object.spec.Table, activeRole, &cachedRoles, &rolesLoaded)
			if err != nil {
				return err
			}
			if !visible {
				return nil
			}
		}
		ref := storage.ObjectRef{ObjectID: object.spec.ID, Generation: object.spec.Physical.Generation, DescriptorVersion: object.spec.Version, EncodingVersion: object.spec.Physical.EncodingVersion}
		table, ok, err := reader.Lookup(ctx, ref)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		for _, column := range table.Columns {
			if columnName(descriptorColumns(object.spec), column.ID) == "" {
				return &model.Error{Code: "XX000", Message: "statistics column is unavailable"}
			}
			if relation.ID == IDPgStats {
				if err := emitStatsViewRow(ctx, snapshot, options, relation, emit, object, column, &cachedTypes, &typesLoaded); err != nil {
					return err
				}
				continue
			}
			if err := emitStatisticRow(ctx, snapshot, options, relation, emit, object, column, &cachedTypes, &typesLoaded); err != nil {
				return err
			}
		}
		return nil
	})
}

// resolveCatalogRole extracts the session's active role from options.Settings.
// When options.Settings is nil (standalone catalog unit tests), it falls back to
// the embedded superuser role (""). When options.Settings is non-nil but does
// not implement RoleProvider, ok is false so callers fail closed.
func resolveCatalogRole(options SourceOptions) (string, bool) {
	if options.Settings == nil {
		return "", true
	}
	provider, ok := options.Settings.(RoleProvider)
	if !ok {
		return "", false
	}
	return provider.CurrentRole(), true
}

func sequencePrivilegeAllowed(ctx context.Context, snapshot Snapshot, options SourceOptions, sequence *model.SequenceMetadata, anyOf model.PrivilegeMask, cachedRoles *map[string]model.RoleMetadata, rolesLoaded *bool) (bool, error) {
	if sequence == nil {
		return false, nil
	}
	activeRole, roleOK := resolveCatalogRole(options)
	if !roleOK {
		return false, nil
	}
	role := strings.ToLower(strings.TrimSpace(activeRole))
	if role == "" || role == "none" {
		return true, nil
	}
	if !*rolesLoaded {
		roles, err := loadCatalogRoles(ctx, snapshot, options)
		if err != nil {
			return false, err
		}
		*cachedRoles = roles
		*rolesLoaded = true
	}
	roles := *cachedRoles
	meta, ok := roles[role]
	if !ok {
		return isDefaultSuperuserRole(role, options.Database.RoleName), nil
	}
	if meta.Superuser {
		return true, nil
	}
	if sequence.OwnerName != "" {
		owner := strings.ToLower(strings.TrimSpace(sequence.OwnerName))
		if role == owner || roleIsMemberOf(roles, role, owner) {
			return true, nil
		}
	}
	for _, grant := range sequence.ACL {
		if (grant.Privileges & anyOf) == 0 {
			continue
		}
		grantee := strings.ToLower(strings.TrimSpace(grant.Grantee))
		if grantee == "public" || role == grantee || roleIsMemberOf(roles, role, grantee) {
			return true, nil
		}
	}
	return false, nil
}

func isCatalogSuperuser(ctx context.Context, snapshot Snapshot, options SourceOptions, activeRole string, cachedRoles *map[string]model.RoleMetadata, rolesLoaded *bool) (bool, error) {
	role := strings.ToLower(strings.TrimSpace(activeRole))
	if role == "" || role == "none" {
		return true, nil
	}
	if !*rolesLoaded {
		roles, err := loadCatalogRoles(ctx, snapshot, options)
		if err != nil {
			return false, err
		}
		*cachedRoles = roles
		*rolesLoaded = true
	}
	if meta, ok := (*cachedRoles)[role]; ok {
		return meta.Superuser, nil
	}
	return isDefaultSuperuserRole(role, options.Database.RoleName), nil
}

func hasTableSelectPrivilege(roles map[string]model.RoleMetadata, role string, table *model.TableMetadata) bool {
	if table == nil {
		return false
	}
	if table.OwnerName != "" {
		owner := strings.ToLower(strings.TrimSpace(table.OwnerName))
		if role == owner || roleIsMemberOf(roles, role, owner) {
			return true
		}
	}
	for _, grant := range table.ACL {
		if (grant.Privileges & model.PrivilegeSelect) == 0 {
			continue
		}
		grantee := strings.ToLower(strings.TrimSpace(grant.Grantee))
		if grantee == "public" || role == grantee || roleIsMemberOf(roles, role, grantee) {
			return true
		}
	}
	return false
}

func statsVisibleForRole(ctx context.Context, snapshot Snapshot, options SourceOptions, table *model.TableMetadata, activeRole string, cachedRoles *map[string]model.RoleMetadata, rolesLoaded *bool) (bool, error) {
	if table == nil {
		return false, nil
	}
	role := strings.ToLower(strings.TrimSpace(activeRole))
	if role == "" || role == "none" {
		return true, nil
	}
	if !*rolesLoaded {
		roles, err := loadCatalogRoles(ctx, snapshot, options)
		if err != nil {
			return false, err
		}
		*cachedRoles = roles
		*rolesLoaded = true
	}
	roles := *cachedRoles
	meta, ok := roles[role]
	if !ok {
		return isDefaultSuperuserRole(role, options.Database.RoleName), nil
	}
	if meta.Superuser {
		return true, nil
	}
	if !hasTableSelectPrivilege(roles, role, table) {
		return false, nil
	}
	if !table.RowSecurity || meta.BypassRLS {
		return true, nil
	}
	if !table.ForceRowSecurity && table.OwnerName != "" {
		owner := strings.ToLower(strings.TrimSpace(table.OwnerName))
		if role == owner || roleIsMemberOf(roles, role, owner) {
			return true, nil
		}
	}
	return false, nil
}

func isDefaultSuperuserRole(role, defaultRoleName string) bool {
	if role == "" || role == "none" || role == "embedded" || role == "supersql" || role == "postgres" {
		return true
	}
	return defaultRoleName != "" && strings.EqualFold(role, defaultRoleName)
}

func loadCatalogRoles(ctx context.Context, snapshot Snapshot, options SourceOptions) (map[string]model.RoleMetadata, error) {
	roles := make(map[string]model.RoleMetadata)
	if snapshot == nil {
		return roles, nil
	}
	count := uint64(0)
	err := snapshot.ScanNamespace(ctx, 0, model.ObjectRole, func(published catalog.PublishedDescriptor) error {
		count++
		if options.MaxDescriptors > 0 && count > options.MaxDescriptors {
			return &model.Error{Code: "54000", Message: "catalog descriptor budget exceeded"}
		}
		descriptor := published.Descriptor
		if descriptor == nil || descriptor.State() != model.StatePublic {
			return nil
		}
		meta, ok := descriptor.Role()
		if !ok {
			return nil
		}
		roles[strings.ToLower(descriptor.Name().Name)] = meta
		return nil
	})
	if err != nil {
		return nil, err
	}
	return roles, nil
}

func roleMemberships(meta model.RoleMetadata) []model.RoleMembership {
	if len(meta.Memberships) != 0 {
		return meta.Memberships
	}
	if len(meta.MemberOf) == 0 {
		return nil
	}
	out := make([]model.RoleMembership, len(meta.MemberOf))
	for i, parent := range meta.MemberOf {
		out[i] = model.RoleMembership{
			Role:          strings.ToLower(strings.TrimSpace(parent)),
			InheritOption: !meta.NoInherit,
			SetOption:     true,
		}
	}
	return out
}

func roleIsMemberOf(roles map[string]model.RoleMetadata, role, target string) bool {
	r := strings.ToLower(strings.TrimSpace(role))
	t := strings.ToLower(strings.TrimSpace(target))
	if r == "" || t == "" {
		return r == t
	}
	if r == t {
		return true
	}
	visited := map[string]struct{}{r: {}}
	queue := []string{r}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		meta, ok := roles[current]
		if !ok {
			continue
		}
		for _, membership := range roleMemberships(meta) {
			if !membership.InheritOption {
				continue
			}
			normalized := strings.ToLower(strings.TrimSpace(membership.Role))
			if normalized == t {
				return true
			}
			if _, seen := visited[normalized]; !seen {
				visited[normalized] = struct{}{}
				queue = append(queue, normalized)
			}
		}
	}
	return false
}
func emitExtendedStatisticDefinitions(ctx context.Context, snapshot Snapshot, relation Relation, options SourceOptions, emit rowEmitter) error {
	return scanObjects(ctx, snapshot, options, []model.ObjectKind{model.ObjectTable}, func(object objectDescriptor) error {
		for _, statistic := range object.spec.Table.ExtendedStatistics {
			namespace, err := snapshot.Descriptor(ctx, statistic.Namespace)
			if err != nil {
				return err
			}
			if namespace.Descriptor == nil || namespace.Descriptor.State() != model.StatePublic || namespace.Descriptor.Kind() != model.ObjectSchema || namespace.Descriptor.OID() == 0 {
				return &model.Error{Code: "XX000", Message: "extended statistic namespace descriptor is unavailable"}
			}
			keys := make([]int64, len(statistic.Keys))
			for i, key := range statistic.Keys {
				keys[i] = int64(key)
			}
			kinds := make([]string, len(statistic.Kinds))
			for i, kind := range statistic.Kinds {
				kinds[i] = string([]byte{kind})
			}
			fields := []fieldValue{
				fv("oid", oidValue(statistic.OID)), fv("stxrelid", oidValue(object.spec.OID)), fv("stxname", stringValue(statistic.Name)),
				fv("stxnamespace", oidValue(namespace.Descriptor.OID())), fv("stxowner", oidValue(statistic.Owner)), fv("stxkeys", intArray(keys)), fv("stxkind", stringArray(kinds)),
			}
			if statistic.TargetSet {
				fields = append(fields, fv("stxstattarget", intValue(int64(statistic.Target))))
			}
			if len(statistic.Expressions) != 0 {
				expressions := make([]string, len(statistic.Expressions))
				for i, expression := range statistic.Expressions {
					expressions[i] = expression.SQL
				}
				fields = append(fields, fv("stxexprs", stringValue("("+strings.Join(expressions, ", ")+")")))
			}
			if err := emitCatalogRow(relation, emit, fields...); err != nil {
				return err
			}
		}
		return nil
	})
}

func emitExtendedStatisticData(ctx context.Context, snapshot Snapshot, view ReadView, relation Relation, options SourceOptions, emit rowEmitter) error {
	if options.Statistics == nil {
		return &model.Error{Code: "55000", Message: "statistics catalog is not configured"}
	}
	reader, err := options.Statistics.OpenCatalogStatistics(ctx, view)
	if err != nil {
		return err
	}
	if reader == nil || reader.Timestamp() != view.Timestamp() {
		return &model.Error{Code: "55000", Message: "statistics snapshot timestamp mismatch"}
	}
	activeRole, roleOK := resolveCatalogRole(options)
	if !roleOK {
		return nil
	}
	var cachedRoles map[string]model.RoleMetadata
	rolesLoaded := false
	superuser, err := isCatalogSuperuser(ctx, snapshot, options, activeRole, &cachedRoles, &rolesLoaded)
	if err != nil {
		return err
	}
	if !superuser {
		return nil
	}
	return scanObjects(ctx, snapshot, options, []model.ObjectKind{model.ObjectTable}, func(object objectDescriptor) error {
		ref := storage.ObjectRef{ObjectID: object.spec.ID, Generation: object.spec.Physical.Generation, DescriptorVersion: object.spec.Version, EncodingVersion: object.spec.Physical.EncodingVersion}
		table, ok, err := reader.Lookup(ctx, ref)
		if err != nil || !ok {
			return err
		}
		definitions := make(map[model.OID]struct{}, len(object.spec.Table.ExtendedStatistics))
		for _, statistic := range object.spec.Table.ExtendedStatistics {
			definitions[statistic.OID] = struct{}{}
		}
		for _, statistic := range table.Extended {
			if _, ok := definitions[statistic.OID]; !ok {
				return &model.Error{Code: "55000", Message: "extended statistics data has no descriptor definition"}
			}
			fields := []fieldValue{fv("stxoid", oidValue(statistic.OID)), fv("stxdinherit", boolValue(statistic.Inherit))}
			if len(statistic.NDistinct) != 0 {
				fields = append(fields, fv("stxdndistinct", model.BytesVal(statistic.NDistinct)))
			}
			if len(statistic.Dependencies) != 0 {
				fields = append(fields, fv("stxddependencies", model.BytesVal(statistic.Dependencies)))
			}
			if len(statistic.MCV) != 0 {
				fields = append(fields, fv("stxdmcv", model.BytesVal(statistic.MCV)))
			}
			if statistic.Expressions.Type != model.TypeAny {
				fields = append(fields, fv("stxdexpr", statistic.Expressions))
			}
			if err := emitCatalogRow(relation, emit, fields...); err != nil {
				return err
			}
		}
		return nil
	})
}

func emitStatisticRow(ctx context.Context, snapshot Snapshot, options SourceOptions, relation Relation, emit rowEmitter, object objectDescriptor, column statistics.Column, cachedTypes *map[model.TypeID]objectDescriptor, typesLoaded *bool) error {
	fields := []fieldValue{
		fv("starelid", oidValue(object.spec.OID)), fv("staattnum", intValue(int64(column.ID))), fv("stainherit", boolValue(false)),
		fv("stanullfrac", floatValue(column.NullFraction)), fv("stawidth", intValue(int64(column.AverageBytes))), fv("stadistinct", floatValue(column.Distinct)),
	}
	kinds := [5]int16{}
	operators := [5]model.OperatorID{}
	collations := [5]model.CollationID{}
	numbers := [5][]float64{}
	values := [5][]model.Value{}
	next := 0
	if equality := comparisonOperator("=", column.Layout.Type.ID); len(column.MostCommon) != 0 && equality != 0 {
		kinds[next] = 1
		operators[next] = equality
		collations[next] = column.Layout.Type.Collation
		for _, frequency := range column.MostCommon {
			values[next] = append(values[next], frequency.Value)
			numbers[next] = append(numbers[next], frequency.Fraction)
		}
		next++
	}
	if less := comparisonOperator("<", column.Layout.Type.ID); len(column.Histogram) != 0 && less != 0 && next < len(kinds) {
		kinds[next] = 2
		operators[next] = less
		collations[next] = column.Layout.Type.Collation
		values[next] = column.Histogram
		next++
	}
	if less := comparisonOperator("<", column.Layout.Type.ID); column.CorrelationKnown && less != 0 && next < len(kinds) {
		kinds[next] = 3
		operators[next] = less
		collations[next] = column.Layout.Type.Collation
		numbers[next] = []float64{column.Correlation}
	}
	for i := range 5 {
		n := i + 1
		fields = append(fields,
			fv(fmt.Sprintf("stakind%d", n), intValue(int64(kinds[i]))), fv(fmt.Sprintf("staop%d", n), intValue(int64(operators[i]))), fv(fmt.Sprintf("stacoll%d", n), intValue(int64(collations[i]))))
		if len(numbers[i]) != 0 {
			fields = append(fields, fv(fmt.Sprintf("stanumbers%d", n), floatArray(numbers[i])))
		}
		if len(values[i]) != 0 {
			formatted, err := statisticValues(ctx, snapshot, options, column.Layout, values[i], cachedTypes, typesLoaded)
			if err != nil {
				return err
			}
			fields = append(fields, fv(fmt.Sprintf("stavalues%d", n), formatted))
		}
	}
	return emitCatalogRow(relation, emit, fields...)
}

func emitStatsViewRow(ctx context.Context, snapshot Snapshot, options SourceOptions, relation Relation, emit rowEmitter, object objectDescriptor, column statistics.Column, cachedTypes *map[model.TypeID]objectDescriptor, typesLoaded *bool) error {
	name := columnName(descriptorColumns(object.spec), column.ID)
	if name == "" {
		return &model.Error{Code: "XX000", Message: "statistics column is unavailable"}
	}
	fields := []fieldValue{
		fv("schemaname", stringValue(object.schema.name)), fv("tablename", stringValue(object.spec.Name.Name)), fv("attname", stringValue(name)),
		fv("inherited", boolValue(false)), fv("null_frac", floatValue(column.NullFraction)), fv("avg_width", intValue(int64(column.AverageBytes))), fv("n_distinct", floatValue(column.Distinct)),
	}
	if len(column.MostCommon) != 0 && comparisonOperator("=", column.Layout.Type.ID) != 0 {
		values := make([]model.Value, len(column.MostCommon))
		frequencies := make([]float64, len(column.MostCommon))
		for i, frequency := range column.MostCommon {
			values[i] = frequency.Value
			frequencies[i] = frequency.Fraction
		}
		formatted, err := statisticValues(ctx, snapshot, options, column.Layout, values, cachedTypes, typesLoaded)
		if err != nil {
			return err
		}
		fields = append(fields, fv("most_common_vals", formatted), fv("most_common_freqs", floatArray(frequencies)))
	}
	if len(column.Histogram) != 0 && comparisonOperator("<", column.Layout.Type.ID) != 0 {
		formatted, err := statisticValues(ctx, snapshot, options, column.Layout, column.Histogram, cachedTypes, typesLoaded)
		if err != nil {
			return err
		}
		fields = append(fields, fv("histogram_bounds", formatted))
	}
	if column.CorrelationKnown && comparisonOperator("<", column.Layout.Type.ID) != 0 {
		fields = append(fields, fv("correlation", floatValue(column.Correlation)))
	}
	return emitCatalogRow(relation, emit, fields...)
}

func comparisonOperator(name string, typeID model.TypeID) model.OperatorID {
	for operator := range builtin.OperatorsNamed(name) {
		if operator.Left == typeID && operator.Right == typeID {
			return operator.ID
		}
	}
	return 0
}

func floatArray(values []float64) model.Value {
	items := make([]model.Value, len(values))
	for i, value := range values {
		items[i] = floatValue(value)
	}
	return model.Value{Type: model.TypeArray, ArrayVal: items, Dimensions: []model.ArrayDimension{{Length: int32(len(items)), LowerBound: 1}}}
}

func statisticValues(ctx context.Context, snapshot Snapshot, options SourceOptions, layout model.TypeLayout, values []model.Value, cachedTypes *map[model.TypeID]objectDescriptor, typesLoaded *bool) (model.Value, error) {
	if snapshot != nil && cachedTypes != nil && typesLoaded != nil && !*typesLoaded && needsStatisticCatalogTypes(layout, options.Registry, 0) {
		types, err := informationTypeIndex(ctx, snapshot, options)
		if err != nil {
			return model.Value{}, err
		}
		*cachedTypes = types
		*typesLoaded = true
	}
	var types map[model.TypeID]objectDescriptor
	if cachedTypes != nil {
		types = *cachedTypes
	}
	resolvedLayout := unwrapStatisticLayout(layout, options.Registry, types, 0)
	codec, hasCodec := resolveStatisticOutputCodec(ctx, resolvedLayout, options)
	maxOut := options.MaxBytes
	if maxOut == 0 {
		maxOut = 1 << 20
	}
	if maxOut > uint64(math.MaxInt64) {
		maxOut = uint64(math.MaxInt64)
	}
	budget := builtin.CallBudget{OutputBytes: int64(maxOut), MemoryBytes: maxOut}
	items := make([]model.Value, len(values))
	for i, value := range values {
		if err := ctx.Err(); err != nil {
			return model.Value{}, err
		}
		if value.IsNull {
			items[i] = stringValue("")
			continue
		}
		if hasCodec {
			formatted, callErr := codec.Call(ctx, []model.Value{value}, budget)
			if callErr == nil && !formatted.IsNull && formatted.Type == model.TypeString {
				items[i] = stringValue(formatted.StrVal)
				continue
			}
			if ctx.Err() != nil {
				return model.Value{}, ctx.Err()
			}
		}
		items[i] = stringValue(statisticValueTextFallback(value, resolvedLayout, types, 0))
	}
	return model.Value{Type: model.TypeArray, ArrayVal: items, Dimensions: []model.ArrayDimension{{Length: int32(len(items)), LowerBound: 1}}}, nil
}

func needsStatisticCatalogTypes(layout model.TypeLayout, registry *Registry, depth int) bool {
	if depth > maxDomainCatalogDepth {
		return false
	}
	if layout.Type.ID != 0 {
		if _, ok := builtin.LookupType(layout.Type.ID); !ok {
			if registry == nil {
				return true
			}
			if _, ok := registry.InformationDomainByType(layout.Type.ID); !ok {
				return true
			}
		}
	}
	for _, child := range layout.Children {
		if needsStatisticCatalogTypes(child, registry, depth+1) {
			return true
		}
	}
	return false
}

func unwrapStatisticLayout(layout model.TypeLayout, registry *Registry, types map[model.TypeID]objectDescriptor, depth int) model.TypeLayout {
	if depth > maxDomainCatalogDepth {
		return layout
	}
	current := layout
	for range maxDomainCatalogDepth {
		if registry != nil {
			if domain, ok := registry.InformationDomainByType(current.Type.ID); ok {
				current = domain.Definition.Base
				continue
			}
		}
		if declared, ok := types[current.Type.ID]; ok && declared.spec.Type != nil && declared.spec.Type.DeclaredKind() == model.TypeKindDomain {
			current = declared.spec.Type.BaseLayout
			continue
		}
		break
	}
	if len(current.Children) != 0 {
		children := make([]model.TypeLayout, len(current.Children))
		for i, child := range current.Children {
			children[i] = unwrapStatisticLayout(child, registry, types, depth+1)
		}
		current.Children = children
	}
	return current
}

func resolveStatisticOutputCodec(ctx context.Context, layout model.TypeLayout, options SourceOptions) (builtin.Callable, bool) {
	if layout.Type.ID == 0 {
		return builtin.Callable{}, false
	}
	var outputID model.FunctionID
	if io, ok := builtin.LookupTypeIO(layout); ok && io.Output != 0 {
		outputID = io.Output
	} else {
		switch layout.Type.Storage {
		case model.TypeComposite:
			outputID = 2291
		case model.TypeArray:
			if len(layout.Children) == 1 && layout.Children[0].Type.ID != 0 {
				outputID = 751
			}
		}
	}
	if outputID == 0 {
		return builtin.Callable{}, false
	}
	maxMeta := options.MaxDescriptorBytes
	if maxMeta == 0 {
		maxMeta = 1 << 20
	}
	cstring := model.TypeLayout{Type: model.Type{ID: 2275, Modifier: -1, Storage: model.TypeString}}
	callable, err := builtin.ResolveTyped(ctx, outputID, []model.TypeLayout{layout}, cstring, builtin.ResolveOptions{}, maxMeta)
	if err != nil {
		return builtin.Callable{}, false
	}
	return callable, true
}

func statisticValueText(value model.Value) string {
	return statisticValueTextFallback(value, model.TypeLayout{}, nil, 0)
}

const postgresEpochUnixSeconds int64 = 946684800

func statisticValueTextFallback(value model.Value, layout model.TypeLayout, types map[model.TypeID]objectDescriptor, depth int) string {
	if value.IsNull || depth > maxDomainCatalogDepth {
		return ""
	}
	switch value.Type {
	case model.TypeString:
		return value.StrVal
	case model.TypeInt64:
		if layout.Type.ID != 0 && types != nil {
			if declared, ok := types[layout.Type.ID]; ok && declared.spec.Type != nil && declared.spec.Type.DeclaredKind() == model.TypeKindEnum {
				target := model.OID(value.IntVal)
				for i, oid := range declared.spec.Type.ElementOIDs {
					if oid == target && i < len(declared.spec.Type.Elements) {
						return declared.spec.Type.Elements[i]
					}
				}
			}
		}
		return strconv.FormatInt(value.IntVal, 10)
	case model.TypeFloat64:
		switch {
		case math.IsNaN(value.FloatVal):
			return "NaN"
		case math.IsInf(value.FloatVal, 1):
			return "Infinity"
		case math.IsInf(value.FloatVal, -1):
			return "-Infinity"
		default:
			return strconv.FormatFloat(value.FloatVal, 'g', -1, 64)
		}
	case model.TypeBoolean:
		if value.IntVal != 0 {
			return "t"
		}
		return "f"
	case model.TypeBytes:
		return fmt.Sprintf("\\x%x", value.BytesVal)
	case model.TypeNumeric:
		return value.StrVal
	case model.TypeUUID:
		if value.StrVal != "" {
			return value.StrVal
		}
		if len(value.BytesVal) == 16 {
			b := value.BytesVal
			return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
		}
		return ""
	case model.TypeJSONB:
		return value.StrVal
	case model.TypeTimestamp:
		return formatStatisticTimestamp(value.IntVal, layout.Type.ID)
	case model.TypeInterval:
		return formatStatisticInterval(value.IntervalVal)
	case model.TypeArray:
		return formatStatisticArray(value, layout, types, depth)
	case model.TypeComposite:
		return formatStatisticComposite(value, layout, types, depth)
	case model.TypeVectorF32:
		var b strings.Builder
		b.WriteByte('[')
		for i, v := range value.VectorVal {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.FormatFloat(float64(v), 'g', -1, 32))
		}
		b.WriteByte(']')
		return b.String()
	default:
		return ""
	}
}

func formatStatisticTimestamp(raw int64, typeID model.TypeID) string {
	switch typeID {
	case 1082:
		switch raw {
		case math.MinInt32:
			return "-infinity"
		case math.MaxInt32:
			return "infinity"
		}
		return time.Unix(postgresEpochUnixSeconds+raw*86400, 0).UTC().Format("2006-01-02")
	case 1083:
		totalSecs := raw / 1_000_000
		frac := raw % 1_000_000
		if frac < 0 {
			frac += 1_000_000
			totalSecs--
		}
		hours := totalSecs / 3600
		mins := (totalSecs % 3600) / 60
		secs := totalSecs % 60
		text := fmt.Sprintf("%02d:%02d:%02d", hours, mins, secs)
		if frac != 0 {
			text += "." + strings.TrimRight(fmt.Sprintf("%06d", frac), "0")
		}
		return text
	default:
		switch raw {
		case math.MinInt64:
			return "-infinity"
		case math.MaxInt64:
			return "infinity"
		}
		sec := raw / 1_000_000
		rem := raw % 1_000_000
		if rem < 0 {
			rem += 1_000_000
			sec--
		}
		text := time.Unix(postgresEpochUnixSeconds+sec, 0).UTC().Format("2006-01-02 15:04:05")
		if rem != 0 {
			text += "." + strings.TrimRight(fmt.Sprintf("%06d", rem), "0")
		}
		if typeID == 1184 {
			text += "+00"
		}
		return text
	}
}

func formatStatisticInterval(iv model.Interval) string {
	years := int64(iv.Months / 12)
	months := int64(iv.Months % 12)
	days := int64(iv.Days)
	micros := iv.Microseconds
	var b strings.Builder
	before := false
	writePart := func(val int64, unit string) {
		if val == 0 {
			return
		}
		if b.Len() != 0 {
			b.WriteByte(' ')
		}
		if before && val > 0 {
			b.WriteByte('+')
		}
		b.WriteString(strconv.FormatInt(val, 10))
		b.WriteByte(' ')
		b.WriteString(unit)
		if val != 1 {
			b.WriteByte('s')
		}
		before = val < 0
	}
	writePart(years, "year")
	writePart(months, "mon")
	writePart(days, "day")
	if b.Len() == 0 || micros != 0 {
		if b.Len() != 0 {
			b.WriteByte(' ')
		}
		var absMicros uint64
		if micros < 0 {
			b.WriteByte('-')
			absMicros = uint64(-(micros + 1)) + 1
		} else {
			if before {
				b.WriteByte('+')
			}
			absMicros = uint64(micros)
		}
		totalSecs := absMicros / 1_000_000
		frac := absMicros % 1_000_000
		hours := totalSecs / 3600
		mins := (totalSecs % 3600) / 60
		secs := totalSecs % 60
		if hours < 10 {
			b.WriteByte('0')
		}
		b.WriteString(strconv.FormatUint(hours, 10))
		b.WriteByte(':')
		if mins < 10 {
			b.WriteByte('0')
		}
		b.WriteString(strconv.FormatUint(mins, 10))
		b.WriteByte(':')
		if secs < 10 {
			b.WriteByte('0')
		}
		b.WriteString(strconv.FormatUint(secs, 10))
		if frac != 0 {
			b.WriteByte('.')
			b.WriteString(strings.TrimRight(fmt.Sprintf("%06d", frac), "0"))
		}
	}
	return b.String()
}

func formatStatisticArray(value model.Value, layout model.TypeLayout, types map[model.TypeID]objectDescriptor, depth int) string {
	if len(value.ArrayVal) == 0 {
		return "{}"
	}
	var elemLayout model.TypeLayout
	if len(layout.Children) == 1 {
		elemLayout = layout.Children[0]
	}
	dims := value.Dimensions
	validDims := len(dims) > 0 && len(dims) <= 6
	if validDims {
		product := int64(1)
		for _, dim := range dims {
			if dim.Length <= 0 {
				validDims = false
				break
			}
			product *= int64(dim.Length)
			if product > int64(len(value.ArrayVal)) {
				validDims = false
				break
			}
		}
		if product != int64(len(value.ArrayVal)) {
			validDims = false
		}
	}
	if !validDims {
		dims = []model.ArrayDimension{{Length: int32(len(value.ArrayVal)), LowerBound: 1}}
	}
	var b strings.Builder
	var positions [6]int32
	nest := 0
	for _, elem := range value.ArrayVal {
		for ; nest < len(dims); nest++ {
			b.WriteByte('{')
		}
		if elem.IsNull {
			b.WriteString("NULL")
		} else {
			writeStatisticArrayElement(&b, statisticValueTextFallback(elem, elemLayout, types, depth+1))
		}
		for nest = len(dims) - 1; nest >= 0; nest-- {
			positions[nest]++
			if positions[nest] < dims[nest].Length {
				b.WriteByte(',')
				break
			}
			positions[nest] = 0
			b.WriteByte('}')
		}
		nest++
	}
	return b.String()
}

func writeStatisticArrayElement(b *strings.Builder, text string) {
	quote := text == "" || strings.EqualFold(text, "NULL")
	if !quote {
		for i := range len(text) {
			switch text[i] {
			case ',', '{', '}', '"', '\\', ' ', '\t', '\n', '\r', '\v', '\f':
				quote = true
			}
			if quote {
				break
			}
		}
	}
	if !quote {
		b.WriteString(text)
		return
	}
	b.WriteByte('"')
	for i := range len(text) {
		switch text[i] {
		case '"', '\\':
			b.WriteByte('\\')
		}
		b.WriteByte(text[i])
	}
	b.WriteByte('"')
}

func formatStatisticComposite(value model.Value, layout model.TypeLayout, types map[model.TypeID]objectDescriptor, depth int) string {
	var b strings.Builder
	b.WriteByte('(')
	for i, field := range value.ArrayVal {
		if i > 0 {
			b.WriteByte(',')
		}
		if field.IsNull {
			continue
		}
		var childLayout model.TypeLayout
		if i < len(layout.Children) {
			childLayout = layout.Children[i]
		}
		writeStatisticCompositeField(&b, statisticValueTextFallback(field, childLayout, types, depth+1))
	}
	b.WriteByte(')')
	return b.String()
}

func writeStatisticCompositeField(b *strings.Builder, text string) {
	quote := text == ""
	if !quote {
		for i := range len(text) {
			switch text[i] {
			case ',', '(', ')', '"', '\\', ' ', '\t', '\n', '\r', '\v', '\f':
				quote = true
			}
			if quote {
				break
			}
		}
	}
	if !quote {
		b.WriteString(text)
		return
	}
	b.WriteByte('"')
	for i := range len(text) {
		switch text[i] {
		case '"':
			b.WriteByte('"')
		case '\\':
			b.WriteByte('\\')
		}
		b.WriteByte(text[i])
	}
	b.WriteByte('"')
}

func emitDependencies(ctx context.Context, snapshot Snapshot, relation Relation, options SourceOptions, emit rowEmitter) error {
	kinds := []model.ObjectKind{model.ObjectTable, model.ObjectIndex, model.ObjectSequence, model.ObjectView, model.ObjectMaterializedView, model.ObjectRoutine, model.ObjectCast, model.ObjectOperator, model.ObjectType, model.ObjectCompositeRelation, model.ObjectTextSearchDictionary, model.ObjectTextSearchConfiguration, model.ObjectTextSearchTemplate, model.ObjectCollation}
	return scanObjects(ctx, snapshot, options, kinds, func(object objectDescriptor) error {
		for _, dependency := range object.spec.Dependencies {
			target, err := snapshot.Descriptor(ctx, dependency.Object)
			if err != nil {
				return err
			}
			if target.Descriptor == nil || target.Descriptor.State() != model.StatePublic || target.Descriptor.OID() == 0 || object.spec.OID == 0 {
				return &model.Error{Code: "XX000", Message: "catalog dependency target is unavailable"}
			}
			if target.Descriptor.Kind() == model.ObjectSchema && target.Descriptor.OID() == 11 {
				continue
			}
			if err := emitDependencyRow(relation, emit, kindCatalogOID(object.spec.Name.Kind), object.spec.OID, 0, kindCatalogOID(target.Descriptor.Kind()), target.Descriptor.OID(), int32(dependency.Column), descriptorDependencyType(object.spec, dependency)); err != nil {
				return err
			}
		}
		if object.spec.Table == nil {
			return nil
		}
		for _, statistic := range object.spec.Table.ExtendedStatistics {
			if statistic.OID == 0 {
				return &model.Error{Code: "XX000", Message: "extended statistic has no SQL catalog identity"}
			}
			namespace, err := snapshot.Descriptor(ctx, statistic.Namespace)
			if err != nil {
				return err
			}
			if namespace.Descriptor == nil || namespace.Descriptor.State() != model.StatePublic || namespace.Descriptor.Kind() != model.ObjectSchema || namespace.Descriptor.OID() == 0 {
				return &model.Error{Code: "XX000", Message: "extended statistic namespace descriptor is unavailable"}
			}
			if err := emitDependencyRow(relation, emit, 3381, statistic.OID, 0, 2615, namespace.Descriptor.OID(), 0, 'n'); err != nil {
				return err
			}
			if len(statistic.Keys) == 0 {
				if err := emitDependencyRow(relation, emit, 3381, statistic.OID, 0, 1259, object.spec.OID, 0, 'a'); err != nil {
					return err
				}
			} else {
				for _, column := range statistic.Keys {
					if err := emitDependencyRow(relation, emit, 3381, statistic.OID, 0, 1259, object.spec.OID, int32(column), 'a'); err != nil {
						return err
					}
				}
			}
			for _, expression := range statistic.Expressions {
				for _, dependency := range expression.Dependencies {
					target, err := snapshot.Descriptor(ctx, dependency.Object)
					if err != nil {
						return err
					}
					if target.Descriptor == nil || target.Descriptor.State() != model.StatePublic || target.Descriptor.OID() == 0 {
						return &model.Error{Code: "XX000", Message: "extended statistic expression dependency is unavailable"}
					}
					dependencyType := byte('n')
					if dependency.Object == object.spec.ID {
						dependencyType = 'a'
					}
					if err := emitDependencyRow(relation, emit, 3381, statistic.OID, 0, kindCatalogOID(target.Descriptor.Kind()), target.Descriptor.OID(), int32(dependency.Column), dependencyType); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
}

func emitDependencyRow(relation Relation, emit rowEmitter, class, object model.OID, subobject int32, referenceClass, referenceObject model.OID, referenceSubobject int32, dependencyType byte) error {
	return emitCatalogRow(relation, emit,
		fv("classid", oidValue(class)), fv("objid", oidValue(object)), fv("objsubid", intValue(int64(subobject))),
		fv("refclassid", oidValue(referenceClass)), fv("refobjid", oidValue(referenceObject)), fv("refobjsubid", intValue(int64(referenceSubobject))), fv("deptype", charValue(dependencyType)))
}

func descriptorDependencyType(spec model.DescriptorSpec, dependency model.Dependency) byte {
	switch {
	case spec.Index != nil && dependency.Object == spec.Index.Table:
		return 'a'
	case spec.Sequence != nil && spec.Sequence.OwnerTable != 0 && dependency.Object == spec.Sequence.OwnerTable:
		return 'a'
	case spec.Type != nil && spec.Type.DeclaredKind() == model.TypeKindComposite && dependency.Object == spec.Type.Relation:
		return 'i'
	case spec.Type != nil && spec.Type.DeclaredKind() == model.TypeKindArray && dependency.Object == spec.Type.Base:
		return 'i'
	default:
		return 'n'
	}
}

func emitDescriptions(ctx context.Context, snapshot Snapshot, relation Relation, options SourceOptions, emit rowEmitter) error {
	for _, description := range []struct {
		class, object model.OID
		text          string
	}{
		{3601, 3722, "default word parser"},
		{3764, 3727, "simple dictionary: just lower case and check for stopword"},
		{3764, 3730, "synonym dictionary: replace word by its synonym"},
		{3764, 3733, "ispell dictionary"},
		{3764, 3742, "thesaurus dictionary: phrase by phrase substitution"},
		{3600, 3765, "simple dictionary: just lower case and check for stopword"},
		{3602, 3748, "simple configuration"},
	} {
		if err := emitDescriptionRow(relation, emit, description.class, description.object, 0, description.text); err != nil {
			return err
		}
	}
	if err := scanSchemas(ctx, snapshot, options, func(schema schemaDescriptor) error {
		if schema.description == "" {
			return nil
		}
		return emitDescriptionRow(relation, emit, 2615, schema.oid, 0, schema.description)
	}); err != nil {
		return err
	}
	kinds := []model.ObjectKind{
		model.ObjectTable,
		model.ObjectIndex,
		model.ObjectSequence,
		model.ObjectView,
		model.ObjectMaterializedView,
		model.ObjectRoutine,
		model.ObjectCast,
		model.ObjectOperator,
		model.ObjectType,
		model.ObjectCompositeRelation,
		model.ObjectTextSearchDictionary,
		model.ObjectTextSearchConfiguration,
		model.ObjectTextSearchTemplate,
		model.ObjectCollation,
	}
	return scanObjects(ctx, snapshot, options, kinds, func(object objectDescriptor) error {
		if object.spec.Description != "" {
			if err := emitDescriptionRow(relation, emit, kindCatalogOID(object.spec.Name.Kind), object.spec.OID, 0, object.spec.Description); err != nil {
				return err
			}
		}
		for _, column := range descriptorColumns(object.spec) {
			if column.State != model.StatePublic || column.Description == "" {
				continue
			}
			if err := emitDescriptionRow(relation, emit, 1259, object.spec.OID, int32(column.ID), column.Description); err != nil {
				return err
			}
		}
		var constraints []model.ConstraintDescriptor
		if object.spec.Table != nil {
			constraints = object.spec.Table.Constraints
		} else if object.spec.Type != nil {
			constraints = object.spec.Type.Constraints
		}
		for _, constraint := range constraints {
			if constraint.Mutation || constraint.Description == "" {
				continue
			}
			if constraint.OID == 0 {
				return &model.Error{Code: "55000", Message: "described constraint has no SQL catalog identity"}
			}
			if err := emitDescriptionRow(relation, emit, 2606, constraint.OID, 0, constraint.Description); err != nil {
				return err
			}
		}
		if object.spec.Table != nil {
			for _, statistic := range object.spec.Table.ExtendedStatistics {
				if statistic.Description != "" {
					if err := emitDescriptionRow(relation, emit, 3381, statistic.OID, 0, statistic.Description); err != nil {
						return err
					}
				}
			}
			for _, trigger := range object.spec.Table.Triggers {
				if trigger.Description != "" {
					if err := emitDescriptionRow(relation, emit, 2620, trigger.OID, 0, trigger.Description); err != nil {
						return err
					}
				}
			}
		}
		if object.spec.View != nil {
			for _, trigger := range object.spec.View.Triggers {
				if trigger.Description != "" {
					if err := emitDescriptionRow(relation, emit, 2620, trigger.OID, 0, trigger.Description); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
}

func emitDescriptionRow(relation Relation, emit rowEmitter, class, object model.OID, subobject int32, description string) error {
	return emitCatalogRow(relation, emit,
		fv("objoid", oidValue(object)),
		fv("classoid", oidValue(class)),
		fv("objsubid", intValue(int64(subobject))),
		fv("description", stringValue(description)),
	)
}

func kindCatalogOID(kind model.ObjectKind) model.OID {
	switch kind {
	case model.ObjectCast:
		return 2605
	case model.ObjectOperator:
		return 2617
	case model.ObjectRoutine:
		return 1255
	case model.ObjectType:
		return 1247
	case model.ObjectSchema:
		return 2615
	case model.ObjectTextSearchTemplate:
		return 3764
	case model.ObjectTextSearchDictionary:
		return 3600
	case model.ObjectTextSearchConfiguration:
		return 3602
	case model.ObjectCollation:
		return 3456
	default:
		return 1259
	}
}
