package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/txn"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/bind"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/catalogrel"
	"github.com/gosuda/supersql-alpha/internal/query/exec"
	"github.com/gosuda/supersql-alpha/internal/query/exec/rowstore"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

const (
	cursorOptionBinary   int32 = 1 << 0
	cursorOptionScroll   int32 = 1 << 1
	cursorOptionNoScroll int32 = 1 << 2
	cursorOptionHold     int32 = 1 << 5
)

type cursorKeyColumn struct {
	columnID model.ColumnID
	pos      int
	layout   model.TypeLayout
}

type namedCursor struct {
	name                string
	statement           string
	createdAt           time.Time
	holdable            bool
	binary              bool
	scrollable          bool
	transaction         *txn.Transaction
	serial              uint64
	prepared            *Prepared
	visiblePrepared     *Prepared
	layouts             []model.TypeLayout
	visibleCols         int
	portal              *exec.Portal
	closeCapabilities   func() error
	scope               *preparedMutationScope
	spool               *rowstore.Spool
	spoolReader         *rowstore.Reader
	spoolReaderOrdinal  int64
	spoolQuery          *runtime.Query
	position            int64
	lastMoved           uint64
	batchRows           int
	batchBytes          uint64
	metadataBytes       uint64
	sealed              bool
	failed              bool
	currentOfSimple     bool
	currentOfObjectID   model.ObjectID
	currentOfKeyColumns []cursorKeyColumn
	currentOfRow        []model.Value
	currentOfOnRow      bool
}

func cursorMetadataBytes(name, statement string) uint64 {
	return uint64(unsafe.Sizeof(namedCursor{})) + uint64(len(name)+len(statement))
}

func (cursor *namedCursor) closeSource() error {
	var err error
	if cursor.portal != nil {
		err = cursor.portal.Close()
		cursor.portal = nil
	}
	if cursor.closeCapabilities != nil {
		err = errors.Join(err, cursor.closeCapabilities())
		cursor.closeCapabilities = nil
	}
	if cursor.scope != nil {
		cursor.scope.active.Store(false)
	}
	return err
}

func (cursor *namedCursor) closeSpoolReader() error {
	if cursor.spoolReader == nil {
		return nil
	}
	err := cursor.spoolReader.Close()
	cursor.spoolReader = nil
	cursor.spoolReaderOrdinal = 0
	return err
}

func (cursor *namedCursor) close() error {
	err := cursor.closeSource()
	err = errors.Join(err, cursor.closeSpoolReader())
	if cursor.spool != nil {
		err = errors.Join(err, cursor.spool.Close())
		cursor.spool = nil
	}
	if cursor.spoolQuery != nil {
		err = errors.Join(err, cursor.spoolQuery.Close())
		cursor.spoolQuery = nil
	}
	cursor.prepared = nil
	cursor.visiblePrepared = nil
	cursor.layouts = nil
	cursor.transaction = nil
	return err
}

type cursorSettingsRuntime struct{ owner *Transactions }

var _ catalogrel.RoleProvider = cursorSettingsRuntime{}

func (runtime cursorSettingsRuntime) CurrentRole() string {
	if runtime.owner == nil || runtime.owner.settings == nil {
		return ""
	}
	return runtime.owner.settings.CurrentRole()
}

func (runtime cursorSettingsRuntime) current(ctx context.Context) (settingRuntime, error) {
	operation, ok := ctx.Value(sessionTransactionKey{}).(*sessionTransactionOperation)
	if !ok || operation.owner != runtime.owner || !operation.active.Load() {
		return settingRuntime{}, errSessionTransactionReentry
	}
	return settingRuntime{owner: runtime.owner, operation: operation}, nil
}

func (runtime cursorSettingsRuntime) CurrentSetting(ctx context.Context, name string, missingOK bool) (model.Value, error) {
	current, err := runtime.current(ctx)
	if err != nil {
		return model.Value{}, err
	}
	return current.CurrentSetting(ctx, name, missingOK)
}

func (runtime cursorSettingsRuntime) SetConfig(ctx context.Context, name string, value *string, local bool, maximum uint64) (model.Value, error) {
	current, err := runtime.current(ctx)
	if err != nil {
		return model.Value{}, err
	}
	return current.SetConfig(ctx, name, value, local, maximum)
}

func (runtime cursorSettingsRuntime) FormatLocale(ctx context.Context) (model.FormatLocale, error) {
	current, err := runtime.current(ctx)
	if err != nil {
		return model.FormatLocale{}, err
	}
	return current.FormatLocale(ctx)
}

func (runtime cursorSettingsRuntime) CatalogSettings(ctx context.Context) ([]catalogrel.Setting, error) {
	current, err := runtime.current(ctx)
	if err != nil {
		return nil, err
	}
	return current.CatalogSettings(ctx)
}

func (transactions *Transactions) declareCursor(ctx context.Context, command bind.DeclareCursorCommand, options PreparedExecution) (err error) {
	declaration := command.Statement
	if declaration == nil || declaration.Query == nil || declaration.Portalname == "" || options.statementPlanner == nil {
		return errPreparedInvocation
	}
	if !transactions.active {
		return &model.Error{Code: "25001", Message: "DECLARE CURSOR can only be used in transaction blocks"}
	}
	if err := transactions.ordinary(); err != nil {
		return err
	}
	if _, exists := transactions.named.cursors[declaration.Portalname]; exists {
		return &model.Error{Code: "42P03", Message: "cursor already exists"}
	}
	if len(transactions.named.cursors) == transactions.named.options.MaxCursors {
		return &model.Error{Code: "54000", Message: "cursor limit exceeded"}
	}
	if declaration.Query.GetSelectStmt() == nil {
		return &model.Error{Code: "42P11", Message: "cursor query must be a SELECT"}
	}
	createdAt, err := namedObjectTime(transactions.temporal.statement)
	if err != nil {
		return err
	}
	statementSQL, err := zpgparse.Deparse(&zpgparse.ParseResult{Stmts: []*zpgparse.RawStmt{{Stmt: declaration.Query}}})
	if err != nil {
		return err
	}
	if options.Environment.Spool.MaxRows > math.MaxInt64 {
		return &model.Error{Code: "22023", Message: "cursor row limit exceeds SQL cursor position range"}
	}
	metadataBytes := cursorMetadataBytes(declaration.Portalname, statementSQL)
	if err := transactions.named.reserve(metadataBytes); err != nil {
		return err
	}
	reserved := true
	defer func() {
		if reserved {
			transactions.named.release(metadataBytes)
		}
	}()
	resources := transactions.settings.Resources()
	builtins := transactions.settings.BuiltinOptions(options.Environment.Builtin.Collation, options.Environment.Builtin.DefaultCollation)
	var cursor *namedCursor
	err = transactions.routineAtomicStatement(txn.WithLockTimeout(ctx, resources.LockTimeout), func(statementContext context.Context) (runErr error) {
		parsed := &zpgparse.RawStmt{Stmt: declaration.Query}
		planningView, bound, _, runErr := transactions.namedStatementPlanView(statementContext, options, builtins, parsed, nil)
		if runErr != nil {
			return runErr
		}
		var compiled *Prepared
		if bound != nil {
			if options.analyzedPlanner == nil {
				runErr = errPreparedInvocation
			} else {
				compiled, runErr = options.analyzedPlanner(statementContext, planningView, builtins, &Prepared{bound: bound}, nil)
			}
		} else {
			compiled, runErr = options.statementPlanner(statementContext, planningView, builtins, parsed, nil)
		}
		visibleCompiled := compiled
		var currentOfObjectID model.ObjectID
		var currentOfKeyColumns []cursorKeyColumn
		var currentOfSimple bool
		if runErr == nil && compiled != nil && compiled.bound != nil && options.Catalog != nil {
			rangeVars, matchedIdx, targetSimple := cursorCurrentOfTarget(declaration.Query.GetSelectStmt())
			if targetSimple {
				targetRangeVar := rangeVars[matchedIdx]
				var missingPK []model.ColumnDescriptor
				currentOfObjectID, currentOfKeyColumns, missingPK, currentOfSimple = transactions.resolveCursorCurrentOfMeta(statementContext, options.Catalog, planningView, compiled.bound, declaration.Query.GetSelectStmt(), rangeVars, matchedIdx)
				if currentOfSimple && len(missingPK) != 0 {
					// Append missing key columns (explicit primary key columns, or
					// omitted public columns on keyless tables) as hidden trailing
					// projections so WHERE CURRENT OF always binds exact row values
					// even when the cursor's SELECT list omits or aliases them.
					augmented := appendHiddenCursorPKColumns(declaration.Query.GetSelectStmt(), targetRangeVar, missingPK)
					if augmented != nil && options.statementPlanner != nil {
						augRaw := &zpgparse.RawStmt{Stmt: &zpgparse.Node{Node: &zpgparse.Node_SelectStmt{SelectStmt: augmented}}}
						augCompiled, augErr := options.statementPlanner(statementContext, planningView, builtins, augRaw, nil)
						if augErr == nil && augCompiled != nil && augCompiled.bound != nil && len(augCompiled.Columns()) == len(compiled.Columns())+len(missingPK) {
							augObjID, augKeys, augMissing, augSimple := transactions.resolveCursorCurrentOfMeta(statementContext, options.Catalog, planningView, augCompiled.bound, augmented, rangeVars, matchedIdx)
							if augSimple && augObjID == currentOfObjectID && len(augMissing) == 0 && len(augKeys) != 0 {
								compiled = augCompiled
								currentOfKeyColumns = augKeys
							} else {
								currentOfSimple = false
								currentOfKeyColumns = nil
							}
						} else {
							currentOfSimple = false
							currentOfKeyColumns = nil
						}
					} else {
						currentOfSimple = false
						currentOfKeyColumns = nil
					}
				}
			}
		}
		runErr = errors.Join(runErr, planningView.Close())
		if runErr != nil {
			return runErr
		}
		if len(compiled.Parameters()) != 0 || preparedWrites(compiled) {
			return &model.Error{Code: "42P11", Message: "cursor query cannot contain parameters or data modification"}
		}
		sourceQuery, runErr := transactions.named.options.NewQuery(context.WithoutCancel(transactions.life))
		if runErr != nil {
			return runErr
		}
		if runErr = sourceQuery.Constrain(resources.EffectiveWorkMemoryBytes, resources.EffectiveTempFileBytes); runErr != nil {
			return errors.Join(runErr, sourceQuery.Close())
		}
		spoolQuery, runErr := transactions.named.options.NewQuery(context.WithoutCancel(transactions.life))
		if runErr != nil {
			return errors.Join(runErr, sourceQuery.Close())
		}
		if runErr = spoolQuery.Constrain(resources.EffectiveWorkMemoryBytes, resources.EffectiveTempFileBytes); runErr != nil {
			return errors.Join(runErr, sourceQuery.Close(), spoolQuery.Close())
		}
		layouts := preparedLayouts(compiled)
		visibleCols := len(visibleCompiled.Columns())
		spool, runErr := rowstore.New(statementContext, spoolQuery, layouts, options.Environment.Spool)
		if runErr != nil {
			return errors.Join(runErr, sourceQuery.Close(), spoolQuery.Close())
		}
		dependencies, _, runErr := compiled.ReadDependencies(statementContext, options.Catalog, options.Environment.Limits.MetadataBytes)
		if runErr != nil {
			return errors.Join(runErr, spool.Close(), spoolQuery.Close(), sourceQuery.Close())
		}
		if options.Catalog != nil {
			discovery, depErr := widenCatalogDiscoveryDependencies(statementContext, transactions.transaction, options.Catalog, catalogDiscovery{}, options.Dependencies, options.Environment.Limits.MetadataBytes)
			if depErr != nil {
				return errors.Join(depErr, spool.Close(), spoolQuery.Close(), sourceQuery.Close())
			}
			dependencies = append(dependencies, discovery...)
		}
		if boundHasCatalogScan(compiled.bound) {
			dependencies = append(dependencies, catalogScanDependencies(options.Catalog, options.Environment.Catalog)...)
		}
		view, runErr := openPreparedTransactionReadView(statementContext, transactions.transaction, compiled, dependencies)
		if runErr != nil {
			return errors.Join(runErr, spool.Close(), spoolQuery.Close(), sourceQuery.Close())
		}
		environment := options.Environment
		environment.Query = sourceQuery
		// This query is the session's own, not the caller's borrowed one.
		environment.BorrowQuery = false
		environment.SampleSeed = uint64(createdAt.UnixNano()) ^ (transactions.named.cursorSerial+1)*0x9e3779b97f4a7c15
		if environment.SampleSeed == 0 {
			environment.SampleSeed = 1
		}
		environment.Reader = view
		environment.Builtin.Types = compiled.builtins.Types
		environment.Builtin.InformationSchemaFunctions = compiled.builtins.InformationSchemaFunctions
		environment.Builtin.InformationSchemaTypes = compiled.builtins.InformationSchemaTypes
		transactions.statementTypes = compiled.builtins.Types
		if encoder, ok := environment.Keys.(*builtin.KeyEncoder); ok {
			environment.Keys = encoder.WithResolveOptions(environment.Builtin)
		}
		settings := cursorSettingsRuntime{owner: transactions}
		environment.Settings = settings
		environment.SessionIntrospection = transactions
		if environment.Catalog != nil {
			environment.Catalog, runErr = catalogrel.AttachSettings(environment.Catalog, settings)
			if runErr == nil {
				environment.Catalog, runErr = attachCatalogView(environment.Catalog, view)
			}
			if runErr != nil {
				return errors.Join(runErr, view.Close(), spool.Close(), spoolQuery.Close(), sourceQuery.Close())
			}
			environment.Native.Database, _ = environment.Catalog.(model.DatabaseRuntime)
		}
		scope := &preparedMutationScope{transaction: transactions.transaction, ambient: true}
		environment.Modify.Transaction = scope
		environment.Modify.Deferral = transactions
		portalContext := context.WithValue(statementContext, preparedScopeKey{}, scope)
		var closeCapabilities func() error
		portalContext, closeCapabilities, runErr = attachRoutineExecution(portalContext, transactions, transactions.transaction, view, scope, &environment, options.Environment.Catalog, options.Catalog, options, options.Routines, compiled.Dependencies(), false)
		if runErr != nil {
			return errors.Join(runErr, view.Close(), spool.Close(), spoolQuery.Close(), sourceQuery.Close())
		}
		environment.Modify.Transaction = scope
		environment.Modify.Deferral = transactions
		portal, runErr := compiled.Open(context.WithoutCancel(portalContext), environment)
		if runErr != nil {
			return errors.Join(runErr, closeCapabilities(), spool.Close(), spoolQuery.Close())
		}
		transactions.named.cursorSerial++
		flags := declaration.Options
		cursor = &namedCursor{
			name: declaration.Portalname, statement: statementSQL, createdAt: createdAt,
			holdable: flags&cursorOptionHold != 0, binary: flags&cursorOptionBinary != 0,
			scrollable:  flags&cursorOptionScroll != 0 && flags&cursorOptionNoScroll == 0,
			transaction: transactions.transaction, serial: transactions.named.cursorSerial,
			prepared: compiled, visiblePrepared: visibleCompiled, layouts: layouts, visibleCols: visibleCols,
			portal: portal, closeCapabilities: closeCapabilities, scope: scope, spool: spool, spoolQuery: spoolQuery,
			metadataBytes: metadataBytes, batchRows: options.Environment.Limits.BatchRows,
			batchBytes:      options.Environment.Limits.BatchBytes,
			currentOfSimple: currentOfSimple, currentOfObjectID: currentOfObjectID, currentOfKeyColumns: currentOfKeyColumns,
		}
		return nil
	})
	if err != nil {
		return err
	}
	transactions.named.cursors[cursor.name] = cursor
	reserved = false
	return nil
}

func preparedLayouts(prepared *Prepared) []model.TypeLayout {
	columns := prepared.Columns()
	layouts := make([]model.TypeLayout, len(columns))
	for i := range columns {
		layouts[i] = columns[i].Layout
	}
	return layouts
}

func (transactions *Transactions) closeCursor(command bind.CloseCursorCommand) error {
	if command.All {
		return transactions.closeAllCursors()
	}
	cursor := transactions.named.cursors[command.Name]
	if cursor == nil {
		return &model.Error{Code: "34000", Message: "cursor does not exist"}
	}
	delete(transactions.named.cursors, command.Name)
	transactions.named.release(cursor.metadataBytes)
	return cursor.close()
}

func (transactions *Transactions) closeAllCursors() error {
	var err error
	for name, cursor := range transactions.named.cursors {
		delete(transactions.named.cursors, name)
		transactions.named.release(cursor.metadataBytes)
		err = errors.Join(err, cursor.close())
	}
	return err
}

func (transactions *Transactions) rollbackCursorsTo(serial uint64) error {
	var err error
	for name, cursor := range transactions.named.cursors {
		if cursor.transaction == transactions.transaction && cursor.serial > serial {
			delete(transactions.named.cursors, name)
			transactions.named.release(cursor.metadataBytes)
			err = errors.Join(err, cursor.close())
		}
	}
	return err
}

func (transactions *Transactions) prepareCursorsForCommit(ctx context.Context) error {
	if transactions.transaction == nil {
		return nil
	}
	return transactions.routineAtomicStatement(txn.WithLockTimeout(ctx, transactions.settings.Resources().LockTimeout), func(statementContext context.Context) error {
		var err error
		for name, cursor := range transactions.named.cursors {
			if cursor.transaction != transactions.transaction {
				continue
			}
			if cursor.holdable && !cursor.failed {
				if materializeErr := cursor.materialize(statementContext); materializeErr != nil {
					delete(transactions.named.cursors, name)
					transactions.named.release(cursor.metadataBytes)
					err = errors.Join(err, materializeErr, cursor.close())
				}
				continue
			}
			delete(transactions.named.cursors, name)
			transactions.named.release(cursor.metadataBytes)
			err = errors.Join(err, cursor.close())
		}
		return err
	})
}

func (transactions *Transactions) finishTransactionCursors(committed bool) error {
	var err error
	for name, cursor := range transactions.named.cursors {
		if cursor.transaction != transactions.transaction {
			continue
		}
		if committed && cursor.holdable && cursor.sealed {
			cursor.transaction = nil
			continue
		}
		delete(transactions.named.cursors, name)
		transactions.named.release(cursor.metadataBytes)
		err = errors.Join(err, cursor.close())
	}
	return err
}

func (cursor *namedCursor) executionContext(ctx context.Context) context.Context {
	if cursor.scope == nil {
		return ctx
	}
	cursor.scope.active.Store(true)
	return context.WithValue(ctx, preparedScopeKey{}, cursor.scope)
}

func (cursor *namedCursor) materialize(ctx context.Context) (err error) {
	if cursor.failed {
		return &model.Error{Code: "55000", Message: fmt.Sprintf("portal %q cannot be run", cursor.name)}
	}
	if cursor.sealed {
		return nil
	}
	if cursor.portal == nil || cursor.spool == nil {
		return errPreparedInvocation
	}
	call := cursor.executionContext(ctx)
	defer cursor.scope.active.Store(false)
	batch := columnar.Batch{MaxRows: cursor.batchRows}
	for {
		nextErr := cursor.portal.Next(call, &batch)
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			return nextErr
		}
		if _, appendErr := cursor.spool.AppendBatch(call, &batch); appendErr != nil {
			return appendErr
		}
	}
	err = cursor.closeSource()
	if sealErr := cursor.spool.Seal(call); sealErr != nil {
		return errors.Join(err, sealErr)
	}
	cursor.sealed = true
	return err
}

func (transactions *Transactions) fetchCursor(ctx context.Context, command bind.FetchCursorCommand, options PreparedExecution, outer *Prepared, consume func(context.Context, *Prepared, *Rows) error) (result ExecutionResult, err error) {
	cursor := transactions.named.cursors[command.Name]
	if cursor == nil {
		return result, &model.Error{Code: "34000", Message: "cursor does not exist"}
	}
	automatic := !transactions.active
	if automatic {
		if err = transactions.begin(ctx, TransactionStart{}); err != nil {
			return result, err
		}
	}
	if err = transactions.ordinary(); err != nil {
		if automatic && transactions.active {
			err = errors.Join(err, transactions.endRollback(context.WithoutCancel(ctx)))
		}
		return result, err
	}
	if cursor.transaction != nil && cursor.transaction != transactions.transaction {
		err = &model.Error{Code: "34000", Message: "cursor does not exist in this transaction"}
	} else {
		if cursor.prepared != nil {
			transactions.statementTypes = cursor.prepared.builtins.Types
		}
		err = transactions.routineAtomicStatement(txn.WithLockTimeout(ctx, transactions.settings.Resources().LockTimeout), func(statementContext context.Context) error {
			source, sourceErr := cursor.newFetchSource(statementContext, command)
			if sourceErr != nil {
				return sourceErr
			}
			rows := &Rows{source: source, ctx: statementContext}
			defer func() {
				rows.mu.Lock()
				rows.closed = true
				rows.source = nil
				rows.ctx = nil
				rows.mu.Unlock()
			}()
			if command.Move {
				batch := columnar.Batch{MaxRows: cursor.batchRows}
				for {
					nextErr := source.Next(statementContext, &batch)
					if nextErr == io.EOF {
						return nil
					}
					if nextErr != nil {
						return nextErr
					}
				}
			}
			if consume == nil {
				return errPreparedInvocation
			}
			reportPrepared := cursor.visiblePrepared
			if reportPrepared == nil {
				reportPrepared = cursor.prepared
			}
			consumerErr := consume(statementContext, reportPrepared, rows)
			rows.mu.Lock()
			if rows.terminal != nil && rows.terminal != io.EOF {
				consumerErr = errors.Join(consumerErr, rows.terminal)
			}
			rows.mu.Unlock()
			return consumerErr
		})
		if err != nil {
			cursor.failed = true
			err = errors.Join(err, cursor.closeSource())
		}
	}
	err = errors.Join(err, transactions.markDataAccess())
	moved := cursor.lastMoved
	cursor.lastMoved = 0
	verb := "FETCH"
	if command.Move {
		verb = "MOVE"
		result.RowsAffected = moved
	}
	result.Tag = fmt.Sprintf("%s %d", verb, moved)
	if outer != nil {
		result.Warnings = append(result.Warnings, outer.Warnings()...)
	}
	if err != nil {
		transactions.markFailed(err)
		if automatic && transactions.active {
			err = errors.Join(err, transactions.endRollback(context.WithoutCancel(ctx)))
		}
		return result, err
	}
	if automatic {
		result.Commit, err = transactions.commit(ctx, false)
		if err != nil && transactions.active && transactions.transaction.State() != txn.Indeterminate {
			err = errors.Join(err, transactions.endRollback(context.WithoutCancel(ctx)))
		}
	}
	return result, err
}

func fetchMagnitude(value int64) uint64 {
	if value >= 0 {
		return uint64(value)
	}
	return uint64(-(value + 1)) + 1
}

// lastMoved is updated only after rows are published or deliberately moved.
func (cursor *namedCursor) newFetchSource(ctx context.Context, command bind.FetchCursorCommand) (*cursorFetchSource, error) {
	cursor.lastMoved = 0
	if cursor.failed {
		return nil, &model.Error{Code: "55000", Message: fmt.Sprintf("portal %q cannot be run", cursor.name)}
	}
	direction, count := command.Direction, command.Count
	if direction == zpgparse.FetchDirection_FETCH_DIRECTION_UNDEFINED {
		direction = zpgparse.FetchDirection_FETCH_FORWARD
	}
	if !cursor.scrollable && (direction != zpgparse.FetchDirection_FETCH_FORWARD || count < 0) {
		return nil, &model.Error{Code: "55000", Message: "cursor can only scan forward"}
	}
	if direction == zpgparse.FetchDirection_FETCH_FORWARD && count > 0 && !cursor.sealed {
		return &cursorFetchSource{cursor: cursor, live: true, remaining: uint64(count), move: command.Move}, nil
	}
	if !cursor.sealed {
		if err := cursor.materialize(ctx); err != nil {
			return nil, err
		}
	}
	total := int64(cursor.spool.Rows())
	source := &cursorFetchSource{cursor: cursor, move: command.Move}
	switch direction {
	case zpgparse.FetchDirection_FETCH_FORWARD:
		if count < 0 {
			source.setBackward(total, fetchMagnitude(count))
		} else if count == 0 {
			source.setCurrent(total)
		} else {
			source.setForward(total, uint64(count))
		}
	case zpgparse.FetchDirection_FETCH_BACKWARD:
		if count < 0 {
			source.setForward(total, fetchMagnitude(count))
		} else if count == 0 {
			source.setCurrent(total)
		} else {
			source.setBackward(total, uint64(count))
		}
	case zpgparse.FetchDirection_FETCH_ABSOLUTE:
		target := count
		if count < 0 {
			target = total + 1 + count
		}
		source.setSingle(total, target)
	case zpgparse.FetchDirection_FETCH_RELATIVE:
		target := cursor.position + count
		if count > 0 && target < cursor.position {
			target = total + 1
		}
		if count < 0 && target > cursor.position {
			target = 0
		}
		source.setSingle(total, target)
	default:
		return nil, errPreparedInvocation
	}
	return source, nil
}

type cursorFetchSource struct {
	cursor    *namedCursor
	next      int64
	step      int64
	remaining uint64
	boundary  int64
	live      bool
	move      bool
}

func (source *cursorFetchSource) setCurrent(total int64) {
	source.boundary = source.cursor.position
	if source.cursor.position >= 1 && source.cursor.position <= total {
		source.next, source.step, source.remaining = source.cursor.position, 1, 1
	}
}

func (source *cursorFetchSource) setSingle(total, target int64) {
	source.step = 1
	switch {
	case target < 1:
		source.boundary = 0
	case target > total:
		source.boundary = total + 1
	default:
		source.next, source.remaining, source.boundary = target, 1, target
	}
}

func (source *cursorFetchSource) setForward(total int64, requested uint64) {
	source.step = 1
	start := source.cursor.position + 1
	if start < 1 {
		start = 1
	}
	available := uint64(0)
	if start <= total {
		available = uint64(total - start + 1)
	}
	source.next = start
	source.remaining = min(requested, available)
	source.boundary = start + int64(source.remaining) - 1
	if requested > available {
		source.boundary = total + 1
	}
}

func (source *cursorFetchSource) setBackward(total int64, requested uint64) {
	source.step = -1
	start := source.cursor.position - 1
	if source.cursor.position > total {
		start = total
	}
	available := uint64(0)
	if start >= 1 {
		available = uint64(start)
	}
	source.next = start
	source.remaining = min(requested, available)
	source.boundary = start - int64(source.remaining) + 1
	if requested > available {
		source.boundary = 0
	}
}

func (source *cursorFetchSource) Next(ctx context.Context, out *columnar.Batch) error {
	if out == nil || out.MaxRows < 0 {
		return errPreparedInvocation
	}
	if source.remaining == 0 {
		if !source.live {
			source.cursor.position = source.boundary
			total := int64(source.cursor.spool.Rows())
			if source.boundary < 1 || source.boundary > total {
				source.cursor.currentOfOnRow = false
				source.cursor.currentOfRow = nil
			}
		}
		return io.EOF
	}
	maximum := out.MaxRows
	if maximum == 0 {
		maximum = source.cursor.batchRows
	}
	count := int(min(source.remaining, uint64(maximum)))
	if source.live {
		return source.nextLive(ctx, out, count)
	}
	visibleLayouts := source.cursor.layouts
	if vis := source.cursor.visibleColumnCount(); vis < len(visibleLayouts) {
		visibleLayouts = visibleLayouts[:vis]
	}
	builder, err := columnar.NewBuilder(visibleLayouts, columnar.BuilderOptions{MaxRows: count, MaxBytes: source.cursor.batchBytes})
	if err != nil {
		return err
	}
	defer builder.Close()
	if err := source.cursor.readRange(ctx, source.next, source.step, count, builder); err != nil {
		return err
	}
	if !source.move {
		if err := builder.Publish(out); err != nil {
			return err
		}
	} else {
		out.Reset()
	}
	source.next += source.step * int64(count)
	source.remaining -= uint64(count)
	source.cursor.lastMoved += uint64(count)
	if source.remaining == 0 {
		source.cursor.position = source.boundary
	} else {
		source.cursor.position = source.next - source.step
	}
	total := int64(source.cursor.spool.Rows())
	source.cursor.currentOfOnRow = source.cursor.position >= 1 && source.cursor.position <= total && len(source.cursor.currentOfRow) > 0
	if !source.cursor.currentOfOnRow {
		source.cursor.currentOfRow = nil
	}
	return nil
}

func (cursor *namedCursor) visibleColumnCount() int {
	if cursor.visiblePrepared != nil && cursor.visibleCols < len(cursor.layouts) {
		return cursor.visibleCols
	}
	return len(cursor.layouts)
}

func (source *cursorFetchSource) nextLive(ctx context.Context, out *columnar.Batch, count int) error {
	call := source.cursor.executionContext(ctx)
	defer source.cursor.scope.active.Store(false)
	request := out.MaxRows
	batch := columnar.Batch{MaxRows: count}
	err := source.cursor.portal.Next(call, &batch)
	if err == io.EOF {
		closeErr := source.cursor.closeSource()
		sealErr := source.cursor.spool.Seal(call)
		source.cursor.sealed = sealErr == nil
		source.cursor.position = int64(source.cursor.spool.Rows()) + 1
		source.cursor.currentOfOnRow = false
		source.cursor.currentOfRow = nil
		source.remaining = 0
		// Callers compare the end sentinel by identity; a joined io.EOF would
		// surface as an error. Close and seal failures replace it.
		if endErr := errors.Join(closeErr, sealErr); endErr != nil {
			return endErr
		}
		return io.EOF
	}
	if err != nil {
		return err
	}
	appended, err := source.cursor.spool.AppendBatch(call, &batch)
	if err != nil || appended != batch.Rows() {
		return errors.Join(err, errPreparedInvocation)
	}
	rows := uint64(batch.Rows())
	if rows > 0 {
		lastLane := batch.Lane(batch.Rows() - 1)
		rowCopy := make([]model.Value, len(batch.Columns))
		copyOK := true
		for i := range batch.Columns {
			v, _, copyErr := columnar.CopyValue(call, &batch.Columns[i], lastLane, source.cursor.batchBytes)
			if copyErr != nil {
				copyOK = false
				break
			}
			rowCopy[i] = v
		}
		if copyOK {
			source.cursor.currentOfRow = rowCopy
			source.cursor.currentOfOnRow = true
		} else {
			source.cursor.currentOfRow = nil
			source.cursor.currentOfOnRow = false
		}
	}
	source.remaining -= rows
	source.cursor.position += int64(rows)
	source.cursor.lastMoved += rows
	if !source.move {
		if vis := source.cursor.visibleColumnCount(); vis < len(batch.Columns) {
			batch.Columns = batch.Columns[:vis]
		}
		*out = batch
		out.MaxRows = request
	} else {
		out.Reset()
		out.MaxRows = request
	}
	return nil
}

func (cursor *namedCursor) readRange(ctx context.Context, first, step int64, count int, builder *columnar.Builder) (err error) {
	if count <= 0 || (step != 1 && step != -1) {
		return errPreparedInvocation
	}
	if cursor.spoolReader == nil {
		reader, openErr := cursor.spool.Reader(ctx)
		if openErr != nil {
			return openErr
		}
		cursor.spoolReader = reader
		cursor.spoolReaderOrdinal = 0
	}
	reader := cursor.spoolReader
	last := first + step*int64(count-1)
	lower, upper := min(first, last), max(first, last)
	if lower <= cursor.spoolReaderOrdinal {
		if seekErr := reader.Seek(ctx, 0); seekErr != nil {
			_ = cursor.closeSpoolReader()
			return seekErr
		}
		cursor.spoolReaderOrdinal = 0
	}
	visibleCount := cursor.visibleColumnCount()
	if step == 1 {
		for cursor.spoolReaderOrdinal < upper {
			_, row, nextErr := reader.NextRow(ctx)
			if nextErr != nil {
				_ = cursor.closeSpoolReader()
				return nextErr
			}
			cursor.spoolReaderOrdinal++
			if cursor.spoolReaderOrdinal < lower {
				continue
			}
			if cursor.spoolReaderOrdinal == upper {
				cursor.currentOfRow = slices.Clone(row)
			}
			if appendErr := builder.Append(ctx, row[:visibleCount]); appendErr != nil {
				return appendErr
			}
		}
		return nil
	}
	positions := make([]rowstore.Position, count)
	for cursor.spoolReaderOrdinal < upper {
		position, _, nextErr := reader.NextRow(ctx)
		if nextErr != nil {
			_ = cursor.closeSpoolReader()
			return nextErr
		}
		cursor.spoolReaderOrdinal++
		if cursor.spoolReaderOrdinal < lower {
			continue
		}
		index := first - cursor.spoolReaderOrdinal
		positions[index] = position
	}
	for idx, position := range positions {
		row, readErr := reader.Read(ctx, position)
		if readErr != nil {
			_ = cursor.closeSpoolReader()
			return readErr
		}
		if idx == len(positions)-1 {
			cursor.currentOfRow = slices.Clone(row)
		}
		if appendErr := builder.Append(ctx, row[:visibleCount]); appendErr != nil {
			return appendErr
		}
	}
	return nil
}

// ResolveCurrentOf resolves WHERE CURRENT OF <cursor> for UPDATE/DELETE against
// the session's open named cursors.
func (transactions *Transactions) ResolveCurrentOf(cursorName string, target *model.Descriptor) (bind.CurrentOfRow, error) {
	if transactions == nil {
		return bind.CurrentOfRow{}, &model.Error{Code: "34000", Message: fmt.Sprintf("cursor %q does not exist", cursorName)}
	}
	cursor := transactions.named.cursors[cursorName]
	if cursor == nil {
		return bind.CurrentOfRow{}, &model.Error{Code: "34000", Message: fmt.Sprintf("cursor %q does not exist", cursorName)}
	}
	if cursor.transaction != nil && cursor.transaction != transactions.transaction {
		return bind.CurrentOfRow{}, &model.Error{Code: "34000", Message: fmt.Sprintf("cursor %q does not exist", cursorName)}
	}
	if !cursor.currentOfSimple || target == nil || cursor.currentOfObjectID == 0 || target.ID() != cursor.currentOfObjectID {
		tableName := ""
		if target != nil {
			tableName = target.Name().Name
		}
		return bind.CurrentOfRow{}, &model.Error{Code: "0A000", Message: fmt.Sprintf("cursor %q is not a simply updatable scan of table %q", cursorName, tableName)}
	}
	if !cursor.currentOfOnRow || len(cursor.currentOfRow) == 0 {
		return bind.CurrentOfRow{}, &model.Error{Code: "55000", Message: fmt.Sprintf("cursor %q is not positioned on a row", cursorName)}
	}
	if _, ok := target.Table(); !ok {
		return bind.CurrentOfRow{}, &model.Error{Code: "0A000", Message: fmt.Sprintf("cursor %q is not a simply updatable scan of table %q", cursorName, target.Name().Name)}
	}
	if len(cursor.layouts) != len(cursor.currentOfRow) {
		return bind.CurrentOfRow{}, &model.Error{Code: "55000", Message: fmt.Sprintf("cursor %q row layout mismatch", cursorName)}
	}
	if len(cursor.currentOfKeyColumns) == 0 {
		return bind.CurrentOfRow{}, &model.Error{Code: "0A000", Message: fmt.Sprintf("cursor %q is not a simply updatable scan of table %q", cursorName, target.Name().Name)}
	}
	res := bind.CurrentOfRow{
		ObjectID: cursor.currentOfObjectID,
		Columns:  make([]model.ColumnID, 0, len(cursor.currentOfKeyColumns)),
		Values:   make([]model.Value, 0, len(cursor.currentOfKeyColumns)),
		Layouts:  make([]model.TypeLayout, 0, len(cursor.currentOfKeyColumns)),
	}
	for _, keyCol := range cursor.currentOfKeyColumns {
		if keyCol.pos < 0 || keyCol.pos >= len(cursor.currentOfRow) {
			return bind.CurrentOfRow{}, &model.Error{Code: "55000", Message: fmt.Sprintf("cursor %q row layout mismatch", cursorName)}
		}
		res.Columns = append(res.Columns, keyCol.columnID)
		res.Values = append(res.Values, cursor.currentOfRow[keyCol.pos])
		res.Layouts = append(res.Layouts, keyCol.layout)
	}
	return res, nil
}

func (transactions *Transactions) resolveCursorCurrentOfMeta(ctx context.Context, store *catalog.Store, view txn.ReadView, bound *bind.BoundStatement, sel *zpgparse.SelectStmt, rangeVars []*zpgparse.RangeVar, matchedIdx int) (model.ObjectID, []cursorKeyColumn, []model.ColumnDescriptor, bool) {
	if bound == nil || sel == nil || matchedIdx < 0 || matchedIdx >= len(rangeVars) || rangeVars[matchedIdx] == nil || store == nil || view == nil {
		return 0, nil, nil, false
	}
	targetRangeVar := rangeVars[matchedIdx]
	graph := bound.Graph()
	if graph == nil {
		return 0, nil, nil, false
	}
	snapshot, err := store.TransactionSnapshot(view, catalog.BorrowReader)
	if err != nil {
		return 0, nil, nil, false
	}
	defer func() { _ = snapshot.Close() }()
	if err := addTemporaryOverlay(snapshot, &transactions.named); err != nil {
		return 0, nil, nil, false
	}
	// Collect base table scans reachable from the root through simple query
	// operators; disallow aggregation, windowing, SQL set-ops, or distinct.
	// Inheritance hierarchies and partitioned tables compile to UNION ALL
	// ir.SetOp (or single-partition Project / empty Values) nodes whose
	// output slots carry the root table ObjectID; treat each such root node
	// as one logical scan entry without recursing into child branches.
	type scanEntry struct {
		relID  ir.RelID
		object model.ObjectID
	}
	inheritanceOutputObject := func(relID ir.RelID, rel ir.Rel) (model.ObjectID, bool) {
		var rootObj model.ObjectID
		for i := range rel.OutputCount() {
			slot, ok := graph.Output(relID, i)
			if !ok {
				return 0, false
			}
			info, ok := graph.Slot(slot)
			if !ok {
				return 0, false
			}
			if info.Object == 0 {
				continue
			}
			if rootObj == 0 {
				rootObj = info.Object
			} else if rootObj != info.Object {
				return 0, false
			}
		}
		return rootObj, rootObj != 0
	}
	isPartitionedTable := func(objectID model.ObjectID) bool {
		published, descErr := snapshot.Descriptor(ctx, objectID)
		if descErr != nil || published.Descriptor == nil || published.Descriptor.Kind() != model.ObjectTable {
			return false
		}
		table, ok := published.Descriptor.Table()
		return ok && table.PartitionStrategy != 0
	}
	var scans []scanEntry
	valid := true
	var collectScans func(relID ir.RelID, depth int)
	collectScans = func(relID ir.RelID, depth int) {
		if !valid || relID == 0 || depth > 128 {
			valid = false
			return
		}
		rel, ok := graph.Rel(relID)
		if !ok {
			valid = false
			return
		}
		switch rel.Kind {
		case ir.Scan:
			if rel.Object == 0 {
				valid = false
				return
			}
			scans = append(scans, scanEntry{relID: relID, object: rel.Object})
		case ir.SetOp:
			if sel.Op != zpgparse.SetOperation_SETOP_NONE || rel.SetKind != ir.Union || !rel.All {
				valid = false
				return
			}
			rootObj, ok := inheritanceOutputObject(relID, rel)
			if !ok {
				valid = false
				return
			}
			scans = append(scans, scanEntry{relID: relID, object: rootObj})
		case ir.Project:
			if rootObj, ok := inheritanceOutputObject(relID, rel); ok && rel.InputCount() == 1 && rel.BindingCount() > 0 && isPartitionedTable(rootObj) {
				retagged := false
				for i := range rel.BindingCount() {
					binding, ok := graph.Binding(relID, i)
					if !ok {
						continue
					}
					outInfo, ok := graph.Slot(binding.Slot)
					if !ok || outInfo.Object != rootObj {
						continue
					}
					if expr, ok := graph.UnwrapRelabel(binding.Expr); ok && expr.Kind == ir.Slot {
						if inInfo, ok := graph.Slot(expr.Slot); ok && inInfo.Object != 0 && inInfo.Object != rootObj {
							retagged = true
							break
						}
					}
				}
				if retagged {
					scans = append(scans, scanEntry{relID: relID, object: rootObj})
					return
				}
			}
			for i := range rel.InputCount() {
				child, ok := graph.Input(relID, i)
				if !ok {
					valid = false
					return
				}
				collectScans(child, depth+1)
			}
		case ir.Values:
			if rel.Rows == 0 && rel.InputCount() == 0 {
				if rootObj, ok := inheritanceOutputObject(relID, rel); ok && isPartitionedTable(rootObj) {
					scans = append(scans, scanEntry{relID: relID, object: rootObj})
					return
				}
			}
			valid = false
		case ir.Filter, ir.Sort, ir.Limit, ir.LockRows, ir.Join, ir.Apply:
			for i := range rel.InputCount() {
				child, ok := graph.Input(relID, i)
				if !ok {
					valid = false
					return
				}
				collectScans(child, depth+1)
			}
		default:
			valid = false
		}
	}
	collectScans(graph.Root(), 0)
	if !valid || len(scans) == 0 {
		return 0, nil, nil, false
	}
	// Always resolve targetRangeVar strictly to a base table (ObjectTable) so
	// views expanding to Project(Scan(t)) never bind WHERE CURRENT OF to t.
	resolvedID, ok := transactions.resolveCursorRangeVarID(ctx, snapshot, targetRangeVar)
	if !ok {
		return 0, nil, nil, false
	}
	var targetScan scanEntry
	if len(sel.FromClause) == 1 && len(scans) == 1 {
		if scans[0].object != resolvedID {
			return 0, nil, nil, false
		}
		targetScan = scans[0]
	} else {
		occurrence := 0
		for i := 0; i < matchedIdx; i++ {
			if priorID, priorOK := transactions.resolveCursorRangeVarID(ctx, snapshot, rangeVars[i]); priorOK && priorID == resolvedID {
				occurrence++
			}
		}
		seen := 0
		found := false
		for _, candidate := range scans {
			if candidate.object != resolvedID {
				continue
			}
			if seen == occurrence {
				targetScan = candidate
				found = true
				break
			}
			seen++
		}
		if !found {
			return 0, nil, nil, false
		}
	}
	published, err := snapshot.Descriptor(ctx, targetScan.object)
	if err != nil || published.Descriptor == nil || published.Descriptor.Kind() != model.ObjectTable {
		return 0, nil, nil, false
	}
	table, ok := published.Descriptor.Table()
	if !ok {
		return 0, nil, nil, false
	}
	// Map targetScan's direct output slots to their physical ColumnID so we can
	// trace each cursor output column strictly back to this scan (never by
	// output alias name or another join arm).
	scanSlots := make(map[model.SlotID]model.ColumnID)
	scanRel, _ := graph.Rel(targetScan.relID)
	for i := range scanRel.OutputCount() {
		slot, ok := graph.Output(targetScan.relID, i)
		if !ok {
			continue
		}
		if info, ok := graph.Slot(slot); ok && info.Object == targetScan.object && info.Column != 0 {
			scanSlots[slot] = info.Column
		}
	}
	// Build reverse lookup for Project pass-through slot bindings, ignoring
	// identity bindings (slot -> slot) emitted by deferred tail/lock projections
	// so they never overwrite an earlier Project's real scan-slot origin.
	slotForward := make(map[model.SlotID]model.SlotID)
	for id := ir.RelID(1); id <= ir.RelID(graph.RelCount()); id++ {
		rel, ok := graph.Rel(id)
		if !ok || rel.Kind != ir.Project {
			continue
		}
		for i := range rel.BindingCount() {
			binding, ok := graph.Binding(id, i)
			if !ok {
				continue
			}
			if expr, ok := graph.UnwrapRelabel(binding.Expr); ok && expr.Kind == ir.Slot && expr.Slot != binding.Slot {
				slotForward[binding.Slot] = expr.Slot
			}
		}
	}
	traceColumn := func(slot model.SlotID) (model.ColumnID, bool) {
		for range 64 {
			if colID, ok := scanSlots[slot]; ok {
				return colID, true
			}
			next, ok := slotForward[slot]
			if !ok || next == slot {
				return 0, false
			}
			slot = next
		}
		return 0, false
	}
	colPos := make(map[model.ColumnID]int)
	for i, col := range bound.Columns() {
		if colID, ok := traceColumn(col.Slot); ok {
			if _, exists := colPos[colID]; !exists {
				colPos[colID] = i
			}
		}
	}
	// Check whether the table has an explicit non-SystemIdentity primary key.
	var explicitPK []model.ColumnDescriptor
	hasExplicitPK := len(table.PrimaryKey) > 0
	for _, key := range table.PrimaryKey {
		idx := slices.IndexFunc(table.Columns, func(c model.ColumnDescriptor) bool { return c.ID == key.Column })
		if idx < 0 || table.Columns[idx].SystemIdentity {
			hasExplicitPK = false
			break
		}
		explicitPK = append(explicitPK, table.Columns[idx])
	}
	if hasExplicitPK && len(explicitPK) > 0 {
		var keyCols []cursorKeyColumn
		var missing []model.ColumnDescriptor
		for _, col := range explicitPK {
			if pos, found := colPos[col.ID]; found {
				keyCols = append(keyCols, cursorKeyColumn{columnID: col.ID, pos: pos, layout: col.Layout})
			} else {
				missing = append(missing, col)
			}
		}
		return targetScan.object, keyCols, missing, true
	}
	// Keyless table (uses hidden SystemIdentity): collect all public
	// non-system non-virtual columns via true scan slot origins; any omitted
	// columns are returned in missing so declareCursor appends them as hidden
	// trailing projections and WHERE CURRENT OF binds exact full-row values.
	var allCols []cursorKeyColumn
	var missing []model.ColumnDescriptor
	for _, col := range table.Columns {
		if col.State != model.StatePublic || col.SystemIdentity {
			continue
		}
		if col.Generated != nil && !col.GeneratedStored {
			continue
		}
		if pos, found := colPos[col.ID]; found {
			allCols = append(allCols, cursorKeyColumn{columnID: col.ID, pos: pos, layout: col.Layout})
		} else {
			missing = append(missing, col)
		}
	}
	if len(allCols)+len(missing) == 0 {
		return 0, nil, nil, false
	}
	return targetScan.object, allCols, missing, true
}

func (transactions *Transactions) resolveCursorRangeVarID(ctx context.Context, snapshot *catalog.CatalogSnapshot, rv *zpgparse.RangeVar) (model.ObjectID, bool) {
	if rv == nil || rv.Relname == "" || rv.Catalogname != "" {
		return 0, false
	}
	var parts []string
	if rv.Schemaname != "" {
		parts = []string{rv.Schemaname, rv.Relname}
	} else {
		parts = []string{rv.Relname}
	}
	path := transactions.searchPath()
	resolvedPath := make([]string, 0, len(path))
	for _, schemaName := range path {
		if schemaName == "$user" {
			role := transactions.settings.CurrentRole()
			if role == "" {
				continue
			}
			resolvedPath = append(resolvedPath, role)
			continue
		}
		resolvedPath = append(resolvedPath, schemaName)
	}
	descriptor, _, err := bind.ResolveRelationName(ctx, snapshot, resolvedPath, parts)
	if err != nil || descriptor == nil || descriptor.Kind() != model.ObjectTable {
		return 0, false
	}
	return descriptor.ID(), true
}

func appendHiddenCursorPKColumns(sel *zpgparse.SelectStmt, target *zpgparse.RangeVar, missing []model.ColumnDescriptor) *zpgparse.SelectStmt {
	if sel == nil || target == nil || len(missing) == 0 {
		return nil
	}
	cloned, ok := proto.Clone(sel).(*zpgparse.SelectStmt)
	if !ok || cloned == nil {
		return nil
	}
	for i, col := range missing {
		var fields []*zpgparse.Node
		if target.Alias != nil && target.Alias.Aliasname != "" {
			fields = append(fields, &zpgparse.Node{Node: &zpgparse.Node_String_{String_: &zpgparse.String{Sval: target.Alias.Aliasname}}})
		} else {
			if target.Schemaname != "" {
				fields = append(fields, &zpgparse.Node{Node: &zpgparse.Node_String_{String_: &zpgparse.String{Sval: target.Schemaname}}})
			}
			fields = append(fields, &zpgparse.Node{Node: &zpgparse.Node_String_{String_: &zpgparse.String{Sval: target.Relname}}})
		}
		fields = append(fields, &zpgparse.Node{Node: &zpgparse.Node_String_{String_: &zpgparse.String{Sval: col.Name}}})
		cloned.TargetList = append(cloned.TargetList, &zpgparse.Node{
			Node: &zpgparse.Node_ResTarget{
				ResTarget: &zpgparse.ResTarget{
					Name: fmt.Sprintf("__supersql_cursor_key_%d", i),
					Val: &zpgparse.Node{
						Node: &zpgparse.Node_ColumnRef{
							ColumnRef: &zpgparse.ColumnRef{Fields: fields},
						},
					},
				},
			},
		})
	}
	return cloned
}

func cursorCurrentOfTarget(sel *zpgparse.SelectStmt) ([]*zpgparse.RangeVar, int, bool) {
	if sel == nil ||
		sel.Op != zpgparse.SetOperation_SETOP_NONE ||
		len(sel.FromClause) == 0 ||
		len(sel.GroupClause) != 0 ||
		len(sel.DistinctClause) != 0 ||
		len(sel.WindowClause) != 0 ||
		sel.HavingClause != nil {
		return nil, -1, false
	}
	if len(sel.FromClause) == 1 {
		if rv := sel.FromClause[0].GetRangeVar(); rv != nil && rv.Relname != "" {
			return []*zpgparse.RangeVar{rv}, 0, true
		}
	}
	if len(sel.LockingClause) == 0 {
		return nil, -1, false
	}
	var rangeVars []*zpgparse.RangeVar
	var collect func(node *zpgparse.Node)
	collect = func(node *zpgparse.Node) {
		if node == nil {
			return
		}
		if rv := node.GetRangeVar(); rv != nil && rv.Relname != "" {
			rangeVars = append(rangeVars, rv)
			return
		}
		if join := node.GetJoinExpr(); join != nil {
			collect(join.Larg)
			collect(join.Rarg)
		}
	}
	for _, item := range sel.FromClause {
		collect(item)
	}
	if len(rangeVars) == 0 {
		return nil, -1, false
	}
	matchedIdx := -1
	for _, lockNode := range sel.LockingClause {
		clause := lockNode.GetLockingClause()
		if clause == nil || len(clause.LockedRels) == 0 {
			return nil, -1, false
		}
		for _, lockedNode := range clause.LockedRels {
			locked := lockedNode.GetRangeVar()
			if locked == nil || locked.Relname == "" || locked.Catalogname != "" {
				return nil, -1, false
			}
			found := -1
			for i, rv := range rangeVars {
				effective := rv.Relname
				hasAlias := rv.Alias != nil && rv.Alias.Aliasname != ""
				if hasAlias {
					effective = rv.Alias.Aliasname
				}
				if !strings.EqualFold(effective, locked.Relname) {
					continue
				}
				if locked.Schemaname != "" && (hasAlias || !strings.EqualFold(rv.Schemaname, locked.Schemaname)) {
					continue
				}
				if found >= 0 {
					return nil, -1, false
				}
				found = i
			}
			if found < 0 || (matchedIdx >= 0 && matchedIdx != found) {
				return nil, -1, false
			}
			matchedIdx = found
		}
	}
	if matchedIdx < 0 {
		return nil, -1, false
	}
	return rangeVars, matchedIdx, true
}
