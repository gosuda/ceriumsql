package aggregate

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"

	"github.com/zeebo/xxh3"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/exec/rowstore"
)

const (
	maxHashSpillFanout = 8
	maxHashSpillDepth  = 4
)

type hashPartition struct {
	spool *rowstore.Spool
	depth int
}

func hashPartitionBucket(key []byte, depth, fanout int) int {
	var h uint64
	if depth <= 0 {
		h = xxh3.Hash(key)
	} else {
		h = xxh3.HashSeed(key, uint64(depth)*0x9e3779b97f4a7c15)
	}
	return int(h % uint64(fanout))
}

type cursor struct {
	options           Options
	input             storage.BatchCursor
	ctx               context.Context
	cancel            context.CancelFunc
	stopQuery         func() bool
	claim             columnar.Allocation
	builder           *columnar.Builder
	layouts           []model.TypeLayout
	calls             []compiledCall
	groupKey          []storage.KeyColumn
	keyValues         []model.Value
	row               []model.Value
	output            []model.Value
	pending           []model.Value
	lookup            map[string]*group
	groups            []*group
	ordered           *group
	groupIndex        int
	perGroup          uint64
	groupFixedBytes   uint64
	groupReserveBytes uint64
	usedGroupBytes    uint64
	baseClaim         uint64
	maxClaim          uint64
	claimed           uint64
	metadata          uint64
	sortWork          uint64
	sortBatchBytes    uint64
	hasDistinct       bool
	hasNumeric        bool
	hasOrder          bool
	hasOrderedSet     bool
	sourceOrdinal     int
	orderTag          int
	numericAdd        builtin.Callable
	numericDivide     builtin.Callable
	numericTypmod     builtin.Callable
	intervalSubtract  builtin.Callable
	intervalMultiply  builtin.Callable
	intervalAdd       builtin.Callable
	// directValues and arguments are per-row scratch reused across the whole scan;
	// their width is the plan's widest compiled call, so no call allocates per row.
	directValues  []model.Value
	arguments     []model.Value
	partition     *rowstore.Spool
	partitioned   *partitionedState
	deferred      *rowstore.Spool
	spillBuckets  []*rowstore.Spool
	spillSpools   []*rowstore.Spool
	spillGuard    *runtime.Spill
	pendingSpills []hashPartition
	reader        *rowstore.Reader
	batch         columnar.Batch
	lane          int
	maxSpillDepth int
	spillDepth    int
	spillFanout   int
	initialized   bool
	exhausted     bool
	globalEmitted bool
	closed        bool
	closeErr      error
}

// New validates all calls without pulling input. If OwnDirectEvaluators is set,
// evaluator ownership transfers on every outcome. Next and Close are serialized
// by the caller; returned batches are borrowed until either method is called.
func New(ctx context.Context, input storage.BatchCursor, options Options) (storage.BatchCursor, error) {
	c := &cursor{input: input, options: options, sourceOrdinal: -1, orderTag: -1}
	if err := c.configure(ctx); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	return c, nil
}

func closeDirectEvaluators(calls []Call) error {
	var err error
	for _, call := range calls {
		if call.DirectEvaluator != nil {
			err = errors.Join(err, call.DirectEvaluator.Close())
		}
	}
	return err
}

func (c *cursor) check(ctx context.Context) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if c.ctx != nil {
		if err := context.Cause(c.ctx); err != nil {
			return err
		}
	}
	if c.options.Query != nil {
		return context.Cause(c.options.Query.Context())
	}
	return nil
}

func (c *cursor) newSpool(ctx context.Context, layouts []model.TypeLayout, memory bool) (*rowstore.Spool, error) {
	memoryBytes := uint64(0)
	if memory {
		memoryBytes = c.options.PartitionMemoryBytes
	}
	return rowstore.New(ctx, c.options.Query, layouts, rowstore.Limits{MemoryBytes: memoryBytes, MaxBytes: math.MaxInt, MaxRows: math.MaxInt64, MaxRecordBytes: c.options.MaxRecordBytes, MetadataBytes: c.metadata, DecodeBytes: c.options.MaxRecordBytes * 8, MaxReaders: 1})
}

func (c *cursor) groupBytes(ctx context.Context, row []model.Value) ([]byte, error) {
	for i, column := range c.options.GroupColumns {
		c.keyValues[i] = row[column]
	}
	key, err := c.options.Encoder.EncodePrefix(ctx, c.groupKey, c.keyValues[:len(c.groupKey)], c.options.MaxRecordBytes)
	if err != nil {
		return nil, err
	}
	if s := c.partitioned; s != nil {
		if uint64(cap(key)) > c.options.MaxRecordBytes {
			return nil, resource("aggregate grouping key exceeds resource limit", nil)
		}
		if s.input.reuseGroupKey && !s.input.closed && c.reader == nil {
			if err := s.validateGroup(ctx, c.options.Encoder, c.keyValues, key, c.options.MaxRecordBytes); err != nil {
				return nil, err
			}
		}
	}
	return key, nil
}

func (c *cursor) inputRow(ctx context.Context) ([]model.Value, error) {
	if c.reader != nil {
		_, row, err := c.reader.NextRow(ctx)
		return row, err
	}
	for c.lane >= c.batch.Rows() {
		if err := c.check(ctx); err != nil {
			return nil, err
		}
		c.batch.Reset()
		c.batch.MaxRows = c.options.BatchRows
		if err := c.input.Next(ctx, &c.batch); err != nil {
			return nil, err
		}
		if err := c.batch.Validate(max(c.batch.Length, c.options.BatchRows)); err != nil {
			return nil, err
		}
		if c.batch.Rows() > c.options.BatchRows {
			return nil, columnar.ErrInvalidBatch
		}
		if len(c.batch.Columns) != len(c.layouts) {
			return nil, columnar.ErrValueLayout
		}
		for i := range c.layouts {
			if !c.batch.Columns[i].MatchesLayout(c.layouts[i]) {
				return nil, columnar.ErrValueLayout
			}
		}
		c.lane = 0
	}
	remaining := c.options.MaxRecordBytes * 8
	for i := range c.layouts {
		value, used, err := columnar.CopyValue(ctx, &c.batch.Columns[i], c.batch.Lane(c.lane), remaining)
		if err != nil {
			return nil, err
		}
		c.row[i], remaining = value, remaining-used
	}
	c.lane++
	return c.row[:len(c.layouts)], nil
}

func (c *cursor) initialize(ctx context.Context) error {
	if c.hasOrder && c.hasDistinct {
		if err := c.preserveSourceOrder(ctx); err != nil {
			return err
		}
	}
	if c.hasDistinct {
		if err := c.prepareDistinct(ctx); err != nil {
			return err
		}
	}
	if c.hasOrder {
		if err := c.prepareOrder(ctx); err != nil {
			return err
		}
		c.initialized = true
		return nil
	}
	if c.options.OrderedGroups {
		if c.partition != nil {
			var err error
			c.reader, err = c.partition.Reader(ctx)
			if err != nil {
				return err
			}
		}
		c.initialized = true
		return nil
	}
	c.initialized = true
	return c.loadPartition(ctx)
}

func (c *cursor) groupValuesBytes(ctx context.Context, row []model.Value) (uint64, error) {
	remaining := c.options.MaxRecordBytes * 8
	var total uint64
	for _, column := range c.options.GroupColumns {
		used, err := model.ValueBytes(ctx, row[column], remaining)
		if err != nil {
			return 0, err
		}
		total += used
		remaining -= used
	}
	return total, nil
}

func (c *cursor) ensureGroupClaim() error {
	if c.options.OrderedGroups {
		return nil
	}
	if c.usedGroupBytes > c.options.GroupBytes && len(c.groups) > 1 {
		return resource("aggregate group state exceeds group workspace", nil)
	}
	need := c.baseClaim + c.usedGroupBytes
	if need > c.maxClaim {
		return resource("aggregate group state exceeds work limit", nil)
	}
	if need <= c.claimed {
		return nil
	}
	chunk := min(uint64(64<<10), max(c.options.GroupBytes/8, 4096))
	target := min(c.maxClaim, max(need, c.claimed+chunk))
	err := c.claim.Resize(target)
	if errors.Is(err, runtime.ErrBudget) && target > need {
		target = need
		err = c.claim.Resize(target)
	}
	if err != nil {
		return err
	}
	c.claimed = target
	return nil
}

func (c *cursor) adjustGroupBytes(g *group, oldBytes, newBytes uint64) {
	if newBytes >= oldBytes {
		delta := newBytes - oldBytes
		g.bytes += delta
		if !c.options.OrderedGroups {
			c.usedGroupBytes += delta
		}
		return
	}
	delta := oldBytes - newBytes
	if delta > g.bytes {
		g.bytes = 0
	} else {
		g.bytes -= delta
	}
	if !c.options.OrderedGroups {
		if delta > c.usedGroupBytes {
			c.usedGroupBytes = 0
		} else {
			c.usedGroupBytes -= delta
		}
	}
}

func (c *cursor) releaseSpillGuard() error {
	if c.spillGuard == nil {
		return nil
	}
	guard := c.spillGuard
	c.spillGuard = nil
	return errors.Join(guard.Close(), guard.WaitClosed())
}

func (c *cursor) spillRow(ctx context.Context, key []byte, row []model.Value) error {
	if c.spillDepth >= c.maxSpillDepth {
		return resource("aggregate deferred partition limit", nil)
	}
	if c.spillBuckets == nil {
		c.spillBuckets = make([]*rowstore.Spool, c.spillFanout)
	}
	bucket := hashPartitionBucket(key, c.spillDepth, c.spillFanout)
	spool := c.spillBuckets[bucket]
	if spool == nil {
		// Before opening a 2nd spill file at a depth whose children may still
		// need to spill, reserve one spare spill file slot so child passes
		// never deadlock against QueryConfig.MaxFiles.
		if len(c.spillSpools) == 1 && c.spillGuard == nil && c.spillDepth+1 < c.maxSpillDepth {
			guard, guardErr := c.options.Query.NewSpill(ctx)
			if guardErr == nil {
				c.spillGuard = guard
			} else if errors.Is(guardErr, runtime.ErrBudget) && !errors.Is(guardErr, runtime.ErrSpillDisabled) {
				target := c.spillSpools[0]
				c.spillBuckets[bucket] = target
				_, err := target.AppendRow(ctx, row)
				return err
			} else {
				return guardErr
			}
		}
		sp, err := c.newSpool(ctx, c.layouts, false)
		if err == nil {
			_, err = sp.AppendRow(ctx, row)
			if err == nil {
				c.spillSpools = append(c.spillSpools, sp)
				c.spillBuckets[bucket] = sp
				return nil
			}
			if closeErr := sp.Close(); closeErr != nil {
				return errors.Join(err, closeErr)
			}
		}
		// Under tight file or work-memory limits, fold additional buckets onto
		// already-open spill spools instead of failing admission, while still
		// surfacing spill-disabled and spill-byte quota failures.
		if errors.Is(err, runtime.ErrBudget) && !errors.Is(err, runtime.ErrSpillDisabled) && len(c.spillSpools) > 0 {
			target := c.spillSpools[bucket%len(c.spillSpools)]
			c.spillBuckets[bucket] = target
			_, err = target.AppendRow(ctx, row)
			return err
		}
		return err
	}
	_, err := spool.AppendRow(ctx, row)
	return err
}

func (c *cursor) partitionRow(ctx context.Context, row []model.Value) error {
	key, err := c.groupBytes(ctx, row)
	if err != nil {
		return err
	}
	if g, ok := c.lookup[string(key)]; ok {
		return c.accumulate(ctx, g, row)
	}
	valueBytes, err := c.groupValuesBytes(ctx, row)
	if err != nil {
		return err
	}
	groupBytes := c.groupFixedBytes + uint64(len(key)) + valueBytes + c.groupReserveBytes
	need := c.baseClaim + c.usedGroupBytes + groupBytes
	if len(c.groups) > 0 && (c.usedGroupBytes >= c.options.GroupBytes || groupBytes > c.options.GroupBytes-c.usedGroupBytes || need > c.maxClaim) {
		return c.spillRow(ctx, key, row)
	}
	if need > c.maxClaim {
		return resource("aggregate group exceeds work limit", nil)
	}
	if need > c.claimed {
		chunk := min(uint64(64<<10), max(c.options.GroupBytes/8, 4096))
		target := min(c.maxClaim, max(need, c.claimed+chunk))
		resizeErr := c.claim.Resize(target)
		if errors.Is(resizeErr, runtime.ErrBudget) && target > need {
			target = need
			resizeErr = c.claim.Resize(target)
		}
		if resizeErr != nil {
			if errors.Is(resizeErr, runtime.ErrBudget) && len(c.groups) > 0 {
				return c.spillRow(ctx, key, row)
			}
			return resizeErr
		}
		c.claimed = target
	}
	g, err := c.newGroup(ctx, key, row)
	if err != nil {
		return err
	}
	c.lookup[g.key] = g
	c.groups = append(c.groups, g)
	c.usedGroupBytes += g.bytes
	return c.accumulate(ctx, g, row)
}

func (c *cursor) computeSpillFanout() int {
	if c.spillDepth >= maxHashSpillDepth {
		return 1
	}
	fanout := min(c.options.MaxPartitions, maxHashSpillFanout)
	spoolWork := c.metadata + c.options.MaxRecordBytes*9 + 8192
	usedSpoolWork := uint64(len(c.pendingSpills)) * c.metadata
	if c.partition != nil {
		usedSpoolWork += spoolWork
	}
	if c.options.WorkBytes <= c.maxClaim+usedSpoolWork {
		return 1
	}
	byWork := int((c.options.WorkBytes - c.maxClaim - usedSpoolWork) / spoolWork)
	return min(fanout, max(1, byWork))
}

func (c *cursor) loadPartition(ctx context.Context) error {
	for _, g := range c.groups {
		g.clearArrays()
		g.clearJSON()
		g.clearRanges()
		if err := g.closeOrderedSet(); err != nil {
			return err
		}
		if err := g.releaseNumeric(); err != nil {
			return err
		}
	}
	clear(c.lookup)
	clear(c.groups)
	c.groups = c.groups[:0]
	c.groupIndex = 0
	c.usedGroupBytes = 0
	if c.claimed > c.baseClaim {
		if err := c.claim.Resize(c.baseClaim); err != nil {
			return err
		}
		c.claimed = c.baseClaim
	}
	if c.partition == nil && len(c.pendingSpills) > 0 {
		last := len(c.pendingSpills) - 1
		next := c.pendingSpills[last]
		c.pendingSpills[last] = hashPartition{}
		c.pendingSpills = c.pendingSpills[:last]
		c.partition = next.spool
		c.spillDepth = next.depth
	}
	c.spillFanout = c.computeSpillFanout()
	c.spillBuckets = nil
	c.spillSpools = nil
	if c.partition != nil {
		var err error
		c.reader, err = c.partition.Reader(ctx)
		if err != nil {
			return err
		}
	}
	for {
		if err := c.check(ctx); err != nil {
			return err
		}
		row, err := c.inputRow(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err := c.partitionRow(ctx, row); err != nil {
			return err
		}
	}
	if c.input != nil {
		if err := c.input.Close(); err != nil {
			c.input = nil
			return err
		}
		c.input = nil
		c.batch.Reset()
	}
	if c.reader != nil {
		if err := c.reader.Close(); err != nil {
			c.reader = nil
			return err
		}
		c.reader = nil
	}
	if c.partition != nil {
		if err := c.partition.Close(); err != nil {
			c.partition = nil
			return err
		}
		c.partition = nil
	}
	if err := c.releaseSpillGuard(); err != nil {
		return err
	}
	clear(c.row)
	clear(c.keyValues)
	if len(c.spillSpools) > 0 {
		for _, sp := range c.spillSpools {
			if err := sp.Seal(ctx); err != nil {
				return err
			}
		}
		nextDepth := c.spillDepth + 1
		for i := len(c.spillSpools) - 1; i >= 0; i-- {
			c.pendingSpills = append(c.pendingSpills, hashPartition{spool: c.spillSpools[i], depth: nextDepth})
			c.spillSpools[i] = nil
		}
		c.spillSpools = nil
		c.spillBuckets = nil
	}
	c.exhausted = len(c.pendingSpills) == 0
	// Every pass admits at least one complete group, including a skewed hot key;
	// no hash-bit recursion can repeatedly repartition the same hot group.
	if len(c.groups) == 0 && len(c.groupKey) == 0 && !c.globalEmitted {
		g, err := c.newGroup(ctx, nil, nil)
		if err != nil {
			return err
		}
		c.groups = append(c.groups, g)
	}
	c.globalEmitted = true
	return nil
}

func (c *cursor) nextHash(ctx context.Context) ([]model.Value, error) {
	for c.groupIndex == len(c.groups) {
		if c.exhausted {
			return nil, io.EOF
		}
		if err := c.loadPartition(ctx); err != nil {
			return nil, err
		}
	}
	g := c.groups[c.groupIndex]
	c.groupIndex++
	return c.finishRetiredGroup(ctx, g)
}

func (c *cursor) nextOrdered(ctx context.Context) ([]model.Value, error) {
	for !c.exhausted {
		row, err := c.inputRow(ctx)
		if err == io.EOF {
			c.exhausted = true
			if c.ordered != nil {
				g := c.ordered
				c.ordered = nil
				c.globalEmitted = true
				return c.finishRetiredGroup(ctx, g)
			}
			break
		}
		if err != nil {
			return nil, err
		}
		key, err := c.groupBytes(ctx, row)
		if err != nil {
			return nil, err
		}
		if c.ordered == nil {
			c.ordered, err = c.newGroup(ctx, key, row)
			if err != nil {
				return nil, err
			}
		} else if !bytes.Equal(key, []byte(c.ordered.key)) {
			old := c.ordered
			next, err := c.newGroup(ctx, key, row)
			if err != nil {
				return nil, err
			}
			// The successor must become the open group before the retired one is
			// finished; otherwise every following row re-detects the same key
			// transition and re-emits the retired group.
			c.ordered = next
			if err := c.accumulate(ctx, next, row); err != nil {
				old.clearJSON()
				old.clearRanges()
				return nil, errors.Join(err, old.releaseNumeric(), old.closeOrderedSet())
			}
			c.globalEmitted = true
			return c.finishRetiredGroup(ctx, old)
		}
		if err := c.accumulate(ctx, c.ordered, row); err != nil {
			return nil, err
		}
	}
	if !c.globalEmitted && len(c.groupKey) == 0 {
		c.globalEmitted = true
		g, err := c.newGroup(ctx, nil, nil)
		if err != nil {
			return nil, err
		}
		return c.finishRetiredGroup(ctx, g)
	}
	return nil, io.EOF
}

func (c *cursor) finishRetiredGroup(ctx context.Context, g *group) (values []model.Value, err error) {
	defer g.clearJSON()
	defer func() { err = errors.Join(err, g.closeOrderedSet()) }()
	defer g.clearRanges()
	defer func() { err = errors.Join(err, g.releaseNumeric()) }()
	return c.finish(ctx, g)
}

func (c *cursor) finishNext(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	if errors.Is(err, columnar.ErrBatchBudget) || errors.Is(err, model.ErrValueBudget) || errors.Is(err, storage.ErrDecodeBudget) || errors.Is(err, io.ErrShortWrite) {
		err = resource("aggregate row exceeds resource limit", err)
	}
	return errors.Join(err, c.Close())
}

func (c *cursor) Next(ctx context.Context, out *columnar.Batch) (err error) {
	if c.closed {
		return runtime.ErrClosed
	}
	if out == nil || out.MaxRows < 0 {
		return errors.Join(columnar.ErrInvalidBatch, c.Close())
	}
	out.Reset()
	defer func() { err = c.finishNext(err) }()
	if err := c.check(ctx); err != nil {
		return err
	}
	callCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer func() { stop(); cancel() }()
	if !c.initialized {
		if err := c.initialize(callCtx); err != nil {
			return err
		}
	}
	c.builder.Reset()
	limit := c.options.BatchRows
	if out.MaxRows > 0 {
		limit = min(limit, out.MaxRows)
	}
	var partition uint32
	for c.builder.Rows() < limit {
		if err := c.check(callCtx); err != nil {
			return err
		}
		if c.pending == nil {
			var row []model.Value
			var err error
			if c.options.OrderedGroups {
				row, err = c.nextOrdered(callCtx)
			} else {
				row, err = c.nextHash(callCtx)
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			c.pending = row
		}
		if s := c.partitioned; s != nil {
			if c.builder.Rows() > 0 && partition != s.pending {
				break
			}
			partition = s.pending
		}
		if err := c.builder.Append(callCtx, c.pending); err != nil {
			if errors.Is(err, columnar.ErrBatchBudget) && c.builder.Rows() > 0 {
				break
			}
			return err
		}
		c.pending = nil
	}
	if c.builder.Rows() == 0 {
		if err := c.Close(); err != nil {
			return err
		}
		return io.EOF
	}
	if err := c.builder.Publish(out); err != nil {
		return err
	}
	if c.partitioned != nil {
		c.partitioned.published = partition
	}
	return nil
}

func (c *cursor) Close() error {
	if c.closed {
		return c.closeErr
	}
	c.closed = true
	if c.cancel != nil {
		c.cancel()
	}
	if c.stopQuery != nil {
		c.stopQuery()
	}
	if c.input != nil {
		c.closeErr = errors.Join(c.closeErr, c.input.Close())
		c.input = nil
	}
	if c.reader != nil {
		c.closeErr = errors.Join(c.closeErr, c.reader.Close())
		c.reader = nil
	}
	if c.partition != nil {
		c.closeErr = errors.Join(c.closeErr, c.partition.Close())
		c.partition = nil
	}
	if c.deferred != nil {
		c.closeErr = errors.Join(c.closeErr, c.deferred.Close())
		c.deferred = nil
	}
	c.closeErr = errors.Join(c.closeErr, c.releaseSpillGuard())
	for i, sp := range c.spillSpools {
		if sp != nil {
			c.closeErr = errors.Join(c.closeErr, sp.Close())
			c.spillSpools[i] = nil
		}
	}
	c.spillSpools = nil
	c.spillBuckets = nil
	for i := range c.pendingSpills {
		if c.pendingSpills[i].spool != nil {
			c.closeErr = errors.Join(c.closeErr, c.pendingSpills[i].spool.Close())
			c.pendingSpills[i].spool = nil
		}
	}
	c.pendingSpills = nil
	if c.builder != nil {
		c.closeErr = errors.Join(c.closeErr, c.builder.Close())
		c.builder = nil
	}
	c.batch.Reset()
	for _, g := range c.groups {
		g.clearArrays()
		g.clearJSON()
		g.clearRanges()
		c.closeErr = errors.Join(c.closeErr, g.closeOrderedSet())
		c.closeErr = errors.Join(c.closeErr, g.releaseNumeric())
	}
	if c.ordered != nil {
		c.ordered.clearArrays()
		c.ordered.clearJSON()
		c.ordered.clearRanges()
		c.closeErr = errors.Join(c.closeErr, c.ordered.closeOrderedSet())
		c.closeErr = errors.Join(c.closeErr, c.ordered.releaseNumeric())
	}
	if c.options.OwnDirectEvaluators {
		if c.options.Calls != nil {
			c.closeErr = errors.Join(c.closeErr, closeDirectEvaluators(c.options.Calls))
		} else {
			for _, call := range c.calls {
				if call.directEvaluator != nil {
					c.closeErr = errors.Join(c.closeErr, call.directEvaluator.Close())
				}
			}
		}
	}
	c.lookup, c.groups, c.ordered = nil, nil, nil
	c.layouts, c.calls, c.groupKey = nil, nil, nil
	c.options.InputLayouts, c.options.OutputLayouts, c.options.GroupColumns, c.options.DirectGroupColumns, c.options.Calls = nil, nil, nil, nil, nil
	c.options.DirectGroupCount = 0
	c.options.Builtin = builtin.ResolveOptions{}
	if c.claim != nil {
		c.claim.Release()
		c.claim = nil
	}
	if s := c.partitioned; s != nil {
		if s.input.source != nil {
			c.closeErr = errors.Join(c.closeErr, s.input.Close())
		}
		s.indices, s.layout, s.values = nil, nil, nil
		s.input.owner = nil
		if s.claim != nil {
			s.claim.Release()
			s.claim = nil
		}
	}
	return c.closeErr
}
