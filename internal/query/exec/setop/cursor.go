package setop

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/exec/rowstore"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
	"github.com/zeebo/xxh3"
)

const (
	maxRootPartitionFanout = 16
	maxSubPartitionFanout  = 8
)

type group struct {
	key    string
	row    []model.Value
	counts [2]uint64
}

type pendingPartition struct {
	spool *rowstore.Spool
	depth int
}

func groupBaseOverhead(columns int) uint64 {
	return uint64(unsafe.Sizeof(group{})) + 96 + uint64(columns)*uint64(unsafe.Sizeof(model.Value{}))
}

func partitionHash(key []byte, depth int) uint64 {
	if depth <= 0 {
		return xxh3.Hash(key)
	}
	return xxh3.HashSeed(key, uint64(depth)*0x9e3779b97f4a7c15)
}

type cursor struct {
	options        Options
	inputs         [2]storage.BatchCursor
	ctx            context.Context
	cancel         context.CancelFunc
	stopQuery      func() bool
	claim          columnar.Allocation
	builder        *columnar.Builder
	layouts        []model.TypeLayout
	keyLayout      []storage.KeyColumn
	orderLayout    []storage.KeyColumn
	row            []model.Value
	keyValues      []model.Value
	pending        []model.Value
	lastKey        []byte
	lastOrder      []byte
	haveOrder      bool
	lookup         map[string]*group
	groups         []*group
	groupIndex     int
	minGroupBytes  uint64
	usedGroupBytes uint64
	fixedWork      uint64
	spoolWork      uint64
	baseClaim      uint64
	maxClaim       uint64
	claimed        uint64
	repeats        uint64
	metadata       uint64
	spillBytes     uint64
	partition      *rowstore.Spool
	partDepth      int
	pendingParts   []pendingPartition
	reader         *rowstore.Reader
	batch          columnar.Batch
	lane           int
	side           int
	inputsConsumed bool
	initialized    bool
	exhausted      bool
	closed         bool
	closeErr       error
}

func (c *cursor) effectiveMaxRecordBytes() uint64 {
	return max(c.options.MaxRecordBytes, c.options.MaxLargeRecordBytes)
}

func (c *cursor) effectiveDecodeBytes() uint64 {
	return max(c.options.MaxRecordBytes*8, c.options.MaxLargeRecordBytes)
}

func (c *cursor) unionAll() bool {
	return c.options.Mode == Binary && c.options.Kind == ir.Union && c.options.All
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

func (c *cursor) inputRow(ctx context.Context) ([]model.Value, error) {
	if c.reader != nil {
		_, row, err := c.reader.NextRow(ctx)
		return row, err
	}
	for c.lane >= c.batch.Rows() {
		if err := c.check(ctx); err != nil {
			return nil, err
		}
		if c.side >= len(c.inputs) || c.inputs[c.side] == nil {
			return nil, io.EOF
		}
		c.batch.Reset()
		c.batch.MaxRows = c.options.BatchRows
		err := c.inputs[c.side].Next(ctx, &c.batch)
		if err == io.EOF {
			input := c.inputs[c.side]
			c.inputs[c.side] = nil
			c.batch.Reset()
			c.lane = 0
			c.side++
			if err := input.Close(); err != nil {
				return nil, err
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := c.batch.Validate(c.options.BatchRows); err != nil {
			return nil, err
		}
		if len(c.batch.Columns) != len(c.options.Layouts) {
			return nil, columnar.ErrValueLayout
		}
		for i, layout := range c.options.Layouts {
			if !c.batch.Columns[i].MatchesLayout(layout) {
				return nil, columnar.ErrValueLayout
			}
		}
		c.lane = 0
	}
	clear(c.row)
	remaining := c.effectiveDecodeBytes()
	for i := range c.options.Layouts {
		value, used, err := columnar.CopyValue(ctx, &c.batch.Columns[i], c.batch.Lane(c.lane), remaining)
		if err != nil {
			return nil, err
		}
		c.row[i], remaining = value, remaining-used
	}
	c.row[len(c.options.Layouts)] = model.Int64Val(int64(c.side))
	c.lane++
	return c.row, nil
}

func (c *cursor) key(ctx context.Context, row []model.Value) ([]byte, error) {
	for i, col := range c.options.DistinctColumns {
		c.keyValues[i] = row[col]
	}
	return c.options.Encoder.EncodePrefix(ctx, c.keyLayout, c.keyValues[:len(c.keyLayout)], c.effectiveMaxRecordBytes())
}

func (c *cursor) newGroup(ctx context.Context, key []byte, row []model.Value) (*group, uint64, error) {
	g := &group{key: string(key), row: make([]model.Value, len(c.options.Layouts))}
	remaining := c.effectiveDecodeBytes()
	var copied uint64
	for i := range g.row {
		value, used, err := model.CopyValue(ctx, row[i], remaining)
		if err != nil {
			return nil, 0, err
		}
		g.row[i], remaining = value, remaining-used
		copied += used
	}
	return g, c.minGroupBytes + uint64(len(key)) + copied, nil
}

func (c *cursor) partitionFanout() int {
	capFanout := maxRootPartitionFanout
	if c.partDepth > 0 {
		capFanout = maxSubPartitionFanout
	}
	usedByPending := uint64(len(c.pendingParts)) * c.metadata
	if c.partition != nil {
		usedByPending += c.metadata + c.options.MaxRecordBytes*9 + 8192
	}
	overhead := c.fixedWork + usedByPending + c.options.PartitionMemoryBytes
	if c.options.WorkBytes <= overhead || c.spoolWork == 0 {
		return 1
	}
	fanout := int((c.options.WorkBytes - overhead) / c.spoolWork)
	if fanout < 1 {
		return 1
	}
	return min(fanout, capFanout)
}

func (c *cursor) newPartitionSpool(ctx context.Context, fanout int) (*rowstore.Spool, error) {
	if c.spillBytes >= c.options.MaxSpillBytes {
		return nil, resource("set operation deferred byte limit", nil)
	}
	var mem uint64
	if c.options.PartitionMemoryBytes > 0 {
		divisor := uint64(fanout + len(c.pendingParts) + 1)
		mem = c.options.PartitionMemoryBytes / divisor
	}
	return rowstore.New(ctx, c.options.Query, c.layouts, rowstore.Limits{
		MemoryBytes:         mem,
		MaxBytes:            c.options.MaxSpillBytes - c.spillBytes,
		MaxRows:             math.MaxInt64,
		MaxRecordBytes:      c.options.MaxRecordBytes,
		MaxLargeRecordBytes: c.options.MaxLargeRecordBytes,
		MetadataBytes:       c.metadata,
		DecodeBytes:         c.options.MaxRecordBytes * 8,
		MaxReaders:          1,
	})
}

func (c *cursor) foldSpool(ctx context.Context, src, dst *rowstore.Spool, extraRow []model.Value) (err error) {
	srcBytes := src.Bytes()
	dstBefore := dst.Bytes()
	if err = src.Seal(ctx); err != nil {
		return errors.Join(err, src.Close())
	}
	r, err := src.Reader(ctx)
	if err != nil {
		return errors.Join(err, src.Close())
	}
	defer func() {
		if r != nil {
			err = errors.Join(err, r.Close())
		}
		err = errors.Join(err, src.Close())
	}()
	for {
		if err = c.check(ctx); err != nil {
			return err
		}
		_, row, readErr := r.NextRow(ctx)
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
		if _, err = dst.AppendRow(ctx, row); err != nil {
			return err
		}
	}
	closeReaderErr := r.Close()
	r = nil
	if closeReaderErr != nil {
		return closeReaderErr
	}
	if _, err = dst.AppendRow(ctx, extraRow); err != nil {
		return err
	}
	added := dst.Bytes() - dstBefore
	if added > srcBytes {
		c.spillBytes += added - srcBytes
	}
	if c.spillBytes > c.options.MaxSpillBytes {
		return resource("set operation deferred byte limit", nil)
	}
	return nil
}

func (c *cursor) loadPartition(ctx context.Context) (err error) {
	if c.inputsConsumed {
		if len(c.pendingParts) == 0 {
			c.exhausted = true
			return nil
		}
		last := len(c.pendingParts) - 1
		next := c.pendingParts[last]
		c.pendingParts[last] = pendingPartition{}
		c.pendingParts = c.pendingParts[:last]
		if next.depth >= c.options.MaxPasses {
			return errors.Join(resource("set operation deferred pass limit", nil), next.spool.Close())
		}
		c.partition = next.spool
		c.partDepth = next.depth
	} else {
		c.partDepth = 0
	}
	clear(c.lookup)
	clear(c.groups)
	c.groups = c.groups[:0]
	c.groupIndex = 0
	c.usedGroupBytes = 0
	if c.claimed > c.baseClaim {
		if err = c.claim.Resize(c.baseClaim); err != nil {
			return err
		}
		c.claimed = c.baseClaim
	}
	if c.partition != nil {
		c.reader, err = c.partition.Reader(ctx)
		if err != nil {
			return err
		}
	}

	fanout := c.partitionFanout()
	var (
		children    []*rowstore.Spool
		bucketMap   []int
		openBuckets []int
		spillGuard  *runtime.Spill
	)
	defer func() {
		if spillGuard != nil {
			err = errors.Join(err, spillGuard.Close(), spillGuard.WaitClosed())
		}
		for _, sp := range children {
			if sp != nil {
				err = errors.Join(err, sp.Close())
			}
		}
	}()

	deferRow := func(key []byte, row []model.Value) error {
		if c.spillBytes >= c.options.MaxSpillBytes {
			return resource("set operation deferred byte limit", nil)
		}
		if children == nil {
			children = make([]*rowstore.Spool, fanout)
			bucketMap = make([]int, fanout)
			for i := range bucketMap {
				bucketMap[i] = -1
			}
		}
		bucket := int(partitionHash(key, c.partDepth) % uint64(fanout))
		target := bucketMap[bucket]
		if target < 0 {
			canOpenNew := true
			// Keep 1 spare file slot whenever opening >= 2 child spools so the
			// next recursion depth can always open at least one spill file.
			if len(openBuckets) >= 1 && spillGuard == nil {
				guard, guardErr := c.options.Query.NewSpill(ctx)
				if guardErr == nil {
					spillGuard = guard
				} else if errors.Is(guardErr, runtime.ErrBudget) {
					canOpenNew = false
				} else if !errors.Is(guardErr, runtime.ErrSpillDisabled) {
					return guardErr
				}
			}
			if canOpenNew {
				sp, spErr := c.newPartitionSpool(ctx, fanout)
				if spErr == nil {
					before := sp.Bytes()
					_, appendErr := sp.AppendRow(ctx, row)
					if appendErr == nil {
						c.spillBytes += sp.Bytes() - before
						if c.spillBytes > c.options.MaxSpillBytes {
							return errors.Join(resource("set operation deferred byte limit", nil), sp.Close())
						}
						children[bucket] = sp
						bucketMap[bucket] = bucket
						openBuckets = append(openBuckets, bucket)
						return nil
					}
					closeErr := sp.Close()
					if errors.Is(appendErr, runtime.ErrBudget) && len(openBuckets) > 0 && closeErr == nil {
						canOpenNew = false
					} else {
						return errors.Join(appendErr, closeErr)
					}
				} else if errors.Is(spErr, runtime.ErrBudget) && len(openBuckets) > 0 {
					canOpenNew = false
				} else {
					return spErr
				}
			}
			if !canOpenNew {
				target = openBuckets[bucket%len(openBuckets)]
				bucketMap[bucket] = target
			}
		}
		sp := children[target]
		before := sp.Bytes()
		_, appendErr := sp.AppendRow(ctx, row)
		if appendErr != nil {
			if errors.Is(appendErr, runtime.ErrBudget) && !sp.Spilled() && c.options.PartitionMemoryBytes > 0 && len(openBuckets) > 1 {
				dest := -1
				for _, b := range openBuckets {
					if b != target && children[b].Spilled() {
						dest = b
						break
					}
				}
				if dest < 0 {
					for _, b := range openBuckets {
						if b != target {
							dest = b
							break
						}
					}
				}
				if dest >= 0 {
					children[target] = nil
					if foldErr := c.foldSpool(ctx, sp, children[dest], row); foldErr != nil {
						return foldErr
					}
					for i, mapped := range bucketMap {
						if mapped == target {
							bucketMap[i] = dest
						}
					}
					for i, b := range openBuckets {
						if b == target {
							openBuckets = append(openBuckets[:i], openBuckets[i+1:]...)
							break
						}
					}
					return nil
				}
			}
			return appendErr
		}
		c.spillBytes += sp.Bytes() - before
		if c.spillBytes > c.options.MaxSpillBytes {
			return resource("set operation deferred byte limit", nil)
		}
		return nil
	}

	for {
		if err = c.check(ctx); err != nil {
			return err
		}
		row, readErr := c.inputRow(ctx)
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
		key, keyErr := c.key(ctx, row)
		if keyErr != nil {
			return keyErr
		}
		g, ok := c.lookup[string(key)]
		if !ok {
			minNew := c.minGroupBytes + uint64(len(key))
			if len(c.groups) > 0 && (minNew > c.options.GroupBytes || c.usedGroupBytes > c.options.GroupBytes-minNew) {
				if err = deferRow(key, row); err != nil {
					return err
				}
				continue
			}
			var gBytes uint64
			g, gBytes, err = c.newGroup(ctx, key, row)
			if err != nil {
				return err
			}
			if len(c.groups) > 0 && (gBytes > c.options.GroupBytes || c.usedGroupBytes > c.options.GroupBytes-gBytes) {
				if err = deferRow(key, row); err != nil {
					return err
				}
				continue
			}
			var need uint64
			if len(c.groups) == 0 && gBytes > c.options.GroupBytes {
				if c.options.MaxLargeRecordBytes == 0 {
					return resource("set operation group exceeds workspace", nil)
				}
				need = c.baseClaim + gBytes
			} else {
				need = min(c.maxClaim, c.baseClaim+c.usedGroupBytes+gBytes)
			}
			if need > c.claimed {
				if resizeErr := c.claim.Resize(need); resizeErr != nil {
					if errors.Is(resizeErr, runtime.ErrBudget) && len(c.groups) > 0 {
						if err = deferRow(key, row); err != nil {
							return err
						}
						continue
					}
					return resizeErr
				}
				c.claimed = need
			}
			c.lookup[g.key] = g
			c.groups = append(c.groups, g)
			c.usedGroupBytes += gBytes
		}
		side := row[len(c.options.Layouts)].IntVal
		if side < 0 || side > 1 {
			return columnar.ErrValueLayout
		}
		if g.counts[side] == math.MaxUint64 {
			return ErrMultiplicityOverflow
		}
		g.counts[side]++
	}
	if !c.inputsConsumed {
		c.inputsConsumed = true
	}
	if c.reader != nil {
		closeErr := c.reader.Close()
		c.reader = nil
		if closeErr != nil {
			return closeErr
		}
	}
	if c.partition != nil {
		closeErr := c.partition.Close()
		c.partition = nil
		if closeErr != nil {
			return closeErr
		}
	}
	clear(c.row)
	clear(c.keyValues)
	if spillGuard != nil {
		guard := spillGuard
		spillGuard = nil
		if guardErr := errors.Join(guard.Close(), guard.WaitClosed()); guardErr != nil {
			return guardErr
		}
	}
	for i := len(openBuckets) - 1; i >= 0; i-- {
		b := openBuckets[i]
		sp := children[b]
		if sp == nil {
			continue
		}
		if err = sp.Seal(ctx); err != nil {
			return err
		}
		children[b] = nil
		c.pendingParts = append(c.pendingParts, pendingPartition{spool: sp, depth: c.partDepth + 1})
	}
	if len(c.pendingParts) == 0 {
		c.exhausted = true
	}
	return nil
}

func (c *cursor) multiplicity(g *group) uint64 {
	left, right := g.counts[0], g.counts[1]
	if c.options.Mode == Distinct || c.options.Kind == ir.Union {
		return 1
	}
	if c.options.Kind == ir.Intersect {
		if c.options.All {
			return min(left, right)
		}
		if left > 0 && right > 0 {
			return 1
		}
		return 0
	}
	if c.options.All {
		if left > right {
			return left - right
		}
		return 0
	}
	if left > 0 && right == 0 {
		return 1
	}
	return 0
}

func (c *cursor) nextHash(ctx context.Context) ([]model.Value, error) {
	for {
		if err := c.check(ctx); err != nil {
			return nil, err
		}
		if c.repeats > 0 {
			c.repeats--
			return c.groups[c.groupIndex-1].row, nil
		}
		if c.groupIndex < len(c.groups) {
			g := c.groups[c.groupIndex]
			c.groupIndex++
			c.repeats = c.multiplicity(g)
			continue
		}
		if c.exhausted {
			return nil, io.EOF
		}
		if err := c.loadPartition(ctx); err != nil {
			return nil, err
		}
	}
}

func (c *cursor) nextOrdered(ctx context.Context) ([]model.Value, error) {
	for {
		if err := c.check(ctx); err != nil {
			return nil, err
		}
		row, err := c.inputRow(ctx)
		if err != nil {
			return nil, err
		}
		for i, key := range c.options.OrderedInput {
			c.keyValues[i] = row[key.Column]
		}
		order, err := c.options.Encoder.EncodePrefix(ctx, c.orderLayout, c.keyValues[:len(c.orderLayout)], c.effectiveMaxRecordBytes())
		if err != nil {
			return nil, err
		}
		if c.haveOrder && bytes.Compare(order, c.lastOrder) < 0 {
			return nil, ErrInputOrder
		}
		key, err := c.key(ctx, row)
		if err != nil {
			return nil, err
		}
		same := c.haveOrder && bytes.Equal(key, c.lastKey)
		c.lastOrder, c.lastKey, c.haveOrder = order, key, true
		if !same {
			return row[:len(c.options.Layouts)], nil
		}
	}
}

func (c *cursor) Next(ctx context.Context, out *columnar.Batch) (err error) {
	if c.closed {
		return runtime.ErrClosed
	}
	if out == nil || out.MaxRows < 0 {
		return errors.Join(columnar.ErrInvalidBatch, c.Close())
	}
	out.Reset()
	defer func() {
		if err != nil && err != io.EOF {
			if errors.Is(err, columnar.ErrBatchBudget) || errors.Is(err, model.ErrValueBudget) || errors.Is(err, storage.ErrDecodeBudget) || errors.Is(err, io.ErrShortWrite) {
				err = resource("set operation row exceeds resource limit", err)
			}
			err = errors.Join(err, c.Close())
		}
	}()
	if err := c.check(ctx); err != nil {
		return err
	}
	callCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer func() { stop(); cancel() }()
	if !c.initialized {
		if c.options.Mode != DistinctOn && !c.unionAll() {
			if err := c.loadPartition(callCtx); err != nil {
				return err
			}
		}
		c.initialized = true
	}
	c.builder.Reset()
	limit := c.options.BatchRows
	if out.MaxRows > 0 {
		limit = min(limit, out.MaxRows)
	}
	for c.builder.Rows() < limit {
		if err := c.check(callCtx); err != nil {
			return err
		}
		if c.pending == nil {
			var row []model.Value
			var err error
			switch {
			case c.unionAll():
				row, err = c.inputRow(callCtx)
				if err == nil {
					row = row[:len(c.options.Layouts)]
				}
			case c.options.Mode == DistinctOn:
				row, err = c.nextOrdered(callCtx)
			default:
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
	return c.builder.Publish(out)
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
	for i, input := range c.inputs {
		if input != nil {
			c.closeErr = errors.Join(c.closeErr, input.Close())
			c.inputs[i] = nil
		}
	}
	if c.reader != nil {
		c.closeErr = errors.Join(c.closeErr, c.reader.Close())
		c.reader = nil
	}
	if c.partition != nil {
		c.closeErr = errors.Join(c.closeErr, c.partition.Close())
		c.partition = nil
	}
	for i := range c.pendingParts {
		if c.pendingParts[i].spool != nil {
			c.closeErr = errors.Join(c.closeErr, c.pendingParts[i].spool.Close())
			c.pendingParts[i].spool = nil
		}
	}
	c.pendingParts = nil
	if c.builder != nil {
		c.closeErr = errors.Join(c.closeErr, c.builder.Close())
		c.builder = nil
	}
	c.batch.Reset()
	c.lookup, c.groups = nil, nil
	c.layouts, c.keyLayout, c.orderLayout = nil, nil, nil
	c.row, c.keyValues, c.pending = nil, nil, nil
	c.lastKey, c.lastOrder = nil, nil
	c.options.Layouts, c.options.DistinctColumns, c.options.OrderedInput = nil, nil, nil
	if c.claim != nil {
		c.claim.Release()
		c.claim = nil
	}
	return c.closeErr
}
