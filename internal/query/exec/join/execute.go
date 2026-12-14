package join

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/exec/distinctset"
	"github.com/gosuda/supersql-alpha/internal/query/exec/expr"
	"github.com/gosuda/supersql-alpha/internal/query/exec/rowstore"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
	"github.com/zeebo/xxh3"
)

func partitionHash(key []byte, depth int) uint64 {
	if depth <= 1 {
		return xxh3.Hash(key)
	}
	return xxh3.HashSeed(key, uint64(depth)*0x9e3779b97f4a7c15)
}

func (c *cursor) initialize(ctx context.Context) error {
	if c.options.Kind == ir.MarkJoin {
		return c.initializeMark(ctx)
	}
	if c.partitioned == nil && len(c.options.Keys) > 0 && c.options.MemoryBytes > 0 && c.hashBytes > 0 {
		return c.initializeInMemory(ctx)
	}
	return c.initializePartitioned(ctx)
}

func (c *cursor) initializePartitioned(ctx context.Context) error {
	for i := range c.partitions {
		p := &c.partitions[i]
		p.depth = 1
		p.logical = uint32(i)
		var err error
		p.left, err = c.newSpool(ctx, Left)
		if err != nil {
			return err
		}
		p.right, err = c.newSpool(ctx, Right)
		if err != nil {
			return err
		}
	}
	if err := c.consume(ctx, Left); err != nil {
		return err
	}
	if !c.preservesRight() && c.partitioned == nil {
		leftEmpty := true
		for i := range c.partitions {
			if c.partitions[i].left.Rows() > 0 {
				leftEmpty = false
				break
			}
		}
		if leftEmpty {
			rightInput := c.right
			c.right = nil
			if err := rightInput.Close(); err != nil {
				return err
			}
			for i := range c.partitions {
				if err := c.partitions[i].right.Seal(ctx); err != nil {
					return err
				}
			}
			return nil
		}
	}
	if err := c.consume(ctx, Right); err != nil {
		return err
	}
	return nil
}

func (c *cursor) initializeInMemory(ctx context.Context) error {
	perEntry := uint64(unsafe.Sizeof(entry{})) + uint64(unsafe.Sizeof(int(0)))*2
	maxHashRows := c.hashBytes / perEntry
	// Reserve headroom for the n right spools that spillInMemoryBuild opens so
	// buildRowClaim + sum(p.right.memoryClaim) never exceeds o.MemoryBytes.
	rightSpoolMem := uint64(len(c.partitions)) * (c.options.MemoryBytes / uint64(2*len(c.partitions)+1))
	rowLimit := min(c.options.MemoryBytes-rightSpoolMem, c.options.PartitionBytes)
	if maxHashRows == 0 || rowLimit == 0 {
		return c.initializePartitioned(ctx)
	}
	if !c.preservesRight() {
		err := c.pullProbeBatch(ctx)
		if err == io.EOF {
			rightInput := c.right
			c.right = nil
			c.inMemoryBuild = true
			c.hashMode = true
			c.partOpen = true
			c.draining = true
			return rightInput.Close()
		}
		if err != nil {
			return err
		}
	}

	batch := columnar.Batch{MaxRows: c.options.BatchRows}
	defer batch.Reset()
	layouts := c.options.RightLayouts
	rowBaseBytes := uint64(len(c.rightSchema))*uint64(unsafe.Sizeof(model.Value{})) + uint64(unsafe.Sizeof(uint64(0))) + 64

	for {
		if err := c.check(ctx); err != nil {
			return err
		}
		err := c.right.Next(ctx, &batch)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err = batch.Validate(max(batch.Length, c.options.BatchRows)); err != nil {
			return err
		}
		if batch.Rows() > c.options.BatchRows || len(batch.Columns) != len(layouts) {
			return columnar.ErrInvalidBatch
		}
		for i := range layouts {
			if !batch.Columns[i].MatchesLayout(layouts[i]) {
				return columnar.ErrInvalidBatch
			}
		}
		for logical := range batch.Rows() {
			if err = c.check(ctx); err != nil {
				return err
			}
			row := c.row[:len(c.rightSchema)]
			copiedBytes, prepErr := c.prepareRowBytes(ctx, &batch, batch.Lane(logical), Right, row)
			if prepErr != nil {
				return prepErr
			}
			rowMem := rowBaseBytes + copiedBytes + uint64(len(row[0].BytesVal))
			nextCount := uint64(len(c.buildRows) + 1)
			fits := nextCount <= maxHashRows && rowMem <= rowLimit && c.buildRowBytes <= rowLimit-rowMem
			if fits {
				nextBytes := c.buildRowBytes + rowMem
				if nextBytes > c.buildRowReserved {
					target := min(rowLimit, max(nextBytes, max(uint64(4096), c.buildRowReserved*2)))
					var resErr error
					if c.buildRowClaim == nil {
						c.buildRowClaim, resErr = c.options.Query.Allocator(runtime.WorkMemory).Reserve(target)
					} else {
						resErr = c.buildRowClaim.Resize(target)
					}
					if errors.Is(resErr, runtime.ErrBudget) {
						fits = false
					} else if resErr != nil {
						return resErr
					} else {
						c.buildRowReserved = target
					}
				}
			}
			if !fits {
				return c.spillInMemoryBuild(ctx, row, &batch, logical+1)
			}
			owned := make([]model.Value, len(c.rightSchema))
			copy(owned, row)
			clear(row)
			c.buildRows = append(c.buildRows, owned)
			c.buildRowSizes = append(c.buildRowSizes, rowMem)
			c.buildRowBytes += rowMem
		}
		batch.Reset()
	}
	input := c.right
	c.right = nil
	if err := input.Close(); err != nil {
		return err
	}

	if len(c.buildRows) == 0 {
		c.inMemoryBuild = true
		c.hashMode = true
		c.partOpen = true
		if !c.emitsUnmatchedLeft() {
			c.probeBatch.Reset()
			c.probeIndex = 0
			leftInput := c.left
			c.left = nil
			c.probeEOF = true
			c.draining = true
			return leftInput.Close()
		}
		c.probeRow = make([]model.Value, len(c.leftSchema))
		return nil
	}

	hashSize := uint64(len(c.buildRows)) * perEntry
	var hashErr error
	c.hashClaim, hashErr = c.options.Query.Allocator(runtime.WorkMemory).Reserve(hashSize)
	if errors.Is(hashErr, runtime.ErrBudget) {
		return c.spillInMemoryBuild(ctx, nil, nil, 0)
	}
	if hashErr != nil {
		return hashErr
	}
	c.entries = make([]entry, len(c.buildRows))
	c.buckets = make([]int, max(1, len(c.buildRows)*2))
	for i := range c.buckets {
		c.buckets[i] = -1
	}
	for i, row := range c.buildRows {
		if i&0x3ff == 0 {
			if err := c.check(ctx); err != nil {
				return err
			}
		}
		hash := partitionHash(row[0].BytesVal, 2)
		bucket := hash % uint64(len(c.buckets))
		c.entries[i] = entry{next: c.buckets[bucket]}
		if row[1].IntVal != 0 {
			c.buckets[bucket] = i
		}
	}
	c.probeRow = make([]model.Value, len(c.leftSchema))
	c.inMemoryBuild = true
	c.hashMode = true
	c.partOpen = true
	return nil
}

func (c *cursor) spillInMemoryBuild(ctx context.Context, currentRow []model.Value, currentBatch *columnar.Batch, nextLogical int) error {
	if c.buildRowClaim != nil {
		if c.buildRowBytes == 0 {
			c.buildRowClaim.Release()
			c.buildRowClaim = nil
			c.buildRowReserved = 0
		} else if c.buildRowReserved > c.buildRowBytes {
			if err := c.buildRowClaim.Resize(c.buildRowBytes); err != nil {
				return err
			}
			c.buildRowReserved = c.buildRowBytes
		}
	}
	for i := range c.partitions {
		p := &c.partitions[i]
		p.depth = 1
		p.logical = uint32(i)
		var err error
		p.right, err = c.newSpool(ctx, Right)
		if err != nil {
			return err
		}
	}
	remaining := c.buildRowBytes
	for i, built := range c.buildRows {
		if i&0x3ff == 0 {
			if err := c.check(ctx); err != nil {
				return err
			}
		}
		idx := xxh3.Hash(built[0].BytesVal) % uint64(len(c.partitions))
		if _, err := c.partitions[idx].right.AppendRow(ctx, built); err != nil {
			return err
		}
		c.buildRows[i] = nil
		if i < len(c.buildRowSizes) {
			if c.buildRowSizes[i] >= remaining {
				remaining = 0
			} else {
				remaining -= c.buildRowSizes[i]
			}
		}
		if i&63 == 63 && c.buildRowClaim != nil && remaining < c.buildRowReserved {
			if remaining == 0 {
				c.buildRowClaim.Release()
				c.buildRowClaim = nil
				c.buildRowReserved = 0
			} else {
				if err := c.buildRowClaim.Resize(remaining); err != nil {
					return err
				}
				c.buildRowReserved = remaining
			}
		}
	}
	c.buildRows = nil
	c.buildRowSizes = nil
	c.buildRowBytes = 0
	c.buildRowReserved = 0
	if c.buildRowClaim != nil {
		c.buildRowClaim.Release()
		c.buildRowClaim = nil
	}
	if currentRow != nil {
		idx := xxh3.Hash(currentRow[0].BytesVal) % uint64(len(c.partitions))
		if _, err := c.partitions[idx].right.AppendRow(ctx, currentRow); err != nil {
			clear(currentRow)
			return err
		}
		clear(currentRow)
		for logical := nextLogical; logical < currentBatch.Rows(); logical++ {
			if err := c.check(ctx); err != nil {
				return err
			}
			row := c.row[:len(c.rightSchema)]
			if err := c.prepareRow(ctx, currentBatch, currentBatch.Lane(logical), Right, row); err != nil {
				return err
			}
			partIdx := xxh3.Hash(row[0].BytesVal) % uint64(len(c.partitions))
			if _, err := c.partitions[partIdx].right.AppendRow(ctx, row); err != nil {
				clear(row)
				return err
			}
			clear(row)
		}
		currentBatch.Reset()
		if err := c.consume(ctx, Right); err != nil {
			return err
		}
	} else {
		for i := range c.partitions {
			if err := c.partitions[i].right.Seal(ctx); err != nil {
				return err
			}
		}
	}
	for i := range c.partitions {
		var err error
		c.partitions[i].left, err = c.newSpool(ctx, Left)
		if err != nil {
			return err
		}
	}
	for c.probeIndex < c.probeBatch.Rows() {
		if err := c.check(ctx); err != nil {
			return err
		}
		row := c.row[:len(c.leftSchema)]
		if err := c.prepareRow(ctx, &c.probeBatch, c.probeBatch.Lane(c.probeIndex), Left, row); err != nil {
			return err
		}
		c.probeIndex++
		partIdx := xxh3.Hash(row[0].BytesVal) % uint64(len(c.partitions))
		if _, err := c.partitions[partIdx].left.AppendRow(ctx, row); err != nil {
			clear(row)
			return err
		}
		clear(row)
	}
	c.probeBatch.Reset()
	c.probeIndex = 0
	return c.consume(ctx, Left)
}

func (c *cursor) consume(ctx context.Context, side Side) error {
	input := c.left
	layouts := c.options.LeftLayouts
	if side == Right {
		input = c.right
		layouts = c.options.RightLayouts
	}
	batch := columnar.Batch{MaxRows: c.options.BatchRows}
	defer batch.Reset()
	for {
		if err := c.check(ctx); err != nil {
			return err
		}
		err := input.Next(ctx, &batch)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err = batch.Validate(max(batch.Length, c.options.BatchRows)); err != nil {
			return err
		}
		if batch.Rows() > c.options.BatchRows || len(batch.Columns) != len(layouts) {
			return columnar.ErrInvalidBatch
		}
		for i := range layouts {
			if !batch.Columns[i].MatchesLayout(layouts[i]) {
				return columnar.ErrInvalidBatch
			}
		}
		if c.partitioned != nil && batch.Rows() > 0 {
			c.partitioned.input = input.(PartitionedInput).Partition()
			if c.partitioned.input >= c.partitioned.count {
				return errInputPartition
			}
		}
		for logical := range batch.Rows() {
			if err = c.check(ctx); err != nil {
				return err
			}
			row := c.row[:len(layouts)+3]
			if err := c.prepareRow(ctx, &batch, batch.Lane(logical), side, row); err != nil {
				return err
			}
			var index uint64
			if c.partitioned != nil {
				index = uint64(c.partitioned.input)
			} else {
				index = xxh3.Hash(row[0].BytesVal) % uint64(len(c.partitions))
			}
			spool := c.partitions[index].left
			if side == Right {
				spool = c.partitions[index].right
			}
			if _, e := spool.AppendRow(ctx, row); e != nil {
				return e
			}
			clear(row)
			clear(c.keyValues)
		}
		batch.Reset()
	}
	if side == Left {
		c.left = nil
	} else {
		c.right = nil
	}
	if err := input.Close(); err != nil {
		return err
	}
	for i := range c.partitions {
		spool := c.partitions[i].left
		if side == Right {
			spool = c.partitions[i].right
		}
		if err := spool.Seal(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (c *cursor) prepareRow(ctx context.Context, batch *columnar.Batch, lane int, side Side, row []model.Value) error {
	_, err := c.prepareRowBytes(ctx, batch, lane, side, row)
	return err
}

func (c *cursor) prepareRowBytes(ctx context.Context, batch *columnar.Batch, lane int, side Side, row []model.Value) (uint64, error) {
	clear(row)
	defer func() { clear(c.keyValues) }()
	remaining := c.options.MaxRecordBytes * 8
	var totalUsed uint64
	for col := range row[3:] {
		value, used, err := columnar.CopyValue(ctx, &batch.Columns[col], lane, remaining)
		if err != nil {
			return 0, err
		}
		remaining -= used
		totalUsed += used
		row[col+3] = value
	}
	matchable := true
	for i, key := range c.options.Keys {
		col := key.Left
		if side == Right {
			col = key.Right
		}
		c.keyValues[i] = row[col+3]
		if row[col+3].IsNull && !key.NullEqual {
			matchable = false
		}
	}
	encoded, err := c.options.Encoder.EncodePrefix(ctx, c.keyLayout, c.keyValues, c.options.MaxRecordBytes)
	if err != nil {
		return 0, err
	}
	row[0], row[1], row[2] = model.BytesVal(encoded), model.BoolVal(matchable), model.BoolVal(false)
	if c.partitioned != nil {
		if err := c.partitioned.validate(ctx, c.options.Encoder, c.keyValues, encoded, c.options.MaxRecordBytes); err != nil {
			return 0, err
		}
	}
	return totalUsed, nil
}

func (c *cursor) openPartition(ctx context.Context) error {
	p := &c.partitions[c.part]
	leftEmpty := p.left == nil || p.left.Rows() == 0
	rightEmpty := p.right == nil || p.right.Rows() == 0

	if leftEmpty {
		if !c.preservesRight() || rightEmpty {
			if err := c.closePartition(); err != nil {
				return err
			}
			c.part++
			return nil
		}
		var err error
		c.rightReader, err = p.right.Reader(ctx)
		if err != nil {
			return err
		}
		c.draining = true
		c.hashMode = false
		c.partOpen = true
		return nil
	}
	if rightEmpty {
		if !c.emitsUnmatchedLeft() {
			if err := c.closePartition(); err != nil {
				return err
			}
			c.part++
			return nil
		}
		var err error
		c.leftReader, err = p.left.Reader(ctx)
		if err != nil {
			return err
		}
		c.hashMode = true
		c.partOpen = true
		return nil
	}

	if len(c.options.Keys) > 0 {
		rows := p.right.Rows()
		perEntry := uint64(unsafe.Sizeof(entry{})) + uint64(unsafe.Sizeof(int(0)))*2
		fits := rows <= c.hashBytes/perEntry
		if fits {
			// Fixed arrays avoid map growth or a per-key allocation during build/probe.
			size := rows * perEntry
			var err error
			c.hashClaim, err = c.options.Query.Allocator(runtime.WorkMemory).Reserve(size)
			if errors.Is(err, runtime.ErrBudget) {
				fits = false
			} else if err != nil {
				return err
			}
		}
		if fits {
			var err error
			c.leftReader, err = p.left.Reader(ctx)
			if err != nil {
				return err
			}
			c.rightReader, err = p.right.Reader(ctx)
			if err != nil {
				return err
			}
			c.entries = make([]entry, 0, int(rows))
			c.buckets = make([]int, max(1, int(rows)*2))
			for i := range c.buckets {
				c.buckets[i] = -1
			}
			for {
				position, row, e := c.rightReader.NextRow(ctx)
				if e == io.EOF {
					break
				}
				if e != nil {
					return e
				}
				hash := partitionHash(row[0].BytesVal, p.depth+1)
				bucket := hash % uint64(len(c.buckets))
				index := len(c.entries)
				c.entries = append(c.entries, entry{position: position, next: c.buckets[bucket]})
				if row[1].IntVal != 0 {
					c.buckets[bucket] = index
				}
			}
			c.hashMode = true
			c.partOpen = true
			return nil
		}
		if p.depth < c.options.MaxDepth && c.options.MaxPartitions >= 2 && rows > 1 {
			split, err := c.repartition(ctx)
			if err != nil {
				return err
			}
			if split {
				return nil
			}
		}
		c.replayFallbacks++
	}

	var err error
	c.leftReader, err = p.left.Reader(ctx)
	if err != nil {
		return err
	}
	c.rightReader, err = p.right.Reader(ctx)
	if err != nil {
		return err
	}
	if err = c.initReplayRightTracker(ctx, p.right.Rows()); err != nil {
		return err
	}
	c.partOpen = true
	return nil
}

func (c *cursor) initReplayRightTracker(ctx context.Context, rightRows uint64) error {
	if err := c.check(ctx); err != nil {
		return err
	}
	if !c.preservesRight() || rightRows == 0 {
		return nil
	}
	bitsetBytes := (rightRows + 7) / 8
	if bitsetBytes <= c.replayBudget {
		claim, err := c.options.Query.Allocator(runtime.WorkMemory).Reserve(bitsetBytes)
		if err == nil {
			c.replayMatchClaim = claim
			c.replayMatchedBits = make([]byte, int(bitsetBytes))
			return nil
		}
		if !errors.Is(err, runtime.ErrBudget) {
			return err
		}
	}
	maxLevels := max(c.options.MaxDepth, 16)
	baseOverhead := uint64(24<<10) + uint64(maxLevels+2)*1024
	if c.replayBudget <= baseOverhead {
		maxLevels = max(c.options.MaxDepth, 1)
		baseOverhead = uint64(12<<10) + uint64(maxLevels+2)*1024
	}
	memBytes := uint64(0)
	if c.replayBudget > baseOverhead {
		memBytes = min(c.hashBytes, c.replayBudget-baseOverhead)
	}
	var err error
	c.replayMatchedSet, err = distinctset.New(c.ctx, distinctset.Options{
		Query:       c.options.Query,
		Layouts:     []model.TypeLayout{{Type: model.Type{ID: 20, Storage: model.TypeInt64}}},
		Encoder:     c.options.Encoder,
		MemoryBytes: memBytes,
		WorkBytes:   c.replayBudget,
		MaxKeyBytes: 64,
		MaxKeys:     max(rightRows, 1),
		MaxLevels:   maxLevels,
	})
	return err
}

func (c *cursor) markReplayRightMatched(ctx context.Context, ordinal uint64) error {
	if c.replayMatchedBits != nil {
		c.replayMatchedBits[ordinal>>3] |= 1 << (ordinal & 7)
		return nil
	}
	if c.replayMatchedSet != nil {
		key := [1]model.Value{model.Int64Val(int64(ordinal))}
		_, err := c.replayMatchedSet.Insert(ctx, key[:])
		return err
	}
	return nil
}

func (c *cursor) isReplayRightMatched(ctx context.Context, ordinal uint64) (bool, error) {
	if c.replayMatchedBits != nil {
		return (c.replayMatchedBits[ordinal>>3] & (1 << (ordinal & 7))) != 0, nil
	}
	if c.replayMatchedSet != nil {
		key := [1]model.Value{model.Int64Val(int64(ordinal))}
		return c.replayMatchedSet.Contains(ctx, key[:])
	}
	return false, nil
}

func (c *cursor) repartition(ctx context.Context) (bool, error) {
	p := &c.partitions[c.part]
	fanout := c.options.MaxPartitions
	nextDepth, ok, err := c.selectRepartitionDepth(ctx, p.right, p.depth+1, fanout)
	if err != nil || !ok {
		return false, err
	}
	subRight := make([]*rowstore.Spool, fanout)
	subLeft := make([]*rowstore.Spool, fanout)
	cleanup := func() error {
		var closeErr error
		for i := range fanout {
			if subRight[i] != nil {
				closeErr = errors.Join(closeErr, subRight[i].Close())
				subRight[i] = nil
			}
			if subLeft[i] != nil {
				closeErr = errors.Join(closeErr, subLeft[i].Close())
				subLeft[i] = nil
			}
		}
		return closeErr
	}

	splitRight, err := c.splitSide(ctx, p.right, Right, nextDepth, fanout, subRight, nil)
	if err != nil {
		return false, errors.Join(err, cleanup())
	}
	if !splitRight {
		return false, cleanup()
	}

	var rightPresence []*rowstore.Spool
	if !c.emitsUnmatchedLeft() {
		rightPresence = subRight
	}
	splitLeft, err := c.splitSide(ctx, p.left, Left, nextDepth, fanout, subLeft, rightPresence)
	if err != nil {
		return false, errors.Join(err, cleanup())
	}
	if !splitLeft {
		return false, cleanup()
	}

	var closeErr error
	if p.left != nil {
		closeErr = errors.Join(closeErr, p.left.Close())
		p.left = nil
	}
	if p.right != nil {
		closeErr = errors.Join(closeErr, p.right.Close())
		p.right = nil
	}
	if closeErr != nil {
		return false, errors.Join(closeErr, cleanup())
	}

	logical := p.logical
	children := make([]partition, 0, fanout)
	for i := range fanout {
		if subLeft[i] == nil && subRight[i] == nil {
			continue
		}
		if subLeft[i] == nil && !c.preservesRight() {
			if err := subRight[i].Close(); err != nil {
				subRight[i] = nil
				return false, errors.Join(err, cleanup())
			}
			subRight[i] = nil
			continue
		}
		children = append(children, partition{
			left:    subLeft[i],
			right:   subRight[i],
			depth:   nextDepth,
			logical: logical,
		})
		subLeft[i] = nil
		subRight[i] = nil
	}
	c.partitions = slices.Replace(c.partitions, c.part, c.part+1, children...)
	c.repartitions++
	return true, nil
}

func (c *cursor) selectRepartitionDepth(ctx context.Context, spool *rowstore.Spool, startDepth, fanout int) (int, bool, error) {
	counts := make([]uint64, fanout)
	var firstKey []byte
	for depth := startDepth; depth <= c.options.MaxDepth; depth++ {
		clear(counts)
		r, err := spool.Reader(ctx)
		if err != nil {
			return 0, false, err
		}
		hasFirst := false
		distinct := false
		for {
			if err := c.check(ctx); err != nil {
				return 0, false, errors.Join(err, r.Close())
			}
			_, row, e := r.NextRow(ctx)
			if e == io.EOF {
				break
			}
			if e != nil {
				return 0, false, errors.Join(e, r.Close())
			}
			key := row[0].BytesVal
			if !hasFirst {
				firstKey = append(firstKey[:0], key...)
				hasFirst = true
			} else if !distinct && !bytes.Equal(key, firstKey) {
				distinct = true
			}
			idx := partitionHash(key, depth) % uint64(fanout)
			counts[idx]++
		}
		if err := r.Close(); err != nil {
			return 0, false, err
		}
		if !distinct {
			// All rows share an identical join key; recursive hashing cannot split it further.
			return 0, false, nil
		}
		nonEmpty := 0
		for _, n := range counts {
			if n > 0 {
				nonEmpty++
			}
		}
		if nonEmpty >= 2 {
			return depth, true, nil
		}
	}
	return 0, false, nil
}

func (c *cursor) splitSide(ctx context.Context, spool *rowstore.Spool, side Side, depth, fanout int, dst, requireNonNil []*rowstore.Spool) (bool, error) {
	if spool == nil || spool.Rows() == 0 {
		return true, nil
	}
	r, err := spool.Reader(ctx)
	if err != nil {
		return false, err
	}
	for {
		if err := c.check(ctx); err != nil {
			return false, errors.Join(err, r.Close())
		}
		_, row, e := r.NextRow(ctx)
		if e == io.EOF {
			break
		}
		if e != nil {
			return false, errors.Join(e, r.Close())
		}
		idx := partitionHash(row[0].BytesVal, depth) % uint64(fanout)
		if requireNonNil != nil && requireNonNil[idx] == nil {
			continue
		}
		if dst[idx] == nil {
			sp, e := c.newSpoolForDepth(ctx, side, depth)
			if errors.Is(e, runtime.ErrBudget) {
				return false, r.Close()
			}
			if e != nil {
				return false, errors.Join(e, r.Close())
			}
			dst[idx] = sp
		}
		if _, e := dst[idx].AppendRow(ctx, row); e != nil {
			if errors.Is(e, runtime.ErrBudget) {
				return false, r.Close()
			}
			return false, errors.Join(e, r.Close())
		}
	}
	if err := r.Close(); err != nil {
		return false, err
	}
	for i := range fanout {
		if dst[i] == nil {
			continue
		}
		if err := dst[i].Seal(ctx); err != nil {
			if errors.Is(err, runtime.ErrBudget) {
				return false, nil
			}
			return false, err
		}
	}
	return true, nil
}

func (c *cursor) mapRow(dst []model.Value, mapping []Column, left, right []model.Value) {
	for i, col := range mapping {
		if col.Side == Mark {
			dst[i] = c.mark
			continue
		}
		row := left
		if col.Side == Right {
			row = right
		}
		if row == nil {
			layout, _ := c.layout(col)
			dst[i] = model.NullVal(layout.Type.Storage)
		} else {
			dst[i] = row[col.Index+3]
		}
	}
}
func (c *cursor) matches(ctx context.Context, left, right []model.Value) (model.Value, error) {
	keyResult := model.BoolVal(true)
	if c.options.Kind == ir.MarkJoin {
		var err error
		keyResult, err = c.markKeys(ctx, left, right)
		if err != nil {
			return model.Value{}, err
		}
	} else if left[1].IntVal == 0 || right[1].IntVal == 0 || !bytes.Equal(left[0].BytesVal, right[0].BytesVal) {
		return model.BoolVal(false), nil
	}
	if c.predicate == nil {
		return keyResult, nil
	}
	c.mapRow(c.predicateRow, c.options.ResidualInputs, left, right)
	c.predicateBuilder.Reset()
	if err := c.predicateBuilder.Append(ctx, c.predicateRow); err != nil {
		return model.Value{}, err
	}
	clear(c.predicateRow)
	var input, out columnar.Batch
	defer input.Reset()
	defer out.Reset()
	if err := c.predicateBuilder.Publish(&input); err != nil {
		return model.Value{}, err
	}
	if err := c.predicate.Eval(ctx, &input, c.options.Parameters, &out, expr.Direct); err != nil {
		return model.Value{}, err
	}
	result := model.NullVal(model.TypeBoolean)
	if !out.Columns[0].IsNull(0) {
		result = model.BoolVal(out.Columns[0].Int64[out.Columns[0].ValueIndex(0)] != 0)
	}
	return andTruth(keyResult, result), nil
}

func andTruth(left, right model.Value) model.Value {
	leftFalse := !left.IsNull && left.IntVal == 0
	rightFalse := !right.IsNull && right.IntVal == 0
	if leftFalse || rightFalse {
		return model.BoolVal(false)
	}
	if left.IsNull || right.IsNull {
		return model.NullVal(model.TypeBoolean)
	}
	return model.BoolVal(true)
}

func (c *cursor) markKeys(ctx context.Context, left, right []model.Value) (model.Value, error) {
	result := model.BoolVal(true)
	if left[1].IntVal != 0 && right[1].IntVal != 0 {
		return model.BoolVal(bytes.Equal(left[0].BytesVal, right[0].BytesVal)), nil
	}
	for i, key := range c.options.Keys {
		l, r := left[key.Left+3], right[key.Right+3]
		value := model.BoolVal(true)
		if l.IsNull || r.IsNull {
			if key.NullEqual {
				value = model.BoolVal(l.IsNull && r.IsNull)
			} else {
				value = model.NullVal(model.TypeBoolean)
			}
		} else {
			layout := c.keyLayout[i : i+1]
			encodedLeft, err := c.options.Encoder.EncodePrefix(ctx, layout, left[key.Left+3:key.Left+4], c.options.MaxRecordBytes)
			if err != nil {
				return model.Value{}, err
			}
			encodedRight, err := c.options.Encoder.EncodePrefix(ctx, layout, right[key.Right+3:key.Right+4], c.options.MaxRecordBytes)
			if err != nil {
				return model.Value{}, err
			}
			value = model.BoolVal(bytes.Equal(encodedLeft, encodedRight))
		}
		result = andTruth(result, value)
	}
	return result, nil
}

func (c *cursor) accumulateMark(value model.Value) {
	switch c.options.MarkKind {
	case ir.ExistsSubquery:
		if !value.IsNull && value.IntVal != 0 {
			c.mark = model.BoolVal(true)
		}
	case ir.AnySubquery:
		if !value.IsNull && value.IntVal != 0 {
			c.mark = model.BoolVal(true)
		} else if value.IsNull && (c.mark.IsNull || c.mark.IntVal == 0) {
			c.mark = value
		}
	case ir.AllSubquery:
		c.mark = andTruth(c.mark, value)
	}
}
func (c *cursor) preservesRight() bool {
	return c.options.Kind == ir.RightJoin || c.options.Kind == ir.FullJoin
}
func (c *cursor) emitsUnmatchedLeft() bool {
	return c.options.Kind == ir.LeftJoin || c.options.Kind == ir.FullJoin || c.options.Kind == ir.AntiJoin
}

func (c *cursor) startLeft(ctx context.Context) error {
	_, row, err := c.leftReader.NextRow(ctx)
	if err != nil {
		return err
	}
	c.leftRow = row
	c.leftMatched = false
	c.scanning = true
	c.matchedCandidates = c.matchedCandidates[:0]
	c.matchedIdx = 0
	c.batchLeftEOF = false
	if c.hashMode {
		c.candidate = -1
		if row[1].IntVal != 0 && len(c.buckets) > 0 {
			hash := partitionHash(row[0].BytesVal, c.partitions[c.part].depth+1)
			c.candidate = c.buckets[hash%uint64(len(c.buckets))]
		}
		return nil
	}
	if err = c.rightReader.Seek(ctx, 0); err != nil {
		return err
	}
	c.replayRightOrdinal = 0
	return nil
}

func (c *cursor) pullProbeBatch(ctx context.Context) error {
	if c.probeEOF {
		return io.EOF
	}
	for c.probeIndex >= c.probeBatch.Rows() {
		if err := c.check(ctx); err != nil {
			return err
		}
		c.probeBatch.Reset()
		c.probeBatch.MaxRows = c.options.BatchRows
		err := c.left.Next(ctx, &c.probeBatch)
		if err == io.EOF {
			c.probeEOF = true
			input := c.left
			c.left = nil
			c.probeBatch.Reset()
			if err := input.Close(); err != nil {
				return err
			}
			return io.EOF
		}
		if err != nil {
			return err
		}
		if err := c.probeBatch.Validate(max(c.probeBatch.Length, c.options.BatchRows)); err != nil {
			return err
		}
		c.probeIndex = 0
		if c.probeBatch.Rows() == 0 {
			continue
		}
		if c.probeBatch.Rows() > c.options.BatchRows || len(c.probeBatch.Columns) != len(c.options.LeftLayouts) {
			return columnar.ErrInvalidBatch
		}
		for i, layout := range c.options.LeftLayouts {
			if !c.probeBatch.Columns[i].MatchesLayout(layout) {
				return columnar.ErrInvalidBatch
			}
		}
	}
	return nil
}

func (c *cursor) startLeftInMemory(ctx context.Context) error {
	if err := c.pullProbeBatch(ctx); err != nil {
		return err
	}
	lane := c.probeBatch.Lane(c.probeIndex)
	c.probeIndex++
	if err := c.prepareRow(ctx, &c.probeBatch, lane, Left, c.probeRow); err != nil {
		return err
	}
	c.leftRow = c.probeRow
	c.leftMatched = false
	c.scanning = true
	c.matchedCandidates = c.matchedCandidates[:0]
	c.matchedIdx = 0
	c.batchLeftEOF = false
	c.candidate = -1
	if c.leftRow[1].IntVal != 0 && len(c.buckets) > 0 {
		hash := partitionHash(c.leftRow[0].BytesVal, 2)
		c.candidate = c.buckets[hash%uint64(len(c.buckets))]
	}
	return nil
}

func (c *cursor) finishLeft() {
	c.scanning = false
	c.matchedCandidates = c.matchedCandidates[:0]
	c.matchedIdx = 0
	c.batchLeftEOF = false
}

func (c *cursor) residualBatchByteCap() uint64 {
	used := c.predicateBuilder.AllocatedBytes()
	usage := c.options.Query.Usage().Work
	var free uint64
	if usage.Limit > usage.Live {
		free = uint64(usage.Limit - usage.Live)
	}
	// Cap total predicateBuilder allocation to at most a quarter of (used + free),
	// so repeated batches never creep upward and predicate.Eval always keeps 3x
	// headroom for unpacked input registers, temporaries, and output batches.
	return (used + free) / 4
}

func (c *cursor) evalResidualBatch(ctx context.Context) error {
	c.predicateBuilder.Reset()
	c.candBuf = c.candBuf[:0]
	c.matchedCandidates = c.matchedCandidates[:0]
	c.matchedIdx = 0
	hitEOF := false
	if c.leftRow[1].IntVal == 0 {
		c.batchLeftEOF = true
		return nil
	}
	batchCap := c.residualBatchByteCap()
	for c.predicateBuilder.Rows() < c.predBatchLimit && (c.predicateBuilder.Rows() == 0 || c.predicateBuilder.AllocatedBytes() < batchCap) {
		if err := c.check(ctx); err != nil {
			return err
		}
		if c.inMemoryBuild {
			if c.candidate < 0 {
				hitEOF = true
				break
			}
			idx := c.candidate
			nextCand := c.entries[idx].next
			right := c.buildRows[idx]
			if right[1].IntVal == 0 || !bytes.Equal(c.leftRow[0].BytesVal, right[0].BytesVal) {
				c.candidate = nextCand
				continue
			}
			c.mapRow(c.predicateRow, c.options.ResidualInputs, c.leftRow, right)
			appendErr := c.predicateBuilder.Append(ctx, c.predicateRow)
			clear(c.predicateRow)
			if (errors.Is(appendErr, columnar.ErrBatchBudget) || errors.Is(appendErr, runtime.ErrBudget)) && c.predicateBuilder.Rows() > 0 {
				break
			}
			if appendErr != nil {
				return appendErr
			}
			c.candidate = nextCand
			c.candBuf = append(c.candBuf, residualCandidate{index: idx})
		} else if c.hashMode {
			if c.candidate < 0 {
				hitEOF = true
				break
			}
			idx := c.candidate
			nextCand := c.entries[idx].next
			right, err := c.rightReader.Read(ctx, c.entries[idx].position)
			if err != nil {
				return err
			}
			if right[1].IntVal == 0 || !bytes.Equal(c.leftRow[0].BytesVal, right[0].BytesVal) {
				c.candidate = nextCand
				continue
			}
			c.mapRow(c.predicateRow, c.options.ResidualInputs, c.leftRow, right)
			appendErr := c.predicateBuilder.Append(ctx, c.predicateRow)
			clear(c.predicateRow)
			if (errors.Is(appendErr, columnar.ErrBatchBudget) || errors.Is(appendErr, runtime.ErrBudget)) && c.predicateBuilder.Rows() > 0 {
				break
			}
			if appendErr != nil {
				return appendErr
			}
			c.candidate = nextCand
			c.candBuf = append(c.candBuf, residualCandidate{index: idx})
		} else {
			pos, right, err := c.rightReader.NextRow(ctx)
			if err == io.EOF {
				hitEOF = true
				break
			}
			if err != nil {
				return err
			}
			ordinal := c.replayRightOrdinal
			if right[1].IntVal == 0 || !bytes.Equal(c.leftRow[0].BytesVal, right[0].BytesVal) {
				c.replayRightOrdinal++
				continue
			}
			c.mapRow(c.predicateRow, c.options.ResidualInputs, c.leftRow, right)
			appendErr := c.predicateBuilder.Append(ctx, c.predicateRow)
			clear(c.predicateRow)
			if (errors.Is(appendErr, columnar.ErrBatchBudget) || errors.Is(appendErr, runtime.ErrBudget)) && c.predicateBuilder.Rows() > 0 {
				if seekErr := c.rightReader.Seek(ctx, pos); seekErr != nil {
					return seekErr
				}
				break
			}
			if appendErr != nil {
				return appendErr
			}
			c.replayRightOrdinal++
			c.candBuf = append(c.candBuf, residualCandidate{index: -1, position: pos, ordinal: ordinal})
		}
	}
	if len(c.candBuf) > 0 {
		decisive, err := c.applyResidualBatch(ctx)
		if err != nil {
			return err
		}
		if decisive {
			hitEOF = true
		}
	}
	c.batchLeftEOF = hitEOF
	return nil
}

func (c *cursor) applyResidualBatch(ctx context.Context) (bool, error) {
	var input, out columnar.Batch
	defer input.Reset()
	defer out.Reset()
	if err := c.predicateBuilder.Publish(&input); err != nil {
		return false, err
	}
	if err := c.predicate.Eval(ctx, &input, c.options.Parameters, &out, expr.Direct); err != nil {
		return false, err
	}
	col := &out.Columns[0]
	for i, cand := range c.candBuf {
		lane := out.Lane(i)
		if col.IsNull(lane) || col.Int64[col.ValueIndex(lane)] == 0 {
			continue
		}
		c.leftMatched = true
		if cand.index >= 0 {
			c.entries[cand.index].matched = true
		} else if c.preservesRight() {
			if err := c.markReplayRightMatched(ctx, cand.ordinal); err != nil {
				return false, err
			}
		}
		if c.options.Kind == ir.AntiJoin {
			c.candidate = -1
			return true, nil
		}
		c.matchedCandidates = append(c.matchedCandidates, cand)
		if c.options.Kind == ir.SemiJoin {
			c.candidate = -1
			return true, nil
		}
	}
	return false, nil
}

func (c *cursor) stepLeft(ctx context.Context) (bool, error) {
	if c.predicate != nil {
		if c.matchedIdx < len(c.matchedCandidates) {
			cand := c.matchedCandidates[c.matchedIdx]
			c.matchedIdx++
			if c.options.Kind == ir.SemiJoin {
				c.mapRow(c.output, c.options.Output, c.leftRow, nil)
				return true, nil
			}
			var right []model.Value
			var err error
			if c.inMemoryBuild {
				right = c.buildRows[cand.index]
			} else if c.hashMode {
				right, err = c.rightReader.Read(ctx, c.entries[cand.index].position)
			} else {
				right, err = c.rightReader.Read(ctx, cand.position)
			}
			if err != nil {
				return false, err
			}
			c.mapRow(c.output, c.options.Output, c.leftRow, right)
			return true, nil
		}
		if c.batchLeftEOF {
			c.finishLeft()
			if !c.leftMatched && c.emitsUnmatchedLeft() {
				c.mapRow(c.output, c.options.Output, c.leftRow, nil)
				return true, nil
			}
			return false, nil
		}
		if err := c.evalResidualBatch(ctx); err != nil {
			return false, err
		}
		return false, nil
	}

	var right []model.Value
	index := -1
	var ordinal uint64
	var err error
	if c.leftRow[1].IntVal == 0 {
		err = io.EOF
	} else if c.inMemoryBuild {
		if c.candidate < 0 {
			err = io.EOF
		} else {
			index = c.candidate
			c.candidate = c.entries[index].next
			right = c.buildRows[index]
		}
	} else if c.hashMode {
		if c.candidate < 0 {
			err = io.EOF
		} else {
			index = c.candidate
			c.candidate = c.entries[index].next
			right, err = c.rightReader.Read(ctx, c.entries[index].position)
		}
	} else {
		_, right, err = c.rightReader.NextRow(ctx)
		if err == nil {
			ordinal = c.replayRightOrdinal
			c.replayRightOrdinal++
		}
	}
	if err == io.EOF {
		c.finishLeft()
		if !c.leftMatched && c.emitsUnmatchedLeft() {
			c.mapRow(c.output, c.options.Output, c.leftRow, nil)
			return true, nil
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if right[1].IntVal == 0 || !bytes.Equal(c.leftRow[0].BytesVal, right[0].BytesVal) {
		return false, nil
	}
	c.leftMatched = true
	if index >= 0 {
		c.entries[index].matched = true
	} else if c.preservesRight() {
		if err := c.markReplayRightMatched(ctx, ordinal); err != nil {
			return false, err
		}
	}
	switch c.options.Kind {
	case ir.AntiJoin:
		c.candidate = -1
		c.finishLeft()
		return false, nil
	case ir.SemiJoin:
		c.candidate = -1
		c.finishLeft()
		c.mapRow(c.output, c.options.Output, c.leftRow, nil)
		return true, nil
	default:
		c.mapRow(c.output, c.options.Output, c.leftRow, right)
		return true, nil
	}
}

func (c *cursor) next(ctx context.Context) error {
	if c.options.Kind == ir.MarkJoin {
		return c.nextMark(ctx)
	}
	if c.inMemoryBuild {
		for {
			if err := c.check(ctx); err != nil {
				return err
			}
			if c.draining {
				return c.drainRight(ctx)
			}
			if !c.scanning {
				err := c.startLeftInMemory(ctx)
				if err == io.EOF {
					c.leftRow = nil
					c.draining = true
					c.unmatched = 0
					continue
				}
				if err != nil {
					return err
				}
			}
			emitted, err := c.stepLeft(ctx)
			if err != nil {
				return err
			}
			if emitted {
				return nil
			}
		}
	}
	for c.part < len(c.partitions) {
		if err := c.check(ctx); err != nil {
			return err
		}
		if !c.partOpen {
			if err := c.openPartition(ctx); err != nil {
				return err
			}
			if !c.partOpen {
				continue
			}
		}
		if c.draining {
			err := c.drainRight(ctx)
			if err == nil {
				return nil
			}
			if err != io.EOF {
				return err
			}
			if err = c.closePartition(); err != nil {
				return err
			}
			c.part++
			continue
		}
		if !c.scanning {
			err := c.startLeft(ctx)
			if err == io.EOF {
				if err = c.beginRightDrain(ctx); err != nil {
					return err
				}
				continue
			}
			if err != nil {
				return err
			}
		}
		emitted, err := c.stepLeft(ctx)
		if err != nil {
			return err
		}
		if emitted {
			return nil
		}
	}
	return io.EOF
}

func (c *cursor) beginRightDrain(ctx context.Context) error {
	c.leftRow = nil
	c.draining = true
	if c.hashMode || !c.preservesRight() {
		return nil
	}
	if c.rightReader == nil {
		var err error
		c.rightReader, err = c.partitions[c.part].right.Reader(ctx)
		if err != nil {
			return err
		}
	} else if err := c.rightReader.Seek(ctx, 0); err != nil {
		return err
	}
	c.replayRightOrdinal = 0
	return nil
}

func (c *cursor) drainRight(ctx context.Context) error {
	if !c.preservesRight() {
		return io.EOF
	}
	if c.inMemoryBuild {
		for c.unmatched < len(c.entries) {
			index := c.unmatched
			c.unmatched++
			if c.entries[index].matched {
				continue
			}
			c.mapRow(c.output, c.options.Output, nil, c.buildRows[index])
			return nil
		}
		return io.EOF
	}
	if c.hashMode {
		for c.unmatched < len(c.entries) {
			index := c.unmatched
			c.unmatched++
			if c.entries[index].matched {
				continue
			}
			right, err := c.rightReader.Read(ctx, c.entries[index].position)
			if err != nil {
				return err
			}
			c.mapRow(c.output, c.options.Output, nil, right)
			return nil
		}
		return io.EOF
	}
	for {
		_, right, err := c.rightReader.NextRow(ctx)
		if err != nil {
			return err
		}
		ordinal := c.replayRightOrdinal
		c.replayRightOrdinal++
		matched, err := c.isReplayRightMatched(ctx, ordinal)
		if err != nil {
			return err
		}
		if matched {
			continue
		}
		c.mapRow(c.output, c.options.Output, nil, right)
		return nil
	}
}
