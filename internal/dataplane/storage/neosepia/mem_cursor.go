package neosepia

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"slices"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/ordered"
)

func (mb *memPAXBlock) keyAt(row int) []byte {
	rec := mb.vis[row*paxVersionSize:]
	keyOff := uint64(binary.LittleEndian.Uint32(rec[24:]))
	keyLen := uint64(binary.LittleEndian.Uint32(rec[28:]))
	return mb.vis[keyOff : keyOff+keyLen]
}

func reverseFirstMemBlock(blocks []*memPAXBlock, key []byte, last int) int {
	low, high := 0, last+1
	for low < high {
		mid := low + (high-low)/2
		mb := blocks[mid]
		if mb.rows == 0 || bytes.Compare(mb.keyAt(mb.rows-1), key) < 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

func reverseFirstMemRow(mb *memPAXBlock, key []byte) int {
	low, high := 0, mb.rows
	for low < high {
		mid := low + (high-low)/2
		if bytes.Compare(mb.keyAt(mid), key) < 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

type memRangeItem struct {
	start, end []byte
	timestamp  model.Timestamp
	ordinal    uint64
}

type memCursorState struct {
	direct     *memDirectCursor
	blocks     []*memPAXBlock
	direction  storage.ScanDirection
	nextBlock  int
	row        int
	lease      *blockLease
	leaseBlock int
	// Reverse scan state
	revRanges         []memRangeItem
	revRangeAt        int
	revKey            []byte
	revGroupBlock     int
	revGroupRow       int
	revGroupLastBlock int
	revGroupLastRow   int
	revGroupActive    bool
	revBlock          int
	revRow            int
	revPoint          versionRow
	revHasPt          bool
}

func newMemVersionCursor(blocks []*memPAXBlock, direction storage.ScanDirection, maxBytes uint64, memory *sourceMemory) *runVersionCursor {
	state := &memCursorState{
		blocks:     blocks,
		direction:  direction,
		leaseBlock: -1,
		revBlock:   len(blocks) - 1,
		revRow:     -1,
	}
	if direction == storage.ScanReverse {
		// Collect range tombstones across all memtable blocks, sorted by
		// end DESC, version DESC, start ASC (identical to SST range index).
		for _, mb := range blocks {
			for r := 0; r < mb.rows; r++ {
				rec := mb.vis[r*paxVersionSize:]
				op := storage.MutationOp(rec[16])
				if op != storage.MutationDeleteRange {
					continue
				}
				kOff := uint64(binary.LittleEndian.Uint32(rec[24:]))
				kLen := uint64(binary.LittleEndian.Uint32(rec[28:]))
				eOff := uint64(binary.LittleEndian.Uint32(rec[32:]))
				eLen := uint64(binary.LittleEndian.Uint32(rec[36:]))
				ts := model.Timestamp(int64(binary.LittleEndian.Uint64(rec[0:])))
				ord := binary.LittleEndian.Uint64(rec[8:])
				state.revRanges = append(state.revRanges, memRangeItem{
					start:     mb.vis[kOff : kOff+kLen],
					end:       mb.vis[eOff : eOff+eLen],
					timestamp: ts,
					ordinal:   ord,
				})
			}
		}
		slices.SortFunc(state.revRanges, func(a, b memRangeItem) int {
			if c := bytes.Compare(b.end, a.end); c != 0 {
				return c
			}
			if c := storage.CompareVersion(b.timestamp, b.ordinal, a.timestamp, a.ordinal); c != 0 {
				return c
			}
			return bytes.Compare(a.start, b.start)
		})
	}
	return &runVersionCursor{mem: state, maxBytes: maxBytes, memory: memory}
}

func (cursor *runVersionCursor) openMemLease(mb *memPAXBlock) (*blockLease, error) {
	header := uint64(unsafe.Sizeof(blockLease{}))
	if err := cursor.memory.reserve(header); err != nil {
		return nil, err
	}
	block, err := mb.openView(cursor.maxBytes-header, cursor.memory)
	if err != nil {
		cursor.memory.release(header)
		return nil, err
	}
	return &blockLease{block: block, references: 1}, nil
}

func (cursor *runVersionCursor) ensureMemLease(blockIdx int) error {
	state := cursor.mem
	if state.lease != nil && state.leaseBlock == blockIdx {
		return nil
	}
	if state.lease != nil {
		if err := state.lease.release(); err != nil {
			state.lease = nil
			state.leaseBlock = -1
			return err
		}
		state.lease = nil
		state.leaseBlock = -1
	}
	lease, err := cursor.openMemLease(state.blocks[blockIdx])
	if err != nil {
		return err
	}
	state.lease = lease
	state.leaseBlock = blockIdx
	return nil
}

func (cursor *runVersionCursor) nextMem(ctx context.Context) (versionRow, error) {
	state := cursor.mem
	if state.direct != nil {
		if cursor.snapshotTS > 0 && state.direct.snapshotTS == 0 {
			state.direct.snapshotTS = cursor.snapshotTS
		}
		return state.direct.next(ctx)
	}
	if state.direction == storage.ScanReverse {
		return cursor.nextMemReverse(ctx)
	}
	for {
		if err := ctx.Err(); err != nil {
			return versionRow{}, err
		}
		if state.lease == nil || state.row >= state.lease.block.Rows() {
			if state.lease != nil {
				if err := state.lease.release(); err != nil {
					state.lease = nil
					state.leaseBlock = -1
					return versionRow{}, err
				}
				state.lease = nil
				state.leaseBlock = -1
			}
			for state.nextBlock < len(state.blocks) && cursor.snapshotTS > 0 && state.blocks[state.nextBlock].minCommitTS > cursor.snapshotTS {
				state.nextBlock++
			}
			if state.nextBlock >= len(state.blocks) {
				return versionRow{}, io.EOF
			}
			if err := cursor.ensureMemLease(state.nextBlock); err != nil {
				return versionRow{}, err
			}
			state.row = 0
			state.nextBlock++
		}
		key, end, ts, ord, kind, err := state.lease.block.Version(state.row)
		if err != nil {
			return versionRow{}, err
		}
		row := versionRow{lease: state.lease, row: state.row, key: key, end: end, timestamp: ts, ordinal: ord, kind: kind}
		state.row++
		return row, nil
	}
}

func (cursor *runVersionCursor) nextMemReverse(ctx context.Context) (versionRow, error) {
	state := cursor.mem
	if !state.revHasPt {
		pt, err := cursor.nextMemReversePoint(ctx)
		if err != nil && err != io.EOF {
			return versionRow{}, err
		}
		state.revPoint, state.revHasPt = pt, err == nil
	}
	if state.revRangeAt < len(state.revRanges) {
		r := state.revRanges[state.revRangeAt]
		if !state.revHasPt || bytes.Compare(r.end, state.revPoint.key) > 0 {
			state.revRangeAt++
			return versionRow{key: r.start, end: r.end, timestamp: r.timestamp, ordinal: r.ordinal, kind: storage.MutationDeleteRange}, nil
		}
	}
	if !state.revHasPt {
		return versionRow{}, io.EOF
	}
	pt := state.revPoint
	state.revPoint = versionRow{}
	state.revHasPt = false
	return pt, nil
}

func (cursor *runVersionCursor) nextMemReversePoint(ctx context.Context) (versionRow, error) {
	state := cursor.mem
	for {
		if err := ctx.Err(); err != nil {
			return versionRow{}, err
		}
		// Stream remaining versions of the current cross-block key group in
		// forward block/row order (strictly descending commitTS, ordinal).
		if state.revGroupActive {
			for state.revGroupBlock <= state.revGroupLastBlock {
				mb := state.blocks[state.revGroupBlock]
				endRow := mb.rows - 1
				if state.revGroupBlock == state.revGroupLastBlock {
					endRow = state.revGroupLastRow
				}
				if mb.rows == 0 || (cursor.snapshotTS > 0 && mb.minCommitTS > cursor.snapshotTS) || state.revGroupRow > endRow {
					state.revGroupBlock++
					state.revGroupRow = 0
					continue
				}
				break
			}
			if state.revGroupBlock > state.revGroupLastBlock {
				state.revGroupActive = false
				continue
			}
			if err := cursor.ensureMemLease(state.revGroupBlock); err != nil {
				return versionRow{}, err
			}
			rowIdx := state.revGroupRow
			state.revGroupRow++
			key, end, ts, ord, kind, err := state.lease.block.Version(rowIdx)
			if err != nil {
				return versionRow{}, err
			}
			if !bytes.Equal(key, state.revKey) {
				return versionRow{}, storage.ErrCorruptStorage
			}
			if kind == storage.MutationDeleteRange {
				continue
			}
			return versionRow{lease: state.lease, row: rowIdx, key: key, end: end, timestamp: ts, ordinal: ord, kind: kind}, nil
		}

		// Skip empty or snapshot-pruned blocks to find the next key's trailing block.
		for state.revBlock >= 0 {
			mb := state.blocks[state.revBlock]
			if mb.rows == 0 || (cursor.snapshotTS > 0 && mb.minCommitTS > cursor.snapshotTS) {
				state.revBlock--
				state.revRow = -1
				continue
			}
			break
		}
		if state.revBlock < 0 {
			if state.lease != nil {
				if err := state.lease.release(); err != nil {
					state.lease = nil
					state.leaseBlock = -1
					return versionRow{}, err
				}
				state.lease = nil
				state.leaseBlock = -1
			}
			return versionRow{}, io.EOF
		}

		lastBlock := state.revBlock
		endRow := state.revRow
		if endRow < 0 {
			endRow = state.blocks[lastBlock].rows - 1
		}
		targetKey := state.blocks[lastBlock].keyAt(endRow)
		state.revKey = append(state.revKey[:0], targetKey...)

		firstBlock := reverseFirstMemBlock(state.blocks, state.revKey, lastBlock)
		if firstBlock > lastBlock {
			return versionRow{}, storage.ErrCorruptStorage
		}
		firstRow := reverseFirstMemRow(state.blocks[firstBlock], state.revKey)
		if firstRow >= state.blocks[firstBlock].rows || !bytes.Equal(state.blocks[firstBlock].keyAt(firstRow), state.revKey) {
			return versionRow{}, storage.ErrCorruptStorage
		}

		// Position predecessor strictly before [firstBlock:firstRow].
		if firstRow > 0 {
			state.revBlock = firstBlock
			state.revRow = firstRow - 1
		} else {
			state.revBlock = firstBlock - 1
			state.revRow = -1
		}

		state.revGroupBlock = firstBlock
		state.revGroupRow = firstRow
		state.revGroupLastBlock = lastBlock
		state.revGroupLastRow = endRow
		state.revGroupActive = true
	}
}

func (state *memCursorState) close() error {
	if state.direct != nil {
		state.direct.close()
		state.direct = nil
	}
	var err error
	if state.lease != nil {
		err = errors.Join(err, state.lease.release())
		state.lease = nil
	}
	state.leaseBlock = -1
	state.blocks = nil
	state.revRanges = nil
	state.revRangeAt = 0
	state.revKey = nil
	state.revGroupBlock = 0
	state.revGroupRow = 0
	state.revGroupLastBlock = 0
	state.revGroupLastRow = 0
	state.revGroupActive = false
	state.revBlock = -1
	state.revRow = -1
	state.revPoint = versionRow{}
	state.revHasPt = false
	return err
}

// prefixNext returns the smallest byte slice strictly greater than every
// extension of prefix, or ok=false when prefix is empty or all 0xff bytes.
func prefixNext(prefix []byte) ([]byte, bool) {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xff {
			next := make([]byte, i+1)
			copy(next, prefix[:i+1])
			next[i]++
			return next, true
		}
	}
	return nil, false
}

// memDirectCursor serves VectorizedScan directly from memTargetState's ordered
// AVL tree using O(log M + K) span seeking without PAX-encoding the memtable.
type memDirectCursor struct {
	state      *memTargetState
	spans      []encodedSpan
	direction  storage.ScanDirection
	snapshotTS model.Timestamp

	// Forward span-seeking state
	spanIdx      int
	hasTreeCur   bool
	treeCur      ordered.Cursor[memVersionKey, *memEntry]
	fwdRanges    []*memEntry
	fwdRangeIdx  int
	fwdRangeMode bool

	// Reverse span-seeking state
	revRanges     []*memEntry
	revRangeIdx   int
	revSpanIdx    int
	revHasTreeCur bool
	revTreeCur    ordered.Cursor[memVersionKey, *memEntry]
	revPeekValid  bool
	revPeekEntry  *memEntry
	revGroup      []*memEntry
	revGroupIdx   int
	revPoint      versionRow
	revHasPt      bool
}

func newDirectMemVersionCursor(state *memTargetState, spans []encodedSpan, direction storage.ScanDirection, snapshotTS model.Timestamp) *runVersionCursor {
	d := &memDirectCursor{
		state:      state,
		spans:      spans,
		direction:  direction,
		snapshotTS: snapshotTS,
		revSpanIdx: len(spans) - 1,
	}
	if len(state.ranges) > 0 && len(spans) > 0 {
		firstLower := spans[0].lower
		lastUpper := spans[len(spans)-1].upper
		filtered := make([]*memEntry, 0, len(state.ranges))
		for _, r := range state.ranges {
			if snapshotTS > 0 && r.commitTS > snapshotTS {
				continue
			}
			if compareCuts(keyCut{prefix: r.key}, lastUpper) >= 0 {
				continue
			}
			if compareCuts(keyCut{prefix: r.endKey}, firstLower) <= 0 {
				continue
			}
			filtered = append(filtered, r)
		}
		if direction == storage.ScanReverse {
			slices.SortFunc(filtered, func(a, b *memEntry) int {
				if c := bytes.Compare(b.endKey, a.endKey); c != 0 {
					return c
				}
				if c := storage.CompareVersion(b.commitTS, b.ordinal, a.commitTS, a.ordinal); c != 0 {
					return c
				}
				return bytes.Compare(a.key, b.key)
			})
			d.revRanges = filtered
		} else {
			slices.SortFunc(filtered, func(a, b *memEntry) int {
				if c := bytes.Compare(a.key, b.key); c != 0 {
					return c
				}
				return storage.CompareVersion(b.commitTS, b.ordinal, a.commitTS, a.ordinal)
			})
			d.fwdRanges = filtered
			d.fwdRangeMode = len(filtered) > 0
		}
	}
	return &runVersionCursor{
		mem: &memCursorState{
			direct:     d,
			direction:  direction,
			leaseBlock: -1,
			revBlock:   -1,
			revRow:     -1,
		},
		snapshotTS: snapshotTS,
	}
}

func (d *memDirectCursor) next(ctx context.Context) (versionRow, error) {
	if d.direction == storage.ScanReverse {
		return d.nextReverse(ctx)
	}
	return d.nextForward(ctx)
}

func (d *memDirectCursor) nextForward(ctx context.Context) (versionRow, error) {
	for {
		if err := ctx.Err(); err != nil {
			return versionRow{}, err
		}
		if d.spanIdx >= len(d.spans) {
			return versionRow{}, io.EOF
		}
		span := d.spans[d.spanIdx]
		if d.fwdRangeMode {
			for d.fwdRangeIdx < len(d.fwdRanges) {
				r := d.fwdRanges[d.fwdRangeIdx]
				if compareCuts(keyCut{prefix: r.key}, span.lower) >= 0 {
					break
				}
				d.fwdRangeIdx++
				if compareCuts(keyCut{prefix: r.endKey}, span.lower) > 0 {
					return versionRow{
						key:       r.key,
						end:       r.endKey,
						timestamp: r.commitTS,
						ordinal:   r.ordinal,
						kind:      storage.MutationDeleteRange,
					}, nil
				}
			}
			d.fwdRangeMode = false
		}
		if !d.hasTreeCur {
			if span.lower.infinity < 0 {
				d.treeCur = d.state.entries.First(false)
				d.hasTreeCur = true
			} else if span.lower.infinity > 0 {
				d.spanIdx++
				continue
			} else if !span.lower.after {
				d.treeCur = d.state.entries.Seek(memVersionKey{key: span.lower.prefix, commitTS: math.MaxInt64, ordinal: math.MaxUint64}, false)
				d.hasTreeCur = true
			} else {
				nextPrefix, ok := prefixNext(span.lower.prefix)
				if !ok {
					d.spanIdx = len(d.spans)
					return versionRow{}, io.EOF
				}
				d.treeCur = d.state.entries.Seek(memVersionKey{key: nextPrefix, commitTS: math.MaxInt64, ordinal: math.MaxUint64}, false)
				d.hasTreeCur = true
			}
		}
		k, e, ok := d.treeCur.Next()
		if !ok || compareCuts(keyCut{prefix: k.key}, span.upper) >= 0 {
			d.treeCur.Close()
			d.hasTreeCur = false
			for d.fwdRangeIdx < len(d.fwdRanges) && compareCuts(keyCut{prefix: d.fwdRanges[d.fwdRangeIdx].key}, span.upper) < 0 {
				d.fwdRangeIdx++
			}
			d.spanIdx++
			if d.spanIdx < len(d.spans) && d.fwdRangeIdx < len(d.fwdRanges) {
				d.fwdRangeMode = true
			}
			continue
		}
		if d.snapshotTS > 0 && e.commitTS > d.snapshotTS {
			continue
		}
		if e.op == storage.MutationDeleteRange {
			return versionRow{
				key:       e.key,
				end:       e.endKey,
				timestamp: e.commitTS,
				ordinal:   e.ordinal,
				kind:      storage.MutationDeleteRange,
			}, nil
		}
		return versionRow{
			key:       e.key,
			timestamp: e.commitTS,
			ordinal:   e.ordinal,
			kind:      e.op,
			mem:       e,
		}, nil
	}
}

func (d *memDirectCursor) nextReverse(ctx context.Context) (versionRow, error) {
	if !d.revHasPt {
		pt, err := d.nextReversePoint(ctx)
		if err != nil && err != io.EOF {
			return versionRow{}, err
		}
		d.revPoint, d.revHasPt = pt, err == nil
	}
	if d.revRangeIdx < len(d.revRanges) {
		r := d.revRanges[d.revRangeIdx]
		if !d.revHasPt || bytes.Compare(r.endKey, d.revPoint.key) > 0 {
			d.revRangeIdx++
			return versionRow{
				key:       r.key,
				end:       r.endKey,
				timestamp: r.commitTS,
				ordinal:   r.ordinal,
				kind:      storage.MutationDeleteRange,
			}, nil
		}
	}
	if !d.revHasPt {
		return versionRow{}, io.EOF
	}
	pt := d.revPoint
	d.revPoint = versionRow{}
	d.revHasPt = false
	return pt, nil
}

func (d *memDirectCursor) nextReversePoint(ctx context.Context) (versionRow, error) {
	for {
		if err := ctx.Err(); err != nil {
			return versionRow{}, err
		}
		if d.revGroupIdx < len(d.revGroup) {
			e := d.revGroup[d.revGroupIdx]
			d.revGroupIdx++
			return versionRow{
				key:       e.key,
				timestamp: e.commitTS,
				ordinal:   e.ordinal,
				kind:      e.op,
				mem:       e,
			}, nil
		}
		d.revGroup = d.revGroup[:0]
		d.revGroupIdx = 0

		if d.revSpanIdx < 0 {
			return versionRow{}, io.EOF
		}
		span := d.spans[d.revSpanIdx]
		if !d.revHasTreeCur {
			d.revPeekValid = false
			d.revPeekEntry = nil
			if span.upper.infinity > 0 {
				d.revTreeCur = d.state.entries.First(true)
				d.revHasTreeCur = true
			} else if span.upper.infinity < 0 {
				d.revSpanIdx--
				continue
			} else if span.upper.after {
				if nextPrefix, ok := prefixNext(span.upper.prefix); ok {
					d.revTreeCur = d.state.entries.Seek(memVersionKey{key: nextPrefix, commitTS: math.MaxInt64, ordinal: math.MaxUint64}, true)
				} else {
					d.revTreeCur = d.state.entries.First(true)
				}
				d.revHasTreeCur = true
			} else {
				d.revTreeCur = d.state.entries.Seek(memVersionKey{key: span.upper.prefix, commitTS: math.MaxInt64, ordinal: math.MaxUint64}, true)
				d.revHasTreeCur = true
			}
		}

		var first *memEntry
		for {
			var e *memEntry
			if d.revPeekValid {
				e = d.revPeekEntry
				d.revPeekValid = false
				d.revPeekEntry = nil
			} else {
				_, nextE, ok := d.revTreeCur.Next()
				if ok {
					e = nextE
				}
			}
			if e == nil || compareCuts(keyCut{prefix: e.key}, span.lower) < 0 {
				d.revTreeCur.Close()
				d.revHasTreeCur = false
				d.revPeekValid = false
				d.revPeekEntry = nil
				d.revSpanIdx--
				first = nil
				break
			}
			if compareCuts(keyCut{prefix: e.key}, span.upper) >= 0 {
				continue
			}
			if e.op == storage.MutationDeleteRange || (d.snapshotTS > 0 && e.commitTS > d.snapshotTS) {
				continue
			}
			first = e
			break
		}
		if first == nil {
			continue
		}
		d.revGroup = append(d.revGroup[:0], first)
		for {
			_, nextE, ok := d.revTreeCur.Next()
			if !ok {
				break
			}
			if !bytes.Equal(nextE.key, first.key) {
				d.revPeekValid = true
				d.revPeekEntry = nextE
				break
			}
			if nextE.op == storage.MutationDeleteRange || (d.snapshotTS > 0 && nextE.commitTS > d.snapshotTS) {
				continue
			}
			d.revGroup = append(d.revGroup, nextE)
		}
		slices.Reverse(d.revGroup)
		d.revGroupIdx = 0
	}
}

func (d *memDirectCursor) close() {
	if d.hasTreeCur {
		d.treeCur.Close()
		d.hasTreeCur = false
	}
	if d.revHasTreeCur {
		d.revTreeCur.Close()
		d.revHasTreeCur = false
	}
	d.state = nil
	d.spans = nil
	d.fwdRanges = nil
	d.revRanges = nil
	d.revPeekValid = false
	d.revPeekEntry = nil
	d.revGroup = nil
	d.revPoint = versionRow{}
	d.revHasPt = false
}
