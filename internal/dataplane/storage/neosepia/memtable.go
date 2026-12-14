package neosepia

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"slices"
	"sync"
	"unsafe"

	"github.com/gosuda/supersql-alpha/clock"
	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/ordered"
)

const (
	defaultMemtableMaxBytes     = uint64(4 << 20)
	defaultMemtableMaxMutations = uint64(4096)
	minMemtableBudgetBytes      = uint64(16 << 10)
	defaultMemtableNodeBudget   = uint64(64 << 20)
)

func memtableMaxBytes(limits Limits) uint64 {
	return min(defaultMemtableMaxBytes, limits.WriteBytes/4, limits.OverlayBytes/2, limits.ResidentBytes/4, limits.PublicationBytes/4)
}

func memtableHardMaxBytes(limits Limits) uint64 {
	return max(saturatingMulU64(memtableMaxBytes(limits), 4), limits.ResidentBytes)
}

func memtableNodeBudget(limits Limits) uint64 {
	return max(defaultMemtableNodeBudget, limits.ResidentBytes)
}

func memtableEnabled(limits Limits) bool {
	return limits.MaxFiles > 4 && memtableMaxBytes(limits) >= minMemtableBudgetBytes
}

// memVersionKey orders versions in exact PAX/MVCC order:
// key ascending, commitTS descending, ordinal descending.
type memVersionKey struct {
	key      []byte
	commitTS model.Timestamp
	ordinal  uint64
}

func (a memVersionKey) Compare(b memVersionKey) int {
	if c := bytes.Compare(a.key, b.key); c != 0 {
		return c
	}
	if a.commitTS != b.commitTS {
		if a.commitTS > b.commitTS {
			return -1
		}
		return 1
	}
	if a.ordinal != b.ordinal {
		if a.ordinal > b.ordinal {
			return -1
		}
		return 1
	}
	return 0
}

type memEntry struct {
	target    storage.ObjectRef
	key       []byte
	endKey    []byte
	commitTS  model.Timestamp
	ordinal   uint64
	op        storage.MutationOp
	columnIDs []model.ColumnID
	values    []model.Value
	bytes     uint64
}

type memTargetState struct {
	entries ordered.Tree[memVersionKey, *memEntry]
	ranges  []*memEntry
	layouts map[uint64]storage.ObjectLayout
	bytes   uint64
	rows    uint64
}

func (s *memTargetState) cloneShallow() *memTargetState {
	if s == nil {
		return &memTargetState{layouts: make(map[uint64]storage.ObjectLayout)}
	}
	layouts := make(map[uint64]storage.ObjectLayout, len(s.layouts))
	for k, v := range s.layouts {
		layouts[k] = v
	}
	ranges := make([]*memEntry, len(s.ranges))
	copy(ranges, s.ranges)
	return &memTargetState{
		entries: s.entries,
		ranges:  ranges,
		layouts: layouts,
		bytes:   s.bytes,
		rows:    s.rows,
	}
}

type memCommitRecord struct {
	decision runDecision
	epoch    clock.Epoch
}

type memPAXBlock struct {
	data        []byte
	target      storage.ObjectRef
	rows        int
	columns     int
	descriptors []byte
	vis         []byte
	blobs       []toastBlob
	blobEntries []sstBlobEntry
	minCommitTS model.Timestamp
	maxCommitTS model.Timestamp
}

func (mb *memPAXBlock) openView(maxBytes uint64, memory *sourceMemory) (*paxBlock, error) {
	encoded := uint64(len(mb.data))
	if encoded > maxBytes {
		return nil, columnar.ErrBatchBudget
	}
	decodedBudget := maxBytes - encoded
	if decodedBudget < uint64(unsafe.Sizeof(paxBlock{})) {
		return nil, columnar.ErrBatchBudget
	}
	reserved := encoded + uint64(unsafe.Sizeof(paxBlock{}))
	if err := memory.reserve(reserved); err != nil {
		return nil, err
	}
	b := &paxBlock{
		data:         mb.data,
		memory:       memory,
		encodedBytes: encoded,
		target:       mb.target,
		rows:         mb.rows,
		columns:      mb.columns,
		descriptors:  mb.descriptors,
		vis:          mb.vis,
		budget:       decodedBudget,
		used:         uint64(unsafe.Sizeof(paxBlock{})),
	}
	if len(mb.blobs) > 0 {
		b.blobReader = memBlobReader{blobs: mb.blobs}
		b.blobs = mb.blobEntries
	}
	return b, nil
}

// memtableSnapshot is an immutable, concurrency-safe view of buffered committed
// mutations captured at OpenSnapshot time.
type memtableSnapshot struct {
	targets       map[objectGeneration]*memTargetState
	commits       []memCommitRecord
	firstPos      uint64
	lastPos       uint64
	firstCommitTS model.Timestamp
	lastCommitTS  model.Timestamp
	totalBytes    uint64
	totalMuts     uint64

	blockMu   sync.Mutex
	paxBlocks map[objectGeneration][]*memPAXBlock
}

// memtable buffers durably WAL-committed mutations in memory until flushed into
// coalesced NSSST004 PAX SST runs. Protected by Backend.mu.
type memtable struct {
	targets       map[objectGeneration]*memTargetState
	commits       []memCommitRecord
	firstPos      uint64
	lastPos       uint64
	firstCommitTS model.Timestamp
	lastCommitTS  model.Timestamp
	totalBytes    uint64
	totalMuts     uint64
	cachedSnap    *memtableSnapshot
}

func (m *memtable) empty() bool {
	return m == nil || len(m.commits) == 0
}

func (m *memtable) nodeBytes() uint64 {
	if m == nil {
		return 0
	}
	var total uint64
	for _, state := range m.targets {
		total = saturatingAddU64(total, state.entries.NodeBytes())
	}
	return total
}

func (m *memtable) shouldFlush(limits Limits) bool {
	return m.shouldFlushThreshold(memtableMaxBytes(limits))
}

func (m *memtable) shouldFlushThreshold(maxBytes uint64) bool {
	if m.empty() {
		return false
	}
	return m.totalBytes >= maxBytes || m.totalMuts >= defaultMemtableMaxMutations
}

func (m *memtable) pendingRunCount() uint64 {
	if m.empty() {
		return 0
	}
	return uint64(len(m.commits)) * max(uint64(1), uint64(len(m.targets)))
}

func (m *memtable) reset() {
	m.targets = nil
	m.commits = nil
	m.firstPos = 0
	m.lastPos = 0
	m.firstCommitTS = 0
	m.lastCommitTS = 0
	m.totalBytes = 0
	m.totalMuts = 0
	m.cachedSnap = nil
}

func (m *memtable) snapshot() *memtableSnapshot {
	if m.empty() {
		return nil
	}
	if m.cachedSnap != nil {
		return m.cachedSnap
	}
	targets := make(map[objectGeneration]*memTargetState, len(m.targets))
	for k, v := range m.targets {
		targets[k] = v.cloneShallow()
	}
	commits := make([]memCommitRecord, len(m.commits))
	copy(commits, m.commits)
	snap := &memtableSnapshot{
		targets:       targets,
		commits:       commits,
		firstPos:      m.firstPos,
		lastPos:       m.lastPos,
		firstCommitTS: m.firstCommitTS,
		lastCommitTS:  m.lastCommitTS,
		totalBytes:    m.totalBytes,
		totalMuts:     m.totalMuts,
	}
	m.cachedSnap = snap
	return snap
}

func (m *memtable) validateFence(fence storage.ReadFence) (handled bool, err error) {
	if m.empty() {
		return false, nil
	}
	if fence.LogPosition > m.lastPos {
		return true, storage.ErrSnapshotNotClosed
	}
	if fence.LogPosition >= m.firstPos {
		idx := int(fence.LogPosition - m.firstPos)
		if m.commits[idx].decision.CommitTS > fence.ClosedTS {
			return true, storage.ErrSnapshotNotClosed
		}
		if idx+1 < len(m.commits) && m.commits[idx+1].decision.CommitTS <= fence.ClosedTS {
			return true, storage.ErrSnapshotNotClosed
		}
		return true, nil
	}
	// fence.LogPosition < m.firstPos => ClosedTS must strictly precede firstCommitTS.
	if m.firstCommitTS <= fence.ClosedTS {
		return true, storage.ErrSnapshotNotClosed
	}
	return false, nil
}

func copyObjectLayout(ctx context.Context, layout storage.ObjectLayout, maxRowBytes uint64) (storage.ObjectLayout, error) {
	cols := make([]storage.ColumnLayout, len(layout.Columns))
	for i, c := range layout.Columns {
		cols[i] = c
		if len(c.Children) > 0 {
			cols[i].Children = slices.Clone(c.Children)
		}
		if c.HasMissingValue {
			v, _, err := model.CopyValue(ctx, c.MissingValue, maxRowBytes)
			if err != nil {
				return storage.ObjectLayout{}, err
			}
			cols[i].MissingValue = v
		}
	}
	return storage.ObjectLayout{Target: layout.Target, Columns: cols}, nil
}

// stageBatch copies a durably WAL-committed MutationBatch into the memtable.
func (m *memtable) stageBatch(ctx context.Context, decision runDecision, epoch clock.Epoch, batch storage.MutationBatch, maxRowBytes uint64) error {
	return m.stageBatchWithBudget(ctx, decision, epoch, batch, maxRowBytes, memtableNodeBudget(Limits{}))
}

func (m *memtable) stageBatchWithBudget(ctx context.Context, decision runDecision, epoch clock.Epoch, batch storage.MutationBatch, maxRowBytes, nodeBudget uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.targets == nil {
		m.targets = make(map[objectGeneration]*memTargetState)
	}
	cursor, err := batch.OpenMutations(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = cursor.Close() }()

	if maxRowBytes == 0 {
		maxRowBytes = defaultMemtableNodeBudget
	}
	if nodeBudget == 0 {
		nodeBudget = defaultMemtableNodeBudget
	}
	var totalNodeBytes uint64
	for _, existing := range m.targets {
		totalNodeBytes = saturatingAddU64(totalNodeBytes, existing.entries.NodeBytes())
	}
	addedTargets := make(map[objectGeneration]*memTargetState)
	var addedBytes uint64
	var addedMuts uint64
	for {
		mut, nextErr := cursor.Next(ctx)
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			return nextErr
		}
		key := targetGeneration(mut.Target)
		state := addedTargets[key]
		if state == nil {
			state = m.targets[key].cloneShallow()
			addedTargets[key] = state
		}
		if _, exists := state.layouts[mut.Target.DescriptorVersion]; !exists {
			layout, ok := batch.Layout(mut.Target)
			if !ok {
				return storage.ErrInvalidLayout
			}
			ownedLayout, err := copyObjectLayout(ctx, layout, maxRowBytes)
			if err != nil {
				return err
			}
			state.layouts[mut.Target.DescriptorVersion] = ownedLayout
		}
		entry := &memEntry{
			target:   mut.Target,
			key:      bytes.Clone(mut.Key),
			endKey:   bytes.Clone(mut.EndKey),
			commitTS: decision.CommitTS,
			ordinal:  mut.Ordinal,
			op:       mut.Op,
		}
		entryBytes := uint64(unsafe.Sizeof(memEntry{})) + uint64(len(entry.key)+len(entry.endKey))
		if mut.Op == storage.MutationUpsert {
			entry.columnIDs = slices.Clone(mut.ColumnIDs)
			entry.values = make([]model.Value, len(mut.Values))
			entryBytes += uint64(len(entry.columnIDs))*4 + uint64(len(entry.values))*uint64(unsafe.Sizeof(model.Value{}))
			remainingRowBytes := maxRowBytes
			for i, v := range mut.Values {
				owned, alloc, err := model.CopyValue(ctx, v, remainingRowBytes)
				if err != nil {
					return err
				}
				entry.values[i] = owned
				remainingRowBytes -= alloc
				entryBytes += alloc
			}
		}
		entry.bytes = entryBytes
		vk := memVersionKey{key: entry.key, commitTS: entry.commitTS, ordinal: entry.ordinal}
		prevNodeBytes := state.entries.NodeBytes()
		if totalNodeBytes >= nodeBudget {
			return ordered.ErrBudget
		}
		nextTree, _, err := state.entries.Set(vk, entry, nodeBudget-totalNodeBytes)
		if err != nil {
			return err
		}
		state.entries = nextTree
		if nextNodeBytes := nextTree.NodeBytes(); nextNodeBytes >= prevNodeBytes {
			totalNodeBytes = saturatingAddU64(totalNodeBytes, nextNodeBytes-prevNodeBytes)
		} else {
			totalNodeBytes -= prevNodeBytes - nextNodeBytes
		}
		if entry.op == storage.MutationDeleteRange {
			state.ranges = append(state.ranges, entry)
		}
		state.bytes += entryBytes
		state.rows++
		addedBytes += entryBytes
		addedMuts++
	}
	for k, v := range addedTargets {
		m.targets[k] = v
	}
	if len(m.commits) == 0 {
		m.firstPos = decision.Position
		m.firstCommitTS = decision.CommitTS
	}
	m.lastPos = decision.Position
	m.lastCommitTS = decision.CommitTS
	m.commits = append(m.commits, memCommitRecord{decision: decision, epoch: epoch})
	m.totalBytes += addedBytes
	m.totalMuts += addedMuts
	m.cachedSnap = nil
	return nil
}

// lookup performs an O(log N) point read on the immutable memtableSnapshot.
// Returns (row, found, deleted, err). When found==true, the memtable is
// authoritative (strictly newer than all flushed SSTs).
func (snap *memtableSnapshot) lookup(ctx context.Context, request storage.ReadRequest, timestamp model.Timestamp, maxBytes uint64) (model.Row, bool, bool, error) {
	if snap == nil || len(snap.commits) == 0 || timestamp < snap.firstCommitTS {
		return model.Row{}, false, false, nil
	}
	if err := ctx.Err(); err != nil {
		return model.Row{}, false, false, err
	}
	state := snap.targets[targetGeneration(request.Target)]
	if state == nil || state.rows == 0 {
		return model.Row{}, false, false, nil
	}

	// Find newest visible point version for request.Key with commitTS <= timestamp.
	var point *memEntry
	cur := state.entries.Seek(memVersionKey{key: request.Key, commitTS: timestamp, ordinal: math.MaxUint64}, false)
	for {
		k, e, ok := cur.Next()
		if !ok || !bytes.Equal(k.key, request.Key) {
			break
		}
		if e.op == storage.MutationDeleteRange {
			continue
		}
		if e.commitTS <= timestamp {
			point = e
			break
		}
	}

	// Check if any visible range tombstone suppresses point (or older SST versions).
	var coveringRange *memEntry
	for _, r := range state.ranges {
		if r.commitTS > timestamp {
			continue
		}
		if bytes.Compare(r.key, request.Key) <= 0 && bytes.Compare(request.Key, r.endKey) < 0 {
			if coveringRange == nil || storage.CompareVersion(r.commitTS, r.ordinal, coveringRange.commitTS, coveringRange.ordinal) > 0 {
				coveringRange = r
			}
		}
	}

	if point == nil && coveringRange == nil {
		return model.Row{}, false, false, nil
	}
	if coveringRange != nil && (point == nil || storage.CompareVersion(coveringRange.commitTS, coveringRange.ordinal, point.commitTS, point.ordinal) > 0) {
		return model.Row{}, true, true, nil
	}
	if point.op == storage.MutationDelete {
		return model.Row{}, true, true, nil
	}
	if err := validateScanTarget(request.Target, point.target); err != nil {
		return model.Row{}, false, false, err
	}
	row, err := materializeMemPoint(ctx, point, request, maxBytes)
	if err != nil {
		return model.Row{}, false, false, err
	}
	return row, true, false, nil
}

func materializeMemPoint(ctx context.Context, entry *memEntry, request storage.ReadRequest, maxBytes uint64) (model.Row, error) {
	fixed := uint64(unsafe.Sizeof(model.Row{})) + uint64(len(entry.key))
	valueSize := uint64(unsafe.Sizeof(model.Value{}))
	if fixed > maxBytes || uint64(len(request.ColumnIDs)) > (maxBytes-fixed)/valueSize {
		return model.Row{}, columnar.ErrBatchBudget
	}
	used := fixed + uint64(len(request.ColumnIDs))*valueSize
	result := model.Row{
		Key:      make([]byte, len(entry.key)),
		CommitTS: entry.commitTS,
		Ordinal:  entry.ordinal,
		Values:   make([]model.Value, len(request.ColumnIDs)),
	}
	copy(result.Key, entry.key)
	for i, id := range request.ColumnIDs {
		layout, ok := scanColumnLayout(request.Layout, id)
		if !ok {
			return model.Row{}, storage.ErrInvalidLayout
		}
		var val model.Value
		pos, found := slices.BinarySearch(entry.columnIDs, id)
		if found {
			val = entry.values[pos]
		} else if layout.HasMissingValue {
			val = layout.MissingValue
		} else if layout.Nullable {
			val = model.NullVal(layout.Type.Storage)
		} else {
			return model.Row{}, storage.ErrCorruptStorage
		}
		if val.IsNull && !layout.Nullable {
			return model.Row{}, storage.ErrUnnormalizedBatch
		}
		owned, allocated, err := model.CopyValue(ctx, val, maxBytes-used)
		if errors.Is(err, model.ErrValueBudget) {
			return model.Row{}, errors.Join(columnar.ErrBatchBudget, err)
		}
		if err != nil {
			return model.Row{}, err
		}
		result.Values[i] = owned
		used += allocated
	}
	return result, nil
}

// targetBlocks lazily encodes the memtableSnapshot's entries for target into
// immutable in-memory PAX blocks for VectorizedScan and PlanScan.
func (snap *memtableSnapshot) targetBlocks(ctx context.Context, target storage.ObjectRef, limits blockLimits) ([]*memPAXBlock, error) {
	if snap == nil || len(snap.commits) == 0 {
		return nil, nil
	}
	key := targetGeneration(target)
	state := snap.targets[key]
	if state == nil || state.rows == 0 {
		return nil, nil
	}
	snap.blockMu.Lock()
	if cached, ok := snap.paxBlocks[key]; ok {
		snap.blockMu.Unlock()
		return cached, nil
	}
	snap.blockMu.Unlock()

	blocks, err := buildMemTargetBlocks(ctx, state, 0, limits)
	if err != nil {
		return nil, err
	}

	snap.blockMu.Lock()
	if snap.paxBlocks == nil {
		snap.paxBlocks = make(map[objectGeneration][]*memPAXBlock)
	}
	if cached, ok := snap.paxBlocks[key]; ok {
		snap.blockMu.Unlock()
		return cached, nil
	}
	snap.paxBlocks[key] = blocks
	snap.blockMu.Unlock()
	return blocks, nil
}

func saturatingAddU64(a, b uint64) uint64 {
	if b > math.MaxUint64-a {
		return math.MaxUint64
	}
	return a + b
}

func saturatingMulU64(a, b uint64) uint64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > math.MaxUint64/b {
		return math.MaxUint64
	}
	return a * b
}

func estimateMemValuePAXBytes(v model.Value) uint64 {
	if v.IsNull {
		return 8
	}
	switch v.Type {
	case model.TypeBytes:
		n := uint64(len(v.BytesVal))
		if n > toastThreshold {
			return 13
		}
		return saturatingAddU64(5, n)
	case model.TypeString, model.TypeJSONB, model.TypeUUID, model.TypeNumeric:
		n := uint64(len(v.StrVal))
		if n > toastThreshold {
			return 13
		}
		return saturatingAddU64(5, n)
	case model.TypeVectorF32:
		return saturatingAddU64(8, saturatingMulU64(uint64(len(v.VectorVal)), 4))
	case model.TypeArray:
		total := saturatingAddU64(16, saturatingMulU64(uint64(len(v.Dimensions)), 8))
		for _, elem := range v.ArrayVal {
			total = saturatingAddU64(total, estimateMemValuePAXBytes(elem))
		}
		return total
	case model.TypeComposite:
		total := uint64(8)
		for _, field := range v.ArrayVal {
			total = saturatingAddU64(total, estimateMemValuePAXBytes(field))
		}
		return total
	case model.TypeInterval:
		return 16
	default:
		return 8
	}
}

func estimateMemEntryPAXBytes(e *memEntry) uint64 {
	if e == nil {
		return 0
	}
	est := saturatingAddU64(uint64(len(e.key)), uint64(len(e.endKey)))
	est = saturatingAddU64(est, paxVersionSize+64)
	if e.op == storage.MutationUpsert {
		for _, v := range e.values {
			est = saturatingAddU64(est, estimateMemValuePAXBytes(v))
		}
	}
	return est
}

func countMemTypeLayoutNodes(layouts []model.TypeLayout) uint64 {
	var total uint64
	for _, l := range layouts {
		total = saturatingAddU64(total, 1)
		if len(l.Children) > 0 {
			total = saturatingAddU64(total, countMemTypeLayoutNodes(l.Children))
		}
	}
	return total
}

func estimateMemLayoutBasePAXBytes(layout storage.ObjectLayout) uint64 {
	var cols uint64
	for _, c := range layout.Columns {
		cols = saturatingAddU64(cols, 1)
		if len(c.Children) > 0 {
			cols = saturatingAddU64(cols, countMemTypeLayoutNodes(c.Children))
		}
	}
	return saturatingAddU64(paxHeaderSize, saturatingMulU64(cols, paxColumnSize+8))
}

func encodeMemEntriesBlocks(ctx context.Context, layout storage.ObjectLayout, entries []*memEntry, limits blockLimits) ([]*memPAXBlock, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mb, err := encodeMemEntriesBlock(ctx, layout, entries, limits)
	if errors.Is(err, columnar.ErrBatchBudget) && len(entries) > 1 {
		mid := len(entries) / 2
		left, err := encodeMemEntriesBlocks(ctx, layout, entries[:mid], limits)
		if err != nil {
			return nil, err
		}
		right, err := encodeMemEntriesBlocks(ctx, layout, entries[mid:], limits)
		if err != nil {
			return nil, err
		}
		return append(left, right...), nil
	}
	if err != nil {
		return nil, err
	}
	return []*memPAXBlock{mb}, nil
}

// buildMemTargetBlocks encodes all entries in state (optionally capped at
// maxCommitTS if > 0) into sorted PAX blocks with TOAST blob extraction.
func buildMemTargetBlocks(ctx context.Context, state *memTargetState, maxCommitTS model.Timestamp, limits blockLimits) ([]*memPAXBlock, error) {
	var blocks []*memPAXBlock
	var chunk []*memEntry
	var chunkDesc uint64
	var chunkBytes uint64
	chunkBudget := limits.MaxBytes / 2
	if limits.MaxDecodedBytes > 0 && limits.MaxDecodedBytes/2 < chunkBudget {
		chunkBudget = limits.MaxDecodedBytes / 2
	}

	flushChunk := func() error {
		if len(chunk) == 0 {
			return nil
		}
		layout, ok := state.layouts[chunkDesc]
		if !ok {
			return storage.ErrInvalidLayout
		}
		mbs, err := encodeMemEntriesBlocks(ctx, layout, chunk, limits)
		if err != nil {
			return err
		}
		blocks = append(blocks, mbs...)
		chunk = chunk[:0]
		chunkBytes = 0
		return nil
	}

	cur := state.entries.First(false)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_, e, ok := cur.Next()
		if !ok {
			break
		}
		if maxCommitTS > 0 && e.commitTS > maxCommitTS {
			continue
		}
		estBytes := estimateMemEntryPAXBytes(e)
		if len(chunk) > 0 && (e.target.DescriptorVersion != chunkDesc || len(chunk) >= limits.MaxRows || saturatingAddU64(chunkBytes, estBytes) > chunkBudget) {
			if err := flushChunk(); err != nil {
				return nil, err
			}
		}
		if len(chunk) == 0 {
			chunkDesc = e.target.DescriptorVersion
			chunkBytes = estimateMemLayoutBasePAXBytes(state.layouts[chunkDesc])
		}
		chunk = append(chunk, e)
		chunkBytes = saturatingAddU64(chunkBytes, estBytes)
	}
	if err := flushChunk(); err != nil {
		return nil, err
	}
	return blocks, nil
}

func encodeMemEntriesBlock(ctx context.Context, layout storage.ObjectLayout, entries []*memEntry, limits blockLimits) (*memPAXBlock, error) {
	count := len(entries)
	cols := len(layout.Columns)
	layouts := make([]model.TypeLayout, cols+2)
	keyType := model.Type{ID: 17, Storage: model.TypeBytes}
	layouts[0] = model.TypeLayout{Type: keyType}
	layouts[1] = model.TypeLayout{Type: keyType}
	colIDs := make([]model.ColumnID, cols)
	for i, c := range layout.Columns {
		layouts[i+2] = model.TypeLayout{Type: c.Type, Children: c.Children}
		colIDs[i] = c.ID
	}
	builderBudget := max(limits.MaxDecodedBytes, defaultMemtableNodeBudget)
	builder, err := columnar.NewBuilder(layouts, columnar.BuilderOptions{MaxRows: count, MaxBytes: builderBudget})
	if err != nil {
		return nil, err
	}
	defer func() { _ = builder.Close() }()

	rowVals := make([]model.Value, cols+2)
	commitTS := make([]model.Timestamp, count)
	ordinals := make([]uint64, count)
	kinds := make([]storage.MutationOp, count)
	minTS := entries[0].commitTS
	maxTS := entries[0].commitTS
	hasEnd := false
	for i, e := range entries {
		commitTS[i] = e.commitTS
		ordinals[i] = e.ordinal
		kinds[i] = e.op
		minTS = min(minTS, e.commitTS)
		maxTS = max(maxTS, e.commitTS)
		if e.op == storage.MutationDeleteRange {
			hasEnd = true
		}
		rowVals[0] = model.BytesVal(e.key)
		rowVals[1] = model.BytesVal(e.endKey)
		if e.op == storage.MutationUpsert {
			copy(rowVals[2:], e.values)
		} else {
			for cIdx, col := range layout.Columns {
				rowVals[cIdx+2] = model.NullVal(col.Type.Storage)
			}
		}
		if err := builder.Append(ctx, rowVals); err != nil {
			return nil, err
		}
		clear(rowVals)
	}
	var batch columnar.Batch
	if err := builder.Publish(&batch); err != nil {
		return nil, err
	}
	versions := blockVersions{
		Keys:     batch.Columns[0],
		CommitTS: commitTS,
		Ordinals: ordinals,
		Kinds:    kinds,
	}
	if hasEnd {
		versions.EndKeys = batch.Columns[1]
	}
	payload := columnar.Batch{Length: count, Columns: batch.Columns[2:]}
	data, blobs, err := encodeBlockWithBlobs(ctx, layout.Target, versions, &payload, colIDs, limits)
	if err != nil {
		return nil, err
	}
	parsed, err := openBlock(data, limits)
	if err != nil {
		return nil, err
	}
	mb := &memPAXBlock{
		data:        parsed.data,
		target:      parsed.target,
		rows:        parsed.rows,
		columns:     parsed.columns,
		descriptors: parsed.descriptors,
		vis:         parsed.vis,
		blobs:       blobs,
		minCommitTS: minTS,
		maxCommitTS: maxTS,
	}
	if len(blobs) > 0 {
		mb.blobEntries = make([]sstBlobEntry, len(blobs))
		for i, b := range blobs {
			mb.blobEntries[i] = sstBlobEntry{offset: uint64(i), length: uint64(len(b.data)), crc: b.crc}
		}
	}
	_ = parsed.Close()
	return mb, nil
}

type preparedMemtableFlush struct {
	runs             *preparedRuns
	admission        *runAdmission
	isPartial        bool
	remainingCommits []memCommitRecord
	nextTargets      map[objectGeneration]*memTargetState
	nextBytes        uint64
	nextMuts         uint64
}

func (f *preparedMemtableFlush) Close() error {
	if f == nil {
		return nil
	}
	var err error
	if f.admission != nil {
		err = errors.Join(err, f.admission.Close())
		f.admission = nil
	}
	if f.runs != nil {
		err = errors.Join(err, f.runs.Close())
		f.runs = nil
	}
	return err
}

func (f *preparedMemtableFlush) commit(ctx context.Context, m *memtable) error {
	if f == nil {
		return nil
	}
	if err := f.admission.publish(ctx); err != nil {
		return err
	}
	f.admission = nil
	f.runs.detach()
	f.runs = nil
	if !f.isPartial {
		m.reset()
		return nil
	}
	m.targets = f.nextTargets
	m.commits = f.remainingCommits
	m.firstPos = f.remainingCommits[0].decision.Position
	m.firstCommitTS = f.remainingCommits[0].decision.CommitTS
	m.lastPos = f.remainingCommits[len(f.remainingCommits)-1].decision.Position
	m.lastCommitTS = f.remainingCommits[len(f.remainingCommits)-1].decision.CommitTS
	m.totalBytes = f.nextBytes
	m.totalMuts = f.nextMuts
	m.cachedSnap = nil
	return nil
}

// flushToRuns writes commits [firstPos .. maxPos] from the memtable into
// coalesced NSSST004 PAX SST files and a run manifest (NSRUNS01 if single
// commit, NSRUNS02 if multiple), admits them into runs, and trims the memtable.
func (m *memtable) flushToRuns(ctx context.Context, runsRoot *os.Root, set *runSet, limits Limits, c *storageCipher, maxPos uint64) error {
	prepLimits := limits.preparation()
	prepLimits.File.cipher = c
	return m.flushToRunsWithLimits(ctx, runsRoot, set, prepLimits, limits.PublicationBytes, memtableNodeBudget(limits), maxPos)
}

func (m *memtable) flushToRunsWithLimits(ctx context.Context, runsRoot *os.Root, set *runSet, prepLimits runPreparationLimits, publicationBytes, nodeBudget, maxPos uint64) error {
	if m.empty() {
		return nil
	}
	prepared, err := prepareMemtableFlush(ctx, m.snapshot(), runsRoot, set, prepLimits, publicationBytes, nodeBudget, maxPos)
	if err != nil || prepared == nil {
		return err
	}
	if err := prepared.commit(ctx, m); err != nil {
		return errors.Join(err, prepared.Close())
	}
	return nil
}

// prepareMemtableFlush performs all CPU/disk I/O and runSet admission for a
// memtable flush against an immutable memtableSnapshot without mutating the
// active memtable. For partial flushes, retained suffix trees are built before
// writing SSTs or admitting into runSet so budget errors fail cleanly without
// partial publication.
func prepareMemtableFlush(ctx context.Context, snap *memtableSnapshot, runsRoot *os.Root, set *runSet, prepLimits runPreparationLimits, publicationBytes, nodeBudget, maxPos uint64) (_ *preparedMemtableFlush, err error) {
	if snap == nil || len(snap.commits) == 0 {
		return nil, nil
	}
	if maxPos == 0 || maxPos > snap.lastPos {
		maxPos = snap.lastPos
	}
	if maxPos < snap.firstPos {
		return nil, nil
	}
	flushCount := int(maxPos - snap.firstPos + 1)
	flushedCommits := snap.commits[:flushCount]
	maxCommitTS := flushedCommits[len(flushedCommits)-1].decision.CommitTS
	isPartial := flushCount < len(snap.commits)

	var remainingCommits []memCommitRecord
	var nextTargets map[objectGeneration]*memTargetState
	var nextBytes, nextMuts uint64
	if isPartial {
		// Build the retained suffix [maxPos+1 .. lastPos] BEFORE writing SSTs
		// or admitting into runSet so ordered.ErrBudget never leaves duplicate
		// positions in both runSet and memtable.
		remainingCommits = slices.Clone(snap.commits[flushCount:])
		nextTargets = make(map[objectGeneration]*memTargetState)
		if nodeBudget == 0 {
			nodeBudget = defaultMemtableNodeBudget
		}
		var keptNodeBytes uint64
		for tk, state := range snap.targets {
			var kept *memTargetState
			cur := state.entries.First(false)
			for {
				if err := ctx.Err(); err != nil {
					cur.Close()
					return nil, err
				}
				k, e, ok := cur.Next()
				if !ok {
					break
				}
				if e.commitTS <= maxCommitTS {
					continue
				}
				if kept == nil {
					kept = &memTargetState{layouts: make(map[uint64]storage.ObjectLayout)}
				}
				if layout, ok := state.layouts[e.target.DescriptorVersion]; ok {
					kept.layouts[e.target.DescriptorVersion] = layout
				}
				prevNodeBytes := kept.entries.NodeBytes()
				if keptNodeBytes >= nodeBudget {
					cur.Close()
					return nil, ordered.ErrBudget
				}
				t, _, err := kept.entries.Set(k, e, nodeBudget-keptNodeBytes)
				if err != nil {
					cur.Close()
					return nil, err
				}
				kept.entries = t
				if nextNodeBytes := t.NodeBytes(); nextNodeBytes >= prevNodeBytes {
					keptNodeBytes = saturatingAddU64(keptNodeBytes, nextNodeBytes-prevNodeBytes)
				} else {
					keptNodeBytes -= prevNodeBytes - nextNodeBytes
				}
				if e.op == storage.MutationDeleteRange {
					kept.ranges = append(kept.ranges, e)
				}
				kept.bytes += e.bytes
				kept.rows++
				nextBytes += e.bytes
				nextMuts++
			}
			cur.Close()
			if kept != nil {
				nextTargets[tk] = kept
			}
		}
	}

	prepared := &preparedRuns{root: runsRoot, metadataBytes: uint64(unsafe.Sizeof(preparedRuns{}))}
	defer func() {
		if err != nil {
			err = errors.Join(err, prepared.Close())
		}
	}()

	targetKeys := make([]objectGeneration, 0, len(snap.targets))
	for k := range snap.targets {
		targetKeys = append(targetKeys, k)
	}
	slices.SortFunc(targetKeys, func(a, b objectGeneration) int {
		if c := cmp.Compare(a.object, b.object); c != 0 {
			return c
		}
		return cmp.Compare(a.generation, b.generation)
	})

	scratch := make([]byte, 32<<10)
	for _, tk := range targetKeys {
		state := snap.targets[tk]
		blocks, err := buildMemTargetBlocks(ctx, state, maxCommitTS, prepLimits.File.Block)
		if err != nil {
			return nil, err
		}
		if len(blocks) == 0 {
			continue
		}
		// Use the latest DescriptorVersion among flushed blocks as the SST header target.
		sstTarget := blocks[0].target
		for _, b := range blocks[1:] {
			if b.target.DescriptorVersion > sstTarget.DescriptorVersion {
				sstTarget = b.target
			}
		}

		var file *os.File
		var writer *sstWriter
		var sstName string
		var sstRows uint64
		openNext := func() error {
			if uint64(len(prepared.files)) >= prepLimits.MaxRuns {
				return columnar.ErrBatchBudget
			}
			sstName = preparedRunName(maxPos, len(prepared.files))
			f, openErr := runsRoot.OpenFile(sstName, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
			if openErr != nil {
				return openErr
			}
			w, wErr := newSSTWriter(f, sstTarget, prepLimits.File)
			if wErr != nil {
				_ = f.Close()
				_ = runsRoot.Remove(sstName)
				return wErr
			}
			file, writer, sstRows = f, w, 0
			prepared.files = append(prepared.files, preparedRun{Name: sstName, Target: sstTarget})
			return nil
		}
		finishCurrent := func() error {
			if writer == nil {
				return nil
			}
			finishErr := writer.Finish(ctx)
			var info os.FileInfo
			var checksum [32]byte
			if finishErr == nil {
				info, finishErr = file.Stat()
			}
			if finishErr == nil {
				checksum, finishErr = checksumRunFile(ctx, file, info.Size(), scratch)
			}
			closeErr := file.Close()
			file, writer = nil, nil
			if err := errors.Join(finishErr, closeErr); err != nil {
				return err
			}
			prepared.files[len(prepared.files)-1] = preparedRun{
				Name:     sstName,
				Target:   sstTarget,
				Rows:     sstRows,
				Bytes:    uint64(info.Size()),
				Checksum: checksum,
			}
			return nil
		}

		for _, mb := range blocks {
			if writer == nil {
				if err := openNext(); err != nil {
					return nil, err
				}
			}
			appendErr := writer.AppendWithBlobs(ctx, mb.data, mb.blobs)
			if errors.Is(appendErr, columnar.ErrBatchBudget) && sstRows > 0 {
				if err := finishCurrent(); err != nil {
					return nil, err
				}
				if err := openNext(); err != nil {
					return nil, err
				}
				appendErr = writer.AppendWithBlobs(ctx, mb.data, mb.blobs)
			}
			if appendErr != nil {
				_ = file.Close()
				return nil, appendErr
			}
			sstRows += uint64(mb.rows)
		}
		if err := finishCurrent(); err != nil {
			return nil, err
		}
	}

	decisions := make([]runDecision, len(flushedCommits))
	commitTSs := make([]model.Timestamp, len(flushedCommits))
	for i, c := range flushedCommits {
		decisions[i] = c.decision
		commitTSs[i] = c.decision.CommitTS
	}
	var admission *runAdmission
	if len(decisions) == 1 {
		if err := prepared.persistManifest(ctx, decisions[0], prepLimits.MetadataBytes); err != nil {
			return nil, err
		}
		if err := syncCommitDirectory(runsRoot); err != nil {
			return nil, err
		}
		admission, err = set.admitDecision(ctx, runsRoot, decisions[0], prepared.files, prepLimits.File, publicationBytes)
		if err != nil {
			return nil, err
		}
	} else {
		coalesced, err := makeCoalescedDecision(decisions)
		if err != nil {
			return nil, err
		}
		if err := prepared.persistCoalescedManifest(ctx, coalesced, prepLimits.MetadataBytes); err != nil {
			return nil, err
		}
		if err := syncCommitDirectory(runsRoot); err != nil {
			return nil, err
		}
		admission, err = set.admitCoalescedDecision(ctx, runsRoot, coalesced, commitTSs, prepared.files, prepLimits.File, publicationBytes)
		if err != nil {
			return nil, err
		}
	}
	return &preparedMemtableFlush{
		runs:             prepared,
		admission:        admission,
		isPartial:        isPartial,
		remainingCommits: remainingCommits,
		nextTargets:      nextTargets,
		nextBytes:        nextBytes,
		nextMuts:         nextMuts,
	}, nil
}
