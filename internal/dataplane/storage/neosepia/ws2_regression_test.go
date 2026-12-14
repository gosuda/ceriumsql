package neosepia

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/ordered"
)

// WS2-1: Concurrent ReadBlock on source sstFile and attachRuntime on a
// hardlinked fragment sharing *sstCore must not data-race under -race.
func TestWS2SSTCoreFragmentAttachRuntimeNoDataRace(t *testing.T) {
	path := writeRun(t, runBlock(t, "k1", "", 10, storage.MutationUpsert, 100))
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	source, err := openSST(t.Context(), f, runLimits())
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	source.physicalPath = path
	t.Cleanup(func() {
		if err := source.Close(); err != nil {
			t.Error(err)
		}
	})

	pool := newFDPool(16)
	t.Cleanup(func() { _ = pool.Close() })
	cache := newPAXBlockCache(1 << 20)
	source.attachRuntime(pool, cache)

	// Share core as openLinkedFragment does.
	source.core.coreRefs.Add(1)
	frag := newSSTFileFromCore(source.core, true)
	frag.physicalPath = path
	t.Cleanup(func() {
		if err := frag.Close(); err != nil {
			t.Error(err)
		}
	})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 100 {
			blk, err := source.ReadBlock(t.Context(), 0, 1<<20, nil)
			if err != nil {
				t.Errorf("ReadBlock: %v", err)
				return
			}
			if err := blk.Close(); err != nil {
				t.Errorf("Close block: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			frag.attachRuntime(pool, cache)
		}
	}()
	wg.Wait()
}

// WS2-2(a): Partial memtable flush hitting ordered.ErrBudget while building the
// retained suffix must not publish into runSet or corrupt subsequent flushes.
func TestWS2PartialMemtableFlushBudgetFailurePreservesConsistency(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()
	runsDir := t.TempDir()
	runsRoot, err := os.OpenRoot(runsDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runsRoot.Close() })

	limits := DefaultLimits()
	set, err := newRunSet(limits.resident())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = set.Close() })

	var mem memtable
	b1 := makeIntRowsBatch(t, fixture, 1, 10, target, []int64{1}, []int64{10})
	id1, err := b1.Identity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.stageBatchWithBudget(t.Context(), runDecision{Position: 1, TxID: b1.TxID, CommitTS: 10, Identity: id1, MutationCount: 1}, fixture.epoch, b1, limits.RowBytes, memtableNodeBudget(limits)); err != nil {
		t.Fatal(err)
	}
	b2 := makeIntRowsBatch(t, fixture, 2, 20, target, []int64{2}, []int64{20})
	id2, err := b2.Identity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.stageBatchWithBudget(t.Context(), runDecision{Position: 2, TxID: b2.TxID, CommitTS: 20, Identity: id2, MutationCount: 1}, fixture.epoch, b2, limits.RowBytes, memtableNodeBudget(limits)); err != nil {
		t.Fatal(err)
	}

	// Partial flush [1..1] with nodeBudget=1 must fail building retained suffix [2..2]
	// BEFORE admitting/publishing position 1 into set.
	prep := limits.preparation()
	err = mem.flushToRunsWithLimits(t.Context(), runsRoot, set, prep, limits.PublicationBytes, 1, 1)
	if !errors.Is(err, ordered.ErrBudget) {
		t.Fatalf("partial flush err = %v, want ordered.ErrBudget", err)
	}
	set.mu.Lock()
	head := set.head
	set.mu.Unlock()
	if head != nil {
		t.Fatalf("partial flush published head position %d despite ordered.ErrBudget", head.position)
	}
	if mem.firstPos != 1 || mem.lastPos != 2 {
		t.Fatalf("memtable range corrupted: [%d..%d], want [1..2]", mem.firstPos, mem.lastPos)
	}

	// Subsequent full flush with normal nodeBudget must succeed cleanly.
	if err := mem.flushToRunsWithLimits(t.Context(), runsRoot, set, prep, limits.PublicationBytes, memtableNodeBudget(limits), 0); err != nil {
		t.Fatalf("subsequent full flush after failed partial flush: %v", err)
	}
	if !mem.empty() {
		t.Fatal("memtable not empty after full flush")
	}
}

// WS2-2(b): needsPreWALMemtableFlush detects node-budget pressure before WAL
// write and flushes memtable cleanly without wedging writes.
func TestWS2MemtableOrderedBudgetFlushRetryUnwedgesWrites(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()

	for i := uint64(1); i <= 5; i++ {
		b := makeIntRowsBatch(t, fixture, i, model.Timestamp(i*10), target, []int64{int64(i)}, []int64{int64(i * 100)})
		if _, err := fixture.backend.ApplyMutations(t.Context(), b); err != nil {
			t.Fatalf("seed commit %d: %v", i, err)
		}
	}
	fixture.backend.mu.Lock()
	usedNodes := fixture.backend.memtable.nodeBytes()
	if usedNodes == 0 {
		fixture.backend.mu.Unlock()
		t.Fatal("expected non-zero memtable nodeBytes after 5 commits")
	}
	// When nodeBudget is at or near usedNodes, needsPreWALMemtableFlush must trigger.
	if !fixture.backend.needsPreWALMemtableFlush(1, usedNodes) {
		fixture.backend.mu.Unlock()
		t.Fatalf("needsPreWALMemtableFlush(1, %d) = false, want true", usedNodes)
	}
	fixture.backend.mu.Unlock()

	b6 := makeIntRowsBatch(t, fixture, 6, 60, target, []int64{6}, []int64{600})
	if _, err := fixture.backend.ApplyMutations(t.Context(), b6); err != nil {
		t.Fatalf("commit 6 failed: %v", err)
	}
	reader := fixture.snapshot(t, 60)
	if got := readIntKey(t, reader, target, 6); got != 600 {
		t.Fatalf("key 6 = %d, want 600", got)
	}
}

// WS2-3: Concurrent OpenSnapshot and MaintenanceBacklog must work cleanly
// alongside memtable flushes and maintenance Collect without races or deadlocks.
func TestWS2ConcurrentReadersAndBacklogDuringFlushAndCollect(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()
	for i := uint64(1); i <= 10; i++ {
		b := makeIntRowsBatch(t, fixture, i, model.Timestamp(i*10), target, []int64{int64(i)}, []int64{int64(i * 10)})
		if _, err := fixture.backend.ApplyMutations(t.Context(), b); err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 10 {
			if _, _, err := fixture.backend.MaintenanceBacklog(t.Context()); err != nil {
				t.Errorf("MaintenanceBacklog: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 10 {
			st, err := fixture.backend.State(t.Context())
			if err != nil {
				t.Errorf("State: %v", err)
				return
			}
			fence, err := fixture.authority.Issue(t.Context(), st.ClosedTS, st.LogPosition, fixture.epoch)
			if err != nil {
				t.Errorf("Issue: %v", err)
				return
			}
			r, err := fixture.backend.OpenSnapshot(t.Context(), storage.SnapshotSpec{Timestamp: st.ClosedTS, Fence: fence})
			if err != nil {
				t.Errorf("OpenSnapshot: %v", err)
				return
			}
			if err := r.Close(); err != nil {
				t.Errorf("Close reader: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		if err := fixture.backend.Collect(t.Context(), storage.GCRequest{Boundary: 0}); err != nil {
			t.Errorf("Collect: %v", err)
		}
	}()
	wg.Wait()
}

// WS2-4: Open recovery backfills unarchived WAL segments up to frontier even
// when BaseGeneration == 0, and EnableWALArchive rejects indeterminate state.
func TestWS2WALArchiveOpenRecoveryAndEnableGuard(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()

	// Commit 2 batches WITHOUT archiving configured (BaseGeneration remains 0).
	for i := uint64(1); i <= 2; i++ {
		b := makeIntRowsBatch(t, fixture, i, model.Timestamp(i*10), target, []int64{int64(i)}, []int64{int64(i * 100)})
		if _, err := fixture.backend.ApplyMutations(t.Context(), b); err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
	}

	// EnableWALArchive must reject when metadataUncertain is true.
	fixture.backend.mu.Lock()
	fixture.backend.metadataUncertain = true
	fixture.backend.mu.Unlock()
	archiveDir := t.TempDir()
	if err := fixture.backend.EnableWALArchive(t.Context(), archiveDir, nil); !errors.Is(err, storage.ErrCommitIndeterminate) {
		t.Fatalf("EnableWALArchive while metadataUncertain = %v, want ErrCommitIndeterminate", err)
	}
	fixture.backend.mu.Lock()
	fixture.backend.metadataUncertain = false
	fixture.backend.mu.Unlock()

	if err := fixture.backend.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen WITH WALArchiveDir configured; Open must backfill WAL segments 1 and 2
	// even though BaseGeneration == 0.
	cfg := fixture.config
	cfg.WALArchiveDir = archiveDir
	reopened, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open with WALArchiveDir: %v", err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	})
	for pos := uint64(1); pos <= 2; pos++ {
		if _, err := os.Stat(filepath.Join(archiveDir, commitName(pos))); err != nil {
			t.Fatalf("Open did not archive recovered WAL segment %d: %v", pos, err)
		}
	}
}

// WS2-5: resolveMetadata must retain existing *sstFile handles via
// openReplacementFiles so active snapshots share refcounts across compactions.
func TestWS2ResolveMetadataSharesSSTRefcounts(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()

	b1 := makeIntRowsBatch(t, fixture, 1, 10, target, []int64{1}, []int64{111})
	if _, err := fixture.backend.ApplyMutations(t.Context(), b1); err != nil {
		t.Fatal(err)
	}
	if err := fixture.backend.Collect(t.Context(), storage.GCRequest{Boundary: 0}); err != nil {
		t.Fatal(err)
	}
	// Pin snapshot 1 holding the base SST from commit 1.
	snap1 := fixture.snapshot(t, 10)

	// Record the live *sstFile pointer before a faulted maintenance + resolveMetadata.
	fixture.backend.runs.mu.Lock()
	if fixture.backend.runs.head == nil || len(fixture.backend.runs.head.files) == 0 {
		fixture.backend.runs.mu.Unlock()
		t.Fatal("expected base SST file after first Collect")
	}
	origFile := fixture.backend.runs.head.files[0]
	fixture.backend.runs.mu.Unlock()

	// Trigger a second Collect that faults after database.state names the new base,
	// forcing resolveMetadata to install the recovered base while snap1 is pinned.
	injected := errors.New("after state")
	fixture.backend.mu.Lock()
	fixture.backend.maintenanceFault = func(_ context.Context, pt maintenancePoint) error {
		if pt == maintenanceAfterState {
			return injected
		}
		return nil
	}
	fixture.backend.mu.Unlock()

	// Add a second target so origFile's target SST is unchanged and carried into the new base.
	otherTarget := encTestTarget()
	otherTarget.ObjectID++
	b2 := makeIntRowsBatch(t, fixture, 2, 20, otherTarget, []int64{2}, []int64{222})
	if _, err := fixture.backend.ApplyMutations(t.Context(), b2); err != nil {
		t.Fatal(err)
	}
	if err := fixture.backend.Collect(t.Context(), storage.GCRequest{Boundary: 0}); !errors.Is(err, injected) {
		t.Fatalf("Collect with maintenanceAfterState fault = %v, want %v", err, injected)
	}
	fixture.backend.mu.Lock()
	fixture.backend.maintenanceFault = nil
	fixture.backend.mu.Unlock()

	// Opening a snapshot at ts=20 invokes resolveMetadata to reconcile the new base.
	snap2 := fixture.snapshot(t, 20)
	if got := readIntKey(t, snap2, otherTarget, 2); got != 222 {
		t.Fatalf("snap2 key 2 = %d, want 222", got)
	}

	// Verify origFile pointer is still shared in the new base generation.
	fixture.backend.runs.mu.Lock()
	shared := false
	for _, f := range fixture.backend.runs.head.files {
		if f == origFile {
			shared = true
			break
		}
	}
	fixture.backend.runs.mu.Unlock()
	if !shared {
		t.Fatal("resolveMetadata reopened a duplicate *sstFile instead of sharing existing handle")
	}
	// Evict all FDs from the pool and confirm snap1 still reads cleanly.
	fixture.backend.runs.fds.setMaxOpen(1)
	if got := readIntKey(t, snap1, target, 1); got != 111 {
		t.Fatalf("snap1 key 1 = %d, want 111", got)
	}
}

// WS2-7: sstLimits.validate rejects MaxIndexBytes <= sizeof(sstFile{}), and
// sstWriter enforces the same sstFile overhead check as openSST.
func TestWS2SSTWriterRespectsSSTFileOverheadInIndexBudget(t *testing.T) {
	overhead := uint64(unsafe.Sizeof(sstFile{}))
	bad := runLimits()
	bad.MaxIndexBytes = overhead
	if err := bad.validate(); !errors.Is(err, columnar.ErrBatchBudget) {
		t.Fatalf("sstLimits.validate(MaxIndexBytes=%d) = %v, want ErrBatchBudget", overhead, err)
	}

	// Construct a tight MaxIndexBytes just above overhead and sweep sizes around the
	// boundary: whenever sstWriter accepts the block and finishes, openSST must accept it.
	blk := runBlock(t, "alpha", "", 10, storage.MutationUpsert, 42)
	for extra := uint64(64); extra <= 512; extra += 16 {
		lim := runLimits()
		lim.MaxIndexBytes = overhead + extra
		path := filepath.Join(t.TempDir(), "tight.sst")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		w, err := newSSTWriter(f, encTestTarget(), lim)
		if err != nil {
			_ = f.Close()
			continue
		}
		if err := w.Append(t.Context(), blk); err != nil {
			_ = f.Close()
			if !errors.Is(err, columnar.ErrBatchBudget) {
				t.Fatalf("extra=%d Append err = %v", extra, err)
			}
			continue
		}
		if err := w.Finish(t.Context()); err != nil {
			_ = f.Close()
			t.Fatalf("extra=%d Finish err = %v", extra, err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		rf, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		sst, openErr := openSST(t.Context(), rf, lim)
		if openErr != nil {
			_ = rf.Close()
			t.Fatalf("extra=%d openSST rejected SST accepted by sstWriter: %v", extra, openErr)
		}
		if err := sst.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// WS2-8: paxBlockCoalescer.appendRow recreates its columnar.Builder when
// Builder.Reset() retained peak capacity causes ErrBatchBudget on a valid large row.
func TestWS2PAXBlockCoalescerRecreatesBuilderOnTightBudget(t *testing.T) {
	target := encTestTarget()
	strType := model.Type{ID: 25, Storage: model.TypeString}
	limits := blockLimits{MaxRows: 16, MaxBytes: 64 << 10, MaxDecodedBytes: 8 << 10}
	arenaBudget := uint64(4096)

	makeStrBlock := func(key string, payload string, ts model.Timestamp) *paxBlock {
		t.Helper()
		b, err := columnar.NewBuilder([]model.TypeLayout{{Type: strType}}, columnar.BuilderOptions{MaxRows: 1, MaxBytes: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = b.Close() }()
		if err := b.Append(t.Context(), []model.Value{model.StringVal(payload)}); err != nil {
			t.Fatal(err)
		}
		var batch columnar.Batch
		if err := b.Publish(&batch); err != nil {
			t.Fatal(err)
		}
		versions := blockVersions{
			Keys:     encTestKeyVector(key),
			CommitTS: []model.Timestamp{ts},
			Ordinals: []uint64{1},
			Kinds:    []storage.MutationOp{storage.MutationUpsert},
		}
		raw, err := encodeBlock(t.Context(), target, versions, &batch, []model.ColumnID{1}, limits)
		if err != nil {
			t.Fatal(err)
		}
		blk, err := openBlock(raw, limits)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = blk.Close() })
		return blk
	}

	// Row 1 grows builder capacity past 50% of arenaBudget (~2.4 KiB of 4 KiB).
	// Row 2 is a valid ~3 KiB row that fits in a fresh 4 KiB builder, but cannot
	// grow inside the Reset()-retained builder because old+new > 4 KiB.
	blk1 := makeStrBlock("k1", string(bytes.Repeat([]byte("a"), 2200)), 10)
	blk2 := makeStrBlock("k2", string(bytes.Repeat([]byte("b"), 2800)), 20)

	coalescer := newPAXBlockCoalescer(limits, arenaBudget)
	defer func() {
		if err := coalescer.Close(); err != nil {
			t.Error(err)
		}
	}()
	var emittedRows uint64
	emit := func(_ storage.ObjectRef, _ []byte, _ []toastBlob, rows uint64, _ model.Timestamp) error {
		emittedRows += rows
		return nil
	}
	if err := coalescer.appendRow(t.Context(), blk1, 0, []byte("k1"), nil, 10, 1, storage.MutationUpsert, 0, emit); err != nil {
		t.Fatalf("appendRow 1: %v", err)
	}
	if err := coalescer.appendRow(t.Context(), blk2, 0, []byte("k2"), nil, 20, 1, storage.MutationUpsert, 0, emit); err != nil {
		t.Fatalf("appendRow 2 failed after builder Reset(): %v", err)
	}
	if err := coalescer.flush(t.Context(), emit); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if emittedRows != 2 {
		t.Fatalf("emittedRows = %d, want 2", emittedRows)
	}
}

// WS2-9: Backend.Checkpoint rejects spec.Timestamp != spec.Fence.ClosedTS with
// storage.ErrSnapshotNotClosed.
func TestWS2CheckpointRejectsTimestampMismatch(t *testing.T) {
	fixture := openBackendFixture(t)
	if _, err := fixture.backend.ApplyMutations(t.Context(), fixture.batch(t, 1, 20, 100, 200)); err != nil {
		t.Fatal(err)
	}
	fence, err := fixture.authority.Issue(t.Context(), 20, 1, fixture.epoch)
	if err != nil {
		t.Fatal(err)
	}
	if cp, err := fixture.backend.Checkpoint(t.Context(), storage.CheckpointRequest{
		Snapshot: storage.SnapshotSpec{Timestamp: 10, Fence: fence},
	}); !errors.Is(err, storage.ErrSnapshotNotClosed) {
		if cp != nil {
			_ = cp.Close()
		}
		t.Fatalf("Checkpoint(Timestamp=10 < ClosedTS=20) err = %v, want ErrSnapshotNotClosed", err)
	}
}

// WS2-10: Proactive backend.transactions pruning prevents IdentityBytes
// exhaustion during sustained writes without calling Collect.
func TestWS2ProactiveTransactionPruningBeyondIdentityBytes(t *testing.T) {
	limits := DefaultLimits()
	limits.IdentityBytes = 4096 // holds ~36 AVL nodes; 100 commits would exhaust without proactive pruning
	fixture := openBackendFixtureWithLimits(t, limits)
	target := encTestTarget()

	const totalCommits = 100
	for i := uint64(1); i <= totalCommits; i++ {
		b := makeIntRowsBatch(t, fixture, i, model.Timestamp(i*10), target, []int64{int64(i)}, []int64{int64(i * 10)})
		res, err := fixture.backend.ApplyMutations(t.Context(), b)
		if err != nil {
			t.Fatalf("commit %d failed without Collect: %v", i, err)
		}
		if res.LogPosition != i {
			t.Fatalf("commit %d pos = %d, want %d", i, res.LogPosition, i)
		}
	}

	fixture.backend.mu.Lock()
	prunedPos := fixture.backend.prunedPosition
	retainedLen := fixture.backend.transactions.Len()
	nodeBytes := fixture.backend.transactions.NodeBytes()
	fixture.backend.mu.Unlock()

	if prunedPos == 0 {
		t.Fatal("expected proactive transaction pruning to advance prunedPosition")
	}
	if prunedPos+retainedLen != totalCommits {
		t.Fatalf("prunedPosition(%d) + retained(%d) != %d", prunedPos, retainedLen, totalCommits)
	}
	if nodeBytes > limits.IdentityBytes {
		t.Fatalf("transactions.NodeBytes() = %d > IdentityBytes %d", nodeBytes, limits.IdentityBytes)
	}
	// Collect must succeed cleanly after proactive in-memory pruning.
	if err := fixture.backend.Collect(t.Context(), storage.GCRequest{Boundary: 0}); err != nil {
		t.Fatalf("Collect after proactive pruning: %v", err)
	}
}

// WS2-11: Group-commit leader hands off leadership after one batch and handles
// concurrent writers and cancelled waiters without deadlock or starvation.
func TestWS2GroupCommitLeaderHandoffAndCancel(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()

	const workers = 16
	batches := make([]storage.MutationBatch, workers)
	for i := range workers {
		txSeq := uint64(i + 1)
		ts := model.Timestamp((i + 1) * 10)
		batches[i] = makeIntRowsBatch(t, fixture, txSeq, ts, target, []int64{int64(i + 1)}, []int64{int64((i + 1) * 100)})
	}
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := fixture.backend.ApplyMutations(t.Context(), batches[idx])
			if err != nil && !errors.Is(err, storage.ErrInvalidMutation) {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("unexpected group commit error: %v", err)
	}

	// Verify a pre-cancelled context returns promptly without wedging groupActive.
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	bCancel := makeIntRowsBatch(t, fixture, 999, 10000, target, []int64{999}, []int64{999})
	if _, err := fixture.backend.ApplyMutations(canceled, bCancel); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ApplyMutations err = %v, want context.Canceled", err)
	}
	// Subsequent commit must succeed immediately.
	st, err := fixture.backend.State(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	bNext := makeIntRowsBatch(t, fixture, 1000, st.ClosedTS+10, target, []int64{1000}, []int64{1000})
	if _, err := fixture.backend.ApplyMutations(t.Context(), bNext); err != nil {
		t.Fatalf("commit after canceled group waiter: %v", err)
	}
}

// WS2-12: Direct span-seeking memtable VectorizedScan serves forward, reverse,
// point-span, multi-span, and range-tombstone queries without PAX-encoding the
// memtable and allows concurrent VectorizedScan calls without exclusive lock.
func TestWS2DirectMemtableVectorizedScanAndSpans(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()
	intType := model.Type{ID: 20, Storage: model.TypeInt64}
	layout := scanFixtureSpec().Layout

	// Commit 1: keys 1..10 with values 10..100.
	keys := make([]int64, 10)
	vals := make([]int64, 10)
	for i := range 10 {
		keys[i] = int64(i + 1)
		vals[i] = int64((i + 1) * 10)
	}
	b1 := makeIntRowsBatch(t, fixture, 1, 10, target, keys, vals)
	if _, err := fixture.backend.ApplyMutations(t.Context(), b1); err != nil {
		t.Fatal(err)
	}
	// Commit 2: update key 5 -> 555, delete key 3, delete range [7, 9).
	b2 := storage.MutationBatch{
		CommitTS:        20,
		Epoch:           fixture.epoch,
		EncodingVersion: storage.MutationEncodingVersion,
		Layouts:         []storage.ObjectLayout{{Target: target, Columns: layout}},
		Mutations: []storage.Mutation{
			{Op: storage.MutationUpsert, Target: target, Key: backendKey(5), Ordinal: 1, ColumnIDs: []model.ColumnID{1}, Values: []model.Value{model.Int64Val(555)}},
			{Op: storage.MutationDelete, Target: target, Key: backendKey(3), Ordinal: 2},
			{Op: storage.MutationDeleteRange, Target: target, Key: backendKey(7), EndKey: backendKey(9), Ordinal: 3},
		},
	}
	binary.LittleEndian.PutUint64(b2.TxID[:], 2)
	var err error
	b2.ChecksumCRC, err = b2.ComputeChecksum(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.backend.ApplyMutations(t.Context(), b2); err != nil {
		t.Fatal(err)
	}

	reader := fixture.snapshot(t, 20)
	scanVals := func(dir storage.ScanDirection, spans []storage.KeySpan) []int64 {
		t.Helper()
		plan, err := reader.PlanScan(t.Context(), storage.PushdownRequest{
			Target:    target,
			KeyLayout: []storage.KeyColumn{{ColumnID: 1, Type: intType}},
			Layout:    layout,
			ColumnIDs: []model.ColumnID{1},
			Spans:     spans,
			Direction: dir,
		})
		if err != nil {
			t.Fatalf("PlanScan: %v", err)
		}
		defer func() { _ = reader.ReleasePlan(plan) }()
		cur, err := reader.VectorizedScan(t.Context(), plan)
		if err != nil {
			t.Fatalf("VectorizedScan: %v", err)
		}
		defer func() { _ = cur.Close() }()
		var out columnar.Batch
		var got []int64
		for {
			err := cur.Next(t.Context(), &out)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("Next: %v", err)
			}
			for r := range out.Rows() {
				lane := out.Lane(r)
				got = append(got, out.Columns[0].Int64[out.Columns[0].ValueIndex(lane)])
			}
		}
		return got
	}

	fullSpan := []storage.KeySpan{{Lower: storage.KeyBound{Unbounded: true}, Upper: storage.KeyBound{Unbounded: true}}}
	wantFull := []int64{10, 20, 40, 555, 60, 90, 100}
	if got := scanVals(storage.ScanForward, fullSpan); !slices.Equal(got, wantFull) {
		t.Fatalf("forward full = %v, want %v", got, wantFull)
	}
	wantFullRev := slices.Clone(wantFull)
	slices.Reverse(wantFullRev)
	if got := scanVals(storage.ScanReverse, fullSpan); !slices.Equal(got, wantFullRev) {
		t.Fatalf("reverse full = %v, want %v", got, wantFullRev)
	}

	// Point span inside deleted range [7, 9): key 8 must be suppressed by covering tombstone!
	suppressedSpan := []storage.KeySpan{{
		Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(8)}, Inclusive: true},
		Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(8)}, Inclusive: true},
	}}
	if got := scanVals(storage.ScanForward, suppressedSpan); len(got) != 0 {
		t.Fatalf("forward key 8 in [7,9) = %v, want empty", got)
	}
	if got := scanVals(storage.ScanReverse, suppressedSpan); len(got) != 0 {
		t.Fatalf("reverse key 8 in [7,9) = %v, want empty", got)
	}

	// Multi-span: keys 2 and 5 and 9.
	multiSpans := []storage.KeySpan{
		{Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(2)}, Inclusive: true}, Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(2)}, Inclusive: true}},
		{Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(5)}, Inclusive: true}, Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(5)}, Inclusive: true}},
		{Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(9)}, Inclusive: true}, Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(9)}, Inclusive: true}},
	}
	if got := scanVals(storage.ScanForward, multiSpans); !slices.Equal(got, []int64{20, 555, 90}) {
		t.Fatalf("forward multi-span = %v, want [20 555 90]", got)
	}
	if got := scanVals(storage.ScanReverse, multiSpans); !slices.Equal(got, []int64{90, 555, 20}) {
		t.Fatalf("reverse multi-span = %v, want [90 555 20]", got)
	}

	// Exercise concurrent VectorizedScan + Get on the same SnapshotReader (RLock path).
	plan, err := reader.PlanScan(t.Context(), storage.PushdownRequest{
		Target:    target,
		KeyLayout: []storage.KeyColumn{{ColumnID: 1, Type: intType}},
		Layout:    layout,
		ColumnIDs: []model.ColumnID{1},
		Spans:     multiSpans,
		Direction: storage.ScanForward,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.ReleasePlan(plan) }()
	var scanWG sync.WaitGroup
	scanWG.Add(4)
	for range 4 {
		go func() {
			defer scanWG.Done()
			cur, err := reader.VectorizedScan(t.Context(), plan)
			if err != nil {
				t.Errorf("concurrent VectorizedScan: %v", err)
				return
			}
			var out columnar.Batch
			for {
				err := cur.Next(t.Context(), &out)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Errorf("concurrent Next: %v", err)
					break
				}
			}
			if err := cur.Close(); err != nil {
				t.Errorf("concurrent Close: %v", err)
			}
			if row, err := reader.Get(t.Context(), storage.ReadRequest{Target: target, Key: backendKey(5), ColumnIDs: []model.ColumnID{1}, Layout: layout}); err != nil || row.Values[0].IntVal != 555 {
				t.Errorf("concurrent Get(5) = (%+v, %v)", row, err)
			}
		}()
	}
	scanWG.Wait()

	// Confirm ZERO PAX blocks were lazily built for memtable reads.
	sr := reader.(*snapshotReader)
	if sr.mem != nil {
		sr.mem.blockMu.Lock()
		nCached := len(sr.mem.paxBlocks)
		sr.mem.blockMu.Unlock()
		if nCached != 0 {
			t.Fatalf("direct memtable scan unexpectedly built %d PAX block caches", nCached)
		}
	}
}

// WS2-14 & WS2-18: PredicateIn sets cn.family for text columns (enabling zone
// pruning), and predicateProgram.Filter reuses scratch masks without
// double-counting retained buffers on repeated batches.
func TestWS2PredicateInTextFamilyAndScratchReuse(t *testing.T) {
	layout := []storage.ColumnLayout{
		{ID: 1, Type: predInt4Type},
		{ID: 2, Type: model.Type{ID: 25, Storage: model.TypeString, Collation: predCollC}},
	}
	textType := layout[1].Type
	nodes := []storage.PredicateNode{
		{Kind: storage.PredicateColumn, ColumnID: 2, Type: textType},
		predConstNode(0, textType),
		predConstNode(1, textType),
		{
			Kind:          storage.PredicateIn,
			Type:          predBoolType,
			Operator:      98, // text =
			Collation:     predCollC,
			Left:          0,
			FirstArgument: 0,
			ArgumentCount: 2,
		},
	}
	pred, err := storage.NewPredicate(nodes, []uint32{1, 2}, []model.Value{model.StringVal("a"), model.StringVal("b")})
	if err != nil {
		t.Fatal(err)
	}
	prog, ok, err := compilePredicate(t.Context(), pred, layout, 64, 1<<20)
	if err != nil || !ok {
		t.Fatalf("compilePredicate(text IN) = (%v, %v, %v)", prog, ok, err)
	}
	if prog.nodes[prog.root].family != predText {
		t.Fatalf("predIn family = %v, want predText", prog.nodes[prog.root].family)
	}

	// Evaluate repeated batches under a budget tight enough that 2*n*perLane > maxBytes,
	// verifying batch 2+ succeed without double-counting and root masks return to pool.
	intNodes := []storage.PredicateNode{
		predColNode(1),
		predConstNode(0, predInt4Type),
		predCmpNode(96, 0, 1),
	}
	intPred, err := storage.NewPredicate(intNodes, nil, []model.Value{model.Int64Val(2)})
	if err != nil {
		t.Fatal(err)
	}
	intProg, ok, err := compilePredicate(t.Context(), intPred, predTestLayout(), 64, 1<<20)
	if err != nil || !ok {
		t.Fatalf("compilePredicate(int) = (%v, %v, %v)", intProg, ok, err)
	}
	const rows = 128
	vals := make([][]model.Value, rows)
	for i := range rows {
		vals[i] = []model.Value{model.Int64Val(int64(i % 4))}
	}
	batch := buildPredKernelBatch(t, map[model.ColumnID]model.Type{1: predInt4Type}, predTestSpec{
		cols:   []model.ColumnID{1},
		values: vals,
	})
	// Compute tight budget: fits 1 batch cleanly, but 2x retained would fail if double-counted.
	base := uint64(256) + uint64(len(intProg.nodes))*128 + uint64(len(intProg.cols))*256
	perLane := uint64(4) + uint64(intProg.boolCount)*2 + predColBytes(intProg.colKinds[0])
	tightBudget := base + uint64(rows)*perLane + 128

	var scratch predicateScratch
	defer func() { _ = scratch.Close() }()
	for iter := range 5 {
		b := batch
		b.Selection = nil
		if err := intProg.Filter(t.Context(), &b, &scratch, tightBudget); err != nil {
			t.Fatalf("Filter iter %d with tightBudget=%d failed: %v", iter, tightBudget, err)
		}
		if b.Rows() != rows/4 {
			t.Fatalf("iter %d matched %d rows, want %d", iter, b.Rows(), rows/4)
		}
		if len(scratch.pool) == 0 {
			t.Fatalf("iter %d did not return root masks to scratch.pool", iter)
		}
	}
}

// WS2-16: openCommitWithCipher must not double-close file or join os.ErrClosed
// when decrypt/parse fails on an encrypted WAL segment.
func TestWS2OpenCommitWithCipherNoDoubleCloseError(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })

	key := bytes.Repeat([]byte{0x42}, encryptionKeySize)
	c, err := newStorageCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	// Write a valid NSE1 encrypted stream wrapping corrupt commit plaintext so
	// decryptStreamToBytes succeeds, file.Close() succeeds, and parseCommitBytes fails.
	f, err := root.OpenFile(commitName(1), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	ew, err := newEncryptStreamWriter(f, c)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if _, err := ew.Write([]byte("not a valid commit payload")); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := ew.Close(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	_, err = openCommitWithCipher(t.Context(), root, 1, storage.BatchDecodeLimits{MaxBytes: 1 << 20, MaxAllocation: 1 << 20, MaxMutationBytes: 1 << 16}, c)
	if err == nil {
		t.Fatal("expected error for corrupt decrypted commit")
	}
	if errors.Is(err, os.ErrClosed) {
		t.Fatalf("openCommitWithCipher double-closed file and joined os.ErrClosed: %v", err)
	}
}

type ws2CacheObserver struct {
	hits   atomic.Uint64
	misses atomic.Uint64
}

func (o *ws2CacheObserver) ObserveScan(obs storage.ScanObservation) {
	o.hits.Add(obs.CacheHits)
	o.misses.Add(obs.CacheMisses)
}

// WS2-19 (Contract A): storage.ScanObservation records per-query CacheHits and
// CacheMisses from neosepia/sst_read.go.
func TestWS2ScanObservationCacheHitsAndMisses(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()
	intType := model.Type{ID: 20, Storage: model.TypeInt64}
	layout := scanFixtureSpec().Layout

	b1 := makeIntRowsBatch(t, fixture, 1, 10, target, []int64{1, 2, 3}, []int64{10, 20, 30})
	if _, err := fixture.backend.ApplyMutations(t.Context(), b1); err != nil {
		t.Fatal(err)
	}
	fixture.backend.commitMu.Lock()
	if err := fixture.backend.flushMemtable(t.Context(), 0); err != nil {
		fixture.backend.commitMu.Unlock()
		t.Fatal(err)
	}
	fixture.backend.commitMu.Unlock()

	// Clear block cache so first scan deterministically misses and second hits.
	fixture.backend.runs.blockCache.Clear()
	reader := fixture.snapshot(t, 10)
	plan, err := reader.PlanScan(t.Context(), storage.PushdownRequest{
		Target:    target,
		KeyLayout: []storage.KeyColumn{{ColumnID: 1, Type: intType}},
		Layout:    layout,
		ColumnIDs: []model.ColumnID{1},
		Spans:     []storage.KeySpan{{Lower: storage.KeyBound{Unbounded: true}, Upper: storage.KeyBound{Unbounded: true}}},
		Direction: storage.ScanForward,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.ReleasePlan(plan) }()

	runScan := func(obs *ws2CacheObserver) {
		t.Helper()
		ctx := storage.WithScanObserver(t.Context(), obs)
		cur, err := reader.VectorizedScan(ctx, plan)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cur.Close() }()
		var out columnar.Batch
		for {
			err := cur.Next(ctx, &out)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}

	var first ws2CacheObserver
	runScan(&first)
	if first.misses.Load() == 0 {
		t.Fatalf("cold scan observed CacheMisses=0, want >= 1")
	}
	if first.hits.Load() != 0 {
		t.Fatalf("cold scan observed CacheHits=%d, want 0", first.hits.Load())
	}

	var second ws2CacheObserver
	runScan(&second)
	if second.hits.Load() == 0 {
		t.Fatalf("warm scan observed CacheHits=0, want >= 1")
	}
	if second.misses.Load() != 0 {
		t.Fatalf("warm scan observed CacheMisses=%d, want 0", second.misses.Load())
	}
}

// WS2-6: mvccCursor.Next must clear head.version and set cursor.advance = true
// when advanceHead returns errBlockZonePruned inside a skip loop.
func TestWS2MVCCCursorZonePrunedInSkipLoop(t *testing.T) {
	path := writeRun(
		t,
		runBlock(t, "a", "", 10, storage.MutationDelete, 0),
		runBlock(t, "b", "", 10, storage.MutationUpsert, 1),
		runBlock(t, "c", "", 10, storage.MutationUpsert, 999),
	)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	sst, err := openSST(t.Context(), f, runLimits())
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := sst.Close(); err != nil {
			t.Error(err)
		}
	})

	int8Layout := []storage.ColumnLayout{{ID: 1, Type: predInt8Type}}
	nodes := []storage.PredicateNode{
		{Kind: storage.PredicateColumn, ColumnID: 1, Type: predInt8Type},
		predConstNode(0, predInt8Type),
		predCmpNode(410, 0, 1), // int8 =
	}
	pred, err := storage.NewPredicate(nodes, nil, []model.Value{model.Int64Val(999)})
	if err != nil {
		t.Fatal(err)
	}
	prog, ok, err := compilePredicate(t.Context(), pred, int8Layout, 64, 1<<20)
	if err != nil || !ok {
		t.Fatalf("compilePredicate = (%v, %v, %v)", prog, ok, err)
	}

	src, err := newRunVersionCursor(sst, 0, sst.count, 1<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	attachScanZonePruning([]*runVersionCursor{src}, prog)
	mvcc, err := newMVCCCursor(t.Context(), []*runVersionCursor{src}, 20, mergeLimits{MaxBytes: 64 << 10, MaxKeyBytes: 1024}, storage.ScanForward)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := mvcc.Close(); err != nil {
			t.Error(err)
		}
	}()

	// First Next skips deleted key "a", triggers zone pruning on block 1 ("b"),
	// and yields errBlockZonePruned with cursor.advance == true.
	_, err = mvcc.Next(t.Context())
	if !errors.Is(err, errBlockZonePruned) {
		t.Fatalf("first Next err = %v, want errBlockZonePruned", err)
	}
	if !mvcc.advance {
		t.Fatal("mvcc.advance = false after errBlockZonePruned in skip loop")
	}

	// Second Next must advance cleanly to block 2 ("c") without re-reading released block 0.
	row, err := mvcc.Next(t.Context())
	if err != nil {
		t.Fatalf("second Next err = %v, want key c", err)
	}
	if string(row.key) != "c" {
		t.Fatalf("second Next key = %q, want %q", row.key, "c")
	}
	if _, err := mvcc.Next(t.Context()); err != io.EOF {
		t.Fatalf("third Next err = %v, want io.EOF", err)
	}
}

// WS2-13: ValidateAndEncode and EncodeMutationBatchWithDigest produce identical
// canonical bytes and SHA-256 identity as EncodeMutationBatch/Identity across
// multi-chunk payloads and per-mutation CRC verification.
func TestWS2FusedWALEncodeAndDigestParity(t *testing.T) {
	fixture := openBackendFixture(t)
	target := encTestTarget()
	strCol := []storage.ColumnLayout{
		{ID: 1, Type: model.Type{ID: 25, Storage: model.TypeString, Collation: predCollC}},
	}
	m1 := storage.NewUpsertMutation(target, backendKey(1), []model.ColumnID{1}, []model.Value{model.StringVal(string(bytes.Repeat([]byte("x"), 20<<10)))})
	m1.Ordinal = 1
	crc1, err := storage.MutationChecksum(m1)
	if err != nil {
		t.Fatal(err)
	}
	m1.ChecksumCRC = crc1

	m2 := storage.NewUpsertMutation(target, backendKey(2), []model.ColumnID{1}, []model.Value{model.StringVal("small")})
	m2.Ordinal = 2

	batch := storage.MutationBatch{
		TxID:            model.TxnID{7},
		CommitTS:        100,
		Epoch:           fixture.epoch,
		EncodingVersion: storage.MutationEncodingVersion,
		Layouts:         []storage.ObjectLayout{{Target: target, Columns: strCol}},
		Mutations:       []storage.Mutation{m1, m2},
	}
	batch.ChecksumCRC, err = batch.ComputeChecksum(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	wantIdentity, err := batch.Identity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var wantBuf bytes.Buffer
	if err := storage.EncodeMutationBatch(t.Context(), &wantBuf, batch); err != nil {
		t.Fatal(err)
	}

	var digestBuf bytes.Buffer
	gotDigest, err := storage.EncodeMutationBatchWithDigest(t.Context(), &digestBuf, batch)
	if err != nil {
		t.Fatal(err)
	}
	if gotDigest != wantIdentity || !bytes.Equal(digestBuf.Bytes(), wantBuf.Bytes()) {
		t.Fatal("EncodeMutationBatchWithDigest diverged from EncodeMutationBatch/Identity")
	}

	var fusedBuf bytes.Buffer
	var inspected int
	gotFused, err := batch.ValidateAndEncode(t.Context(), &fusedBuf, func(_ storage.Mutation, size uint64) error {
		if size == 0 {
			return errors.New("zero encoded size")
		}
		inspected++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if inspected != 2 || gotFused != wantIdentity || !bytes.Equal(fusedBuf.Bytes(), wantBuf.Bytes()) {
		t.Fatal("ValidateAndEncode diverged from EncodeMutationBatch/Identity")
	}

	// Corrupt per-mutation CRC must still be rejected.
	bad := batch
	bad.Mutations = slices.Clone(batch.Mutations)
	bad.Mutations[0].ChecksumCRC ^= 1
	if _, err := bad.ValidateAndEncode(t.Context(), nil, nil); !errors.Is(err, storage.ErrChecksumMismatch) {
		t.Fatalf("corrupt per-mutation CRC err = %v, want ErrChecksumMismatch", err)
	}
}

// WS2-15: ObserveSnapshot respects fragment key bounds (fragmentBlocks/containsKey)
// and holds reader.mu.RLock so concurrent Get calls are not blocked.
func TestWS2ObserveSnapshotRespectsFragmentBoundsAndRLock(t *testing.T) {
	path := writeRun(
		t,
		runBlock(t, "k1", "", 10, storage.MutationUpsert, 1),
		runBlock(t, "k2", "", 10, storage.MutationUpsert, 2),
		runBlock(t, "k3", "", 10, storage.MutationUpsert, 3),
	)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	sst, err := openSST(t.Context(), f, runLimits())
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	sst.physicalPath = path
	// Bound fragment to only ["k2", "k3") so k1 and k3 are excluded.
	sst.descriptor = preparedRun{
		Name:     "frag.sst",
		Target:   encTestTarget(),
		Rows:     3,
		LowerKey: []byte("k2"),
		UpperKey: []byte("k3"),
	}

	set, err := newRunSet(DefaultLimits().resident())
	if err != nil {
		_ = sst.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = set.Close() })
	if err := set.publish(t.Context(), 1, 10, []*sstFile{sst}); err != nil {
		t.Fatal(err)
	}
	pin, err := set.pin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	state := databaseStateFixture()
	fence := state.Closed
	fence.ClosedTS = 10
	fence.LogPosition = 1
	reader, err := newSnapshotReader(t.Context(), pin, storage.SnapshotSpec{Timestamp: 10, Fence: fence}, backendIntEncoder{}, DefaultLimits().reads())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}
	})

	obs, err := reader.(storage.SnapshotObserver).ObserveSnapshot(t.Context(), encTestTarget())
	if err != nil {
		t.Fatalf("ObserveSnapshot: %v", err)
	}
	if obs.VersionRows.Value != 1 || obs.Blocks.Value != 1 {
		t.Fatalf("ObserveSnapshot on bounded fragment = rows:%d blocks:%d, want rows:1 blocks:1", obs.VersionRows.Value, obs.Blocks.Value)
	}
}

// EGM-1 regression: paxScanCursor.loadMem and loadOwn must preserve populated
// cursor.ownValues across recreateOwn() when an empty builder hits ErrBatchBudget
// from retained capacity, and must not nil-dereference cursor.own if recreateOwn fails.
func TestWS2LoadOwnAndLoadMemRecreateOwnPreservesValuesAndNoNilPanic(t *testing.T) {
	target := encTestTarget()
	layout := []storage.ColumnLayout{
		{ID: 1, Type: model.Type{ID: 20, Storage: model.TypeInt64}},
		{ID: 2, Type: model.Type{ID: 25, Storage: model.TypeString, Collation: predCollC}},
	}
	budget := ownFixedOverhead(len(layout)) + 12000
	cursor := &paxScanCursor{
		spec: paxScanSpec{
			Target:            target,
			Layout:            layout,
			Projection:        []model.ColumnID{1, 2},
			MaxRows:           16,
			MaxBytes:          budget,
			OverlayBlockBytes: budget,
		},
	}
	t.Cleanup(func() {
		if cursor.own != nil {
			_ = cursor.own.Close()
		}
	})

	readRow0 := func(t *testing.T) (int64, string) {
		t.Helper()
		if cursor.ownBatch.Length != 1 {
			t.Fatalf("ownBatch.Length = %d, want 1", cursor.ownBatch.Length)
		}
		gotInt := cursor.ownBatch.Columns[0].Int64[0]
		strCol := cursor.ownBatch.Columns[1]
		r := strCol.Ranges[0]
		gotStr := string(strCol.Data[r.Offset : r.Offset+r.Length])
		return gotInt, gotStr
	}

	// Step 1 (loadMem): retain ~6 KiB in builder, reset to 0 rows, then load an
	// 8 KiB row that exceeds (limit - allocated) and forces recreateOwn().
	s1 := string(bytes.Repeat([]byte("a"), 6000))
	if err := cursor.loadMem(t.Context(), &memEntry{
		target:    target,
		key:       backendKey(1),
		op:        storage.MutationUpsert,
		columnIDs: []model.ColumnID{1, 2},
		values:    []model.Value{model.Int64Val(42), model.StringVal(s1)},
	}); err != nil {
		t.Fatalf("initial loadMem: %v", err)
	}
	prevBuilder := cursor.own
	cursor.own.Reset()
	s2 := string(bytes.Repeat([]byte("b"), 8000))
	if err := cursor.loadMem(t.Context(), &memEntry{
		target:    target,
		key:       backendKey(2),
		op:        storage.MutationUpsert,
		columnIDs: []model.ColumnID{1, 2},
		values:    []model.Value{model.Int64Val(99), model.StringVal(s2)},
	}); err != nil {
		t.Fatalf("loadMem recreateOwn retry failed: %v", err)
	}
	if cursor.own == prevBuilder {
		t.Fatal("expected loadMem to recreate builder on retained-capacity ErrBatchBudget")
	}
	if gotInt, gotStr := readRow0(t); gotInt != 99 || gotStr != s2 {
		t.Fatalf("loadMem after recreateOwn = (%d, len=%d), want (99, len=%d)", gotInt, len(gotStr), len(s2))
	}

	// Step 2 (loadOwn): same retained-capacity ErrBatchBudget retry via overlay mutation.
	cursor.own.Reset()
	s3 := string(bytes.Repeat([]byte("c"), 6000))
	if err := cursor.loadOwn(t.Context(), &storage.Mutation{
		Op:        storage.MutationUpsert,
		Target:    target,
		Key:       backendKey(3),
		ColumnIDs: []model.ColumnID{1, 2},
		Values:    []model.Value{model.Int64Val(101), model.StringVal(s3)},
	}); err != nil {
		t.Fatalf("initial loadOwn: %v", err)
	}
	prevBuilder = cursor.own
	cursor.own.Reset()
	s4 := string(bytes.Repeat([]byte("d"), 8500))
	if err := cursor.loadOwn(t.Context(), &storage.Mutation{
		Op:        storage.MutationUpsert,
		Target:    target,
		Key:       backendKey(4),
		ColumnIDs: []model.ColumnID{1, 2},
		Values:    []model.Value{model.Int64Val(202), model.StringVal(s4)},
	}); err != nil {
		t.Fatalf("loadOwn recreateOwn retry failed: %v", err)
	}
	if cursor.own == prevBuilder {
		t.Fatal("expected loadOwn to recreate builder on retained-capacity ErrBatchBudget")
	}
	if gotInt, gotStr := readRow0(t); gotInt != 202 || gotStr != s4 {
		t.Fatalf("loadOwn after recreateOwn = (%d, len=%d), want (202, len=%d)", gotInt, len(gotStr), len(s4))
	}

	// Step 3 (nil-panic guard): force recreateOwn() failure leaving cursor.own == nil;
	// loadMem must return ErrBatchBudget cleanly without panicking.
	cursor.own.Reset()
	cursor.spec.OverlayBlockBytes = 0
	cursor.spec.MaxBytes = 0
	s5 := string(bytes.Repeat([]byte("e"), 10000))
	err := cursor.loadMem(t.Context(), &memEntry{
		target:    target,
		key:       backendKey(5),
		op:        storage.MutationUpsert,
		columnIDs: []model.ColumnID{1, 2},
		values:    []model.Value{model.Int64Val(303), model.StringVal(s5)},
	})
	if !errors.Is(err, columnar.ErrBatchBudget) {
		t.Fatalf("loadMem with failing recreateOwn err = %v, want ErrBatchBudget", err)
	}
	if cursor.own != nil {
		t.Fatal("expected cursor.own == nil after failed recreateOwn")
	}
}

// EGM-2 regression: processCommitGroup checks dedup/reuse BEFORE pruning,
// pruneTransactionsLocked honors minFreeBytes >= IdentityBytes (pruning down to 1),
// and multi-writer groups exceeding IdentityBytes mid-batch commit cleanly in waves.
func TestWS2ProcessCommitGroupDedupBeforePruneAndTightIdentityBudget(t *testing.T) {
	// Seed with a roomy IdentityBytes so no pruning happens and every early
	// TxID stays retained. (With a tiny IdentityBytes, the AVL path-copy budget
	// in ordered.Tree.Set triggers the emergency prune before NodeBytes ever
	// reaches the 75% high-water mark, so natural growth cannot be relied on.)
	limits := DefaultLimits()
	fixture := openBackendFixtureWithLimits(t, limits)
	target := encTestTarget()

	type committedInfo struct {
		batch storage.MutationBatch
		res   storage.ApplyResult
	}
	const seedCommits = 8
	var committed []committedInfo
	var seq uint64
	for range seedCommits {
		seq++
		b := makeIntRowsBatch(t, fixture, seq, model.Timestamp(seq*10), target, []int64{int64(seq)}, []int64{int64(seq * 100)})
		res, err := fixture.backend.ApplyMutations(t.Context(), b)
		if err != nil {
			t.Fatalf("seed commit %d: %v", seq, err)
		}
		committed = append(committed, committedInfo{batch: b, res: res})
	}

	// Deterministically shrink IdentityBytes so the retained tree sits above the
	// 75% high-water mark: the next group's proactive prune evicts the oldest
	// entries (positions 1 and 2), which are exactly the retry/reuse TxIDs below.
	fixture.backend.commitMu.Lock()
	fixture.backend.mu.Lock()
	seedLen := fixture.backend.transactions.Len()
	used := fixture.backend.transactions.NodeBytes()
	fixture.backend.limits.IdentityBytes = used + used/8
	limits.IdentityBytes = fixture.backend.limits.IdentityBytes
	fixture.backend.mu.Unlock()
	fixture.backend.commitMu.Unlock()
	if seedLen != seedCommits {
		t.Fatalf("seeded transactions.Len() = %d, want %d (unexpected pruning)", seedLen, seedCommits)
	}

	// Earliest two committed txns: one for idempotent retry and one for
	// conflicting TxID reuse (with higher CommitTS so it sorts AFTER newReq!).
	retryItem, reuseItem := committed[0], committed[1]

	makeReq := func(b storage.MutationBatch) *groupCommitReq {
		t.Helper()
		v, err := prepareValidatedMemtableBatch(t.Context(), b, limits)
		if err != nil {
			t.Fatalf("prepareValidatedMemtableBatch: %v", err)
		}
		return &groupCommitReq{
			ctx:          t.Context(),
			batch:        b,
			validated:    v,
			done:         make(chan struct{}),
			becomeLeader: make(chan struct{}, 1),
		}
	}

	// Build conflicting reuse batch with same TxID as reuseItem but different payload & higher TS.
	seq++
	newTS := model.Timestamp(seq * 10)
	newBatch := makeIntRowsBatch(t, fixture, seq, newTS, target, []int64{int64(seq)}, []int64{int64(seq * 100)})
	reuseBatch := makeIntRowsBatch(t, fixture, binary.LittleEndian.Uint64(reuseItem.batch.TxID[:]), newTS+5, target, []int64{9999}, []int64{9999})

	reqNew := makeReq(newBatch)
	reqRetry := makeReq(retryItem.batch)
	reqReuse := makeReq(reuseBatch)

	// (a) processCommitGroup MUST resolve reqRetry (idempotent) and reqReuse (ErrTxnIDReused)
	// BEFORE pruning for reqNew, even though used >= highWater and reqNew sorts ahead of reqReuse.
	fixture.backend.processCommitGroup([]*groupCommitReq{reqNew, reqRetry, reqReuse})
	if reqNew.err != nil {
		t.Fatalf("new commit in group failed: %v", reqNew.err)
	}
	if reqRetry.err != nil || reqRetry.result != retryItem.res {
		t.Fatalf("retry commit = (%+v, %v), want (%+v, nil)", reqRetry.result, reqRetry.err, retryItem.res)
	}
	if !errors.Is(reqReuse.err, storage.ErrTxnIDReused) {
		t.Fatalf("reuse commit err = %v, want ErrTxnIDReused", reqReuse.err)
	}
	fixture.backend.mu.Lock()
	groupPruned := fixture.backend.prunedPosition
	_, retryStillRetained := fixture.backend.transactions.Get(recoveryTxnID(retryItem.batch.TxID))
	fixture.backend.mu.Unlock()
	if groupPruned < reuseItem.res.LogPosition || retryStillRetained {
		t.Fatalf("proactive prune did not evict the retry/reuse TxIDs (prunedPosition=%d, retryRetained=%v); test would not exercise dedup-before-prune", groupPruned, retryStillRetained)
	}

	// (b) pruneTransactionsLocked with minFreeBytes >= IdentityBytes must prune down to 1 entry.
	fixture.backend.commitMu.Lock()
	fixture.backend.mu.Lock()
	err := fixture.backend.pruneTransactionsLocked(t.Context(), fixture.backend.limits.IdentityBytes)
	retainedLen := fixture.backend.transactions.Len()
	prunedPos := fixture.backend.prunedPosition
	frontierPos := fixture.backend.frontier.LogPosition
	fixture.backend.mu.Unlock()
	fixture.backend.commitMu.Unlock()
	if err != nil {
		t.Fatalf("emergency pruneTransactionsLocked: %v", err)
	}
	if retainedLen != 1 {
		t.Fatalf("after minFreeBytes==IdentityBytes prune, transactions.Len() = %d, want 1", retainedLen)
	}
	if prunedPos+retainedLen != frontierPos {
		t.Fatalf("prunedPosition(%d) + retained(%d) != frontier(%d)", prunedPos, retainedLen, frontierPos)
	}

	// (c) Multi-writer group whose size exceeds IdentityBytes mid-batch must
	// split into waves and commit EVERY writer without spurious ordered.ErrBudget.
	tightLimits := DefaultLimits()
	tightLimits.IdentityBytes = 1024 // ~9 AVL nodes max
	tight := openBackendFixtureWithLimits(t, tightLimits)
	const groupSize = 14
	reqs := make([]*groupCommitReq, groupSize)
	for i := range groupSize {
		n := uint64(i + 1)
		b := makeIntRowsBatch(t, tight, n, model.Timestamp(n*10), target, []int64{int64(n)}, []int64{int64(n * 10)})
		v, err := prepareValidatedMemtableBatch(t.Context(), b, tightLimits)
		if err != nil {
			t.Fatal(err)
		}
		reqs[i] = &groupCommitReq{
			ctx:          t.Context(),
			batch:        b,
			validated:    v,
			done:         make(chan struct{}),
			becomeLeader: make(chan struct{}, 1),
		}
	}
	tight.backend.processCommitGroup(reqs)
	for i, req := range reqs {
		if req.err != nil {
			t.Fatalf("tight-IdentityBytes group req[%d] failed: %v", i, req.err)
		}
		if req.result.LogPosition != uint64(i+1) {
			t.Fatalf("tight-IdentityBytes group req[%d] pos = %d, want %d", i, req.result.LogPosition, i+1)
		}
	}
	tight.backend.mu.Lock()
	tightPruned := tight.backend.prunedPosition
	tightLen := tight.backend.transactions.Len()
	tightFrontier := tight.backend.frontier.LogPosition
	tight.backend.mu.Unlock()
	if tightPruned+tightLen != tightFrontier {
		t.Fatalf("tight-IdentityBytes invariant broken: pruned=%d len=%d frontier=%d",
			tightPruned, tightLen, tightFrontier)
	}
}

// EGM-3 regression: ResolveCommit must release backend.mu while calling
// WALArchiveHook on both memtable-chain and direct-run recovery paths so hooks
// inspecting backend.State() do not deadlock.
func TestWS2ResolveCommitReleasesMuDuringWALArchiveHook(t *testing.T) {
	for _, tc := range []struct {
		name     string
		maxFiles uint64
	}{
		{name: "memtable", maxFiles: DefaultLimits().MaxFiles},
		{name: "direct_run", maxFiles: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := DefaultLimits()
			limits.MaxFiles = tc.maxFiles
			fixture := openBackendFixtureWithLimits(t, limits)
			if err := fixture.backend.Close(); err != nil {
				t.Fatal(err)
			}

			archiveFailure := errors.New("transient archive failure")
			var allow atomic.Bool
			var stateChecked atomic.Bool
			var backend *Backend

			fixture.config.WALArchiveDir = filepath.Join(t.TempDir(), "archive")
			fixture.config.WALArchiveHook = func(ctx context.Context, _ WALArchiveEntry) error {
				if !allow.Load() {
					return archiveFailure
				}
				// Calling backend.State acquires backend.mu; would deadlock if ResolveCommit held backend.mu.
				if _, err := backend.State(ctx); err != nil {
					return err
				}
				stateChecked.Store(true)
				return nil
			}
			var err error
			backend, err = Open(t.Context(), fixture.config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := backend.Close(); err != nil {
					t.Error(err)
				}
			})
			fixture.backend = backend

			batch := fixture.batch(t, 1, 20, 100, 200)
			if _, err := backend.ApplyMutations(t.Context(), batch); !errors.Is(err, archiveFailure) || !errors.Is(err, storage.ErrCommitIndeterminate) {
				t.Fatalf("ApplyMutations err = %v, want indeterminate archiveFailure", err)
			}
			allow.Store(true)
			res, err := backend.ResolveCommit(t.Context(), batch.TxID)
			if err != nil || res.State != storage.CommitCommitted {
				t.Fatalf("ResolveCommit = (%+v, %v), want CommitCommitted", res, err)
			}
			if !stateChecked.Load() {
				t.Fatal("WALArchiveHook was not invoked during ResolveCommit")
			}
		})
	}
}
