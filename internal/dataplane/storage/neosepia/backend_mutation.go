package neosepia

import (
	"cmp"
	"context"
	"errors"
	"math"
	"os"
	"slices"
	"unsafe"

	"github.com/gosuda/supersql-alpha/clock"
	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/ordered"
)

const batchEncodeFixedOverhead = uint64(4 + 16 + 8 + 16 + 32 + 32 + 8 + 8)

type valueBudgetChecker struct {
	used  uint64
	limit uint64
}

func (c *valueBudgetChecker) charge(count, size uint64) error {
	if count > (c.limit-c.used)/size {
		return model.ErrValueBudget
	}
	c.used += count * size
	return nil
}

func (c *valueBudgetChecker) check(ctx context.Context, value model.Value, depth int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if depth > 64 {
		return model.ErrValueDepth
	}
	for _, allocation := range [...]struct{ count, size uint64 }{
		{uint64(len(value.StrVal)), 1},
		{uint64(len(value.BytesVal)), 1},
		{uint64(len(value.VectorVal)), 4},
		{uint64(len(value.Dimensions)), uint64(unsafe.Sizeof(model.ArrayDimension{}))},
		{uint64(len(value.ArrayVal)), uint64(unsafe.Sizeof(model.Value{}))},
	} {
		if err := c.charge(allocation.count, allocation.size); err != nil {
			return err
		}
	}
	for _, child := range value.ArrayVal {
		if err := c.check(ctx, child, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func checkValueCopyBudget(ctx context.Context, value model.Value, maxBytes uint64) error {
	checker := valueBudgetChecker{limit: maxBytes}
	return checker.check(ctx, value, 0)
}

const maxPreEncodedWALBytes = uint64(256 << 10)

type boundedWALCaptureWriter struct {
	buf      []byte
	limit    uint64
	written  uint64
	overflow bool
}

func (w *boundedWALCaptureWriter) Write(p []byte) (int, error) {
	w.written += uint64(len(p))
	if !w.overflow {
		if uint64(len(w.buf))+uint64(len(p)) > w.limit {
			w.overflow = true
			w.buf = nil
		} else {
			w.buf = append(w.buf, p...)
		}
	}
	return len(p), nil
}

// prepareValidatedMemtableBatch fuses normalized batch validation, ChecksumCRC
// verification, SHA-256 identity hashing, mutation/WAL/row budget enforcement,
// and bounded WAL payload capture into a single streaming pass over batch.
func prepareValidatedMemtableBatch(ctx context.Context, batch storage.MutationBatch, limits Limits) (validatedMutationBatch, error) {
	if err := ctx.Err(); err != nil {
		return validatedMutationBatch{}, err
	}
	capture := boundedWALCaptureWriter{limit: min(limits.WALBytes, maxPreEncodedWALBytes)}
	totalBytes := batchEncodeFixedOverhead
	checkedHeaderBudget := false
	identity, err := batch.ValidateAndEncode(ctx, &capture, func(mut storage.Mutation, mutSize uint64) error {
		if !checkedHeaderBudget {
			if batchEncodeFixedOverhead > limits.WALBytes {
				return columnar.ErrBatchBudget
			}
			checkedHeaderBudget = true
		}
		if mutSize > limits.MutationBytes || mutSize > math.MaxUint64-8 {
			return columnar.ErrBatchBudget
		}
		framedSize := mutSize + 8
		if framedSize > limits.WALBytes-totalBytes {
			return columnar.ErrBatchBudget
		}
		totalBytes += framedSize
		if mut.Op == storage.MutationUpsert {
			rowChecker := valueBudgetChecker{limit: limits.RowBytes}
			for _, v := range mut.Values {
				if err := rowChecker.check(ctx, v, 0); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return validatedMutationBatch{}, err
	}
	if capture.written > limits.WALBytes {
		return validatedMutationBatch{}, columnar.ErrBatchBudget
	}
	for _, layout := range batch.Layouts {
		for _, col := range layout.Columns {
			if col.HasMissingValue {
				if err := checkValueCopyBudget(ctx, col.MissingValue, limits.RowBytes); err != nil {
					return validatedMutationBatch{}, err
				}
			}
		}
	}
	var encoded []byte
	if !capture.overflow {
		encoded = capture.buf
	}
	return validatedMutationBatch{batch: batch, identity: identity, encoded: encoded}, nil
}

func (backend *Backend) ApplyMutations(ctx context.Context, batch storage.MutationBatch) (storage.ApplyResult, error) {
	backend.mu.Lock()
	limits := backend.limits
	backend.mu.Unlock()
	if !memtableEnabled(limits) {
		return backend.applyMutationDirect(ctx, batch)
	}
	// Pre-validate, enforce budgets, hash, and pre-encode outside locks in one pass.
	validated, err := prepareValidatedMemtableBatch(ctx, batch, limits)
	if err != nil {
		return storage.ApplyResult{}, err
	}
	return backend.applyMutationGrouped(ctx, batch, validated)
}

func (backend *Backend) applyMutationGrouped(ctx context.Context, batch storage.MutationBatch, validated validatedMutationBatch) (storage.ApplyResult, error) {
	req := &groupCommitReq{
		ctx:          ctx,
		batch:        batch,
		validated:    validated,
		done:         make(chan struct{}),
		becomeLeader: make(chan struct{}, 1),
	}
	backend.groupMu.Lock()
	backend.groupQueue = append(backend.groupQueue, req)
	isLeader := !backend.groupActive
	if isLeader {
		backend.groupActive = true
	}
	backend.groupMu.Unlock()

	if isLeader {
		backend.runGroupCommitLeaderOnce()
		return req.result, req.err
	}
	select {
	case <-req.done:
		return req.result, req.err
	case <-req.becomeLeader:
		if err := ctx.Err(); err != nil {
			backend.relinquishPromotedLeader(req)
			return storage.ApplyResult{}, err
		}
		backend.runGroupCommitLeaderOnce()
		return req.result, req.err
	case <-ctx.Done():
		backend.groupMu.Lock()
		if req.promoted {
			backend.relinquishPromotedLeaderLocked(req)
			return storage.ApplyResult{}, ctx.Err()
		}
		for i, queued := range backend.groupQueue {
			if queued == req {
				backend.groupQueue = append(backend.groupQueue[:i], backend.groupQueue[i+1:]...)
				backend.groupMu.Unlock()
				return storage.ApplyResult{}, ctx.Err()
			}
		}
		backend.groupMu.Unlock()
		// Leader already claimed this request; wait for its exact durable outcome.
		<-req.done
		return req.result, req.err
	}
}

func (backend *Backend) relinquishPromotedLeader(req *groupCommitReq) {
	backend.groupMu.Lock()
	backend.relinquishPromotedLeaderLocked(req)
}

// relinquishPromotedLeaderLocked removes a promoted leader whose context was
// cancelled before claiming a batch and hands leadership to the next waiter.
// Caller holds backend.groupMu; this method unlocks backend.groupMu.
func (backend *Backend) relinquishPromotedLeaderLocked(req *groupCommitReq) {
	for i, queued := range backend.groupQueue {
		if queued == req {
			backend.groupQueue = append(backend.groupQueue[:i], backend.groupQueue[i+1:]...)
			break
		}
	}
	var next *groupCommitReq
	if len(backend.groupQueue) > 0 {
		next = backend.groupQueue[0]
		next.promoted = true
	} else {
		backend.groupActive = false
	}
	backend.groupMu.Unlock()
	if next != nil {
		next.becomeLeader <- struct{}{}
	}
}

// runGroupCommitLeaderOnce processes a single bounded batch (containing the
// leader's own request at groupQueue[0]) and immediately hands leadership to
// the next queued waiter so the committing leader returns alongside its peers.
func (backend *Backend) runGroupCommitLeaderOnce() {
	backend.groupMu.Lock()
	if len(backend.groupQueue) == 0 {
		backend.groupActive = false
		backend.groupMu.Unlock()
		return
	}
	n := min(len(backend.groupQueue), maxGroupCommitBatch)
	group := make([]*groupCommitReq, n)
	copy(group, backend.groupQueue[:n])
	copy(backend.groupQueue, backend.groupQueue[n:])
	clear(backend.groupQueue[len(backend.groupQueue)-n:])
	backend.groupQueue = backend.groupQueue[:len(backend.groupQueue)-n]
	backend.groupMu.Unlock()

	backend.processCommitGroup(group)
	for _, req := range group {
		close(req.done)
	}

	backend.groupMu.Lock()
	if len(backend.groupQueue) > 0 {
		next := backend.groupQueue[0]
		next.promoted = true
		backend.groupMu.Unlock()
		next.becomeLeader <- struct{}{}
		return
	}
	backend.groupActive = false
	backend.groupMu.Unlock()
}

// needsPreWALMemtableFlush reports whether the memtable should be flushed to
// SSTs before writing WAL segments so staging will not hit ordered.ErrBudget
// or exceed the hard memtable ceiling after WAL publication.
func (backend *Backend) needsPreWALMemtableFlush(incomingMuts, nodeBudget uint64) bool {
	if backend.memtable.empty() {
		return false
	}
	if backend.flushErr != nil && backend.memtable.totalBytes >= memtableHardMaxBytes(backend.limits) {
		return true
	}
	if nodeBudget == 0 {
		return false
	}
	usedNodes := backend.memtable.nodeBytes()
	if usedNodes >= nodeBudget-nodeBudget/4 {
		return true
	}
	// Conservative per-mutation estimate including AVL path-copy headroom.
	est := saturatingMulU64(incomingMuts, 256)
	return est >= nodeBudget-usedNodes
}

// pruneTransactionsLocked proactively evicts the oldest contiguous prefix of
// backend.transactions when its AVL node footprint crosses 75% of IdentityBytes
// (or cannot fit minFreeBytes), keeping prunedPosition + transactions.Len() ==
// frontier.LogPosition intact so sustained writes never exhaust IdentityBytes.
// Caller holds backend.commitMu and backend.mu.
func (backend *Backend) pruneTransactionsLocked(ctx context.Context, minFreeBytes uint64) error {
	limit := backend.limits.IdentityBytes
	if limit == 0 || backend.transactions.Len() <= 1 || backend.pending != nil || backend.metadataUncertain {
		return nil
	}
	used := backend.transactions.NodeBytes()
	highWater := limit - limit/4
	needsPrune := used >= highWater
	if !needsPrune && minFreeBytes > 0 && (used >= limit || limit-used < minFreeBytes) {
		needsPrune = true
	}
	if !needsPrune {
		return nil
	}
	entries := make([]baseTransaction, 0, int(backend.transactions.Len()))
	cursor := backend.transactions.First(false)
	for {
		if err := ctx.Err(); err != nil {
			cursor.Close()
			return err
		}
		id, rec, ok := cursor.Next()
		if !ok {
			break
		}
		entries = append(entries, baseTransaction{id: id, record: rec})
	}
	cursor.Close()
	slices.SortFunc(entries, func(a, b baseTransaction) int {
		if a.record.Result.LogPosition < b.record.Result.LogPosition {
			return -1
		}
		if a.record.Result.LogPosition > b.record.Result.LogPosition {
			return 1
		}
		return a.id.Compare(b.id)
	})
	targetKeep := min(len(entries)/2, int(maxRetainedBaseTransactions(limit)))
	if targetKeep < 1 {
		targetKeep = 1
	}
	targetBytes := limit / 2
	if minFreeBytes >= limit {
		targetBytes = 0
		targetKeep = 1
	} else if minFreeBytes > 0 {
		targetBytes = min(targetBytes, limit-minFreeBytes)
	}
	for {
		keepFrom := len(entries) - targetKeep
		if keepFrom <= 0 {
			return nil
		}
		var rebuilt ordered.Tree[recoveryTxnID, transactionRecord]
		var buildErr error
		for _, entry := range entries[keepFrom:] {
			if err := ctx.Err(); err != nil {
				return err
			}
			var rem uint64
			if limit > rebuilt.NodeBytes() {
				rem = limit - rebuilt.NodeBytes()
			}
			rebuilt, _, buildErr = rebuilt.Set(entry.id, entry.record, rem)
			if buildErr != nil {
				break
			}
		}
		if buildErr == nil && (rebuilt.NodeBytes() <= targetBytes || targetKeep <= 1) {
			evicted := entries[keepFrom-1]
			backend.transactions = rebuilt
			backend.prunedPosition = evicted.record.Result.LogPosition
			backend.prunedCommitTS = evicted.record.Result.CommitTS
			return nil
		}
		if buildErr != nil && !errors.Is(buildErr, ordered.ErrBudget) {
			return buildErr
		}
		if targetKeep <= 1 {
			return nil
		}
		targetKeep /= 2
		if targetKeep < 1 {
			targetKeep = 1
		}
	}
}

func (backend *Backend) processCommitGroup(group []*groupCommitReq) {
	backend.commitMu.Lock()
	defer backend.commitMu.Unlock()

	backend.mu.Lock()
	hasFault := backend.commitFault != nil
	backend.mu.Unlock()
	if hasFault {
		for _, req := range group {
			req.result, req.err = backend.commitOneMemtable(req.ctx, req.batch, req.validated)
		}
		return
	}

	// Sort concurrent commit requests by CommitTS ascending so concurrent writers
	// arriving slightly out of timestamp order commit cleanly in strict order.
	if len(group) > 1 {
		slices.SortStableFunc(group, func(a, b *groupCommitReq) int {
			return cmp.Compare(a.batch.CommitTS, b.batch.CommitTS)
		})
	}

	remaining := group
	for len(remaining) > 0 {
		backend.mu.Lock()
		if backend.closed {
			backend.mu.Unlock()
			for _, req := range remaining {
				req.err = storage.ErrClosed
			}
			return
		}
		nextPos := backend.frontier.LogPosition
		minTS := backend.closedTimestamp()
		activeLeap := backend.state.Scales[len(backend.state.Scales)-1].Scale.LeapHistoryID

		// Pass 1: resolve cancellations, already-committed retries/reuses, and
		// indeterminate states BEFORE any proactive pruning so retried or reused
		// TxIDs in this group are never evicted prior to lookup.
		candidates := make([]*groupCommitReq, 0, len(remaining))
		hasStageable := false
		for _, req := range remaining {
			if err := req.ctx.Err(); err != nil {
				req.err = err
				continue
			}
			id := recoveryTxnID(req.batch.TxID)
			if previous, found := backend.transactions.Get(id); found {
				if previous.Identity != req.validated.identity {
					req.err = storage.ErrTxnIDReused
				} else {
					req.result = previous.Result
				}
				continue
			}
			if backend.pending != nil {
				if backend.pendingTxnIDMismatch(req.batch.TxID, req.validated.identity) {
					req.err = storage.ErrTxnIDReused
				} else {
					req.err = storage.ErrCommitIndeterminate
				}
				continue
			}
			if backend.metadataUncertain {
				req.err = storage.ErrCommitIndeterminate
				continue
			}
			if req.batch.CommitTS > minTS && nextPos < math.MaxUint64 &&
				req.batch.Epoch.LeapHistory == activeLeap &&
				req.batch.Epoch.Assurance != ([16]byte{}) &&
				req.batch.Epoch.Config != ([32]byte{}) {
				hasStageable = true
			}
			candidates = append(candidates, req)
		}
		if len(candidates) == 0 {
			backend.mu.Unlock()
			return
		}
		if hasStageable {
			_ = backend.pruneTransactionsLocked(context.Background(), min(uint64(len(candidates))*256, backend.limits.IdentityBytes/2))
		}

		staged := make([]stagedGroupCommit, 0, len(candidates))
		stagedByTxID := make(map[recoveryTxnID]int, len(candidates))
		stagingTxns := backend.transactions
		var stagedMuts uint64
		var deferred []*groupCommitReq

		for idxReq, req := range candidates {
			id := recoveryTxnID(req.batch.TxID)
			if idx, inGroup := stagedByTxID[id]; inGroup {
				if staged[idx].decision.Identity != req.validated.identity {
					req.err = storage.ErrTxnIDReused
				} else {
					staged[idx].duplicates = append(staged[idx].duplicates, req)
				}
				continue
			}
			if req.batch.CommitTS <= minTS || nextPos == math.MaxUint64 {
				req.err = storage.ErrInvalidMutation
				continue
			}
			if req.batch.Epoch.LeapHistory != activeLeap || req.batch.Epoch.Assurance == ([16]byte{}) || req.batch.Epoch.Config == ([32]byte{}) {
				req.err = clock.ErrClockEpochChanged
				continue
			}
			position := nextPos + 1
			result := storage.ApplyResult{
				AppliedCount: req.batch.Count(),
				CommitTS:     req.batch.CommitTS,
				ChecksumCRC:  req.batch.ChecksumCRC,
				LogPosition:  position,
			}
			var rem uint64
			if backend.limits.IdentityBytes > stagingTxns.NodeBytes() {
				rem = backend.limits.IdentityBytes - stagingTxns.NodeBytes()
			}
			updatedTxns, _, err := stagingTxns.Set(id, transactionRecord{Identity: req.validated.identity, Result: result}, rem)
			if errors.Is(err, ordered.ErrBudget) {
				if len(staged) > 0 {
					// Commit the staged prefix first, then prune and continue
					// with the remaining subset of this already-dequeued group.
					deferred = candidates[idxReq:]
					break
				}
				if backend.transactions.Len() > 1 {
					prevBytes := backend.transactions.NodeBytes()
					_ = backend.pruneTransactionsLocked(context.Background(), backend.limits.IdentityBytes)
					if backend.transactions.NodeBytes() < prevBytes {
						stagingTxns = backend.transactions
						rem = 0
						if backend.limits.IdentityBytes > stagingTxns.NodeBytes() {
							rem = backend.limits.IdentityBytes - stagingTxns.NodeBytes()
						}
						updatedTxns, _, err = stagingTxns.Set(id, transactionRecord{Identity: req.validated.identity, Result: result}, rem)
					}
				}
			}
			if err != nil {
				req.err = err
				continue
			}
			stagingTxns = updatedTxns
			nextPos = position
			minTS = req.batch.CommitTS
			stagedMuts = saturatingAddU64(stagedMuts, req.batch.Count())
			stagedByTxID[id] = len(staged)
			staged = append(staged, stagedGroupCommit{
				req:      req,
				position: position,
				decision: runDecision{
					Position:      position,
					TxID:          req.batch.TxID,
					CommitTS:      req.batch.CommitTS,
					Identity:      req.validated.identity,
					MutationCount: req.batch.Count(),
				},
				result:       result,
				transactions: stagingTxns,
			})
		}
		if len(staged) == 0 {
			backend.mu.Unlock()
			return
		}
		nodeBudget := memtableNodeBudget(backend.limits)
		if backend.needsPreWALMemtableFlush(stagedMuts, nodeBudget) {
			if err := backend.flushMemtableReleasingMu(context.Background(), 0); err != nil {
				backend.mu.Unlock()
				for i := range staged {
					staged[i].setError(err)
				}
				for _, req := range deferred {
					req.err = err
				}
				return
			}
			if backend.closed {
				backend.mu.Unlock()
				for i := range staged {
					staged[i].setError(storage.ErrClosed)
				}
				for _, req := range deferred {
					req.err = storage.ErrClosed
				}
				return
			}
		}
		commitsRoot := backend.directory.commits
		walBytes := backend.limits.WALBytes
		rowBytes := backend.limits.RowBytes
		dbCipher := backend.cipher
		archiver := backend.archiver
		backend.mu.Unlock()

		// Write & fsync all staged WAL segments with ONE single directory sync!
		linked, walErr := writeCommitGroupWithCipher(context.Background(), commitsRoot, staged, walBytes, dbCipher)
		if walErr == nil && archiver != nil {
			for _, item := range staged {
				if archErr := archiver.archiveCommit(context.Background(), commitsRoot, item.position, item.result.CommitTS); archErr != nil {
					walErr = errors.Join(storage.ErrCommitIndeterminate, archErr)
					break
				}
			}
		}

		backend.mu.Lock()

		if walErr != nil {
			if linked == 0 && !errors.Is(walErr, storage.ErrCommitIndeterminate) {
				backend.mu.Unlock()
				for i := range staged {
					staged[i].setError(walErr)
				}
				for _, req := range deferred {
					req.err = walErr
				}
				return
			}
			// One or more segments may have been linked on disk. Record ONLY the
			// prefix whose publication was attempted, each with its own cumulative
			// transaction tree snapshot (never attaching unlinked siblings), and
			// mark metadata uncertain until ResolveCommit reconciles disk state.
			uncertain := min(linked+1, len(staged))
			backend.pending = buildPendingChain(staged[:uncertain])
			if linked > 0 {
				backend.metadataUncertain = true
			}
			backend.mu.Unlock()
			indetErr := errors.Join(storage.ErrCommitIndeterminate, walErr)
			for i := range staged {
				staged[i].setError(indetErr)
			}
			remaining = deferred
			continue
		}

		// Stage every durably WAL-committed batch into the in-memory memtable.
		stageFailed := false
		for i := range staged {
			item := &staged[i]
			err := backend.memtable.stageBatchWithBudget(context.Background(), item.decision, item.req.batch.Epoch, item.req.batch, rowBytes, nodeBudget)
			if errors.Is(err, ordered.ErrBudget) && !backend.memtable.empty() {
				if flushErr := backend.flushMemtableReleasingMu(context.Background(), 0); flushErr == nil {
					err = backend.memtable.stageBatchWithBudget(context.Background(), item.decision, item.req.batch.Epoch, item.req.batch, rowBytes, nodeBudget)
				} else {
					err = errors.Join(err, flushErr)
				}
			}
			if err != nil {
				// WAL segments staged[i:] are already durable on disk; record them
				// as pending and mark metadata uncertain so no subsequent commit
				// can reuse their LogPosition and ResolveCommit can recover them.
				backend.pending = buildPendingChain(staged[i:])
				backend.metadataUncertain = true
				backend.mu.Unlock()
				indetErr := errors.Join(storage.ErrCommitIndeterminate, err)
				for j := i; j < len(staged); j++ {
					staged[j].setError(indetErr)
				}
				stageFailed = true
				break
			}
			backend.transactions = item.transactions
			backend.frontier = recoveredPosition{LogPosition: item.result.LogPosition, CommitTS: item.result.CommitTS}
			backend.publishedEpoch = item.req.batch.Epoch
			item.setResult(item.result)
		}
		if stageFailed {
			remaining = deferred
			continue
		}

		shouldFlush := backend.memtable.shouldFlush(backend.limits) && !backend.closed
		backend.mu.Unlock()

		if shouldFlush {
			// Data is already durable in WAL and visible in memtable; flush with
			// backend.mu released so concurrent readers are never stalled.
			_ = backend.flushMemtable(context.Background(), 0)
		}
		remaining = deferred
	}
}

func (backend *Backend) commitOneMemtable(ctx context.Context, batch storage.MutationBatch, validated validatedMutationBatch) (storage.ApplyResult, error) {
	backend.mu.Lock()
	if backend.closed {
		backend.mu.Unlock()
		return storage.ApplyResult{}, storage.ErrClosed
	}
	id := recoveryTxnID(batch.TxID)
	if previous, found := backend.transactions.Get(id); found {
		backend.mu.Unlock()
		if previous.Identity != validated.identity {
			return storage.ApplyResult{}, storage.ErrTxnIDReused
		}
		return previous.Result, nil
	}
	if backend.pending != nil {
		same := backend.pendingTxnIDMismatch(batch.TxID, validated.identity)
		backend.mu.Unlock()
		if same {
			return storage.ApplyResult{}, storage.ErrTxnIDReused
		}
		return storage.ApplyResult{}, storage.ErrCommitIndeterminate
	}
	if backend.metadataUncertain {
		backend.mu.Unlock()
		return storage.ApplyResult{}, storage.ErrCommitIndeterminate
	}
	if batch.CommitTS <= backend.closedTimestamp() || backend.frontier.LogPosition == math.MaxUint64 {
		backend.mu.Unlock()
		return storage.ApplyResult{}, storage.ErrInvalidMutation
	}
	active := backend.state.Scales[len(backend.state.Scales)-1]
	if batch.Epoch.LeapHistory != active.Scale.LeapHistoryID || batch.Epoch.Assurance == ([16]byte{}) || batch.Epoch.Config == ([32]byte{}) {
		backend.mu.Unlock()
		return storage.ApplyResult{}, clock.ErrClockEpochChanged
	}
	if err := backend.pruneTransactionsLocked(ctx, 256); err != nil {
		backend.mu.Unlock()
		return storage.ApplyResult{}, err
	}
	position := backend.frontier.LogPosition + 1
	result := storage.ApplyResult{AppliedCount: batch.Count(), CommitTS: batch.CommitTS, ChecksumCRC: batch.ChecksumCRC, LogPosition: position}
	var rem uint64
	if backend.limits.IdentityBytes > backend.transactions.NodeBytes() {
		rem = backend.limits.IdentityBytes - backend.transactions.NodeBytes()
	}
	transactions, _, err := backend.transactions.Set(id, transactionRecord{Identity: validated.identity, Result: result}, rem)
	if errors.Is(err, ordered.ErrBudget) && backend.transactions.Len() > 1 {
		prevBytes := backend.transactions.NodeBytes()
		if pruneErr := backend.pruneTransactionsLocked(ctx, backend.limits.IdentityBytes); pruneErr != nil {
			backend.mu.Unlock()
			return storage.ApplyResult{}, pruneErr
		}
		if backend.transactions.NodeBytes() < prevBytes {
			rem = 0
			if backend.limits.IdentityBytes > backend.transactions.NodeBytes() {
				rem = backend.limits.IdentityBytes - backend.transactions.NodeBytes()
			}
			transactions, _, err = backend.transactions.Set(id, transactionRecord{Identity: validated.identity, Result: result}, rem)
		}
	}
	if err != nil {
		backend.mu.Unlock()
		return storage.ApplyResult{}, err
	}
	if backend.needsPreWALMemtableFlush(batch.Count(), memtableNodeBudget(backend.limits)) {
		if err := backend.flushMemtableReleasingMu(ctx, 0); err != nil {
			backend.mu.Unlock()
			return storage.ApplyResult{}, err
		}
		if backend.closed {
			backend.mu.Unlock()
			return storage.ApplyResult{}, storage.ErrClosed
		}
	}
	decision := runDecision{Position: position, TxID: batch.TxID, CommitTS: batch.CommitTS, Identity: validated.identity, MutationCount: batch.Count()}
	commitsRoot := backend.directory.commits
	walBytes := backend.limits.WALBytes
	commitFault := backend.commitFault
	dbCipher := backend.cipher
	archiver := backend.archiver
	backend.mu.Unlock()

	walRes, err := writeCommitWithCipher(ctx, commitsRoot, position, batch, validated.identity, walBytes, commitFault, dbCipher)
	if err == nil && archiver != nil {
		if archErr := archiver.archiveCommit(ctx, commitsRoot, position, batch.CommitTS); archErr != nil {
			err = errors.Join(storage.ErrCommitIndeterminate, archErr)
		}
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if err != nil && !errors.Is(err, storage.ErrCommitIndeterminate) {
		return storage.ApplyResult{}, err
	}
	batchCopy := batch
	backend.pending = &pendingCommit{decision: decision, epoch: batch.Epoch, transactions: transactions, batch: &batchCopy}
	if err != nil {
		return storage.ApplyResult{}, err
	}
	if err := backend.publishMemtableCommit(ctx, walRes, batch); err != nil {
		return storage.ApplyResult{}, errors.Join(storage.ErrCommitIndeterminate, err)
	}
	return walRes, nil
}

func (backend *Backend) publishMemtableCommit(ctx context.Context, result storage.ApplyResult, batch storage.MutationBatch) error {
	pending := backend.pending
	expected, found := pending.transactions.Get(recoveryTxnID(pending.decision.TxID))
	if !found || result != expected.Result {
		return storage.ErrCorruptStorage
	}
	if backend.commitFault != nil {
		if err := backend.commitFault(commitBeforeReaderPublication); err != nil {
			return err
		}
	}
	nodeBudget := memtableNodeBudget(backend.limits)
	err := backend.memtable.stageBatchWithBudget(ctx, pending.decision, pending.epoch, batch, backend.limits.RowBytes, nodeBudget)
	if errors.Is(err, ordered.ErrBudget) && !backend.memtable.empty() {
		if flushErr := backend.flushMemtableReleasingMu(context.WithoutCancel(ctx), 0); flushErr == nil {
			err = backend.memtable.stageBatchWithBudget(ctx, pending.decision, pending.epoch, batch, backend.limits.RowBytes, nodeBudget)
		} else {
			err = errors.Join(err, flushErr)
		}
	}
	if err != nil {
		backend.metadataUncertain = true
		return err
	}
	backend.frontier = recoveredPosition{LogPosition: result.LogPosition, CommitTS: result.CommitTS}
	backend.publishedEpoch = pending.epoch
	backend.transactions = pending.transactions
	backend.pending = pending.next
	if backend.memtable.shouldFlush(backend.limits) && !backend.closed {
		_ = backend.flushMemtableReleasingMu(context.WithoutCancel(ctx), 0)
	}
	if backend.commitFault != nil {
		return backend.commitFault(commitReaderPublished)
	}
	return nil
}

func buildPendingChain(items []stagedGroupCommit) *pendingCommit {
	var head, tail *pendingCommit
	for i := range items {
		item := items[i]
		batchCopy := item.req.batch
		node := &pendingCommit{
			decision:     item.decision,
			epoch:        item.req.batch.Epoch,
			transactions: item.transactions,
			batch:        &batchCopy,
		}
		if head == nil {
			head = node
			tail = node
		} else {
			tail.next = node
			tail = node
		}
	}
	return head
}

func (backend *Backend) hasPendingTxn(id model.TxnID) bool {
	for p := backend.pending; p != nil; p = p.next {
		if p.decision.TxID == id {
			return true
		}
	}
	return false
}

func (backend *Backend) pendingTxnIDMismatch(id model.TxnID, identity [32]byte) bool {
	for p := backend.pending; p != nil; p = p.next {
		if p.decision.TxID == id && p.decision.Identity != identity {
			return true
		}
	}
	return false
}

func (backend *Backend) applyMutationDirect(ctx context.Context, batch storage.MutationBatch) (storage.ApplyResult, error) {
	backend.commitMu.Lock()
	defer backend.commitMu.Unlock()
	backend.mu.Lock()
	if backend.closed {
		backend.mu.Unlock()
		return storage.ApplyResult{}, storage.ErrClosed
	}
	validated, err := validateMutationBatch(ctx, batch)
	if err != nil {
		backend.mu.Unlock()
		return storage.ApplyResult{}, err
	}
	id := recoveryTxnID(batch.TxID)
	if previous, found := backend.transactions.Get(id); found {
		backend.mu.Unlock()
		if previous.Identity != validated.identity {
			return storage.ApplyResult{}, storage.ErrTxnIDReused
		}
		return previous.Result, nil
	}
	if backend.pending != nil {
		same := backend.pendingTxnIDMismatch(batch.TxID, validated.identity)
		backend.mu.Unlock()
		if same {
			return storage.ApplyResult{}, storage.ErrTxnIDReused
		}
		return storage.ApplyResult{}, storage.ErrCommitIndeterminate
	}
	if backend.metadataUncertain {
		backend.mu.Unlock()
		return storage.ApplyResult{}, storage.ErrCommitIndeterminate
	}
	if batch.CommitTS <= backend.closedTimestamp() || backend.frontier.LogPosition == math.MaxUint64 {
		backend.mu.Unlock()
		return storage.ApplyResult{}, storage.ErrInvalidMutation
	}
	active := backend.state.Scales[len(backend.state.Scales)-1]
	if batch.Epoch.LeapHistory != active.Scale.LeapHistoryID || batch.Epoch.Assurance == ([16]byte{}) || batch.Epoch.Config == ([32]byte{}) {
		backend.mu.Unlock()
		return storage.ApplyResult{}, clock.ErrClockEpochChanged
	}
	if err := backend.pruneTransactionsLocked(ctx, 256); err != nil {
		backend.mu.Unlock()
		return storage.ApplyResult{}, err
	}
	position := backend.frontier.LogPosition + 1
	result := storage.ApplyResult{AppliedCount: batch.Count(), CommitTS: batch.CommitTS, ChecksumCRC: batch.ChecksumCRC, LogPosition: position}
	var rem uint64
	if backend.limits.IdentityBytes > backend.transactions.NodeBytes() {
		rem = backend.limits.IdentityBytes - backend.transactions.NodeBytes()
	}
	transactions, _, err := backend.transactions.Set(id, transactionRecord{Identity: validated.identity, Result: result}, rem)
	if errors.Is(err, ordered.ErrBudget) && backend.transactions.Len() > 1 {
		prevBytes := backend.transactions.NodeBytes()
		if pruneErr := backend.pruneTransactionsLocked(ctx, backend.limits.IdentityBytes); pruneErr != nil {
			backend.mu.Unlock()
			return storage.ApplyResult{}, pruneErr
		}
		if backend.transactions.NodeBytes() < prevBytes {
			rem = 0
			if backend.limits.IdentityBytes > backend.transactions.NodeBytes() {
				rem = backend.limits.IdentityBytes - backend.transactions.NodeBytes()
			}
			transactions, _, err = backend.transactions.Set(id, transactionRecord{Identity: validated.identity, Result: result}, rem)
		}
	}
	if err != nil {
		backend.mu.Unlock()
		return storage.ApplyResult{}, err
	}
	directory := backend.directory
	runs := backend.runs
	preparation := backend.preparationLimits()
	walBytes := backend.limits.WALBytes
	publicationBytes := backend.limits.PublicationBytes
	commitFault := backend.commitFault
	archiver := backend.archiver
	backend.mu.Unlock()
	submitted, err := commitMutationRuns(ctx, directory, runs, position, validated, preparation, walBytes, publicationBytes, commitFault)
	if err == nil && archiver != nil {
		if archErr := archiver.archiveCommit(ctx, directory.commits, position, batch.CommitTS); archErr != nil {
			err = errors.Join(storage.ErrCommitIndeterminate, archErr)
		}
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if err != nil && !errors.Is(err, storage.ErrCommitIndeterminate) {
		return storage.ApplyResult{}, err
	}
	backend.pending = &pendingCommit{decision: submitted.Decision, epoch: batch.Epoch, transactions: transactions, admission: submitted.Admission}
	if err != nil {
		return storage.ApplyResult{}, err
	}
	if err := backend.publishCommit(ctx, submitted.Result); err != nil {
		return storage.ApplyResult{}, errors.Join(storage.ErrCommitIndeterminate, err)
	}
	return submitted.Result, nil
}

func (backend *Backend) publishCommit(ctx context.Context, result storage.ApplyResult) error {
	pending := backend.pending
	expected, found := pending.transactions.Get(recoveryTxnID(pending.decision.TxID))
	if !found || result != expected.Result {
		return storage.ErrCorruptStorage
	}
	if backend.commitFault != nil {
		if err := backend.commitFault(commitBeforeReaderPublication); err != nil {
			return err
		}
	}
	if err := pending.admission.publish(ctx); err != nil {
		return err
	}
	backend.frontier = recoveredPosition{LogPosition: result.LogPosition, CommitTS: result.CommitTS}
	backend.publishedEpoch = pending.epoch
	backend.transactions = pending.transactions
	backend.pending = nil
	// Admission is consumed; finish decision bookkeeping before exposing a fault.
	if backend.commitFault != nil {
		return backend.commitFault(commitReaderPublished)
	}
	return nil
}

// archiveCommitReleasingMu invokes the WAL archiver with backend.mu released
// (while backend.commitMu stays held) so concurrent readers are never stalled
// and WALArchiveHook callbacks inspecting backend state cannot deadlock.
// backend.mu is always held on return.
func (backend *Backend) archiveCommitReleasingMu(ctx context.Context, position uint64, commitTS model.Timestamp) error {
	archiver := backend.archiver
	if archiver == nil {
		return nil
	}
	commitsRoot := backend.directory.commits
	backend.mu.Unlock()
	var archErr error
	func() {
		defer backend.mu.Lock()
		archErr = archiver.archiveCommit(ctx, commitsRoot, position, commitTS)
	}()
	if archErr != nil {
		return errors.Join(storage.ErrCommitIndeterminate, archErr)
	}
	if backend.closed {
		return storage.ErrClosed
	}
	return nil
}

func (backend *Backend) ResolveCommit(ctx context.Context, id model.TxnID) (storage.CommitResolution, error) {
	backend.commitMu.Lock()
	defer backend.commitMu.Unlock()
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.closed {
		return storage.CommitResolution{}, storage.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return storage.CommitResolution{}, err
	}
	if id == (model.TxnID{}) {
		return storage.CommitResolution{}, storage.ErrInvalidMutation
	}
	if previous, found := backend.transactions.Get(recoveryTxnID(id)); found {
		return storage.CommitResolution{State: storage.CommitCommitted, Result: previous.Result}, nil
	}
	if backend.metadataUncertain {
		if err := backend.resolveMetadata(ctx); err != nil {
			return storage.CommitResolution{}, err
		}
	}
	if backend.pending == nil || !backend.hasPendingTxn(id) {
		return storage.CommitResolution{State: storage.CommitNotCommitted}, nil
	}
	if backend.pending.admission == nil {
		// Pending memtable commit (single or group chain): WAL segments
		// commits/<pos>.wal are the commit decisions. Reconcile in strict
		// LogPosition order from the head of the pending chain.
		for backend.pending != nil && backend.pending.admission == nil {
			head := backend.pending
			record, err := openCommitWithCipher(ctx, backend.directory.commits, head.decision.Position, backend.limits.recovery().Batch, backend.cipher)
			if errors.Is(err, os.ErrNotExist) {
				if err := ctx.Err(); err != nil {
					return storage.CommitResolution{}, err
				}
				if err := syncCommitDirectory(backend.directory.commits); err != nil {
					return storage.CommitResolution{}, err
				}
				// Group commits link strictly in ascending LogPosition order,
				// so once a position is absent on disk no subsequent segment
				// in the chain was linked either.
				backend.pending = nil
				break
			}
			if err != nil {
				return storage.CommitResolution{}, err
			}
			if record.Batch.TxID != head.decision.TxID || record.Identity != head.decision.Identity ||
				record.Result.CommitTS != head.decision.CommitTS || record.Result.AppliedCount != head.decision.MutationCount {
				_ = record.Close()
				return storage.CommitResolution{}, storage.ErrCorruptStorage
			}
			if err := syncCommitDirectory(backend.directory.commits); err != nil {
				_ = record.Close()
				return storage.CommitResolution{}, err
			}
			if err := backend.archiveCommitReleasingMu(ctx, head.decision.Position, head.decision.CommitTS); err != nil {
				_ = record.Close()
				return storage.CommitResolution{}, err
			}
			pubErr := backend.publishMemtableCommit(ctx, record.Result, record.Batch)
			closeErr := record.Close()
			if err := errors.Join(pubErr, closeErr); err != nil {
				if head.decision.TxID == id {
					return storage.CommitResolution{State: storage.CommitCommitted, Result: record.Result}, err
				}
				return storage.CommitResolution{}, err
			}
		}
		if previous, found := backend.transactions.Get(recoveryTxnID(id)); found {
			return storage.CommitResolution{State: storage.CommitCommitted, Result: previous.Result}, nil
		}
		return storage.CommitResolution{State: storage.CommitNotCommitted}, nil
	}
	resolution, _, err := resolveMutationRuns(ctx, backend.directory, backend.pending.decision, backend.preparationLimits(), backend.limits.recovery().Batch)
	if err != nil {
		return resolution, err
	}
	switch resolution.State {
	case storage.CommitNotCommitted:
		if err := backend.pending.admission.Close(); err != nil {
			return resolution, err
		}
		backend.pending = nil
	case storage.CommitCommitted:
		if err := backend.archiveCommitReleasingMu(ctx, backend.pending.decision.Position, backend.pending.decision.CommitTS); err != nil {
			return storage.CommitResolution{}, err
		}
		if err := backend.publishCommit(ctx, resolution.Result); err != nil {
			return resolution, err
		}
	}
	return resolution, nil
}
