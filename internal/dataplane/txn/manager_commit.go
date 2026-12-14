package txn

import (
	"context"
	"errors"
	"math"

	"github.com/gosuda/supersql-alpha/clock"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
)

var ErrReadOnlyTransaction = &model.Error{Code: "25006", Message: "cannot write in a read-only transaction"}

var errCommitSequenceExhausted = &model.Error{Code: "54000", Message: "database commit sequence exhausted"}

// maxInFlightCommits bounds concurrent backend.ApplyMutations calls to match
// neosepia's group-commit batch capacity so concurrent writers coalesce into
// one WAL batch without overflowing the backend queue across batch boundaries.
const maxInFlightCommits = 64

type commitTicketState uint8

const (
	commitTicketInFlight commitTicketState = iota
	commitTicketCommitted
	commitTicketIndeterminate
)

type managerCommit struct {
	id          model.TxnID
	commitTS    model.Timestamp
	epoch       clock.Epoch
	count       uint64
	checksumCRC uint32
	// catalog marks a commit whose batch rewrote catalog rows, so publishing it
	// advances the manager's catalog content version.
	catalog bool

	state      commitTicketState
	result     storage.ApplyResult
	published  bool
	publishErr error
}

type managerSubmission struct {
	Result storage.ApplyResult
	State  storage.CommitState
}

func (manager *Manager) commitsChangedLocked() <-chan struct{} {
	if manager.commitsChanged == nil {
		manager.commitsChanged = make(chan struct{})
	}
	return manager.commitsChanged
}

func (manager *Manager) broadcastCommitsLocked() {
	if manager.commitsChanged != nil {
		close(manager.commitsChanged)
	}
	manager.commitsChanged = make(chan struct{})
}

func (manager *Manager) commitUnresolved() bool {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	return len(manager.commits) > 0
}

func (manager *Manager) hasIndeterminateLocked() bool {
	for _, ticket := range manager.commits {
		if ticket.state == commitTicketIndeterminate {
			return true
		}
	}
	return false
}

func (manager *Manager) inFlightCountLocked() int {
	count := 0
	for _, ticket := range manager.commits {
		if ticket.state == commitTicketInFlight {
			count++
		}
	}
	return count
}

func (manager *Manager) hasInFlightLocked() bool {
	return manager.inFlightCountLocked() > 0
}

func (manager *Manager) hasInFlightAfterLocked(ts model.Timestamp) bool {
	for _, ticket := range manager.commits {
		if ticket.state == commitTicketInFlight && ticket.commitTS > ts {
			return true
		}
	}
	return false
}

func (manager *Manager) overtakenLocked(oldTS model.Timestamp) bool {
	if manager.frontier.ClosedTS >= oldTS {
		return true
	}
	for _, ticket := range manager.commits {
		if ticket.state == commitTicketCommitted && ticket.commitTS >= oldTS {
			return true
		}
	}
	return false
}

func (manager *Manager) hasEarlierInFlightLocked(target *managerCommit) bool {
	for _, ticket := range manager.commits {
		if ticket == target {
			break
		}
		if ticket.state == commitTicketInFlight {
			return true
		}
	}
	return false
}

func (manager *Manager) hasEarlierIndeterminateLocked(target *managerCommit) bool {
	for _, ticket := range manager.commits {
		if ticket == target {
			break
		}
		if ticket.state == commitTicketIndeterminate {
			return true
		}
	}
	return false
}

func (manager *Manager) findCommitLocked(id model.TxnID) *managerCommit {
	for _, ticket := range manager.commits {
		if ticket.id == id {
			return ticket
		}
	}
	return nil
}

func (manager *Manager) removeCommitAtLocked(idx int) {
	copy(manager.commits[idx:], manager.commits[idx+1:])
	manager.commits[len(manager.commits)-1] = nil
	manager.commits = manager.commits[:len(manager.commits)-1]
}

func (manager *Manager) removeCommitLocked(target *managerCommit) {
	for i, ticket := range manager.commits {
		if ticket == target {
			manager.removeCommitAtLocked(i)
			return
		}
	}
}

func (manager *Manager) removeCommit(target *managerCommit) {
	manager.mu.Lock()
	manager.removeCommitLocked(target)
	if !manager.drainCommitQueueLocked() {
		manager.broadcastCommitsLocked()
	}
	manager.mu.Unlock()
}

func (manager *Manager) markCommitIndeterminate(target *managerCommit, publishErr error) {
	manager.mu.Lock()
	target.state = commitTicketIndeterminate
	if publishErr != nil {
		target.publishErr = publishErr
	}
	if !manager.drainCommitQueueLocked() {
		manager.broadcastCommitsLocked()
	}
	manager.mu.Unlock()
}

func (manager *Manager) waitInFlightDrain(ctx context.Context) error {
	for {
		manager.mu.Lock()
		if !manager.hasInFlightLocked() {
			manager.mu.Unlock()
			return nil
		}
		changed := manager.commitsChangedLocked()
		manager.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (manager *Manager) waitCommitAdmission(ctx context.Context) error {
	for {
		manager.mu.Lock()
		if manager.hasIndeterminateLocked() {
			manager.mu.Unlock()
			return storage.ErrCommitIndeterminate
		}
		if manager.barrierWaiters == 0 && manager.inFlightCountLocked() < maxInFlightCommits {
			manager.mu.Unlock()
			return nil
		}
		changed := manager.commitsChangedLocked()
		manager.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// acquireBarrier drains all currently in-flight commits and acquires
// sequencer.gate without holding sequencer.gate across the drain wait, so an
// overtaken in-flight commit can still acquire sequencer.gate to retry.
// Lock order: barrierWaiters (wait for in-flight drain) -> sequencer.gate -> manager.mu.
func (manager *Manager) acquireBarrier(ctx context.Context) (func(), error) {
	manager.mu.Lock()
	manager.barrierWaiters++
	manager.mu.Unlock()

	decrement := func() {
		manager.mu.Lock()
		manager.barrierWaiters--
		if manager.barrierWaiters == 0 {
			manager.broadcastCommitsLocked()
		}
		manager.mu.Unlock()
	}

	for {
		if err := manager.waitInFlightDrain(ctx); err != nil {
			decrement()
			return nil, err
		}
		if err := manager.sequencer.lock(ctx); err != nil {
			decrement()
			return nil, err
		}
		manager.mu.Lock()
		inFlight := manager.hasInFlightLocked()
		manager.mu.Unlock()
		if !inFlight {
			return func() {
				manager.sequencer.unlock()
				decrement()
			}, nil
		}
		// A commit holding sequencer.gate when we entered enqueued itself
		// before releasing the gate; release and wait for it to finish.
		manager.sequencer.unlock()
	}
}

func (manager *Manager) reserveCommit(ctx context.Context, batch storage.MutationBatch, catalogScope bool, exclusive bool) (*managerCommit, func(), error) {
	var releaseExclusive func()
	if exclusive {
		select {
		case <-manager.retryGate:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
		manager.mu.Lock()
		manager.barrierWaiters++
		manager.mu.Unlock()
		releaseExclusive = func() {
			manager.mu.Lock()
			manager.barrierWaiters--
			if manager.barrierWaiters == 0 {
				manager.broadcastCommitsLocked()
			}
			manager.mu.Unlock()
			manager.retryGate <- struct{}{}
		}
	}

	var ticket *managerCommit
	for {
		if exclusive {
			if err := manager.waitInFlightDrain(ctx); err != nil {
				releaseExclusive()
				return nil, nil, err
			}
		} else {
			if err := manager.waitCommitAdmission(ctx); err != nil {
				return nil, nil, err
			}
		}
		if err := manager.sequencer.lock(ctx); err != nil {
			if releaseExclusive != nil {
				releaseExclusive()
			}
			return nil, nil, err
		}
		manager.mu.Lock()
		if manager.hasIndeterminateLocked() {
			manager.mu.Unlock()
			manager.sequencer.unlock()
			if releaseExclusive != nil {
				releaseExclusive()
			}
			return nil, nil, storage.ErrCommitIndeterminate
		}
		if exclusive && manager.hasInFlightLocked() {
			manager.mu.Unlock()
			manager.sequencer.unlock()
			continue
		}
		if !exclusive && (manager.barrierWaiters > 0 || manager.inFlightCountLocked() >= maxInFlightCommits) {
			manager.mu.Unlock()
			manager.sequencer.unlock()
			continue
		}
		position := manager.frontier.LogPosition
		active := uint64(len(manager.commits))
		manager.mu.Unlock()
		if math.MaxUint64-position <= active {
			manager.sequencer.unlock()
			if releaseExclusive != nil {
				releaseExclusive()
			}
			return nil, nil, errCommitSequenceExhausted
		}
		err := manager.sequencer.fenceLocked(ctx, 0, func(_ context.Context, timestamp model.Timestamp, epoch clock.Epoch) error {
			ticket = &managerCommit{
				id:       batch.TxID,
				commitTS: timestamp,
				epoch:    epoch,
				count:    batch.Count(),
				catalog:  catalogScope,
				state:    commitTicketInFlight,
			}
			manager.mu.Lock()
			manager.commits = append(manager.commits, ticket)
			if timestamp > manager.maxAdmittedTS {
				manager.maxAdmittedTS = timestamp
			}
			manager.mu.Unlock()
			return nil
		})
		manager.sequencer.unlock()
		if err != nil {
			if releaseExclusive != nil {
				releaseExclusive()
			}
			return nil, nil, err
		}
		return ticket, releaseExclusive, nil
	}
}

// submit is the transaction owner's only durable write path. The caller retains
// its immutable normalized buffers until return; asynchronous backends must own
// any references still required after an indeterminate return. catalogScope
// reports whether the submitting transaction staged any change to the catalog
// collections; only such a commit can change a snapshot-derived catalog result.
//
// sequencer.gate is held only briefly to reserve a strictly increasing
// (CommitTS, Epoch) and enqueue an ordered commit ticket; checksum computation
// and Backend.ApplyMutations run outside sequencer.gate so concurrent commits
// coalesce into neosepia group-commit batches. Frontier publication and lock
// release wait until the ticket is published in contiguous LogPosition order.
func (manager *Manager) submit(ctx context.Context, batch storage.MutationBatch, catalogScope bool) (managerSubmission, error) {
	outcome := managerSubmission{State: storage.CommitNotCommitted}
	operation, finish, err := manager.operation(ctx)
	if err != nil {
		return outcome, err
	}
	defer finish()
	if manager.historicalOnly {
		return outcome, ErrReadOnlyTransaction
	}
	if batch.Count() == 0 {
		return outcome, storage.ErrBatchEmpty
	}
	reservedInput := batch.CommitTS != 0 || batch.Epoch != (clock.Epoch{}) || batch.ChecksumCRC != 0
	if batch.TxID == (model.TxnID{}) || reservedInput {
		return outcome, storage.ErrInvalidMutation
	}
	for attempt := 0; ; attempt++ {
		exclusive := attempt >= 2
		attemptOutcome, retry, err := manager.submitAttempt(operation, batch, catalogScope, exclusive)
		if retry && !exclusive {
			continue
		}
		if err != nil && attemptOutcome.State == storage.CommitUnknown {
			err = errors.Join(storage.ErrCommitIndeterminate, err)
		}
		return attemptOutcome, err
	}
}

func (manager *Manager) submitAttempt(operation context.Context, batch storage.MutationBatch, catalogScope bool, exclusive bool) (managerSubmission, bool, error) {
	outcome := managerSubmission{State: storage.CommitNotCommitted}
	ticket, releaseExclusive, err := manager.reserveCommit(operation, batch, catalogScope, exclusive)
	if err != nil {
		return outcome, false, err
	}
	if releaseExclusive != nil {
		defer releaseExclusive()
	}

	batch.CommitTS, batch.Epoch = ticket.commitTS, ticket.epoch
	checksum, err := batch.ComputeChecksum(operation)
	if err != nil {
		manager.removeCommit(ticket)
		return outcome, false, err
	}
	batch.ChecksumCRC = checksum
	if err := manager.sequencer.checkEpoch(operation, ticket.epoch); err != nil {
		manager.removeCommit(ticket)
		return outcome, false, err
	}
	manager.mu.Lock()
	ticket.checksumCRC = checksum
	manager.mu.Unlock()

	result, err := manager.backend.ApplyMutations(operation, batch)
	if err == nil {
		sub, pubErr := manager.publishAndWait(operation, ticket, result)
		return sub, false, pubErr
	}
	if errors.Is(err, storage.ErrTxnIDReused) {
		manager.removeCommit(ticket)
		return outcome, false, err
	}
	resolution, resolveErr := manager.backend.ResolveCommit(operation, ticket.id)
	if resolveErr != nil || resolution.State == storage.CommitUnknown {
		manager.markCommitIndeterminate(ticket, nil)
		return managerSubmission{State: storage.CommitUnknown}, false, errors.Join(storage.ErrCommitIndeterminate, err, resolveErr)
	}
	switch resolution.State {
	case storage.CommitNotCommitted:
		if !exclusive && errors.Is(err, storage.ErrInvalidMutation) {
			retry, retryErr := manager.finishNotCommittedAndCheckOvertake(operation, ticket)
			if retry {
				return outcome, true, nil
			}
			if retryErr != nil {
				return outcome, false, retryErr
			}
		} else {
			manager.removeCommit(ticket)
		}
		return outcome, false, err
	case storage.CommitCommitted:
		sub, pubErr := manager.publishAndWait(operation, ticket, resolution.Result)
		return sub, false, pubErr
	default:
		manager.markCommitIndeterminate(ticket, storage.ErrCorruptStorage)
		return managerSubmission{State: storage.CommitUnknown}, false, errors.Join(storage.ErrCommitIndeterminate, storage.ErrCorruptStorage)
	}
}

// finishNotCommittedAndCheckOvertake retires a pre-durable ErrInvalidMutation
// ticket and determines whether a concurrently admitted higher-timestamp commit
// reached the backend first (advancing the backend's closed timestamp past
// ticket.commitTS). Only proven timestamp overtakes trigger a fresh-timestamp
// retry; genuinely invalid batches return ErrInvalidMutation without looping.
func (manager *Manager) finishNotCommittedAndCheckOvertake(ctx context.Context, ticket *managerCommit) (bool, error) {
	oldTS := ticket.commitTS
	manager.mu.Lock()
	manager.removeCommitLocked(ticket)
	if !manager.drainCommitQueueLocked() {
		manager.broadcastCommitsLocked()
	}
	possibleOvertake := manager.overtakenLocked(oldTS) || manager.maxAdmittedTS > oldTS
	manager.mu.Unlock()

	if !possibleOvertake {
		return false, nil
	}
	for {
		manager.mu.Lock()
		if manager.overtakenLocked(oldTS) {
			if manager.hasIndeterminateLocked() {
				manager.mu.Unlock()
				return false, storage.ErrCommitIndeterminate
			}
			manager.mu.Unlock()
			return true, nil
		}
		if !manager.hasInFlightAfterLocked(oldTS) {
			if manager.hasIndeterminateLocked() {
				manager.mu.Unlock()
				return false, storage.ErrCommitIndeterminate
			}
			manager.mu.Unlock()
			return false, nil
		}
		changed := manager.commitsChangedLocked()
		manager.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (manager *Manager) publishAndWait(ctx context.Context, ticket *managerCommit, result storage.ApplyResult) (managerSubmission, error) {
	manager.mu.Lock()
	if result.AppliedCount != ticket.count ||
		result.CommitTS != ticket.commitTS ||
		result.ChecksumCRC != ticket.checksumCRC ||
		result.LogPosition <= manager.frontier.LogPosition {
		ticket.state = commitTicketIndeterminate
		ticket.publishErr = storage.ErrCorruptStorage
		if !manager.drainCommitQueueLocked() {
			manager.broadcastCommitsLocked()
		}
		manager.mu.Unlock()
		return managerSubmission{State: storage.CommitUnknown}, errors.Join(storage.ErrCommitIndeterminate, storage.ErrCorruptStorage)
	}
	ticket.state = commitTicketCommitted
	ticket.result = result
	if !manager.drainCommitQueueLocked() {
		manager.broadcastCommitsLocked()
	}

	for {
		if ticket.published {
			manager.mu.Unlock()
			return managerSubmission{Result: result, State: storage.CommitCommitted}, nil
		}
		if ticket.publishErr != nil {
			err := ticket.publishErr
			manager.mu.Unlock()
			return managerSubmission{State: storage.CommitUnknown}, errors.Join(storage.ErrCommitIndeterminate, err)
		}
		if !manager.hasEarlierInFlightLocked(ticket) {
			if manager.hasEarlierIndeterminateLocked(ticket) {
				manager.mu.Unlock()
				return managerSubmission{State: storage.CommitUnknown}, storage.ErrCommitIndeterminate
			}
			ticket.state = commitTicketIndeterminate
			ticket.publishErr = storage.ErrCorruptStorage
			manager.broadcastCommitsLocked()
			manager.mu.Unlock()
			return managerSubmission{State: storage.CommitUnknown}, errors.Join(storage.ErrCommitIndeterminate, storage.ErrCorruptStorage)
		}
		changed := manager.commitsChangedLocked()
		manager.mu.Unlock()
		select {
		case <-changed:
			manager.mu.Lock()
		case <-ctx.Done():
			manager.mu.Lock()
			if ticket.published {
				manager.mu.Unlock()
				return managerSubmission{Result: result, State: storage.CommitCommitted}, nil
			}
			err := ticket.publishErr
			manager.mu.Unlock()
			if err != nil {
				return managerSubmission{State: storage.CommitUnknown}, errors.Join(storage.ErrCommitIndeterminate, err)
			}
			return managerSubmission{State: storage.CommitUnknown}, errors.Join(storage.ErrCommitIndeterminate, ctx.Err())
		}
	}
}

// ResolveCommit performs no clock read. Already-durable decisions remain
// resolvable during clock loss; later reservations remain fenced until publication.
func (manager *Manager) ResolveCommit(ctx context.Context, id model.TxnID) (storage.CommitResolution, error) {
	operation, finish, err := manager.operation(ctx)
	if err != nil {
		return storage.CommitResolution{}, err
	}
	defer finish()
	if id == (model.TxnID{}) {
		return storage.CommitResolution{}, storage.ErrInvalidMutation
	}
	if manager.sequencer != nil {
		releaseBarrier, err := manager.acquireBarrier(operation)
		if err != nil {
			return storage.CommitResolution{}, err
		}
		defer releaseBarrier()
	}
	manager.mu.Lock()
	target := manager.findCommitLocked(id)
	manager.mu.Unlock()
	if target == nil {
		return manager.backend.ResolveCommit(operation, id)
	}
	return manager.resolveQueuedCommit(operation, target)
}

// resolveQueuedCommit reconciles queued unresolved commits in commitTS order
// up through target so manager.frontier and catalogVersion advance strictly
// in LogPosition order. Caller holds the manager barrier (sequencer gate and
// zero in-flight commits).
func (manager *Manager) resolveQueuedCommit(ctx context.Context, target *managerCommit) (storage.CommitResolution, error) {
	manager.mu.Lock()
	var prefix []*managerCommit
	for _, ticket := range manager.commits {
		prefix = append(prefix, ticket)
		if ticket == target {
			break
		}
	}
	manager.mu.Unlock()

	var earlierErr error
	for _, ticket := range prefix {
		manager.mu.Lock()
		if ticket.published {
			res := storage.CommitResolution{State: storage.CommitCommitted, Result: ticket.result}
			manager.mu.Unlock()
			if ticket == target {
				return res, nil
			}
			continue
		}
		if ticket.publishErr != nil {
			err := ticket.publishErr
			manager.mu.Unlock()
			if ticket == target {
				return storage.CommitResolution{State: storage.CommitUnknown}, err
			}
			if earlierErr == nil {
				earlierErr = err
			}
			continue
		}
		alreadyCommitted := ticket.state == commitTicketCommitted
		committedResult := ticket.result
		manager.mu.Unlock()

		var resolution storage.CommitResolution
		if alreadyCommitted {
			resolution = storage.CommitResolution{State: storage.CommitCommitted, Result: committedResult}
		} else {
			var err error
			resolution, err = manager.backend.ResolveCommit(ctx, ticket.id)
			if err != nil {
				if ticket == target {
					return resolution, err
				}
				if earlierErr == nil {
					earlierErr = err
				}
				continue
			}
		}

		switch resolution.State {
		case storage.CommitNotCommitted:
			manager.mu.Lock()
			manager.removeCommitLocked(ticket)
			if !manager.drainCommitQueueLocked() {
				manager.broadcastCommitsLocked()
			}
			manager.mu.Unlock()
			if ticket == target {
				return resolution, nil
			}
		case storage.CommitCommitted:
			manager.mu.Lock()
			if resolution.Result.AppliedCount != ticket.count ||
				resolution.Result.CommitTS != ticket.commitTS ||
				resolution.Result.ChecksumCRC != ticket.checksumCRC ||
				resolution.Result.LogPosition <= manager.frontier.LogPosition {
				ticket.state = commitTicketIndeterminate
				ticket.publishErr = storage.ErrCorruptStorage
				manager.broadcastCommitsLocked()
				manager.mu.Unlock()
				if ticket == target {
					return storage.CommitResolution{State: storage.CommitUnknown}, storage.ErrCorruptStorage
				}
				if earlierErr == nil {
					earlierErr = storage.ErrCorruptStorage
				}
				continue
			}
			ticket.state = commitTicketCommitted
			ticket.result = resolution.Result
			if !manager.drainCommitQueueLocked() {
				manager.broadcastCommitsLocked()
			}
			published := ticket.published
			pubErr := ticket.publishErr
			manager.mu.Unlock()
			if ticket == target {
				if published {
					return resolution, nil
				}
				if pubErr != nil {
					return storage.CommitResolution{State: storage.CommitUnknown}, pubErr
				}
				if earlierErr != nil {
					return storage.CommitResolution{State: storage.CommitUnknown}, earlierErr
				}
				return storage.CommitResolution{State: storage.CommitUnknown}, storage.ErrCommitIndeterminate
			}
		case storage.CommitUnknown:
			if ticket == target {
				return resolution, nil
			}
		default:
			manager.mu.Lock()
			ticket.state = commitTicketIndeterminate
			ticket.publishErr = storage.ErrCorruptStorage
			manager.broadcastCommitsLocked()
			manager.mu.Unlock()
			if ticket == target {
				return storage.CommitResolution{State: storage.CommitUnknown}, storage.ErrCorruptStorage
			}
			if earlierErr == nil {
				earlierErr = storage.ErrCorruptStorage
			}
		}
	}
	return storage.CommitResolution{State: storage.CommitUnknown}, earlierErr
}

// drainCommitQueueLocked advances the durable frontier for every contiguous
// resolved commit starting at manager.frontier.LogPosition + 1. Caller holds
// manager.mu.
//
// catalogVersion is the content identity every live snapshot-derived catalog
// result is keyed by, so it MUST advance for every commit that changed catalog
// rows and MUST NOT advance for one that did not. The rule is decided from the
// transaction's own staged mutations (see Overlay.CatalogVersion), never from
// the commit's declared layouts: a statement declares read dependencies over
// the catalog collections for ordinary queries, so layouts cannot distinguish a
// read from a write.
//
// Every path that rewrites catalog rows funnels through
// Transaction.ApplyMutations -> applyOne -> Overlay.StageOwned, so the staged
// counter is complete: foreground DDL (CREATE/ALTER/DROP TYPE, table and index
// declarations), REFRESH/populate descriptor updates, statistics and
// index-job descriptor publications, native-catalog bootstrap, sequence and
// identity records, and retention policy rows all stage through it. The
// background maintenance loop publishes base manifests and retires WAL without
// touching catalog rows, so it correctly does not bump. Recovery and replay run
// before any Manager serves a statement, and only one live Manager may own a
// directory (the storage lock), so no second writer can change catalog rows
// behind this counter. An aborted transaction never reaches this call.
//
// When the classification is ever in doubt the counter over-invalidates rather
// than under-invalidates: a savepoint restore that discards catalog changes
// still leaves the overlay reporting that it staged one, so the version
// advances and the next statement rebuilds.
func (manager *Manager) drainCommitQueueLocked() bool {
	progressed := false
	for {
		nextPos := manager.frontier.LogPosition + 1
		foundIdx := -1
		for i, ticket := range manager.commits {
			if ticket.state == commitTicketIndeterminate {
				// Never advance frontier.ClosedTS or LogPosition past an
				// unresolved indeterminate commit.
				break
			}
			if ticket.state != commitTicketCommitted {
				continue
			}
			if ticket.result.LogPosition <= manager.frontier.LogPosition {
				ticket.state = commitTicketIndeterminate
				ticket.publishErr = storage.ErrCorruptStorage
				progressed = true
				break
			}
			if ticket.result.LogPosition == nextPos {
				foundIdx = i
				break
			}
		}
		if foundIdx < 0 {
			break
		}
		ticket := manager.commits[foundIdx]
		if ticket.result.AppliedCount != ticket.count ||
			ticket.result.CommitTS != ticket.commitTS ||
			ticket.result.ChecksumCRC != ticket.checksumCRC ||
			ticket.result.CommitTS <= manager.frontier.CommitTS ||
			ticket.result.CommitTS <= manager.frontier.ClosedTS {
			ticket.state = commitTicketIndeterminate
			ticket.publishErr = storage.ErrCorruptStorage
			progressed = true
			continue
		}
		manager.frontier.LogPosition = ticket.result.LogPosition
		manager.frontier.CommitTS = ticket.result.CommitTS
		manager.frontier.ClosedTS = max(manager.frontier.ClosedTS, ticket.result.CommitTS)
		manager.frontier.Epoch = ticket.epoch
		if ticket.catalog {
			manager.catalogVersion++
		}
		ticket.published = true
		manager.removeCommitAtLocked(foundIdx)
		progressed = true
	}
	for _, ticket := range manager.commits {
		if ticket.state == commitTicketCommitted && !manager.hasEarlierInFlightLocked(ticket) && !manager.hasEarlierIndeterminateLocked(ticket) {
			ticket.state = commitTicketIndeterminate
			ticket.publishErr = storage.ErrCorruptStorage
			progressed = true
		}
	}
	if progressed {
		manager.broadcastCommitsLocked()
	}
	return progressed
}
