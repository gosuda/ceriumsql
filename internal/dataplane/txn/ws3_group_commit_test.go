package txn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/gosuda/supersql-alpha/clock"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
)

func groupCommitBatch(fixture commitFixture, id byte, keyNum, val int64) storage.MutationBatch {
	mutation := storage.NewUpsertMutation(
		fixture.request.Target,
		contractKey(keyNum),
		fixture.request.ColumnIDs,
		[]model.Value{model.Int64Val(val)},
	)
	mutation.Ordinal = 1
	return storage.MutationBatch{
		TxID:            model.TxnID{id},
		EncodingVersion: storage.MutationEncodingVersion,
		Layouts:         []storage.ObjectLayout{{Target: fixture.request.Target, Columns: fixture.request.Layout}},
		Mutations:       []storage.Mutation{mutation},
	}
}

func groupCommitKeyReq(fixture commitFixture, keyNum int64) storage.ReadRequest {
	req := fixture.request
	req.Key = contractKey(keyNum)
	return req
}

type groupOverlapBackend struct {
	storage.Backend
	want        int32
	active      atomic.Int32
	maxActive   atomic.Int32
	allEntered  chan struct{}
	enteredOnce sync.Once
	release     chan struct{}
}

func (b *groupOverlapBackend) ApplyMutations(ctx context.Context, batch storage.MutationBatch) (storage.ApplyResult, error) {
	cur := b.active.Add(1)
	defer b.active.Add(-1)
	for {
		prev := b.maxActive.Load()
		if cur <= prev || b.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	if cur >= b.want {
		b.enteredOnce.Do(func() { close(b.allEntered) })
	}
	select {
	case <-b.release:
	case <-ctx.Done():
		return storage.ApplyResult{}, ctx.Err()
	}
	return b.Backend.ApplyMutations(ctx, batch)
}

// TestWS3GroupCommitConcurrentApplyMutationsOverlap proves that Manager.submit
// releases sequencer.gate before Backend.ApplyMutations so multiple concurrent
// commits overlap inside Backend.ApplyMutations and coalesce in neosepia.
func TestWS3GroupCommitConcurrentApplyMutationsOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const writers = 4
		overlap := &groupOverlapBackend{
			want:       writers,
			allEntered: make(chan struct{}),
			release:    make(chan struct{}),
		}
		fixture := newCommitFixture(t, func(backend storage.Backend) storage.Backend {
			overlap.Backend = backend
			return overlap
		})
		options := contractBalanceOptions(t, fixture)

		txns := make([]*Transaction, writers)
		for i := range writers {
			tx := contractBegin(t, fixture.manager, options)
			contractApply(t, tx, storage.NewUpsertMutation(
				fixture.request.Target,
				contractKey(int64(10+i)),
				fixture.request.ColumnIDs,
				[]model.Value{model.Int64Val(int64(1000 + i))},
			))
			txns[i] = tx
		}

		type commitOutcome struct {
			result storage.ApplyResult
			err    error
		}
		results := make([]commitOutcome, writers)
		var wg sync.WaitGroup
		var releaseOnce sync.Once
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(overlap.release) })
			wg.Wait()
		})

		for i := range writers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				res, err := txns[idx].Commit(t.Context())
				results[idx] = commitOutcome{result: res, err: err}
			}(i)
		}

		<-overlap.allEntered
		if got := overlap.maxActive.Load(); got != writers {
			t.Fatalf("concurrent ApplyMutations overlap = %d, want %d", got, writers)
		}
		releaseOnce.Do(func() { close(overlap.release) })
		wg.Wait()

		var applied []storage.ApplyResult
		for i, out := range results {
			if out.err != nil {
				t.Fatalf("writer %d commit error: %v", i, out.err)
			}
			applied = append(applied, out.result)
		}
		slices.SortFunc(applied, func(a, b storage.ApplyResult) int {
			if a.LogPosition < b.LogPosition {
				return -1
			}
			if a.LogPosition > b.LogPosition {
				return 1
			}
			return 0
		})
		for i, res := range applied {
			wantPos := uint64(2 + i)
			if res.LogPosition != wantPos {
				t.Fatalf("sorted commit %d LogPosition = %d, want %d", i, res.LogPosition, wantPos)
			}
			if i > 0 && res.CommitTS <= applied[i-1].CommitTS {
				t.Fatalf("CommitTS not strictly increasing with LogPosition: %+v vs %+v", applied[i-1], res)
			}
		}

		view, err := fixture.manager.CurrentReadView(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := view.Close(); err != nil {
				t.Error(err)
			}
		}()
		for i := range writers {
			contractValues(t, view, groupCommitKeyReq(fixture, int64(10+i)), int64(1000+i))
		}
	})
}

type outOfOrderReturnBackend struct {
	storage.Backend
	firstID      model.TxnID
	firstEntered chan struct{}
	firstApplied chan struct{}
	releaseFirst chan struct{}
	secondDone   chan struct{}
	enteredOnce  sync.Once
	appliedOnce  sync.Once
	secondOnce   sync.Once
}

func (b *outOfOrderReturnBackend) ApplyMutations(ctx context.Context, batch storage.MutationBatch) (storage.ApplyResult, error) {
	if batch.TxID == b.firstID {
		b.enteredOnce.Do(func() { close(b.firstEntered) })
		res, err := b.Backend.ApplyMutations(ctx, batch)
		b.appliedOnce.Do(func() { close(b.firstApplied) })
		if err != nil {
			return res, err
		}
		select {
		case <-b.releaseFirst:
			return res, nil
		case <-ctx.Done():
			return res, ctx.Err()
		}
	}
	select {
	case <-b.firstApplied:
	case <-ctx.Done():
		return storage.ApplyResult{}, ctx.Err()
	}
	res, err := b.Backend.ApplyMutations(ctx, batch)
	b.secondOnce.Do(func() { close(b.secondDone) })
	return res, err
}

// TestWS3GroupCommitOutOfOrderCompletionMonotonicClosedTSAndCatalogVersion
// proves that when ticket #2 returns from ApplyMutations before ticket #1,
// Manager.frontier.ClosedTS and CatalogVersion do NOT advance past ticket #1
// until ticket #1 publishes, and ticket #2 waits until both publish in order.
func TestWS3GroupCommitOutOfOrderCompletionMonotonicClosedTSAndCatalogVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		firstID := model.TxnID{2}
		ooo := &outOfOrderReturnBackend{
			firstID:      firstID,
			firstEntered: make(chan struct{}),
			firstApplied: make(chan struct{}),
			releaseFirst: make(chan struct{}),
			secondDone:   make(chan struct{}),
		}
		fixture := newCommitFixture(t, func(backend storage.Backend) storage.Backend {
			ooo.Backend = backend
			return ooo
		})

		fixture.manager.mu.Lock()
		initialFrontier := fixture.manager.frontier
		initialCatalogVer := fixture.manager.catalogVersion
		fixture.manager.mu.Unlock()

		type submitOut struct {
			sub managerSubmission
			err error
		}
		ch1 := make(chan submitOut, 1)
		ch2 := make(chan submitOut, 1)
		var wg sync.WaitGroup
		var releaseOnce sync.Once
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(ooo.releaseFirst) })
			wg.Wait()
		})

		wg.Add(1)
		go func() {
			defer wg.Done()
			sub, err := fixture.manager.submit(t.Context(), groupCommitBatch(fixture, 2, 10, 200), false)
			ch1 <- submitOut{sub: sub, err: err}
		}()
		<-ooo.firstEntered

		// Ticket #2 touches catalog scope (catalogScope=true) and completes ApplyMutations
		// before ticket #1 returns to Manager.
		wg.Add(1)
		go func() {
			defer wg.Done()
			sub, err := fixture.manager.submit(t.Context(), groupCommitBatch(fixture, 3, 20, 300), true)
			ch2 <- submitOut{sub: sub, err: err}
		}()

		<-ooo.secondDone
		synctest.Wait()

		select {
		case early := <-ch2:
			t.Fatalf("ticket #2 returned before ticket #1 published: %+v", early)
		default:
		}

		fixture.manager.mu.Lock()
		midFrontier := fixture.manager.frontier
		midCatalogVer := fixture.manager.catalogVersion
		fixture.manager.mu.Unlock()
		if midFrontier.LogPosition != initialFrontier.LogPosition || midFrontier.ClosedTS != initialFrontier.ClosedTS {
			t.Fatalf("frontier advanced out of order: got %+v, want %+v", midFrontier, initialFrontier)
		}
		if midCatalogVer != initialCatalogVer {
			t.Fatalf("catalogVersion advanced out of order: got %d, want %d", midCatalogVer, initialCatalogVer)
		}

		closedView, err := fixture.manager.ClosedReadView(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if id := closedView.(*managerReadView).CatalogIdentity(); id != (CatalogReadIdentity{Live: true, Version: initialCatalogVer}) {
			_ = closedView.Close()
			t.Fatalf("ClosedReadView identity during out-of-order drain = %+v, want Live Version %d", id, initialCatalogVer)
		}
		if _, err := closedView.Get(t.Context(), groupCommitKeyReq(fixture, 20)); !errors.Is(err, storage.ErrRowNotFound) {
			_ = closedView.Close()
			t.Fatalf("ClosedReadView exposed unpublished ticket #2 write: err=%v", err)
		}
		if err := closedView.Close(); err != nil {
			t.Fatal(err)
		}

		releaseOnce.Do(func() { close(ooo.releaseFirst) })
		out1 := <-ch1
		out2 := <-ch2
		wg.Wait()

		if out1.err != nil || out1.sub.State != storage.CommitCommitted || out1.sub.Result.LogPosition != 2 {
			t.Fatalf("ticket #1 outcome = %+v", out1)
		}
		if out2.err != nil || out2.sub.State != storage.CommitCommitted || out2.sub.Result.LogPosition != 3 {
			t.Fatalf("ticket #2 outcome = %+v", out2)
		}
		if out2.sub.Result.CommitTS <= out1.sub.Result.CommitTS {
			t.Fatalf("non-monotonic CommitTS: ts1=%d ts2=%d", out1.sub.Result.CommitTS, out2.sub.Result.CommitTS)
		}

		fixture.manager.mu.Lock()
		finalFrontier := fixture.manager.frontier
		finalCatalogVer := fixture.manager.catalogVersion
		fixture.manager.mu.Unlock()
		if finalFrontier.LogPosition != 3 || finalFrontier.ClosedTS != out2.sub.Result.CommitTS {
			t.Fatalf("final frontier = %+v, want pos=3 closedTS=%d", finalFrontier, out2.sub.Result.CommitTS)
		}
		if finalCatalogVer != initialCatalogVer+1 {
			t.Fatalf("final catalogVersion = %d, want %d", finalCatalogVer, initialCatalogVer+1)
		}

		afterClosed, err := fixture.manager.ClosedReadView(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := afterClosed.Close(); err != nil {
				t.Error(err)
			}
		}()
		if afterClosed.Timestamp() != out2.sub.Result.CommitTS {
			t.Fatalf("ClosedReadView timestamp = %d, want %d", afterClosed.Timestamp(), out2.sub.Result.CommitTS)
		}
		if id := afterClosed.(*managerReadView).CatalogIdentity(); id != (CatalogReadIdentity{Live: true, Version: initialCatalogVer + 1}) {
			t.Fatalf("ClosedReadView identity after publish = %+v, want Live Version %d", id, initialCatalogVer+1)
		}
		contractValues(t, afterClosed, groupCommitKeyReq(fixture, 10), 200)
		contractValues(t, afterClosed, groupCommitKeyReq(fixture, 20), 300)
	})
}

// TestWS3GroupCommitLinearizableLockReleaseAndReaders proves that a committing
// transaction retains its Strict-2PL locks until its commit is published in
// Manager.frontier, so a waiting reader acquiring the released lock always
// observes the committed write immediately.
func TestWS3GroupCommitLinearizableLockReleaseAndReaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ooo := &outOfOrderReturnBackend{
			firstEntered: make(chan struct{}),
			firstApplied: make(chan struct{}),
			releaseFirst: make(chan struct{}),
			secondDone:   make(chan struct{}),
		}
		fixture := newCommitFixture(t, func(backend storage.Backend) storage.Backend {
			ooo.Backend = backend
			return ooo
		})
		options := contractBalanceOptions(t, fixture)

		tx1 := contractBegin(t, fixture.manager, options)
		tx2 := contractBegin(t, fixture.manager, options)
		ooo.firstID = tx1.ID()

		req1 := groupCommitKeyReq(fixture, 11)
		req2 := groupCommitKeyReq(fixture, 22)
		contractApply(t, tx1, storage.NewUpsertMutation(req1.Target, req1.Key, req1.ColumnIDs, []model.Value{model.Int64Val(111)}))
		contractApply(t, tx2, storage.NewUpsertMutation(req2.Target, req2.Key, req2.ColumnIDs, []model.Value{model.Int64Val(222)}))

		err1 := make(chan error, 1)
		err2 := make(chan error, 1)
		var wg sync.WaitGroup
		var releaseOnce sync.Once
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(ooo.releaseFirst) })
			wg.Wait()
		})

		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := tx1.Commit(t.Context())
			err1 <- err
		}()
		<-ooo.firstEntered

		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := tx2.Commit(t.Context())
			err2 <- err
		}()
		<-ooo.secondDone

		// Reader requests a Strict-2PL share lock on tx2's key while tx2 has finished
		// ApplyMutations but is still awaiting publication behind tx1.
		readerTx := contractBegin(t, fixture.manager, options)
		type readOut struct {
			row model.Row
			err error
		}
		readDone := make(chan readOut, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			row, err := readerTx.Get(t.Context(), req2)
			readDone <- readOut{row: row, err: err}
		}()

		synctest.Wait()
		select {
		case early := <-readDone:
			t.Fatalf("Strict-2PL lock released before frontier publication: %+v", early)
		default:
		}

		releaseOnce.Do(func() { close(ooo.releaseFirst) })
		if err := <-err1; err != nil {
			t.Fatalf("tx1 commit: %v", err)
		}
		if err := <-err2; err != nil {
			t.Fatalf("tx2 commit: %v", err)
		}
		got := <-readDone
		wg.Wait()
		if got.err != nil || len(got.row.Values) != 1 || got.row.Values[0].IsNull || got.row.Values[0].IntVal != 222 {
			t.Fatalf("linearizable read after lock handoff = %+v, want 222", got)
		}

		ro := contractBegin(t, fixture.manager, TransactionOptions{Mode: ReadOnly})
		contractValues(t, ro, req1, 111)
		contractValues(t, ro, req2, 222)

		cur, err := fixture.manager.CurrentReadView(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cur.Close(); err != nil {
				t.Error(err)
			}
		}()
		contractValues(t, cur, req1, 111)
		contractValues(t, cur, req2, 222)
	})
}

type indeterminateGroupBackend struct {
	storage.Backend
	firstID      model.TxnID
	indetID      model.TxnID
	cancelIndet  context.CancelFunc
	firstEntered chan struct{}
	otherEntered chan struct{}
	bothEntered  chan struct{}
	firstApplied chan struct{}
	firstOnce    sync.Once
	otherOnce    sync.Once
	appliedOnce  sync.Once
}

func (b *indeterminateGroupBackend) ApplyMutations(ctx context.Context, batch storage.MutationBatch) (storage.ApplyResult, error) {
	if batch.TxID == b.firstID {
		b.firstOnce.Do(func() { close(b.firstEntered) })
		select {
		case <-b.bothEntered:
		case <-ctx.Done():
			return storage.ApplyResult{}, ctx.Err()
		}
		res, err := b.Backend.ApplyMutations(ctx, batch)
		b.appliedOnce.Do(func() { close(b.firstApplied) })
		if err == nil && batch.TxID == b.indetID {
			b.cancelIndet()
			return res, context.Canceled
		}
		return res, err
	}
	b.otherOnce.Do(func() { close(b.otherEntered) })
	select {
	case <-b.firstApplied:
	case <-ctx.Done():
		return storage.ApplyResult{}, ctx.Err()
	}
	res, err := b.Backend.ApplyMutations(ctx, batch)
	if err == nil && batch.TxID == b.indetID {
		b.cancelIndet()
		return res, context.Canceled
	}
	return res, err
}

// TestWS3GroupCommitIndeterminateHaltsFrontierAndRecovers verifies both
// head-indeterminate and follower-indeterminate concurrent commits halt
// frontier advancement cleanly, fence new commits/barriers, and recover via
// ResolveCommit (including out-of-order resolution of the follower first).
func TestWS3GroupCommitIndeterminateHaltsFrontierAndRecovers(t *testing.T) {
	t.Run("head_indeterminate_blocks_follower_and_recovers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			injected := &indeterminateGroupBackend{
				firstEntered: make(chan struct{}),
				otherEntered: make(chan struct{}),
				bothEntered:  make(chan struct{}),
				firstApplied: make(chan struct{}),
			}
			fixture := newCommitFixture(t, func(backend storage.Backend) storage.Backend {
				injected.Backend = backend
				return injected
			})
			options := contractBalanceOptions(t, fixture)

			tx1, err := fixture.manager.Begin(t.Context(), options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx1.Close(t.Context()) })
			tx2, err := fixture.manager.Begin(t.Context(), options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx2.Close(t.Context()) })

			req1 := groupCommitKeyReq(fixture, 31)
			req2 := groupCommitKeyReq(fixture, 32)
			contractApply(t, tx1, storage.NewUpsertMutation(req1.Target, req1.Key, req1.ColumnIDs, []model.Value{model.Int64Val(310)}))
			contractApply(t, tx2, storage.NewUpsertMutation(req2.Target, req2.Key, req2.ColumnIDs, []model.Value{model.Int64Val(320)}))

			ctx1, cancel1 := context.WithCancel(t.Context())
			defer cancel1()
			injected.firstID = tx1.ID()
			injected.indetID = tx1.ID()
			injected.cancelIndet = cancel1

			err1 := make(chan error, 1)
			err2 := make(chan error, 1)
			var wg sync.WaitGroup
			var releaseOnce sync.Once
			t.Cleanup(func() {
				cancel1()
				releaseOnce.Do(func() { close(injected.bothEntered) })
				injected.appliedOnce.Do(func() { close(injected.firstApplied) })
				wg.Wait()
			})

			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := tx1.Commit(ctx1)
				err1 <- err
			}()
			<-injected.firstEntered

			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := tx2.Commit(t.Context())
				err2 <- err
			}()
			<-injected.otherEntered
			releaseOnce.Do(func() { close(injected.bothEntered) })

			e1 := <-err1
			e2 := <-err2
			wg.Wait()

			if !errors.Is(e1, storage.ErrCommitIndeterminate) || tx1.State() != Indeterminate {
				t.Fatalf("head indeterminate commit: err=%v state=%v", e1, tx1.State())
			}
			if !errors.Is(e2, storage.ErrCommitIndeterminate) || tx2.State() != Indeterminate {
				t.Fatalf("follower blocked behind indeterminate head: err=%v state=%v", e2, tx2.State())
			}

			fixture.manager.mu.Lock()
			haltedPos := fixture.manager.frontier.LogPosition
			fixture.manager.mu.Unlock()
			if haltedPos != 1 {
				t.Fatalf("frontier advanced past indeterminate head: LogPosition=%d, want 1", haltedPos)
			}

			if sub, err := fixture.manager.submit(t.Context(), groupCommitBatch(fixture, 9, 39, 390), false); !errors.Is(err, storage.ErrCommitIndeterminate) || sub.State != storage.CommitNotCommitted {
				t.Fatalf("new submit bypassed indeterminate barrier: sub=%+v err=%v", sub, err)
			}
			if snap, err := fixture.manager.StrongSnapshot(t.Context()); !errors.Is(err, storage.ErrCommitIndeterminate) {
				if snap != nil {
					_ = snap.Close()
				}
				t.Fatalf("StrongSnapshot bypassed indeterminate barrier: err=%v", err)
			}
			if _, err := fixture.manager.CheckpointSpec(t.Context()); !errors.Is(err, storage.ErrCommitIndeterminate) {
				t.Fatalf("CheckpointSpec bypassed indeterminate barrier: err=%v", err)
			}

			// Resolve follower (tx2) FIRST: manager must reconcile tx1 (pos=2) before publishing tx2 (pos=3).
			res2, err := tx2.Resolve(t.Context())
			if err != nil || res2.State != storage.CommitCommitted || res2.Result.LogPosition != 3 || tx2.State() != Committed {
				t.Fatalf("tx2 resolve = %+v, err=%v, state=%v", res2, err, tx2.State())
			}
			res1, err := tx1.Resolve(t.Context())
			if err != nil || res1.State != storage.CommitCommitted || res1.Result.LogPosition != 2 || tx1.State() != Committed {
				t.Fatalf("tx1 resolve = %+v, err=%v, state=%v", res1, err, tx1.State())
			}
			if res2.Result.CommitTS <= res1.Result.CommitTS {
				t.Fatalf("resolved CommitTS order invalid: ts1=%d ts2=%d", res1.Result.CommitTS, res2.Result.CommitTS)
			}

			view, err := fixture.manager.CurrentReadView(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := view.Close(); err != nil {
					t.Error(err)
				}
			}()
			contractValues(t, view, req1, 310)
			contractValues(t, view, req2, 320)
		})
	})

	t.Run("follower_indeterminate_does_not_block_head", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			injected := &indeterminateGroupBackend{
				firstEntered: make(chan struct{}),
				otherEntered: make(chan struct{}),
				bothEntered:  make(chan struct{}),
				firstApplied: make(chan struct{}),
			}
			fixture := newCommitFixture(t, func(backend storage.Backend) storage.Backend {
				injected.Backend = backend
				return injected
			})
			options := contractBalanceOptions(t, fixture)

			tx1, err := fixture.manager.Begin(t.Context(), options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx1.Close(t.Context()) })
			tx2, err := fixture.manager.Begin(t.Context(), options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx2.Close(t.Context()) })

			req1 := groupCommitKeyReq(fixture, 41)
			req2 := groupCommitKeyReq(fixture, 42)
			contractApply(t, tx1, storage.NewUpsertMutation(req1.Target, req1.Key, req1.ColumnIDs, []model.Value{model.Int64Val(410)}))
			contractApply(t, tx2, storage.NewUpsertMutation(req2.Target, req2.Key, req2.ColumnIDs, []model.Value{model.Int64Val(420)}))

			ctx2, cancel2 := context.WithCancel(t.Context())
			defer cancel2()
			injected.firstID = tx1.ID()
			injected.indetID = tx2.ID()
			injected.cancelIndet = cancel2

			type commitOut struct {
				res storage.ApplyResult
				err error
			}
			out1 := make(chan commitOut, 1)
			out2 := make(chan commitOut, 1)
			var wg sync.WaitGroup
			var releaseOnce sync.Once
			t.Cleanup(func() {
				cancel2()
				releaseOnce.Do(func() { close(injected.bothEntered) })
				injected.appliedOnce.Do(func() { close(injected.firstApplied) })
				wg.Wait()
			})

			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := tx1.Commit(t.Context())
				out1 <- commitOut{res: res, err: err}
			}()
			<-injected.firstEntered

			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := tx2.Commit(ctx2)
				out2 <- commitOut{res: res, err: err}
			}()
			<-injected.otherEntered
			releaseOnce.Do(func() { close(injected.bothEntered) })

			r1 := <-out1
			r2 := <-out2
			wg.Wait()

			if r1.err != nil || r1.res.LogPosition != 2 || tx1.State() != Committed {
				t.Fatalf("head commit should succeed cleanly: %+v state=%v", r1, tx1.State())
			}
			if !errors.Is(r2.err, storage.ErrCommitIndeterminate) || tx2.State() != Indeterminate {
				t.Fatalf("follower indeterminate commit: %+v state=%v", r2, tx2.State())
			}

			if snap, err := fixture.manager.StrongSnapshot(t.Context()); !errors.Is(err, storage.ErrCommitIndeterminate) {
				if snap != nil {
					_ = snap.Close()
				}
				t.Fatalf("StrongSnapshot bypassed indeterminate follower: err=%v", err)
			}

			resolved, err := tx2.Resolve(t.Context())
			if err != nil || resolved.State != storage.CommitCommitted || resolved.Result.LogPosition != 3 || tx2.State() != Committed {
				t.Fatalf("tx2 resolve = %+v, err=%v, state=%v", resolved, err, tx2.State())
			}

			view, err := fixture.manager.CurrentReadView(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := view.Close(); err != nil {
					t.Error(err)
				}
			}()
			contractValues(t, view, req1, 410)
			contractValues(t, view, req2, 420)
		})
	})
}

// TestWS3GroupCommitManagerCloseDrainsInFlightCommits proves that Manager.Close
// cleanly cancels and joins multiple concurrent commits blocked inside
// Backend.ApplyMutations without deadlock or races.
func TestWS3GroupCommitManagerCloseDrainsInFlightCommits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const writers = 3
		overlap := &groupOverlapBackend{
			want:       writers,
			allEntered: make(chan struct{}),
			release:    make(chan struct{}),
		}
		fixture := newCommitFixture(t, func(backend storage.Backend) storage.Backend {
			overlap.Backend = backend
			return overlap
		})
		options := contractBalanceOptions(t, fixture)

		txns := make([]*Transaction, writers)
		for i := range writers {
			tx, err := fixture.manager.Begin(t.Context(), options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx.Close(t.Context()) })
			contractApply(t, tx, storage.NewUpsertMutation(
				fixture.request.Target,
				contractKey(int64(50+i)),
				fixture.request.ColumnIDs,
				[]model.Value{model.Int64Val(int64(500 + i))},
			))
			txns[i] = tx
		}

		errs := make(chan error, writers)
		var wg sync.WaitGroup
		for i := range writers {
			wg.Add(1)
			go func(tx *Transaction) {
				defer wg.Done()
				_, err := tx.Commit(t.Context())
				errs <- err
			}(txns[i])
		}

		<-overlap.allEntered
		if err := fixture.manager.Close(); err != nil {
			t.Fatalf("Manager.Close with in-flight commits: %v", err)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err == nil {
				t.Fatal("in-flight commit unexpectedly succeeded after Manager.Close cancellation")
			}
		}

		if _, err := fixture.manager.Begin(t.Context(), TransactionOptions{Mode: ReadOnly}); !errors.Is(err, storage.ErrClosed) {
			t.Fatalf("Begin after Close = %v, want ErrClosed", err)
		}
		if view, err := fixture.manager.CurrentReadView(t.Context()); !errors.Is(err, storage.ErrClosed) {
			if view != nil {
				_ = view.Close()
			}
			t.Fatalf("CurrentReadView after Close = %v, want ErrClosed", err)
		}
		if view, err := fixture.manager.ClosedReadView(t.Context()); !errors.Is(err, storage.ErrClosed) {
			if view != nil {
				_ = view.Close()
			}
			t.Fatalf("ClosedReadView after Close = %v, want ErrClosed", err)
		}
	})
}

type overtakeBackend struct {
	storage.Backend
	firstID     model.TxnID
	firstCalls  atomic.Int32
	firstPaused chan struct{}
	secondDone  chan struct{}
	pausedOnce  sync.Once
	secondOnce  sync.Once
}

func (b *overtakeBackend) ApplyMutations(ctx context.Context, batch storage.MutationBatch) (storage.ApplyResult, error) {
	if batch.TxID == b.firstID {
		if b.firstCalls.Add(1) == 1 {
			b.pausedOnce.Do(func() { close(b.firstPaused) })
			select {
			case <-b.secondDone:
			case <-ctx.Done():
				return storage.ApplyResult{}, ctx.Err()
			}
		}
		return b.Backend.ApplyMutations(ctx, batch)
	}
	res, err := b.Backend.ApplyMutations(ctx, batch)
	b.secondOnce.Do(func() { close(b.secondDone) })
	return res, err
}

// TestWS3GroupCommitOvertakeRetryAndConcurrentStress verifies that:
//  1. When a higher-CommitTS concurrent commit reaches neosepia before a
//     lower-CommitTS commit, Manager detects the proven overtake on
//     ErrInvalidMutation, reserves a fresh timestamp, and retries transparently.
//  2. Many concurrent writers and readers running against real neosepia
//     succeed without races, spurious ErrInvalidMutation, or linearizability gaps.
func TestWS3GroupCommitOvertakeRetryAndConcurrentStress(t *testing.T) {
	t.Run("proven_overtake_retries_transparently", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			overtake := &overtakeBackend{
				firstPaused: make(chan struct{}),
				secondDone:  make(chan struct{}),
			}
			fixture := newCommitFixture(t, func(backend storage.Backend) storage.Backend {
				overtake.Backend = backend
				return overtake
			})
			options := contractBalanceOptions(t, fixture)

			tx1 := contractBegin(t, fixture.manager, options)
			tx2 := contractBegin(t, fixture.manager, options)
			overtake.firstID = tx1.ID()

			req1 := groupCommitKeyReq(fixture, 61)
			req2 := groupCommitKeyReq(fixture, 62)
			contractApply(t, tx1, storage.NewUpsertMutation(req1.Target, req1.Key, req1.ColumnIDs, []model.Value{model.Int64Val(610)}))
			contractApply(t, tx2, storage.NewUpsertMutation(req2.Target, req2.Key, req2.ColumnIDs, []model.Value{model.Int64Val(620)}))

			type commitOut struct {
				res storage.ApplyResult
				err error
			}
			out1 := make(chan commitOut, 1)
			out2 := make(chan commitOut, 1)
			var wg sync.WaitGroup
			t.Cleanup(func() {
				overtake.secondOnce.Do(func() { close(overtake.secondDone) })
				wg.Wait()
			})

			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := tx1.Commit(t.Context())
				out1 <- commitOut{res: res, err: err}
			}()
			<-overtake.firstPaused

			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := tx2.Commit(t.Context())
				out2 <- commitOut{res: res, err: err}
			}()

			r2 := <-out2
			r1 := <-out1
			wg.Wait()

			if r2.err != nil || r2.res.LogPosition != 2 {
				t.Fatalf("overtaking tx2 = %+v, want LogPosition=2", r2)
			}
			if r1.err != nil || r1.res.LogPosition != 3 {
				t.Fatalf("retried tx1 = %+v, want LogPosition=3", r1)
			}
			if r1.res.CommitTS <= r2.res.CommitTS {
				t.Fatalf("retried CommitTS did not advance past overtaking commit: ts1=%d ts2=%d", r1.res.CommitTS, r2.res.CommitTS)
			}
			if got := overtake.firstCalls.Load(); got != 2 {
				t.Fatalf("tx1 ApplyMutations attempts = %d, want 2 (initial overtaken + retry)", got)
			}

			view, err := fixture.manager.CurrentReadView(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := view.Close(); err != nil {
					t.Error(err)
				}
			}()
			contractValues(t, view, req1, 610)
			contractValues(t, view, req2, 620)
		})
	})

	t.Run("concurrent_writers_and_readers_stress", func(t *testing.T) {
		fixture := newCommitFixture(t, nil)
		fixture.manager.mu.Lock()
		fixture.manager.maximum = 64
		fixture.manager.maxTransactions = 64
		fixture.manager.mu.Unlock()
		fixture.manager.locks.mu.Lock()
		fixture.manager.locks.maxOwners = 64
		fixture.manager.locks.mu.Unlock()

		options := contractBalanceOptions(t, fixture)
		const (
			numWriters      = 16
			commitsPerWrite = 4
			numReaders      = 4
		)

		var stopReaders atomic.Bool
		var readerOps atomic.Int64
		errCh := make(chan error, numWriters+numReaders)
		var readerWG sync.WaitGroup

		for r := range numReaders {
			readerWG.Add(1)
			go func(id int) {
				defer readerWG.Done()
				for !stopReaders.Load() {
					var (
						view ReadView
						err  error
					)
					if id%2 == 0 {
						view, err = fixture.manager.ClosedReadView(t.Context())
					} else {
						view, err = fixture.manager.CurrentReadView(t.Context())
					}
					if err != nil {
						errCh <- fmt.Errorf("reader %d view: %w", id, err)
						return
					}
					row, getErr := view.Get(t.Context(), fixture.request)
					closeErr := view.Close()
					if getErr != nil || closeErr != nil {
						errCh <- fmt.Errorf("reader %d get/close: %v / %v", id, getErr, closeErr)
						return
					}
					if len(row.Values) != 1 || row.Values[0].IsNull || row.Values[0].IntVal != 100 {
						errCh <- fmt.Errorf("reader %d unexpected seed balance: %+v", id, row.Values)
						return
					}
					readerOps.Add(1)
				}
			}(r)
		}

		results := make([]storage.ApplyResult, numWriters*commitsPerWrite)
		var writerWG sync.WaitGroup
		for w := range numWriters {
			writerWG.Add(1)
			go func(worker int) {
				defer writerWG.Done()
				for step := range commitsPerWrite {
					idx := worker*commitsPerWrite + step
					keyNum := int64(1000 + idx)
					wantVal := int64(10000 + idx)
					req := groupCommitKeyReq(fixture, keyNum)

					tx, err := fixture.manager.Begin(t.Context(), options)
					if err != nil {
						errCh <- fmt.Errorf("writer %d.%d begin: %w", worker, step, err)
						return
					}
					mut := storage.NewUpsertMutation(req.Target, req.Key, req.ColumnIDs, []model.Value{model.Int64Val(wantVal)})
					if err := tx.ApplyMutations(t.Context(), []storage.Mutation{mut}); err != nil {
						_ = tx.Close(t.Context())
						errCh <- fmt.Errorf("writer %d.%d apply: %w", worker, step, err)
						return
					}
					res, err := tx.Commit(t.Context())
					if err != nil {
						_ = tx.Close(t.Context())
						errCh <- fmt.Errorf("writer %d.%d commit: %w", worker, step, err)
						return
					}
					results[idx] = res

					// Linearizability check: ClosedReadView immediately after Commit
					// returns must already observe the committed write.
					view, err := fixture.manager.ClosedReadView(t.Context())
					if err != nil {
						errCh <- fmt.Errorf("writer %d.%d ClosedReadView: %w", worker, step, err)
						return
					}
					row, getErr := view.Get(t.Context(), req)
					closeErr := view.Close()
					if getErr != nil || closeErr != nil {
						errCh <- fmt.Errorf("writer %d.%d verify read: %v / %v", worker, step, getErr, closeErr)
						return
					}
					if len(row.Values) != 1 || row.Values[0].IsNull || row.Values[0].IntVal != wantVal {
						errCh <- fmt.Errorf("writer %d.%d read back %+v, want %d", worker, step, row.Values, wantVal)
						return
					}
				}
			}(w)
		}

		writerWG.Wait()
		stopReaders.Store(true)
		readerWG.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		slices.SortFunc(results, func(a, b storage.ApplyResult) int {
			if a.LogPosition < b.LogPosition {
				return -1
			}
			if a.LogPosition > b.LogPosition {
				return 1
			}
			return 0
		})
		for i, res := range results {
			wantPos := uint64(2 + i)
			if res.LogPosition != wantPos {
				t.Fatalf("stress commit %d LogPosition = %d, want %d", i, res.LogPosition, wantPos)
			}
			if i > 0 && res.CommitTS <= results[i-1].CommitTS {
				t.Fatalf("stress CommitTS not strictly increasing: %+v vs %+v", results[i-1], res)
			}
		}

		finalView, err := fixture.manager.CurrentReadView(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := finalView.Close(); err != nil {
				t.Error(err)
			}
		}()
		for idx := range numWriters * commitsPerWrite {
			contractValues(t, finalView, groupCommitKeyReq(fixture, int64(1000+idx)), int64(10000+idx))
		}
	})
}

type lostWakeupBackend struct {
	storage.Backend
	id1, id2, id3 model.TxnID
	cancel1       context.CancelFunc

	entered1, entered2, entered3 chan struct{}
	release1                     chan struct{}
	applied1, applied2           chan struct{}
	release2Return               chan struct{}
	returned3                    chan struct{}

	entered1Once, entered2Once, entered3Once sync.Once
	applied1Once, applied2Once               sync.Once
	returned3Once                            sync.Once
}

func (b *lostWakeupBackend) ApplyMutations(ctx context.Context, batch storage.MutationBatch) (storage.ApplyResult, error) {
	switch batch.TxID {
	case b.id1:
		b.entered1Once.Do(func() { close(b.entered1) })
		select {
		case <-b.release1:
		case <-ctx.Done():
			return storage.ApplyResult{}, ctx.Err()
		}
		res, err := b.Backend.ApplyMutations(ctx, batch)
		b.applied1Once.Do(func() { close(b.applied1) })
		if err == nil {
			b.cancel1()
			return res, context.Canceled
		}
		return res, err
	case b.id2:
		b.entered2Once.Do(func() { close(b.entered2) })
		select {
		case <-b.applied1:
		case <-ctx.Done():
			return storage.ApplyResult{}, ctx.Err()
		}
		res, err := b.Backend.ApplyMutations(ctx, batch)
		b.applied2Once.Do(func() { close(b.applied2) })
		if err != nil {
			return res, err
		}
		select {
		case <-b.release2Return:
			return res, nil
		case <-ctx.Done():
			return res, ctx.Err()
		}
	default:
		b.entered3Once.Do(func() { close(b.entered3) })
		select {
		case <-b.applied2:
		case <-ctx.Done():
			return storage.ApplyResult{}, ctx.Err()
		}
		res, err := b.Backend.ApplyMutations(ctx, batch)
		b.returned3Once.Do(func() { close(b.returned3) })
		return res, err
	}
}

// TestWS3GroupCommitLostWakeupAndIndeterminateDrain verifies that transitioning
// an in-flight ticket to commitTicketCommitted while blocked behind an earlier
// indeterminate ticket still broadcasts commitsChanged so both waitInFlightDrain
// (ResolveCommit/acquireBarrier) and downstream publishAndWait waiters wake
// cleanly without deadlocking.
func TestWS3GroupCommitLostWakeupAndIndeterminateDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := &lostWakeupBackend{
			entered1:       make(chan struct{}),
			entered2:       make(chan struct{}),
			entered3:       make(chan struct{}),
			release1:       make(chan struct{}),
			applied1:       make(chan struct{}),
			applied2:       make(chan struct{}),
			release2Return: make(chan struct{}),
			returned3:      make(chan struct{}),
		}
		fixture := newCommitFixture(t, func(base storage.Backend) storage.Backend {
			backend.Backend = base
			return backend
		})
		options := contractBalanceOptions(t, fixture)

		tx1, err := fixture.manager.Begin(t.Context(), options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx1.Close(t.Context()) })
		tx2, err := fixture.manager.Begin(t.Context(), options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx2.Close(t.Context()) })
		tx3, err := fixture.manager.Begin(t.Context(), options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx3.Close(t.Context()) })

		req1 := groupCommitKeyReq(fixture, 71)
		req2 := groupCommitKeyReq(fixture, 72)
		req3 := groupCommitKeyReq(fixture, 73)
		contractApply(t, tx1, storage.NewUpsertMutation(req1.Target, req1.Key, req1.ColumnIDs, []model.Value{model.Int64Val(710)}))
		contractApply(t, tx2, storage.NewUpsertMutation(req2.Target, req2.Key, req2.ColumnIDs, []model.Value{model.Int64Val(720)}))
		contractApply(t, tx3, storage.NewUpsertMutation(req3.Target, req3.Key, req3.ColumnIDs, []model.Value{model.Int64Val(730)}))

		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		backend.id1, backend.id2, backend.id3 = tx1.ID(), tx2.ID(), tx3.ID()
		backend.cancel1 = cancel1

		err1 := make(chan error, 1)
		err2 := make(chan error, 1)
		err3 := make(chan error, 1)
		type resolveOut struct {
			res storage.CommitResolution
			err error
		}
		res1Ch := make(chan resolveOut, 1)

		var wg sync.WaitGroup
		var release1Once, release2Once sync.Once
		t.Cleanup(func() {
			cancel1()
			release1Once.Do(func() { close(backend.release1) })
			backend.applied1Once.Do(func() { close(backend.applied1) })
			backend.applied2Once.Do(func() { close(backend.applied2) })
			release2Once.Do(func() { close(backend.release2Return) })
			wg.Wait()
		})

		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := tx1.Commit(ctx1)
			err1 <- err
		}()
		<-backend.entered1

		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := tx2.Commit(t.Context())
			err2 <- err
		}()
		<-backend.entered2

		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := tx3.Commit(t.Context())
			err3 <- err
		}()
		<-backend.entered3

		release1Once.Do(func() { close(backend.release1) })
		if e1 := <-err1; !errors.Is(e1, storage.ErrCommitIndeterminate) || tx1.State() != Indeterminate {
			t.Fatalf("tx1 commit: err=%v state=%v", e1, tx1.State())
		}
		<-backend.returned3

		// Start tx1.Resolve while tx2 is still InFlight and tx3 is parked in publishAndWait.
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := tx1.Resolve(t.Context())
			res1Ch <- resolveOut{res: res, err: err}
		}()

		synctest.Wait()
		select {
		case early := <-err3:
			t.Fatalf("tx3 returned while tx2 was still in-flight: %v", early)
		default:
		}
		select {
		case early := <-res1Ch:
			t.Fatalf("tx1.Resolve returned while tx2 was still in-flight: %+v", early)
		default:
		}

		// Releasing tx2 transitions tx2 to commitTicketCommitted with progressed=false;
		// the broadcast must wake both tx3 (publishAndWait) and tx1.Resolve (waitInFlightDrain).
		release2Once.Do(func() { close(backend.release2Return) })

		e2 := <-err2
		e3 := <-err3
		r1 := <-res1Ch
		wg.Wait()

		if !errors.Is(e2, storage.ErrCommitIndeterminate) || tx2.State() != Indeterminate {
			t.Fatalf("tx2 commit: err=%v state=%v", e2, tx2.State())
		}
		if e3 != nil && (!errors.Is(e3, storage.ErrCommitIndeterminate) || tx3.State() != Indeterminate) {
			t.Fatalf("tx3 commit: err=%v state=%v", e3, tx3.State())
		}
		if e3 == nil && tx3.State() != Committed {
			t.Fatalf("tx3 nil error with non-Committed state=%v", tx3.State())
		}
		if r1.err != nil || r1.res.State != storage.CommitCommitted || r1.res.Result.LogPosition != 2 || tx1.State() != Committed {
			t.Fatalf("tx1.Resolve = %+v, state=%v", r1, tx1.State())
		}

		r2, err := tx2.Resolve(t.Context())
		if err != nil || r2.State != storage.CommitCommitted || r2.Result.LogPosition != 3 || tx2.State() != Committed {
			t.Fatalf("tx2.Resolve = %+v, err=%v, state=%v", r2, err, tx2.State())
		}
		r3, err := tx3.Resolve(t.Context())
		if err != nil || r3.State != storage.CommitCommitted || r3.Result.LogPosition != 4 || tx3.State() != Committed {
			t.Fatalf("tx3.Resolve = %+v, err=%v, state=%v", r3, err, tx3.State())
		}

		view, err := fixture.manager.CurrentReadView(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := view.Close(); err != nil {
				t.Error(err)
			}
		}()
		contractValues(t, view, req1, 710)
		contractValues(t, view, req2, 720)
		contractValues(t, view, req3, 730)
	})
}

type preDurableIndetBackend struct {
	storage.Backend
	firstID      model.TxnID
	firstEntered chan struct{}
	otherEntered chan struct{}
	releaseOther chan struct{}
	firstOnce    sync.Once
	otherOnce    sync.Once
}

func (b *preDurableIndetBackend) ApplyMutations(ctx context.Context, batch storage.MutationBatch) (storage.ApplyResult, error) {
	if batch.TxID == b.firstID {
		b.firstOnce.Do(func() { close(b.firstEntered) })
		<-ctx.Done()
		return storage.ApplyResult{}, ctx.Err()
	}
	b.otherOnce.Do(func() { close(b.otherEntered) })
	select {
	case <-b.releaseOther:
	case <-ctx.Done():
		return storage.ApplyResult{}, ctx.Err()
	}
	return b.Backend.ApplyMutations(ctx, batch)
}

// TestWS3GroupCommitPreDurableIndeterminateHeadHaltsFrontier proves that:
//  1. When head ticket T1 cancels pre-durably (becoming indeterminate) while T2
//     commits concurrently at LogPosition=2, drainCommitQueueLocked does NOT
//     advance frontier.ClosedTS past unresolved T1.
//  2. A future HistoricalSnapshot rejects immediately with ErrCommitIndeterminate
//     without entering sequencer.fenceLocked or mutating sequencer.reserved.
//  3. Resolving T2 reconciles T1 (CommitNotCommitted) and publishes T2 (LogPosition=2).
func TestWS3GroupCommitPreDurableIndeterminateHeadHaltsFrontier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := &preDurableIndetBackend{
			firstEntered: make(chan struct{}),
			otherEntered: make(chan struct{}),
			releaseOther: make(chan struct{}),
		}
		fixture := newCommitFixture(t, func(base storage.Backend) storage.Backend {
			backend.Backend = base
			return backend
		})
		options := contractBalanceOptions(t, fixture)

		fixture.manager.mu.Lock()
		initialFrontier := fixture.manager.frontier
		fixture.manager.mu.Unlock()

		tx1, err := fixture.manager.Begin(t.Context(), options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx1.Close(t.Context()) })
		tx2, err := fixture.manager.Begin(t.Context(), options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx2.Close(t.Context()) })

		req1 := groupCommitKeyReq(fixture, 81)
		req2 := groupCommitKeyReq(fixture, 82)
		contractApply(t, tx1, storage.NewUpsertMutation(req1.Target, req1.Key, req1.ColumnIDs, []model.Value{model.Int64Val(810)}))
		contractApply(t, tx2, storage.NewUpsertMutation(req2.Target, req2.Key, req2.ColumnIDs, []model.Value{model.Int64Val(820)}))

		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		backend.firstID = tx1.ID()

		err1 := make(chan error, 1)
		err2 := make(chan error, 1)
		var wg sync.WaitGroup
		var releaseOnce sync.Once
		t.Cleanup(func() {
			cancel1()
			releaseOnce.Do(func() { close(backend.releaseOther) })
			wg.Wait()
		})

		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := tx1.Commit(ctx1)
			err1 <- err
		}()
		<-backend.firstEntered

		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := tx2.Commit(t.Context())
			err2 <- err
		}()
		<-backend.otherEntered

		// Cancel tx1 before it ever touches neosepia, leaving T1 indeterminate at head.
		cancel1()
		if e1 := <-err1; !errors.Is(e1, storage.ErrCommitIndeterminate) || tx1.State() != Indeterminate {
			t.Fatalf("tx1 pre-durable cancel: err=%v state=%v", e1, tx1.State())
		}

		// Now let tx2 commit in neosepia at LogPosition=2; frontier must stay halted at T1.
		releaseOnce.Do(func() { close(backend.releaseOther) })
		e2 := <-err2
		wg.Wait()
		if !errors.Is(e2, storage.ErrCommitIndeterminate) || tx2.State() != Indeterminate {
			t.Fatalf("tx2 bypassed indeterminate head T1: err=%v state=%v", e2, tx2.State())
		}

		fixture.manager.mu.Lock()
		haltedFrontier := fixture.manager.frontier
		fixture.manager.mu.Unlock()
		if haltedFrontier.LogPosition != initialFrontier.LogPosition || haltedFrontier.ClosedTS != initialFrontier.ClosedTS {
			t.Fatalf("frontier advanced past unresolved T1: got %+v, want %+v", haltedFrontier, initialFrontier)
		}

		closedView, err := fixture.manager.ClosedReadView(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := closedView.Get(t.Context(), req2); !errors.Is(err, storage.ErrRowNotFound) {
			_ = closedView.Close()
			t.Fatalf("ClosedReadView exposed tx2 past indeterminate head T1: err=%v", err)
		}
		if err := closedView.Close(); err != nil {
			t.Fatal(err)
		}

		// Future HistoricalSnapshot must reject with ErrCommitIndeterminate before
		// touching sequencer.fenceLocked or reading the clock.
		if err := fixture.manager.sequencer.lock(t.Context()); err != nil {
			t.Fatal(err)
		}
		reservedBefore := fixture.manager.sequencer.reserved
		fixture.manager.sequencer.unlock()

		fixture.clock.mu.Lock()
		fixture.clock.reading.Status = 0
		fixture.clock.mu.Unlock()

		if snap, err := fixture.manager.HistoricalSnapshot(t.Context(), reservedBefore+50); !errors.Is(err, storage.ErrCommitIndeterminate) {
			if snap != nil {
				_ = snap.Close()
			}
			t.Fatalf("future HistoricalSnapshot over indeterminate commit: err=%v, want ErrCommitIndeterminate", err)
		}

		if err := fixture.manager.sequencer.lock(t.Context()); err != nil {
			t.Fatal(err)
		}
		reservedAfter := fixture.manager.sequencer.reserved
		fixture.manager.sequencer.unlock()
		if reservedAfter != reservedBefore {
			t.Fatalf("future HistoricalSnapshot mutated sequencer.reserved: got %d, want %d", reservedAfter, reservedBefore)
		}

		// Resolve tx2 while clock is still unavailable: reconciles T1 (CommitNotCommitted)
		// and publishes T2 at LogPosition=2.
		res2, err := tx2.Resolve(t.Context())
		if err != nil || res2.State != storage.CommitCommitted || res2.Result.LogPosition != 2 || tx2.State() != Committed {
			t.Fatalf("tx2.Resolve = %+v, err=%v, state=%v", res2, err, tx2.State())
		}
		res1, err := tx1.Resolve(t.Context())
		if err != nil || res1.State != storage.CommitNotCommitted || tx1.State() != Aborted {
			t.Fatalf("tx1.Resolve = %+v, err=%v, state=%v", res1, err, tx1.State())
		}

		fixture.manager.mu.Lock()
		finalFrontier := fixture.manager.frontier
		fixture.manager.mu.Unlock()
		if finalFrontier.LogPosition != 2 || finalFrontier.ClosedTS != res2.Result.CommitTS {
			t.Fatalf("final frontier = %+v, want pos=2 closedTS=%d", finalFrontier, res2.Result.CommitTS)
		}

		fixture.clock.mu.Lock()
		fixture.clock.reading.Status = clock.Synced
		fixture.clock.mu.Unlock()

		view, err := fixture.manager.CurrentReadView(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := view.Close(); err != nil {
				t.Error(err)
			}
		}()
		contractValues(t, view, req2, 820)
		contractAbsent(t, view, req1)
	})
}
