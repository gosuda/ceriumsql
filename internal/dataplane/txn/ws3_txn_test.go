package txn

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/locks"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/ordered"
)

func TestWS3CompareLockBoundsUnboundedAndSkipLocked(t *testing.T) {
	unb := lockBound{Unbounded: true}
	emptyFinite := lockBound{Key: nil, Inclusive: true}
	emptyExcl := lockBound{Key: nil, Inclusive: false}
	keyK := lockBound{Key: []byte("k"), Inclusive: true}
	keyKExcl := lockBound{Key: []byte("k"), Inclusive: false}
	keyZ := lockBound{Key: []byte("z"), Inclusive: true}

	if compareLockLower(unb, unb) != 0 || compareLockLower(unb, emptyFinite) >= 0 || compareLockLower(emptyFinite, unb) <= 0 || compareLockLower(emptyExcl, unb) <= 0 {
		t.Fatal("compareLockLower did not treat Unbounded as -inf")
	}
	if compareLockUpper(unb, unb) != 0 || compareLockUpper(unb, keyK) <= 0 || compareLockUpper(keyK, unb) >= 0 || compareLockUpper(emptyFinite, unb) >= 0 {
		t.Fatal("compareLockUpper did not treat Unbounded as +inf")
	}

	fullReq := lockRequest{ObjectID: 1, Generation: 1, Lower: unb, Upper: unb}
	leftOfK := lockRequest{ObjectID: 1, Generation: 1, Lower: unb, Upper: keyKExcl}
	got, ok := intersectLockRequests(fullReq, leftOfK)
	if !ok || got.Upper.Unbounded || !bytes.Equal(got.Upper.Key, []byte("k")) || got.Upper.Inclusive {
		t.Fatalf("intersect (-inf,+inf) & (-inf,k) = %+v, %v", got, ok)
	}
	uptoZ := lockRequest{ObjectID: 1, Generation: 1, Lower: unb, Upper: keyZ}
	rightOfK := lockRequest{ObjectID: 1, Generation: 1, Lower: keyKExcl, Upper: unb}
	got, ok = intersectLockRequests(uptoZ, rightOfK)
	if !ok || got.Lower.Unbounded || !bytes.Equal(got.Lower.Key, []byte("k")) || got.Upper.Unbounded || !bytes.Equal(got.Upper.Key, []byte("z")) {
		t.Fatalf("intersect (-inf,z] & (k,+inf) = %+v, %v", got, ok)
	}

	// Finite empty-key conflict [nil, nil] must advance lower past nil so tail does not overlap.
	registry := testLockRegistry(t, 3, 8, 1<<20)
	holder := testLockOwner(t, registry, 1)
	reader := testLockOwner(t, registry, 2)
	emptyConflict := lockRequest{ObjectID: 1, Generation: 1, Lower: emptyFinite, Upper: emptyFinite}
	requireLock(t, registry, holder, emptyConflict, lockUpdate)
	parts, _, err := registry.acquireEligible(t.Context(), reader, fullReq, lockShare, lockUpdate, 4)
	if err != nil || len(parts) == 0 {
		t.Fatalf("acquireEligible around empty key = %+v, %v; want a tail part", parts, err)
	}
	foundTail := false
	for _, part := range parts {
		if lockRequestsConflict(part, lockShare, emptyConflict, lockUpdate) {
			t.Fatalf("acquireEligible granted part %+v overlapping conflict %+v", part, emptyConflict)
		}
		if lockUpperAdmitsNothing(part.Upper) {
			t.Fatalf("acquireEligible granted keyless part %+v", part)
		}
		if !part.Lower.Unbounded && !part.Lower.Inclusive && len(part.Lower.Key) == 0 && part.Upper.Unbounded {
			foundTail = true
		}
	}
	if !foundTail || len(parts) != 1 {
		t.Fatalf("acquireEligible parts = %+v, want exactly the tail (nil, +inf)", parts)
	}

	// End-to-end SKIP LOCKED when another txn locks a non-min key (key 2 out of 1, 2, 3):
	// both unlocked row 1 (< 2) and unlocked row 3 (> 2) must be returned!
	fixture := newCommitFixture(t, nil)
	options := contractBalanceOptions(t, fixture)
	seed := contractBegin(t, fixture.manager, options)
	contractApply(t, seed,
		storage.NewUpsertMutation(fixture.request.Target, contractKey(1), fixture.request.ColumnIDs, []model.Value{model.Int64Val(100)}),
		storage.NewUpsertMutation(fixture.request.Target, contractKey(2), fixture.request.ColumnIDs, []model.Value{model.Int64Val(200)}),
		storage.NewUpsertMutation(fixture.request.Target, contractKey(3), fixture.request.ColumnIDs, []model.Value{model.Int64Val(300)}),
	)
	contractCommit(t, seed)

	txHolder := contractBegin(t, fixture.manager, options)
	if acquired, err := txHolder.LockRow(t.Context(), fixture.request.Target, contractKey(2), UpdateLock, WaitForRowLock); !acquired || err != nil {
		t.Fatalf("lock middle row 2: acquired=%v err=%v", acquired, err)
	}

	all := storage.KeySpan{Lower: storage.KeyBound{Unbounded: true}, Upper: storage.KeyBound{Unbounded: true}}
	txSkip := contractBegin(t, fixture.manager, options)
	view, err := txSkip.ReadViewForRowLocks(t.Context(),
		[]ReadDependency{{Target: fixture.request.Target, Occurrence: 1, KeyLayout: contractKeyLayout(), Spans: []storage.KeySpan{all}}},
		[]RowLockPolicy{{Occurrence: 1, Strength: UpdateLock, Wait: SkipLockedRow}},
	)
	if err != nil {
		t.Fatalf("ReadViewForRowLocks SKIP LOCKED: %v", err)
	}
	plan, err := view.PlanScan(t.Context(), storage.PushdownRequest{
		Target: fixture.request.Target, Occurrence: 1, Layout: fixture.request.Layout,
		KeyLayout: contractKeyLayout(), ColumnIDs: fixture.request.ColumnIDs, Spans: []storage.KeySpan{all},
	})
	if err != nil {
		t.Fatalf("PlanScan SKIP LOCKED: %v", err)
	}
	cursor, err := view.VectorizedScan(t.Context(), plan)
	if err != nil {
		t.Fatalf("VectorizedScan SKIP LOCKED: %v", err)
	}
	var seen []int64
	batch := columnar.Batch{MaxRows: 8}
	for {
		err := cursor.Next(t.Context(), &batch)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("cursor.Next: %v", err)
		}
		for rowIdx := range batch.Rows() {
			val, _, copyErr := columnar.CopyValue(t.Context(), &batch.Columns[0], rowIdx, 64)
			if copyErr != nil {
				t.Fatal(copyErr)
			}
			seen = append(seen, val.IntVal)
		}
	}
	if err := cursor.Close(); err != nil {
		t.Fatal(err)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	slices.Sort(seen)
	if !slices.Equal(seen, []int64{100, 300}) {
		t.Fatalf("SKIP LOCKED returned values %v, want [100 300] (both < locked key 2 and > locked key 2)", seen)
	}
}

func TestWS3VirtualGeneratedColumnCommitAndUpdate(t *testing.T) {
	fixture := newCommitFixture(t, nil)
	target := storage.ObjectRef{ObjectID: 88, Generation: 1, DescriptorVersion: 1, EncodingVersion: 1}
	typ := model.Type{ID: 20, Storage: model.TypeInt64}
	normalizer, err := NewRowNormalizer(t.Context(), target, []ColumnRule{
		{Layout: storage.ColumnLayout{ID: 1, Type: typ}, KeyPosition: 1},
		{Layout: storage.ColumnLayout{ID: 2, Type: typ}},
		{
			Layout:  storage.ColumnLayout{ID: 3, Type: typ},
			Virtual: true,
			Generated: normalizerExpression(func(_ context.Context, values []model.Value) (model.Value, error) {
				return model.Int64Val(values[1].IntVal * 2), nil
			}),
		},
	}, 1<<20, CheckRule{
		Name: "virtual_positive",
		Expression: normalizerExpression(func(_ context.Context, values []model.Value) (model.Value, error) {
			return model.BoolVal(values[2].IntVal > 0), nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := contractOptions(t, normalizer)

	// Insert and commit a row on a table with a VIRTUAL generated column.
	tx1 := contractBegin(t, fixture.manager, opts)
	contractApply(t, tx1, storage.NewInsertMutation(target, contractKey(1), []model.ColumnID{1, 2}, []model.Value{model.Int64Val(1), model.Int64Val(10)}))
	contractCommit(t, tx1)

	// Update exercises previous() on persisted physical columns and virtual CHECK evaluation.
	tx2 := contractBegin(t, fixture.manager, opts)
	if err := tx2.ApplyMutations(t.Context(), []storage.Mutation{
		storage.NewUpdateMutation(target, contractKey(1), []model.ColumnID{2}, []model.Value{model.Int64Val(-5)}),
	}); err == nil {
		t.Fatal("expected CHECK failure on negative virtual column")
	} else {
		requireNormalizerState(t, err, "23514")
	}
	contractApply(t, tx2, storage.NewUpdateMutation(target, contractKey(1), []model.ColumnID{2}, []model.Value{model.Int64Val(25)}))
	contractCommit(t, tx2)

	// Verify persisted physical columns [1, 2] read back cleanly.
	ro := contractBegin(t, fixture.manager, TransactionOptions{Mode: ReadOnly})
	req := storage.ReadRequest{Target: target, Key: contractKey(1), Layout: normalizer.Layout().Columns, ColumnIDs: []model.ColumnID{1, 2}}
	contractValues(t, ro, req, 1, 25)
}

func TestWS3NonWoundingPropagationAndSynthesizedWaitOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		waitGraph, err := locks.NewWaitGraph(locks.DefaultWaitGraphLimits())
		if err != nil {
			t.Fatal(err)
		}
		fixture := newCommitFixture(t, nil)
		state, err := fixture.backend.State(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		mgr, err := NewManager(t.Context(), ManagerConfig{
			Backend:       fixture.backend,
			Clock:         fixture.clock,
			Authority:     fixture.authority,
			MaxOperations: 16,
			WaitGraph:     waitGraph,
			Recovered: RecoveredState{
				LogPosition:  state.LogPosition,
				CommitTS:     state.CommitTS,
				ClosedTS:     state.ClosedTS,
				HistoryFloor: state.HistoryFloor,
				Epoch:        state.Epoch,
				LeapHistory:  state.Scale.LeapHistoryID,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := mgr.Close(); err != nil {
				t.Error(err)
			}
		})

		// Both transactions have WaitOwner == 0 (internal / background txns).
		opts := contractBalanceOptions(t, fixture)
		older, err := mgr.Begin(WithNonWounding(t.Context()), opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = older.Close(t.Context()) })
		younger, err := mgr.Begin(t.Context(), opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = younger.Close(t.Context()) })

		if !older.owner.nonWounding {
			t.Fatal("WithNonWounding was not propagated through Manager.Begin")
		}
		if older.owner.waitOwner == 0 || younger.owner.waitOwner == 0 || older.owner.waitOwner == younger.owner.waitOwner {
			t.Fatalf("expected distinct synthesized non-zero WaitOwners, got older=%d younger=%d", older.owner.waitOwner, younger.owner.waitOwner)
		}

		// older locks key 1; younger locks key 2.
		if acquired, err := older.LockRow(t.Context(), fixture.request.Target, contractKey(1), UpdateLock, WaitForRowLock); !acquired || err != nil {
			t.Fatalf("older lock key 1: %v %v", acquired, err)
		}
		if acquired, err := younger.LockRow(t.Context(), fixture.request.Target, contractKey(2), UpdateLock, WaitForRowLock); !acquired || err != nil {
			t.Fatalf("younger lock key 2: %v %v", acquired, err)
		}

		// older (non-wounding) waits on key 2: must NOT wound younger foreground txn!
		olderDone := make(chan error, 1)
		go func() {
			_, err := older.LockRow(t.Context(), fixture.request.Target, contractKey(2), UpdateLock, WaitForRowLock)
			olderDone <- err
		}()
		synctest.Wait()
		if younger.State() != Active || context.Cause(younger.life) != nil {
			t.Fatalf("non-wounding older txn wounded younger txn: state=%v cause=%v", younger.State(), context.Cause(younger.life))
		}

		// younger attempts to lock key 1 held by older -> synthesized WaitOwners detect cycle (40P01)!
		_, err = younger.LockRow(t.Context(), fixture.request.Target, contractKey(1), UpdateLock, WaitForRowLock)
		if !errors.Is(err, locks.ErrDeadlockDetected) {
			t.Fatalf("expected deadlock with synthesized WaitOwners, got %v", err)
		}
		requireNormalizerState(t, err, "40P01")

		if err := younger.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-olderDone; err != nil {
			t.Fatalf("older failed after younger rollback: %v", err)
		}
	})
}

func TestWS3PlanScanRejectsCallerEncodedSpans(t *testing.T) {
	fixture := newCommitFixture(t, nil)
	options := contractBalanceOptions(t, fixture)
	tx := contractBegin(t, fixture.manager, options)
	point1 := storage.KeySpan{
		Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(1)}, Inclusive: true},
		Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(1)}, Inclusive: true},
	}
	view, err := tx.ReadView(t.Context(), []ReadDependency{{Target: fixture.request.Target, KeyLayout: contractKeyLayout(), Spans: []storage.KeySpan{point1}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = view.Close() }()

	_, err = view.PlanScan(t.Context(), storage.PushdownRequest{
		Target:    fixture.request.Target,
		Layout:    fixture.request.Layout,
		KeyLayout: contractKeyLayout(),
		ColumnIDs: fixture.request.ColumnIDs,
		EncodedSpans: []storage.EncodedKeySpan{{
			Lower: storage.EncodedKeyBound{Unbounded: true},
			Upper: storage.EncodedKeyBound{Unbounded: true},
		}},
	})
	if !errors.Is(err, storage.ErrInvalidScanPlan) {
		t.Fatalf("caller-supplied EncodedSpans = %v, want ErrInvalidScanPlan", err)
	}
}

func TestWS3ReadViewPlanScanAboveHalfViewSpaceAllowance(t *testing.T) {
	fixture := newCommitFixture(t, nil)
	policy, request := contractTable(t)
	options := contractOptions(t, policy)
	options.MemoryBytes = 256 << 10 // viewSpace.limit = 64 KiB
	tx := contractBegin(t, fixture.manager, options)

	// Measure per-dependency charge so we deterministically occupy ~62.5% of viewSpace.limit.
	probeView, err := tx.ReadView(t.Context(), catalogDependencies(request.Target, 1))
	if err != nil {
		t.Fatalf("probe ReadView: %v", err)
	}
	perDep := probeView.(*transactionView).used
	if err := probeView.Close(); err != nil {
		t.Fatal(err)
	}
	count := int((tx.viewSpace.limit * 5 / 8) / perDep)
	if count < 2 {
		count = 2
	}

	all := storage.KeySpan{Lower: storage.KeyBound{Unbounded: true}, Upper: storage.KeyBound{Unbounded: true}}
	deps := catalogDependencies(request.Target, count)
	view, err := tx.ReadView(t.Context(), deps)
	if err != nil {
		t.Fatalf("ReadView(%d deps): %v", count, err)
	}
	defer func() { _ = view.Close() }()

	tv := view.(*transactionView)
	if tv.used <= tx.viewSpace.limit/2 {
		t.Fatalf("test setup expected view.used (%d) > limit/2 (%d)", tv.used, tx.viewSpace.limit/2)
	}
	plan, err := view.PlanScan(t.Context(), storage.PushdownRequest{
		Target:    request.Target,
		Layout:    request.Layout,
		KeyLayout: contractKeyLayout(),
		ColumnIDs: request.ColumnIDs,
		Spans:     []storage.KeySpan{all},
	})
	if err != nil {
		t.Fatalf("PlanScan above 50%% viewSpace allowance falsely failed: %v", err)
	}
	if err := view.ReleasePlan(plan); err != nil {
		t.Fatal(err)
	}
}

func TestWS3FailedWriteObservingPreviousRetainsShareLockOnRollback(t *testing.T) {
	t.Run("apply_one_insert_and_update", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fixture := newCommitFixture(t, nil)
			options := contractBalanceOptions(t, fixture)
			seed := contractBegin(t, fixture.manager, options)
			contractApply(t, seed, storage.NewUpsertMutation(fixture.request.Target, contractKey(10), fixture.request.ColumnIDs, []model.Value{model.Int64Val(100)}))
			contractCommit(t, seed)

			tx1 := contractBegin(t, fixture.manager, options)

			// Failed INSERT observing existing key 10 (23505) must retain lockShare.
			err := tx1.ApplyMutations(t.Context(), []storage.Mutation{
				storage.NewInsertMutation(fixture.request.Target, contractKey(10), fixture.request.ColumnIDs, []model.Value{model.Int64Val(999)}),
			})
			requireNormalizerState(t, err, "23505")

			// Failed UPDATE observing missing key 99 (ErrRowNotFound) must retain lockShare.
			err = tx1.ApplyMutations(t.Context(), []storage.Mutation{
				storage.NewUpdateMutation(fixture.request.Target, contractKey(99), fixture.request.ColumnIDs, []model.Value{model.Int64Val(50)}),
			})
			if !errors.Is(err, storage.ErrRowNotFound) {
				t.Fatalf("update missing row = %v, want ErrRowNotFound", err)
			}

			// Concurrent reader CAN read key 10 (downgraded to lockShare, not lockUpdate).
			reader := contractBegin(t, fixture.manager, options)
			req10 := fixture.request
			req10.Key = contractKey(10)
			contractValues(t, reader, req10, 100)
			if err := reader.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}

			// Concurrent writers on BOTH key 10 and key 99 MUST block until tx1 finishes!
			writer10 := contractBegin(t, fixture.manager, options)
			writer99 := contractBegin(t, fixture.manager, options)
			done10 := make(chan error, 1)
			done99 := make(chan error, 1)
			go func() {
				done10 <- writer10.ApplyMutations(t.Context(), []storage.Mutation{
					storage.NewUpdateMutation(fixture.request.Target, contractKey(10), fixture.request.ColumnIDs, []model.Value{model.Int64Val(200)}),
				})
			}()
			go func() {
				done99 <- writer99.ApplyMutations(t.Context(), []storage.Mutation{
					storage.NewInsertMutation(fixture.request.Target, contractKey(99), fixture.request.ColumnIDs, []model.Value{model.Int64Val(990)}),
				})
			}()
			synctest.Wait()
			select {
			case err := <-done10:
				t.Fatalf("Strict 2PL violated: writer10 proceeded after failed INSERT 23505: %v", err)
			default:
			}
			select {
			case err := <-done99:
				t.Fatalf("Strict 2PL violated: writer99 proceeded after failed UPDATE ErrRowNotFound: %v", err)
			default:
			}

			contractCommit(t, tx1)
			if err := <-done10; err != nil {
				t.Fatalf("writer10 after tx1 commit: %v", err)
			}
			if err := <-done99; err != nil {
				t.Fatalf("writer99 after tx1 commit: %v", err)
			}
			contractCommit(t, writer10)
			contractCommit(t, writer99)
		})
	})

	t.Run("prepared_insert_duplicate_retains_share", func(t *testing.T) {
		fixture := newCommitFixture(t, nil)
		pool, err := runtime.NewPool(runtime.PoolConfig{Parallelism: 1, QueueCapacity: 2})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = pool.Close() }()
		budget, err := runtime.NewBudget(1<<20, 64)
		if err != nil {
			t.Fatal(err)
		}
		query, err := runtime.NewQuery(t.Context(), pool, budget, runtime.OSFileSystem{}, runtime.QueryConfig{WorkBytes: 1 << 20, OutputBytes: 1 << 16, MaxReservations: 64, SpillMode: runtime.SpillDisabled})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = query.Close() }()

		policy, tableReq := contractTable(t)
		optsTable := contractOptions(t, policy)
		seed := contractBegin(t, fixture.manager, optsTable)
		contractApply(t, seed, storage.NewInsertMutation(tableReq.Target, contractKey(5), tableReq.ColumnIDs, []model.Value{model.Int64Val(5), model.Int64Val(1), model.Int64Val(2)}))
		contractCommit(t, seed)

		txPrep := contractBegin(t, fixture.manager, optsTable)
		cand, err := txPrep.PrepareInsert(t.Context(), InsertPreparation{
			Target: tableReq.Target, ColumnIDs: []model.ColumnID{1, 2, 3},
			Values:    []model.Value{model.Int64Val(5), model.Int64Val(9), model.Int64Val(9)},
			Allocator: query.Allocator(runtime.WorkMemory), MaxBytes: 64 << 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cand.Close() }()
		err = txPrep.ApplyPreparedInsert(t.Context(), cand)
		requireNormalizerState(t, err, "23505")

		writer5 := contractBegin(t, fixture.manager, optsTable)
		if acquired, err := writer5.LockRow(t.Context(), tableReq.Target, contractKey(5), UpdateLock, NoWaitForRowLock); acquired || err == nil {
			t.Fatalf("Strict 2PL violated after ApplyPreparedInsert 23505: acquired=%v err=%v", acquired, err)
		}
		if err := txPrep.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		if acquired, err := writer5.LockRow(t.Context(), tableReq.Target, contractKey(5), UpdateLock, NoWaitForRowLock); !acquired || err != nil {
			t.Fatalf("writer5 still blocked after txPrep rollback: acquired=%v err=%v", acquired, err)
		}
	})
}

func TestWS3CommitAndRollbackDisarmAfterFuncBeforeRelease(t *testing.T) {
	fixture := newCommitFixture(t, nil)
	options := contractBalanceOptions(t, fixture)

	for i := range 32 {
		tx := contractBegin(t, fixture.manager, options)
		contractApply(t, tx, storage.NewUpsertMutation(fixture.request.Target, contractKey(int64(100+i)), fixture.request.ColumnIDs, []model.Value{model.Int64Val(int64(i))}))
		if i%2 == 0 {
			contractCommit(t, tx)
		} else if err := tx.Rollback(t.Context()); err != nil {
			t.Fatalf("iter %d rollback: %v", i, err)
		}
		select {
		case <-tx.cleanupDone:
		default:
			t.Fatalf("iter %d: cleanupDone not closed synchronously", i)
		}
	}
}

func TestWS3EncryptedSpillFileChunkTruncateAndNoKeystreamReuse(t *testing.T) {
	dir := t.TempDir()
	rawFile, err := os.CreateTemp(dir, "txn-spill-*")
	if err != nil {
		t.Fatal(err)
	}
	path := rawFile.Name()
	enc, err := newEncryptedSpillFile(rawFile)
	if err != nil {
		_ = rawFile.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = enc.Close()
		_ = os.Remove(path)
	}()

	data := bytes.Repeat([]byte("TXN-MUTATION-LOG-SECRET-PAYLOAD!"), 7000) // ~224 KiB (> 3 chunks)
	if n, err := enc.WriteAt(data, 0); err != nil || n != len(data) {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	rawBefore, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(rawBefore, []byte("TXN-MUTATION-LOG-SECRET")) {
		t.Fatal("plaintext leaked to mutation log spill file")
	}

	// Truncate mid-chunk 2: chunk 0 and chunk 1 must stay untouched on disk (O(1)),
	// while chunk 2 rotates to a new epoch so ciphertext changes.
	cut := int64(2*spillEncryptChunkBytes + 123)
	if err := enc.Truncate(cut); err != nil {
		t.Fatal(err)
	}
	rawAfterTrunc, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rawBefore[:2*spillEncryptChunkBytes], rawAfterTrunc[:2*spillEncryptChunkBytes]) {
		t.Fatal("O(1) Truncate unexpectedly rewrote untouched chunks 0..1")
	}
	if bytes.Equal(rawBefore[2*spillEncryptChunkBytes:cut], rawAfterTrunc[2*spillEncryptChunkBytes:cut]) {
		t.Fatal("partial boundary chunk did not rotate epoch on shrinking Truncate")
	}

	replacement := bytes.Repeat([]byte("ROLLED-BACK-AND-REPLACED-FRAME!!"), 1500)
	if n, err := enc.WriteAt(replacement, cut); err != nil || n != len(replacement) {
		t.Fatalf("WriteAt after truncate = %d, %v", n, err)
	}
	want := append(bytes.Clone(data[:cut]), replacement...)
	got := make([]byte, len(want))
	if n, err := enc.ReadAt(got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("ReadAt mismatch: n=%d err=%v equal=%v", n, err, bytes.Equal(got, want))
	}
}

func TestWS3LockRegistryPerPointWakeupIsolationAndRangeIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := testLockRegistry(t, 8, 128, 1<<20)
		holder1 := testLockOwner(t, registry, 1)
		holder2 := testLockOwner(t, registry, 2)
		waiter1 := testLockOwner(t, registry, 3)
		waiter2 := testLockOwner(t, registry, 4)
		rangeProbe := testLockOwner(t, registry, 5)

		requireLock(t, registry, holder1, lockPoint(10), lockUpdate)
		for k := byte(20); k < 70; k++ {
			requireLock(t, registry, holder2, lockPoint(k), lockUpdate)
		}

		wait1, _ := waitForLock(t, registry, waiter1, lockPoint(10), lockUpdate)
		wait2, _ := waitForLock(t, registry, waiter2, lockPoint(20), lockUpdate)
		requireLockBlocked(t, wait1)
		requireLockBlocked(t, wait2)

		registry.mu.Lock()
		bucket := registry.objects[1]
		wideBefore := bucket.changed
		key20Before := bucket.pointWaiters[1][string([]byte{20})].ch
		registry.mu.Unlock()

		// Releasing point 10 must wake waiter1 WITHOUT closing wide changed or key 20's waiter channel.
		if err := registry.release(holder1); err != nil {
			t.Fatal(err)
		}
		requireLockResult(t, wait1)
		select {
		case <-wideBefore:
			t.Fatal("point release closed table-wide changed channel")
		default:
		}
		select {
		case <-key20Before:
			t.Fatal("releasing point 10 spuriously woke waiter on disjoint point 20")
		default:
		}
		requireLockBlocked(t, wait2)

		// Range conflict checks via AVL index: [1..9] is disjoint, [15..25] hits key 20, [75..90] is disjoint.
		if acquired, err := registry.acquire(t.Context(), rangeProbe, lockRequest{
			ObjectID: 1, Generation: 1,
			Lower: lockBound{Key: []byte{1}, Inclusive: true},
			Upper: lockBound{Key: []byte{9}, Inclusive: true},
		}, lockShare, lockNoWait); !acquired || err != nil {
			t.Fatalf("disjoint lower range [1..9] failed: acquired=%v err=%v", acquired, err)
		}
		if acquired, err := registry.acquire(t.Context(), rangeProbe, lockRequest{
			ObjectID: 1, Generation: 1,
			Lower: lockBound{Key: []byte{15}, Inclusive: true},
			Upper: lockBound{Key: []byte{25}, Inclusive: true},
		}, lockShare, lockNoWait); acquired || !errors.Is(err, errLockUnavailable) {
			t.Fatalf("overlapping range [15..25] bypassed point 20: acquired=%v err=%v", acquired, err)
		}
		if acquired, err := registry.acquire(t.Context(), rangeProbe, lockRequest{
			ObjectID: 1, Generation: 1,
			Lower: lockBound{Key: []byte{75}, Inclusive: true},
			Upper: lockBound{Key: []byte{90}, Inclusive: true},
		}, lockShare, lockNoWait); !acquired || err != nil {
			t.Fatalf("disjoint upper range [75..90] failed: acquired=%v err=%v", acquired, err)
		}

		if err := registry.release(holder2); err != nil {
			t.Fatal(err)
		}
		requireLockResult(t, wait2)
	})
}

func TestWS3SpilledOverlayCapsIndexMemoryByMemoryLimit(t *testing.T) {
	limits := mutationLogLimits{
		MemoryBytes:    32 << 10,
		SpillBytes:     16 << 20,
		CursorBytes:    64 << 10,
		MaxCursors:     2,
		SpillDirectory: t.TempDir(),
	}
	log, err := newMutationLog(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = log.Close() }()

	const memLimit = 32 << 10
	overlay, err := newTransactionOverlay(memLimit, 16<<20, log)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = overlay.Close() }()

	if overlay.indexLimit != memLimit {
		t.Fatalf("spilled overlay indexLimit = %d, want memory-proportional cap %d (not 16 MiB spillLimit)", overlay.indexLimit, memLimit)
	}

	target := storage.ObjectRef{ObjectID: 9, Generation: 1, DescriptorVersion: 1, EncodingVersion: 1}
	hitBudget := false
	for i := range 64 {
		start := bytes.Repeat([]byte{byte(i)}, 1024)
		end := bytes.Repeat([]byte{byte(i)}, 1024)
		end[len(end)-1]++
		mut := storage.NewDeleteRangeMutation(target, start, end)
		mut.Ordinal = uint64(i + 1)
		if err := overlay.StageOwned(t.Context(), []storage.Mutation{mut}); err != nil {
			if !errors.Is(err, ordered.ErrBudget) {
				t.Fatalf("range %d error = %v, want ordered.ErrBudget", i, err)
			}
			hitBudget = true
			break
		}
	}
	if !hitBudget {
		t.Fatal("expected spilled overlay range tombstones to enforce memoryLimit instead of SpillBytes")
	}
}
