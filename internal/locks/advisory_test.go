package locks

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestAdvisoryContentionDeadlockAndCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		graph, err := NewWaitGraph(DefaultWaitGraphLimits())
		if err != nil {
			t.Fatal(err)
		}
		limits := DefaultAdvisoryLimits()
		limits.WaitGraph = graph
		manager, err := NewAdvisoryLockManagerWithLimits(limits)
		if err != nil {
			t.Fatal(err)
		}
		first := AdvisoryOwner{SessionID: 1, TransactionID: 11}
		second := AdvisoryOwner{SessionID: 2, TransactionID: 22}
		left, right := KeyFromBigInt(1), KeyFromBigInt(2)
		if err := manager.Lock(t.Context(), first, left, AdvisoryExclusive, ScopeTransaction); err != nil {
			t.Fatal(err)
		}
		if err := manager.Lock(t.Context(), second, right, AdvisoryExclusive, ScopeTransaction); err != nil {
			t.Fatal(err)
		}
		acquired := make(chan error, 1)
		go func() { acquired <- manager.Lock(t.Context(), first, right, AdvisoryExclusive, ScopeTransaction) }()
		synctest.Wait()
		if err := manager.Lock(t.Context(), second, left, AdvisoryExclusive, ScopeTransaction); !errors.Is(err, ErrDeadlockDetected) {
			t.Fatalf("deadlock result = %v", err)
		}
		manager.ReleaseTransactionLocks(second)
		if err := <-acquired; err != nil {
			t.Fatal(err)
		}
		manager.ReleaseTransactionLocks(first)
		manager.mu.Lock()
		defer manager.mu.Unlock()
		if len(manager.locks) != 0 || len(manager.owners) != 0 || manager.waiters != 0 || manager.holds != 0 || manager.usedBytes != 0 {
			t.Fatalf("retained state: keys=%d owners=%d waiters=%d holds=%d bytes=%d", len(manager.locks), len(manager.owners), manager.waiters, manager.holds, manager.usedBytes)
		}
	})
}

func TestAdvisoryCancellationAndKeySpaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager, err := NewAdvisoryLockManagerWithLimits(DefaultAdvisoryLimits())
		if err != nil {
			t.Fatal(err)
		}
		first := AdvisoryOwner{SessionID: 1}
		second := AdvisoryOwner{SessionID: 2}
		bigint := KeyFromBigInt(1)
		pair := KeyFromPair(0, 1)
		if err := manager.Lock(t.Context(), first, bigint, AdvisoryExclusive, ScopeSession); err != nil {
			t.Fatal(err)
		}
		if acquired, err := manager.TryLock(second, pair, AdvisoryExclusive, ScopeSession); err != nil || !acquired {
			t.Fatalf("separate key space: acquired=%v err=%v", acquired, err)
		}
		if !manager.Unlock(second, pair, AdvisoryExclusive) {
			t.Fatal("pair unlock failed")
		}
		ctx, cancel := context.WithCancel(t.Context())
		blocked := make(chan error, 1)
		go func() { blocked <- manager.Lock(ctx, second, bigint, AdvisoryExclusive, ScopeSession) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if err := <-blocked; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter = %v", err)
		}
		manager.mu.Lock()
		waiters := manager.waiters
		manager.mu.Unlock()
		if waiters != 0 {
			t.Fatalf("retained waiters = %d", waiters)
		}
		manager.CloseSession(first.SessionID)
		if acquired, err := manager.TryLock(second, bigint, AdvisoryExclusive, ScopeSession); err != nil || !acquired {
			t.Fatalf("lock after close cleanup: acquired=%v err=%v", acquired, err)
		}
		manager.CloseSession(second.SessionID)
	})
}

func TestAdvisoryPerKeyWakeupAvoidsThunderingHerd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager, err := NewAdvisoryLockManagerWithLimits(DefaultAdvisoryLimits())
		if err != nil {
			t.Fatal(err)
		}
		holderA := AdvisoryOwner{SessionID: 1}
		holderB := AdvisoryOwner{SessionID: 2}
		waiterA := AdvisoryOwner{SessionID: 3}
		waiterB := AdvisoryOwner{SessionID: 4}
		keyA := KeyFromBigInt(100)
		keyB := KeyFromBigInt(200)

		if err := manager.Lock(t.Context(), holderA, keyA, AdvisoryExclusive, ScopeSession); err != nil {
			t.Fatal(err)
		}
		if err := manager.Lock(t.Context(), holderB, keyB, AdvisoryExclusive, ScopeSession); err != nil {
			t.Fatal(err)
		}

		acquiredA := make(chan error, 1)
		acquiredB := make(chan error, 1)
		go func() { acquiredA <- manager.Lock(t.Context(), waiterA, keyA, AdvisoryExclusive, ScopeSession) }()
		go func() { acquiredB <- manager.Lock(t.Context(), waiterB, keyB, AdvisoryExclusive, ScopeSession) }()
		synctest.Wait()

		manager.mu.Lock()
		itemB := manager.locks[keyB]
		if itemB == nil || itemB.changed == nil {
			manager.mu.Unlock()
			t.Fatal("expected keyB waiter notification channel")
		}
		keyBChanged := itemB.changed
		manager.mu.Unlock()

		if !manager.Unlock(holderA, keyA, AdvisoryExclusive) {
			t.Fatal("unlock keyA failed")
		}
		synctest.Wait()

		if err := <-acquiredA; err != nil {
			t.Fatalf("waiterA lock failed: %v", err)
		}
		select {
		case <-keyBChanged:
			t.Fatal("unlocking keyA spuriously woke waiter on keyB")
		default:
		}
		manager.mu.Lock()
		if manager.locks[keyB] == nil || manager.locks[keyB].changed != keyBChanged {
			manager.mu.Unlock()
			t.Fatal("keyB notification channel was replaced during unrelated keyA unlock")
		}
		manager.mu.Unlock()

		// Closing a waiting session that holds no locks still wakes its waiter cleanly.
		manager.CloseSession(waiterB.SessionID)
		synctest.Wait()
		if err := <-acquiredB; !errors.Is(err, errAdvisorySessionClosed) {
			t.Fatalf("closed waiterB result = %v, want errAdvisorySessionClosed", err)
		}

		// Savepoint rollback wakes waiters only on keys released after the savepoint.
		txOwner := AdvisoryOwner{SessionID: 5, TransactionID: 55}
		waiterC := AdvisoryOwner{SessionID: 6}
		waiterD := AdvisoryOwner{SessionID: 7}
		keyC := KeyFromBigInt(300)
		keyD := KeyFromBigInt(400)
		if err := manager.Lock(t.Context(), txOwner, keyC, AdvisoryExclusive, ScopeTransaction); err != nil {
			t.Fatal(err)
		}
		savepoint, err := manager.TransactionSavepoint(txOwner)
		if err != nil {
			t.Fatal(err)
		}
		if err := manager.Lock(t.Context(), txOwner, keyD, AdvisoryExclusive, ScopeTransaction); err != nil {
			t.Fatal(err)
		}
		acquiredC := make(chan error, 1)
		acquiredD := make(chan error, 1)
		go func() { acquiredC <- manager.Lock(t.Context(), waiterC, keyC, AdvisoryExclusive, ScopeSession) }()
		go func() { acquiredD <- manager.Lock(t.Context(), waiterD, keyD, AdvisoryExclusive, ScopeSession) }()
		synctest.Wait()

		manager.mu.Lock()
		keyCChanged := manager.locks[keyC].changed
		manager.mu.Unlock()

		if err := manager.RollbackTransactionLocks(txOwner, savepoint); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := <-acquiredD; err != nil {
			t.Fatalf("waiterD lock after rollback failed: %v", err)
		}
		select {
		case <-keyCChanged:
			t.Fatal("rolling back keyD spuriously woke waiter on keyC")
		default:
		}

		manager.ReleaseTransactionLocks(txOwner)
		synctest.Wait()
		if err := <-acquiredC; err != nil {
			t.Fatalf("waiterC lock after tx release failed: %v", err)
		}

		manager.CloseSession(holderB.SessionID)
		manager.CloseSession(waiterA.SessionID)
		manager.CloseSession(waiterC.SessionID)
		manager.CloseSession(waiterD.SessionID)

		manager.mu.Lock()
		defer manager.mu.Unlock()
		if len(manager.locks) != 0 || len(manager.owners) != 0 || manager.waiters != 0 || manager.holds != 0 || manager.usedBytes != 0 {
			t.Fatalf("retained state: keys=%d owners=%d waiters=%d holds=%d bytes=%d", len(manager.locks), len(manager.owners), manager.waiters, manager.holds, manager.usedBytes)
		}
	})
}

func TestAdvisoryWriterFairnessAndReentrantUnlockNoSpuriousWakeup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager, err := NewAdvisoryLockManagerWithLimits(DefaultAdvisoryLimits())
		if err != nil {
			t.Fatal(err)
		}
		reader1 := AdvisoryOwner{SessionID: 1}
		writer := AdvisoryOwner{SessionID: 2}
		reader2 := AdvisoryOwner{SessionID: 3}
		key := KeyFromBigInt(900)

		// Reader1 takes shared lock twice (reentrant).
		if err := manager.Lock(t.Context(), reader1, key, AdvisoryShared, ScopeSession); err != nil {
			t.Fatal(err)
		}
		if err := manager.Lock(t.Context(), reader1, key, AdvisoryShared, ScopeSession); err != nil {
			t.Fatal(err)
		}

		// Writer blocks on reader1.
		writerDone := make(chan error, 1)
		go func() { writerDone <- manager.Lock(t.Context(), writer, key, AdvisoryExclusive, ScopeSession) }()
		synctest.Wait()

		// New shared TryLock from reader2 must defer to waiting writer (writer fairness).
		if acquired, err := manager.TryLock(reader2, key, AdvisoryShared, ScopeSession); err != nil || acquired {
			t.Fatalf("reader2 barged ahead of waiting writer: acquired=%v err=%v", acquired, err)
		}
		// Blocking shared Lock from reader2 also waits behind writer.
		reader2Done := make(chan error, 1)
		go func() { reader2Done <- manager.Lock(t.Context(), reader2, key, AdvisoryShared, ScopeSession) }()
		synctest.Wait()

		// Reentrant shared Lock from reader1 still succeeds without deadlocking behind writer.
		if err := manager.Lock(t.Context(), reader1, key, AdvisoryShared, ScopeSession); err != nil {
			t.Fatalf("reentrant reader1 lock blocked: %v", err)
		}

		// Releasing one of reader1's 3 shared holds must not wake waiters.
		manager.mu.Lock()
		changedBefore := manager.locks[key].changed
		manager.mu.Unlock()
		if changedBefore == nil {
			t.Fatal("expected changed channel for blocked waiter")
		}
		if !manager.Unlock(reader1, key, AdvisoryShared) {
			t.Fatal("unlock 1 failed")
		}
		select {
		case <-changedBefore:
			t.Fatal("spurious wakeup while holder still holds shared lock")
		default:
		}

		// Release remaining two shared holds -> writer acquires ahead of reader2.
		if !manager.Unlock(reader1, key, AdvisoryShared) || !manager.Unlock(reader1, key, AdvisoryShared) {
			t.Fatal("unlock remaining failed")
		}
		synctest.Wait()
		if err := <-writerDone; err != nil {
			t.Fatalf("writer lock failed: %v", err)
		}
		select {
		case err := <-reader2Done:
			t.Fatalf("reader2 acquired while writer holds exclusive lock: %v", err)
		default:
		}

		// Reentrant exclusive unlock must not spuriously wake reader2 while exclusive count > 0.
		if err := manager.Lock(t.Context(), writer, key, AdvisoryExclusive, ScopeSession); err != nil {
			t.Fatal(err)
		}
		manager.mu.Lock()
		changedEx := manager.locks[key].changed
		manager.mu.Unlock()
		if changedEx == nil {
			t.Fatal("expected changed channel for blocked reader2")
		}
		if !manager.Unlock(writer, key, AdvisoryExclusive) {
			t.Fatal("reentrant exclusive unlock failed")
		}
		select {
		case <-changedEx:
			t.Fatal("spurious wakeup while reentrant exclusive holder still has count > 0")
		default:
		}

		// Final exclusive unlock unblocks reader2.
		if !manager.Unlock(writer, key, AdvisoryExclusive) {
			t.Fatal("final exclusive unlock failed")
		}
		synctest.Wait()
		if err := <-reader2Done; err != nil {
			t.Fatalf("reader2 lock failed: %v", err)
		}
		manager.CloseSession(reader2.SessionID)
		manager.mu.Lock()
		defer manager.mu.Unlock()
		if len(manager.locks) != 0 || len(manager.owners) != 0 || manager.waiters != 0 || manager.holds != 0 || manager.usedBytes != 0 {
			t.Fatalf("retained state: keys=%d owners=%d waiters=%d holds=%d bytes=%d", len(manager.locks), len(manager.owners), manager.waiters, manager.holds, manager.usedBytes)
		}
	})
}

func TestAdvisorySavepointBranchValidationAndEmptyTxCleanup(t *testing.T) {
	manager, err := NewAdvisoryLockManagerWithLimits(DefaultAdvisoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	tx := AdvisoryOwner{SessionID: 10, TransactionID: 100}
	sp0, err := manager.TransactionSavepoint(tx)
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Lock(t.Context(), tx, KeyFromBigInt(1), AdvisoryExclusive, ScopeTransaction); err != nil {
		t.Fatal(err)
	}
	sp1, err := manager.TransactionSavepoint(tx)
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Lock(t.Context(), tx, KeyFromBigInt(2), AdvisoryExclusive, ScopeTransaction); err != nil {
		t.Fatal(err)
	}
	sp2, err := manager.TransactionSavepoint(tx)
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Lock(t.Context(), tx, KeyFromBigInt(3), AdvisoryExclusive, ScopeTransaction); err != nil {
		t.Fatal(err)
	}

	// Roll back to sp1: invalidates inner sp2.
	if err := manager.RollbackTransactionLocks(tx, sp1); err != nil {
		t.Fatalf("rollback to sp1 failed: %v", err)
	}
	if err := manager.RollbackTransactionLocks(tx, sp2); !errors.Is(err, errAdvisorySavepoint) {
		t.Fatalf("rollback to invalidated inner sp2 = %v, want errAdvisorySavepoint", err)
	}

	// Acquire a new lock on the new branch; sp2 must remain invalid while sp1 stays reusable.
	if err := manager.Lock(t.Context(), tx, KeyFromBigInt(4), AdvisoryExclusive, ScopeTransaction); err != nil {
		t.Fatal(err)
	}
	if err := manager.RollbackTransactionLocks(tx, sp2); !errors.Is(err, errAdvisorySavepoint) {
		t.Fatalf("rollback to invalidated sp2 on new branch = %v, want errAdvisorySavepoint", err)
	}
	if err := manager.RollbackTransactionLocks(tx, sp1); err != nil {
		t.Fatalf("second rollback to outer sp1 failed: %v", err)
	}

	// Roll back to sp0: empties transaction and removes empty transaction/owner map entries.
	if err := manager.RollbackTransactionLocks(tx, sp0); err != nil {
		t.Fatalf("rollback to sp0 failed: %v", err)
	}
	manager.mu.Lock()
	if len(manager.locks) != 0 || len(manager.owners) != 0 || manager.holds != 0 || manager.usedBytes != 0 {
		manager.mu.Unlock()
		t.Fatalf("state retained after rollback to ordinal 0: locks=%d owners=%d holds=%d bytes=%d", len(manager.locks), len(manager.owners), manager.holds, manager.usedBytes)
	}
	manager.mu.Unlock()

	// sp1 is now invalid even if a new lock is acquired.
	if err := manager.RollbackTransactionLocks(tx, sp1); !errors.Is(err, errAdvisorySavepoint) {
		t.Fatalf("rollback to sp1 after sp0 rollback = %v, want errAdvisorySavepoint", err)
	}
}
