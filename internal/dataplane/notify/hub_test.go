package notify

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestHubListenPublishDedupAndWait(t *testing.T) {
	hub := NewHub(16)
	sub1 := hub.Listen(1, "Orders")
	sub2 := hub.SubscribeGo("orders", "alerts")
	defer sub1.Close()
	defer sub2.Close()

	// Duplicate (channel, payload) within one commit must be deduplicated.
	hub.Publish(42, []PendingNotification{
		{Channel: "ORDERS", Payload: "id=1"},
		{Channel: "orders", Payload: "id=1"},
		{Channel: "orders", Payload: "id=2"},
		{Channel: "alerts", Payload: "warn"},
	})

	got1 := sub1.Drain()
	if len(got1) != 2 || got1[0].Payload != "id=1" || got1[1].Payload != "id=2" || got1[0].SenderPID != 42 {
		t.Fatalf("sub1 notifications = %+v, want 2 deduped orders", got1)
	}
	got2 := sub2.Drain()
	if len(got2) != 3 || got2[2].Channel != "alerts" || got2[2].Payload != "warn" {
		t.Fatalf("sub2 notifications = %+v, want 3 notifications", got2)
	}

	// Test blocking Wait wakeup.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	go func() {
		time.Sleep(15 * time.Millisecond)
		hub.Publish(99, []PendingNotification{{Channel: "orders", Payload: "async"}})
	}()
	n, err := sub1.Wait(ctx)
	if err != nil || n.Payload != "async" || n.SenderPID != 99 {
		t.Fatalf("Wait = %+v, %v; want async from 99", n, err)
	}

	// Unlisten and verify no more deliveries.
	hub.Unlisten(1, "orders")
	if chs := hub.ListeningChannels(1); len(chs) != 0 {
		t.Fatalf("ListeningChannels after unlisten = %v, want empty", chs)
	}
	hub.Publish(99, []PendingNotification{{Channel: "orders", Payload: "after-unlisten"}})
	if len(sub1.Drain()) != 0 {
		t.Fatal("received notification after UNLISTEN")
	}
}

func TestHubConcurrentPublishAndBoundedQueue(t *testing.T) {
	hub := NewHub(8)
	sub := hub.SubscribeGo("events")
	defer sub.Close()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 20 {
				hub.Publish(uint64(id), []PendingNotification{{Channel: "events", Payload: "msg"}})
				_ = j
			}
		}(i)
	}
	wg.Wait()

	drained := sub.Drain()
	if len(drained) != 8 {
		t.Fatalf("bounded queue len = %d, want 8", len(drained))
	}
}

func TestHubCloseUnblocksWaiters(t *testing.T) {
	hub := NewHub(16)
	sub1 := hub.SubscribeGo("events")
	sub2 := hub.Listen(42, "events")

	errCh := make(chan error, 2)
	go func() {
		_, err := sub1.Wait(context.Background())
		errCh <- err
	}()
	go func() {
		_, err := sub2.Wait(context.Background())
		errCh <- err
	}()

	time.Sleep(20 * time.Millisecond)
	hub.Close()

	for range 2 {
		select {
		case err := <-errCh:
			if err == nil {
				t.Fatal("expected error from Wait after Hub.Close()")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Hub.Close() failed to unblock Wait")
		}
	}

	// Post-close SubscribeGo returns an already-closed subscription immediately.
	postSub := hub.SubscribeGo("events")
	if _, err := postSub.Wait(context.Background()); err == nil {
		t.Fatal("expected error from post-close SubscribeGo.Wait")
	}
}

func TestSubscriptionRingBufferZeroingShrinkAndFIFO(t *testing.T) {
	hub := NewHub(128)
	sub := hub.SubscribeGo("ch")
	defer sub.Close()

	// Fill past shrinkQueueThreshold and overflow to exercise wrap-around + drop-oldest.
	for i := range 200 {
		hub.Publish(uint64(i), []PendingNotification{{Channel: "ch", Payload: string(rune('a' + i%26))}})
	}
	// Pop half, checking FIFO order starting at 200-128 = 72.
	for i := range 64 {
		n, ok := sub.Pop()
		if !ok {
			t.Fatalf("Pop %d returned false", i)
		}
		if n.SenderPID != uint64(72+i) {
			t.Fatalf("Pop %d SenderPID = %d, want %d", i, n.SenderPID, 72+i)
		}
	}
	// Verify popped slots were zeroed.
	sub.mu.Lock()
	for idx := range sub.queue {
		inRange := false
		for j := range sub.count {
			if (sub.head+j)%len(sub.queue) == idx {
				inRange = true
				break
			}
		}
		if !inRange && (sub.queue[idx].Channel != "" || sub.queue[idx].Payload != "") {
			sub.mu.Unlock()
			t.Fatalf("popped slot %d retained payload %+v", idx, sub.queue[idx])
		}
	}
	sub.mu.Unlock()

	// Drain remaining 64 items and verify backing array shrank to nil.
	rest := sub.Drain()
	if len(rest) != 64 || rest[0].SenderPID != 136 || rest[63].SenderPID != 199 {
		t.Fatalf("Drain len=%d, want 64 items 136..199: %+v", len(rest), rest)
	}
	sub.mu.Lock()
	if sub.queue != nil || sub.head != 0 || sub.count != 0 {
		sub.mu.Unlock()
		t.Fatalf("after drain: queue=%v head=%d count=%d, want nil/0/0", len(sub.queue), sub.head, sub.count)
	}
	sub.mu.Unlock()
}

func TestStaleSubscriptionCloseDoesNotKillReplacement(t *testing.T) {
	hub := NewHub(16)
	stale := hub.Listen(7, "orders")
	hub.CloseSession(7)

	fresh := hub.Listen(7, "orders")
	defer fresh.Close()

	// Closing stale handle must not unsubscribe or close fresh handle.
	stale.Close()

	hub.Publish(1, []PendingNotification{{Channel: "orders", Payload: "alive"}})
	got := fresh.Drain()
	if len(got) != 1 || got[0].Payload != "alive" {
		t.Fatalf("fresh subscription got %+v, want [alive]", got)
	}
}
