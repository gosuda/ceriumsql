package gstimeclock

import (
	"errors"
	"math"
	"testing"

	"github.com/gosuda/supersql-alpha/clock"
)

// TestWS1WaitUntilAfterRejectsMaxInt64 covers WS1-24.
func TestWS1WaitUntilAfterRejectsMaxInt64(t *testing.T) {
	service, raw, adapter := testService(t, testHistory(t))
	anchor(t, service, raw)
	reading, err := adapter.Read(t.Context())
	if err != nil {
		t.Fatalf("Read: %v", err)
	}

	for _, target := range []clock.Instant{-1, clock.Instant(math.MaxInt64)} {
		if err := adapter.WaitUntilAfter(t.Context(), target, reading.Epoch); !errors.Is(err, clock.ErrClockRange) {
			t.Fatalf("WaitUntilAfter(%d) = %v, want ErrClockRange", target, err)
		}
	}
}
