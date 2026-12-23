// Package testclock provides a deterministic certified clock for tests.
package testclock

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"sync"
	"time"

	"gosuda.org/ceriumsql/clock"
)

// Clock is a deterministic certified clock. It never reads wall time: every
// read returns the current instant and every certified wait advances past the
// requested boundary, which is what the commit sequencer requires.
type Clock struct {
	mu    sync.Mutex
	now   clock.Instant
	scale clock.ScaleDescriptor
	epoch clock.Epoch
}

// New returns a deterministic test clock initialized at instant 1000 with a
// fixed GSTL1 leap history and epoch.
func New() *Clock {
	history := make([]byte, 13)
	copy(history, "GSTL1")
	binary.BigEndian.PutUint32(history[5:9], 10)
	identifier := sha256.Sum256(history)
	return &Clock{
		now:   1000,
		scale: clock.ScaleDescriptor{Name: clock.ScaleName, LeapHistoryID: identifier, CanonicalLeapHistory: history},
		epoch: clock.Epoch{Assurance: [16]byte{1}, Config: [32]byte{1}, LeapHistory: identifier},
	}
}

// SetNow sets the clock's current instant safely.
func (c *Clock) SetNow(value clock.Instant) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = value
}

// Epoch returns the clock's certified epoch.
func (c *Clock) Epoch() clock.Epoch {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epoch
}

// Read advances the clock by 1000 units and returns a synced reading.
func (c *Clock) Read(ctx context.Context) (clock.Reading, error) {
	if err := ctx.Err(); err != nil {
		return clock.Reading{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now += 1000
	return clock.Reading{Earliest: c.now, Latest: c.now, Status: clock.Synced, Epoch: c.epoch}, nil
}

// WaitUntilAfter advances the clock past value within the same epoch.
func (c *Clock) WaitUntilAfter(ctx context.Context, value clock.Instant, epoch clock.Epoch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch != c.epoch {
		return clock.ErrClockEpochChanged
	}
	if value < 0 || value == math.MaxInt64 {
		return clock.ErrClockRange
	}
	c.now = max(c.now, (value/1000+1)*1000)
	return nil
}

// Scale returns an owned copy of the clock's scale descriptor.
func (c *Clock) Scale() clock.ScaleDescriptor {
	c.mu.Lock()
	defer c.mu.Unlock()
	owned := c.scale
	owned.CanonicalLeapHistory = append([]byte(nil), c.scale.CanonicalLeapHistory...)
	return owned
}

// FromUTC converts a UTC timestamp to a clock instant.
func (c *Clock) FromUTC(value time.Time) (clock.Instant, error) {
	return clock.Instant(value.UnixNano()), nil
}

// ToUTC projects a clock instant to UTC time.
func (c *Clock) ToUTC(value clock.Instant) (clock.UTCProjection, error) {
	return clock.UTCProjection{Time: time.Unix(int64(value), 0).UTC()}, nil
}
