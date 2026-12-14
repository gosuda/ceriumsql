package runtime

import (
	"errors"
	"fmt"
	"sync"
	"syscall"

	"github.com/gosuda/supersql-alpha/internal/model"
)

var (
	ErrClosed        = errors.New("query resource closed")
	ErrBudget        = errors.New("query resource budget exceeded")
	ErrInvalidConfig = errors.New("invalid query resource configuration")
	ErrSpillDisabled = errors.New("query spill disabled")
	ErrFenced        = errors.New("spill extent restoration failed")
	ErrQueueFull     = errors.New("worker queue full")
	ErrReadersActive = errors.New("spill readers are active")
)

func resourceError(code, operation string, cause error) error {
	return &model.Error{Code: code, Message: operation, Cause: cause}
}

func diskError(operation string, err error) error {
	if err == nil {
		return nil
	}
	code := "58030"
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		code = "53100"
	}
	return resourceError(code, operation, err)
}

// Usage counts admitted bytes, including growth charged before its I/O begins.
type Usage struct {
	Limit        int64
	Live         int64
	Peak         int64
	Reservations int
}

const (
	budgetChunkBytes      int64 = 64 << 10
	budgetMinChunkParent  int64 = 1 << 20
	budgetMinChunkChild   int64 = 2 * budgetChunkBytes
	budgetSlotChunk       int   = 16
	budgetMinSlotChunkCap int   = 64
)

// Budget never waits for bytes. A shared root enforces a cross-query cap;
// query work and output accounts are child budgets with independent mutexes
// that lease coarse chunks from their parent to avoid database-wide lock
// contention while keeping exact per-account live/peak accounting.
// Lock order is strictly top-down: parent.mu before child.mu.
type Budget struct {
	mu              sync.Mutex
	parent          *Budget
	limit           int64
	live            int64
	peak            int64
	syncedLive      int64 // root: directLive + sum(child.syncedLive); child: last b.live synced to parent
	maxReservations int
	count           int
	leased          int64
	leasedSlots     int
	head            *Reservation
	children        map[*Budget]struct{}
	closed          bool
}

func NewBudget(bytes int64, maxReservations int) (*Budget, error) {
	if bytes <= 0 || maxReservations <= 0 {
		return nil, fmt.Errorf("%w: positive bytes and reservation count required", ErrInvalidConfig)
	}
	return &Budget{limit: bytes, maxReservations: maxReservations}, nil
}

func (b *Budget) child(bytes int64, maxReservations int) *Budget {
	return &Budget{parent: b, limit: bytes, maxReservations: maxReservations}
}

func chunkBytesFor(child, parent *Budget) int64 {
	if parent.limit < budgetMinChunkParent || child.limit < budgetMinChunkChild {
		return 0
	}
	return budgetChunkBytes
}

func slotChunkFor(child, parent *Budget) int {
	if parent.maxReservations < budgetMinSlotChunkCap || child.maxReservations < budgetSlotChunk {
		return 0
	}
	return budgetSlotChunk
}

func (b *Budget) Usage() Usage {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.parent != nil || len(b.children) == 0 {
		return Usage{Limit: b.limit, Live: b.live, Peak: b.peak, Reservations: b.count}
	}
	live := b.live
	count := b.count
	for child := range b.children {
		child.mu.Lock()
		child.syncParentLiveLocked()
		live -= child.leased - child.live
		count -= child.leasedSlots - child.count
		child.mu.Unlock()
	}
	if live > b.peak {
		b.peak = live
	}
	return Usage{Limit: b.limit, Live: live, Peak: b.peak, Reservations: count}
}

func (b *Budget) reclaimLocked(exclude *Budget) {
	for child := range b.children {
		if child == exclude {
			continue
		}
		child.mu.Lock()
		child.syncParentLiveLocked()
		slackBytes := child.leased - child.live
		slackSlots := child.leasedSlots - child.count
		if slackBytes > 0 {
			child.leased -= slackBytes
			b.live -= slackBytes
		}
		if slackSlots > 0 {
			child.leasedSlots -= slackSlots
			b.count -= slackSlots
		}
		empty := child.leased == 0 && child.leasedSlots == 0
		child.mu.Unlock()
		if empty {
			delete(b.children, child)
		}
	}
}

func (b *Budget) leaseFromParentLocked(needBytes int64, needSlots int) error {
	parent := b.parent
	if parent.closed || b.closed {
		return ErrClosed
	}
	if needBytes > parent.limit-parent.live || needSlots > parent.maxReservations-parent.count {
		parent.reclaimLocked(b)
	}
	if needBytes > parent.limit-parent.live || needSlots > parent.maxReservations-parent.count {
		return resourceError("53200", "reserve query bytes", ErrBudget)
	}
	wantBytes := needBytes
	if needBytes > 0 {
		if chunk := chunkBytesFor(b, parent); chunk > 0 {
			headroom := min(b.limit-b.leased, parent.limit-parent.live)
			wantBytes = min(headroom, max(needBytes, chunk))
		}
	}
	wantSlots := needSlots
	if needSlots > 0 {
		if sChunk := slotChunkFor(b, parent); sChunk > 0 {
			slotHeadroom := min(b.maxReservations-b.leasedSlots, parent.maxReservations-parent.count)
			wantSlots = min(slotHeadroom, max(needSlots, sChunk))
		}
	}
	if wantBytes > 0 || wantSlots > 0 {
		parent.live += wantBytes
		parent.count += wantSlots
		b.leased += wantBytes
		b.leasedSlots += wantSlots
		if parent.children == nil {
			parent.children = make(map[*Budget]struct{})
		}
		parent.children[b] = struct{}{}
	}
	return nil
}

func (b *Budget) syncParentLiveLocked() {
	parent := b.parent
	parent.syncedLive += b.live - b.syncedLive
	b.syncedLive = b.live
	parent.peak = max(parent.peak, parent.syncedLive, b.peak)
}

func (b *Budget) returnExcessLease() {
	parent := b.parent
	if parent == nil {
		return
	}
	parent.mu.Lock()
	b.mu.Lock()
	b.syncParentLiveLocked()
	var keepBytes int64
	var keepSlots int
	if b.count > 0 && !b.closed {
		keepBytes = chunkBytesFor(b, parent)
		keepSlots = slotChunkFor(b, parent)
	}
	if slackBytes := b.leased - b.live; slackBytes > keepBytes {
		ret := slackBytes - keepBytes
		b.leased -= ret
		parent.live -= ret
	}
	if slackSlots := b.leasedSlots - b.count; slackSlots > keepSlots {
		ret := slackSlots - keepSlots
		b.leasedSlots -= ret
		parent.count -= ret
	}
	if b.leased == 0 && b.leasedSlots == 0 {
		delete(parent.children, b)
	}
	b.mu.Unlock()
	parent.mu.Unlock()
}

func (b *Budget) TryReserve(bytes int64) (*Reservation, error) {
	if bytes <= 0 {
		return nil, fmt.Errorf("%w: reservation must be positive", ErrInvalidConfig)
	}
	return b.reserve(bytes)
}

func (b *Budget) reserve(bytes int64) (*Reservation, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrClosed
	}
	if b.parent == nil && len(b.children) > 0 && (bytes > b.limit-b.live || b.count == b.maxReservations) {
		b.reclaimLocked(nil)
	}
	if bytes > b.limit-b.live || b.count == b.maxReservations {
		b.mu.Unlock()
		return nil, resourceError("53200", "reserve query bytes", ErrBudget)
	}
	if b.parent == nil || (bytes <= b.leased-b.live && b.count < b.leasedSlots) {
		b.live += bytes
		if b.parent == nil {
			b.syncedLive += bytes
			b.peak = max(b.peak, b.syncedLive)
		} else {
			b.peak = max(b.peak, b.live)
		}
		b.count++
		r := &Reservation{budget: b, bytes: bytes, next: b.head}
		if b.head != nil {
			b.head.previous = r
		}
		b.head = r
		b.mu.Unlock()
		return r, nil
	}
	b.mu.Unlock()

	parent := b.parent
	parent.mu.Lock()
	defer parent.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if parent.closed || b.closed {
		return nil, ErrClosed
	}
	if bytes > b.limit-b.live || b.count == b.maxReservations {
		return nil, resourceError("53200", "reserve query bytes", ErrBudget)
	}
	var needBytes int64
	if bytes > b.leased-b.live {
		needBytes = bytes - (b.leased - b.live)
	}
	var needSlots int
	if b.count >= b.leasedSlots {
		needSlots = (b.count + 1) - b.leasedSlots
	}
	if err := b.leaseFromParentLocked(needBytes, needSlots); err != nil {
		return nil, err
	}
	b.live += bytes
	b.peak = max(b.peak, b.live)
	b.count++
	b.syncParentLiveLocked()
	r := &Reservation{budget: b, bytes: bytes, next: b.head}
	if b.head != nil {
		b.head.previous = r
	}
	b.head = r
	return r, nil
}

// Reservation owns one accounting claim. Resize and Release are concurrent-safe;
// Release is idempotent. It does not free memory allocated by its caller.
type Reservation struct {
	budget   *Budget
	bytes    int64
	previous *Reservation
	next     *Reservation
	released bool
}

func (r *Reservation) Bytes() int64 {
	r.budget.mu.Lock()
	defer r.budget.mu.Unlock()
	return r.bytes
}

func (r *Reservation) Resize(bytes int64) error {
	if bytes < 0 {
		return fmt.Errorf("%w: negative reservation", ErrInvalidConfig)
	}
	b := r.budget
	b.mu.Lock()
	if r.released || b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	if bytes <= r.bytes {
		shrink := r.bytes - bytes
		b.live -= shrink
		if b.parent == nil {
			b.syncedLive -= shrink
		}
		r.bytes = bytes
		needShrink := b.parent != nil && b.leased-b.live >= 2*budgetChunkBytes
		b.mu.Unlock()
		if needShrink {
			b.returnExcessLease()
		}
		return nil
	}
	delta := bytes - r.bytes
	if b.parent == nil && len(b.children) > 0 && delta > b.limit-b.live {
		b.reclaimLocked(nil)
	}
	if delta > b.limit-b.live {
		b.mu.Unlock()
		return resourceError("53200", "reserve query bytes", ErrBudget)
	}
	if b.parent == nil || delta <= b.leased-b.live {
		b.live += delta
		if b.parent == nil {
			b.syncedLive += delta
			b.peak = max(b.peak, b.syncedLive)
		} else {
			b.peak = max(b.peak, b.live)
		}
		r.bytes = bytes
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	parent := b.parent
	parent.mu.Lock()
	defer parent.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.released || b.closed || parent.closed {
		return ErrClosed
	}
	if bytes <= r.bytes {
		b.live -= r.bytes - bytes
		r.bytes = bytes
		b.syncParentLiveLocked()
		return nil
	}
	delta = bytes - r.bytes
	if delta > b.limit-b.live {
		return resourceError("53200", "reserve query bytes", ErrBudget)
	}
	if delta > b.leased-b.live {
		needBytes := delta - (b.leased - b.live)
		if err := b.leaseFromParentLocked(needBytes, 0); err != nil {
			return err
		}
	}
	b.live += delta
	b.peak = max(b.peak, b.live)
	r.bytes = bytes
	b.syncParentLiveLocked()
	return nil
}

// GrowUpTo reserves available headroom across every ancestor without waiting.
// It returns the admitted increase, not the resulting total reservation size.
func (r *Reservation) GrowUpTo(maximum int64) (int64, error) {
	if maximum < 0 {
		return 0, fmt.Errorf("%w: negative reservation growth", ErrInvalidConfig)
	}
	b := r.budget
	if b.parent == nil {
		b.mu.Lock()
		defer b.mu.Unlock()
		if r.released || b.closed {
			return 0, ErrClosed
		}
		if len(b.children) > 0 && maximum > b.limit-b.live {
			b.reclaimLocked(nil)
		}
		growth := min(maximum, b.limit-b.live)
		b.live += growth
		b.syncedLive += growth
		b.peak = max(b.peak, b.syncedLive)
		r.bytes += growth
		return growth, nil
	}
	parent := b.parent
	parent.mu.Lock()
	defer parent.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.released || b.closed || parent.closed {
		return 0, ErrClosed
	}
	want := min(maximum, b.limit-b.live)
	localSlack := b.leased - b.live
	var growth int64
	if want <= localSlack {
		growth = want
	} else {
		needFromParent := want - localSlack
		if needFromParent > parent.limit-parent.live {
			parent.reclaimLocked(b)
		}
		extra := min(needFromParent, parent.limit-parent.live)
		if extra > 0 {
			parent.live += extra
			b.leased += extra
			if parent.children == nil {
				parent.children = make(map[*Budget]struct{})
			}
			parent.children[b] = struct{}{}
		}
		growth = localSlack + extra
	}
	b.live += growth
	b.peak = max(b.peak, b.live)
	r.bytes += growth
	b.syncParentLiveLocked()
	return growth, nil
}

func (r *Reservation) Release() {
	b := r.budget
	b.mu.Lock()
	if r.released {
		b.mu.Unlock()
		return
	}
	r.releaseLocked()
	needSync := b.parent != nil && (b.count == 0 || b.leased-b.live >= 2*budgetChunkBytes || b.leasedSlots-b.count >= 2*budgetSlotChunk)
	b.mu.Unlock()
	if needSync {
		b.returnExcessLease()
	}
}

func (r *Reservation) releaseLocked() {
	if r.released {
		return
	}
	r.budget.live -= r.bytes
	if r.budget.parent == nil {
		r.budget.syncedLive -= r.bytes
	}
	r.budget.count--
	if r.previous == nil {
		r.budget.head = r.next
	} else {
		r.previous.next = r.next
	}
	if r.next != nil {
		r.next.previous = r.previous
	}
	r.bytes, r.previous, r.next, r.released = 0, nil, nil, true
}

func (b *Budget) close() {
	if b.parent != nil {
		parent := b.parent
		parent.mu.Lock()
		b.mu.Lock()
		b.closed = true
		for b.head != nil {
			b.head.releaseLocked()
		}
		b.syncParentLiveLocked()
		parent.live -= b.leased
		parent.count -= b.leasedSlots
		b.leased = 0
		b.leasedSlots = 0
		delete(parent.children, b)
		b.mu.Unlock()
		parent.mu.Unlock()
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for b.head != nil {
		b.head.releaseLocked()
	}
	for child := range b.children {
		child.mu.Lock()
		child.closed = true
		for child.head != nil {
			child.head.releaseLocked()
		}
		child.syncParentLiveLocked()
		b.live -= child.leased
		b.count -= child.leasedSlots
		child.leased = 0
		child.leasedSlots = 0
		child.mu.Unlock()
		delete(b.children, child)
	}
}
