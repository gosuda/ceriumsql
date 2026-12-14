package runtime

// Constrain lowers invocation caps without weakening the host or shared budgets.
// It must run before allocating invocation state. Zero spill bytes forbids spill.
func (q *Query) Constrain(workBytes, spillBytes int64) error {
	if workBytes <= 0 || spillBytes < 0 {
		return ErrInvalidConfig
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrClosed
	}
	if q.work.parent != nil {
		q.work.parent.mu.Lock()
		defer q.work.parent.mu.Unlock()
	}
	q.work.mu.Lock()
	defer q.work.mu.Unlock()
	q.spill.mu.Lock()
	defer q.spill.mu.Unlock()
	if q.work.live > workBytes || q.spill.live > spillBytes {
		return resourceError("53200", "apply session resource limits", ErrBudget)
	}
	q.work.limit = min(q.work.limit, workBytes)
	if q.work.parent != nil {
		q.work.syncParentLiveLocked()
		maxLease := q.work.limit
		if chunkBytesFor(q.work, q.work.parent) == 0 {
			maxLease = q.work.live
		}
		if q.work.leased > maxLease {
			excess := q.work.leased - maxLease
			q.work.leased -= excess
			q.work.parent.live -= excess
		}
		if q.work.leased == 0 && q.work.leasedSlots == 0 {
			delete(q.work.parent.children, q.work)
		}
	}
	q.spill.limit = min(q.spill.limit, spillBytes)
	return nil
}
