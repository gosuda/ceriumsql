package locks

import (
	"errors"
	"math"
	"slices"
	"sync"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/model"
)

var (
	ErrDeadlockDetected = &model.Error{Code: "40P01", Message: "deadlock detected"}
	errWaitGraphConfig  = errors.New("invalid lock wait graph limits")
	errWaitGraphOwner   = errors.New("invalid lock wait owner")
	errWaitGraphLimit   = &model.Error{Code: "53200", Message: "lock wait graph capacity exceeded"}
)

type WaitOwner uint64

type WaitGraphLimits struct {
	MaxOwners int
	MaxEdges  int
	MaxBytes  uint64
}

func DefaultWaitGraphLimits() WaitGraphLimits {
	return WaitGraphLimits{MaxOwners: 4096, MaxEdges: 1 << 16, MaxBytes: 4 << 20}
}

type waitEdges struct {
	blockers []WaitOwner
	bytes    uint64
}

// WaitGraph coordinates waits owned by otherwise independent lock registries.
// A caller registers only while blocked and must EndWait before returning.
type WaitGraph struct {
	mu         sync.Mutex
	limits     WaitGraphLimits
	waits      map[WaitOwner]waitEdges
	visited    map[WaitOwner]uint64
	visitEpoch uint64
	edges      int
	usedBytes  uint64
}

func NewWaitGraph(limits WaitGraphLimits) (*WaitGraph, error) {
	if limits.MaxOwners <= 0 || limits.MaxEdges <= 0 || limits.MaxBytes < uint64(unsafe.Sizeof(waitEdges{})) {
		return nil, errWaitGraphConfig
	}
	return &WaitGraph{limits: limits, waits: make(map[WaitOwner]waitEdges)}, nil
}

func (graph *WaitGraph) BeginWait(waiter WaitOwner, blockers []WaitOwner) error {
	if graph == nil || waiter == 0 {
		return nil
	}
	var stack [8]WaitOwner
	var normalized []WaitOwner
	onStack := len(blockers) <= len(stack)
	if onStack {
		normalized = append(stack[:0], blockers...)
	} else {
		normalized = slices.Clone(blockers)
	}
	slices.Sort(normalized)
	normalized = slices.Compact(normalized)
	normalized = slices.DeleteFunc(normalized, func(blocker WaitOwner) bool { return blocker == 0 || blocker == waiter })
	if len(normalized) == 0 {
		graph.EndWait(waiter)
		return nil
	}
	graph.mu.Lock()
	defer graph.mu.Unlock()
	prior, existed := graph.waits[waiter]
	if existed && slices.Equal(prior.blockers, normalized) {
		return nil
	}
	owners := len(graph.waits)
	if !existed {
		owners++
	}
	edges := graph.edges - len(prior.blockers) + len(normalized)
	bytes := uint64(unsafe.Sizeof(waitEdges{})) + uint64(len(normalized))*uint64(unsafe.Sizeof(WaitOwner(0)))
	used := graph.usedBytes - prior.bytes + bytes
	if owners > graph.limits.MaxOwners || edges > graph.limits.MaxEdges || used > graph.limits.MaxBytes {
		return errWaitGraphLimit
	}
	maxVisited := 64
	if graph.limits.MaxOwners > 32 {
		if graph.limits.MaxOwners > math.MaxInt/2 {
			maxVisited = math.MaxInt
		} else {
			maxVisited = graph.limits.MaxOwners * 2
		}
	}
	if graph.visited == nil || len(graph.visited) > maxVisited {
		graph.visited = make(map[WaitOwner]uint64, owners)
		graph.visitEpoch = 1
	} else {
		graph.visitEpoch++
		if graph.visitEpoch == 0 {
			clear(graph.visited)
			graph.visitEpoch = 1
		}
	}
	if graph.reaches(waiter, waiter, normalized, graph.visitEpoch) {
		return ErrDeadlockDetected
	}
	owned := normalized
	if onStack {
		owned = slices.Clone(normalized)
	}
	graph.waits[waiter] = waitEdges{blockers: owned, bytes: bytes}
	graph.edges, graph.usedBytes = edges, used
	return nil
}

func (graph *WaitGraph) reaches(current, target WaitOwner, proposed []WaitOwner, epoch uint64) bool {
	var blockers []WaitOwner
	if current == target {
		blockers = proposed
	} else {
		edges, ok := graph.waits[current]
		if !ok {
			return false
		}
		blockers = edges.blockers
	}
	if graph.visited[current] == epoch {
		return false
	}
	graph.visited[current] = epoch
	for _, blocker := range blockers {
		if blocker == target || graph.reaches(blocker, target, proposed, epoch) {
			return true
		}
	}
	return false
}

func (graph *WaitGraph) EndWait(waiter WaitOwner) {
	if graph == nil || waiter == 0 {
		return
	}
	graph.mu.Lock()
	defer graph.mu.Unlock()
	prior, exists := graph.waits[waiter]
	if !exists {
		return
	}
	delete(graph.waits, waiter)
	graph.edges -= len(prior.blockers)
	graph.usedBytes -= prior.bytes
	if len(graph.waits) == 0 && len(graph.visited) > 0 {
		graph.visited = nil
	}
}
