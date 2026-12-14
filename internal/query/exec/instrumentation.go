package exec

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	exmodify "github.com/gosuda/supersql-alpha/internal/query/exec/modify"
	"github.com/gosuda/supersql-alpha/internal/query/physical"
)

// MeasuredCount distinguishes a measured zero from an unavailable metric.
type MeasuredCount struct {
	Value uint64
	Known bool
}

// StorageObservation reports physical source work attributed to one plan node.
type StorageObservation struct {
	ReadBytes    MeasuredCount
	DecodedBytes MeasuredCount
	BlocksRead   MeasuredCount
	BlocksPruned MeasuredCount
	RangesPruned MeasuredCount
}

// NodeObservation is an immutable snapshot of one physical node invocation set.
type NodeObservation struct {
	Node        physical.NodeID
	Rows        uint64
	Batches     uint64
	Loops       uint64
	Nanoseconds MeasuredCount
	Storage     StorageObservation
}

// bufferBlockBytes is the logical block size (8 KiB) used to convert spill byte
// counts into PostgreSQL-compatible temporary buffer block counts.
const bufferBlockBytes uint64 = 8192

func bytesToBufferBlocks(bytes uint64) uint64 {
	if bytes == 0 {
		return 0
	}
	return (bytes + bufferBlockBytes - 1) / bufferBlockBytes
}

// BufferStats reports buffer/block cache and temporary spill I/O statistics
// accumulated during a single query execution.
type BufferStats struct {
	SharedHitBlocks   uint64
	SharedReadBlocks  uint64
	TempReadBlocks    uint64
	TempWrittenBlocks uint64
	TempReadBytes     uint64
	TempWrittenBytes  uint64
}

// BufferCacheStatsProvider is an optional interface implemented by storage
// backends to report cumulative server-wide block cache hit and miss counts.
// Per-query EXPLAIN (ANALYZE, BUFFERS) metrics are attributed from
// storage.ScanObservation counters rather than global cache deltas.
type BufferCacheStatsProvider interface {
	BlockCacheStats() (hits, misses uint64)
}

// Observation is an immutable execution-wide measurement snapshot.
type Observation struct {
	Nodes          []NodeObservation
	ExecutionNanos uint64
	LockWaitNanos  MeasuredCount
	Resources      runtime.QueryUsage
	ResourcesKnown bool
	Buffers        BufferStats
}

type measuredCounter struct {
	value atomic.Uint64
	known atomic.Bool
}

func (c *measuredCounter) add(value uint64, known bool) {
	if !known {
		return
	}
	c.known.Store(true)
	c.value.Add(value)
}

func (c *measuredCounter) snapshot() MeasuredCount {
	return MeasuredCount{Value: c.value.Load(), Known: c.known.Load()}
}

type nodeCounters struct {
	rows, batches, loops                   atomic.Uint64
	nanos                                  measuredCounter
	readBytes, decodedBytes                measuredCounter
	blocksRead, blocksPruned, rangesPruned measuredCounter
	cacheHits, cacheMisses                 atomic.Uint64
}

func (n *nodeCounters) ObserveScan(observation storage.ScanObservation) {
	n.readBytes.add(observation.ReadBytes.Value, observation.ReadBytes.Known)
	n.decodedBytes.add(observation.DecodedBytes.Value, observation.DecodedBytes.Known)
	n.blocksRead.add(observation.BlocksRead.Value, observation.BlocksRead.Known)
	n.blocksPruned.add(observation.BlocksPruned.Value, observation.BlocksPruned.Known)
	n.rangesPruned.add(observation.RangesPruned.Value, observation.RangesPruned.Known)
	if observation.CacheHits != 0 {
		n.cacheHits.Add(observation.CacheHits)
	}
	if observation.CacheMisses != 0 {
		n.cacheMisses.Add(observation.CacheMisses)
	}
}

// Instrumentation is owned by one execution invocation. It can be attached as
// both an executor observer and a lock-wait observer.
type Instrumentation struct {
	mu             sync.Mutex
	nodes          []nodeCounters
	started        time.Time
	executionNanos uint64
	finished       bool
	usage          runtime.QueryUsage
	usageKnown     bool
	buffers        BufferStats
	lockWaitNanos  atomic.Uint64
	timing         bool
}

// NewInstrumentation enables per-invocation counters. When timing is false,
// node calls avoid clock reads and node durations remain unknown.
func NewInstrumentation(timing bool) *Instrumentation { return &Instrumentation{timing: timing} }

func (i *Instrumentation) bind(plan *physical.Plan) error {
	if i == nil || plan == nil {
		return ErrInvalid
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	count := plan.NodeCount()
	if i.nodes != nil {
		if len(i.nodes) != int(count)+1 {
			return ErrInvalid
		}
		return nil
	}
	i.nodes = make([]nodeCounters, int(count)+1)
	i.started = time.Now()
	return nil
}

func (i *Instrumentation) ObserveLockWait(wait time.Duration) {
	if i == nil || wait <= 0 {
		return
	}
	i.lockWaitNanos.Add(uint64(wait))
}

func (i *Instrumentation) observeUsage(usage runtime.QueryUsage) {
	if i == nil {
		return
	}
	i.mu.Lock()
	if !i.usageKnown {
		i.usage = usage
		i.usageKnown = true
		if usage.Spill.Peak > 0 {
			written := uint64(usage.Spill.Peak)
			i.buffers.TempWrittenBytes = written
			i.buffers.TempWrittenBlocks = bytesToBufferBlocks(written)
			if usage.PeakReaders > 0 {
				i.buffers.TempReadBytes = written
				i.buffers.TempReadBlocks = bytesToBufferBlocks(written)
			}
		}
	}
	i.mu.Unlock()
}

func (i *Instrumentation) finish() {
	if i == nil {
		return
	}
	i.mu.Lock()
	if !i.finished {
		i.finished = true
		if !i.started.IsZero() {
			i.executionNanos = uint64(time.Since(i.started))
		}
	}
	i.mu.Unlock()
}

func (i *Instrumentation) Snapshot() Observation {
	if i == nil {
		return Observation{}
	}
	i.mu.Lock()
	result := Observation{
		ExecutionNanos: i.executionNanos,
		LockWaitNanos:  MeasuredCount{Value: i.lockWaitNanos.Load(), Known: true},
		Resources:      i.usage,
		ResourcesKnown: i.usageKnown,
		Buffers:        i.buffers,
	}
	nodes := i.nodes
	result.Nodes = make([]NodeObservation, max(0, len(nodes)-1))

	i.mu.Unlock()
	var scanCacheHits, scanSharedReads uint64
	for index := 1; index < len(nodes); index++ {
		counters := &nodes[index]
		blocksRead := counters.blocksRead.snapshot()
		var nodeBlocksRead uint64
		if blocksRead.Known {
			nodeBlocksRead = blocksRead.Value
		}
		scanCacheHits += counters.cacheHits.Load()
		scanSharedReads += max(counters.cacheMisses.Load(), nodeBlocksRead)
		result.Nodes[index-1] = NodeObservation{
			Node:        physical.NodeID(index),
			Rows:        counters.rows.Load(),
			Batches:     counters.batches.Load(),
			Loops:       counters.loops.Load(),
			Nanoseconds: counters.nanos.snapshot(),
			Storage: StorageObservation{
				ReadBytes:    counters.readBytes.snapshot(),
				DecodedBytes: counters.decodedBytes.snapshot(),
				BlocksRead:   blocksRead,
				BlocksPruned: counters.blocksPruned.snapshot(),
				RangesPruned: counters.rangesPruned.snapshot(),
			},
		}
	}
	result.Buffers.SharedHitBlocks = scanCacheHits
	result.Buffers.SharedReadBlocks = scanSharedReads
	return result
}
func (i *Instrumentation) withNode(ctx context.Context, node physical.NodeID) context.Context {
	if i == nil || node == 0 || int(node) >= len(i.nodes) {
		return ctx
	}
	return storage.WithScanObserver(ctx, &i.nodes[node])
}

type cursorObservation struct {
	source storage.BatchCursor
	node   *nodeCounters
	scan   bool
	begun  bool
	timing bool
	rows   uint64
}

func (c *cursorObservation) begin() {
	if !c.begun {
		c.begun = true
		c.node.loops.Add(1)
	}
}

func (c *cursorObservation) Next(ctx context.Context, out *columnar.Batch) error {
	c.begin()
	if c.scan {
		ctx = storage.WithScanObserver(ctx, c)
	}
	var started time.Time
	if c.timing {
		started = time.Now()
	}
	err := c.source.Next(ctx, out)
	if c.timing {
		c.node.nanos.add(uint64(time.Since(started)), true)
	}
	if err == nil {
		rows := uint64(out.Rows())
		c.node.rows.Add(rows)
		if rows != 0 {
			c.node.batches.Add(1)
		}
		c.rows += rows
	}
	return err
}

func (c *cursorObservation) Close() error { return c.source.Close() }
func (c *cursorObservation) SampleUnit(lane uint32) (uint64, bool) {
	source, ok := c.source.(storage.SamplingCursor)
	if !ok {
		return 0, false
	}
	return source.SampleUnit(lane)
}

func (c *cursorObservation) ObserveScan(observation storage.ScanObservation) {
	c.node.ObserveScan(observation)
}

type partitionedObservation struct {
	*cursorObservation
	partitioned partitionedCursor
}

func (c *partitionedObservation) partition() uint32 { return c.partitioned.partition() }

type orderedPartitionObservation struct {
	*partitionedObservation
	ordered globallyOrderedPartitions
}

func (c *orderedPartitionObservation) globallyOrdered() bool { return c.ordered.globallyOrdered() }

type modifyObservation struct {
	*cursorObservation
	modify exmodify.Cursor
}

func (c *modifyObservation) Complete(ctx context.Context) error {
	c.begin()
	var started time.Time
	if c.timing {
		started = time.Now()
	}
	err := c.modify.Complete(ctx)
	if c.timing {
		c.node.nanos.add(uint64(time.Since(started)), true)
	}
	if err == nil {
		affected := c.modify.RowsAffected()
		if affected > c.rows {
			c.node.rows.Add(affected - c.rows)
		}
	}
	return err
}

func (c *modifyObservation) RowsAffected() uint64 { return c.modify.RowsAffected() }

func (i *Instrumentation) wrap(id physical.NodeID, algorithm physical.Algorithm, source storage.BatchCursor) storage.BatchCursor {
	if i == nil || source == nil || id == 0 || int(id) >= len(i.nodes) {
		return source
	}
	scan := algorithm == physical.TableScan || algorithm == physical.PrimaryKeyScan || algorithm == physical.SecondaryScan || algorithm == physical.LookupJoin
	base := &cursorObservation{source: source, node: &i.nodes[id], scan: scan, timing: i.timing}
	if modify, ok := source.(exmodify.Cursor); ok {
		return &modifyObservation{cursorObservation: base, modify: modify}
	}
	if ordered, ok := source.(globallyOrderedPartitions); ok {
		partitioned := &partitionedObservation{cursorObservation: base, partitioned: ordered}
		return &orderedPartitionObservation{partitionedObservation: partitioned, ordered: ordered}
	}
	if partitioned, ok := source.(partitionedCursor); ok {
		return &partitionedObservation{cursorObservation: base, partitioned: partitioned}
	}
	return base
}
