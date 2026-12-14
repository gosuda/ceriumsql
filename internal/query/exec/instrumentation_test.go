package exec

import (
	"context"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/query/physical"
)

func TestInstrumentationBufferStats(t *testing.T) {
	inst := NewInstrumentation(true)
	inst.nodes = make([]nodeCounters, 3)

	// Node 1 reports cached hits and cache misses matching physical reads.
	inst.nodes[1].ObserveScan(storage.ScanObservation{
		CacheHits:   10,
		CacheMisses: 2,
		BlocksRead:  storage.ObservationCount{Value: 2, Known: true},
	})
	// Node 2 reports cache hits plus uncached physical reads (BlocksRead > CacheMisses).
	inst.nodes[2].ObserveScan(storage.ScanObservation{
		CacheHits:   7,
		CacheMisses: 1,
		BlocksRead:  storage.ObservationCount{Value: 3, Known: true},
	})

	// Simulate temporary spill usage (20 KiB = 3 8-KiB blocks).
	inst.observeUsage(runtime.QueryUsage{
		Spill:       runtime.Usage{Peak: 20480},
		PeakFiles:   1,
		PeakReaders: 1,
	})
	inst.finish()

	obs := inst.Snapshot()
	if obs.Buffers.SharedHitBlocks != 17 {
		t.Fatalf("SharedHitBlocks = %d, want 17", obs.Buffers.SharedHitBlocks)
	}
	if obs.Buffers.SharedReadBlocks != 5 {
		t.Fatalf("SharedReadBlocks = %d, want 5", obs.Buffers.SharedReadBlocks)
	}
	if obs.Buffers.TempWrittenBytes != 20480 || obs.Buffers.TempWrittenBlocks != 3 {
		t.Fatalf("TempWritten = %d bytes / %d blocks, want 20480 / 3", obs.Buffers.TempWrittenBytes, obs.Buffers.TempWrittenBlocks)
	}
	if obs.Buffers.TempReadBytes != 20480 || obs.Buffers.TempReadBlocks != 3 {
		t.Fatalf("TempRead = %d bytes / %d blocks, want 20480 / 3", obs.Buffers.TempReadBytes, obs.Buffers.TempReadBlocks)
	}
}

type observingStubCursor struct {
	obs storage.ScanObservation
}

func (c *observingStubCursor) Next(ctx context.Context, _ *columnar.Batch) error {
	if observer := storage.ScanObserverFromContext(ctx); observer != nil {
		observer.ObserveScan(c.obs)
	}
	return nil
}

func (c *observingStubCursor) Close() error { return nil }

func TestInstrumentationPerQueryScanObservationIsolation(t *testing.T) {
	// Two concurrent queries with independent Instrumentation instances must
	// attribute CacheHits and CacheMisses strictly to their own ScanObservations.
	queryA := NewInstrumentation(false)
	queryA.nodes = make([]nodeCounters, 2)
	queryB := NewInstrumentation(false)
	queryB.nodes = make([]nodeCounters, 2)

	cursorA := queryA.wrap(1, physical.TableScan, &observingStubCursor{
		obs: storage.ScanObservation{
			CacheHits:   3,
			CacheMisses: 1,
			BlocksRead:  storage.ObservationCount{Value: 1, Known: true},
		},
	})
	cursorB := queryB.wrap(1, physical.TableScan, &observingStubCursor{
		obs: storage.ScanObservation{
			CacheHits:   99,
			CacheMisses: 42,
		},
	})

	var batch columnar.Batch
	if err := cursorA.Next(t.Context(), &batch); err != nil {
		t.Fatalf("cursorA.Next: %v", err)
	}
	if err := cursorB.Next(t.Context(), &batch); err != nil {
		t.Fatalf("cursorB.Next: %v", err)
	}
	queryA.finish()
	queryB.finish()

	obsA := queryA.Snapshot()
	if obsA.Buffers.SharedHitBlocks != 3 || obsA.Buffers.SharedReadBlocks != 1 {
		t.Fatalf("queryA buffers = %+v, want hit=3 read=1", obsA.Buffers)
	}
	obsB := queryB.Snapshot()
	if obsB.Buffers.SharedHitBlocks != 99 || obsB.Buffers.SharedReadBlocks != 42 {
		t.Fatalf("queryB buffers = %+v, want hit=99 read=42", obsB.Buffers)
	}
}
