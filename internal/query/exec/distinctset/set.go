// Package distinctset implements SQL not-distinct membership with indexed spill runs.
package distinctset

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/zeebo/xxh3"
)

const (
	initialEntryCap = 64
	initialArenaCap = 4096
)

// Limits are positive except MemoryBytes, which may be zero for direct spill.
// MemoryBytes includes resident key bytes and their compact index. WorkBytes
// includes that memory, encoder scratch, merge buffers and run metadata.
// MaxLevels bounds binary merge levels; at most MaxLevels+2 files coexist.
// Query and Encoder are borrowed through Close; Layouts is copied into key types.
type Options struct {
	Query       *runtime.Query
	Layouts     []model.TypeLayout
	Encoder     storage.KeyEncoder
	MemoryBytes uint64
	WorkBytes   uint64
	MaxKeyBytes uint64
	MaxKeys     uint64
	MaxLevels   int
}

type entry struct {
	offset uint64
	length uint64
}

// Set calls must be serialized, including Close. Insert and Contains errors
// fence the set and release its resources; failed operations cannot be retried.
type Set struct {
	query       *runtime.Query
	encoder     storage.KeyEncoder
	ctx         context.Context
	layout      []storage.KeyColumn
	claim       columnar.Allocation
	baseClaim   uint64
	maxClaim    uint64
	claimed     uint64
	memoryBytes uint64
	maxKey      uint64
	maxKeys     uint64
	count       uint64
	arena       []byte
	entries     []entry
	slots       []uint32
	levels      []run
	left        []byte
	right       []byte
	failed      error
	closed      bool
	closeErr    error
}

func resource(message string) error {
	return &model.Error{Code: "53200", Message: message, Cause: runtime.ErrBudget}
}

func New(ctx context.Context, options Options) (*Set, error) {
	missing := options.Query == nil || options.Encoder == nil
	invalidBytes := options.WorkBytes == 0 || options.MaxKeyBytes == 0
	invalidIndex := options.MaxKeys == 0 || options.MaxLevels < 1
	if missing || invalidBytes || invalidIndex {
		return nil, runtime.ErrInvalidConfig
	}
	for _, size := range []uint64{options.MemoryBytes, options.WorkBytes, options.MaxKeyBytes, options.MaxKeys, uint64(options.MaxLevels), uint64(len(options.Layouts))} {
		if size > uint64(math.MaxInt)/1024 {
			return nil, runtime.ErrInvalidConfig
		}
	}
	if err := errors.Join(context.Cause(ctx), context.Cause(options.Query.Context())); err != nil {
		return nil, err
	}
	// Encoder numeric preparation, its owned result, and two merge heads coexist.
	// Per-column allowance covers the encoder's numeric descriptors and growth.
	baseWork := uint64(unsafe.Sizeof(Set{})) + 4096 + options.MaxKeyBytes*4 + uint64(options.MaxLevels+2)*(uint64(unsafe.Sizeof(run{}))+512) + uint64(len(options.Layouts))*(uint64(unsafe.Sizeof(storage.KeyColumn{}))+256)
	// The shared numeric codec admits up to 32768 digits before key-size
	// checking, including exponent expansion of short input strings.
	for _, layout := range options.Layouts {
		if layout.Type.Storage == model.TypeNumeric {
			baseWork += 1 << 20
			break
		}
	}
	work := baseWork + options.MemoryBytes
	if work > options.WorkBytes {
		return nil, resource("admit recursive distinct workspace")
	}
	var keyBytes uint64
	for _, layout := range options.Layouts {
		key := [1]storage.KeyColumn{{Type: layout.Type, Children: layout.Children}}
		used, err := storage.KeyLayoutBytes(ctx, key[:], options.WorkBytes-work)
		if err != nil {
			return nil, err
		}
		work += used
		baseWork += used
		keyBytes += used
	}
	claim, err := options.Query.Allocator(runtime.WorkMemory).Reserve(baseWork)
	if err != nil {
		return nil, err
	}
	s := &Set{
		query:       options.Query,
		encoder:     options.Encoder,
		ctx:         ctx,
		claim:       claim,
		baseClaim:   baseWork,
		maxClaim:    work,
		claimed:     baseWork,
		memoryBytes: options.MemoryBytes,
		maxKey:      options.MaxKeyBytes,
		maxKeys:     options.MaxKeys,
	}
	s.layout = make([]storage.KeyColumn, len(options.Layouts))
	for i, layout := range options.Layouts {
		s.layout[i] = storage.KeyColumn{ColumnID: model.ColumnID(i + 1), Type: layout.Type, Children: layout.Children, NullsFirst: true}
	}
	s.layout, _, err = storage.CopyKeyLayout(ctx, s.layout, keyBytes)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	if _, err := s.encoder.EncodePrefix(ctx, s.layout, nil, s.maxKey); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	s.levels = make([]run, options.MaxLevels)
	return s, nil
}

func (s *Set) check(ctx context.Context) error {
	if s.failed != nil {
		return s.failed
	}
	if s.closed {
		return runtime.ErrClosed
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := context.Cause(s.ctx); err != nil {
		return err
	}
	return context.Cause(s.query.Context())
}

func (s *Set) ensureLeftBuffer() {
	if s.left == nil {
		s.left = make([]byte, int(s.maxKey))
	}
}

func (s *Set) ensureMergeBuffers() {
	s.ensureLeftBuffer()
	if s.right == nil {
		s.right = make([]byte, int(s.maxKey))
	}
}

func (s *Set) key(e entry) []byte {
	return s.arena[e.offset : e.offset+e.length]
}

func nextPowerOfTwo(n uint64) uint64 {
	if n <= 2 {
		return 2
	}
	p := uint64(2)
	for p < n {
		if p > uint64(math.MaxInt)/2 {
			return 0
		}
		p <<= 1
	}
	return p
}

func (s *Set) canFitResident(entryCount, arenaBytes uint64) (minSlots uint64, ok bool) {
	if s.memoryBytes == 0 || entryCount == 0 || entryCount > math.MaxInt32 {
		return 0, false
	}
	entrySize := uint64(unsafe.Sizeof(entry{}))
	slotSize := uint64(unsafe.Sizeof(uint32(0)))
	minSlots = nextPowerOfTwo(entryCount * 2)
	if minSlots == 0 || minSlots > uint64(math.MaxInt)/slotSize {
		return 0, false
	}
	if entryCount > s.memoryBytes/entrySize {
		return 0, false
	}
	entriesBytes := entryCount * entrySize
	slotsBytes := minSlots * slotSize
	if slotsBytes > s.memoryBytes-entriesBytes {
		return 0, false
	}
	if arenaBytes > s.memoryBytes-entriesBytes-slotsBytes {
		return 0, false
	}
	return minSlots, true
}

func (s *Set) residentLookup(ctx context.Context, key []byte, hash uint64) (bool, error) {
	if len(s.slots) == 0 {
		return false, nil
	}
	mask := uint64(len(s.slots) - 1)
	pos := hash & mask
	for probes := 0; ; probes++ {
		if probes&0xff == 0 && probes != 0 {
			if err := s.check(ctx); err != nil {
				return false, err
			}
		}
		slot := s.slots[pos]
		if slot == 0 {
			return false, nil
		}
		if bytes.Equal(s.key(s.entries[slot-1]), key) {
			return true, nil
		}
		pos = (pos + 1) & mask
	}
}

func (s *Set) insertSlot(ctx context.Context, hash uint64, index int) error {
	mask := uint64(len(s.slots) - 1)
	pos := hash & mask
	for probes := 0; ; probes++ {
		if probes&0xff == 0 && probes != 0 {
			if err := s.check(ctx); err != nil {
				return err
			}
		}
		if s.slots[pos] == 0 {
			s.slots[pos] = uint32(index + 1)
			return nil
		}
		pos = (pos + 1) & mask
	}
}

func (s *Set) rehash(ctx context.Context, newSlots int) error {
	slots := make([]uint32, newSlots)
	mask := uint64(newSlots - 1)
	for i, e := range s.entries {
		if i&0x3ff == 0 {
			if err := s.check(ctx); err != nil {
				return err
			}
		}
		pos := xxh3.Hash(s.key(e)) & mask
		for slots[pos] != 0 {
			pos = (pos + 1) & mask
		}
		slots[pos] = uint32(i + 1)
	}
	s.slots = slots
	return nil
}

func (s *Set) resetResidentBuffers() {
	s.entries = nil
	s.arena = nil
	s.slots = nil
	if s.claimed > s.baseClaim {
		if err := s.claim.Resize(s.baseClaim); err == nil {
			s.claimed = s.baseClaim
		}
	}
}

// ensureResident prepares resident buffers so a key of keyLen bytes can be
// appended without exceeding MemoryBytes or WorkMemory. It returns false when
// the key should be spilled directly as a singleton run.
func (s *Set) ensureResident(ctx context.Context, keyLen uint64) (bool, error) {
	if s.memoryBytes == 0 {
		return false, nil
	}
	entrySize := uint64(unsafe.Sizeof(entry{}))
	slotSize := uint64(unsafe.Sizeof(uint32(0)))
	for attempt := 0; attempt < 3; attempt++ {
		needEntries := uint64(len(s.entries) + 1)
		needArena := uint64(len(s.arena)) + keyLen
		// Fast path: already fits in current allocated capacities.
		if needEntries <= uint64(cap(s.entries)) &&
			needEntries <= math.MaxInt32 &&
			needEntries*2 <= uint64(len(s.slots)) &&
			keyLen <= uint64(cap(s.arena)-len(s.arena)) {
			return true, nil
		}
		minSlots, fits := s.canFitResident(needEntries, needArena)
		if !fits {
			if len(s.entries) > 0 {
				if err := s.flush(ctx); err != nil {
					return false, err
				}
				continue
			}
			return false, nil
		}
		curEntryCap := uint64(cap(s.entries))
		curArenaCap := uint64(cap(s.arena))
		curSlots := uint64(len(s.slots))

		var newEntryCap, newArenaCap, newSlotLen uint64
		if curEntryCap == 0 && curArenaCap == 0 && curSlots == 0 {
			targetEntries := uint64(initialEntryCap)
			targetSlots := uint64(initialEntryCap * 2)
			targetArena := max(uint64(initialArenaCap), keyLen)
			targetBytes := targetEntries*entrySize + targetSlots*slotSize + targetArena
			if targetArena >= keyLen && targetBytes <= s.memoryBytes {
				newEntryCap, newSlotLen, newArenaCap = targetEntries, targetSlots, targetArena
			} else {
				newSlotLen = minSlots
				newEntryCap = needEntries
				newArenaCap = needArena
				rem := s.memoryBytes - (newEntryCap*entrySize + newSlotLen*slotSize + newArenaCap)
				if newSlotLen == 2 && rem >= 2*slotSize+entrySize {
					newSlotLen = 4
					newEntryCap = 2
					rem -= 2*slotSize + entrySize
				}
				newArenaCap += rem / 2
			}
		} else {
			newEntryCap = curEntryCap
			newArenaCap = curArenaCap
			newSlotLen = max(curSlots, minSlots)
			if needEntries > newEntryCap {
				newEntryCap = max(needEntries, curEntryCap*2)
			}
			if needArena > newArenaCap {
				newArenaCap = max(needArena, curArenaCap*2)
			}
			minEntryCap := max(curEntryCap, needEntries)
			minArenaCap := max(curArenaCap, needArena)
			minTotal := minEntryCap*entrySize + newSlotLen*slotSize + minArenaCap
			if minTotal > s.memoryBytes {
				if len(s.entries) > 0 {
					if err := s.flush(ctx); err != nil {
						return false, err
					}
					continue
				}
				s.resetResidentBuffers()
				continue
			}
			total := newEntryCap*entrySize + newSlotLen*slotSize + newArenaCap
			if total > s.memoryBytes {
				slack := s.memoryBytes - minTotal
				if newEntryCap > minEntryCap {
					wantExtra := (newEntryCap - minEntryCap) * entrySize
					share := slack
					if newArenaCap > minArenaCap {
						share = slack / 2
					}
					give := min(wantExtra, share)
					newEntryCap = minEntryCap + give/entrySize
					slack -= (newEntryCap - minEntryCap) * entrySize
				}
				if newArenaCap > minArenaCap {
					wantExtra := newArenaCap - minArenaCap
					give := min(wantExtra, slack)
					newArenaCap = minArenaCap + give
				}
			}
		}

		newTotal := newEntryCap*entrySize + newSlotLen*slotSize + newArenaCap
		needClaim := min(s.maxClaim, s.baseClaim+newTotal)
		if needClaim > s.claimed {
			if err := s.claim.Resize(needClaim); err != nil {
				if errors.Is(err, runtime.ErrBudget) {
					if len(s.entries) > 0 {
						if flushErr := s.flush(ctx); flushErr != nil {
							return false, flushErr
						}
						continue
					}
					return false, nil
				}
				return false, err
			}
			s.claimed = needClaim
		}
		if newEntryCap != curEntryCap {
			grown := make([]entry, len(s.entries), int(newEntryCap))
			copy(grown, s.entries)
			s.entries = grown
		}
		if newArenaCap != curArenaCap {
			grown := make([]byte, len(s.arena), int(newArenaCap))
			copy(grown, s.arena)
			s.arena = grown
		}
		if newSlotLen != curSlots {
			if err := s.rehash(ctx, int(newSlotLen)); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	return false, nil
}

// Insert borrows row only during this call. True means the complete typed row
// was first admitted; NULLs, NaNs and numeric scales follow Encoder equality.
func (s *Set) Insert(ctx context.Context, row []model.Value) (inserted bool, err error) {
	defer func() { err = s.finishOperation(err) }()
	key, hash, found, err := s.lookup(ctx, row)
	if err != nil || found {
		return false, err
	}
	if s.count == s.maxKeys {
		return false, resource("recursive distinct key count exceeds limit")
	}
	if err := s.check(ctx); err != nil {
		return false, err
	}
	resident, err := s.ensureResident(ctx, uint64(len(key)))
	if err != nil {
		return false, err
	}
	if !resident {
		r, err := s.newRun(ctx)
		if err != nil {
			return false, err
		}
		if err := s.appendKey(ctx, &r, key); err != nil {
			return false, errors.Join(err, r.close())
		}
		if err := s.seal(ctx, &r); err != nil {
			return false, errors.Join(err, r.close())
		}
		if err := s.install(ctx, r); err != nil {
			return false, err
		}
	} else {
		e := entry{offset: uint64(len(s.arena)), length: uint64(len(key))}
		s.arena = append(s.arena, key...)
		index := len(s.entries)
		s.entries = append(s.entries, e)
		if err := s.insertSlot(ctx, hash, index); err != nil {
			return false, err
		}
	}
	s.count++
	return true, nil
}

// Contains borrows row and never admits a new key. Like Insert, a failed
// operation fences the set and joins resource cleanup.
func (s *Set) Contains(ctx context.Context, row []model.Value) (found bool, err error) {
	defer func() { err = s.finishOperation(err) }()
	_, _, found, err = s.lookup(ctx, row)
	return found, err
}

func (s *Set) finishOperation(err error) error {
	if err != nil && !s.closed {
		err = errors.Join(err, s.Close())
		s.failed = err
	}
	return err
}

func (s *Set) lookup(ctx context.Context, row []model.Value) ([]byte, uint64, bool, error) {
	if err := s.check(ctx); err != nil {
		return nil, 0, false, err
	}
	if len(row) != len(s.layout) {
		return nil, 0, false, columnar.ErrValueLayout
	}
	key, err := s.encoder.EncodePrefix(ctx, s.layout, row, s.maxKey)
	if err != nil {
		return nil, 0, false, err
	}
	if uint64(len(key)) > s.maxKey || uint64(cap(key)) > s.maxKey {
		return nil, 0, false, resource("recursive distinct key exceeds limit")
	}
	if err := s.check(ctx); err != nil {
		return nil, 0, false, err
	}
	var hash uint64
	if s.memoryBytes > 0 || len(s.slots) > 0 {
		hash = xxh3.Hash(key)
		found, err := s.residentLookup(ctx, key, hash)
		if err != nil || found {
			return key, hash, found, err
		}
	}
	for i := range s.levels {
		if s.levels[i].file == nil {
			continue
		}
		found, err := s.contains(ctx, s.levels[i], key)
		if err != nil || found {
			return key, hash, found, err
		}
	}
	return key, hash, false, nil
}

func (s *Set) flush(ctx context.Context) error {
	if len(s.entries) == 0 {
		return nil
	}
	if err := s.check(ctx); err != nil {
		return err
	}
	slices.SortFunc(s.entries, func(a, b entry) int {
		return bytes.Compare(s.key(a), s.key(b))
	})
	if err := s.check(ctx); err != nil {
		return err
	}
	r, err := s.newRun(ctx)
	if err != nil {
		return err
	}
	for _, e := range s.entries {
		if err := s.appendKey(ctx, &r, s.key(e)); err != nil {
			return errors.Join(err, r.close())
		}
	}
	if err := s.seal(ctx, &r); err != nil {
		return errors.Join(err, r.close())
	}
	if err := s.install(ctx, r); err != nil {
		return err
	}
	s.entries = s.entries[:0]
	s.arena = s.arena[:0]
	clear(s.slots)
	return nil
}

func (s *Set) install(ctx context.Context, carry run) error {
	for i := range s.levels {
		if err := s.check(ctx); err != nil {
			return errors.Join(err, carry.close())
		}
		if s.levels[i].file == nil {
			s.levels[i] = carry
			return nil
		}
		merged, err := s.merge(ctx, s.levels[i], carry)
		if err != nil {
			return errors.Join(err, carry.close())
		}
		err = errors.Join(s.levels[i].close(), carry.close())
		s.levels[i] = run{}
		if err != nil {
			return errors.Join(err, merged.close())
		}
		carry = merged
	}
	return errors.Join(resource("recursive distinct merge levels exhausted"), carry.close())
}

func (s *Set) Close() error {
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	for i := range s.levels {
		s.closeErr = errors.Join(s.closeErr, s.levels[i].close())
	}
	s.layout, s.arena, s.entries, s.slots, s.levels, s.left, s.right = nil, nil, nil, nil, nil, nil, nil
	if s.claim != nil {
		s.claim.Release()
		s.claim = nil
	}
	return s.closeErr
}
