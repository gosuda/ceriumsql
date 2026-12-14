package txn

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
)

const mutationLogHeaderBytes = 20

// Reserve the canonical encoder's fixed workspace and bounded file-handle metadata.
const mutationLogWorkspaceBytes = 8192

const (
	mutationLogWriteBufferBytes = 64 << 10
	spillEncryptChunkBytes      = 64 << 10 // 4096 AES blocks per chunk (12-bit block index)
)

var (
	errMutationLogBudget    = &model.Error{Code: "53200", Message: "transaction mutation log resource limit exceeded"}
	errMutationLogDirectory = &model.Error{Code: "22023", Message: "transaction spill directory must be explicit"}
	errMutationLogSealed    = errors.New("transaction mutation log is sealed")
	errMutationLogPosition  = errors.New("invalid transaction mutation log savepoint")
)

type mutationLogLimits struct {
	MemoryBytes, SpillBytes, CursorBytes uint64
	MaxCursors                           uint64
	SpillDirectory                       string
	DisableSpill                         bool
}

type mutationLogFile interface {
	io.ReaderAt
	io.WriterAt
	Truncate(int64) error
	Close() error
}

type mutationLogRef struct {
	offset uint64
	size   uint64
	serial uint64
}

type mutationLog struct {
	mu                                                       sync.Mutex
	limits                                                   mutationLogLimits
	memoryOverhead                                           uint64
	buffer                                                   []byte
	writeBuf                                                 []byte
	writeBufBase                                             uint64
	writeDirty                                               bool
	file                                                     mutationLogFile
	path                                                     string
	count, bytes, ordinal, lastFrame, lastSerial, nextSerial uint64
	cursors, pins                                            uint64
	sealed, closed                                           bool
	failure, cleanupError                                    error
}

// The terminal frame serial distinguishes a retained prefix from a discarded
// branch even when replacement rows have identical sizes and ordinals.
type mutationLogPosition struct {
	owner                                    *mutationLog
	count, bytes, ordinal, lastFrame, serial uint64
}

func newMutationLog(limits mutationLogLimits) (*mutationLog, error) {
	if !limits.DisableSpill && limits.SpillDirectory == "" {
		return nil, errMutationLogDirectory
	}
	overhead := uint64(unsafe.Sizeof(mutationLog{})) + uint64(unsafe.Sizeof(mutationLogWriter{})) + mutationLogWorkspaceBytes
	// The owned directory, temporary filename and OS file name may coexist.
	overhead += 3 * (uint64(len(limits.SpillDirectory)) + 64)
	if limits.MemoryBytes < overhead || limits.CursorBytes < mutationLogCursorOverhead() {
		return nil, errMutationLogBudget
	}
	if limits.MaxCursors == 0 || limits.MaxCursors > math.MaxUint64/limits.CursorBytes {
		return nil, errMutationLogBudget
	}
	limits.SpillDirectory = strings.Clone(limits.SpillDirectory)
	return &mutationLog{limits: limits, memoryOverhead: overhead}, nil
}

func (l *mutationLog) mutable() error {
	if l.closed {
		return storage.ErrClosed
	}
	if l.failure != nil {
		return l.failure
	}
	if l.sealed {
		return errMutationLogSealed
	}
	return nil
}

func (l *mutationLog) position() mutationLogPosition {
	return mutationLogPosition{owner: l, count: l.count, bytes: l.bytes, ordinal: l.ordinal, lastFrame: l.lastFrame, serial: l.lastSerial}
}

func (l *mutationLog) savepoint() (mutationLogPosition, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.mutable(); err != nil {
		return mutationLogPosition{}, err
	}
	return l.position(), nil
}

func (l *mutationLog) mutationSize(m storage.Mutation) (uint64, error) {
	// ValidateShape may sort a temporary column-ID copy; charge its worst case
	// before asking the canonical codec to validate or encode the row.
	if len(m.ColumnIDs) > 64 && uint64(len(m.ColumnIDs)) > (l.limits.MemoryBytes-l.memoryOverhead-uint64(cap(l.buffer)))/4 {
		return 0, errMutationLogBudget
	}
	size, err := storage.EncodedMutationSize(m)
	if err != nil {
		return 0, err
	}
	if size > math.MaxInt-mutationLogHeaderBytes || size > (l.limits.CursorBytes-mutationLogCursorOverhead())/2 {
		return 0, errMutationLogBudget
	}
	return size, nil
}

func (l *mutationLog) append(ctx context.Context, mutations []storage.Mutation) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.mutable(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if uint64(len(mutations)) > math.MaxUint64-l.nextSerial || uint64(len(mutations)) > math.MaxUint64-l.count {
		return errMutationLogBudget
	}
	total, ordinal := l.bytes, l.ordinal
	var scratch uint64
	for _, mutation := range mutations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(mutation.ColumnIDs) > 64 {
			if uint64(len(mutation.ColumnIDs)) > (l.limits.MemoryBytes-l.memoryOverhead)/4 {
				return errMutationLogBudget
			}
			scratch = max(scratch, uint64(len(mutation.ColumnIDs))*4)
		}
	}
	if err := l.reserve(ctx, l.bytes, scratch); err != nil {
		return err
	}
	for _, mutation := range mutations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if mutation.Ordinal <= ordinal || !normalizedLogOperation(mutation.Op) {
			return storage.ErrUnnormalizedBatch
		}
		size, err := l.mutationSize(mutation)
		if err != nil {
			return err
		}
		frameBytes := size + mutationLogHeaderBytes
		if frameBytes > math.MaxInt64-total {
			return errMutationLogBudget
		}
		total += frameBytes
		ordinal = mutation.Ordinal
	}
	if len(mutations) == 0 {
		return ctx.Err()
	}
	if err := l.reserve(ctx, total, scratch); err != nil {
		return err
	}
	prefix := l.position()
	for _, mutation := range mutations {
		if err := ctx.Err(); err != nil {
			return errors.Join(err, l.restore(prefix))
		}
		size, err := l.mutationSize(mutation)
		if err == nil {
			err = l.writeFrame(ctx, mutation, size)
		}
		if err != nil {
			return errors.Join(err, l.restore(prefix))
		}
	}
	if l.file != nil {
		if err := l.flushWriteBuf(ctx); err != nil {
			return errors.Join(err, l.restore(prefix))
		}
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, l.restore(prefix))
	}
	return nil
}

func (l *mutationLog) appendOne(ctx context.Context, mutation storage.Mutation) (mutationLogRef, mutationLogPosition, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.mutable(); err != nil {
		return mutationLogRef{}, mutationLogPosition{}, err
	}
	if err := ctx.Err(); err != nil {
		return mutationLogRef{}, mutationLogPosition{}, err
	}
	if l.nextSerial == math.MaxUint64 || l.count == math.MaxUint64 {
		return mutationLogRef{}, mutationLogPosition{}, errMutationLogBudget
	}
	var scratch uint64
	if len(mutation.ColumnIDs) > 64 {
		if uint64(len(mutation.ColumnIDs)) > (l.limits.MemoryBytes-l.memoryOverhead)/4 {
			return mutationLogRef{}, mutationLogPosition{}, errMutationLogBudget
		}
		scratch = uint64(len(mutation.ColumnIDs)) * 4
	}
	if err := l.reserve(ctx, l.bytes, scratch); err != nil {
		return mutationLogRef{}, mutationLogPosition{}, err
	}
	if mutation.Ordinal <= l.ordinal || !normalizedLogOperation(mutation.Op) {
		return mutationLogRef{}, mutationLogPosition{}, storage.ErrUnnormalizedBatch
	}
	size, err := l.mutationSize(mutation)
	if err != nil {
		return mutationLogRef{}, mutationLogPosition{}, err
	}
	frameBytes := size + mutationLogHeaderBytes
	if frameBytes > math.MaxInt64-l.bytes {
		return mutationLogRef{}, mutationLogPosition{}, errMutationLogBudget
	}
	total := l.bytes + frameBytes
	if err := l.reserve(ctx, total, scratch); err != nil {
		return mutationLogRef{}, mutationLogPosition{}, err
	}
	prefix := l.position()
	size, err = l.mutationSize(mutation)
	if err == nil {
		err = l.writeFrame(ctx, mutation, size)
	}
	if err != nil {
		return mutationLogRef{}, mutationLogPosition{}, errors.Join(err, l.restore(prefix))
	}
	if err := ctx.Err(); err != nil {
		return mutationLogRef{}, mutationLogPosition{}, errors.Join(err, l.restore(prefix))
	}
	return mutationLogRef{offset: l.lastFrame, size: size, serial: l.lastSerial}, prefix, nil
}

func (l *mutationLog) reserve(ctx context.Context, total, scratch uint64) error {
	if l.file != nil {
		if total > l.limits.SpillBytes {
			return errMutationLogBudget
		}
		return nil
	}
	available := l.limits.MemoryBytes - l.memoryOverhead - scratch
	if total <= uint64(cap(l.buffer)) && uint64(cap(l.buffer)) <= available {
		return nil
	}
	// Both arrays are live during growth; never hide the old capacity from the budget.
	if uint64(cap(l.buffer)) <= available && total <= available-uint64(cap(l.buffer)) && total <= math.MaxInt {
		capacity := min(max(total, 2*uint64(cap(l.buffer))), available-uint64(cap(l.buffer)), uint64(math.MaxInt))
		buffer := make([]byte, len(l.buffer), int(capacity))
		copy(buffer, l.buffer)
		l.buffer = buffer
		return nil
	}
	if l.limits.DisableSpill || total > l.limits.SpillBytes {
		return errMutationLogBudget
	}
	rawFile, err := os.CreateTemp(l.limits.SpillDirectory, "supersql-txn-*")
	if err != nil {
		return err
	}
	file, err := newEncryptedSpillFile(rawFile)
	if err != nil {
		return errors.Join(err, rawFile.Close(), os.Remove(rawFile.Name()))
	}
	writer := mutationLogWriter{ctx: ctx, file: file, remaining: uint64(len(l.buffer))}
	_, err = writer.Write(l.buffer)
	if err != nil {
		return errors.Join(err, file.Close(), os.Remove(rawFile.Name()))
	}
	l.file, l.path = file, rawFile.Name()
	l.writeBufBase = uint64(len(l.buffer))
	l.buffer = nil
	return nil
}

func (l *mutationLog) flushWriteBuf(ctx context.Context) error {
	if l.file == nil || len(l.writeBuf) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l.writeDirty = true
	n, err := l.file.WriteAt(l.writeBuf, int64(l.writeBufBase))
	if err == nil && n != len(l.writeBuf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return err
	}
	l.writeBufBase += uint64(len(l.writeBuf))
	l.writeBuf = l.writeBuf[:0]
	l.writeDirty = false
	return nil
}

// Frames contain little-endian payload length, CRC32 and a serial. The CRC
// covers length, serial and canonical payload, excluding only the CRC field.
func (l *mutationLog) writeFrame(ctx context.Context, mutation storage.Mutation, size uint64) error {
	start := l.bytes
	l.nextSerial++
	var header [mutationLogHeaderBytes]byte
	binary.LittleEndian.PutUint64(header[:8], size)
	binary.LittleEndian.PutUint64(header[12:], l.nextSerial)
	frameBytes := mutationLogHeaderBytes + size
	checksum := crc32.Update(crc32.ChecksumIEEE(header[:8]), crc32.IEEETable, header[12:])
	if l.file == nil {
		l.buffer = l.buffer[:start+frameBytes]
		writer := mutationLogWriter{ctx: ctx, buffer: l.buffer[start+mutationLogHeaderBytes:], offset: start + mutationLogHeaderBytes, remaining: size, checksum: checksum}
		if err := storage.EncodeMutation(&writer, mutation); err != nil {
			return err
		}
		if writer.remaining != 0 {
			return storage.ErrInvalidEncoding
		}
		binary.LittleEndian.PutUint32(header[8:12], writer.checksum)
		copy(l.buffer[start:], header[:])
	} else {
		if l.writeBuf == nil {
			l.writeBuf = make([]byte, 0, mutationLogWriteBufferBytes)
		}
		if frameBytes <= uint64(cap(l.writeBuf)) {
			if len(l.writeBuf) == 0 {
				l.writeBufBase = start
			} else if l.writeBufBase+uint64(len(l.writeBuf)) != start || uint64(len(l.writeBuf))+frameBytes > uint64(cap(l.writeBuf)) {
				if err := l.flushWriteBuf(ctx); err != nil {
					return err
				}
				l.writeBufBase = start
			}
			oldLen := len(l.writeBuf)
			frame := l.writeBuf[oldLen : oldLen+int(frameBytes)]
			writer := mutationLogWriter{ctx: ctx, buffer: frame[mutationLogHeaderBytes:], offset: start + mutationLogHeaderBytes, remaining: size, checksum: checksum}
			if err := storage.EncodeMutation(&writer, mutation); err != nil {
				return err
			}
			if writer.remaining != 0 {
				return storage.ErrInvalidEncoding
			}
			binary.LittleEndian.PutUint32(header[8:12], writer.checksum)
			copy(frame[:mutationLogHeaderBytes], header[:])
			l.writeBuf = l.writeBuf[:oldLen+int(frameBytes)]
		} else {
			if err := l.flushWriteBuf(ctx); err != nil {
				return err
			}
			writer := mutationLogWriter{
				ctx:       ctx,
				file:      l.file,
				stage:     l.writeBuf[:0],
				dirty:     &l.writeDirty,
				offset:    start + mutationLogHeaderBytes,
				remaining: size,
				checksum:  checksum,
			}
			if err := storage.EncodeMutation(&writer, mutation); err != nil {
				return err
			}
			if writer.remaining != 0 {
				return storage.ErrInvalidEncoding
			}
			if err := writer.flush(); err != nil {
				return err
			}
			binary.LittleEndian.PutUint32(header[8:12], writer.checksum)
			l.writeDirty = true
			n, err := l.file.WriteAt(header[:], int64(start))
			if err != nil {
				return err
			}
			if n != len(header) {
				return io.ErrShortWrite
			}
			l.writeBuf = l.writeBuf[:0]
			l.writeBufBase = start + frameBytes
			l.writeDirty = false
		}
	}
	l.count++
	l.bytes = start + frameBytes
	l.ordinal, l.lastFrame, l.lastSerial = mutation.Ordinal, start, l.nextSerial
	return nil
}

type mutationLogWriter struct {
	ctx               context.Context
	file              mutationLogFile
	buffer            []byte
	stage             []byte
	dirty             *bool
	offset, remaining uint64
	checksum          uint32
}

func (w *mutationLogWriter) flush() error {
	if len(w.stage) == 0 {
		return nil
	}
	if err := w.ctx.Err(); err != nil {
		return err
	}
	if w.dirty != nil {
		*w.dirty = true
	}
	base := w.offset - uint64(len(w.stage))
	n, err := w.file.WriteAt(w.stage, int64(base))
	if err == nil && n != len(w.stage) {
		err = io.ErrShortWrite
	}
	w.stage = w.stage[:0]
	return err
}

func (w *mutationLogWriter) Write(data []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if uint64(len(data)) > w.remaining {
		return 0, storage.ErrInvalidEncoding
	}
	if w.file == nil {
		n := copy(w.buffer, data)
		w.buffer = w.buffer[n:]
		w.offset += uint64(n)
		w.remaining -= uint64(n)
		w.checksum = crc32.Update(w.checksum, crc32.IEEETable, data[:n])
		if n != len(data) {
			return n, io.ErrShortWrite
		}
		return n, nil
	}
	if cap(w.stage) == 0 {
		if w.dirty != nil {
			*w.dirty = true
		}
		n, err := w.file.WriteAt(data, int64(w.offset))
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
		w.offset += uint64(n)
		w.remaining -= uint64(n)
		w.checksum = crc32.Update(w.checksum, crc32.IEEETable, data[:n])
		return n, err
	}
	total := 0
	for len(data) > 0 {
		space := cap(w.stage) - len(w.stage)
		if space == 0 {
			if err := w.flush(); err != nil {
				return total, err
			}
			space = cap(w.stage)
		}
		take := min(len(data), space)
		w.stage = append(w.stage, data[:take]...)
		w.offset += uint64(take)
		w.remaining -= uint64(take)
		w.checksum = crc32.Update(w.checksum, crc32.IEEETable, data[:take])
		data = data[take:]
		total += take
	}
	return total, nil
}

func (l *mutationLog) validatePositionLocked(position mutationLogPosition) error {
	if position.owner != l || position.count > l.count || position.bytes > l.bytes {
		return errMutationLogPosition
	}
	if position.count != 0 {
		if position.lastFrame > position.bytes || position.bytes-position.lastFrame < mutationLogHeaderBytes {
			return errMutationLogPosition
		}
		var header [mutationLogHeaderBytes]byte
		if err := l.readAt(header[:], position.lastFrame); err != nil {
			l.failure = err
			return err
		}
		if binary.LittleEndian.Uint64(header[12:]) != position.serial || binary.LittleEndian.Uint64(header[:8]) != position.bytes-position.lastFrame-mutationLogHeaderBytes {
			return errMutationLogPosition
		}
	} else if position.bytes != 0 || position.ordinal != 0 || position.serial != 0 {
		return errMutationLogPosition
	}
	return nil
}

func (l *mutationLog) validatePosition(ctx context.Context, position mutationLogPosition) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.mutable(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.validatePositionLocked(position)
}

func (l *mutationLog) rollback(ctx context.Context, position mutationLogPosition) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.mutable(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := l.validatePositionLocked(position); err != nil {
		return err
	}
	return l.restore(position)
}

func (l *mutationLog) restore(position mutationLogPosition) error {
	if l.file != nil {
		needTruncate := l.writeDirty
		if position.bytes <= l.writeBufBase {
			clear(l.writeBuf)
			l.writeBuf = l.writeBuf[:0]
			l.writeBufBase = position.bytes
			needTruncate = true
		} else if keep := position.bytes - l.writeBufBase; keep < uint64(len(l.writeBuf)) {
			clear(l.writeBuf[keep:])
			l.writeBuf = l.writeBuf[:keep]
		}
		if needTruncate {
			truncSize := min(position.bytes, l.writeBufBase)
			if err := l.file.Truncate(int64(truncSize)); err != nil {
				l.failure = err
				return err
			}
			l.writeDirty = false
		}
	} else {
		clear(l.buffer[position.bytes:])
		l.buffer = l.buffer[:position.bytes]
		if position.bytes == 0 {
			l.buffer = nil
		}
	}
	l.count, l.bytes, l.ordinal = position.count, position.bytes, position.ordinal
	l.lastFrame, l.lastSerial = position.lastFrame, position.serial
	return nil
}

func (l *mutationLog) seal(ctx context.Context) (storage.MutationSequence, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, storage.ErrClosed
	}
	if l.failure != nil {
		return nil, l.failure
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if l.file != nil {
		if err := l.flushWriteBuf(ctx); err != nil {
			return nil, err
		}
		clear(l.writeBuf)
		l.writeBuf = nil
	}
	l.sealed = true
	return l, nil
}

func (l *mutationLog) Count() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count
}

func (l *mutationLog) Open(ctx context.Context) (storage.MutationCursor, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, storage.ErrClosed
	}
	if l.failure != nil {
		return nil, l.failure
	}
	if !l.sealed {
		return nil, errMutationLogSealed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if l.cursors >= l.limits.MaxCursors {
		return nil, errMutationLogBudget
	}
	l.cursors++
	return &mutationLogCursor{source: l, remaining: l.count, budget: l.limits.CursorBytes}, nil
}

func (l *mutationLog) readAt(data []byte, offset uint64) error {
	if l.file == nil {
		if offset > uint64(len(l.buffer)) || uint64(len(data)) > uint64(len(l.buffer))-offset {
			return io.ErrUnexpectedEOF
		}
		copy(data, l.buffer[offset:offset+uint64(len(data))])
		return nil
	}
	if bufLen := uint64(len(l.writeBuf)); bufLen > 0 {
		bufStart := l.writeBufBase
		bufEnd := bufStart + bufLen
		if offset <= math.MaxUint64-uint64(len(data)) {
			readEnd := offset + uint64(len(data))
			if offset >= bufStart && readEnd <= bufEnd {
				copy(data, l.writeBuf[offset-bufStart:readEnd-bufStart])
				return nil
			}
			if readEnd > bufStart && offset < bufEnd {
				if err := l.flushWriteBuf(context.Background()); err != nil {
					return err
				}
			}
		}
	}
	n, err := l.file.ReadAt(data, int64(offset))
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	if err == nil && n != len(data) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (l *mutationLog) retainPin() {
	l.mu.Lock()
	l.pins++
	l.mu.Unlock()
}

func (l *mutationLog) releasePin() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pins == 0 {
		return
	}
	l.pins--
	if l.closed && l.cursors == 0 && l.pins == 0 {
		l.cleanup()
	}
}

func (l *mutationLog) readFrame(ctx context.Context, ref mutationLogRef) (storage.Mutation, error) {
	if err := ctx.Err(); err != nil {
		return storage.Mutation{}, err
	}
	l.mu.Lock()
	if l.failure != nil {
		err := l.failure
		l.mu.Unlock()
		return storage.Mutation{}, err
	}
	if l.closed && l.pins == 0 {
		l.mu.Unlock()
		return storage.Mutation{}, storage.ErrClosed
	}
	if ref.offset > l.bytes || l.bytes-ref.offset < mutationLogHeaderBytes || ref.size > l.bytes-ref.offset-mutationLogHeaderBytes {
		l.mu.Unlock()
		return storage.Mutation{}, storage.ErrInvalidEncoding
	}
	available := l.limits.CursorBytes - mutationLogCursorOverhead()
	if ref.size > math.MaxInt || ref.size > available/2 {
		l.mu.Unlock()
		return storage.Mutation{}, errMutationLogBudget
	}
	var header [mutationLogHeaderBytes]byte
	if err := l.readAt(header[:], ref.offset); err != nil {
		l.mu.Unlock()
		return storage.Mutation{}, err
	}
	size := binary.LittleEndian.Uint64(header[:8])
	serial := binary.LittleEndian.Uint64(header[12:])
	if size != ref.size || serial != ref.serial {
		l.mu.Unlock()
		return storage.Mutation{}, storage.ErrInvalidEncoding
	}
	payload := make([]byte, int(size))
	if err := l.readAt(payload, ref.offset+mutationLogHeaderBytes); err != nil {
		l.mu.Unlock()
		return storage.Mutation{}, err
	}
	l.mu.Unlock()
	checksum := crc32.Update(crc32.ChecksumIEEE(header[:8]), crc32.IEEETable, header[12:])
	if crc32.Update(checksum, crc32.IEEETable, payload) != binary.LittleEndian.Uint32(header[8:12]) {
		return storage.Mutation{}, storage.ErrChecksumMismatch
	}
	retained := uint64(cap(payload))
	if retained > available-size {
		return storage.Mutation{}, errMutationLogBudget
	}
	mutation, err := storage.DecodeMutation(payload, available-retained-size)
	if errors.Is(err, storage.ErrDecodeBudget) {
		return storage.Mutation{}, errors.Join(errMutationLogBudget, err)
	}
	if err != nil {
		return storage.Mutation{}, err
	}
	if !normalizedLogOperation(mutation.Op) {
		return storage.Mutation{}, storage.ErrUnnormalizedBatch
	}
	if err := ctx.Err(); err != nil {
		return storage.Mutation{}, err
	}
	return mutation, nil
}

func (l *mutationLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	if l.cursors == 0 && l.pins == 0 {
		l.cleanup()
	}
	return l.cleanupError
}

func (l *mutationLog) cleanup() {
	l.buffer = nil
	clear(l.writeBuf)
	l.writeBuf = nil
	l.writeBufBase = 0
	l.writeDirty = false
	l.limits.SpillDirectory = ""
	if l.file != nil {
		l.cleanupError = errors.Join(l.cleanupError, l.file.Close(), os.Remove(l.path))
		l.file, l.path = nil, ""
	}
}

type mutationLogCursor struct {
	mu                                         sync.Mutex
	source                                     *mutationLog
	buffer                                     []byte
	header                                     [mutationLogHeaderBytes]byte
	offset, remaining, ordinal, serial, budget uint64
	failure, closeError                        error
	closed                                     bool
}

func mutationLogCursorOverhead() uint64 {
	return uint64(unsafe.Sizeof(mutationLogCursor{}))
}

func (c *mutationLogCursor) Next(ctx context.Context) (storage.Mutation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return storage.Mutation{}, storage.ErrClosed
	}
	if c.failure != nil {
		return storage.Mutation{}, c.failure
	}
	if err := ctx.Err(); err != nil {
		return storage.Mutation{}, err
	}
	mutation, err := c.next(ctx)
	if err != nil && err != io.EOF {
		c.failure = err
	}
	return mutation, err
}

func (c *mutationLogCursor) next(ctx context.Context) (storage.Mutation, error) {
	if c.remaining == 0 {
		if c.offset != c.source.bytes {
			return storage.Mutation{}, storage.ErrInvalidEncoding
		}
		return storage.Mutation{}, io.EOF
	}
	if err := c.source.readAt(c.header[:], c.offset); err != nil {
		return storage.Mutation{}, err
	}
	size := binary.LittleEndian.Uint64(c.header[:8])
	serial := binary.LittleEndian.Uint64(c.header[12:])
	if c.offset > c.source.bytes || c.source.bytes-c.offset < mutationLogHeaderBytes || size > c.source.bytes-c.offset-mutationLogHeaderBytes || serial <= c.serial {
		return storage.Mutation{}, storage.ErrInvalidEncoding
	}
	available := c.budget - mutationLogCursorOverhead()
	if size > math.MaxInt || size > available/2 {
		return storage.Mutation{}, errMutationLogBudget
	}
	if uint64(cap(c.buffer)) < size {
		c.buffer = nil
		c.buffer = make([]byte, int(size))
	} else {
		c.buffer = c.buffer[:size]
	}
	if err := c.source.readAt(c.buffer, c.offset+mutationLogHeaderBytes); err != nil {
		return storage.Mutation{}, err
	}
	checksum := crc32.Update(crc32.ChecksumIEEE(c.header[:8]), crc32.IEEETable, c.header[12:])
	if crc32.Update(checksum, crc32.IEEETable, c.buffer) != binary.LittleEndian.Uint32(c.header[8:12]) {
		return storage.Mutation{}, storage.ErrChecksumMismatch
	}
	// DecodeMutation charges its returned values. Reserve additional room for
	// ValidateShape's possible column-ID sorting scratch, bounded by frame size.
	retained := uint64(cap(c.buffer))
	if retained > available-size {
		return storage.Mutation{}, errMutationLogBudget
	}
	mutation, err := storage.DecodeMutation(c.buffer, available-retained-size)
	if errors.Is(err, storage.ErrDecodeBudget) {
		return storage.Mutation{}, errors.Join(errMutationLogBudget, err)
	}
	if err != nil {
		return storage.Mutation{}, err
	}
	if mutation.Ordinal <= c.ordinal || !normalizedLogOperation(mutation.Op) {
		return storage.Mutation{}, storage.ErrUnnormalizedBatch
	}
	if err := ctx.Err(); err != nil {
		return storage.Mutation{}, err
	}
	c.offset += mutationLogHeaderBytes + size
	c.remaining--
	c.ordinal, c.serial = mutation.Ordinal, serial
	return mutation, nil
}

func (c *mutationLogCursor) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return c.closeError
	}
	c.closed = true
	c.buffer = nil
	l := c.source
	c.source = nil
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cursors--
	if l.closed && l.cursors == 0 && l.pins == 0 {
		l.cleanup()
		c.closeError = l.cleanupError
	}
	return c.closeError
}

func normalizedLogOperation(op storage.MutationOp) bool {
	return op == storage.MutationUpsert || op == storage.MutationDelete || op == storage.MutationDeleteRange
}

// encryptedSpillFile wraps an OS temporary spill file with seekable AES-256-CTR
// encryption using an ephemeral random key and per-chunk monotonic epochs.
// It produces zero byte expansion, never mutates caller buffers in WriteAt,
// supports concurrent ReadAt under RLock, performs O(1) Truncate (re-encrypting
// at most one partial boundary chunk to prevent CTR keystream reuse across
// savepoint rollbacks), and zeroes key material on Close.
type encryptedSpillFile struct {
	mu         sync.RWMutex
	file       *os.File
	block      cipher.Block
	key        [32]byte
	salt       uint64
	epochs     []uint64
	nextEpoch  uint64
	maxWritten int64
	closed     bool
}

func newEncryptedSpillFile(file *os.File) (*encryptedSpillFile, error) {
	e := &encryptedSpillFile{file: file, nextEpoch: 1}
	if _, err := rand.Read(e.key[:]); err != nil {
		clear(e.key[:])
		return nil, err
	}
	var saltBuf [8]byte
	if _, err := rand.Read(saltBuf[:]); err != nil {
		clear(e.key[:])
		clear(saltBuf[:])
		return nil, err
	}
	e.salt = binary.BigEndian.Uint64(saltBuf[:])
	clear(saltBuf[:])
	block, err := aes.NewCipher(e.key[:])
	if err != nil {
		clear(e.key[:])
		e.salt = 0
		return nil, err
	}
	e.block = block
	return e, nil
}

func ctrChunkCounter(salt, epoch, chunkIndex, blockInChunk uint64) [aes.BlockSize]byte {
	var out [aes.BlockSize]byte
	binary.BigEndian.PutUint64(out[:8], salt^epoch)
	binary.BigEndian.PutUint64(out[8:], (chunkIndex<<12)|blockInChunk)
	return out
}

func ctrXORChunk(block cipher.Block, salt, epoch, chunkIndex uint64, dst, src []byte, inChunkOff int) {
	if len(src) == 0 {
		return
	}
	blockInChunk := uint64(inChunkOff) / aes.BlockSize
	blockOffset := inChunkOff % aes.BlockSize
	if blockOffset != 0 {
		counter := ctrChunkCounter(salt, epoch, chunkIndex, blockInChunk)
		var keystream [aes.BlockSize]byte
		block.Encrypt(keystream[:], counter[:])
		take := min(len(src), aes.BlockSize-blockOffset)
		for i := range take {
			dst[i] = src[i] ^ keystream[blockOffset+i]
		}
		dst = dst[take:]
		src = src[take:]
		blockInChunk++
	}
	if len(src) > 0 {
		counter := ctrChunkCounter(salt, epoch, chunkIndex, blockInChunk)
		cipher.NewCTR(block, counter[:]).XORKeyStream(dst, src)
	}
}

func (e *encryptedSpillFile) ReadAt(p []byte, off int64) (int, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return e.file.ReadAt(p, off)
	}
	n, err := e.file.ReadAt(p, off)
	for pos := 0; pos < n; {
		absOff := off + int64(pos)
		chunkIdx := int(absOff / spillEncryptChunkBytes)
		inChunkOff := int(absOff % spillEncryptChunkBytes)
		take := min(n-pos, spillEncryptChunkBytes-inChunkOff)
		if chunkIdx < len(e.epochs) && e.epochs[chunkIdx] != 0 {
			ctrXORChunk(e.block, e.salt, e.epochs[chunkIdx], uint64(chunkIdx), p[pos:pos+take], p[pos:pos+take], inChunkOff)
		}
		pos += take
	}
	return n, err
}

func (e *encryptedSpillFile) overwriteChunkLocked(chunkIdx, inChunkOff int, data []byte) error {
	chunkStart := int64(chunkIdx) * spillEncryptChunkBytes
	existingLen := int(min(int64(spillEncryptChunkBytes), e.maxWritten-chunkStart))
	totalLen := max(existingLen, inChunkOff+len(data))
	chunkBuf := make([]byte, totalLen)
	defer clear(chunkBuf)
	if existingLen > 0 {
		n, err := e.file.ReadAt(chunkBuf[:existingLen], chunkStart)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n > 0 {
			ctrXORChunk(e.block, e.salt, e.epochs[chunkIdx], uint64(chunkIdx), chunkBuf[:n], chunkBuf[:n], 0)
		}
	}
	copy(chunkBuf[inChunkOff:], data)
	newEpoch := e.nextEpoch
	e.nextEpoch++
	ctrXORChunk(e.block, e.salt, newEpoch, uint64(chunkIdx), chunkBuf, chunkBuf, 0)
	n, err := e.file.WriteAt(chunkBuf, chunkStart)
	if err != nil {
		return err
	}
	if n != len(chunkBuf) {
		return io.ErrShortWrite
	}
	e.epochs[chunkIdx] = newEpoch
	return nil
}

func (e *encryptedSpillFile) writeEncryptedZerosLocked(chunkIdx, fromInChunk, toInChunk int) error {
	if fromInChunk >= toInChunk {
		return nil
	}
	zeroLen := toInChunk - fromInChunk
	zeros := make([]byte, zeroLen)
	defer clear(zeros)
	ctrXORChunk(e.block, e.salt, e.epochs[chunkIdx], uint64(chunkIdx), zeros, zeros, fromInChunk)
	n, err := e.file.WriteAt(zeros, int64(chunkIdx)*spillEncryptChunkBytes+int64(fromInChunk))
	if err != nil {
		return err
	}
	if n != zeroLen {
		return io.ErrShortWrite
	}
	return nil
}

func (e *encryptedSpillFile) WriteAt(p []byte, off int64) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return e.file.WriteAt(p, off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off > e.maxWritten {
		if tailRem := int(e.maxWritten % spillEncryptChunkBytes); tailRem > 0 {
			tailIdx := int(e.maxWritten / spillEncryptChunkBytes)
			if tailIdx < len(e.epochs) && e.epochs[tailIdx] != 0 {
				nextChunkStart := int64(tailIdx+1) * spillEncryptChunkBytes
				fillEnd := min(off, nextChunkStart)
				endInChunk := int(fillEnd - int64(tailIdx)*spillEncryptChunkBytes)
				if err := e.writeEncryptedZerosLocked(tailIdx, tailRem, endInChunk); err != nil {
					return 0, err
				}
				e.maxWritten = fillEnd
			}
		}
	}
	buf := make([]byte, min(len(p), spillEncryptChunkBytes))
	defer clear(buf)
	written := 0
	for written < len(p) {
		absOff := off + int64(written)
		chunkIdx := int(absOff / spillEncryptChunkBytes)
		inChunkOff := int(absOff % spillEncryptChunkBytes)
		take := min(len(p)-written, spillEncryptChunkBytes-inChunkOff)
		if chunkIdx >= len(e.epochs) {
			e.epochs = slices.Grow(e.epochs, chunkIdx+1-len(e.epochs))
			e.epochs = e.epochs[:chunkIdx+1]
		}
		if absOff < e.maxWritten && e.epochs[chunkIdx] != 0 {
			if err := e.overwriteChunkLocked(chunkIdx, inChunkOff, p[written:written+take]); err != nil {
				return written, err
			}
			written += take
			if end := off + int64(written); end > e.maxWritten {
				e.maxWritten = end
			}
			continue
		}
		freshChunk := false
		if e.epochs[chunkIdx] == 0 {
			e.epochs[chunkIdx] = e.nextEpoch
			e.nextEpoch++
			freshChunk = true
			if inChunkOff > 0 {
				if err := e.writeEncryptedZerosLocked(chunkIdx, 0, inChunkOff); err != nil {
					e.epochs[chunkIdx] = 0
					return written, err
				}
				if leadEnd := int64(chunkIdx)*spillEncryptChunkBytes + int64(inChunkOff); leadEnd > e.maxWritten {
					e.maxWritten = leadEnd
				}
			}
		}
		chunk := buf[:take]
		ctrXORChunk(e.block, e.salt, e.epochs[chunkIdx], uint64(chunkIdx), chunk, p[written:written+take], inChunkOff)
		n, err := e.file.WriteAt(chunk, absOff)
		written += n
		if end := off + int64(written); end > e.maxWritten {
			e.maxWritten = end
		}
		if err != nil {
			return written, err
		}
		if n != take {
			return written, io.ErrShortWrite
		}
		if freshChunk {
			chunkEnd := absOff + int64(take)
			if e.maxWritten > chunkEnd {
				nextChunkStart := int64(chunkIdx+1) * spillEncryptChunkBytes
				liveEndInChunk := int(min(nextChunkStart, e.maxWritten) - int64(chunkIdx)*spillEncryptChunkBytes)
				if err := e.writeEncryptedZerosLocked(chunkIdx, inChunkOff+take, liveEndInChunk); err != nil {
					return written, err
				}
			}
		}
	}
	return written, nil
}

func (e *encryptedSpillFile) Truncate(size int64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return os.ErrClosed
	}
	if err := e.file.Truncate(size); err != nil {
		return err
	}
	if size > e.maxWritten {
		if tailRem := int(e.maxWritten % spillEncryptChunkBytes); tailRem > 0 {
			tailIdx := int(e.maxWritten / spillEncryptChunkBytes)
			if tailIdx < len(e.epochs) && e.epochs[tailIdx] != 0 {
				nextChunkStart := int64(tailIdx+1) * spillEncryptChunkBytes
				endInChunk := int(min(size, nextChunkStart) - int64(tailIdx)*spillEncryptChunkBytes)
				if err := e.writeEncryptedZerosLocked(tailIdx, tailRem, endInChunk); err != nil {
					return err
				}
			}
		}
		e.maxWritten = size
		return nil
	}
	if size < e.maxWritten {
		chunkIdx := int(size / spillEncryptChunkBytes)
		rem := int(size % spillEncryptChunkBytes)
		if rem > 0 && chunkIdx < len(e.epochs) && e.epochs[chunkIdx] != 0 {
			chunkStart := int64(chunkIdx) * spillEncryptChunkBytes
			buf := make([]byte, rem)
			defer clear(buf)
			n, readErr := e.file.ReadAt(buf, chunkStart)
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				return readErr
			}
			if n > 0 {
				newEpoch := e.nextEpoch
				e.nextEpoch++
				ctrXORChunk(e.block, e.salt, e.epochs[chunkIdx], uint64(chunkIdx), buf[:n], buf[:n], 0)
				ctrXORChunk(e.block, e.salt, newEpoch, uint64(chunkIdx), buf[:n], buf[:n], 0)
				written, writeErr := e.file.WriteAt(buf[:n], chunkStart)
				if writeErr != nil {
					return writeErr
				}
				if written != n {
					return io.ErrShortWrite
				}
				e.epochs[chunkIdx] = newEpoch
			} else {
				e.epochs[chunkIdx] = 0
			}
		}
		keep := chunkIdx
		if rem > 0 {
			keep = chunkIdx + 1
		}
		if keep < len(e.epochs) {
			clear(e.epochs[keep:])
			e.epochs = e.epochs[:keep]
		}
		e.maxWritten = size
	}
	return nil
}

func (e *encryptedSpillFile) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	err := e.file.Close()
	clear(e.key[:])
	e.salt = 0
	clear(e.epochs)
	e.epochs = nil
	e.block = nil
	e.closed = true
	return err
}
