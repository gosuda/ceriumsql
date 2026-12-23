package runtime

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"slices"
	"sync"
)

const (
	ioChunkBytes           = 64 << 10
	spillEncryptChunkBytes = 64 << 10 // 4096 AES blocks per chunk (12-bit block index)
)

// SpillFile must obey os.File's positional I/O and truncate contracts. A failed
// write may change only the requested extent. CreateTemp returns an empty file
// in the supplied directory; implementations must not fall back to another path.
type SpillFile interface {
	Name() string
	ReadAt([]byte, int64) (int, error)
	WriteAt([]byte, int64) (int, error)
	Truncate(int64) error
	Stat() (os.FileInfo, error)
	Close() error
}

type FileSystem interface {
	CreateTemp(directory, pattern string) (SpillFile, error)
	Remove(name string) error
}

type OSFileSystem struct{}

func (OSFileSystem) CreateTemp(directory, pattern string) (SpillFile, error) {
	if directory == "" {
		return nil, ErrInvalidConfig
	}
	file, err := os.CreateTemp(directory, pattern)
	if err != nil {
		return nil, err
	}
	encrypted, err := newEncryptedSpillFile(file)
	if err != nil {
		name := file.Name()
		_ = file.Close()
		_ = os.Remove(name)
		return nil, err
	}
	return encrypted, nil
}
func (OSFileSystem) Remove(name string) error { return os.Remove(name) }

// encryptedSpillFile wraps an OS temporary spill file with seekable AES-256-CTR
// encryption using an ephemeral random key and per-chunk monotonic epochs.
// It produces zero byte expansion, supports concurrent ReadAt under RLock,
// performs O(1) Truncate (re-encrypting at most one partial boundary chunk to
// prevent CTR keystream reuse), and zeroes key material on Close.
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

func (e *encryptedSpillFile) Name() string { return e.file.Name() }

func (e *encryptedSpillFile) Stat() (os.FileInfo, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, os.ErrClosed
	}
	return e.file.Stat()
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
	// If writing past maxWritten leaves a gap after a partial encrypted tail chunk,
	// encrypt zeros across that chunk's tail so ReadAt returns 0x00 instead of keystream.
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
		// If we activated a previously sparse chunk inside an already-extended file,
		// encrypt the logical zero tail of this chunk up to maxWritten.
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

// Spill owns the writer reference. Close prevents new readers/writes, but the
// file and its charge survive until the last admitted Reader closes. WaitClosed
// joins physical cleanup. Query.Close performs both operations for every file.
type Spill struct {
	query       *Query
	file        SpillFile
	claim       *Reservation
	mu          sync.RWMutex
	size        int64
	readers     int
	ownerClosed bool
	fenced      error
	cleanupErr  error
	done        chan struct{}
	cleaned     bool
}

func (q *Query) NewSpill(ctx context.Context) (*Spill, error) {
	q.mu.Lock()
	if q.closed || q.Context().Err() != nil {
		q.mu.Unlock()
		return nil, errors.Join(ErrClosed, context.Cause(q.Context()))
	}
	if ctx.Err() != nil {
		q.mu.Unlock()
		return nil, context.Cause(ctx)
	}
	if q.config.SpillMode == SpillDisabled {
		q.mu.Unlock()
		return nil, resourceError("53200", "create query spill", ErrSpillDisabled)
	}
	if len(q.files)+q.pendingFiles == q.config.MaxFiles {
		q.mu.Unlock()
		return nil, resourceError("53200", "admit spill file", ErrBudget)
	}
	claim, err := q.spill.reserve(0)
	if err != nil {
		q.mu.Unlock()
		return nil, err
	}
	q.pendingFiles++
	q.creatingSpills.Add(1)
	defer q.creatingSpills.Done()
	dir := q.config.Directory
	fs := q.fs
	q.mu.Unlock()

	file, err := fs.CreateTemp(dir, "ceriumsql-query-*")
	if err != nil {
		claim.Release()
		q.mu.Lock()
		q.pendingFiles--
		q.mu.Unlock()
		return nil, diskError("create query spill", err)
	}

	q.mu.Lock()
	q.pendingFiles--
	cancelErr := errors.Join(context.Cause(ctx), context.Cause(q.Context()))
	if q.closed || cancelErr != nil {
		closed := q.closed
		q.mu.Unlock()
		closeErr := file.Close()
		removeErr := fs.Remove(file.Name())
		if errors.Is(removeErr, os.ErrNotExist) {
			removeErr = nil
		}
		if closeErr == nil && removeErr == nil {
			claim.Release()
		}
		cleanupErr := errors.Join(diskError("close query spill", closeErr), diskError("remove query spill", removeErr))
		if cleanupErr != nil {
			q.mu.Lock()
			if q.firstCleanup == nil {
				q.firstCleanup = cleanupErr
			}
			q.mu.Unlock()
		}
		var baseErr error
		if closed {
			baseErr = errors.Join(ErrClosed, cancelErr)
		} else {
			baseErr = cancelErr
		}
		return nil, errors.Join(baseErr, cleanupErr)
	}
	spill := &Spill{query: q, file: file, claim: claim, done: make(chan struct{})}
	q.files[spill] = struct{}{}
	q.peakFiles = max(q.peakFiles, len(q.files))
	q.mu.Unlock()
	return spill, nil
}

func (s *Spill) check(ctx context.Context) error {
	if s.cleaned || s.ownerClosed {
		return ErrClosed
	}
	if s.fenced != nil {
		return s.fenced
	}
	return s.checkContext(ctx)
}

func (s *Spill) checkContext(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return context.Cause(s.query.Context())
}

func (s *Spill) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

// Append is atomic with respect to readers. It charges the complete requested
// extent before writing and truncates back on failure, including cancellation.
// Failed restoration fences all further I/O and conservatively retains charge.
func (s *Spill) Append(ctx context.Context, data []byte) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(ctx); err != nil {
		return 0, err
	}
	offset := s.size
	if int64(len(data)) > math.MaxInt64-offset {
		return 0, resourceError("53200", "grow spill extent", ErrBudget)
	}
	if len(data) == 0 {
		return offset, nil
	}
	if err := s.claim.Resize(offset + int64(len(data))); err != nil {
		return 0, err
	}
	written := 0
	for written < len(data) {
		if err := s.checkContext(ctx); err != nil {
			return 0, s.restore(offset, err)
		}
		end := written + min(ioChunkBytes, len(data)-written)
		n, err := s.file.WriteAt(data[written:end], offset+int64(written))
		if err == nil && n != end-written {
			err = io.ErrShortWrite
		}
		if err != nil {
			return 0, s.restore(offset, diskError("append query spill", err))
		}
		written = end
	}
	if err := s.checkContext(ctx); err != nil {
		return 0, s.restore(offset, err)
	}
	s.size += int64(len(data))
	return offset, nil
}

func (s *Spill) restore(size int64, cause error) error {
	if err := s.file.Truncate(size); err != nil {
		stat, statErr := s.file.Stat()
		if statErr == nil {
			s.size = stat.Size()
		}
		s.fenced = errors.Join(ErrFenced, cause, diskError("restore query spill extent", err), diskError("inspect failed spill extent", statErr))
		return s.fenced
	}
	s.size = size
	return errors.Join(cause, s.claim.Resize(size))
}

// Truncate only shrinks; readers forbid shrinkage so their captured extents
// remain immutable. Append is the sole growth path and cannot create holes.
func (s *Spill) Truncate(ctx context.Context, size int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(ctx); err != nil {
		return err
	}
	if size < 0 || size > s.size {
		return ErrInvalidConfig
	}
	if s.readers != 0 {
		return ErrReadersActive
	}
	if size == s.size {
		return nil
	}
	if err := s.file.Truncate(size); err != nil {
		// Unlike append rollback, lost bytes cannot be reconstructed.
		s.fenced = errors.Join(ErrFenced, diskError("truncate query spill", err))
		if stat, statErr := s.file.Stat(); statErr == nil {
			s.size = stat.Size()
		} else {
			s.fenced = errors.Join(s.fenced, diskError("inspect failed spill extent", statErr))
		}
		return s.fenced
	}
	s.size = size
	return s.claim.Resize(size)
}

func (s *Spill) ReadAt(ctx context.Context, data []byte, offset int64) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.check(ctx); err != nil {
		return 0, err
	}
	return s.readAt(ctx, data, offset, s.size)
}

func (s *Spill) readAt(ctx context.Context, data []byte, offset, limit int64) (int, error) {
	if err := s.checkContext(ctx); err != nil {
		return 0, err
	}
	if offset < 0 {
		return 0, ErrInvalidConfig
	}
	if len(data) == 0 {
		return 0, nil
	}
	if offset >= limit {
		return 0, io.EOF
	}
	length := int(min(int64(len(data)), limit-offset))
	read := 0
	for read < length {
		if err := s.checkContext(ctx); err != nil {
			return read, err
		}
		chunk := min(ioChunkBytes, length-read)
		end := read + chunk
		n, err := s.file.ReadAt(data[read:end], offset+int64(read))
		if n < 0 || n > end-read {
			return read, diskError("read query spill", io.ErrUnexpectedEOF)
		}
		read += n
		if err != nil {
			if errors.Is(err, io.EOF) {
				return read, err
			}
			return read, diskError("read query spill", err)
		}
		if n != chunk {
			return read, diskError("read query spill", io.ErrUnexpectedEOF)
		}
	}
	if err := s.checkContext(ctx); err != nil {
		return read, err
	}
	if read != len(data) {
		return read, io.EOF
	}
	return read, nil
}

// Reader holds one immutable prefix and no additional OS file descriptor.
// Its lifetime is independently admitted against the query reader limit.
type Reader struct {
	spill  *Spill
	limit  int64
	closed bool
}

func (s *Spill) Reader(ctx context.Context) (*Reader, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(ctx); err != nil {
		return nil, err
	}
	q := s.query
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil, ErrClosed
	}
	if q.readers == q.config.MaxReaders {
		return nil, resourceError("53200", "admit spill reader", ErrBudget)
	}
	s.readers++
	q.readers++
	q.peakReaders = max(q.peakReaders, q.readers)
	return &Reader{spill: s, limit: s.size}, nil
}

func (r *Reader) ReadAt(ctx context.Context, data []byte, offset int64) (int, error) {
	s := r.spill
	s.mu.RLock()
	defer s.mu.RUnlock()
	if r.closed || s.cleaned {
		return 0, ErrClosed
	}
	if s.fenced != nil {
		return 0, s.fenced
	}
	return s.readAt(ctx, data, offset, r.limit)
}

func (r *Reader) Close() error {
	s := r.spill
	s.mu.Lock()
	defer s.mu.Unlock()
	if !r.closed {
		r.closed = true
		s.readers--
		s.query.mu.Lock()
		s.query.readers--
		s.query.mu.Unlock()
	}
	if s.ownerClosed && s.readers == 0 {
		s.cleanup()
	}
	return s.cleanupErr
}

func (s *Spill) cleanup() {
	if s.cleaned {
		return
	}
	s.cleaned = true
	closeErr := s.file.Close()
	removeErr := s.query.fs.Remove(s.file.Name())
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	// Reclaim only when both the directory entry and open descriptor are gone.
	if closeErr == nil && removeErr == nil {
		s.claim.Release()
	}
	s.cleanupErr = errors.Join(s.fenced, diskError("close query spill", closeErr), diskError("remove query spill", removeErr))
	s.query.mu.Lock()
	delete(s.query.files, s)
	if s.cleanupErr != nil && s.query.firstCleanup == nil {
		s.query.firstCleanup = s.cleanupErr
	}
	s.query.mu.Unlock()
	close(s.done)
}

func (s *Spill) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ownerClosed = true
	if s.readers == 0 {
		s.cleanup()
	}
	return s.cleanupErr
}

func (s *Spill) WaitClosed() error {
	<-s.done
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cleanupErr
}
