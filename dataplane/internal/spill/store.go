package spill

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// HeadPreserveChunks protects the first 2 MiB (4 x 512 KiB) during eviction.
	HeadPreserveChunks uint64 = 4
	// TailPreserveChunks protects the last 1 MiB (2 x 512 KiB) during eviction.
	TailPreserveChunks uint64 = 2
)

var (
	// ErrInvalidKey is returned when a fileKey is empty.
	ErrInvalidKey = errors.New("spill: invalid file key")
	// ErrUnalignedOffset is returned when WriteAligned receives an offset not aligned to ChunkSize.
	ErrUnalignedOffset = errors.New("spill: offset is not aligned to chunk size")
	// ErrOutOfBounds is returned when a write exceeds the declared fileSize.
	ErrOutOfBounds = errors.New("spill: write range exceeds file size")
	// ErrSizeMismatch is returned when an existing entry's fileSize differs from the requested size.
	ErrSizeMismatch = errors.New("spill: file size mismatch for existing entry")
	// ErrNotFound is returned when the requested fileKey is not present in the store.
	ErrNotFound = errors.New("spill: entry not found")
	// ErrPinned is returned when attempting to evict a pinned entry.
	ErrPinned = errors.New("spill: cannot evict pinned entry")
	// ErrHolePunchUnsupported is returned by the platform punchHole helper on non-Linux OSes.
	ErrHolePunchUnsupported = errors.New("spill: fallocate hole punching is not supported on this platform")
)

// Stats snapshots aggregate cache counters across the store.
type Stats struct {
	Hits        uint64
	Misses      uint64
	Entries     int
	BytesCached uint64
}

// Entry represents one sparse cached file (.ranges.bin) and its bitmap (.bmap).
type Entry struct {
	Key        string
	FileSize   uint64
	DataPath   string
	BitmapPath string
	Bitmap     *Bitmap
	Pinned     atomic.Bool
	LastTouch  atomic.Int64

	mu   sync.Mutex
	file *os.File
}

// Store manages sparse .ranges.bin files and their companion .bmap bitmaps.
type Store struct {
	dir string

	mu      sync.RWMutex
	entries map[string]*Entry

	hits   atomic.Uint64
	misses atomic.Uint64
}

// NewStore creates a Store rooted at dir, creating the directory if needed.
func NewStore(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("spill: create store dir: %w", err)
	}
	return &Store{
		dir:     dir,
		entries: make(map[string]*Entry),
	}, nil
}

// WriteAligned writes data immediately to the sparse .ranges.bin file at
// alignedOffset (via WriteAt / pwrite) and atomically marks every fully covered
// chunk (or final partial chunk matching fileSize) in the companion Bitmap.
func (s *Store) WriteAligned(fileKey string, fileSize uint64, alignedOffset uint64, data []byte) error {
	if fileKey == "" {
		return ErrInvalidKey
	}
	if alignedOffset%ChunkSize != 0 {
		return fmt.Errorf("%w: %d", ErrUnalignedOffset, alignedOffset)
	}
	if len(data) == 0 {
		return nil
	}
	dataLen := uint64(len(data))
	if dataLen > fileSize || alignedOffset > fileSize-dataLen {
		return fmt.Errorf("%w: offset=%d len=%d size=%d", ErrOutOfBounds, alignedOffset, dataLen, fileSize)
	}

	entry, err := s.getOrCreateEntry(fileKey, fileSize)
	if err != nil {
		return err
	}

	entry.mu.Lock()
	f := entry.file
	if f == nil {
		entry.mu.Unlock()
		return fmt.Errorf("spill: entry file is closed for %s", fileKey)
	}
	_, err = f.WriteAt(data, int64(alignedOffset))
	entry.mu.Unlock()
	if err != nil {
		return fmt.Errorf("spill: write aligned chunk: %w", err)
	}

	start := alignedOffset
	end := alignedOffset + dataLen
	firstChunk := start >> DefaultChunkShift
	lastChunk := (end - 1) >> DefaultChunkShift
	for idx := firstChunk; idx <= lastChunk; idx++ {
		chunkStart := idx << DefaultChunkShift
		chunkEnd := chunkStart + ChunkSize
		if chunkEnd > fileSize {
			chunkEnd = fileSize
		}
		if start <= chunkStart && end >= chunkEnd {
			entry.Bitmap.Set(idx)
		}
	}
	entry.LastTouch.Store(time.Now().UnixNano())
	return nil
}

// ReadAt reads len(p) bytes starting at offset from the sparse .ranges.bin file
// for fileKey. Callers should check IsRangeCovered first to avoid reading holes.
func (s *Store) ReadAt(fileKey string, offset uint64, p []byte) (int, error) {
	entry := s.getEntry(fileKey)
	if entry == nil {
		return 0, ErrNotFound
	}
	entry.mu.Lock()
	f := entry.file
	entry.mu.Unlock()
	if f == nil {
		return 0, fmt.Errorf("spill: entry file is closed for %s", fileKey)
	}
	n, err := f.ReadAt(p, int64(offset))
	entry.LastTouch.Store(time.Now().UnixNano())
	return n, err
}

// IsRangeCovered performs an O(1)-per-word atomic bitset check for the
// half-open byte range [start, end), updating hit/miss counters and LRU
// LastTouch timestamp.
func (s *Store) IsRangeCovered(fileKey string, start, end uint64) bool {
	entry := s.getEntry(fileKey)
	if entry == nil {
		s.misses.Add(1)
		return false
	}
	entry.LastTouch.Store(time.Now().UnixNano())
	if entry.Bitmap.IsRangeCovered(start, end) {
		s.hits.Add(1)
		return true
	}
	s.misses.Add(1)
	return false
}

// SetPinned marks or unmarks fileKey as pinned so EvictMiddleHolePunch skips it.
func (s *Store) SetPinned(fileKey string, pinned bool) error {
	entry := s.getEntry(fileKey)
	if entry == nil {
		return ErrNotFound
	}
	entry.Pinned.Store(pinned)
	return nil
}

// Entry returns the cached Entry metadata for fileKey, or nil if absent.
func (s *Store) Entry(fileKey string) *Entry {
	return s.getEntry(fileKey)
}

// Stats returns a snapshot of store hit/miss counters and total cached bytes.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var totalBytes uint64
	for _, e := range s.entries {
		totalBytes += e.Bitmap.BytesCached()
	}
	return Stats{
		Hits:        s.hits.Load(),
		Misses:      s.misses.Load(),
		Entries:     len(s.entries),
		BytesCached: totalBytes,
	}
}

// EvictMiddleHolePunch reclaims the middle chunks of an unpinned title via
// Linux fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE), always
// preserving the first 2 MiB (HeadPreserveChunks = 4) and last 1 MiB
// (TailPreserveChunks = 2). On non-Linux platforms, the bitmap bits are still
// cleared and flushed while skipping OS block deallocation.
// It returns the number of logical bytes whose bitmap bits were cleared.
func (s *Store) EvictMiddleHolePunch(fileKey string) (int64, error) {
	entry := s.getEntry(fileKey)
	if entry == nil {
		return 0, ErrNotFound
	}
	if entry.Pinned.Load() {
		return 0, ErrPinned
	}

	numChunks := entry.Bitmap.NumChunks()
	if numChunks <= HeadPreserveChunks+TailPreserveChunks {
		return 0, nil
	}

	evictStartChunk := HeadPreserveChunks
	evictEndChunk := numChunks - TailPreserveChunks
	byteOffset := int64(evictStartChunk << DefaultChunkShift)
	byteLen := int64((evictEndChunk - evictStartChunk) << DefaultChunkShift)

	entry.mu.Lock()
	f := entry.file
	if f == nil {
		entry.mu.Unlock()
		return 0, fmt.Errorf("spill: entry file is closed for %s", fileKey)
	}
	if err := punchHole(f, byteOffset, byteLen); err != nil && !errors.Is(err, ErrHolePunchUnsupported) {
		entry.mu.Unlock()
		return 0, fmt.Errorf("spill: punch hole: %w", err)
	}
	entry.mu.Unlock()

	var evictedChunks int64
	for idx := evictStartChunk; idx < evictEndChunk; idx++ {
		if entry.Bitmap.Clear(idx) {
			evictedChunks++
		}
	}
	if err := entry.Bitmap.Flush(entry.BitmapPath); err != nil {
		return evictedChunks * int64(ChunkSize), err
	}
	return evictedChunks * int64(ChunkSize), nil
}

// Flush atomically persists the .bmap file for fileKey.
func (s *Store) Flush(fileKey string) error {
	entry := s.getEntry(fileKey)
	if entry == nil {
		return ErrNotFound
	}
	return entry.Bitmap.Flush(entry.BitmapPath)
}

// FlushAll atomically persists all .bmap files in the store.
func (s *Store) FlushAll() error {
	s.mu.RLock()
	entries := make([]*Entry, 0, len(s.entries))
	for _, e := range s.entries {
		entries = append(entries, e)
	}
	s.mu.RUnlock()

	var firstErr error
	for _, e := range entries {
		if err := e.Bitmap.Flush(e.BitmapPath); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Close flushes all bitmaps and closes all open .ranges.bin file handles.
func (s *Store) Close() error {
	s.mu.Lock()
	entries := make([]*Entry, 0, len(s.entries))
	for _, e := range s.entries {
		entries = append(entries, e)
	}
	s.entries = make(map[string]*Entry)
	s.mu.Unlock()

	var firstErr error
	for _, e := range entries {
		if err := e.Bitmap.Flush(e.BitmapPath); err != nil && firstErr == nil {
			firstErr = err
		}
		e.mu.Lock()
		if e.file != nil {
			if err := e.file.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			e.file = nil
		}
		e.mu.Unlock()
	}
	return firstErr
}

func (s *Store) getEntry(fileKey string) *Entry {
	s.mu.RLock()
	e := s.entries[fileKey]
	s.mu.RUnlock()
	return e
}

func (s *Store) getOrCreateEntry(fileKey string, fileSize uint64) (*Entry, error) {
	s.mu.RLock()
	existing := s.entries[fileKey]
	s.mu.RUnlock()
	if existing != nil {
		if existing.FileSize != fileSize {
			return nil, fmt.Errorf("%w: have=%d want=%d", ErrSizeMismatch, existing.FileSize, fileSize)
		}
		return existing, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if existing = s.entries[fileKey]; existing != nil {
		if existing.FileSize != fileSize {
			return nil, fmt.Errorf("%w: have=%d want=%d", ErrSizeMismatch, existing.FileSize, fileSize)
		}
		return existing, nil
	}

	stem := safeFileStem(fileKey)
	dataPath := filepath.Join(s.dir, stem+".ranges.bin")
	bitmapPath := filepath.Join(s.dir, stem+".bmap")

	var bm *Bitmap
	if loaded, err := LoadBitmap(bitmapPath); err == nil && loaded.FileSize() == fileSize {
		bm = loaded
	} else {
		bm = NewBitmap(fileSize)
	}

	f, err := os.OpenFile(dataPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("spill: open ranges file: %w", err)
	}

	entry := &Entry{
		Key:        fileKey,
		FileSize:   fileSize,
		DataPath:   dataPath,
		BitmapPath: bitmapPath,
		Bitmap:     bm,
		file:       f,
	}
	entry.LastTouch.Store(time.Now().UnixNano())
	s.entries[fileKey] = entry
	return entry, nil
}

func safeFileStem(fileKey string) string {
	sum := sha256.Sum256([]byte(fileKey))
	hashSuffix := hex.EncodeToString(sum[:8])

	var b strings.Builder
	for _, r := range fileKey {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
			if b.Len() >= 24 {
				break
			}
		}
	}
	if b.Len() == 0 {
		return hashSuffix
	}
	return b.String() + "-" + hashSuffix
}
