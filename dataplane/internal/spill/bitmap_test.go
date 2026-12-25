package spill

import (
	"bytes"
	"encoding/binary"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestBitmapHeaderAndCRCRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.bmap")

	// 5 MiB + 1234 bytes -> 11 chunks (last chunk partial).
	fileSize := uint64(10)*ChunkSize + 1234
	bm := NewBitmap(fileSize)
	if bm.NumChunks() != 11 {
		t.Fatalf("expected 11 chunks, got %d", bm.NumChunks())
	}

	if !bm.Set(0) {
		t.Fatalf("expected Set(0) to return true on first set")
	}
	if bm.Set(0) {
		t.Fatalf("expected Set(0) to return false when already set")
	}
	bm.Set(5)
	bm.Set(10) // partial tail chunk

	wantBytes := uint64(2)*ChunkSize + 1234
	if got := bm.BytesCached(); got != wantBytes {
		t.Fatalf("BytesCached: got %d, want %d", got, wantBytes)
	}

	if err := bm.Flush(path); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	loaded, err := LoadBitmap(path)
	if err != nil {
		t.Fatalf("LoadBitmap failed: %v", err)
	}
	if loaded.FileSize() != fileSize {
		t.Fatalf("FileSize: got %d, want %d", loaded.FileSize(), fileSize)
	}
	if loaded.ChunkShift() != DefaultChunkShift {
		t.Fatalf("ChunkShift: got %d, want %d", loaded.ChunkShift(), DefaultChunkShift)
	}
	if loaded.BytesCached() != wantBytes {
		t.Fatalf("loaded BytesCached: got %d, want %d", loaded.BytesCached(), wantBytes)
	}
	for _, idx := range []uint64{0, 5, 10} {
		if !loaded.Has(idx) {
			t.Fatalf("expected chunk %d to be set after reload", idx)
		}
	}
	for _, idx := range []uint64{1, 2, 3, 4, 6, 7, 8, 9, 11} {
		if loaded.Has(idx) {
			t.Fatalf("expected chunk %d to be unset after reload", idx)
		}
	}
}

func TestBitmapRangeCoverage(t *testing.T) {
	// 130 chunks spans 3 uint64 words (0..63, 64..127, 128..129).
	fileSize := uint64(130) * ChunkSize
	bm := NewBitmap(fileSize)

	for i := uint64(0); i < 130; i++ {
		if i == 64 {
			continue
		}
		bm.Set(i)
	}

	// Single-word covered range.
	if !bm.IsRangeCovered(0, ChunkSize*3) {
		t.Fatalf("expected [0, 3*ChunkSize) to be covered")
	}
	// Unaligned range inside covered chunks.
	if !bm.IsRangeCovered(100, ChunkSize*2+50) {
		t.Fatalf("expected unaligned [100, 2*ChunkSize+50) to be covered")
	}
	// Range crossing missing chunk 64.
	if bm.IsRangeCovered(63*ChunkSize, 65*ChunkSize) {
		t.Fatalf("expected range crossing missing chunk 64 to be uncovered")
	}
	// Multi-word range past missing chunk 64.
	if !bm.IsRangeCovered(65*ChunkSize, 130*ChunkSize) {
		t.Fatalf("expected [65*ChunkSize, 130*ChunkSize) to be covered")
	}
	// Empty, inverted, and out-of-bounds ranges.
	if bm.IsRangeCovered(10, 10) {
		t.Fatalf("expected empty range to be false")
	}
	if bm.IsRangeCovered(20, 10) {
		t.Fatalf("expected inverted range to be false")
	}
	if bm.IsRangeCovered(0, fileSize+1) {
		t.Fatalf("expected out-of-bounds range to be false")
	}
}

func TestBitmapCorruptHeaderRejection(t *testing.T) {
	bm := NewBitmap(ChunkSize * 4)
	bm.Set(1)
	raw := bm.MarshalBinary()

	tests := []struct {
		name    string
		mutate  func([]byte)
		wantErr error
	}{
		{
			name:    "truncated header",
			mutate:  func(_ []byte) {},
			wantErr: ErrTruncatedBitmap,
		},
		{
			name:    "bad magic",
			mutate:  func(b []byte) { copy(b[0:4], "XXXX") },
			wantErr: ErrInvalidMagic,
		},
		{
			name:    "bad version",
			mutate:  func(b []byte) { binary.LittleEndian.PutUint16(b[offsetVersion:offsetVersion+2], 99) },
			wantErr: ErrUnsupportedVersion,
		},
		{
			name:    "bad chunk shift",
			mutate:  func(b []byte) { b[offsetChunkShift] = 20 },
			wantErr: ErrInvalidChunkShift,
		},
		{
			name:    "bad header crc",
			mutate:  func(b []byte) { b[offsetHeaderCRC] ^= 0xFF },
			wantErr: ErrHeaderCRC,
		},
		{
			name:    "truncated payload",
			mutate:  func(_ []byte) {},
			wantErr: ErrTruncatedBitmap,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf []byte
			switch tc.name {
			case "truncated header":
				buf = append([]byte(nil), raw[:16]...)
			case "truncated payload":
				buf = append([]byte(nil), raw[:HeaderSize]...)
			default:
				buf = append([]byte(nil), raw...)
				tc.mutate(buf)
			}
			_, err := UnmarshalBitmap(buf)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestBitmapConcurrentWrites(t *testing.T) {
	const numChunks = 256
	bm := NewBitmap(uint64(numChunks) * ChunkSize)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := uint64(0); i < numChunks; i++ {
				if (i+uint64(id))%2 == 0 {
					bm.Set(i)
				}
			}
		}(g)
	}
	wg.Wait()

	if !bm.IsRangeCovered(0, uint64(numChunks)*ChunkSize) {
		t.Fatalf("expected all %d chunks covered after concurrent writes", numChunks)
	}
	if got := bm.ChunksCached(); got != numChunks {
		t.Fatalf("ChunksCached: got %d, want %d", got, numChunks)
	}
}

func TestStoreWriteAlignedAndRangeLookup(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	fileSize := uint64(8)*ChunkSize + 1024
	chunk0 := bytes.Repeat([]byte{0xAA}, int(ChunkSize))
	chunkTail := bytes.Repeat([]byte{0xBB}, 1024)

	// Unaligned write must fail.
	if err := store.WriteAligned("movie-1", fileSize, 123, chunk0); !errors.Is(err, ErrUnalignedOffset) {
		t.Fatalf("expected ErrUnalignedOffset, got %v", err)
	}

	if err := store.WriteAligned("movie-1", fileSize, 0, chunk0); err != nil {
		t.Fatalf("WriteAligned chunk 0 failed: %v", err)
	}
	if err := store.WriteAligned("movie-1", fileSize, uint64(8)*ChunkSize, chunkTail); err != nil {
		t.Fatalf("WriteAligned tail failed: %v", err)
	}

	if !store.IsRangeCovered("movie-1", 0, ChunkSize) {
		t.Fatalf("expected chunk 0 to be covered immediately")
	}
	if !store.IsRangeCovered("movie-1", uint64(8)*ChunkSize, fileSize) {
		t.Fatalf("expected partial tail chunk to be covered")
	}
	if store.IsRangeCovered("movie-1", 0, ChunkSize*2) {
		t.Fatalf("expected chunk 1 to be uncovered")
	}

	stats := store.Stats()
	if stats.Hits != 2 || stats.Misses != 1 {
		t.Fatalf("Stats hits/misses: got %d/%d, want 2/1", stats.Hits, stats.Misses)
	}
	if stats.BytesCached != ChunkSize+1024 {
		t.Fatalf("Stats BytesCached: got %d, want %d", stats.BytesCached, ChunkSize+1024)
	}

	// Verify read-back matches written bytes.
	got := make([]byte, 16)
	if _, err := store.ReadAt("movie-1", uint64(8)*ChunkSize, got); err != nil {
		t.Fatalf("ReadAt failed: %v", err)
	}
	if !bytes.Equal(got, chunkTail[:16]) {
		t.Fatalf("ReadAt data mismatch")
	}

	// Verify LastTouch is populated and monotonic on access.
	entry := store.Entry("movie-1")
	firstTouch := entry.LastTouch.Load()
	if firstTouch <= 0 {
		t.Fatalf("expected positive LastTouch, got %d", firstTouch)
	}
	time.Sleep(time.Millisecond)
	_ = store.IsRangeCovered("movie-1", 0, ChunkSize)
	if entry.LastTouch.Load() < firstTouch {
		t.Fatalf("expected LastTouch to advance")
	}
}

func TestStoreEvictMiddleHolePunchPreservesHeadAndTail(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	const totalChunks = 10
	fileSize := uint64(totalChunks) * ChunkSize
	chunk := bytes.Repeat([]byte{0x5A}, int(ChunkSize))

	for i := uint64(0); i < totalChunks; i++ {
		if err := store.WriteAligned("title-a", fileSize, i*ChunkSize, chunk); err != nil {
			t.Fatalf("WriteAligned chunk %d failed: %v", i, err)
		}
	}

	// Pinned titles must refuse eviction.
	if err := store.SetPinned("title-a", true); err != nil {
		t.Fatalf("SetPinned failed: %v", err)
	}
	if _, err := store.EvictMiddleHolePunch("title-a"); !errors.Is(err, ErrPinned) {
		t.Fatalf("expected ErrPinned, got %v", err)
	}

	// Unpin and evict middle chunks (4, 5, 6, 7).
	if err := store.SetPinned("title-a", false); err != nil {
		t.Fatalf("SetPinned(false) failed: %v", err)
	}
	evicted, err := store.EvictMiddleHolePunch("title-a")
	if err != nil {
		t.Fatalf("EvictMiddleHolePunch failed: %v", err)
	}
	wantEvicted := int64(totalChunks-HeadPreserveChunks-TailPreserveChunks) * int64(ChunkSize)
	if evicted != wantEvicted {
		t.Fatalf("evicted bytes: got %d, want %d", evicted, wantEvicted)
	}

	entry := store.Entry("title-a")
	// First 2 MiB (chunks 0..3) preserved.
	for i := uint64(0); i < HeadPreserveChunks; i++ {
		if !entry.Bitmap.Has(i) {
			t.Fatalf("expected head chunk %d preserved", i)
		}
	}
	// Middle chunks (4..7) evicted.
	for i := HeadPreserveChunks; i < totalChunks-TailPreserveChunks; i++ {
		if entry.Bitmap.Has(i) {
			t.Fatalf("expected middle chunk %d evicted", i)
		}
	}
	// Last 1 MiB (chunks 8..9) preserved.
	for i := totalChunks - TailPreserveChunks; i < totalChunks; i++ {
		if !entry.Bitmap.Has(i) {
			t.Fatalf("expected tail chunk %d preserved", i)
		}
	}

	// Reload persisted .bmap and confirm head/tail state survived disk round-trip.
	reloaded, err := LoadBitmap(entry.BitmapPath)
	if err != nil {
		t.Fatalf("LoadBitmap after eviction failed: %v", err)
	}
	if reloaded.ChunksCached() != HeadPreserveChunks+TailPreserveChunks {
		t.Fatalf("reloaded ChunksCached: got %d, want %d", reloaded.ChunksCached(), HeadPreserveChunks+TailPreserveChunks)
	}
}
