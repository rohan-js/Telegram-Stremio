// Package spill provides a sparse, chunk-aligned local disk spill cache backed
// by a thread-safe atomic binary extent bitmap (.bmap).
package spill

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/bits"
	"os"
	"path/filepath"
	"sync/atomic"
)

const (
	// HeaderSize is the fixed byte length of the .bmap header.
	HeaderSize = 64

	// BitmapMagic identifies a valid Telegram-Stremio binary extent bitmap file.
	BitmapMagic = "TGB1"

	// BitmapVersion is the supported .bmap format version.
	BitmapVersion uint16 = 1

	// DefaultChunkShift is log2(ChunkSize), giving 512 KiB chunks.
	DefaultChunkShift uint8 = 19

	// ChunkSize is the spill chunk granularity in bytes (512 KiB).
	ChunkSize uint64 = 1 << DefaultChunkShift

	offsetMagic      = 0  // [0:4]   "TGB1"
	offsetVersion    = 4  // [4:6]   uint16 LE (= 1)
	offsetChunkShift = 6  // [6]     uint8 (= 19)
	offsetFileSize   = 8  // [8:16]  uint64 LE
	offsetHeaderCRC  = 16 // [16:20] uint32 LE (IEEE CRC-32 with [16:20] zeroed)
)

var (
	// ErrInvalidMagic is returned when a .bmap header lacks the "TGB1" magic bytes.
	ErrInvalidMagic = errors.New("spill: invalid bitmap magic")
	// ErrUnsupportedVersion is returned when a .bmap header version is not supported.
	ErrUnsupportedVersion = errors.New("spill: unsupported bitmap version")
	// ErrInvalidChunkShift is returned when a .bmap header chunk shift does not match DefaultChunkShift.
	ErrInvalidChunkShift = errors.New("spill: invalid bitmap chunk shift")
	// ErrHeaderCRC is returned when a .bmap header CRC-32 check fails.
	ErrHeaderCRC = errors.New("spill: bitmap header crc32 mismatch")
	// ErrTruncatedBitmap is returned when a .bmap file is shorter than its header or expected payload.
	ErrTruncatedBitmap = errors.New("spill: truncated bitmap file")
)

// Bitmap tracks which 512 KiB chunks of a sparse file have been durably written
// to the companion .ranges.bin file. All chunk operations are lock-free and
// safe for concurrent use.
type Bitmap struct {
	fileSize   uint64
	chunkShift uint8
	chunkSize  uint64
	numChunks  uint64
	words      []atomic.Uint64
}

// NewBitmap allocates an empty thread-safe bitmap for a file of fileSize bytes
// using DefaultChunkShift (512 KiB chunks).
func NewBitmap(fileSize uint64) *Bitmap {
	numChunks := calcNumChunks(fileSize, ChunkSize)
	numWords := calcNumWords(numChunks)
	return &Bitmap{
		fileSize:   fileSize,
		chunkShift: DefaultChunkShift,
		chunkSize:  ChunkSize,
		numChunks:  numChunks,
		words:      make([]atomic.Uint64, numWords),
	}
}

func calcNumChunks(fileSize, chunkSize uint64) uint64 {
	if fileSize == 0 {
		return 0
	}
	return (fileSize-1)/chunkSize + 1
}

func calcNumWords(numChunks uint64) uint64 {
	if numChunks == 0 {
		return 0
	}
	return (numChunks-1)/64 + 1
}

func bitmapByteLen(numChunks uint64) uint64 {
	if numChunks == 0 {
		return 0
	}
	return (numChunks-1)/8 + 1
}

// FileSize returns the total logical size of the tracked file in bytes.
func (b *Bitmap) FileSize() uint64 {
	return b.fileSize
}

// ChunkShift returns log2 of the chunk size in bytes.
func (b *Bitmap) ChunkShift() uint8 {
	return b.chunkShift
}

// ChunkSize returns the chunk size in bytes.
func (b *Bitmap) ChunkSize() uint64 {
	return b.chunkSize
}

// NumChunks returns the total number of chunks covering FileSize.
func (b *Bitmap) NumChunks() uint64 {
	return b.numChunks
}

// Set atomically marks chunkIdx as present. It returns true if the bit
// transitioned from 0 to 1, or false if it was already set or out of bounds.
func (b *Bitmap) Set(chunkIdx uint64) bool {
	if chunkIdx >= b.numChunks {
		return false
	}
	wordIdx := chunkIdx >> 6
	mask := uint64(1) << (chunkIdx & 63)
	old := b.words[wordIdx].Or(mask)
	return (old & mask) == 0
}

// Clear atomically clears chunkIdx. It returns true if the bit transitioned
// from 1 to 0, or false if it was already clear or out of bounds.
func (b *Bitmap) Clear(chunkIdx uint64) bool {
	if chunkIdx >= b.numChunks {
		return false
	}
	wordIdx := chunkIdx >> 6
	mask := uint64(1) << (chunkIdx & 63)
	old := b.words[wordIdx].And(^mask)
	return (old & mask) != 0
}

// Has atomically reports whether chunkIdx is marked as present.
func (b *Bitmap) Has(chunkIdx uint64) bool {
	if chunkIdx >= b.numChunks {
		return false
	}
	wordIdx := chunkIdx >> 6
	mask := uint64(1) << (chunkIdx & 63)
	return (b.words[wordIdx].Load() & mask) != 0
}

// IsRangeCovered reports whether every chunk overlapping the half-open byte
// range [start, end) is marked as present. Empty, inverted, or out-of-bounds
// ranges return false.
func (b *Bitmap) IsRangeCovered(start, end uint64) bool {
	if end <= start || start >= b.fileSize || end > b.fileSize {
		return false
	}
	firstChunk := start >> b.chunkShift
	lastChunk := (end - 1) >> b.chunkShift

	firstWord := firstChunk >> 6
	lastWord := lastChunk >> 6
	firstBit := firstChunk & 63
	lastBit := lastChunk & 63

	if firstWord == lastWord {
		span := lastBit - firstBit + 1
		var mask uint64
		if span == 64 {
			mask = ^uint64(0)
		} else {
			mask = ((uint64(1) << span) - 1) << firstBit
		}
		return (b.words[firstWord].Load() & mask) == mask
	}

	firstMask := ^uint64(0) << firstBit
	if (b.words[firstWord].Load() & firstMask) != firstMask {
		return false
	}
	for w := firstWord + 1; w < lastWord; w++ {
		if b.words[w].Load() != ^uint64(0) {
			return false
		}
	}
	lastMask := ^uint64(0) >> (63 - lastBit)
	return (b.words[lastWord].Load() & lastMask) == lastMask
}

// ChunksCached returns the number of chunks currently marked as present.
func (b *Bitmap) ChunksCached() uint64 {
	var total uint64
	for i := range b.words {
		total += uint64(bits.OnesCount64(b.words[i].Load()))
	}
	return total
}

// BytesCached returns the exact number of cached bytes represented by the
// bitmap, accounting for a shorter final chunk when FileSize is not a multiple
// of ChunkSize.
func (b *Bitmap) BytesCached() uint64 {
	if b.numChunks == 0 {
		return 0
	}
	cached := b.ChunksCached() * b.chunkSize
	if tailBytes := b.fileSize % b.chunkSize; tailBytes != 0 && b.Has(b.numChunks-1) {
		cached -= b.chunkSize - tailBytes
	}
	return cached
}

// MarshalBinary encodes the 64-byte header and packed little-endian bitmap bytes.
func (b *Bitmap) MarshalBinary() []byte {
	payloadLen := bitmapByteLen(b.numChunks)
	out := make([]byte, HeaderSize+payloadLen)
	encodeHeader(out[:HeaderSize], b.fileSize, b.chunkShift)

	payload := out[HeaderSize:]
	for i := range b.words {
		w := b.words[i].Load()
		base := uint64(i) * 8
		for j := uint64(0); j < 8 && base+j < payloadLen; j++ {
			payload[base+j] = byte(w >> (j * 8))
		}
	}
	return out
}

// Flush atomically writes the bitmap to path by writing to path+".tmp",
// fsyncing, closing, and renaming into place.
func (b *Bitmap) Flush(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("spill: mkdir for bitmap: %w", err)
	}
	data := b.MarshalBinary()
	tmpPath := path + ".tmp"

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("spill: create temp bitmap: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("spill: write temp bitmap: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("spill: sync temp bitmap: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("spill: close temp bitmap: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("spill: rename bitmap: %w", err)
	}
	return nil
}

// LoadBitmap reads and validates a .bmap file from path.
func LoadBitmap(path string) (*Bitmap, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("spill: read bitmap: %w", err)
	}
	return UnmarshalBitmap(data)
}

// UnmarshalBitmap validates a raw .bmap byte slice and returns its Bitmap.
func UnmarshalBitmap(data []byte) (*Bitmap, error) {
	if len(data) < HeaderSize {
		return nil, ErrTruncatedBitmap
	}
	fileSize, chunkShift, err := parseHeader(data[:HeaderSize])
	if err != nil {
		return nil, err
	}
	chunkSize := uint64(1) << chunkShift
	numChunks := calcNumChunks(fileSize, chunkSize)
	expectedPayload := bitmapByteLen(numChunks)
	if uint64(len(data)-HeaderSize) < expectedPayload {
		return nil, ErrTruncatedBitmap
	}

	bm := &Bitmap{
		fileSize:   fileSize,
		chunkShift: chunkShift,
		chunkSize:  chunkSize,
		numChunks:  numChunks,
		words:      make([]atomic.Uint64, calcNumWords(numChunks)),
	}
	payload := data[HeaderSize : HeaderSize+expectedPayload]
	for i := range bm.words {
		var w uint64
		base := uint64(i) * 8
		for j := uint64(0); j < 8 && base+j < expectedPayload; j++ {
			w |= uint64(payload[base+j]) << (j * 8)
		}
		bm.words[i].Store(w)
	}
	// Mask off any trailing padding bits beyond numChunks in the final word.
	if rem := numChunks & 63; rem != 0 && len(bm.words) > 0 {
		last := len(bm.words) - 1
		mask := (uint64(1) << rem) - 1
		bm.words[last].And(mask)
	}
	return bm, nil
}

func encodeHeader(dst []byte, fileSize uint64, chunkShift uint8) {
	clear(dst[:HeaderSize])
	copy(dst[offsetMagic:offsetMagic+4], BitmapMagic)
	binary.LittleEndian.PutUint16(dst[offsetVersion:offsetVersion+2], BitmapVersion)
	dst[offsetChunkShift] = chunkShift
	binary.LittleEndian.PutUint64(dst[offsetFileSize:offsetFileSize+8], fileSize)
	crc := crc32.ChecksumIEEE(dst[:HeaderSize])
	binary.LittleEndian.PutUint32(dst[offsetHeaderCRC:offsetHeaderCRC+4], crc)
}

func parseHeader(src []byte) (fileSize uint64, chunkShift uint8, err error) {
	if len(src) < HeaderSize {
		return 0, 0, ErrTruncatedBitmap
	}
	if string(src[offsetMagic:offsetMagic+4]) != BitmapMagic {
		return 0, 0, ErrInvalidMagic
	}
	version := binary.LittleEndian.Uint16(src[offsetVersion : offsetVersion+2])
	if version != BitmapVersion {
		return 0, 0, fmt.Errorf("%w: %d", ErrUnsupportedVersion, version)
	}
	chunkShift = src[offsetChunkShift]
	if chunkShift != DefaultChunkShift {
		return 0, 0, fmt.Errorf("%w: %d", ErrInvalidChunkShift, chunkShift)
	}
	storedCRC := binary.LittleEndian.Uint32(src[offsetHeaderCRC : offsetHeaderCRC+4])
	var tmp [HeaderSize]byte
	copy(tmp[:], src[:HeaderSize])
	tmp[offsetHeaderCRC] = 0
	tmp[offsetHeaderCRC+1] = 0
	tmp[offsetHeaderCRC+2] = 0
	tmp[offsetHeaderCRC+3] = 0
	if computed := crc32.ChecksumIEEE(tmp[:]); computed != storedCRC {
		return 0, 0, fmt.Errorf("%w: stored=0x%08x computed=0x%08x", ErrHeaderCRC, storedCRC, computed)
	}
	fileSize = binary.LittleEndian.Uint64(src[offsetFileSize : offsetFileSize+8])
	return fileSize, chunkShift, nil
}
