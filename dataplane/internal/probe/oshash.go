package probe

import (
	"encoding/binary"
	"fmt"
)

const (
	// OSHashChunkSize is the fixed 64 KiB block read from both the start and end
	// of a media file when computing an OpenSubtitles Hash (OSHash).
	OSHashChunkSize = 65536

	// OSHashMinFileSize is the minimum valid file size (128 KiB) for OSHash v2.0.0.
	OSHashMinFileSize = 131072
)

// ComputeOSHash calculates the OpenSubtitles Hash (OSHash v2.0.0) from a file's
// total size and its first and last 64 KiB blocks.
//
// It enforces all four OSHash v2.0.0 safety guards and returns ("", false) when:
//  1. fileSize < 131072 (128 KiB)
//  2. len(first64K) < 65536 or len(last64K) < 65536
//  3. either 64 KiB block consists of a single repeated 8-byte pattern
//     (including all 0x00 or all 0xFF sparse/unallocated fill)
//  4. the resulting hash equals uint64(fileSize)
//
// If a caller provides slices larger than 64 KiB, the first 64 KiB of first64K
// and the last 64 KiB of last64K are hashed.
func ComputeOSHash(fileSize int64, first64K, last64K []byte) (string, bool) {
	if fileSize < OSHashMinFileSize {
		return "", false
	}
	if len(first64K) < OSHashChunkSize || len(last64K) < OSHashChunkSize {
		return "", false
	}

	head := first64K[:OSHashChunkSize]
	tail := last64K[len(last64K)-OSHashChunkSize:]

	if isRepeated8BytePattern(head) || isRepeated8BytePattern(tail) {
		return "", false
	}

	h := uint64(fileSize)
	for i := 0; i < OSHashChunkSize; i += 8 {
		h += binary.LittleEndian.Uint64(head[i : i+8])
	}
	for i := 0; i < OSHashChunkSize; i += 8 {
		h += binary.LittleEndian.Uint64(tail[i : i+8])
	}

	if h == uint64(fileSize) {
		return "", false
	}

	return fmt.Sprintf("%016x", h), true
}

func isRepeated8BytePattern(block []byte) bool {
	if len(block) < OSHashChunkSize {
		return false
	}
	first := binary.LittleEndian.Uint64(block[:8])
	for i := 8; i < OSHashChunkSize; i += 8 {
		if binary.LittleEndian.Uint64(block[i:i+8]) != first {
			return false
		}
	}
	return true
}
