package torrentpipe

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// DefaultSplitPartSize is 2,000 MiB (safe ceiling under Telegram's 2,000 MiB non-premium upload limit).
const DefaultSplitPartSize int64 = 2000 * 1024 * 1024

var (
	// ErrInvalidPartSize is returned when partSize <= 0.
	ErrInvalidPartSize = errors.New("torrentpipe: split part size must be positive")
	// ErrWriterClosed is returned when writing to a closed SplitWriter.
	ErrWriterClosed = errors.New("torrentpipe: split writer is closed")
)

// PartInfo describes a single output part file written by SplitWriter.
type PartInfo struct {
	Index int    `json:"index"` // 1-based (.001, .002, ...)
	Path  string `json:"path"`
	Size  int64  `json:"size"`
}

// SplitWriter streams bytes across sequential files named <basePath>.001,
// <basePath>.002, ... capped at partSize bytes per file.
type SplitWriter struct {
	mu          sync.Mutex
	basePath    string
	partSize    int64
	curFile     *os.File
	curWritten  int64
	totalBytes  int64
	parts       []PartInfo
	closed      bool
}

// NewSplitWriter constructs a SplitWriter writing to basePath.001, .002, etc.
// Passing partSize <= 0 uses DefaultSplitPartSize (2,000 MiB).
func NewSplitWriter(basePath string, partSize int64) (*SplitWriter, error) {
	if basePath == "" {
		return nil, errors.New("torrentpipe: empty base path")
	}
	if partSize <= 0 {
		partSize = DefaultSplitPartSize
	}
	if err := os.MkdirAll(filepath.Dir(basePath), 0o755); err != nil {
		return nil, fmt.Errorf("torrentpipe: create output dir: %w", err)
	}
	return &SplitWriter{
		basePath: basePath,
		partSize: partSize,
	}, nil
}

// Write splits p across as many part files as needed.
func (sw *SplitWriter) Write(p []byte) (int, error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.closed {
		return 0, ErrWriterClosed
	}

	written := 0
	for len(p) > 0 {
		if sw.curFile == nil || sw.curWritten >= sw.partSize {
			if err := sw.rotateLocked(); err != nil {
				return written, err
			}
		}

		space := sw.partSize - sw.curWritten
		chunk := p
		if int64(len(chunk)) > space {
			chunk = chunk[:space]
		}

		n, err := sw.curFile.Write(chunk)
		written += n
		sw.curWritten += int64(n)
		sw.totalBytes += int64(n)
		sw.parts[len(sw.parts)-1].Size = sw.curWritten
		if err != nil {
			return written, fmt.Errorf("torrentpipe: write part %03d: %w", len(sw.parts), err)
		}
		p = p[n:]
	}
	return written, nil
}

func (sw *SplitWriter) rotateLocked() error {
	if sw.curFile != nil {
		if err := sw.curFile.Close(); err != nil {
			return fmt.Errorf("torrentpipe: close part %03d: %w", len(sw.parts), err)
		}
		sw.curFile = nil
	}
	nextIdx := len(sw.parts) + 1
	partPath := fmt.Sprintf("%s.%03d", sw.basePath, nextIdx)
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("torrentpipe: open part %03d: %w", nextIdx, err)
	}
	sw.curFile = f
	sw.curWritten = 0
	sw.parts = append(sw.parts, PartInfo{
		Index: nextIdx,
		Path:  partPath,
		Size:  0,
	})
	return nil
}

// Close flushes and closes the active part file.
func (sw *SplitWriter) Close() error {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if sw.closed {
		return nil
	}
	sw.closed = true
	if sw.curFile != nil {
		err := sw.curFile.Close()
		sw.curFile = nil
		return err
	}
	return nil
}

// Abort closes the writer and removes all part files written so far.
func (sw *SplitWriter) Abort() error {
	sw.mu.Lock()
	sw.closed = true
	var closeErr error
	if sw.curFile != nil {
		closeErr = sw.curFile.Close()
		sw.curFile = nil
	}
	parts := append([]PartInfo(nil), sw.parts...)
	sw.parts = nil
	sw.totalBytes = 0
	sw.curWritten = 0
	sw.mu.Unlock()

	var firstErr error
	if closeErr != nil {
		firstErr = closeErr
	}
	for _, part := range parts {
		if err := os.Remove(part.Path); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Parts returns a snapshot of all part files created so far.
func (sw *SplitWriter) Parts() []PartInfo {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	out := make([]PartInfo, len(sw.parts))
	copy(out, sw.parts)
	return out
}

// TotalBytes returns the total number of bytes written across all parts.
func (sw *SplitWriter) TotalBytes() int64 {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.totalBytes
}
