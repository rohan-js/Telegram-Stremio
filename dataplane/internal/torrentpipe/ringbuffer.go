package torrentpipe

import (
	"errors"
	"io"
	"sync"
)

var (
	// ErrInvalidCapacity is returned when constructing a RingBuffer with capacity <= 0.
	ErrInvalidCapacity = errors.New("torrentpipe: ring buffer capacity must be positive")
	// ErrRangeNotResident is returned when requested bytes are not fully held in the ring buffer.
	ErrRangeNotResident = errors.New("torrentpipe: requested byte range is not resident in ring buffer")
	// ErrInvalidRange is returned when an offset or length is negative.
	ErrInvalidRange = errors.New("torrentpipe: invalid negative offset or length")
)

// RingBuffer is a bounded, concurrency-safe circular byte window indexed by
// absolute stream byte offsets. It never grows beyond its configured capacity.
type RingBuffer struct {
	mu       sync.RWMutex
	buf      []byte
	cap      int64
	base     int64 // lowest absolute offset retained
	end      int64 // exclusive upper bound of contiguous data written from base
	totalLen int64 // number of valid bytes currently stored (end - base, clamped to cap)
}

// NewRingBuffer allocates a RingBuffer with fixed byte capacity.
func NewRingBuffer(capacity int64) (*RingBuffer, error) {
	if capacity <= 0 {
		return nil, ErrInvalidCapacity
	}
	return &RingBuffer{
		buf: make([]byte, capacity),
		cap: capacity,
	}, nil
}

// Cap returns the fixed capacity in bytes.
func (r *RingBuffer) Cap() int64 {
	return r.cap
}

// Window returns the currently retained [start, end) absolute byte range.
func (r *RingBuffer) Window() (start int64, end int64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.base, r.end
}

// Len returns the number of valid bytes currently stored.
func (r *RingBuffer) Len() int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.totalLen
}

// WriteAt appends or overwrites data at the given absolute offset, advancing
// the window forward and evicting the oldest bytes when capacity is exceeded.
// If len(data) > Cap(), only the trailing Cap() bytes are kept.
func (r *RingBuffer) WriteAt(offset int64, data []byte) error {
	if offset < 0 {
		return ErrInvalidRange
	}
	if len(data) == 0 {
		return nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if int64(len(data)) >= r.cap {
		tailStart := int64(len(data)) - r.cap
		offset += tailStart
		data = data[tailStart:]
	}

	writeEnd := offset + int64(len(data))

	if r.totalLen == 0 {
		r.base = offset
		r.end = offset
	} else if offset > r.end || writeEnd < r.base {
		// Discontiguous jump resets the window to the new region.
		r.base = offset
		r.end = offset
		r.totalLen = 0
	}

	if writeEnd > r.end {
		r.end = writeEnd
	}
	if r.end-r.base > r.cap {
		r.base = r.end - r.cap
	}

	// Copy only bytes that fall within [r.base, r.end).
	startCopy := offset
	if startCopy < r.base {
		data = data[r.base-startCopy:]
		startCopy = r.base
	}
	pos := startCopy % r.cap
	first := int64(len(data))
	if rem := r.cap - pos; rem < first {
		first = rem
	}
	copy(r.buf[pos:pos+first], data[:first])
	if first < int64(len(data)) {
		copy(r.buf[0:], data[first:])
	}

	r.totalLen = r.end - r.base
	return nil
}

// Contains reports whether the entire range [offset, offset+length) is resident.
func (r *RingBuffer) Contains(offset, length int64) bool {
	if offset < 0 || length < 0 {
		return false
	}
	if length == 0 {
		return true
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.totalLen > 0 && offset >= r.base && offset+length <= r.end
}

// ReadAt copies bytes from [offset, offset+len(dst)) into dst if fully resident.
func (r *RingBuffer) ReadAt(dst []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, ErrInvalidRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	need := int64(len(dst))

	r.mu.RLock()
	defer r.mu.RUnlock()

	if r.totalLen == 0 || offset < r.base || offset+need > r.end {
		if r.totalLen > 0 && offset >= r.end {
			return 0, io.EOF
		}
		return 0, ErrRangeNotResident
	}

	pos := offset % r.cap
	first := need
	if rem := r.cap - pos; rem < first {
		first = rem
	}
	copy(dst[:first], r.buf[pos:pos+first])
	if first < need {
		copy(dst[first:], r.buf[:need-first])
	}
	return len(dst), nil
}

// EvictBefore drops any retained bytes with offset < minOffset.
func (r *RingBuffer) EvictBefore(minOffset int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.totalLen == 0 || minOffset <= r.base {
		return
	}
	if minOffset >= r.end {
		r.base = minOffset
		r.end = minOffset
		r.totalLen = 0
		return
	}
	r.base = minOffset
	r.totalLen = r.end - r.base
}
