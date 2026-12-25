//go:build gotd

package mtproto

import (
	"context"
	"errors"
	"fmt"
)

// ErrAdapterNotConfigured is returned until a real gotd/td client pool is bound.
var ErrAdapterNotConfigured = errors.New("gotd adapter not configured")

// GotdRawGetter is the minimal seam implemented by a gotd/td upload.getFile caller.
// Keeping it as an interface isolates internal gotd/td types from the scheduler.
type GotdRawGetter interface {
	GetFile(ctx context.Context, botIdx, dc int, location any, offset int64, limit int) ([]byte, error)
}

// GotdAdapter adapts a gotd/td client pool to the ChunkFetcher interface.
type GotdAdapter struct {
	getter GotdRawGetter
	fwmark int
}

// NewGotdAdapter constructs a GotdAdapter with the given SO_MARK value (e.g. 0x5741).
func NewGotdAdapter(getter GotdRawGetter, fwmark int) *GotdAdapter {
	return &GotdAdapter{
		getter: getter,
		fwmark: fwmark,
	}
}

// FWMark returns the socket mark configured for this adapter.
func (a *GotdAdapter) FWMark() int {
	return a.fwmark
}

// FetchChunk delegates chunk retrieval to the bound gotd/td client pool.
func (a *GotdAdapter) FetchChunk(ctx context.Context, req ChunkRequest) ([]byte, error) {
	if a == nil || a.getter == nil {
		return nil, ErrAdapterNotConfigured
	}
	if req.Limit <= 0 {
		return nil, fmt.Errorf("invalid chunk limit %d", req.Limit)
	}
	return a.getter.GetFile(ctx, req.BotIdx, req.DC, req.Location, req.Offset, req.Limit)
}
