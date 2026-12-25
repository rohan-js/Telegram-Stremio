package mtproto

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultDCConns is the production per-bot, per-DC MTProto connection pool count (2x4).
	DefaultDCConns = 2
	// DefaultMaxInflightPerConn is the max concurrent upload.getFile RPCs per connection (2x4).
	DefaultMaxInflightPerConn = 4
	// DefaultRelayAddr is the Box B private WireGuard relay endpoint for MULTI_TOKEN7 and MULTI_TOKEN8.
	DefaultRelayAddr = "10.77.0.2:9001"
	// DefaultFileRefTTL is the default cache lifetime for resolved MTProto file references.
	DefaultFileRefTTL = 30 * time.Minute
)

// ErrAdapterNotConfigured is returned until a real gotd/td client pool is bound.
var ErrAdapterNotConfigured = errors.New("gotd adapter not configured")

// PoolConfig configures production 2x4 media_only MTProto pooling per bot.
type PoolConfig struct {
	DCConns            int
	MaxInflightPerConn int
	MediaOnly          bool
	FWMark             int
	RelayAddr          string
}

// DefaultPoolConfig returns the production 2x4 media_only pool configuration.
func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		DCConns:            DefaultDCConns,
		MaxInflightPerConn: DefaultMaxInflightPerConn,
		MediaOnly:          true,
		FWMark:             DefaultFWMark,
		RelayAddr:          DefaultRelayAddr,
	}
}

// TotalWindow returns the maximum aggregate inflight RPC window per bot (DCConns * MaxInflightPerConn).
func (p PoolConfig) TotalWindow() int {
	conns := p.DCConns
	if conns <= 0 {
		conns = DefaultDCConns
	}
	inflight := p.MaxInflightPerConn
	if inflight <= 0 {
		inflight = DefaultMaxInflightPerConn
	}
	return conns * inflight
}

// BotLaneConfig describes a single configured multi-token bot and its egress lane.
type BotLaneConfig struct {
	BotIdx    int    // 1-based token index from MULTI_TOKEN<N>
	Token     string // secret token; never log this field
	Lane      string // "direct", "warp", or "relay"
	FWMark    int    // SO_MARK for kernel wg-warp routing (0x5741 for warp, 0 otherwise)
	RelayAddr string // non-empty only for relay bots
	MediaOnly bool
}

// String redacts Token so accidental %v/%s logging never leaks secrets.
func (b BotLaneConfig) String() string {
	return fmt.Sprintf("BotLaneConfig{BotIdx:%d, Lane:%q, FWMark:0x%x, RelayAddr:%q, MediaOnly:%t}",
		b.BotIdx, b.Lane, b.FWMark, b.RelayAddr, b.MediaOnly)
}

// ParseMultiTokensEnv maps the live Box A MULTI_TOKEN environment variables into
// lane-assigned BotLaneConfig entries:
//   - MULTI_TOKEN1, MULTI_TOKEN2, MULTI_TOKEN3 -> Direct (FWMark=0)
//   - MULTI_TOKEN4, MULTI_TOKEN5               -> WARP   (SO_MARK=0x5741)
//   - MULTI_TOKEN6                             -> intentionally skipped (not deployed on Box A)
//   - MULTI_TOKEN7, MULTI_TOKEN8               -> Relay  (10.77.0.2:9001 or TG_RELAY_ADDR)
func ParseMultiTokensEnv(getenv func(string) string) []BotLaneConfig {
	if getenv == nil {
		return nil
	}
	relayAddr := strings.TrimSpace(getenv("TG_RELAY_ADDR"))
	if relayAddr == "" {
		relayAddr = DefaultRelayAddr
	}

	type laneSpec struct {
		idx       int
		envKey    string
		lane      string
		fwmark    int
		relayAddr string
	}

	specs := []laneSpec{
		{idx: 1, envKey: "MULTI_TOKEN1", lane: "direct"},
		{idx: 2, envKey: "MULTI_TOKEN2", lane: "direct"},
		{idx: 3, envKey: "MULTI_TOKEN3", lane: "direct"},
		{idx: 4, envKey: "MULTI_TOKEN4", lane: "warp", fwmark: DefaultFWMark},
		{idx: 5, envKey: "MULTI_TOKEN5", lane: "warp", fwmark: DefaultFWMark},
		// MULTI_TOKEN6 is intentionally absent on Box A.
		{idx: 7, envKey: "MULTI_TOKEN7", lane: "relay", relayAddr: relayAddr},
		{idx: 8, envKey: "MULTI_TOKEN8", lane: "relay", relayAddr: relayAddr},
	}

	out := make([]BotLaneConfig, 0, len(specs))
	for _, s := range specs {
		tok := strings.TrimSpace(getenv(s.envKey))
		if tok == "" {
			continue
		}
		out = append(out, BotLaneConfig{
			BotIdx:    s.idx,
			Token:     tok,
			Lane:      s.lane,
			FWMark:    s.fwmark,
			RelayAddr: s.relayAddr,
			MediaOnly: true,
		})
	}
	return out
}

// FileRefCache provides concurrency-safe, single-flight caching for MTProto file
// references with TTL expiry and generation-guarded lazy invalidation.
type FileRefCache struct {
	mu       sync.Mutex
	ttl      time.Duration
	nowFn    func() time.Time
	entries  map[string]fileRefEntry
	inflight map[string]*fileRefCall
	gen      uint64
}

type fileRefEntry struct {
	ref       []byte
	expiresAt time.Time
	gen       uint64
}

type fileRefCall struct {
	done chan struct{}
	ref  []byte
	err  error
	gen  uint64
}

// NewFileRefCache constructs a FileRefCache with the given TTL.
// Passing ttl <= 0 uses DefaultFileRefTTL (30m).
func NewFileRefCache(ttl time.Duration) *FileRefCache {
	if ttl <= 0 {
		ttl = DefaultFileRefTTL
	}
	return &FileRefCache{
		ttl:      ttl,
		nowFn:    time.Now,
		entries:  make(map[string]fileRefEntry),
		inflight: make(map[string]*fileRefCall),
	}
}

// SetClock overrides the clock function (intended for unit tests).
func (c *FileRefCache) SetClock(fn func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if fn != nil {
		c.nowFn = fn
	}
}

// GetOrFetch returns a cached copy of the file reference for key if unexpired,
// or coalesces concurrent misses so fetch runs at most once per key.
func (c *FileRefCache) GetOrFetch(ctx context.Context, key string, fetch func(context.Context) ([]byte, error)) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	now := c.nowFn()
	if entry, ok := c.entries[key]; ok {
		if now.Before(entry.expiresAt) {
			cp := cloneBytes(entry.ref)
			c.mu.Unlock()
			return cp, nil
		}
		delete(c.entries, key)
	}

	if call, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			if call.err != nil {
				return nil, call.err
			}
			return cloneBytes(call.ref), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if fetch == nil {
		c.mu.Unlock()
		return nil, errors.New("mtproto: nil file reference fetch function")
	}

	c.gen++
	call := &fileRefCall{
		done: make(chan struct{}),
		gen:  c.gen,
	}
	c.inflight[key] = call
	c.mu.Unlock()

	go func() {
		defer func() {
			if r := recover(); r != nil {
				call.err = fmt.Errorf("mtproto: panic fetching file reference %q: %v", key, r)
			}
			c.mu.Lock()
			if call.err == nil {
				// Only cache if this call was not invalidated while in flight.
				if cur, exists := c.inflight[key]; exists && cur == call {
					c.entries[key] = fileRefEntry{
						ref:       cloneBytes(call.ref),
						expiresAt: c.nowFn().Add(c.ttl),
						gen:       call.gen,
					}
				}
			}
			if cur, exists := c.inflight[key]; exists && cur == call {
				delete(c.inflight, key)
			}
			close(call.done)
			c.mu.Unlock()
		}()

		// Detach from the first caller's cancellation so other waiters still complete.
		fetchCtx := context.WithoutCancel(ctx)
		ref, err := fetch(fetchCtx)
		call.ref = cloneBytes(ref)
		call.err = err
	}()

	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}
		return cloneBytes(call.ref), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Invalidate removes key from the cache and detaches any in-flight call so it
// will not repopulate the cache with a potentially stale reference.
func (c *FileRefCache) Invalidate(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
	delete(c.inflight, key)
}

// InvalidateIfMatch lazily invalidates key only if the cached reference equals stale.
func (c *FileRefCache) InvalidateIfMatch(key string, stale []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok || !bytes.Equal(entry.ref, stale) {
		return false
	}
	delete(c.entries, key)
	return true
}

// Len returns the number of entries currently stored (including not-yet-purged expired entries).
func (c *FileRefCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// PurgeExpired removes all entries whose TTL has elapsed.
func (c *FileRefCache) PurgeExpired() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.nowFn()
	removed := 0
	for k, e := range c.entries {
		if !now.Before(e.expiresAt) {
			delete(c.entries, k)
			removed++
		}
	}
	return removed
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// GotdRawGetter is the minimal seam implemented by a gotd/td upload.getFile caller.
// Keeping it as an interface isolates internal gotd/td types from the scheduler.
type GotdRawGetter interface {
	GetFile(ctx context.Context, botIdx, dc int, location any, offset int64, limit int) ([]byte, error)
}

// GotdAdapter adapts a gotd/td client pool to the ChunkFetcher interface.
type GotdAdapter struct {
	getter GotdRawGetter
	pool   PoolConfig
	fwmark int
}

// NewGotdAdapter constructs a GotdAdapter with the given SO_MARK value (e.g. 0x5741).
func NewGotdAdapter(getter GotdRawGetter, fwmark int) *GotdAdapter {
	pool := DefaultPoolConfig()
	pool.FWMark = fwmark
	return &GotdAdapter{
		getter: getter,
		pool:   pool,
		fwmark: fwmark,
	}
}

// NewGotdAdapterWithPool constructs a GotdAdapter with explicit PoolConfig.
func NewGotdAdapterWithPool(getter GotdRawGetter, pool PoolConfig) *GotdAdapter {
	return &GotdAdapter{
		getter: getter,
		pool:   pool,
		fwmark: pool.FWMark,
	}
}

// FWMark returns the socket mark configured for this adapter.
func (a *GotdAdapter) FWMark() int {
	return a.fwmark
}

// Pool returns the adapter's pooling configuration.
func (a *GotdAdapter) Pool() PoolConfig {
	return a.pool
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
