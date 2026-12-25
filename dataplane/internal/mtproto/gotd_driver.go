//go:build gotd

package mtproto

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
)

// GotdDriver wraps a PoolConfig, lane-assigned BotLaneConfig entries, and a
// FileRefCache backed by gotd/td MTProto clients.
type GotdDriver struct {
	mu      sync.RWMutex
	pool    PoolConfig
	lanes   []BotLaneConfig
	refs    *FileRefCache
	clients map[int]*telegram.Client
}

// NewGotdDriver constructs a GotdDriver for the configured pool and bot lanes.
// Passing a nil refs cache initializes a default FileRefCache.
func NewGotdDriver(pool PoolConfig, lanes []BotLaneConfig, refs *FileRefCache) *GotdDriver {
	if pool.DCConns <= 0 {
		pool.DCConns = DefaultDCConns
	}
	if pool.MaxInflightPerConn <= 0 {
		pool.MaxInflightPerConn = DefaultMaxInflightPerConn
	}
	if refs == nil {
		refs = NewFileRefCache(DefaultFileRefTTL)
	}
	lanesCopy := make([]BotLaneConfig, len(lanes))
	copy(lanesCopy, lanes)
	return &GotdDriver{
		pool:    pool,
		lanes:   lanesCopy,
		refs:    refs,
		clients: make(map[int]*telegram.Client),
	}
}

// NewClientForLane builds a gotd/td client configured for the given lane.
// Lanes with a non-zero FWMark (e.g. 0x5741 for wg-warp Bots 4-5) dial through
// MarkedDialer so Linux policy routing sends MTProto traffic over wg-warp.
func (d *GotdDriver) NewClientForLane(appID int, appHash string, lane BotLaneConfig) (*telegram.Client, error) {
	if d == nil {
		return nil, ErrAdapterNotConfigured
	}
	if appID <= 0 || appHash == "" {
		return nil, errors.New("mtproto: appID and appHash are required")
	}

	opts := telegram.Options{
		SessionStorage: &session.StorageMemory{},
		NoUpdates:      lane.MediaOnly || d.pool.MediaOnly,
	}
	if lane.FWMark != 0 {
		dialer := MarkedDialer(lane.FWMark)
		opts.Resolver = dcs.Plain(dcs.PlainOptions{
			Dial: dialer.DialContext,
		})
	}
	return telegram.NewClient(appID, appHash, opts), nil
}

// BindClient registers a started gotd/td client for botIdx.
func (d *GotdDriver) BindClient(botIdx int, client *telegram.Client) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if client == nil {
		delete(d.clients, botIdx)
		return
	}
	d.clients[botIdx] = client
}

// Status returns driver pool metadata, configured lane counts, and readiness.
func (d *GotdDriver) Status() map[string]any {
	if d == nil {
		return map[string]any{
			"driver":                 "gotd/td",
			"ready":                  false,
			"pool_dc_conns":          0,
			"pool_inflight_per_conn": 0,
			"lanes_configured":       0,
			"lanes_direct":           0,
			"lanes_warp":             0,
			"lanes_relay":            0,
			"clients_bound":          0,
		}
	}

	d.mu.RLock()
	defer d.mu.RUnlock()

	var direct, warp, relay int
	for _, lane := range d.lanes {
		switch lane.Lane {
		case "direct":
			direct++
		case "warp":
			warp++
		case "relay":
			relay++
		}
	}

	return map[string]any{
		"driver":                 "gotd/td",
		"ready":                  len(d.clients) > 0,
		"pool_dc_conns":          d.pool.DCConns,
		"pool_inflight_per_conn": d.pool.MaxInflightPerConn,
		"lanes_configured":       len(d.lanes),
		"lanes_direct":           direct,
		"lanes_warp":             warp,
		"lanes_relay":            relay,
		"clients_bound":          len(d.clients),
	}
}

// FetchChunk retrieves [offset, offset+limit) for loc using the gotd/td client
// bound to botIdx, resolving document/photo file references via FileRefCache.
func (d *GotdDriver) FetchChunk(ctx context.Context, botIdx int, loc any, offset int64, limit int) ([]byte, error) {
	if d == nil {
		return nil, ErrAdapterNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if offset < 0 {
		return nil, fmt.Errorf("mtproto: invalid chunk offset %d", offset)
	}
	if limit <= 0 {
		return nil, fmt.Errorf("mtproto: invalid chunk limit %d", limit)
	}

	tlLoc, ok := loc.(tg.InputFileLocationClass)
	if !ok || tlLoc == nil {
		return nil, fmt.Errorf("mtproto: unsupported location type %T", loc)
	}

	d.mu.RLock()
	client := d.clients[botIdx]
	d.mu.RUnlock()
	if client == nil {
		return nil, fmt.Errorf("%w: bot %d", ErrAdapterNotConfigured, botIdx)
	}

	resolved, err := d.withCachedFileRef(ctx, tlLoc)
	if err != nil {
		return nil, err
	}

	res, err := client.API().UploadGetFile(ctx, &tg.UploadGetFileRequest{
		Location: resolved,
		Offset:   offset,
		Limit:    limit,
	})
	if err != nil {
		return nil, fmt.Errorf("mtproto: upload.getFile bot %d offset %d: %w", botIdx, offset, err)
	}

	switch f := res.(type) {
	case *tg.UploadFile:
		return cloneBytes(f.Bytes), nil
	case *tg.UploadFileCDNRedirect:
		return nil, fmt.Errorf("mtproto: unexpected CDN redirect to DC %d", f.DCID)
	default:
		return nil, fmt.Errorf("mtproto: unexpected upload.getFile result %T", res)
	}
}

func (d *GotdDriver) withCachedFileRef(ctx context.Context, loc tg.InputFileLocationClass) (tg.InputFileLocationClass, error) {
	if d.refs == nil {
		return loc, nil
	}

	switch l := loc.(type) {
	case *tg.InputDocumentFileLocation:
		if l.ID == 0 {
			return l, nil
		}
		key := fmt.Sprintf("doc:%d", l.ID)
		ref, err := d.refs.GetOrFetch(ctx, key, func(context.Context) ([]byte, error) {
			return cloneBytes(l.FileReference), nil
		})
		if err != nil {
			return nil, err
		}
		cp := *l
		cp.FileReference = ref
		return &cp, nil

	case *tg.InputPhotoFileLocation:
		if l.ID == 0 {
			return l, nil
		}
		key := fmt.Sprintf("photo:%d", l.ID)
		ref, err := d.refs.GetOrFetch(ctx, key, func(context.Context) ([]byte, error) {
			return cloneBytes(l.FileReference), nil
		})
		if err != nil {
			return nil, err
		}
		cp := *l
		cp.FileReference = ref
		return &cp, nil

	default:
		return loc, nil
	}
}
