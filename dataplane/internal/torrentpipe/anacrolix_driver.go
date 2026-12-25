//go:build torrent

package torrentpipe

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent"
)

// ErrEngineNotStarted is returned when operations are invoked before Start.
var ErrEngineNotStarted = errors.New("torrentpipe: anacrolix engine not started")

// ErrTorrentNotFound is returned when OpenFile cannot locate the requested info hash.
var ErrTorrentNotFound = errors.New("torrentpipe: torrent not found")

// ErrFileIndexOutOfRange is returned when fileIndex exceeds the torrent's file list.
var ErrFileIndexOutOfRange = errors.New("torrentpipe: file index out of range")

// AnacrolixConfig holds runtime options for the anacrolix/torrent driver.
type AnacrolixConfig struct {
	DataDir     string
	DialTimeout time.Duration
	KeepAlive   time.Duration
}

// AnacrolixEngine implements TorrentEngine on top of github.com/anacrolix/torrent
// with SSRF-protected dialing via SafeDialer, IPv6 enabled, and seeding disabled.
type AnacrolixEngine struct {
	cfg AnacrolixConfig

	mu     sync.RWMutex
	client *torrent.Client
}

var _ TorrentEngine = (*AnacrolixEngine)(nil)

// NewAnacrolixEngine constructs a new AnacrolixEngine. Call Start before adding
// magnets or opening files.
func NewAnacrolixEngine(cfg AnacrolixConfig) *AnacrolixEngine {
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 15 * time.Second
	}
	if cfg.KeepAlive <= 0 {
		cfg.KeepAlive = 30 * time.Second
	}
	return &AnacrolixEngine{cfg: cfg}
}

// Start initializes the underlying anacrolix/torrent client with SSRF-hardened
// dialers, DisableIPv6=false, and Seed=false.
func (e *AnacrolixEngine) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.client != nil {
		return nil
	}

	dataDir := strings.TrimSpace(e.cfg.DataDir)
	if dataDir == "" {
		dataDir = os.TempDir()
	}
	if err := os.MkdirAll(dataDir, 0o750); err != nil {
		return fmt.Errorf("torrentpipe: create data dir: %w", err)
	}

	safeDialer := SafeDialer(&net.Dialer{
		Timeout:   e.cfg.DialTimeout,
		KeepAlive: e.cfg.KeepAlive,
	})

	clientCfg := torrent.NewDefaultClientConfig()
	clientCfg.DataDir = dataDir
	clientCfg.DisableIPv6 = false
	clientCfg.Seed = false
	clientCfg.NoUpload = true
	clientCfg.HTTPProxy = nil
	clientCfg.HTTPDialContext = safeDialer.DialContext
	clientCfg.TrackerDialContext = safeDialer.DialContext
	clientCfg.Dialer = safeDialer

	client, err := torrent.NewClient(clientCfg)
	if err != nil {
		return fmt.Errorf("torrentpipe: start anacrolix client: %w", err)
	}
	e.client = client
	return nil
}

// Stop closes the underlying torrent client and releases its resources.
func (e *AnacrolixEngine) Stop() error {
	e.mu.Lock()
	client := e.client
	e.client = nil
	e.mu.Unlock()

	if client == nil {
		return nil
	}
	errs := client.Close()
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

// AddMagnet registers a magnet URI and waits for torrent metadata until ctx expires.
func (e *AnacrolixEngine) AddMagnet(ctx context.Context, magnetURI string) (MagnetSource, error) {
	e.mu.RLock()
	client := e.client
	e.mu.RUnlock()
	if client == nil {
		return MagnetSource{}, ErrEngineNotStarted
	}

	t, err := client.AddMagnet(strings.TrimSpace(magnetURI))
	if err != nil {
		return MagnetSource{}, fmt.Errorf("torrentpipe: add magnet: %w", err)
	}

	select {
	case <-t.GotInfo():
	case <-ctx.Done():
		return MagnetSource{}, ctx.Err()
	}

	tFiles := t.Files()
	files := make([]FileEntry, len(tFiles))
	for i, f := range tFiles {
		files[i] = FileEntry{
			Index:  i,
			Path:   f.Path(),
			Length: f.Length(),
		}
	}
	return MagnetSource{
		InfoHash: t.InfoHash().HexString(),
		Name:     t.Name(),
		Files:    files,
	}, nil
}

// OpenFile returns a PieceReader for the requested file inside an active torrent.
func (e *AnacrolixEngine) OpenFile(ctx context.Context, infoHash string, fileIndex int) (PieceReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	e.mu.RLock()
	client := e.client
	e.mu.RUnlock()
	if client == nil {
		return nil, ErrEngineNotStarted
	}

	want := strings.ToLower(strings.TrimSpace(infoHash))
	var matched *torrent.Torrent
	for _, t := range client.Torrents() {
		if strings.ToLower(t.InfoHash().HexString()) == want {
			matched = t
			break
		}
	}
	if matched == nil {
		return nil, fmt.Errorf("%w: %s", ErrTorrentNotFound, infoHash)
	}

	select {
	case <-matched.GotInfo():
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	files := matched.Files()
	if fileIndex < 0 || fileIndex >= len(files) {
		return nil, fmt.Errorf("%w: %d (have %d)", ErrFileIndexOutOfRange, fileIndex, len(files))
	}
	return files[fileIndex].NewReader(), nil
}

// Stats returns aggregate telemetry across all active torrents in the client.
func (e *AnacrolixEngine) Stats() EngineStats {
	e.mu.RLock()
	client := e.client
	e.mu.RUnlock()
	if client == nil {
		return EngineStats{}
	}

	torrents := client.Torrents()
	st := EngineStats{
		ActiveTorrents: len(torrents),
	}
	for _, t := range torrents {
		ts := t.Stats()
		st.ConnectedPeers += ts.ActivePeers
		st.BytesRead += ts.BytesReadData.Int64()
		st.BytesWritten += ts.BytesWrittenData.Int64()
	}
	return st
}
