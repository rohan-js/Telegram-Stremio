package torrentpipe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime/debug"
)

// ErrEngineNotConfigured is returned when no TorrentEngine implementation is bound.
var ErrEngineNotConfigured = errors.New("torrentpipe: torrent engine not configured")

// FileEntry describes a single file within a torrent.
type FileEntry struct {
	Index  int    `json:"index"`
	Path   string `json:"path"`
	Length int64  `json:"length"`
}

// MagnetSource summarizes an active torrent handle added via magnet URI.
type MagnetSource struct {
	InfoHash string      `json:"info_hash"`
	Name     string      `json:"name"`
	Files    []FileEntry `json:"files"`
}

// EngineStats captures lightweight runtime telemetry from a TorrentEngine.
type EngineStats struct {
	ActiveTorrents int   `json:"active_torrents"`
	ConnectedPeers int   `json:"connected_peers"`
	BytesRead      int64 `json:"bytes_read"`
	BytesWritten   int64 `json:"bytes_written"`
}

// PieceReader provides prioritized sequential reads from a single torrent file.
type PieceReader interface {
	io.ReadSeekCloser
	SetReadahead(bytes int64)
}

// TorrentEngine is the clean seam where anacrolix/torrent plugs in without
// coupling the rest of dataplane to its dependency tree.
type TorrentEngine interface {
	Start(ctx context.Context) error
	Stop() error
	AddMagnet(ctx context.Context, magnetURI string) (MagnetSource, error)
	OpenFile(ctx context.Context, infoHash string, fileIndex int) (PieceReader, error)
	Stats() EngineStats
}

// PanicError wraps a recovered panic value and truncated stack trace.
type PanicError struct {
	Op    string
	Value any
	Stack string
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("torrentpipe: panic in %s: %v", e.Op, e.Value)
}

// RecoverCall executes fn and converts any panic into a *PanicError so a bug in
// torrent parsing or peer handling never crashes the dataplane daemon.
func RecoverCall(op string, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			stack := string(debug.Stack())
			if len(stack) > 2048 {
				stack = stack[:2048]
			}
			err = &PanicError{
				Op:    op,
				Value: r,
				Stack: stack,
			}
		}
	}()
	return fn()
}

// SafeEngine wraps a TorrentEngine with nil checks and panic recovery.
type SafeEngine struct {
	inner TorrentEngine
}

// NewSafeEngine constructs a SafeEngine wrapping inner.
func NewSafeEngine(inner TorrentEngine) *SafeEngine {
	return &SafeEngine{inner: inner}
}

// Start starts the underlying engine with panic recovery.
func (s *SafeEngine) Start(ctx context.Context) error {
	if s == nil || s.inner == nil {
		return ErrEngineNotConfigured
	}
	return RecoverCall("Start", func() error {
		return s.inner.Start(ctx)
	})
}

// Stop stops the underlying engine with panic recovery.
func (s *SafeEngine) Stop() error {
	if s == nil || s.inner == nil {
		return nil
	}
	return RecoverCall("Stop", func() error {
		return s.inner.Stop()
	})
}

// AddMagnet adds a magnet URI with panic recovery.
func (s *SafeEngine) AddMagnet(ctx context.Context, magnetURI string) (MagnetSource, error) {
	if s == nil || s.inner == nil {
		return MagnetSource{}, ErrEngineNotConfigured
	}
	var out MagnetSource
	err := RecoverCall("AddMagnet", func() error {
		var callErr error
		out, callErr = s.inner.AddMagnet(ctx, magnetURI)
		return callErr
	})
	return out, err
}

// OpenFile opens a torrent file stream with panic recovery.
func (s *SafeEngine) OpenFile(ctx context.Context, infoHash string, fileIndex int) (PieceReader, error) {
	if s == nil || s.inner == nil {
		return nil, ErrEngineNotConfigured
	}
	var reader PieceReader
	err := RecoverCall("OpenFile", func() error {
		var callErr error
		reader, callErr = s.inner.OpenFile(ctx, infoHash, fileIndex)
		return callErr
	})
	return reader, err
}

// Stats returns engine stats, or a zero struct if unconfigured or on panic.
func (s *SafeEngine) Stats() EngineStats {
	if s == nil || s.inner == nil {
		return EngineStats{}
	}
	var st EngineStats
	_ = RecoverCall("Stats", func() error {
		st = s.inner.Stats()
		return nil
	})
	return st
}
