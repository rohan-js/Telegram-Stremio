//go:build gotd

package mtproto

import (
	"context"
	"errors"
	"testing"

	"github.com/gotd/td/tg"
)

func TestGotdDriver_Status(t *testing.T) {
	var nilDriver *GotdDriver
	nilStatus := nilDriver.Status()
	if nilStatus["driver"] != "gotd/td" || nilStatus["ready"] != false {
		t.Fatalf("unexpected nil driver status: %#v", nilStatus)
	}

	lanes := []BotLaneConfig{
		{BotIdx: 1, Lane: "direct", MediaOnly: true},
		{BotIdx: 4, Lane: "warp", FWMark: DefaultFWMark, MediaOnly: true},
		{BotIdx: 5, Lane: "warp", FWMark: DefaultFWMark, MediaOnly: true},
		{BotIdx: 7, Lane: "relay", RelayAddr: DefaultRelayAddr, MediaOnly: true},
	}

	drv := NewGotdDriver(DefaultPoolConfig(), lanes, nil)
	st := drv.Status()

	if st["driver"] != "gotd/td" {
		t.Fatalf("expected driver=gotd/td, got %v", st["driver"])
	}
	if st["ready"] != false {
		t.Fatalf("expected ready=false with no bound clients, got %v", st["ready"])
	}
	if st["pool_dc_conns"] != DefaultDCConns {
		t.Fatalf("expected pool_dc_conns=%d, got %v", DefaultDCConns, st["pool_dc_conns"])
	}
	if st["pool_inflight_per_conn"] != DefaultMaxInflightPerConn {
		t.Fatalf("expected pool_inflight_per_conn=%d, got %v", DefaultMaxInflightPerConn, st["pool_inflight_per_conn"])
	}
	if st["lanes_configured"] != 4 || st["lanes_direct"] != 1 || st["lanes_warp"] != 2 || st["lanes_relay"] != 1 {
		t.Fatalf("unexpected lane counts: %#v", st)
	}
	if st["clients_bound"] != 0 {
		t.Fatalf("expected clients_bound=0, got %v", st["clients_bound"])
	}
}

func TestGotdDriver_FetchChunkValidation(t *testing.T) {
	drv := NewGotdDriver(DefaultPoolConfig(), nil, NewFileRefCache(DefaultFileRefTTL))
	loc := &tg.InputDocumentFileLocation{ID: 123, AccessHash: 456, FileReference: []byte{1, 2, 3}}

	if _, err := drv.FetchChunk(context.Background(), 1, loc, -1, 1024); err == nil {
		t.Fatal("expected error for negative offset")
	}
	if _, err := drv.FetchChunk(context.Background(), 1, loc, 0, 0); err == nil {
		t.Fatal("expected error for zero limit")
	}
	if _, err := drv.FetchChunk(context.Background(), 1, "bad-loc", 0, 1024); err == nil {
		t.Fatal("expected error for unsupported location type")
	}
	if _, err := drv.FetchChunk(context.Background(), 1, loc, 0, 1024); !errors.Is(err, ErrAdapterNotConfigured) {
		t.Fatalf("expected ErrAdapterNotConfigured for unbound bot, got %v", err)
	}
}
