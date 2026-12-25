package mtproto

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDefaultPoolConfig(t *testing.T) {
	cfg := DefaultPoolConfig()
	if cfg.DCConns != 2 {
		t.Fatalf("expected DCConns=2, got %d", cfg.DCConns)
	}
	if cfg.MaxInflightPerConn != 4 {
		t.Fatalf("expected MaxInflightPerConn=4, got %d", cfg.MaxInflightPerConn)
	}
	if !cfg.MediaOnly {
		t.Fatalf("expected MediaOnly=true")
	}
	if cfg.FWMark != DefaultFWMark {
		t.Fatalf("expected FWMark=0x%x, got 0x%x", DefaultFWMark, cfg.FWMark)
	}
	if cfg.TotalWindow() != 8 {
		t.Fatalf("expected TotalWindow=8, got %d", cfg.TotalWindow())
	}
}

func TestParseMultiTokensEnv_BoxALaneMap(t *testing.T) {
	env := map[string]string{
		"MULTI_TOKEN1": "tok1",
		"MULTI_TOKEN2": "tok2",
		"MULTI_TOKEN3": "tok3",
		"MULTI_TOKEN4": "tok4",
		"MULTI_TOKEN5": "tok5",
		"MULTI_TOKEN6": "should-be-ignored",
		"MULTI_TOKEN7": "tok7",
		"MULTI_TOKEN8": "tok8",
	}
	bots := ParseMultiTokensEnv(func(k string) string { return env[k] })
	if len(bots) != 7 {
		t.Fatalf("expected 7 bots (MULTI_TOKEN6 excluded), got %d", len(bots))
	}

	want := map[int]struct {
		lane   string
		fwmark int
		relay  string
	}{
		1: {"direct", 0, ""},
		2: {"direct", 0, ""},
		3: {"direct", 0, ""},
		4: {"warp", DefaultFWMark, ""},
		5: {"warp", DefaultFWMark, ""},
		7: {"relay", 0, DefaultRelayAddr},
		8: {"relay", 0, DefaultRelayAddr},
	}

	for _, b := range bots {
		if b.BotIdx == 6 {
			t.Fatalf("MULTI_TOKEN6 must never be mapped")
		}
		w, ok := want[b.BotIdx]
		if !ok {
			t.Fatalf("unexpected bot index %d", b.BotIdx)
		}
		if b.Lane != w.lane || b.FWMark != w.fwmark || b.RelayAddr != w.relay || !b.MediaOnly {
			t.Fatalf("bot %d mismatch: got %s", b.BotIdx, b.String())
		}
		if strings.Contains(b.String(), b.Token) {
			t.Fatalf("BotLaneConfig.String leaked secret token")
		}
	}
}

func TestFileRefCache_SingleFlightAndTTL(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := NewFileRefCache(10 * time.Minute)
	cache.SetClock(func() time.Time { return now })

	var calls atomic.Int32
	gate := make(chan struct{})

	var wg sync.WaitGroup
	results := make([][]byte, 8)
	errs := make([]error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = cache.GetOrFetch(context.Background(), "chat1:msg42", func(context.Context) ([]byte, error) {
				calls.Add(1)
				<-gate
				return []byte{0x01, 0x02, 0x03}, nil
			})
		}(i)
	}

	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected single-flight fetch count=1, got %d", got)
	}
	for i := 0; i < 8; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d got err: %v", i, errs[i])
		}
		if !bytes.Equal(results[i], []byte{0x01, 0x02, 0x03}) {
			t.Fatalf("caller %d unexpected ref %v", i, results[i])
		}
	}

	// Mutating returned slice must not corrupt cache.
	results[0][0] = 0xFF
	hit, err := cache.GetOrFetch(context.Background(), "chat1:msg42", func(context.Context) ([]byte, error) {
		t.Fatal("fetch should not be called on cache hit")
		return nil, nil
	})
	if err != nil || hit[0] != 0x01 {
		t.Fatalf("cache hit corrupted: ref=%v err=%v", hit, err)
	}

	// Advance past TTL and verify refetch occurs.
	now = now.Add(11 * time.Minute)
	if purged := cache.PurgeExpired(); purged != 1 {
		t.Fatalf("expected 1 purged entry, got %d", purged)
	}
	refreshed, err := cache.GetOrFetch(context.Background(), "chat1:msg42", func(context.Context) ([]byte, error) {
		calls.Add(1)
		return []byte{0x09}, nil
	})
	if err != nil || !bytes.Equal(refreshed, []byte{0x09}) {
		t.Fatalf("unexpected refreshed ref=%v err=%v", refreshed, err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected total fetch count=2 after expiry, got %d", got)
	}
}

func TestFileRefCache_LazyInvalidation(t *testing.T) {
	cache := NewFileRefCache(time.Hour)
	_, err := cache.GetOrFetch(context.Background(), "k", func(context.Context) ([]byte, error) {
		return []byte("old"), nil
	})
	if err != nil {
		t.Fatalf("initial fetch: %v", err)
	}
	if cache.InvalidateIfMatch("k", []byte("other")) {
		t.Fatalf("expected non-matching InvalidateIfMatch to return false")
	}
	if !cache.InvalidateIfMatch("k", []byte("old")) {
		t.Fatalf("expected matching InvalidateIfMatch to return true")
	}
	if cache.Len() != 0 {
		t.Fatalf("expected empty cache after invalidation, got %d", cache.Len())
	}
}

func TestFileRefCache_CallerCancelDoesNotAbortSharedFetch(t *testing.T) {
	cache := NewFileRefCache(time.Hour)
	release := make(chan struct{})

	ctx1, cancel1 := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var err1, err2 error
	var ref2 []byte

	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err1 = cache.GetOrFetch(ctx1, "shared", func(context.Context) ([]byte, error) {
			<-release
			return []byte("ok"), nil
		})
	}()
	go func() {
		defer wg.Done()
		ref2, err2 = cache.GetOrFetch(context.Background(), "shared", func(context.Context) ([]byte, error) {
			<-release
			return []byte("ok"), nil
		})
	}()

	time.Sleep(20 * time.Millisecond)
	cancel1()
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()

	if !errors.Is(err1, context.Canceled) {
		t.Fatalf("expected canceled caller to get context.Canceled, got %v", err1)
	}
	if err2 != nil || !bytes.Equal(ref2, []byte("ok")) {
		t.Fatalf("expected second caller to succeed, got ref=%v err=%v", ref2, err2)
	}
}

type fakeRawGetter struct {
	data []byte
}

func (f fakeRawGetter) GetFile(context.Context, int, int, any, int64, int) ([]byte, error) {
	return f.data, nil
}

func TestGotdAdapter(t *testing.T) {
	var nilAdapter *GotdAdapter
	if _, err := nilAdapter.FetchChunk(context.Background(), ChunkRequest{Limit: 1024}); !errors.Is(err, ErrAdapterNotConfigured) {
		t.Fatalf("expected ErrAdapterNotConfigured, got %v", err)
	}

	adapter := NewGotdAdapter(fakeRawGetter{data: []byte("chunk")}, DefaultFWMark)
	if adapter.FWMark() != DefaultFWMark {
		t.Fatalf("unexpected fwmark: 0x%x", adapter.FWMark())
	}
	if _, err := adapter.FetchChunk(context.Background(), ChunkRequest{Limit: 0}); err == nil {
		t.Fatalf("expected error on zero limit")
	}
	got, err := adapter.FetchChunk(context.Background(), ChunkRequest{BotIdx: 4, DC: 5, Offset: 0, Limit: 5})
	if err != nil || !bytes.Equal(got, []byte("chunk")) {
		t.Fatalf("unexpected FetchChunk result: %v %v", got, err)
	}
}
