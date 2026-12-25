package torrentpipe

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestIsBlockedIP(t *testing.T) {
	blocked := []string{
		"0.0.0.0",
		"10.0.0.1",
		"10.77.0.1",
		"10.77.0.2",
		"100.64.0.1",
		"100.127.255.254",
		"127.0.0.1",
		"127.255.255.254",
		"169.254.169.254",
		"172.16.0.1",
		"172.31.255.254",
		"192.168.1.1",
		"::",
		"::1",
		"fc00::1",
		"fd12:3456::1",
		"fe80::1",
		"::ffff:127.0.0.1",
		"::ffff:10.77.0.2",
		"::ffff:169.254.169.254",
	}
	for _, raw := range blocked {
		ip := net.ParseIP(raw)
		if ip == nil {
			t.Fatalf("failed to parse IP %q", raw)
		}
		if !IsBlockedIP(ip) {
			t.Fatalf("expected IP %s to be blocked", raw)
		}
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"152.67.163.120",
		"2606:4700:4700::1111",
	}
	for _, raw := range allowed {
		ip := net.ParseIP(raw)
		if ip == nil {
			t.Fatalf("failed to parse IP %q", raw)
		}
		if IsBlockedIP(ip) {
			t.Fatalf("expected IP %s to be allowed", raw)
		}
	}
}

func TestValidateTrackerURL(t *testing.T) {
	cases := []struct {
		url     string
		wantErr error
	}{
		{"https://tracker.opentrackr.org:1337/announce", nil},
		{"http://public.tracker.example:80/announce", nil},
		{"udp://tracker.example.org:6969/announce", nil},
		{"file:///etc/passwd", ErrInvalidURL},
		{"ftp://tracker.example.org/file", ErrInvalidURL},
		{"http://127.0.0.1:8080/announce", ErrBlockedTarget},
		{"http://10.77.0.2:9001/fetch", ErrBlockedTarget},
		{"http://169.254.169.254/opc/v2/instance/", ErrBlockedTarget},
		{"http://[::1]:8000/", ErrBlockedTarget},
		{"http://[fc00::1]/announce", ErrBlockedTarget},
		{"http://[fe80::1]/announce", ErrBlockedTarget},
		{"http://localhost:8000/announce", ErrBlockedTarget},
	}

	for _, tc := range cases {
		err := ValidateTrackerURL(tc.url)
		if tc.wantErr == nil && err != nil {
			t.Fatalf("ValidateTrackerURL(%q) unexpected error: %v", tc.url, err)
		}
		if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
			t.Fatalf("ValidateTrackerURL(%q) got %v, want %v", tc.url, err, tc.wantErr)
		}
	}
}

func TestSafeDialerBlocksLoopback(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen loopback: %v", err)
	}
	defer ln.Close()

	dialer := SafeDialer(&net.Dialer{Timeout: 2 * time.Second})
	conn, err := dialer.Dial("tcp", ln.Addr().String())
	if err == nil {
		_ = conn.Close()
		t.Fatalf("expected SafeDialer to block loopback %s", ln.Addr().String())
	}
	if !errors.Is(err, ErrBlockedTarget) {
		t.Fatalf("expected ErrBlockedTarget, got %v", err)
	}
}

type panickingEngine struct{}

func (panickingEngine) Start(context.Context) error { panic("boom start") }
func (panickingEngine) Stop() error                 { panic("boom stop") }
func (panickingEngine) AddMagnet(context.Context, string) (MagnetSource, error) {
	panic("boom magnet")
}
func (panickingEngine) OpenFile(context.Context, string, int) (PieceReader, error) {
	panic("boom open")
}
func (panickingEngine) Stats() EngineStats { panic("boom stats") }

func TestSafeEngineRecoversPanics(t *testing.T) {
	se := NewSafeEngine(panickingEngine{})
	var pErr *PanicError

	if err := se.Start(context.Background()); !errors.As(err, &pErr) {
		t.Fatalf("expected PanicError from Start, got %v", err)
	}
	if err := se.Stop(); !errors.As(err, &pErr) {
		t.Fatalf("expected PanicError from Stop, got %v", err)
	}
	if _, err := se.AddMagnet(context.Background(), "magnet:?xt=urn:btih:0000"); !errors.As(err, &pErr) {
		t.Fatalf("expected PanicError from AddMagnet, got %v", err)
	}
	if _, err := se.OpenFile(context.Background(), "0000", 0); !errors.As(err, &pErr) {
		t.Fatalf("expected PanicError from OpenFile, got %v", err)
	}
	_ = se.Stats() // must not panic
}

func TestRingBufferWrapAndEviction(t *testing.T) {
	rb, err := NewRingBuffer(16)
	if err != nil {
		t.Fatalf("NewRingBuffer: %v", err)
	}
	if err := rb.WriteAt(0, []byte("0123456789")); err != nil {
		t.Fatalf("WriteAt 0: %v", err)
	}
	if err := rb.WriteAt(10, []byte("abcdef0123")); err != nil {
		t.Fatalf("WriteAt 10: %v", err)
	}
	start, end := rb.Window()
	if start != 4 || end != 20 {
		t.Fatalf("unexpected window [%d,%d), want [4,20)", start, end)
	}
	if rb.Contains(0, 4) {
		t.Fatalf("expected evicted prefix [0,4) to be non-resident")
	}
	dst := make([]byte, 16)
	if n, err := rb.ReadAt(dst, 4); err != nil || n != 16 {
		t.Fatalf("ReadAt(4): n=%d err=%v", n, err)
	}
	if string(dst) != "456789abcdef0123" {
		t.Fatalf("unexpected read %q", string(dst))
	}
	if _, err := rb.ReadAt(make([]byte, 4), 20); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF past end, got %v", err)
	}

	rb.EvictBefore(12)
	if rb.Len() != 8 {
		t.Fatalf("expected len 8 after EvictBefore(12), got %d", rb.Len())
	}

	// Concurrent safety check under -race.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 4)
			for j := 0; j < 100; j++ {
				_ = rb.WriteAt(int64(20+j), []byte("abcd"))
				_, _ = rb.ReadAt(buf, int64(20+j))
			}
		}(i)
	}
	wg.Wait()
}

func TestSplitWriterAndAbort(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "movie.mkv")

	sw, err := NewSplitWriter(base, 10)
	if err != nil {
		t.Fatalf("NewSplitWriter: %v", err)
	}
	input := []byte("abcdefghijklmnopqrstuvwxyz")
	if n, err := sw.Write(input); err != nil || n != len(input) {
		t.Fatalf("Write: n=%d err=%v", n, err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	parts := sw.Parts()
	if len(parts) != 3 {
		t.Fatalf("expected 3 parts, got %d", len(parts))
	}
	wantSuffixes := []string{".001", ".002", ".003"}
	wantSizes := []int64{10, 10, 6}
	var joined bytes.Buffer
	for i, part := range parts {
		if filepath.Base(part.Path) != "movie.mkv"+wantSuffixes[i] {
			t.Fatalf("unexpected part path %s", part.Path)
		}
		if part.Size != wantSizes[i] {
			t.Fatalf("part %d size %d, want %d", i+1, part.Size, wantSizes[i])
		}
		data, err := os.ReadFile(part.Path)
		if err != nil {
			t.Fatalf("read part %s: %v", part.Path, err)
		}
		joined.Write(data)
	}
	if !bytes.Equal(joined.Bytes(), input) {
		t.Fatalf("rejoined content mismatch: got %q want %q", joined.String(), string(input))
	}

	// Verify Abort removes created files.
	abortBase := filepath.Join(dir, "abort.mkv")
	sw2, err := NewSplitWriter(abortBase, 8)
	if err != nil {
		t.Fatalf("NewSplitWriter abort: %v", err)
	}
	_, _ = sw2.Write([]byte("0123456789ab"))
	if err := sw2.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if _, err := os.Stat(abortBase + ".001"); !os.IsNotExist(err) {
		t.Fatalf("expected %s.001 removed after Abort", abortBase)
	}
	if _, err := os.Stat(abortBase + ".002"); !os.IsNotExist(err) {
		t.Fatalf("expected %s.002 removed after Abort", abortBase)
	}
}
