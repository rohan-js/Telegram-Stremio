package metrics

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultTTFBBuckets covers typical Telegram streaming TTFB from 5ms to 10s.
var DefaultTTFBBuckets = []float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

type histogram struct {
	buckets []float64
	counts  []uint64
	sum     float64
	count   uint64
}

func newHistogram(buckets []float64) *histogram {
	b := make([]float64, len(buckets))
	copy(b, buckets)
	sort.Float64s(b)
	return &histogram{
		buckets: b,
		counts:  make([]uint64, len(b)),
	}
}

func (h *histogram) observe(v float64) {
	for i, le := range h.buckets {
		if v <= le {
			h.counts[i]++
		}
	}
	h.sum += v
	h.count++
}

// Registry is a lightweight, zero-dependency Prometheus text-exposition metrics
// store designed to stay well under 1 MiB RAM.
type Registry struct {
	mu sync.RWMutex

	ttfb              *histogram
	throughputBytes   atomic.Uint64
	spillRequests     atomic.Uint64
	spillBytesUsed    atomic.Int64
	hedgeTotal        atomic.Uint64
	floodWaitSeconds  map[string]float64 // key: kind|dc
	aimdWindow        map[string]float64 // key: bot|lane
	activeStreams     atomic.Int64
}

// NewRegistry constructs an initialized Registry.
func NewRegistry() *Registry {
	return &Registry{
		ttfb:             newHistogram(DefaultTTFBBuckets),
		floodWaitSeconds: make(map[string]float64),
		aimdWindow:       make(map[string]float64),
	}
}

// ObserveTTFB records a stream time-to-first-byte sample.
func (r *Registry) ObserveTTFB(d time.Duration) {
	sec := d.Seconds()
	if sec < 0 {
		sec = 0
	}
	r.mu.Lock()
	r.ttfb.observe(sec)
	r.mu.Unlock()
}

// AddThroughputBytes increments tg_stream_throughput_bytes_total.
func (r *Registry) AddThroughputBytes(n uint64) {
	r.throughputBytes.Add(n)
}

// IncSpillRequests increments tg_spill_requests_total.
func (r *Registry) IncSpillRequests() {
	r.spillRequests.Add(1)
}

// SetSpillBytesUsed sets tg_spill_bytes_used.
func (r *Registry) SetSpillBytesUsed(bytes int64) {
	r.spillBytesUsed.Store(bytes)
}

// IncHedge increments tg_hedge_total.
func (r *Registry) IncHedge() {
	r.hedgeTotal.Add(1)
}

// AddFloodWaitSeconds increments tg_floodwait_seconds_total for (kind, dc).
func (r *Registry) AddFloodWaitSeconds(kind string, dc int, d time.Duration) {
	if d <= 0 {
		return
	}
	key := fmt.Sprintf("%s|%d", kind, dc)
	r.mu.Lock()
	r.floodWaitSeconds[key] += d.Seconds()
	r.mu.Unlock()
}

// SetAIMDWindow sets tg_aimd_window for a (bot, lane) pair.
func (r *Registry) SetAIMDWindow(botIdx int, lane string, window float64) {
	key := fmt.Sprintf("%d|%s", botIdx, lane)
	r.mu.Lock()
	r.aimdWindow[key] = window
	r.mu.Unlock()
}

// SetActiveStreams sets tg_active_streams.
func (r *Registry) SetActiveStreams(n int64) {
	r.activeStreams.Store(n)
}

// IncActiveStreams increments tg_active_streams by 1.
func (r *Registry) IncActiveStreams() {
	r.activeStreams.Add(1)
}

// DecActiveStreams decrements tg_active_streams by 1 (clamped at 0).
func (r *Registry) DecActiveStreams() {
	for {
		cur := r.activeStreams.Load()
		if cur <= 0 {
			return
		}
		if r.activeStreams.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

// WritePrometheus writes all metrics in Prometheus text exposition format 0.0.4.
func (r *Registry) WritePrometheus(w io.Writer) error {
	r.mu.RLock()
	ttfbBuckets := append([]float64(nil), r.ttfb.buckets...)
	ttfbCounts := append([]uint64(nil), r.ttfb.counts...)
	ttfbSum := r.ttfb.sum
	ttfbCount := r.ttfb.count

	floodCopy := make(map[string]float64, len(r.floodWaitSeconds))
	for k, v := range r.floodWaitSeconds {
		floodCopy[k] = v
	}
	aimdCopy := make(map[string]float64, len(r.aimdWindow))
	for k, v := range r.aimdWindow {
		aimdCopy[k] = v
	}
	r.mu.RUnlock()

	if _, err := fmt.Fprintln(w, "# HELP tg_stream_ttfb_seconds Time to first byte for Telegram streams."); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "# TYPE tg_stream_ttfb_seconds histogram"); err != nil {
		return err
	}
	for i, le := range ttfbBuckets {
		if _, err := fmt.Fprintf(w, "tg_stream_ttfb_seconds_bucket{le=\"%g\"} %d\n", le, ttfbCounts[i]); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "tg_stream_ttfb_seconds_bucket{le=\"+Inf\"} %d\n", ttfbCount); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "tg_stream_ttfb_seconds_sum %.6f\n", ttfbSum); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "tg_stream_ttfb_seconds_count %d\n", ttfbCount); err != nil {
		return err
	}

	if _, err := fmt.Fprintf(w, "# HELP tg_stream_throughput_bytes_total Total streamed bytes served.\n# TYPE tg_stream_throughput_bytes_total counter\ntg_stream_throughput_bytes_total %d\n", r.throughputBytes.Load()); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "# HELP tg_spill_requests_total Total requests served from or written to spill cache.\n# TYPE tg_spill_requests_total counter\ntg_spill_requests_total %d\n", r.spillRequests.Load()); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "# HELP tg_spill_bytes_used Current bytes used by the spill cache.\n# TYPE tg_spill_bytes_used gauge\ntg_spill_bytes_used %d\n", r.spillBytesUsed.Load()); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "# HELP tg_hedge_total Total speculative hedged fetches issued.\n# TYPE tg_hedge_total counter\ntg_hedge_total %d\n", r.hedgeTotal.Load()); err != nil {
		return err
	}

	if _, err := fmt.Fprintln(w, "# HELP tg_floodwait_seconds_total Cumulative Telegram FLOOD_WAIT duration in seconds."); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "# TYPE tg_floodwait_seconds_total counter"); err != nil {
		return err
	}
	floodKeys := sortedKeys(floodCopy)
	for _, k := range floodKeys {
		kind, dc := splitPair(k)
		if _, err := fmt.Fprintf(w, "tg_floodwait_seconds_total{kind=\"%s\",dc=\"%s\"} %.3f\n", kind, dc, floodCopy[k]); err != nil {
			return err
		}
	}

	if _, err := fmt.Fprintln(w, "# HELP tg_aimd_window Current AIMD inflight window per bot and lane."); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "# TYPE tg_aimd_window gauge"); err != nil {
		return err
	}
	aimdKeys := sortedKeys(aimdCopy)
	for _, k := range aimdKeys {
		bot, lane := splitPair(k)
		if _, err := fmt.Fprintf(w, "tg_aimd_window{bot=\"%s\",lane=\"%s\"} %.3f\n", bot, lane, aimdCopy[k]); err != nil {
			return err
		}
	}

	if _, err := fmt.Fprintf(w, "# HELP tg_active_streams Number of currently active media streams.\n# TYPE tg_active_streams gauge\ntg_active_streams %d\n", r.activeStreams.Load()); err != nil {
		return err
	}
	return nil
}

// Handler returns an http.Handler serving /internal/metrics in Prometheus format.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_ = r.WritePrometheus(w)
	})
}

func sortedKeys(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func splitPair(k string) (string, string) {
	for i := 0; i < len(k); i++ {
		if k[i] == '|' {
			return k[:i], k[i+1:]
		}
	}
	return k, ""
}
