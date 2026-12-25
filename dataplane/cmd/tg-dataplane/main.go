package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/rohan-js/Telegram-Stremio/dataplane/internal/metrics"
	"github.com/rohan-js/Telegram-Stremio/dataplane/internal/mtproto"
	"github.com/rohan-js/Telegram-Stremio/dataplane/internal/probe"
)

const (
	defaultSocketPath      = "/run/tg-stremio/dataplane.sock"
	defaultSocketMode      = 0o660
	defaultShutdownTimeout = 15 * time.Second
)

// SpillService is the narrow seam where internal/spill plugs into the server.
type SpillService interface {
	BytesUsed() int64
	ServeHTTP(w http.ResponseWriter, r *http.Request)
}

// ProbeService is the narrow seam where internal/probe plugs into the server.
type ProbeService interface {
	ServeHTTP(w http.ResponseWriter, r *http.Request)
}

type probeRequest struct {
	HeadB64  string `json:"head_b64"`
	TailB64  string `json:"tail_b64"`
	FileSize int64  `json:"file_size"`
}

type serverDeps struct {
	startedAt    time.Time
	metrics      *metrics.Registry
	cooldowns    *mtproto.CooldownTracker
	hedges       *mtproto.HedgeBudget
	fileRefCache *mtproto.FileRefCache
	poolCfg      mtproto.PoolConfig
	bots         []mtproto.BotLaneConfig
	dialer       *net.Dialer
	fwmark       int
	spill        SpillService
	probe        ProbeService
}

func main() {
	sockPath := envOr("TG_DATAPLANE_SOCK", defaultSocketPath)
	fwmark := envIntOr("TG_FWMARK", mtproto.DefaultFWMark)
	shutdownTimeout := envDurationOr("TG_SHUTDOWN_TIMEOUT", defaultShutdownTimeout)

	poolCfg := mtproto.DefaultPoolConfig()
	poolCfg.FWMark = fwmark
	bots := mtproto.ParseMultiTokensEnv(os.Getenv)

	deps := &serverDeps{
		startedAt:    time.Now(),
		metrics:      metrics.NewRegistry(),
		cooldowns:    mtproto.NewCooldownTracker(),
		hedges:       mtproto.NewHedgeBudget(),
		fileRefCache: mtproto.NewFileRefCache(mtproto.DefaultFileRefTTL),
		poolCfg:      poolCfg,
		bots:         bots,
		dialer:       mtproto.MarkedDialer(fwmark),
		fwmark:       fwmark,
	}

	mux := buildMux(deps)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
	}

	ln, err := listenUnix(sockPath, defaultSocketMode)
	if err != nil {
		log.Fatalf("tg-dataplane: listen %s: %v", sockPath, err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("tg-dataplane: listening on unix:%s (mode %04o, fwmark 0x%x, bots=%d, pool=%dx%d)",
			sockPath, defaultSocketMode, fwmark, len(bots), poolCfg.DCConns, poolCfg.MaxInflightPerConn)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	select {
	case sig := <-sigCh:
		log.Printf("tg-dataplane: received %s, shutting down", sig)
	case err := <-errCh:
		log.Fatalf("tg-dataplane: server error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("tg-dataplane: graceful shutdown error: %v", err)
	}
}

func buildMux(d *serverDeps) *http.ServeMux {
	mux := http.NewServeMux()

	healthHandler := func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "ok",
			"role":       "dataplane",
			"fwmark":     d.fwmark,
			"uptime_sec": int64(time.Since(d.startedAt).Seconds()),
		})
	}
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/healthz", healthHandler)

	mux.HandleFunc("/internal/stats", func(w http.ResponseWriter, _ *http.Request) {
		rpcs, hedges, tripped := d.hedges.Stats()
		var spillBytes int64
		if d.spill != nil {
			spillBytes = d.spill.BytesUsed()
			d.metrics.SetSpillBytesUsed(spillBytes)
		}
		laneCounts := map[string]int{"direct": 0, "warp": 0, "relay": 0}
		for _, b := range d.bots {
			laneCounts[b.Lane]++
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":                 "ok",
			"role":                   "dataplane",
			"fwmark":                 d.fwmark,
			"warp_fwmark":            mtproto.DefaultFWMark,
			"drivers_compiled":       true,
			"capabilities": map[string]bool{
				"healthz":     true,
				"probe":       true,
				"metrics":     true,
				"dl_info":     true,
				"spill_bound": d.spill != nil,
			},
			"uptime_sec":             int64(time.Since(d.startedAt).Seconds()),
			"bots_configured":        len(d.bots),
			"bot_lanes":              laneCounts,
			"pool_dc_conns":          d.poolCfg.DCConns,
			"pool_inflight_per_conn": d.poolCfg.MaxInflightPerConn,
			"file_ref_cache_len":     d.fileRefCache.Len(),
			"spill_bytes_used":       spillBytes,
			"hedge_window_rpc":       rpcs,
			"hedge_window_cnt":       hedges,
			"hedge_tripped":          tripped,
		})
	})

	mux.Handle("/internal/metrics", d.metrics.Handler())

	probeHandler := func(w http.ResponseWriter, r *http.Request) {
		if d.probe != nil {
			d.probe.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req probeRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json payload"})
			return
		}
		head, err := base64.StdEncoding.DecodeString(req.HeadB64)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid head_b64"})
			return
		}
		var tail []byte
		if req.TailB64 != "" {
			tail, err = base64.StdEncoding.DecodeString(req.TailB64)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid tail_b64"})
				return
			}
		}
		info, ok := probe.ProbeContainer(head, tail, req.FileSize)
		if !ok {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"ok": false, "error": "unrecognized container"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "media_info": info})
	}
	mux.HandleFunc("/internal/probe", probeHandler)
	mux.HandleFunc("/probe/", probeHandler)

	mux.HandleFunc("/dl/", func(w http.ResponseWriter, r *http.Request) {
		d.metrics.IncActiveStreams()
		defer d.metrics.DecActiveStreams()

		if d.spill != nil {
			d.metrics.IncSpillRequests()
			d.spill.ServeHTTP(w, r)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":         "ready",
			"role":           "dataplane",
			"endpoint":       "/dl/",
			"path":           r.URL.Path,
			"method":         r.Method,
			"warp_fwmark":    mtproto.DefaultFWMark,
			"spill_attached": false,
			"message":        "dataplane /dl/ endpoint active; spill store not bound",
		})
	})

	mux.HandleFunc("/downloaded/", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "downloaded handler not yet wired", http.StatusNotImplemented)
	})

	return mux
}

func listenUnix(sockPath string, mode os.FileMode) (net.Listener, error) {
	dir := filepath.Dir(sockPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(sockPath, mode); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func envDurationOr(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}
