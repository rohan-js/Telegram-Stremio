package main

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/rohan-js/Telegram-Stremio/dataplane/internal/metrics"
	"github.com/rohan-js/Telegram-Stremio/dataplane/internal/mtproto"
	"github.com/rohan-js/Telegram-Stremio/dataplane/internal/probe"
)

const (
	defaultListenAddr      = "10.77.0.2:9001"
	defaultShutdownTimeout = 10 * time.Second
	secretHeader           = "X-Internal-Secret"
)

type probeRequest struct {
	HeadB64  string `json:"head_b64"`
	TailB64  string `json:"tail_b64"`
	FileSize int64  `json:"file_size"`
}

func main() {
	startedAt := time.Now()
	addr := envOr("TG_WORKER_ADDR", defaultListenAddr)
	secret := os.Getenv("TG_INTERNAL_SECRET")
	if secret == "" {
		log.Fatal("tg-fetch-worker: TG_INTERNAL_SECRET must be set")
	}
	fwmark := envIntOr("TG_FWMARK", mtproto.DefaultFWMark)
	shutdownTimeout := envDurationOr("TG_SHUTDOWN_TIMEOUT", defaultShutdownTimeout)

	poolCfg := mtproto.DefaultPoolConfig()
	poolCfg.FWMark = fwmark
	bots := mtproto.ParseMultiTokensEnv(os.Getenv)

	reg := metrics.NewRegistry()
	hedges := mtproto.NewHedgeBudget()
	fileRefCache := mtproto.NewFileRefCache(mtproto.DefaultFileRefTTL)
	_ = mtproto.MarkedDialer(fwmark)

	mux := http.NewServeMux()
	healthHandler := func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "ok",
			"role":       "fetch-worker",
			"fwmark":     fwmark,
			"uptime_sec": int64(time.Since(startedAt).Seconds()),
		})
	}
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/healthz", healthHandler)

	mux.Handle("/internal/stats", requireSecret(secret, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		rpcs, hedgeCnt, tripped := hedges.Stats()
		writeJSON(w, http.StatusOK, map[string]any{
			"status":                 "ok",
			"role":                   "fetch-worker",
			"fwmark":                 fwmark,
			"uptime_sec":             int64(time.Since(startedAt).Seconds()),
			"bots_configured":        len(bots),
			"pool_dc_conns":          poolCfg.DCConns,
			"pool_inflight_per_conn": poolCfg.MaxInflightPerConn,
			"file_ref_cache_len":     fileRefCache.Len(),
			"hedge_window_rpc":       rpcs,
			"hedge_window_cnt":       hedgeCnt,
			"hedge_tripped":          tripped,
		})
	})))

	mux.Handle("/internal/probe", requireSecret(secret, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	})))

	mux.Handle("/fetch", requireSecret(secret, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// Skeleton endpoint: real gotd/td chunk fetching plugs in via mtproto.ChunkFetcher.
		http.Error(w, "fetch worker not yet wired to gotd pool", http.StatusNotImplemented)
	})))

	mux.Handle("/metrics", requireSecret(secret, reg.Handler()))
	mux.Handle("/internal/metrics", requireSecret(secret, reg.Handler()))

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       90 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("tg-fetch-worker: listening on %s (fwmark 0x%x, bots=%d)", addr, fwmark, len(bots))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	select {
	case sig := <-sigCh:
		log.Printf("tg-fetch-worker: received %s, shutting down", sig)
	case err := <-errCh:
		log.Fatalf("tg-fetch-worker: server error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("tg-fetch-worker: graceful shutdown error: %v", err)
	}
}

func requireSecret(expected string, next http.Handler) http.Handler {
	expectedBytes := []byte(expected)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := []byte(r.Header.Get(secretHeader))
		if len(got) != len(expectedBytes) || subtle.ConstantTimeCompare(got, expectedBytes) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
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
