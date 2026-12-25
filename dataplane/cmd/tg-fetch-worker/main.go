package main

import (
	"context"
	"crypto/subtle"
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
)

const (
	defaultListenAddr      = "10.77.0.2:9001"
	defaultShutdownTimeout = 10 * time.Second
	secretHeader           = "X-Internal-Secret"
)

func main() {
	addr := envOr("TG_WORKER_ADDR", defaultListenAddr)
	secret := os.Getenv("TG_INTERNAL_SECRET")
	if secret == "" {
		log.Fatal("tg-fetch-worker: TG_INTERNAL_SECRET must be set")
	}
	fwmark := envIntOr("TG_FWMARK", mtproto.DefaultFWMark)
	shutdownTimeout := envDurationOr("TG_SHUTDOWN_TIMEOUT", defaultShutdownTimeout)

	reg := metrics.NewRegistry()
	_ = mtproto.MarkedDialer(fwmark)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "ok",
			"role":   "fetch-worker",
			"fwmark": fwmark,
		})
	})

	mux.Handle("/fetch", requireSecret(secret, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// Skeleton endpoint: real gotd/td chunk fetching plugs in via mtproto.ChunkFetcher.
		http.Error(w, "fetch worker not yet wired to gotd pool", http.StatusNotImplemented)
	})))

	mux.Handle("/metrics", requireSecret(secret, reg.Handler()))

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       90 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("tg-fetch-worker: listening on %s (fwmark 0x%x)", addr, fwmark)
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
