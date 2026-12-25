package main

import (
	"context"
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

type serverDeps struct {
	metrics   *metrics.Registry
	cooldowns *mtproto.CooldownTracker
	hedges    *mtproto.HedgeBudget
	dialer    *net.Dialer
	fwmark    int
	spill     SpillService
	probe     ProbeService
}

func main() {
	sockPath := envOr("TG_DATAPLANE_SOCK", defaultSocketPath)
	fwmark := envIntOr("TG_FWMARK", mtproto.DefaultFWMark)
	shutdownTimeout := envDurationOr("TG_SHUTDOWN_TIMEOUT", defaultShutdownTimeout)

	deps := &serverDeps{
		metrics:   metrics.NewRegistry(),
		cooldowns: mtproto.NewCooldownTracker(),
		hedges:    mtproto.NewHedgeBudget(),
		dialer:    mtproto.MarkedDialer(fwmark),
		fwmark:    fwmark,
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
		log.Printf("tg-dataplane: listening on unix:%s (mode %04o, fwmark 0x%x)", sockPath, defaultSocketMode, fwmark)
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

	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "ok",
			"fwmark": d.fwmark,
		})
	})

	mux.HandleFunc("/internal/stats", func(w http.ResponseWriter, _ *http.Request) {
		rpcs, hedges, tripped := d.hedges.Stats()
		var spillBytes int64
		if d.spill != nil {
			spillBytes = d.spill.BytesUsed()
			d.metrics.SetSpillBytesUsed(spillBytes)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":           "ok",
			"spill_bytes_used": spillBytes,
			"hedge_window_rpc": rpcs,
			"hedge_window_cnt": hedges,
			"hedge_tripped":    tripped,
		})
	})

	mux.Handle("/internal/metrics", d.metrics.Handler())

	mux.HandleFunc("/dl/", func(w http.ResponseWriter, r *http.Request) {
		d.metrics.IncActiveStreams()
		defer d.metrics.DecActiveStreams()

		if d.spill != nil {
			d.metrics.IncSpillRequests()
			d.spill.ServeHTTP(w, r)
			return
		}
		http.Error(w, "dl handler not yet wired", http.StatusNotImplemented)
	})

	mux.HandleFunc("/downloaded/", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "downloaded handler not yet wired", http.StatusNotImplemented)
	})

	mux.HandleFunc("/probe/", func(w http.ResponseWriter, r *http.Request) {
		if d.probe != nil {
			d.probe.ServeHTTP(w, r)
			return
		}
		http.Error(w, "probe handler not yet wired", http.StatusNotImplemented)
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
