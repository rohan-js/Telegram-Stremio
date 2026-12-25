module github.com/rohan-js/Telegram-Stremio/dataplane

go 1.26

// Phase 1A (internal/spill) uses only the Go standard library so `go mod tidy`
// and `go test ./...` succeed cleanly with zero external network fetches.
// Planned dependencies for Phase 1B+ (add to require when imported):
//   github.com/gotd/td v0.180.0
//   github.com/VictoriaMetrics/metrics v1.45.0
//   modernc.org/sqlite v1.64.0
//   github.com/abema/go-mp4 v1.8.0
//   github.com/anacrolix/torrent v1.66.2
