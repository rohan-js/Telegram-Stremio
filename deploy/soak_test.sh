#!/usr/bin/env bash
set -euo pipefail

# Non-destructive bounded soak script for streaming & memory stability checks.
#
# Environment overrides:
#   CYCLES           Number of bounded soak cycles (default: 5)
#   SLEEP_SECONDS    Delay between cycles (default: 2)
#   BASE_URL         Base URL for the app (default: http://127.0.0.1:8000)
#   STREAM_STATS_URL Stats endpoint (default: ${BASE_URL}/stream/stats)
#   PICKER_URL       Optional stream-picker URL to probe each cycle
#   STREAM_URL       Optional /dl/... URL for head, 4 MB playback, and rewind
#   HEAD_BYTES       Head probe byte count (default: 262144 = 256 KiB)
#   PLAYBACK_BYTES   Playback probe byte count (default: 4194304 = 4 MiB)
#   REWIND_OFFSET    Start offset for rewind seek (default: 0)
#   REWIND_BYTES     Length for rewind seek (default: 524288 = 512 KiB)
#   MEM_MIN_MIB      Abort cleanly if MemAvailable drops below this (default: 180)
#   CURL_MAX_TIME    Per-request curl timeout in seconds (default: 30)

CYCLES="${CYCLES:-5}"
SLEEP_SECONDS="${SLEEP_SECONDS:-2}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
STREAM_STATS_URL="${STREAM_STATS_URL:-${BASE_URL}/stream/stats}"
PICKER_URL="${PICKER_URL:-}"
STREAM_URL="${STREAM_URL:-}"
HEAD_BYTES="${HEAD_BYTES:-262144}"
PLAYBACK_BYTES="${PLAYBACK_BYTES:-4194304}"
REWIND_OFFSET="${REWIND_OFFSET:-0}"
REWIND_BYTES="${REWIND_BYTES:-524288}"
MEM_MIN_MIB="${MEM_MIN_MIB:-180}"
CURL_MAX_TIME="${CURL_MAX_TIME:-30}"

read_mem_available_mib() {
  awk '/^MemAvailable:/ { printf "%d\n", $2 / 1024; found=1 } END { if (!found) exit 1 }' /proc/meminfo
}

check_mem_guard() {
  local label="$1"
  local avail_mib
  if [ ! -r /proc/meminfo ]; then
    echo "[mem:${label}] /proc/meminfo not readable; skipping guard" >&2
    return 0
  fi
  avail_mib="$(read_mem_available_mib)"
  echo "[mem:${label}] MemAvailable=${avail_mib} MiB (min=${MEM_MIN_MIB} MiB)"
  if [ "${avail_mib}" -lt "${MEM_MIN_MIB}" ]; then
    echo "ABORT: MemAvailable (${avail_mib} MiB) < ${MEM_MIN_MIB} MiB threshold." >&2
    exit 4
  fi
}

check_stats() {
  local label="$1"
  local active
  active="$(
    curl -fsS --max-time 10 "${STREAM_STATS_URL}" \
      | python3 -c 'import json,sys; print(len(json.load(sys.stdin).get("active_streams", [])))'
  )"
  echo "[stats:${label}] active_streams=${active}"
}

head_end=$((HEAD_BYTES - 1))
playback_end=$((PLAYBACK_BYTES - 1))
rewind_end=$((REWIND_OFFSET + REWIND_BYTES - 1))

echo "Starting bounded soak: cycles=${CYCLES} mem_min=${MEM_MIN_MIB}MiB base=${BASE_URL}"
check_mem_guard "pre"

for cycle in $(seq 1 "${CYCLES}"); do
  echo "--- cycle ${cycle}/${CYCLES} ---"
  check_mem_guard "cycle-${cycle}-start"

  if [ -n "${PICKER_URL}" ]; then
    curl -fsS --max-time "${CURL_MAX_TIME}" -o /dev/null \
      -w "[picker] code=%{http_code} ttfb=%{time_starttransfer}s total=%{time_total}s\n" \
      "${PICKER_URL}"
  fi

  if [ -n "${STREAM_URL}" ]; then
    # 256 KB head probe
    curl -fsS --max-time "${CURL_MAX_TIME}" -o /dev/null \
      -H "Range: bytes=0-${head_end}" \
      -w "[head-256k] code=%{http_code} bytes=%{size_download} ttfb=%{time_starttransfer}s total=%{time_total}s\n" \
      "${STREAM_URL}"

    # 4 MB sequential playback probe
    curl -fsS --max-time "${CURL_MAX_TIME}" -o /dev/null \
      -H "Range: bytes=0-${playback_end}" \
      -w "[play-4m] code=%{http_code} bytes=%{size_download} ttfb=%{time_starttransfer}s total=%{time_total}s\n" \
      "${STREAM_URL}"

    # Rewind seek probe
    curl -fsS --max-time "${CURL_MAX_TIME}" -o /dev/null \
      -H "Range: bytes=${REWIND_OFFSET}-${rewind_end}" \
      -w "[rewind] code=%{http_code} bytes=%{size_download} ttfb=%{time_starttransfer}s total=%{time_total}s\n" \
      "${STREAM_URL}"
  fi

  check_stats "cycle-${cycle}"
  check_mem_guard "cycle-${cycle}-end"

  if [ "${cycle}" -lt "${CYCLES}" ] && [ "${SLEEP_SECONDS}" -gt 0 ]; then
    sleep "${SLEEP_SECONDS}"
  fi
done

echo "Soak completed cleanly (${CYCLES} cycle(s))."
