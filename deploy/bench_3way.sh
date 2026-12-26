#!/usr/bin/env bash
# 3-way read-only streaming benchmark: Python (/dl/) vs Go (/dl-v3/) vs Rust (/dl-rs/).
#
# Safe to run while production services are live:
#   - Strictly read-only with bounded byte ranges everywhere.
#   - Reads DEFAULT_ADDON_TOKEN from config.env without ever printing it or full URLs.
#
# Usage:
#   ./deploy/bench_3way.sh [IMDb_ID]
#   Default IMDb_ID: tt0084602 (Rocky III)
set -u

BASE="${BASE:-https://telegram-stremio.duckdns.org}"
CONFIG_ENV="${CONFIG_ENV:-/home/ubuntu/telegram-stremio/config.env}"
IMDB="${1:-tt0084602}"
HEALTH_RUNS="${HEALTH_RUNS:-5}"
CURL_TIMEOUT="${CURL_TIMEOUT:-60}"

if [[ ! -r "$CONFIG_ENV" ]]; then
    echo "ERROR: cannot read $CONFIG_ENV" >&2
    exit 1
fi

TOKEN="$(grep -E '^DEFAULT_ADDON_TOKEN=' "$CONFIG_ENV" | head -n 1 | cut -d= -f2- | tr -d '"' | tr -d "'" | tr -d '\r')"
if [[ -z "$TOKEN" ]]; then
    echo "ERROR: DEFAULT_ADDON_TOKEN not found or empty in $CONFIG_ENV" >&2
    exit 1
fi

TMPDIR="$(mktemp -d "${TMPDIR:-/tmp}/bench_3way.XXXXXX")"
trap 'rm -rf "$TMPDIR"' EXIT

RESULTS_TSV="$TMPDIR/results.tsv"
: > "$RESULTS_TSV"
HEALTH_TSV="$TMPDIR/health.tsv"
: > "$HEALTH_TSV"

# Extract the first /dl/{token}/{encoded}/{filename} relative path ({encoded}/{filename}).
STREAM_JSON="$(curl -sS --max-time 25 "$BASE/stremio/$TOKEN/stream/movie/$IMDB.json" 2>/dev/null || true)"
PARSED="$(printf '%s' "$STREAM_JSON" | python3 -c '
import json, sys, urllib.parse
try:
    data = json.load(sys.stdin)
except Exception:
    sys.exit(0)
for s in data.get("streams", []) or []:
    u = s.get("url") or ""
    if "/dl/" not in u:
        continue
    path = urllib.parse.urlsplit(u).path
    idx = path.find("/dl/")
    rest = path[idx + 4:]
    parts = rest.split("/", 2)
    if len(parts) == 3 and parts[1] and parts[2]:
        # Print: encoded_and_name \t filename \t encoded_len
        print(f"{parts[1]}/{parts[2]}\t{parts[2]}\t{len(parts[1])}")
        break
')"

if [[ -z "$PARSED" ]]; then
    echo "ERROR: NO /dl/ STREAM URL FOUND for $IMDB" >&2
    exit 1
fi

IFS=$'\t' read -r REL_PATH SAFE_NAME ENCODED_LEN <<< "$PARSED"

echo "============================================================"
echo "3-Way Streaming Benchmark (read-only, bounded ranges)"
echo "Target IMDb : $IMDB"
echo "Stream file : $SAFE_NAME (encoded_id_len=$ENCODED_LEN)"
echo "Timestamp   : $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
echo "Base URL    : $BASE"
echo "============================================================"
echo

# ------------------------------------------------------------------
# 1. Active streams & X-Accel / cache status (read-only)
# ------------------------------------------------------------------
echo "--- 1. Active streams & cache status ---"
curl -sS --max-time 10 "http://127.0.0.1:8000/stream/stats" 2>/dev/null | python3 -c '
import json, sys
raw = sys.stdin.read().strip()
if not raw:
    print("python /stream/stats: unreachable or empty")
    sys.exit(0)
try:
    d = json.loads(raw)
except Exception as e:
    print(f"python /stream/stats parse error: {e}")
    sys.exit(0)
active = d.get("active_streams")
if isinstance(active, list):
    active_cnt = len(active)
elif isinstance(active, (int, float)):
    active_cnt = int(active)
else:
    active_cnt = "unknown"
print(f"python active_streams : {active_cnt}")
for k in ("index_cache", "spill_cache", "head_cache", "seek_cache"):
    if k in d:
        print(f"  {k}: {json.dumps(d[k])[:180]}")
' || echo "python /stream/stats: unavailable"

RS_CACHE_DIR="${RS_CACHE_DIR:-/mnt/stremio-downloads/cache-rs}"
if [[ -d "$RS_CACHE_DIR" && -r "$RS_CACHE_DIR" ]]; then
    RS_FILES="$(find "$RS_CACHE_DIR" -maxdepth 3 -type f 2>/dev/null | wc -l | tr -d ' ')"
    RS_SIZE="$(du -sh "$RS_CACHE_DIR" 2>/dev/null | awk '{print $1}')"
    echo "rust cache-rs dir     : ${RS_FILES:-0} files (${RS_SIZE:-n/a})"
else
    echo "rust cache-rs dir     : not present/readable ($RS_CACHE_DIR)"
fi

GO_CACHE_DIR="${GO_CACHE_DIR:-/mnt/stremio-downloads/cache}"
if [[ -d "$GO_CACHE_DIR" && -r "$GO_CACHE_DIR" ]]; then
    GO_FILES="$(find "$GO_CACHE_DIR" -maxdepth 3 -type f 2>/dev/null | wc -l | tr -d ' ')"
    GO_SIZE="$(du -sh "$GO_CACHE_DIR" 2>/dev/null | awk '{print $1}')"
    echo "go/shared cache dir   : ${GO_FILES:-0} files (${GO_SIZE:-n/a})"
fi
echo

# ------------------------------------------------------------------
# 2. Memory footprint (RSS MiB) & host MemAvailable
# ------------------------------------------------------------------
echo "--- 2. Process RSS (MiB) & host MemAvailable ---"
rss_from_pid() {
    local pid="$1"
    if [[ -n "$pid" && "$pid" =~ ^[0-9]+$ && "$pid" -gt 0 && -r "/proc/$pid/status" ]]; then
        awk '/^VmRSS:/ { printf "%.2f", $2/1024.0; found=1 } END { if (!found) print "n/a" }' "/proc/$pid/status"
    else
        echo "n/a"
    fi
}

rss_from_service() {
    local svc="$1"
    local pid=""
    if command -v systemctl >/dev/null 2>&1; then
        pid="$(systemctl show -p MainPID --value "$svc" 2>/dev/null || true)"
    fi
    if [[ -z "$pid" || "$pid" == "0" ]]; then
        pid="$(pgrep -xo "$svc" 2>/dev/null || true)"
    fi
    rss_from_pid "$pid"
}

TG_RSS="n/a"
if command -v docker >/dev/null 2>&1; then
    TG_PID="$(docker inspect -f '{{.State.Pid}}' tg_stremio 2>/dev/null || true)"
    TG_RSS="$(rss_from_pid "$TG_PID")"
fi
GO_RSS="$(rss_from_service tg-dataplane)"
RS_RSS="$(rss_from_service tgstream-exp)"
FW_RSS="$(rss_from_service tg-fetch-worker)"
MEM_AVAIL="$(awk '/^MemAvailable:/ { printf "%.1f", $2/1024.0 }' /proc/meminfo 2>/dev/null || echo "n/a")"

printf "  %-18s : %s MiB\n" "tg_stremio" "$TG_RSS"
printf "  %-18s : %s MiB\n" "tg-dataplane" "$GO_RSS"
printf "  %-18s : %s MiB\n" "tgstream-exp" "$RS_RSS"
printf "  %-18s : %s MiB\n" "tg-fetch-worker" "$FW_RSS"
printf "  %-18s : %s MiB\n" "host MemAvailable" "$MEM_AVAIL"
echo

# ------------------------------------------------------------------
# 3. 3-way health TTFB p50 (5 runs each)
# ------------------------------------------------------------------
echo "--- 3. Health TTFB p50 ($HEALTH_RUNS runs each) ---"
measure_health() {
    local label="$1"
    local path="$2"
    local samples_file="$TMPDIR/health_${label}.txt"
    : > "$samples_file"
    local last_code="000"
    local i
    for ((i = 1; i <= HEALTH_RUNS; i++)); do
        local out
        out="$(curl -sS -o /dev/null --max-time 15 -w '%{http_code} %{time_starttransfer}' "$BASE$path" 2>/dev/null || echo '000 0')"
        local code ttfb_s
        read -r code ttfb_s <<< "$out"
        last_code="$code"
        printf '%s\n' "$ttfb_s" >> "$samples_file"
    done
    local stats
    stats="$(python3 -c '
import sys
vals = []
for line in open(sys.argv[1]):
    try:
        vals.append(float(line.strip()) * 1000.0)
    except Exception:
        pass
if not vals:
    print("n/a\tn/a\tn/a")
    sys.exit(0)
vals.sort()
n = len(vals)
p50 = vals[n // 2] if n % 2 == 1 else (vals[n // 2 - 1] + vals[n // 2]) / 2.0
print(f"{vals[0]:.1f}\t{p50:.1f}\t{vals[-1]:.1f}")
' "$samples_file")"
    local min_ms p50_ms max_ms
    IFS=$'\t' read -r min_ms p50_ms max_ms <<< "$stats"
    printf "  %-8s %-18s code=%-3s min=%6sms p50=%6sms max=%6sms\n" \
        "$label" "$path" "$last_code" "$min_ms" "$p50_ms" "$max_ms"
    printf "%s\t%s\t%s\t%s\n" "$label" "$last_code" "$p50_ms" "$min_ms/$max_ms" >> "$HEALTH_TSV"
}

measure_health "python" "/login"
measure_health "go"     "/dl-v3/healthz"
measure_health "rust"   "/dl-rs/healthz"
echo

# ------------------------------------------------------------------
# 4. 3-way streaming range matrix
# ------------------------------------------------------------------
echo "--- 4. Streaming range matrix ---"

# Run one bounded curl probe and record metrics without exposing token.
run_probe() {
    local stack="$1"
    local prefix="$2"
    local probe="$3"
    local mode="$4"       # HEAD or RANGE
    local range_spec="$5" # e.g. 0-262143 (empty for HEAD)

    local url="$BASE$prefix/$TOKEN/$REL_PATH"
    local hdr="$TMPDIR/hdr_${stack}_${probe}.txt"
    : > "$hdr"

    local out=""
    if [[ "$mode" == "HEAD" ]]; then
        out="$(curl -sS -I -D "$hdr" -o /dev/null --max-time "$CURL_TIMEOUT" \
            -w '%{http_code} %{time_starttransfer} %{time_total} %{size_download} %{speed_download}' \
            "$url" 2>/dev/null || echo '000 0 0 0 0')"
    else
        out="$(curl -sS -D "$hdr" -o /dev/null --max-time "$CURL_TIMEOUT" \
            -H "Range: bytes=$range_spec" \
            -w '%{http_code} %{time_starttransfer} %{time_total} %{size_download} %{speed_download}' \
            "$url" 2>/dev/null || echo '000 0 0 0 0')"
    fi

    local code ttfb_s total_s bytes speed_bps
    read -r code ttfb_s total_s bytes speed_bps <<< "$out"

    local info
    info="$(python3 -c '
import re, sys
hdr_path, mode, range_spec, code, ttfb_s, total_s, nbytes, speed_bps = sys.argv[1:9]
hdrs = {}
try:
    with open(hdr_path, "r", errors="replace") as f:
        for line in f:
            if ":" in line:
                k, v = line.split(":", 1)
                hdrs[k.strip().lower()] = v.strip()
except Exception:
    pass

ttfb_ms = float(ttfb_s) * 1000.0
total_ms = float(total_s) * 1000.0
mb_s = float(speed_bps) / (1024.0 * 1024.0)
cl = hdrs.get("content-length", "-")
cr = hdrs.get("content-range", "-")
xcache = hdrs.get("x-cache", hdrs.get("x-accel-buffering", ""))

if mode == "HEAD":
    cr_ok = "n/a"
    detail = f"cl={cl}"
else:
    s_str, e_str = range_spec.split("-", 1)
    expected_len = int(e_str) - int(s_str) + 1
    m = re.match(r"^bytes\s+(\d+)-(\d+)/(\d+|\*)$", cr)
    if m and int(m.group(1)) == int(s_str) and int(m.group(2)) == int(e_str) and int(nbytes) == expected_len:
        cr_ok = "OK"
    elif m and int(m.group(1)) == int(s_str) and int(m.group(2)) == int(e_str):
        cr_ok = f"PARTIAL({nbytes}/{expected_len})"
    elif cr == "-":
        cr_ok = "MISSING"
    else:
        cr_ok = f"MISMATCH({cr})"
    detail = f"cr={cr_ok}"

extra = f" x_cache={xcache}" if xcache else ""
print(f"{ttfb_ms:.1f}\t{total_ms:.1f}\t{mb_s:.2f}\t{cr_ok}\t{detail}{extra}")
' "$hdr" "$mode" "$range_spec" "$code" "$ttfb_s" "$total_s" "$bytes" "$speed_bps")"

    local ttfb_ms total_ms mb_s cr_ok detail
    IFS=$'\t' read -r ttfb_ms total_ms mb_s cr_ok detail <<< "$info"

    printf "  %-6s %-18s code=%-3s ttfb=%7sms total=%7sms bytes=%-8s speed=%6sMB/s %s\n" \
        "$stack" "$probe" "$code" "$ttfb_ms" "$total_ms" "$bytes" "$mb_s" "$detail"
    printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" \
        "$stack" "$probe" "$code" "$ttfb_ms" "$total_ms" "$bytes" "$mb_s" "$cr_ok" >> "$RESULTS_TSV"
}

run_stack() {
    local stack="$1"
    local prefix="$2"
    echo "[${stack}] route=${prefix}/<token>/<id>/${SAFE_NAME}"
    run_probe "$stack" "$prefix" "head"            "HEAD"  ""
    run_probe "$stack" "$prefix" "open_256k_0"     "RANGE" "0-262143"
    run_probe "$stack" "$prefix" "skip_16k_100m"   "RANGE" "104857600-104873727"
    run_probe "$stack" "$prefix" "rewind_16k_101m" "RANGE" "105906176-105922559"
    run_probe "$stack" "$prefix" "play_4m_100m"    "RANGE" "104857600-109051903"
    echo
}

run_stack "python" "/dl"
run_stack "go"     "/dl-v3"
run_stack "rust"   "/dl-rs"

# ------------------------------------------------------------------
# 5. Markdown summary table
# ------------------------------------------------------------------
echo "--- 5. Markdown summary ---"
python3 -c '
import sys

health_tsv, results_tsv, tg_rss, go_rss, rs_rss, fw_rss, mem_avail = sys.argv[1:8]

health = {}
for line in open(health_tsv):
    parts = line.rstrip("\n").split("\t")
    if len(parts) >= 4:
        health[parts[0]] = (parts[1], parts[2])

res = {}
for line in open(results_tsv):
    parts = line.rstrip("\n").split("\t")
    if len(parts) >= 8:
        stack, probe, code, ttfb, total, nbytes, mbs, crok = parts[:8]
        res[(stack, probe)] = (code, ttfb, total, nbytes, mbs, crok)

def fmt_cell(stack, probe, show_speed=False):
    v = res.get((stack, probe))
    if not v:
        return "n/a"
    code, ttfb, total, nbytes, mbs, crok = v
    if show_speed:
        return f"{code} / {ttfb}ms / {mbs} MB/s ({crok})"
    if probe == "head":
        return f"{code} / {ttfb}ms"
    return f"{code} / {ttfb}ms ({crok})"

def fmt_h(stack):
    v = health.get(stack)
    if not v:
        return "n/a"
    return f"{v[0]} / {v[1]}ms"

print("| Metric | Python (`/dl/`) | Go (`/dl-v3/`) | Rust (`/dl-rs/`) |")
print("|---|---|---|---|")
print("| Health TTFB p50 | {} | {} | {} |".format(fmt_h("python"), fmt_h("go"), fmt_h("rust")))
print("| `HEAD` | {} | {} | {} |".format(fmt_cell("python", "head"), fmt_cell("go", "head"), fmt_cell("rust", "head")))
print("| `open 256KB @0` | {} | {} | {} |".format(fmt_cell("python", "open_256k_0"), fmt_cell("go", "open_256k_0"), fmt_cell("rust", "open_256k_0")))
print("| `skip 16KB @100MB` | {} | {} | {} |".format(fmt_cell("python", "skip_16k_100m"), fmt_cell("go", "skip_16k_100m"), fmt_cell("rust", "skip_16k_100m")))
print("| `rewind 16KB @101MB` | {} | {} | {} |".format(fmt_cell("python", "rewind_16k_101m"), fmt_cell("go", "rewind_16k_101m"), fmt_cell("rust", "rewind_16k_101m")))
print("| `playback_sim 4MB @100MB` | {} | {} | {} |".format(fmt_cell("python", "play_4m_100m", True), fmt_cell("go", "play_4m_100m", True), fmt_cell("rust", "play_4m_100m", True)))
print(f"| Process RSS (MiB) | {tg_rss} | {go_rss} | {rs_rss} |")
print()
print(f"Notes: `tg-fetch-worker` RSS = {fw_rss} MiB; host `MemAvailable` = {mem_avail} MiB.")
' "$HEALTH_TSV" "$RESULTS_TSV" "$TG_RSS" "$GO_RSS" "$RS_RSS" "$FW_RSS" "$MEM_AVAIL"
