#!/usr/bin/env bash
set -euo pipefail

CONFIG="${CONFIG:-/home/ubuntu/telegram-stremio/config.env}"
LOG_FILE="${LOG_FILE:-/home/ubuntu/duckdns-watchdog.log}"
LOCK_FILE="${LOCK_FILE:-/tmp/duckdns_watchdog.lock}"
APP_DIR="${APP_DIR:-/home/ubuntu/telegram-stremio}"
CONTAINER="${CONTAINER:-tg_stremio}"
LOCAL_URL="${LOCAL_URL:-http://127.0.0.1:8000/login}"
DUCKDNS_UPDATE="${DUCKDNS_UPDATE:-/home/ubuntu/duckdns_update.sh}"
STREAM_STATS_URL="${STREAM_STATS_URL:-http://127.0.0.1:8000/stream/stats}"
STARTUP_GRACE_SECONDS="${STARTUP_GRACE_SECONDS:-240}"

exec 9>"${LOCK_FILE}"
if ! flock -n 9; then
  exit 0
fi

# Simple log rotation if > 5 MB
LOG_MAX_BYTES=$((5 * 1024 * 1024))
if [ -f "${LOG_FILE}" ]; then
  LOG_SIZE=$(stat -c%s "${LOG_FILE}" 2>/dev/null || wc -c < "${LOG_FILE}" 2>/dev/null || echo 0)
  if [ "${LOG_SIZE}" -gt "${LOG_MAX_BYTES}" ] 2>/dev/null; then
    mv -f "${LOG_FILE}" "${LOG_FILE}.1" 2>/dev/null || true
    : > "${LOG_FILE}" 2>/dev/null || true
  fi
fi

read_cfg_val() {
  local key="$1" raw
  raw=$(grep -E "^[[:space:]]*${key}=" "${CONFIG}" | tail -n 1 | cut -d= -f2- || true)
  raw="${raw%$'\r'}"
  raw=$(printf '%s' "${raw}" | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//')
  if [ "${#raw}" -ge 2 ]; then
    case "${raw}" in
      \"*\") raw="${raw#\"}"; raw="${raw%\"}" ;;
      \'*\') raw="${raw#\'}"; raw="${raw%\'}" ;;
    esac
  fi
  printf '%s' "${raw}"
}

STAMP=$(date -u +%Y-%m-%dT%H:%M:%SZ)
BASE_URL=$(read_cfg_val "BASE_URL")
ADDON_TOKEN=$(read_cfg_val "DEFAULT_ADDON_TOKEN")
OWNER_TG_ID=$(read_cfg_val "OWNER_ID")
BOT_TOKEN=$(read_cfg_val "BOT_TOKEN")

if [ -z "${BASE_URL}" ] || [ -z "${ADDON_TOKEN}" ]; then
  echo "${STAMP} status=error reason=missing_config_values" >> "${LOG_FILE}"
  exit 1
fi

HOST=$(echo "${BASE_URL}" | sed -E "s#https?://([^/]+).*#\1#")
MANIFEST_URL="${BASE_URL%/}/stremio/${ADDON_TOKEN}/manifest.json"

# --- Cert expiry check (log-only metrics + critical owner alert) ---
CERT_DAYS_LEFT=-1
CERT_WARN=0
CERT_CRITICAL=0
CERT_PATH="/etc/letsencrypt/live/telegram-stremio.duckdns.org/cert.pem"
if sudo test -f "${CERT_PATH}"; then
  EXPIRY_DATE=$(sudo openssl x509 -in "${CERT_PATH}" -noout -enddate 2>/dev/null | cut -d= -f2)
  if [ -n "${EXPIRY_DATE}" ]; then
    EXPIRY_EPOCH=$(date -u -d "${EXPIRY_DATE}" +%s 2>/dev/null || echo "")
    NOW_EPOCH=$(date -u +%s)
    if [ -n "${EXPIRY_EPOCH}" ]; then
      CERT_DAYS_LEFT=$(( (EXPIRY_EPOCH - NOW_EPOCH) / 86400 ))
      if [ "${CERT_DAYS_LEFT}" -lt 7 ]; then
        CERT_CRITICAL=1
      elif [ "${CERT_DAYS_LEFT}" -lt 30 ]; then
        CERT_WARN=1
      fi
    fi
  fi
fi

metric_mem_available_mb() {
  awk '/MemAvailable:/ { print int($2 / 1024) }' /proc/meminfo
}

metric_swap_total_mb() {
  awk '/SwapTotal:/ { print int($2 / 1024) }' /proc/meminfo
}

metric_swap_free_mb() {
  awk '/SwapFree:/ { print int($2 / 1024) }' /proc/meminfo
}

metric_root_used_pct() {
  df -P / | awk 'NR == 2 { gsub("%", "", $5); print $5 }'
}

compose_cmd() {
  docker compose version >/dev/null 2>&1 || return 1
  echo "docker compose"
}

container_state() {
  docker inspect -f '{{.State.Status}}{{if .State.Health}}/{{.State.Health.Status}}{{end}}' "${CONTAINER}" 2>/dev/null || echo "missing"
}

container_uptime_sec() {
  local started_at started_epoch now_epoch
  started_at=$(docker inspect -f '{{.State.StartedAt}}' "${CONTAINER}" 2>/dev/null || true)
  if [ -z "${started_at}" ] || [ "${started_at}" = "0001-01-01T00:00:00Z" ]; then
    echo "-1"
    return
  fi
  started_epoch=$(date -u -d "${started_at}" +%s 2>/dev/null || echo "")
  if [ -z "${started_epoch}" ]; then
    echo "-1"
    return
  fi
  now_epoch=$(date -u +%s)
  echo $((now_epoch - started_epoch))
}

check_local_ready() {
  curl -fsS --max-time 5 -o /dev/null "${LOCAL_URL}"
}

metric_app_response_ms() {
  local value
  value=$(curl -fsS --max-time 8 -o /dev/null -w '%{time_total}' "${LOCAL_URL}" 2>/dev/null || echo "")
  if [ -z "${value}" ]; then
    echo "-1"
  else
    awk -v sec="${value}" 'BEGIN { printf "%d", sec * 1000 }'
  fi
}

metric_active_streams() {
  curl -fsS --max-time 5 "${STREAM_STATS_URL}" 2>/dev/null \
    | python3 -c 'import sys,json; print(len(json.load(sys.stdin).get("active_streams", [])))' 2>/dev/null \
    || echo "-1"
}

metric_last_stream_error() {
  docker logs --tail 200 "${CONTAINER}" 2>/dev/null \
    | grep -Ei 'stream chunk failure|chunk timeout|consumer_error|producer_error|Traceback|ERROR' \
    | tail -1 \
    | tr ' ' '_' \
    | cut -c1-240 \
    || true
}

wait_for_local_ready() {
  local timeout_sec=${1:-${STARTUP_GRACE_SECONDS}}
  local waited=0
  while [ "${waited}" -lt "${timeout_sec}" ]; do
    if check_local_ready; then
      return 0
    fi
    sleep 5
    waited=$((waited + 5))
  done
  return 1
}

# --- Owner Telegram alert (curl direct to api.telegram.org): works even
# --- when the FastAPI app is dead, unlike in-app owner_alerts. Per-event
# --- cooldown files keep a persistent problem chatty-but-not-spammy
# --- (one message per event type per 30 min). Token never echoed/logged.
ALERT_STATE_DIR="${ALERT_STATE_DIR:-/home/ubuntu/.duckdns_watchdog}"
ALERT_COOLDOWN_SEC="${ALERT_COOLDOWN_SEC:-1800}"

tg_alert() {
  local key="$1"
  local text="$2"
  [ -n "${BOT_TOKEN:-}" ] && [ -n "${OWNER_TG_ID:-}" ] || return 0
  mkdir -p "${ALERT_STATE_DIR}" 2>/dev/null || return 0
  local now last=0
  now=$(date -u +%s)
  if [ -f "${ALERT_STATE_DIR}/last_alert_${key}" ]; then
    last=$(cat "${ALERT_STATE_DIR}/last_alert_${key}" 2>/dev/null || echo 0)
  fi
  if [ $((now - last)) -lt "${ALERT_COOLDOWN_SEC}" ]; then
    return 0
  fi
  if curl -fsS --max-time 10 -o /dev/null \
      -X POST "https://api.telegram.org/bot${BOT_TOKEN}/sendMessage" \
      --data-urlencode "chat_id=${OWNER_TG_ID}" \
      --data-urlencode "text=${text}" 2>/dev/null; then
    echo "${now}" > "${ALERT_STATE_DIR}/last_alert_${key}"
  fi
  return 0
}

log_line() {
  local status="$1"
  shift || true
  local mem_avail_mb swap_total_mb swap_free_mb root_used_pct state uptime_sec app_response_ms active_streams last_stream_error
  mem_avail_mb=$(metric_mem_available_mb)
  swap_total_mb=$(metric_swap_total_mb)
  swap_free_mb=$(metric_swap_free_mb)
  root_used_pct=$(metric_root_used_pct)
  state=$(container_state)
  uptime_sec=$(container_uptime_sec)
  app_response_ms=$(metric_app_response_ms)
  active_streams=$(metric_active_streams)
  last_stream_error=$(metric_last_stream_error)
  echo "${STAMP} status=${status} $* mem_avail_mb=${mem_avail_mb} swap_free_mb=${swap_free_mb} swap_total_mb=${swap_total_mb} root_used_pct=${root_used_pct} container=${state} container_uptime_sec=${uptime_sec} app_response_ms=${app_response_ms} active_streams=${active_streams} last_stream_error=${last_stream_error:-none} cert_days_left=${CERT_DAYS_LEFT} cert_warn=${CERT_WARN} cert_critical=${CERT_CRITICAL}" >> "${LOG_FILE}"
}

DNS_OK=0
PUBLIC_OK=0
LOCAL_OK=0
CONTAINER_OK=0
MEM_CRITICAL=0
DISK_CRITICAL=0
ACTIVE_STREAMS=0

getent hosts "${HOST}" >/dev/null 2>&1 && DNS_OK=1
curl -fsS --max-time 15 -o /dev/null "${MANIFEST_URL}" && PUBLIC_OK=1 || true
check_local_ready && LOCAL_OK=1 || true
ACTIVE_STREAMS=$(metric_active_streams)
CONTAINER_UPTIME_SEC=$(container_uptime_sec)

STATE=$(container_state)
case "${STATE}" in
  running|running/healthy|running/starting) CONTAINER_OK=1 ;;
esac

MEM_AVAIL_MB=$(metric_mem_available_mb)
SWAP_TOTAL_MB=$(metric_swap_total_mb)
SWAP_FREE_MB=$(metric_swap_free_mb)
ROOT_USED_PCT=$(metric_root_used_pct)

# Memory-only critical gate (2026-10-18): the old check ANDed a swap
# condition, so the RAM-only collapse (6% mem / 53% swap free) never
# flagged degraded and earlyoom's own old rule never fired either. Fold
# swap in only where it is genuinely exhausted.
if [ "${MEM_AVAIL_MB}" -lt 120 ] || { [ "${SWAP_TOTAL_MB}" -gt 0 ] && [ "${SWAP_FREE_MB}" -lt 96 ]; }; then
  MEM_CRITICAL=1
fi

if [ "${ROOT_USED_PCT}" -ge 95 ]; then
  DISK_CRITICAL=1
fi

if [ "${CERT_CRITICAL}" -eq 1 ]; then
  tg_alert "cert_critical" "🔴 tg-stremio watchdog: TLS cert expires in ${CERT_DAYS_LEFT}d (${STAMP}) — run certbot renew"
elif [ "${CERT_WARN}" -eq 1 ]; then
  tg_alert "cert_warn" "⚠️ tg-stremio watchdog: TLS cert expires in ${CERT_DAYS_LEFT}d (${STAMP}) — check certbot renewal"
fi

RELAY_SOCKS_PROXY="${RELAY_SOCKS_PROXY:-172.18.0.1:1080}"
if command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet filelink-relay.service 2>/dev/null; then
  if ! curl --socks5-hostname "${RELAY_SOCKS_PROXY}" --max-time 8 -fsS -o /dev/null https://api.telegram.org 2>/dev/null; then
    tg_alert "relay_down" "⚠️ tg-stremio watchdog: filelink-relay SOCKS5 probe (${RELAY_SOCKS_PROXY} -> api.telegram.org) FAILED at ${STAMP}"
  fi
fi

FAIL_COUNT_FILE="${ALERT_STATE_DIR}/fail_count"

if [ "${DNS_OK}" -eq 1 ] && [ "${PUBLIC_OK}" -eq 1 ] && [ "${LOCAL_OK}" -eq 1 ] && [ "${CONTAINER_OK}" -eq 1 ] && [ "${MEM_CRITICAL}" -eq 0 ] && [ "${DISK_CRITICAL}" -eq 0 ]; then
  mkdir -p "${ALERT_STATE_DIR}" 2>/dev/null || true
  echo "0" > "${FAIL_COUNT_FILE}" 2>/dev/null || true
  log_line "ok"
  exit 0
fi

log_line "degraded" "dns_ok=${DNS_OK} public_ok=${PUBLIC_OK} local_ok=${LOCAL_OK} container_ok=${CONTAINER_OK} mem_critical=${MEM_CRITICAL} disk_critical=${DISK_CRITICAL}"
tg_alert "degraded" "🔴 tg-stremio watchdog: DEGRADED at ${STAMP} dns=${DNS_OK} public=${PUBLIC_OK} local=${LOCAL_OK} container=${CONTAINER_OK} mem_crit=${MEM_CRITICAL} disk_crit=${DISK_CRITICAL} streams=${ACTIVE_STREAMS}"

if [ -x "${DUCKDNS_UPDATE}" ]; then
  "${DUCKDNS_UPDATE}" || true
fi

NGINX_OK=1
if command -v systemctl >/dev/null 2>&1 && systemctl list-unit-files nginx.service >/dev/null 2>&1; then
  systemctl is-active --quiet nginx 2>/dev/null || NGINX_OK=0
fi
if [ "${NGINX_OK}" -eq 0 ] || { [ "${PUBLIC_OK}" -eq 0 ] && [ "${LOCAL_OK}" -eq 1 ]; }; then
  sudo nginx -t && sudo systemctl reload nginx || true
fi

RESTART_REASON=""
if [ "${LOCAL_OK}" -eq 0 ]; then
  RESTART_REASON="local_unhealthy"
elif [ "${CONTAINER_OK}" -eq 0 ]; then
  RESTART_REASON="container_unhealthy"
elif [ "${MEM_CRITICAL}" -eq 1 ]; then
  RESTART_REASON="memory_critical"
fi

if [ -n "${RESTART_REASON}" ]; then
  mkdir -p "${ALERT_STATE_DIR}" 2>/dev/null || true
  FAIL_COUNT=0
  if [ -f "${FAIL_COUNT_FILE}" ]; then
    FAIL_COUNT=$(cat "${FAIL_COUNT_FILE}" 2>/dev/null || echo 0)
  fi
  FAIL_COUNT=$((FAIL_COUNT + 1))
  echo "${FAIL_COUNT}" > "${FAIL_COUNT_FILE}" 2>/dev/null || true

  if [ "${ACTIVE_STREAMS}" -gt 0 ] 2>/dev/null && [ "${LOCAL_OK}" -eq 1 ]; then
    log_line "restart_skipped" "reason=${RESTART_REASON} active_streams=${ACTIVE_STREAMS}"
    tg_alert "restart_skipped" "⏳ tg-stremio watchdog: restart SKIPPED (${RESTART_REASON}) — ${ACTIVE_STREAMS} active stream(s) at ${STAMP}"
  elif [ "${RESTART_REASON}" != "memory_critical" ] && [ "${CONTAINER_UPTIME_SEC}" -ge 0 ] 2>/dev/null && [ "${CONTAINER_UPTIME_SEC}" -lt "${STARTUP_GRACE_SECONDS}" ] 2>/dev/null; then
    log_line "restart_skipped" "reason=${RESTART_REASON} startup_grace=true uptime_sec=${CONTAINER_UPTIME_SEC} grace_sec=${STARTUP_GRACE_SECONDS}"
  elif [ "${FAIL_COUNT}" -lt 2 ]; then
    log_line "restart_skipped" "reason=${RESTART_REASON} debounce=${FAIL_COUNT}/2 active_streams=${ACTIVE_STREAMS}"
  elif docker inspect "${CONTAINER}" >/dev/null 2>&1; then
    log_line "restarting" "reason=${RESTART_REASON} fail_count=${FAIL_COUNT}"
    tg_alert "restarting" "🔁 tg-stremio watchdog: restarting ${CONTAINER} (${RESTART_REASON}, cycle ${FAIL_COUNT}) at ${STAMP}"
    docker restart "${CONTAINER}" >/dev/null || true
    echo "0" > "${FAIL_COUNT_FILE}" 2>/dev/null || true
  else
    if COMPOSE_CMD=$(compose_cmd); then
      log_line "recreating" "reason=${RESTART_REASON} compose=${COMPOSE_CMD// /_}"
      tg_alert "restarting" "🔁 tg-stremio watchdog: recreating ${CONTAINER} (${RESTART_REASON}) at ${STAMP}"
      # Golden Rule #3: use the wgkernel override pair whenever wgcf_kernel is
      # running (and USE_COMPOSE_OVERRIDE != false), and ONLY recreate the
      # telegram-stremio service.
      COMPOSE_FILES=(-f docker-compose.yaml)
      if [ "${USE_COMPOSE_OVERRIDE:-auto}" != "false" ] && [ -f "${APP_DIR}/docker-compose.wgkernel.yml" ]; then
        if [ "${USE_COMPOSE_OVERRIDE:-auto}" = "true" ] || [ "$(docker inspect -f '{{.State.Running}}' wgcf_kernel 2>/dev/null || echo false)" = "true" ]; then
          COMPOSE_FILES+=(-f docker-compose.wgkernel.yml)
        fi
      fi
      (cd "${APP_DIR}" && ${COMPOSE_CMD} "${COMPOSE_FILES[@]}" up -d --no-deps --no-build telegram-stremio) || true
      echo "0" > "${FAIL_COUNT_FILE}" 2>/dev/null || true
    else
      log_line "recreate_failed" "reason=${RESTART_REASON} docker_compose_v2=missing"
      tg_alert "recreate_failed" "🔴 tg-stremio watchdog: RECREATE FAILED (${RESTART_REASON}, docker compose v2 missing) at ${STAMP} — manual intervention needed"
    fi
  fi
fi

wait_for_local_ready "${STARTUP_GRACE_SECONDS}" || true

if curl -fsS --max-time 15 -o /dev/null "${MANIFEST_URL}" && check_local_ready; then
  echo "0" > "${FAIL_COUNT_FILE}" 2>/dev/null || true
  log_line "recovered"
  tg_alert "recovered" "✅ tg-stremio watchdog: RECOVERED at ${STAMP}"
  exit 0
fi

log_line "still_degraded"
tg_alert "still_degraded" "🔴 tg-stremio watchdog: STILL DEGRADED at ${STAMP} after recovery attempt (mem=${MEM_AVAIL_MB}MB root_used=${ROOT_USED_PCT}%)"
exit 1
