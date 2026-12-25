#!/usr/bin/env bash
set -euo pipefail

# IMAGE_REF (optional): pull a CI-built image from GHCR instead of building
# on this box, e.g. IMAGE_REF="ghcr.io/rohan-js/telegram-stremio:sha-<full-sha>"
# ./deploy/safe_deploy.sh
# Falls back to the normal local build if the pull fails. The repo is public,
# so the image pulls anonymously (no docker login required).

APP_DIR="${APP_DIR:-/home/ubuntu/telegram-stremio}"
SERVICE="${SERVICE:-telegram-stremio}"
CONTAINER="${CONTAINER:-tg_stremio}"
IMAGE="${IMAGE:-telegram-stremio:local}"
PREV_IMAGE="${PREV_IMAGE:-telegram-stremio:prev}"
IMAGE_REF="${IMAGE_REF:-}"
STREAM_STATS_URL="${STREAM_STATS_URL:-http://127.0.0.1:8000/stream/stats}"
DATAPLANE_SOCK="${DATAPLANE_SOCK:-/run/tg-stremio/dataplane.sock}"
DATAPLANE_STATS_URL="${DATAPLANE_STATS_URL:-http://localhost/internal/stats}"
STREAM_GATE_DELAY_SECONDS="${STREAM_GATE_DELAY_SECONDS:-2}"
LOGIN_URL="${LOGIN_URL:-http://127.0.0.1:8000/login}"
MANIFEST_URL="${MANIFEST_URL:-}"
STARTUP_TIMEOUT_SECONDS="${STARTUP_TIMEOUT_SECONDS:-180}"
COMPOSE_FILE_PRIMARY="${COMPOSE_FILE_PRIMARY:-docker-compose.yaml}"
COMPOSE_OVERRIDE="${COMPOSE_OVERRIDE:-docker-compose.wgkernel.yml}"
USE_COMPOSE_OVERRIDE="${USE_COMPOSE_OVERRIDE:-auto}"

cd "${APP_DIR}"

if ! docker compose version >/dev/null 2>&1; then
  echo "Docker Compose v2 is required; legacy docker-compose is not supported." >&2
  exit 1
fi

compose_args=(-f "${COMPOSE_FILE_PRIMARY}")
case "${USE_COMPOSE_OVERRIDE}" in
  false)
    ;;
  true)
    if [ -f "${COMPOSE_OVERRIDE}" ]; then
      compose_args+=(-f "${COMPOSE_OVERRIDE}")
    else
      echo "Deployment refused: override file '${COMPOSE_OVERRIDE}' not found in ${APP_DIR}." >&2
      exit 3
    fi
    ;;
  auto|*)
    if docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx 'wgcf_kernel'; then
      if [ -f "${COMPOSE_OVERRIDE}" ]; then
        compose_args+=(-f "${COMPOSE_OVERRIDE}")
      else
        # Silently skipping the override while wgcf_kernel exists recreates
        # tg_stremio with its own :8000 mapping and tears the WARP tunnel down.
        echo "Deployment refused: wgcf_kernel exists but override file '${COMPOSE_OVERRIDE}' not found in ${APP_DIR}." >&2
        exit 3
      fi
    fi
    ;;
esac

compose() {
  docker compose "${compose_args[@]}" "$@"
}

check_active_streams() {
  local count dp_count
  count="$(
    curl -fsS --max-time 10 "${STREAM_STATS_URL}" \
      | python3 -c 'import json,sys; print(len(json.load(sys.stdin).get("active_streams", [])))'
  )"
  if [ "${count}" -ne 0 ]; then
    echo "Deployment refused: ${count} active stream(s) on control plane (${STREAM_STATS_URL})." >&2
    exit 2
  fi

  if [ -S "${DATAPLANE_SOCK}" ]; then
    dp_count="$(
      curl --unix-socket "${DATAPLANE_SOCK}" -fsS --max-time 5 "${DATAPLANE_STATS_URL}" \
        | python3 -c 'import json,sys; v=json.load(sys.stdin).get("active_streams", 0); print(len(v) if isinstance(v, list) else (int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else 1))'
    )"
    if [ "${dp_count}" -ne 0 ]; then
      echo "Deployment refused: ${dp_count} active stream(s) on dataplane (${DATAPLANE_SOCK})." >&2
      exit 2
    fi
  fi
}

check_active_streams_twice() {
  # Check both planes twice separated by 2s to reduce TOCTOU races.
  check_active_streams
  sleep "${STREAM_GATE_DELAY_SECONDS}"
  check_active_streams
}

check_active_streams_twice

expected_version="$(
  python3 - <<'PY'
import pathlib
import re

text = pathlib.Path("Backend/__init__.py").read_text(encoding="utf-8")
match = re.search(r'__version__\s*=\s*"([^"]+)"', text)
if not match:
    raise SystemExit("Could not read project version")
print(match.group(1))
PY
)"

had_prev=0
if docker image inspect "${IMAGE}" >/dev/null 2>&1; then
  docker tag "${IMAGE}" "${PREV_IMAGE}"
  had_prev=1
  echo "Tagged previous ${IMAGE} as ${PREV_IMAGE}"
fi

if [ -n "${IMAGE_REF}" ]; then
  if ! docker pull "${IMAGE_REF}"; then
    echo "Deployment refused: pull of ${IMAGE_REF} failed (refusing local build on micro VPS)." >&2
    exit 7
  fi
  docker tag "${IMAGE_REF}" "${IMAGE}"
  echo "Pulled ${IMAGE_REF} and tagged as ${IMAGE}"
else
  compose build "${SERVICE}"
fi

built_image_id="$(docker image inspect "${IMAGE}" --format '{{.Id}}')"

# config.env is dotenv-quoted (KEY="value"); docker --env-file keeps quotes
# literally, so emit a cleaned copy for the verification run only.
verify_env="$(mktemp)"
python3 - "${APP_DIR}/config.env" "${verify_env}" <<'PY'
import sys

src, dst = sys.argv[1], sys.argv[2]
with open(src, encoding="utf-8") as fh, open(dst, "w", encoding="utf-8") as out:
    for line in fh:
        line = line.rstrip("\r\n")
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        out.write(f"{key}={value}\n")
PY
trap 'rm -f "${verify_env}"' EXIT

built_version="$(
  docker run --rm --memory=256m --env-file "${verify_env}" --entrypoint python "${IMAGE}" -c \
    'import Backend; from Backend.helper.metadata_matcher import build_title_variants; assert build_title_variants("Patriot.2026", "Patriot", 2026); print(Backend.__version__)'
)"
if [ "${built_version}" != "${expected_version}" ]; then
  echo "Built image version mismatch: expected ${expected_version}, got ${built_version}." >&2
  exit 3
fi

# Re-check active streams twice immediately before recreating to avoid TOCTOU.
check_active_streams_twice

compose up -d --no-deps --force-recreate "${SERVICE}"

deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS))
until curl -fsS --max-time 10 -o /dev/null "${LOGIN_URL}"; do
  if [ "${SECONDS}" -ge "${deadline}" ]; then
    echo "Application did not become healthy within ${STARTUP_TIMEOUT_SECONDS}s." >&2
    docker logs --tail 100 "${CONTAINER}" >&2 || true
    if [ "${had_prev}" -eq 1 ]; then
      echo "Rolling back ${IMAGE} to ${PREV_IMAGE}..." >&2
      docker tag "${PREV_IMAGE}" "${IMAGE}"
      compose up -d --no-deps --force-recreate "${SERVICE}" || true
    fi
    exit 4
  fi
  sleep 5
done

running_image_id="$(docker inspect "${CONTAINER}" --format '{{.Image}}')"
if [ "${running_image_id}" != "${built_image_id}" ]; then
  echo "Running image mismatch: built ${built_image_id}, running ${running_image_id}." >&2
  exit 5
fi

running_version="$(
  docker exec "${CONTAINER}" python -c 'import Backend; print(Backend.__version__)'
)"
if [ "${running_version}" != "${expected_version}" ]; then
  echo "Running version mismatch: expected ${expected_version}, got ${running_version}." >&2
  exit 6
fi

curl -fsS --max-time 10 -o /dev/null "${STREAM_STATS_URL}"
if [ -n "${MANIFEST_URL}" ]; then
  curl -fsS --max-time 15 -o /dev/null "${MANIFEST_URL}"
fi

echo "Deployment verified: version=${running_version} image=${running_image_id}"
if [ "${had_prev}" -eq 1 ]; then
  echo "Rollback command (only when active_streams == 0):"
  echo "  docker tag ${PREV_IMAGE} ${IMAGE} && docker compose ${compose_args[*]} up -d --no-deps --force-recreate ${SERVICE}"
fi
