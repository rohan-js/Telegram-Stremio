#!/usr/bin/env bash
# Reproducible 2-stage instrumentation PGO + no-LBR LLVM BOLT build for Zen 1 (znver1).
#
# Target hardware: Oracle E2.1.Micro (AMD EPYC 7551 / 7J13 Zen-class virtualized CPU).
# Uses `-Ctarget-cpu=znver1` and disables LBR-dependent BOLT flags because LBR is
# unavailable/unreliable inside virtualized E2.1.Micro guests.
#
# Usage:
#   ./deploy/pgo_bolt_rs.sh [--bin tgstream] [--features live-mtproto] [--out-dir dist/rs-zen1] [--workload-cmd "..."]
#
# Requirements:
#   - cargo, rustc (with LLVM matching llvm-profdata)
#   - llvm-profdata
#   - llvm-bolt (optional; script warns and skips BOLT if not installed)
#   - objdump (for ISA guard verification)

set -euo pipefail

BIN_NAME="tgstream"
FEATURES=""
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORKSPACE_DIR="${REPO_ROOT}/tgstream"
OUT_DIR="${REPO_ROOT}/dist/rs-zen1"
PGO_DIR="${OUT_DIR}/pgo-data"
TARGET_TRIPLE="${TARGET_TRIPLE:-x86_64-unknown-linux-gnu}"
ZEN1_FLAGS="-Ctarget-cpu=znver1 -Ctarget-feature=-vaes,-vpclmulqdq,-avx512f,-avx512bw,-avx512dq,-avx512vl"
WORKLOAD_CMD=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --bin)
            BIN_NAME="$2"
            shift 2
            ;;
        --features)
            FEATURES="$2"
            shift 2
            ;;
        --out-dir)
            OUT_DIR="$2"
            PGO_DIR="${OUT_DIR}/pgo-data"
            shift 2
            ;;
        --workload-cmd)
            WORKLOAD_CMD="$2"
            shift 2
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

FEATURE_ARGS=()
if [[ -n "${FEATURES}" ]]; then
    FEATURE_ARGS=(--features "${FEATURES}")
fi

for tool in cargo rustc llvm-profdata objdump; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
        echo "ERROR: required tool '${tool}' not found in PATH." >&2
        exit 1
    fi
done

if [[ ! -f "${WORKSPACE_DIR}/Cargo.toml" ]]; then
    echo "ERROR: Rust workspace not found at ${WORKSPACE_DIR}/Cargo.toml" >&2
    exit 1
fi

rm -rf "${PGO_DIR}"
mkdir -p "${PGO_DIR}" "${OUT_DIR}"

echo "==> [Stage 1/4] Instrumented PGO build (znver1) for ${BIN_NAME}${FEATURES:+ [features: ${FEATURES}]}"
RUSTFLAGS="${ZEN1_FLAGS} -Cprofile-generate=${PGO_DIR}" \
    cargo build \
        --manifest-path "${WORKSPACE_DIR}/Cargo.toml" \
        --release \
        --target "${TARGET_TRIPLE}" \
        -p "${BIN_NAME}" \
        --bin "${BIN_NAME}" \
        "${FEATURE_ARGS[@]}"

STAGE1_BIN="${WORKSPACE_DIR}/target/${TARGET_TRIPLE}/release/${BIN_NAME}"

echo "==> [Stage 2/4] Collecting instrumentation profile"
if [[ -n "${WORKLOAD_CMD}" ]]; then
    LLVM_PROFILE_FILE="${PGO_DIR}/%p-%m.profraw" \
        bash -c "${WORKLOAD_CMD}"
else
    LLVM_PROFILE_FILE="${PGO_DIR}/%p-%m.profraw" \
        "${STAGE1_BIN}" probe-info >/dev/null
    LLVM_PROFILE_FILE="${PGO_DIR}/%p-%m.profraw" \
        "${STAGE1_BIN}" --help >/dev/null
fi

PROFDATA_PATH="${PGO_DIR}/merged.profdata"
llvm-profdata merge \
    -o "${PROFDATA_PATH}" \
    "${PGO_DIR}"

echo "==> [Stage 3/4] PGO-optimized build with relocations (znver1, release-bolt profile)"
RUSTFLAGS="${ZEN1_FLAGS} -Cprofile-use=${PROFDATA_PATH} -Clink-arg=-Wl,--emit-relocs" \
    cargo build \
        --manifest-path "${WORKSPACE_DIR}/Cargo.toml" \
        --profile release-bolt \
        --target "${TARGET_TRIPLE}" \
        -p "${BIN_NAME}" \
        --bin "${BIN_NAME}" \
        "${FEATURE_ARGS[@]}"

STAGE2_BIN="${WORKSPACE_DIR}/target/${TARGET_TRIPLE}/release-bolt/${BIN_NAME}"
FINAL_BIN="${OUT_DIR}/${BIN_NAME}"

if command -v llvm-bolt >/dev/null 2>&1; then
    echo "==> [Stage 4/4] No-LBR LLVM BOLT optimization"
    # Intentionally omits LBR flags; safe for Zen 1 virtualized guests.
    llvm-bolt "${STAGE2_BIN}" \
        -o "${FINAL_BIN}" \
        --reorder-blocks=ext-tsp \
        --reorder-functions=hfsort \
        --split-functions=0 \
        --dyno-stats
else
    echo "WARN: llvm-bolt not found; copying PGO binary without BOLT pass." >&2
    cp "${STAGE2_BIN}" "${FINAL_BIN}"
fi

echo "==> ISA guard check (objdump): rejecting AVX-512 / unsupported Zen2+ ops"
# Matches %zmmN accurately (note: '\b' fails before '%' in grep -E) and allows
# CPUID runtime-dispatched blake3_*_avx512 routines when symbols are present.
DISASM_BAD="$(objdump -d "${FINAL_BIN}" | awk '
    /^[0-9a-f]+ <.*>:/ { sym=$0 }
    /(^|[^[:alnum:]_])%zmm[0-9]+|(^|[^[:alnum:]_])(vpdp|vaes|vpclmulqdq|gfni|vpopcnt|rdpid|clwb)/ {
        if (sym ~ /blake3.*avx512/ || sym ~ /_blake3.*avx512/) next
        if (count < 5) {
            print sym ": " $0
            count++
        }
    }
')"
if [[ -n "${DISASM_BAD}" ]]; then
    echo "ERROR: ISA guard failed! Found instructions unsupported on znver1:" >&2
    echo "${DISASM_BAD}" >&2
    exit 1
fi

chmod +x "${FINAL_BIN}"
echo "SUCCESS: Built Zen 1 optimized binary at ${FINAL_BIN}"
