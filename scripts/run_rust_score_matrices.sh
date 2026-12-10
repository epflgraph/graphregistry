#!/usr/bin/env bash
# Run every configured native ScoresMatrix object-type pair as a resumable batch.
# The loop is sequential by design: outer jobs never share a prepared corpus or
# multiply the prepared-index memory footprint of the native scorer's Rayon pool.
set -Eeuo pipefail

REPO_ROOT="$(realpath "$(dirname "${BASH_SOURCE[0]}")/..")"
CONFIG_FILE="${CONFIG_FILE:-${REPO_ROOT}/config/application/config_scores.json}"
CLI="${GRAPHREGISTRY_CLI:-${REPO_ROOT}/.venv.registry/bin/graphregistry}"
PYTHON="${PYTHON:-${REPO_ROOT}/.venv.registry/bin/python}"
LOG_DIR="${LOG_DIR:-${REPO_ROOT}/logs/rust_score_matrices}"
LOCK_FILE="${LOCK_FILE:-/tmp/graphregistry-rust-score-matrices.lock}"
TOP_N="${TOP_N:-128}"
SOURCE_BATCH_SIZE="${SOURCE_BATCH_SIZE:-128}"
PROGRESS_MODE="${PROGRESS_MODE:-lines}"
RAYON_NUM_THREADS="${RAYON_NUM_THREADS:-2}"
ACTIONS="${ACTIONS:-commit}"
RESUME_FROM="${RESUME_FROM:-0}"
STOP_ON_ERROR="${STOP_ON_ERROR:-0}"
DRY_RUN=0

# Print usage without constructing the database client or reading other runtime state.
usage() {
    cat <<'USAGE'
Usage: scripts/run_rust_score_matrices.sh [options]

Runs all Education and Research scored-edge-tuples from config/application/config_scores.json.

Options:
  --dry-run             Print pairs without connecting to MySQL or scoring them.
  --resume-from N       Start at zero-based pair index N (default: 0, the first pair).
  --top-n N             Neighbours per source (default: 128; must be positive).
  --source-batch-size N Sources scored/published per batch (default: 128).
  --progress-mode MODE Native progress: bar or lines (default: lines for nohup logs).
  -h, --help            Show this help.

Environment overrides:
  GRAPHREGISTRY_CLI   GraphRegistry executable (default: .venv.registry/bin/graphregistry).
  PYTHON             Repository Python interpreter (default: .venv.registry/bin/python).
  CONFIG_FILE        Alternative score configuration JSON.
  LOG_DIR            Log directory (default: logs/rust_score_matrices).
  LOCK_FILE          Concurrent-writer guard (default: /tmp/graphregistry-rust-score-matrices.lock).
  TOP_N              Same as --top-n.
  SOURCE_BATCH_SIZE  Same as --source-batch-size.
  PROGRESS_MODE      Same as --progress-mode (default: lines).
  RAYON_NUM_THREADS  Native worker count (default: 2).
  ACTIONS            GraphRegistry actions (default: commit; use eval for a no-write run).
  RESUME_FROM        Same as --resume-from.
  STOP_ON_ERROR      1 aborts after first failed pair; 0 keeps processing (default).

Example:
  nohup scripts/run_rust_score_matrices.sh >hup_rust_score_matrices.log 2>&1 &
USAGE
}

die() {
    printf 'ERROR: %s\n' "$*" >&2
    exit 2
}

# Parse only the small user-facing configuration first; every subsequent pair is a
# typed --from-object-type/--to-object-type run using the shared native defaults.
while (($# > 0)); do
    case "$1" in
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --resume-from)
            (($# >= 2)) || die '--resume-from requires a pair index'
            RESUME_FROM=$2
            shift 2
            ;;
        --top-n)
            (($# >= 2)) || die '--top-n requires a positive integer'
            TOP_N=$2
            shift 2
            ;;
        --source-batch-size)
            (($# >= 2)) || die '--source-batch-size requires a positive integer'
            SOURCE_BATCH_SIZE=$2
            shift 2
            ;;
        --progress-mode)
            (($# >= 2)) || die '--progress-mode requires bar or lines'
            PROGRESS_MODE=$2
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            die "unknown option: $1"
            ;;
    esac
done

[[ "$TOP_N" =~ ^[1-9][0-9]*$ ]] || die '--top-n must be a positive integer'
[[ "$SOURCE_BATCH_SIZE" =~ ^[1-9][0-9]*$ ]] || die '--source-batch-size must be a positive integer'
[[ "$PROGRESS_MODE" == 'bar' || "$PROGRESS_MODE" == 'lines' ]] || die '--progress-mode must be bar or lines'
[[ "$RESUME_FROM" =~ ^[0-9]+$ ]] || die '--resume-from must be a non-negative integer'
[[ "$RAYON_NUM_THREADS" =~ ^[1-9][0-9]*$ ]] || die 'RAYON_NUM_THREADS must be a positive integer'
[[ "$STOP_ON_ERROR" == 0 || "$STOP_ON_ERROR" == 1 ]] || die 'STOP_ON_ERROR must be 0 or 1'
[[ "$ACTIONS" == 'commit' || "$ACTIONS" == 'eval' ]] || die 'ACTIONS must be commit or eval'
[[ -f "$CONFIG_FILE" ]] || die "score configuration not found: $CONFIG_FILE"
[[ -x "$CLI" ]] || die "GraphRegistry executable not found or not executable: $CLI"
[[ -x "$PYTHON" ]] || die "Python interpreter not found or not executable: $PYTHON"
command -v flock >/dev/null || die 'flock is required to prevent concurrent matrix writers'

# Export the runtime resource guard and flush output promptly so nohup logs contain
# current progress/status rather than waiting for a Python buffering flush at exit.
export RAYON_NUM_THREADS
export PYTHONUNBUFFERED=1

# The configuration reader is deterministic: categories are processed in their source
# JSON order, while both endpoints are sorted before selection to match edge canonical order.
mapfile -t ROWS < <(
    "$PYTHON" - "$CONFIG_FILE" <<'PY'
import json
from pathlib import Path
import sys

config = json.loads(Path(sys.argv[1]).read_text())
for domain in ('education', 'research'):
    for object_type_a, object_type_b in config['scored-edge-tuples'][domain]:
        from_type, to_type = sorted((object_type_a, object_type_b))
        print(f'{domain}\t{from_type}\t{to_type}')
PY
)
PAIR_COUNT=${#ROWS[@]}
((PAIR_COUNT > 0)) || die "no pairs were configured in $CONFIG_FILE"

if ((DRY_RUN)); then
    printf 'Would process %s pairs using %s\n' "$PAIR_COUNT" "$CONFIG_FILE"
    printf 'options: RAYON_NUM_THREADS=%s, top_n=%s, source_batch_size=%s, progress_mode=%s, actions=%s, resume_from=%s\n' \
        "$RAYON_NUM_THREADS" "$TOP_N" "$SOURCE_BATCH_SIZE" "$PROGRESS_MODE" "$ACTIONS" "$RESUME_FROM"
    for pair_index in "${!ROWS[@]}"; do
        IFS=$'\t' read -r domain from_type to_type <<<"${ROWS[pair_index]}"
        if ((pair_index < RESUME_FROM)); then
            printf '%02d SKIP %-30s %s -> %s\n' "$pair_index" "$domain" "$from_type" "$to_type"
            continue
        fi
        printf '%02d %-30s %s -> %s\n' "$pair_index" "$domain" "$from_type" "$to_type"
    done
    exit 0
fi

mkdir -p "$LOG_DIR"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"
MAIN_LOG="${LOG_DIR}/${RUN_ID}.log"
SUCCESS_COUNT=0
FAILURE_COUNT=0
SKIPPED_COUNT=0
declare -a FAILED_PAIRS=()

# Always emit milestones on stderr along with the main log file, so both an interactive
# nohup monitor and the typed operation logs retain the exact timestamped current step.
log() {
    local message
    printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" | tee -a "$MAIN_LOG" >&2
}

elapsed_text() {
    local duration=$1
    printf '%dh%02dm%02ds' "$((duration / 3600))" "$(((duration % 3600) / 60))" "$((duration % 60))"
}

# Guard the whole batch rather than each pair: two full global IDF rewrites cannot
# legitimately overlap on this memory-constrained machine, and no kill is issued.
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
    die "another Rust matrix batch already holds $LOCK_FILE"
fi
trap 'log "Interrupted; completed ${SUCCESS_COUNT}, failed ${FAILURE_COUNT}; see ${MAIN_LOG}"; exit 130' INT TERM

START_SECONDS=$SECONDS
log "Starting ${PAIR_COUNT} pairs; RAYON_NUM_THREADS=${RAYON_NUM_THREADS}, top_n=${TOP_N}, batch=${SOURCE_BATCH_SIZE}, progress_mode=${PROGRESS_MODE}"
log "Purpose: native IDF scoring over all configured Education and Research pairs; no rollovers"

# Iterate with canonical source/target labels from the snapshot, but keep the config
# domain only for readable sequencing/logging. Failures are isolated to their pair log.
for pair_index in "${!ROWS[@]}"; do
    if ((pair_index < RESUME_FROM)); then
        SKIPPED_COUNT=$((SKIPPED_COUNT + 1))
        log "Skipping index ${pair_index} before requested resume index ${RESUME_FROM}"
        continue
    fi
    IFS=$'\t' read -r domain from_type to_type <<<"${ROWS[pair_index]}"
    pair_name="${from_type}_to_${to_type}"
    pair_log="${LOG_DIR}/${RUN_ID}_${pair_index}_${from_type}_to_${to_type}.log"
    pair_started=$SECONDS
    log "Starting [${pair_index}/$((PAIR_COUNT - 1))] ${domain}: ${from_type} -> ${to_type}"
    if "$CLI" devtools cache-scores-matrix-rust \
        --from-object-type "$from_type" \
        --to-object-type "$to_type" \
        --source-batch-size "$SOURCE_BATCH_SIZE" \
        --progress-mode "$PROGRESS_MODE" \
        --top-n "$TOP_N" \
        --actions "$ACTIONS" 2>&1 | tee -a "$pair_log"; then
        SUCCESS_COUNT=$((SUCCESS_COUNT + 1))
        log "Completed ${pair_name} in $(elapsed_text $((SECONDS - pair_started))); log: ${pair_log}"
    else
        rc=$?
        FAILURE_COUNT=$((FAILURE_COUNT + 1))
        FAILED_PAIRS+=("${pair_index} ${pair_name}, rc=${rc}")
        log "FAILED ${pair_name} after $(elapsed_text $((SECONDS - pair_started))); exit=${rc}; log: ${pair_log}"
        if ((STOP_ON_ERROR)); then
            break
        fi
    fi
done

TOTAL_SECONDS=$((SECONDS - START_SECONDS))
log "Batch complete: succeeded=${SUCCESS_COUNT}, failed=${FAILURE_COUNT}, skipped=${SKIPPED_COUNT}, elapsed=$(elapsed_text "$TOTAL_SECONDS")"
if ((FAILURE_COUNT > 0)); then
    log 'Failures:'
    for failed_pair in "${FAILED_PAIRS[@]}"; do
        log "$failed_pair"
    done
    exit 1
fi
log "All configured native matrix pairs completed successfully; expiration flags were left untouched"
