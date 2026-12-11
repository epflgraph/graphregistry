#!/usr/bin/env bash
# Retry only failed ScoresMatrix pairs using the bounded SQLite execution backend.
# Failed entries are read from the main batch log; successful pairs are not retried.
set -Eeuo pipefail

REPO_ROOT="$(realpath "$(dirname "${BASH_SOURCE[0]}")/..")"
CONFIG_FILE="${CONFIG_FILE:-${REPO_ROOT}/config/application/config_scores.json}"
CLI="${GRAPHREGISTRY_CLI:-${REPO_ROOT}/.venv.registry/bin/graphregistry}"
PYTHON="${PYTHON:-${REPO_ROOT}/.venv.registry/bin/python}"
BATCH_LOG="${BATCH_LOG:-${REPO_ROOT}/logs/rust_score_matrices/20261209T223746Z.log}"
LOG_DIR="${LOG_DIR:-${REPO_ROOT}/logs/failed_scores_disk}"
LOCK_FILE="${LOCK_FILE:-/tmp/graphregistry-rust-score-matrices.lock}"
RAYON_NUM_THREADS="${RAYON_NUM_THREADS:-2}"
TOP_N="${TOP_N:-128}"
SOURCE_BATCH_SIZE="${SOURCE_BATCH_SIZE:-128}"
PROGRESS_MODE="${PROGRESS_MODE:-lines}"
ACTIONS="${ACTIONS:-commit}"
RESUME_FROM="${RESUME_FROM:-0}"
USE_LATEST=0
DRY_RUN=0

usage() {
    cat <<'USAGE'
Usage: scripts/run_failed_scores_disk.sh [options]

Retries only pairs that actually failed in a prior native matrix batch, always with --execution-backend disk_backed.

Options:
  --batch-log FILE     Main log from run_rust_score_matrices.sh. Defaults to the previous
                       20261209T223746Z.log that contains the four known failures.
  --from-latest       Discover the most recent log in logs/rust_score_matrices/.
  --dry-run           List failed pairs and exit without connecting to MySQL.
  --resume-from N     Resume at zero-based failed-pair index N (default: 0).
  --top-n N           Neighbours per source (default: 128).
  --source-batch-size N Bounded native source batch size (default: 128).
  -h, --help          Show usage and defaults.

Environment overrides: CLI, PYTHON, CONFIG_FILE, BATCH_LOG, LOG_DIR, LOCK_FILE,
RAYON_NUM_THREADS, TOP_N, SOURCE_BATCH_SIZE, PROGRESS_MODE, ACTIONS, RESUME_FROM.
CLI, LOG_DIR and LOCK_FILE win over their corresponding defaults when supplied.

Example:
  nohup scripts/run_failed_scores_disk.sh \
    > logs/failed_scores_disk.nohup.log 2>&1 &
USAGE
}

die() {
    printf 'ERROR: %s\n' "$*" >&2
    exit 2
}

while (($# > 0)); do
    case "$1" in
        --batch-log)
            (($# >= 2)) || die '--batch-log requires a log path'
            BATCH_LOG=$2
            shift 2
            ;;
        --from-latest)
            USE_LATEST=1
            shift
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --resume-from)
            (($# >= 2)) || die '--resume-from requires a non-negative index'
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
        -h|--help)
            usage
            exit 0
            ;;
        *)
            die "unknown option: $1"
            ;;
    esac
done

[[ "$RAYON_NUM_THREADS" =~ ^[1-9][0-9]*$ ]] || die 'RAYON_NUM_THREADS must be a positive integer'
[[ "$TOP_N" =~ ^[1-9][0-9]*$ ]] || die '--top-n must be a positive integer'
[[ "$SOURCE_BATCH_SIZE" =~ ^[1-9][0-9]*$ ]] || die '--source-batch-size must be a positive integer'
[[ "$RESUME_FROM" =~ ^[0-9]+$ ]] || die '--resume-from must be a non-negative integer'
[[ "$PROGRESS_MODE" == 'bar' || "$PROGRESS_MODE" == 'lines' ]] || die '--progress-mode must be bar or lines'
[[ "$ACTIONS" == 'commit' || "$ACTIONS" == 'eval' ]] || die 'ACTIONS must be commit or eval'
[[ -f "$CONFIG_FILE" ]] || die "score configuration not found: $CONFIG_FILE"
[[ -x "$CLI" ]] || die "GraphRegistry executable not found or not executable: $CLI"
[[ -x "$PYTHON" ]] || die "Python interpreter not found or not executable: $PYTHON"
command -v flock >/dev/null || die 'flock is required to guard concurrent score jobs'

export RAYON_NUM_THREADS
export PYTHONUNBUFFERED=1

if ((USE_LATEST)); then
    BATCH_LOG=$("$PYTHON" - <<'PY'
from pathlib import Path
import sys
folder = Path(sys.argv[1])
candidates = [p for p in folder.glob('*.log') if p.is_file()]
if not candidates:
    raise SystemExit('No prior batch logs exist. Use --batch-log FILE explicitly.')
print(max(candidates, key=lambda path: path.stat().st_mtime))
PY
 "$REPO_ROOT/logs/rust_score_matrices")
fi
[[ -f "$BATCH_LOG" ]] || die "batch log not found: $BATCH_LOG"

# Keep explicit failure evidence and reuse canonical type pairs generated from the
# same JSON configuration that drives runtime matrix-domain selection.
mapfile -t ROWS < <("$PYTHON" - "$CONFIG_FILE" "$BATCH_LOG" <<'PY'
import json
import re
from pathlib import Path
import sys

config = json.loads(Path(sys.argv[1]).read_text())
configured = {
    tuple(sorted(pair))
    for configured_pairs in config['scored-edge-tuples'].values()
    for pair in configured_pairs
}
matched = re.compile(r'^\[[^]]+\]\s+FAILED\s+(\S+)_to_(\S+)\s+after')
seen = set()
for line_number, line in enumerate(Path(sys.argv[2]).read_text().splitlines(), start=1):
    match = matched.search(line)
    if not match:
        continue
    from_type, to_type = sorted(match.groups())
    key = (from_type, to_type)
    if key not in configured:
        raise SystemExit(f'Failed pair from log not in scored-edge-tuples: {from_type} -> {to_type}')
    if key not in seen:
        seen.add(key)
        print(f'{from_type}\t{to_type}')
PY
)
PAIR_COUNT=${#ROWS[@]}
((PAIR_COUNT > 0)) || die "no failed and configured pairs were found in $BATCH_LOG"

if ((DRY_RUN)); then
    printf 'Would retry %s failed pairs from %s using disk_backed\n' "$PAIR_COUNT" "$BATCH_LOG"
    printf 'options: RAYON_NUM_THREADS=%s, top_n=%s, source_batch_size=%s, progress_mode=%s, resume_from=%s\n' \
        "$RAYON_NUM_THREADS" "$TOP_N" "$SOURCE_BATCH_SIZE" "$PROGRESS_MODE" "$RESUME_FROM"
    for pair_index in "${!ROWS[@]}"; do
        IFS=$'\t' read -r from_type to_type <<<"${ROWS[pair_index]}"
        if ((pair_index < RESUME_FROM)); then
            printf '%02d SKIP %s -> %s\n' "$pair_index" "$from_type" "$to_type"
        else
            printf '%02d %s -> %s\n' "$pair_index" "$from_type" "$to_type"
        fi
    done
    exit 0
fi

mkdir -p "$LOG_DIR"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"
MAIN_LOG="${LOG_DIR}/${RUN_ID}.log"
SUCCESS_COUNT=0
FAILURE_COUNT=0
declare -a FAILED_PAIRS=()

log() {
    printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" | tee -a "$MAIN_LOG" >&2
}

elapsed_text() {
    local duration=$1
    printf '%dh%02dm%02ds' "$((duration / 3600))" "$(((duration % 3600) / 60))" "$((duration % 60))"
}

# Use the same guard as the normal whole-corpus batch to avoid a retry running
# alongside a mount-pressure-heavy matrix write on this shared memory-limited host.
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
    die "another matrix batch holds $LOCK_FILE; wait for it or stop it before retrying"
fi
trap 'log "Interrupted retry: success=${SUCCESS_COUNT}, failed=${FAILURE_COUNT}; see ${MAIN_LOG}"; exit 130' INT TERM

START_SECONDS=$SECONDS
log "Starting ${PAIR_COUNT} failed pairs with disk_backed; top_n=${TOP_N}, batch=${SOURCE_BATCH_SIZE}"
log "Source failure evidence: ${BATCH_LOG}"
log "No other pair will be selected; no expire flags or rollover will be changed"

for pair_index in "${!ROWS[@]}"; do
    if ((pair_index < RESUME_FROM)); then
        continue
    fi
    IFS=$'\t' read -r from_type to_type <<<"${ROWS[pair_index]}"
    pair_log="${LOG_DIR}/${RUN_ID}_${pair_index}_${from_type}_to_${to_type}.log"
    pair_started=$SECONDS
    log "Retrying [${pair_index}/$((PAIR_COUNT - 1))] ${from_type} -> ${to_type} with disk_backed"
    if "$CLI" devtools cache-scores-matrix-rust \
        --execution-backend disk_backed \
        --from-object-type "$from_type" \
        --to-object-type "$to_type" \
        --source-batch-size "$SOURCE_BATCH_SIZE" \
        --progress-mode "$PROGRESS_MODE" \
        --top-n "$TOP_N" \
        --actions "$ACTIONS" 2>&1 | tee -a "$pair_log"; then
        SUCCESS_COUNT=$((SUCCESS_COUNT + 1))
        log "Completed ${from_type}_to_${to_type} in $(elapsed_text $((SECONDS - pair_started))); log: ${pair_log}"
    else
        rc=$?
        FAILURE_COUNT=$((FAILURE_COUNT + 1))
        FAILED_PAIRS+=("${pair_index} ${from_type}_to_${to_type}, rc=${rc}")
        log "FAILED ${from_type}_to_${to_type} after $(elapsed_text $((SECONDS - pair_started))); exit=${rc}; log: ${pair_log}"
    fi
done

TOTAL_SECONDS=$((SECONDS - START_SECONDS))
log "Retry complete: succeeded=${SUCCESS_COUNT}, failed=${FAILURE_COUNT}, elapsed=$(elapsed_text "$TOTAL_SECONDS")"
if ((FAILURE_COUNT > 0)); then
    log 'Failed pairs:'
    for failed_pair in "${FAILED_PAIRS[@]}"; do
        log "$failed_pair"
    done
    exit 1
fi
log "All selected failed pairs completed successfully"
