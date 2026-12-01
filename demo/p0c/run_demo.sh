#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CORALIVE="$ROOT/demo/live/cora-live"
MODE="replay"
DRY_RUN=0
RESUME=0
RUN_ID=""

usage() {
  cat <<'EOF'
Usage: demo/p0c/run_demo.sh [--mode replay|live] [--run-id ID] [--dry-run] [--resume] [--help]

replay: run the deterministic local-only operator rehearsal.
live: print or execute only the safe observation/planning prefix; human gates
      remain explicit and no approval or submission is automated.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="${2:?--mode requires replay or live}"; shift 2 ;;
    --run-id) RUN_ID="${2:?--run-id requires an ID}"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    --resume) RESUME=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ "$MODE" != "replay" && "$MODE" != "live" ]]; then
  echo "MODE_MUST_BE_REPLAY_OR_LIVE" >&2
  exit 2
fi

run_or_print() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '+ '
    printf '%q ' "$@"
    printf '\n'
  else
    "$@"
  fi
}

if [[ "$MODE" == "replay" ]]; then
  if [[ -n "$RUN_ID" ]]; then
    if [[ "$RESUME" -eq 1 ]]; then
      run_or_print "$CORALIVE" report-inspect --run "$RUN_ID"
    else
      run_or_print "$CORALIVE" certify-run --run "$RUN_ID" --visibility PUBLIC_REDACTED
      run_or_print "$CORALIVE" report-inspect --run "$RUN_ID"
    fi
  else
    run_or_print "$CORALIVE" guide --demo --family P0-C --offline-fresh --plain
  fi
  exit 0
fi

if [[ "$RESUME" -eq 1 ]]; then
  echo "LIVE_RESUME=GUIDED_ONLY"
fi
echo "CORA P0-C LIVE DEMO: human authorization boundaries remain active"
echo "A fresh run must be created explicitly before observation:"
echo "  $CORALIVE start --run-id <new-run-id> --workload P0-C"
echo "The runner will not start Kubernetes, approve artifacts, authorize execution, or submit Slurm automatically."
if [[ -n "$RUN_ID" ]]; then
  run_or_print "$CORALIVE" preflight
  run_or_print "$CORALIVE" observe --run "$RUN_ID"
  run_or_print "$CORALIVE" analyze --run "$RUN_ID"
  run_or_print "$CORALIVE" plan --run "$RUN_ID"
else
  run_or_print "$CORALIVE" preflight
fi
echo "Next operator-controlled stages: observe, analyze, plan, select, blueprint, artifact preparation, staging, final plan, approval, submission, monitoring, certification, report."
echo "Fresh demonstration policy: final-execution-plan must use --hold-policy DEMO_NO_HOLD with explicit hold approval and a new revision/specification."
echo "LIVE_NEXT_STEP=HUMAN_REVIEW_REQUIRED"
