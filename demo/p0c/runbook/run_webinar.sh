#!/usr/bin/env bash
set -euo pipefail

RUNBOOK_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
exec python3 "$RUNBOOK_DIR/run_webinar.py" "$@"
