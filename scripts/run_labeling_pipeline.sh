#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

STEP="init"
on_error() {
  local exit_code=$?
  local line_no=$1
  echo "[pipeline] ERROR(step=${STEP}, line=${line_no}, exit=${exit_code}): ${BASH_COMMAND}" >&2
  exit "${exit_code}"
}
trap 'on_error ${LINENO}' ERR

run_json_step() {
  local step_label="$1"
  local output_path="$2"
  shift 2
  STEP="${step_label}"
  echo "[pipeline] ${STEP}"
  "$@" > "${output_path}"
}

mkdir -p data

run_json_step "labeling trade outcomes" "data/labeling_latest.json" python3 scripts/label_trade_outcomes.py

run_json_step "generating weekly scorecard" "data/scorecard_weekly.json" python3 scripts/scorecard_weekly.py

run_json_step "generating walk-forward backtest" "data/walkforward_latest.json" python3 scripts/signal_walkforward_backtest.py

STEP="complete"
echo "[pipeline] complete"
