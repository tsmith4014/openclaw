#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

STEP="init"
on_error() {
  local exit_code=$?
  local line_no=$1
  echo "[heartbeat] ERROR(step=${STEP}, line=${line_no}, exit=${exit_code}): ${BASH_COMMAND}" >&2
  exit "${exit_code}"
}
trap 'on_error ${LINENO}' ERR

mkdir -p data "${HOME}/.openclaw/logs"
HB_STRICT_DATA_MODE_WAS_PRESET="${HB_STRICT_DATA_MODE+x}"
HB_LOCK_DIR="${HB_HEARTBEAT_LOCK_DIR:-${HOME}/.openclaw/locks/heartbeat.daily.lock}"
HB_LOCK_HELD=0

acquire_heartbeat_lock() {
  mkdir -p "$(dirname "${HB_LOCK_DIR}")"
  if mkdir "${HB_LOCK_DIR}" 2>/dev/null; then
    HB_LOCK_HELD=1
  else
    local existing_pid=""
    if [[ -f "${HB_LOCK_DIR}/pid" ]]; then
      existing_pid="$(cat "${HB_LOCK_DIR}/pid" 2>/dev/null || true)"
    fi
    if [[ -n "${existing_pid}" ]] && kill -0 "${existing_pid}" 2>/dev/null; then
      echo "[heartbeat] another run is already active (pid=${existing_pid}); skipping overlap."
      exit 0
    fi
    rm -rf "${HB_LOCK_DIR}" >/dev/null 2>&1 || true
    if mkdir "${HB_LOCK_DIR}" 2>/dev/null; then
      HB_LOCK_HELD=1
    else
      echo "[heartbeat] failed to acquire lock at ${HB_LOCK_DIR}" >&2
      exit 1
    fi
  fi
  printf '%s\n' "$$" > "${HB_LOCK_DIR}/pid"
  date -u '+%Y-%m-%dT%H:%M:%SZ' > "${HB_LOCK_DIR}/started_at_utc"
}

release_heartbeat_lock() {
  if [[ "${HB_LOCK_HELD}" == "1" ]]; then
    rm -rf "${HB_LOCK_DIR}" >/dev/null 2>&1 || true
    HB_LOCK_HELD=0
  fi
}

acquire_heartbeat_lock
trap release_heartbeat_lock EXIT

# Optional local env bootstrap for channel tokens and gateway settings.
if [[ -f "${HOME}/.openclaw/.env" ]]; then
  STEP="load-env"
  _hb_pre_env_file="$(mktemp)"
  env | grep -E '^(HB_|OPENCLAW_|CLAWDBOT_)' > "${_hb_pre_env_file}" || true
  # shellcheck source=/dev/null
  set -a
  source "${HOME}/.openclaw/.env"
  set +a
  # Keep explicit runtime/launchd overrides authoritative over sourced defaults.
  if [[ -s "${_hb_pre_env_file}" ]]; then
    while IFS='=' read -r _hb_k _hb_v; do
      [[ -n "${_hb_k}" ]] || continue
      export "${_hb_k}=${_hb_v}"
    done < "${_hb_pre_env_file}"
  fi
  rm -f "${_hb_pre_env_file}"
fi

# Keep toolchain precedence deterministic under launchd regardless of sourced env PATH.
PATH_HEAD="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin:${HOME}/Library/pnpm:/Library/Frameworks/Python.framework/Versions/3.10/bin"
export PATH="${PATH_HEAD}:${PATH:-}"

PROFILE="${HB_HEARTBEAT_OPTIONS_PROFILE:-500}"
case "${PROFILE}" in
  "500")
    # Daily default: broad coverage with conservative fallback pressure.
    export HB_OPTIONS_SCAN_MAX_SYMBOLS="${HB_OPTIONS_SCAN_MAX_SYMBOLS:-500}"
    export HB_OPTIONS_SCAN_PER_BUCKET="${HB_OPTIONS_SCAN_PER_BUCKET:-16}"
    export HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT:-220}"
    export HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT:-0}"
    export HB_HTTP_MIN_INTERVAL_SEC="${HB_HTTP_MIN_INTERVAL_SEC:-0.28}"
    export HB_CBOE_MIN_INTERVAL_SEC="${HB_CBOE_MIN_INTERVAL_SEC:-0.75}"
    export HB_HTTP_RETRY_MAX="${HB_HTTP_RETRY_MAX:-3}"
    export HB_YAHOO_MIN_INTERVAL_SEC="${HB_YAHOO_MIN_INTERVAL_SEC:-2.2}"
    export HB_HTTP_429_COOLDOWN_MIN_SEC="${HB_HTTP_429_COOLDOWN_MIN_SEC:-6}"
    export HB_HTTP_429_COOLDOWN_MAX_SEC="${HB_HTTP_429_COOLDOWN_MAX_SEC:-90}"
    export HB_HTTP_429_CONSECUTIVE_SOFT_COOLDOWN="${HB_HTTP_429_CONSECUTIVE_SOFT_COOLDOWN:-3}"
    export HB_HTTP_429_SOFT_COOLDOWN_SEC="${HB_HTTP_429_SOFT_COOLDOWN_SEC:-45}"
    ;;
  "800")
    # Deep sweep mode: wider net with stricter fallback caps to limit rate pressure.
    export HB_OPTIONS_SCAN_MAX_SYMBOLS="${HB_OPTIONS_SCAN_MAX_SYMBOLS:-800}"
    export HB_OPTIONS_SCAN_PER_BUCKET="${HB_OPTIONS_SCAN_PER_BUCKET:-18}"
    export HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT:-260}"
    export HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT:-0}"
    export HB_HTTP_MIN_INTERVAL_SEC="${HB_HTTP_MIN_INTERVAL_SEC:-0.34}"
    export HB_CBOE_MIN_INTERVAL_SEC="${HB_CBOE_MIN_INTERVAL_SEC:-1.00}"
    export HB_HTTP_RETRY_MAX="${HB_HTTP_RETRY_MAX:-2}"
    export HB_YAHOO_MIN_INTERVAL_SEC="${HB_YAHOO_MIN_INTERVAL_SEC:-2.6}"
    export HB_HTTP_429_COOLDOWN_MIN_SEC="${HB_HTTP_429_COOLDOWN_MIN_SEC:-8}"
    export HB_HTTP_429_COOLDOWN_MAX_SEC="${HB_HTTP_429_COOLDOWN_MAX_SEC:-110}"
    export HB_HTTP_429_CONSECUTIVE_SOFT_COOLDOWN="${HB_HTTP_429_CONSECUTIVE_SOFT_COOLDOWN:-3}"
    export HB_HTTP_429_SOFT_COOLDOWN_SEC="${HB_HTTP_429_SOFT_COOLDOWN_SEC:-55}"
    ;;
  "800_reliable")
    # Quality-first mode: widest practical coverage with low request pressure.
    export HB_OPTIONS_SCAN_MAX_SYMBOLS="${HB_OPTIONS_SCAN_MAX_SYMBOLS:-800}"
    export HB_OPTIONS_SCAN_PER_BUCKET="${HB_OPTIONS_SCAN_PER_BUCKET:-20}"
    export HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT:-800}"
    export HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT:-0}"
    export HB_HTTP_MIN_INTERVAL_SEC="${HB_HTTP_MIN_INTERVAL_SEC:-0.65}"
    export HB_CBOE_MIN_INTERVAL_SEC="${HB_CBOE_MIN_INTERVAL_SEC:-1.40}"
    export HB_HTTP_RETRY_MAX="${HB_HTTP_RETRY_MAX:-3}"
    export HB_YAHOO_MIN_INTERVAL_SEC="${HB_YAHOO_MIN_INTERVAL_SEC:-12.0}"
    export HB_HTTP_429_COOLDOWN_MIN_SEC="${HB_HTTP_429_COOLDOWN_MIN_SEC:-20}"
    export HB_HTTP_429_COOLDOWN_MAX_SEC="${HB_HTTP_429_COOLDOWN_MAX_SEC:-300}"
    export HB_HTTP_429_CONSECUTIVE_SOFT_COOLDOWN="${HB_HTTP_429_CONSECUTIVE_SOFT_COOLDOWN:-2}"
    export HB_HTTP_429_SOFT_COOLDOWN_SEC="${HB_HTTP_429_SOFT_COOLDOWN_SEC:-300}"
    export HB_HEARTBEAT_EXPECTED_RUNTIME_SEC="${HB_HEARTBEAT_EXPECTED_RUNTIME_SEC:-5400}"
    export HB_HEARTBEAT_STALL_TIMEOUT_SEC="${HB_HEARTBEAT_STALL_TIMEOUT_SEC:-1800}"
    export HB_HEARTBEAT_PROGRESS_POLL_SEC="${HB_HEARTBEAT_PROGRESS_POLL_SEC:-30}"
    if [[ -z "${HB_STRICT_DATA_MODE_WAS_PRESET}" ]]; then
      export HB_STRICT_DATA_MODE="0"
    fi
    ;;
  *)
    echo "[heartbeat] Unsupported HB_HEARTBEAT_OPTIONS_PROFILE='${PROFILE}' (expected 500, 800, or 800_reliable)." >&2
    exit 64
    ;;
esac

# Default to research/alert mode unless strict is explicitly requested in the shell
# before this script runs (sourced .env should not force strict mode on).
if [[ -z "${HB_STRICT_DATA_MODE_WAS_PRESET}" ]]; then
  export HB_STRICT_DATA_MODE="0"
else
  export HB_STRICT_DATA_MODE="${HB_STRICT_DATA_MODE:-0}"
fi
export HB_STRICT_REQUIRE_OPTIONS_ON_FREE="${HB_STRICT_REQUIRE_OPTIONS_ON_FREE:-1}"
export HB_DISABLE_YAHOO="${HB_DISABLE_YAHOO:-1}"
export HB_OPTIONS_ALLOW_OFFHOURS_PRIOR_SESSION="${HB_OPTIONS_ALLOW_OFFHOURS_PRIOR_SESSION:-1}"
export HB_OPTIONS_OFFHOURS_PRIOR_SESSION_MAX_HOURS="${HB_OPTIONS_OFFHOURS_PRIOR_SESSION_MAX_HOURS:-84}"
export HB_OPTIONS_SOURCE_ROTATION_MODE="${HB_OPTIONS_SOURCE_ROTATION_MODE:-round_robin}"
export HB_OPTIONS_SCAN_SYMBOLS_FILE="${HB_OPTIONS_SCAN_SYMBOLS_FILE:-data/options_scan_symbols.txt}"
export HB_HEARTBEAT_PROGRESS_PATH="${HB_HEARTBEAT_PROGRESS_PATH:-data/heartbeat_progress.json}"

PROGRESS_PATH="${HB_HEARTBEAT_PROGRESS_PATH}"
RUNTIME_STATS_PATH="${HB_HEARTBEAT_RUNTIME_STATS_PATH:-data/heartbeat_runtime_stats.json}"
PROGRESS_POLL_SEC="${HB_HEARTBEAT_PROGRESS_POLL_SEC:-20}"
STALL_TIMEOUT_SEC="${HB_HEARTBEAT_STALL_TIMEOUT_SEC:-420}"
KILL_ON_STALL="${HB_HEARTBEAT_KILL_ON_STALL:-0}"
EXPECTED_RUNTIME_SEC="${HB_HEARTBEAT_EXPECTED_RUNTIME_SEC:-}"

if [[ -z "${EXPECTED_RUNTIME_SEC}" ]]; then
  EXPECTED_RUNTIME_SEC="$(python3 - "${RUNTIME_STATS_PATH}" "${HB_OPTIONS_SCAN_MAX_SYMBOLS}" "${PROFILE}" <<'PY'
import json, statistics, sys
path = sys.argv[1]
sym = int(sys.argv[2])
profile = sys.argv[3]
defaults = {"500": 2400, "800": 4200, "800_reliable": 5400}
expect = int(defaults.get(profile, 2400))
try:
    with open(path, "r", encoding="utf-8") as f:
        blob = json.load(f)
except Exception:
    blob = {}
by_symbols = blob.get("bySymbols") if isinstance(blob, dict) else {}
if not isinstance(by_symbols, dict):
    by_symbols = {}

def median_for(key):
    vals = by_symbols.get(str(key))
    if not isinstance(vals, list):
        return None
    xs = [float(v) for v in vals if isinstance(v, (int, float)) and float(v) > 0]
    if not xs:
        return None
    return float(statistics.median(xs))

cur_med = median_for(sym)
if cur_med is not None:
    expect = max(expect, int(cur_med * 1.6))
base_320 = median_for(320)
if sym >= 500 and base_320 is not None:
    expect = max(expect, int(base_320 * 2.0))
print(max(1200, expect))
PY
)"
fi

STEP="run-heartbeat"
echo "[heartbeat] profile=${PROFILE} symbols=${HB_OPTIONS_SCAN_MAX_SYMBOLS} nasdaqCap=${HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT} yahooCap=${HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT} yahooDisabled=${HB_DISABLE_YAHOO} cboeMinInterval=${HB_CBOE_MIN_INTERVAL_SEC}"
echo "[heartbeat] node=$(command -v node) version=$(node -v 2>/dev/null || echo n/a)"
echo "[heartbeat] expectedRuntimeSec=${EXPECTED_RUNTIME_SEC} stallTimeoutSec=${STALL_TIMEOUT_SEC} pollSec=${PROGRESS_POLL_SEC}"
rm -f data/latest_heartbeat_launchd.json "${PROGRESS_PATH}"
run_start_epoch="$(date +%s)"
python3 scripts/heartbeat_report.py > data/latest_heartbeat_launchd.json &
HB_PID=$!
last_progress_epoch="${run_start_epoch}"
last_progress_stamp=""
last_progress_key=""
stalled_warned=0

while kill -0 "${HB_PID}" 2>/dev/null; do
  sleep "${PROGRESS_POLL_SEC}"
  now_epoch="$(date +%s)"
  elapsed_sec="$((now_epoch - run_start_epoch))"
  if [[ -s "${PROGRESS_PATH}" ]] && command -v jq >/dev/null 2>&1; then
    progress_tsv="$(jq -r '[
      (.tsUtc // ""),
      (.stage // "unknown"),
      ((.scanned // 0) | tostring),
      ((.total // 0) | tostring),
      (.symbol // "-"),
      ((.elapsedSec // 0) | tostring),
      ((.scanStats.cboeHits // 0) | tostring),
      ((.scanStats.nasdaqHits // 0) | tostring),
      ((.scanStats.yahooHits // 0) | tostring),
      ((.scanStats.noData // 0) | tostring),
      ((.stateCounts.ON_FREE // 0) | tostring),
      ((.stateCounts.DEGRADED // 0) | tostring),
      ((.stateCounts.OFF // 0) | tostring)
    ] | @tsv' "${PROGRESS_PATH}" 2>/dev/null || true)"
    if [[ -n "${progress_tsv}" ]]; then
      IFS=$'\t' read -r p_ts p_stage p_scanned p_total p_symbol p_elapsed p_cboe p_nasdaq p_yahoo p_no_data p_on_free p_deg p_off <<<"${progress_tsv}"
      progress_key="${p_stage}|${p_scanned}|${p_symbol}|${p_ts}"
      if [[ "${progress_key}" != "${last_progress_key}" ]]; then
        last_progress_key="${progress_key}"
        last_progress_stamp="${p_ts}"
        last_progress_epoch="${now_epoch}"
        stalled_warned=0
        echo "[heartbeat] working stage=${p_stage} scanned=${p_scanned}/${p_total} symbol=${p_symbol} hits(c/n/y)=${p_cboe}/${p_nasdaq}/${p_yahoo} noData=${p_no_data} state(on/deg/off)=${p_on_free}/${p_deg}/${p_off} elapsed=${elapsed_sec}s"
      elif (( elapsed_sec % 60 < PROGRESS_POLL_SEC )); then
        idle_sec="$((now_epoch - last_progress_epoch))"
        echo "[heartbeat] still-running stage=${p_stage} scanned=${p_scanned}/${p_total} idleSinceProgress=${idle_sec}s elapsed=${elapsed_sec}s"
      fi
    fi
  elif (( elapsed_sec % 60 < PROGRESS_POLL_SEC )); then
    echo "[heartbeat] still-running (no progress file yet) elapsed=${elapsed_sec}s"
  fi

  if (( elapsed_sec > EXPECTED_RUNTIME_SEC )); then
    idle_sec="$((now_epoch - last_progress_epoch))"
    if (( idle_sec > STALL_TIMEOUT_SEC )) && (( stalled_warned == 0 )); then
      echo "[heartbeat] WARN: possible stall (elapsed=${elapsed_sec}s > expected=${EXPECTED_RUNTIME_SEC}s and no progress for ${idle_sec}s)" >&2
      stalled_warned=1
      if [[ "${KILL_ON_STALL}" == "1" ]]; then
        echo "[heartbeat] WARN: killing stalled heartbeat pid=${HB_PID}" >&2
        kill "${HB_PID}" 2>/dev/null || true
      fi
    fi
  fi
done

set +e
wait "${HB_PID}"
heartbeat_rc=$?
set -e
run_end_epoch="$(date +%s)"
run_elapsed_sec="$((run_end_epoch - run_start_epoch))"
echo "[heartbeat] runExit=${heartbeat_rc} elapsed=${run_elapsed_sec}s"

if [[ "${heartbeat_rc}" -ne 0 ]]; then
  exit "${heartbeat_rc}"
fi

python3 - "${RUNTIME_STATS_PATH}" "${HB_OPTIONS_SCAN_MAX_SYMBOLS}" "${run_elapsed_sec}" <<'PY'
import json, os, sys, time
path = sys.argv[1]
symbols = str(int(sys.argv[2]))
elapsed = float(sys.argv[3])
blob = {}
try:
    with open(path, "r", encoding="utf-8") as f:
        maybe = json.load(f)
        if isinstance(maybe, dict):
            blob = maybe
except Exception:
    blob = {}
by_symbols = blob.get("bySymbols")
if not isinstance(by_symbols, dict):
    by_symbols = {}
rows = by_symbols.get(symbols)
if not isinstance(rows, list):
    rows = []
rows.append(round(elapsed, 2))
rows = rows[-20:]
by_symbols[symbols] = rows
blob["bySymbols"] = by_symbols
blob["lastSuccess"] = {"ts": int(time.time()), "symbols": int(symbols), "elapsedSec": round(elapsed, 2)}
os.makedirs(os.path.dirname(path), exist_ok=True)
with open(path, "w", encoding="utf-8") as f:
    json.dump(blob, f)
PY

if command -v jq >/dev/null 2>&1; then
  STEP="write-summary"
  jq '{
    asOf,
    confidence,
    trafficLight,
    shouldAlert,
    focusSymbol,
    optionsState,
    optionsMode,
    triggerCount: (.triggers | length),
    triggers,
    optionsScanMeta: {
      selectedCount: .optionsScanMeta.selectedCount,
      candidateUniverseSize: .optionsScanMeta.candidateUniverseSize,
      maxSymbols: .optionsScanMeta.maxSymbols
    },
    optionsScanStats,
    httpProviderStats,
    optionsSummary: {
      sourceFreshness: .optionsSummary.sourceFreshness,
      sourceAgeMinutes: .optionsSummary.sourceAgeMinutes,
      sourceSessionDate: .optionsSummary.sourceSessionDate
    },
    triggerCandidateCount: ((.optionsTriggerCandidates // []) | length),
    optionsTriggerCandidates: ((.optionsTriggerCandidates // [])[0:5])
  }' data/latest_heartbeat_launchd.json > data/latest_heartbeat_launchd_summary.json
fi

# Optional paper-trading game summary. This stays separate from the heartbeat
# engine so the market-game layer can become its own OpenClaw plugin later.
MARKET_GAME_ENABLE="${MARKET_GAME_ENABLE:-1}"
MARKET_GAME_SUMMARY_PATH="${MARKET_GAME_SUMMARY_PATH:-data/market_game_latest_slack.txt}"
if [[ "${MARKET_GAME_ENABLE}" == "1" && -f "market_game/scripts/market_game_cli.py" ]]; then
  STEP="market-game-daily"
  set +e
  python3 market_game/scripts/market_game_cli.py daily \
    --db "${MARKET_GAME_DB:-data/market_game.sqlite}" \
    > "${MARKET_GAME_SUMMARY_PATH}" \
    2> data/market_game_daily_error.log
  market_game_rc=$?
  set -e
  if [[ "${market_game_rc}" -ne 0 ]]; then
    echo "[heartbeat] WARN: market game daily summary failed; see data/market_game_daily_error.log" >&2
    rm -f "${MARKET_GAME_SUMMARY_PATH}" >/dev/null 2>&1 || true
  fi
fi

# Optional Slack delivery (disabled unless target is configured).
SLACK_TARGET="${HB_HEARTBEAT_SLACK_TARGET:-}"
SLACK_SEND="${HB_HEARTBEAT_SLACK_SEND:-1}"
if [[ -n "${SLACK_TARGET}" && "${SLACK_SEND}" == "1" ]]; then
  STEP="format-slack"
  MESSAGE="$(python3 - <<'PY'
import json

with open("data/latest_heartbeat_launchd.json", "r", encoding="utf-8") as f:
    out = json.load(f)

human = out.get("humanReadable") if isinstance(out, dict) else {}
message = human.get("slackMessage") if isinstance(human, dict) else None
if isinstance(message, str) and message.strip():
    rendered = message
else:
    rendered = f"Heartbeat daily ({out.get('asOf', 'n/a')})"

try:
    with open("data/market_game_latest_slack.txt", "r", encoding="utf-8") as f:
        market_game = f.read().strip()
except Exception:
    market_game = ""

if market_game:
    rendered = f"{rendered}\n\n{market_game}"
print(rendered)
PY
)"
  if [[ -z "${MESSAGE}" ]]; then
    MESSAGE="Heartbeat daily run completed (profile ${PROFILE})."
  fi
  STEP="send-slack"
  OPENCLAW_NODE_BIN="${HB_HEARTBEAT_NODE_BIN:-/opt/homebrew/bin/node}"
  OPENCLAW_CLI_BIN="${HB_HEARTBEAT_OPENCLAW_CLI_BIN:-$(command -v openclaw || true)}"
  if [[ -z "${OPENCLAW_CLI_BIN}" ]]; then
    for cand in "/opt/homebrew/bin/openclaw" "${HOME}/Library/pnpm/openclaw"; do
      if [[ -x "${cand}" ]]; then
        OPENCLAW_CLI_BIN="${cand}"
        break
      fi
    done
  fi
  set +e
  if [[ -x "${OPENCLAW_NODE_BIN}" && -n "${OPENCLAW_CLI_BIN}" && -x "${OPENCLAW_CLI_BIN}" ]]; then
    "${OPENCLAW_NODE_BIN}" "${OPENCLAW_CLI_BIN}" message send --channel slack --target "${SLACK_TARGET}" --message "${MESSAGE}"
  else
    openclaw message send --channel slack --target "${SLACK_TARGET}" --message "${MESSAGE}"
  fi
  slack_send_rc=$?
  set -e
  if [[ "${slack_send_rc}" -ne 0 ]]; then
    echo "[heartbeat] WARN: Slack send failed for target ${SLACK_TARGET}" >&2
  fi
fi

STEP="complete"
echo "[heartbeat] complete"
