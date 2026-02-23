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

# Optional local env bootstrap for channel tokens and gateway settings.
if [[ -f "${HOME}/.openclaw/.env" ]]; then
  STEP="load-env"
  # shellcheck source=/dev/null
  set -a
  source "${HOME}/.openclaw/.env"
  set +a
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
    export HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT:-80}"
    export HB_HTTP_MIN_INTERVAL_SEC="${HB_HTTP_MIN_INTERVAL_SEC:-0.14}"
    export HB_HTTP_RETRY_MAX="${HB_HTTP_RETRY_MAX:-3}"
    export HB_YAHOO_MIN_INTERVAL_SEC="${HB_YAHOO_MIN_INTERVAL_SEC:-1.4}"
    ;;
  "800")
    # Deep sweep mode: wider net with stricter fallback caps to limit rate pressure.
    export HB_OPTIONS_SCAN_MAX_SYMBOLS="${HB_OPTIONS_SCAN_MAX_SYMBOLS:-800}"
    export HB_OPTIONS_SCAN_PER_BUCKET="${HB_OPTIONS_SCAN_PER_BUCKET:-18}"
    export HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT:-260}"
    export HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT="${HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT:-110}"
    export HB_HTTP_MIN_INTERVAL_SEC="${HB_HTTP_MIN_INTERVAL_SEC:-0.16}"
    export HB_HTTP_RETRY_MAX="${HB_HTTP_RETRY_MAX:-2}"
    export HB_YAHOO_MIN_INTERVAL_SEC="${HB_YAHOO_MIN_INTERVAL_SEC:-1.6}"
    ;;
  *)
    echo "[heartbeat] Unsupported HB_HEARTBEAT_OPTIONS_PROFILE='${PROFILE}' (expected 500 or 800)." >&2
    exit 64
    ;;
esac

# Keep strict fail-fast behavior and off-hours prior-session research path.
export HB_STRICT_DATA_MODE="${HB_STRICT_DATA_MODE:-1}"
export HB_STRICT_REQUIRE_OPTIONS_ON_FREE="${HB_STRICT_REQUIRE_OPTIONS_ON_FREE:-1}"
export HB_OPTIONS_ALLOW_OFFHOURS_PRIOR_SESSION="${HB_OPTIONS_ALLOW_OFFHOURS_PRIOR_SESSION:-1}"
export HB_OPTIONS_OFFHOURS_PRIOR_SESSION_MAX_HOURS="${HB_OPTIONS_OFFHOURS_PRIOR_SESSION_MAX_HOURS:-84}"
export HB_OPTIONS_SCAN_SYMBOLS_FILE="${HB_OPTIONS_SCAN_SYMBOLS_FILE:-data/options_scan_symbols.txt}"

STEP="run-heartbeat"
echo "[heartbeat] profile=${PROFILE} symbols=${HB_OPTIONS_SCAN_MAX_SYMBOLS} nasdaqCap=${HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT} yahooCap=${HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT}"
echo "[heartbeat] node=$(command -v node) version=$(node -v 2>/dev/null || echo n/a)"
python3 scripts/heartbeat_report.py > data/latest_heartbeat_launchd.json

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
    optionsSummary: {
      sourceFreshness: .optionsSummary.sourceFreshness,
      sourceAgeMinutes: .optionsSummary.sourceAgeMinutes,
      sourceSessionDate: .optionsSummary.sourceSessionDate
    }
  }' data/latest_heartbeat_launchd.json > data/latest_heartbeat_launchd_summary.json
fi

# Optional Slack delivery (disabled unless target is configured).
SLACK_TARGET="${HB_HEARTBEAT_SLACK_TARGET:-}"
SLACK_SEND="${HB_HEARTBEAT_SLACK_SEND:-1}"
if [[ -n "${SLACK_TARGET}" && "${SLACK_SEND}" == "1" ]]; then
  STEP="format-slack"
  if command -v jq >/dev/null 2>&1; then
    MESSAGE="$(jq -r '
      . as $root |
      ($root.optionsWatchlist[0] // {}) as $top |
      "Heartbeat daily (" + (.asOf // "n/a") + ")\n\n" +
      "Scan: " + ((.optionsScanMeta.selectedCount // 0) | tostring) + " symbols (universe " + ((.optionsScanMeta.candidateUniverseSize // 0) | tostring) + ")\n" +
      "Options: " + (.optionsState // "OFF") + " / " + (.optionsMode // "unknown") + " / freshness " + ((.optionsSummary.sourceFreshness // "unknown") | tostring) + "\n" +
      "Confidence: " + ((.confidence // 0) | tostring) + "% | shouldAlert=" + ((.shouldAlert // false) | tostring) + "\n" +
      "Confidence path: prePenalty=" + ((.confidenceComposite.prePenaltyScore // 0) | tostring) +
      " -> preCal=" + ((.confidenceComposite.preCalibrationConfidence // 0) | tostring) +
      " -> postCal=" + ((.confidenceComposite.postCalibrationConfidence // 0) | tostring) +
      " -> smoothed=" + ((.confidenceComposite.smoothedConfidence // (.confidence // 0)) | tostring) + "\n\n" +
      "Top watch: " + (($top.symbol // "n/a") | tostring) +
      " | longDTE vol " + (($top.longDteTotalVol // 0) | tostring) +
      " | longDTE premium~$" + ((($top.longDteTotalPremiumNotional // 0) / 1000000) | tostring) + "M" +
      " | skew(vol) " + (($top.longDtePutCallVol // 0) | tostring) +
      " | skew(prem) " + (($top.longDtePutCallPremium // 0) | tostring) +
      " | directionConf " + (($top.directionalConfidencePct // 0) | tostring) + "%\n\n" +
      "Top triggers:\n" +
      (
        if ((.triggers // []) | length) == 0 then
          "- none"
        else
          ((.triggers // [])[0:3] | map("- " + .) | join("\n"))
        end
      ) + "\n\n" +
      "Decision: " + ((.tradeDecision // "NO_TRADE") | tostring) + " (" + ((.actionability // "no_trade") | tostring) + ")"
    ' data/latest_heartbeat_launchd.json)"
  else
    MESSAGE="Heartbeat daily run completed (profile ${PROFILE})."
  fi
  STEP="send-slack"
  OPENCLAW_NODE_BIN="${HB_HEARTBEAT_NODE_BIN:-/opt/homebrew/bin/node}"
  OPENCLAW_CLI_BIN="$(command -v openclaw || true)"
  set +e
  if [[ -x "${OPENCLAW_NODE_BIN}" && -n "${OPENCLAW_CLI_BIN}" ]]; then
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
