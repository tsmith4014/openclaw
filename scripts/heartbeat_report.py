#!/usr/bin/env python3
import csv
import io
import json
import math
import re
import os
import sys
import statistics
import sqlite3
import shutil
import time
import uuid
import urllib.parse
import urllib.request
import urllib.error
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
try:
    from zoneinfo import ZoneInfo
except Exception:  # pragma: no cover
    ZoneInfo = None

STOOQ_QUOTE = "https://stooq.com/q/l/?s={sym}&f=sd2t2ohlcv&h&e=csv"
STOOQ_DAILY = "https://stooq.com/q/d/l/?s={sym}&i=d"
_FETCH_CACHE = {}
_LAST_HTTP_TS = {}
_HTTP_PROVIDER_COOLDOWN_UNTIL = {}
_HTTP_PROVIDER_SKIP_DURING_COOLDOWN = {}
_HTTP_PROVIDER_CONSEC_429 = {}
_HTTP_PROVIDER_429_COUNT = {}
_HTTP_PROVIDER_RETRY_COUNT = {}

SYMS = {
    "SLV": "slv.us",
    "GLD": "gld.us",
    "SPY": "spy.us",
    "QQQ": "qqq.us",
    "IWV": "iwv.us",
    "IWM": "iwm.us",
    "BTC": "btcusd",
    "UUP": "uup.us",
    "UDN": "udn.us",
    "TLT": "tlt.us",
    "VIXY": "vixy.us",
}

PRIMARY_MARKET_PROXY_SYMBOL = "SPY"

FIB = {
    "slv_down_50": 68.20,
    "slv_down_618": 58.36,
    "slv_up_236": 90.18,
    "slv_prev_high": 109.83,
}

ALERT_CAP_PER_DAY = 6
STATE_PATH = "memory/heartbeat-state.json"
DB_PATH = "data/market_heartbeat.sqlite"
_DEFAULT_BACKUP_DB_PATH = os.path.join(os.path.expanduser("~"), "OneDrive", "OpenClawBackup", "market_heartbeat.sqlite")
BACKUP_DB_PATH = str(os.getenv("HB_DB_BACKUP_PATH", _DEFAULT_BACKUP_DB_PATH) or "").strip()
if BACKUP_DB_PATH.lower() in {"off", "none", "false"}:
    BACKUP_DB_PATH = ""
LATEST_SNAPSHOT_PATH = "data/latest_heartbeat.json"
LATEST_ERROR_PATH = "data/latest_heartbeat_error.json"
ALERT_OUTCOME_LOG_PATH = "data/alert_outcome_log.csv"


def _env_flag(name, default=False):
    raw = os.getenv(name)
    if raw is None:
        return bool(default)
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _err_text(exc):
    return f"{type(exc).__name__}: {exc}"


_LAST_PROGRESS_STDERR_TS = 0.0


def _log_stderr(msg):
    print(f"[heartbeat] {msg}", file=sys.stderr, flush=True)


def _compact_http_url(url):
    try:
        p = urllib.parse.urlparse(str(url or ""))
        if not p.scheme or not p.netloc:
            return str(url or "")
        path = p.path or "/"
        return f"{p.scheme}://{p.netloc}{path}"
    except Exception:
        return str(url or "")


def _write_heartbeat_progress(stage, payload=None, force_log=False):
    global _LAST_PROGRESS_STDERR_TS
    body = dict(payload or {})
    body["stage"] = str(stage or "unknown")
    body["tsUtc"] = datetime.now(timezone.utc).isoformat()
    try:
        os.makedirs(os.path.dirname(HEARTBEAT_PROGRESS_PATH), exist_ok=True)
        with open(HEARTBEAT_PROGRESS_PATH, "w", encoding="utf-8") as f:
            json.dump(body, f)
    except Exception:
        pass
    now = time.monotonic()
    if force_log or (now - _LAST_PROGRESS_STDERR_TS) >= HEARTBEAT_PROGRESS_STDERR_INTERVAL_SEC:
        _LAST_PROGRESS_STDERR_TS = now
        stage_txt = body.get("stage")
        scanned = body.get("scanned")
        total = body.get("total")
        elapsed = body.get("elapsedSec")
        symbol = body.get("symbol")
        stats = body.get("scanStats") if isinstance(body.get("scanStats"), dict) else {}
        cboe_hits = int(stats.get("cboeHits") or 0)
        nasdaq_hits = int(stats.get("nasdaqHits") or 0)
        yahoo_hits = int(stats.get("yahooHits") or 0)
        no_data = int(stats.get("noData") or 0)
        if isinstance(scanned, int) and isinstance(total, int):
            _log_stderr(
                f"progress stage={stage_txt} scanned={scanned}/{total} symbol={symbol or '-'} "
                f"hits(c/n/y)={cboe_hits}/{nasdaq_hits}/{yahoo_hits} noData={no_data} elapsed={elapsed}s"
            )
        else:
            _log_stderr(f"progress stage={stage_txt} symbol={symbol or '-'} elapsed={elapsed}s")


# Strict data mode is fail-fast by default: no fake confidence from degraded feeds.
STRICT_DATA_MODE = _env_flag("HB_STRICT_DATA_MODE", True)
STRICT_FAIL_EXIT_CODE = int(os.getenv("HB_STRICT_FAIL_EXIT_CODE", "2"))
STRICT_REQUIRE_OPTIONS_ON_FREE = _env_flag("HB_STRICT_REQUIRE_OPTIONS_ON_FREE", True)
STRICT_REQUIRE_NO_DATA_ERRORS = _env_flag("HB_STRICT_REQUIRE_NO_DATA_ERRORS", True)
STRICT_REQUIRED_HIST_BARS = max(20, int(os.getenv("HB_STRICT_REQUIRED_HIST_BARS", "80")))
STRICT_REQUIRED_SYMBOLS = tuple(
    s.strip().upper()
    for s in (os.getenv("HB_STRICT_REQUIRED_SYMBOLS", "SPY,QQQ,IWM,UUP,TLT,GLD") or "").split(",")
    if s.strip()
)

# Human-execution-only risk policy (research + paper-trade mode).
EXECUTION_MODE = "research_assist_human_execution"
RISK_MAX_DAILY_LOSS_PCT = float(os.getenv("HB_RISK_MAX_DAILY_LOSS_PCT", "1.2"))
RISK_MAX_CONCURRENT_ACTIONABLE = int(os.getenv("HB_RISK_MAX_CONCURRENT_ACTIONABLE", "4"))
RISK_MAX_SYMBOL_ACTIONABLE = int(os.getenv("HB_RISK_MAX_SYMBOL_ACTIONABLE", "2"))
RISK_LOOKBACK_HOURS = int(os.getenv("HB_RISK_LOOKBACK_HOURS", "24"))
RISK_MIN_CONFIDENCE_ACTIONABLE = int(os.getenv("HB_RISK_MIN_CONFIDENCE_ACTIONABLE", "58"))
RISK_MIN_TRIGGER_COUNT_ACTIONABLE = int(os.getenv("HB_RISK_MIN_TRIGGER_COUNT_ACTIONABLE", "2"))
RISK_MAX_DATA_ERRORS_ACTIONABLE = int(os.getenv("HB_RISK_MAX_DATA_ERRORS_ACTIONABLE", "2"))

# Endpoint pressure controls (favor reliability over speed)
HTTP_MIN_INTERVAL_SEC = max(0.05, float(os.getenv("HB_HTTP_MIN_INTERVAL_SEC", "0.12")))
YAHOO_MIN_INTERVAL_SEC = max(0.3, float(os.getenv("HB_YAHOO_MIN_INTERVAL_SEC", "1.2")))
CBOE_MIN_INTERVAL_SEC = max(0.05, float(os.getenv("HB_CBOE_MIN_INTERVAL_SEC", str(HTTP_MIN_INTERVAL_SEC))))
HTTP_RETRY_MAX = max(1, int(os.getenv("HB_HTTP_RETRY_MAX", "4")))
HTTP_BACKOFF_BASE_SEC = max(0.2, float(os.getenv("HB_HTTP_BACKOFF_BASE_SEC", "1.0")))
HTTP_429_COOLDOWN_MIN_SEC = max(0.0, float(os.getenv("HB_HTTP_429_COOLDOWN_MIN_SEC", "5.0")))
HTTP_429_COOLDOWN_MAX_SEC = max(HTTP_429_COOLDOWN_MIN_SEC, float(os.getenv("HB_HTTP_429_COOLDOWN_MAX_SEC", "90.0")))
HTTP_429_CONSECUTIVE_SOFT_COOLDOWN = max(2, int(os.getenv("HB_HTTP_429_CONSECUTIVE_SOFT_COOLDOWN", "3")))
HTTP_429_SOFT_COOLDOWN_SEC = max(0.0, float(os.getenv("HB_HTTP_429_SOFT_COOLDOWN_SEC", "45.0")))
YAHOO_OPTIONS_MAX_EXPIRIES = max(1, int(os.getenv("HB_YAHOO_MAX_EXPIRIES", "2")))
YAHOO_OPTIONS_CACHE_PATH = "data/yahoo_options_cache.json"
YAHOO_OPTIONS_CACHE_TTL_SEC = max(60, int(os.getenv("HB_YAHOO_CACHE_TTL_SEC", "900")))
YAHOO_OPTIONS_CACHE_STALE_MAX_SEC = max(YAHOO_OPTIONS_CACHE_TTL_SEC, int(os.getenv("HB_YAHOO_CACHE_STALE_MAX_SEC", "21600")))
OPTIONS_FLOW_SYMBOLS = tuple(
    s.strip().upper()
    for s in (os.getenv("HB_OPTIONS_SYMBOLS", "SPY,QQQ,IWM,GLD,TLT,UUP,SMH") or "").split(",")
    if s.strip()
)
OPTIONS_FLOW_WATCHLIST_MAX = max(1, int(os.getenv("HB_OPTIONS_WATCHLIST_MAX", "6")))
OPTIONS_FLOW_LONG_DTE_MIN = max(21, int(os.getenv("HB_OPTIONS_LONG_DTE_MIN", "60")))
OPTIONS_FLOW_LONG_TOTAL_VOL_MIN = max(1000, int(os.getenv("HB_OPTIONS_LONG_TOTAL_VOL_MIN", "30000")))
OPTIONS_FLOW_LONG_PREMIUM_NOTIONAL_MIN = max(
    500_000,
    int(os.getenv("HB_OPTIONS_LONG_PREMIUM_NOTIONAL_MIN", "15000000")),
)
OPTIONS_FLOW_LONG_PREMIUM_TRIGGER_MIN = max(
    500_000,
    int(os.getenv("HB_OPTIONS_LONG_PREMIUM_TRIGGER_MIN", "25000000")),
)
OPTIONS_FLOW_LONG_PUTCALL_BEARISH = float(os.getenv("HB_OPTIONS_LONG_PUTCALL_BEARISH", "1.35"))
OPTIONS_FLOW_LONG_PUTCALL_BULLISH = float(os.getenv("HB_OPTIONS_LONG_PUTCALL_BULLISH", "0.74"))
OPTIONS_FLOW_LONG_DELTA_VOL_MIN = max(500, int(os.getenv("HB_OPTIONS_LONG_DELTA_VOL_MIN", "15000")))
OPTIONS_FLOW_LONG_DELTA_PREMIUM_MIN = max(
    250_000,
    int(os.getenv("HB_OPTIONS_LONG_DELTA_PREMIUM_MIN", "6000000")),
)
OPTIONS_FLOW_TRIGGER_SCORE_MIN = float(os.getenv("HB_OPTIONS_TRIGGER_SCORE_MIN", "24"))
OPTIONS_FLOW_DIRECTION_CONFIDENCE_MIN = int(os.getenv("HB_OPTIONS_DIRECTION_CONFIDENCE_MIN", "54"))
OPTIONS_SINGLE_ACTIONABLE_SCORE_MIN = float(os.getenv("HB_OPTIONS_SINGLE_ACTIONABLE_SCORE_MIN", "42"))
OPTIONS_SINGLE_ACTIONABLE_DIRECTION_CONFIDENCE_MIN = int(
    os.getenv("HB_OPTIONS_SINGLE_ACTIONABLE_DIRECTION_CONFIDENCE_MIN", "68")
)
OPTIONS_SINGLE_ACTIONABLE_CONFIDENCE_MIN = int(os.getenv("HB_OPTIONS_SINGLE_ACTIONABLE_CONFIDENCE_MIN", "58"))
OPTIONS_CRITICAL_SCORE_MIN = float(os.getenv("HB_OPTIONS_CRITICAL_SCORE_MIN", "72"))
OPTIONS_CRITICAL_DIRECTION_CONFIDENCE_MIN = int(os.getenv("HB_OPTIONS_CRITICAL_DIRECTION_CONFIDENCE_MIN", "82"))
OPTIONS_CRITICAL_PREMIUM_MIN = max(5_000_000, int(os.getenv("HB_OPTIONS_CRITICAL_PREMIUM_MIN", "75000000")))
OPTIONS_FLOW_STALE_MAX_MINUTES = max(30, int(os.getenv("HB_OPTIONS_STALE_MAX_MINUTES", "1560")))
OPTIONS_SESSION_FREEZE_PATH = "data/options_session_freeze.json"
OPTIONS_USE_PRIOR_SESSION_BASELINE = _env_flag("HB_OPTIONS_USE_PRIOR_SESSION_BASELINE", True)
OPTIONS_CONTRACT_MULTIPLIER = max(1, int(os.getenv("HB_OPTIONS_CONTRACT_MULTIPLIER", "100")))
OPTIONS_SCAN_MAX_SYMBOLS = max(len(OPTIONS_FLOW_SYMBOLS), int(os.getenv("HB_OPTIONS_SCAN_MAX_SYMBOLS", "120")))
OPTIONS_SCAN_PER_BUCKET = max(1, int(os.getenv("HB_OPTIONS_SCAN_PER_BUCKET", "12")))
OPTIONS_CONFIRMATION_TOP = max(1, int(os.getenv("HB_OPTIONS_CONFIRMATION_TOP", "3")))
OPTIONS_TRIGGER_CANDIDATES_MAX = max(1, int(os.getenv("HB_OPTIONS_TRIGGER_CANDIDATES_MAX", "24")))
OPTIONS_TRIGGER_FOLLOWUP_MAX_PER_RUN = max(1, int(os.getenv("HB_OPTIONS_TRIGGER_FOLLOWUP_MAX_PER_RUN", "12")))
OPTIONS_TRIGGER_FOLLOWUP_PENDING_SCAN_LIMIT = max(25, int(os.getenv("HB_OPTIONS_TRIGGER_FOLLOWUP_PENDING_SCAN_LIMIT", "500")))
OPTIONS_TRIGGER_FOLLOWUP_OI_DELTA_MIN = max(1, int(os.getenv("HB_OPTIONS_TRIGGER_FOLLOWUP_OI_DELTA_MIN", "50")))
OPTIONS_TRIGGER_FOLLOWUP_OI_DELTA_PCT_MIN = max(0.0, float(os.getenv("HB_OPTIONS_TRIGGER_FOLLOWUP_OI_DELTA_PCT_MIN", "0.03")))
OPTIONS_TRIGGER_FOLLOWUP_CONTRACT_OI_DELTA_MIN = max(
    1,
    int(os.getenv("HB_OPTIONS_TRIGGER_FOLLOWUP_CONTRACT_OI_DELTA_MIN", "10")),
)
OPTIONS_TRIGGER_FOLLOWUP_CONTRACT_OI_DELTA_PCT_MIN = max(
    0.0,
    float(os.getenv("HB_OPTIONS_TRIGGER_FOLLOWUP_CONTRACT_OI_DELTA_PCT_MIN", "0.02")),
)
OPTIONS_PENDING_FOLLOWUP_SYMBOLS_MAX = max(1, int(os.getenv("HB_OPTIONS_PENDING_FOLLOWUP_SYMBOLS_MAX", "36")))
OPTIONS_SCAN_SYMBOLS_FILE = str(os.getenv("HB_OPTIONS_SCAN_SYMBOLS_FILE", "data/options_scan_symbols.txt") or "").strip()
OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT = max(0, int(os.getenv("HB_OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT", "360")))
OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT = max(0, int(os.getenv("HB_OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT", "0")))
OPTIONS_SOURCE_ROTATION_MODE = str(os.getenv("HB_OPTIONS_SOURCE_ROTATION_MODE", "round_robin") or "round_robin").strip().lower()
OPTIONS_ALLOW_OFFHOURS_PRIOR_SESSION = _env_flag("HB_OPTIONS_ALLOW_OFFHOURS_PRIOR_SESSION", True)
OPTIONS_OFFHOURS_PRIOR_SESSION_MAX_HOURS = max(24, int(os.getenv("HB_OPTIONS_OFFHOURS_PRIOR_SESSION_MAX_HOURS", "84")))
OPTIONS_WEEKEND_PRIOR_SESSION_AS_DELAYED = _env_flag("HB_OPTIONS_WEEKEND_PRIOR_SESSION_AS_DELAYED", True)
OPTIONS_WEEKEND_PRIOR_SESSION_NO_PENALTY = _env_flag("HB_OPTIONS_WEEKEND_PRIOR_SESSION_NO_PENALTY", True)
OPTIONS_PRIOR_SESSION_OPEN_GRACE_MIN = max(0, int(os.getenv("HB_OPTIONS_PRIOR_SESSION_OPEN_GRACE_MIN", "75")))
OPTIONS_STATE_MIN_COMPLETENESS = max(0.20, min(1.0, float(os.getenv("HB_OPTIONS_STATE_MIN_COMPLETENESS", "0.72"))))
OPTIONS_STATE_MIN_TOTAL_OI = max(1_000, int(os.getenv("HB_OPTIONS_STATE_MIN_TOTAL_OI", "22000")))
OPTIONS_STATE_MIN_TOTAL_VOL = max(0, int(os.getenv("HB_OPTIONS_STATE_MIN_TOTAL_VOL", "2500")))
OPTIONS_STATE_OPENING_MIN_TOTAL_VOL = max(0, int(os.getenv("HB_OPTIONS_STATE_OPENING_MIN_TOTAL_VOL", "250")))
HEARTBEAT_PROGRESS_PATH = str(
    os.getenv("HB_HEARTBEAT_PROGRESS_PATH", "data/heartbeat_progress.json") or "data/heartbeat_progress.json"
).strip()
HEARTBEAT_PROGRESS_EVERY_SYMBOLS = max(1, int(os.getenv("HB_HEARTBEAT_PROGRESS_EVERY_SYMBOLS", "20")))
HEARTBEAT_PROGRESS_STDERR_INTERVAL_SEC = max(5, int(os.getenv("HB_HEARTBEAT_PROGRESS_STDERR_INTERVAL_SEC", "30")))
HTTP_RETRY_LOG = _env_flag("HB_HTTP_RETRY_LOG", True)
YAHOO_FUNDAMENTAL_CACHE_PATH = "data/yahoo_fundamental_cache.json"
YAHOO_FUNDAMENTAL_CACHE_TTL_SEC = max(300, int(os.getenv("HB_YAHOO_FUNDAMENTAL_CACHE_TTL_SEC", "21600")))
YAHOO_FUNDAMENTAL_CACHE_STALE_MAX_SEC = max(
    YAHOO_FUNDAMENTAL_CACHE_TTL_SEC,
    int(os.getenv("HB_YAHOO_FUNDAMENTAL_CACHE_STALE_MAX_SEC", "86400")),
)
YAHOO_NETWORK_ENABLED = not _env_flag("HB_DISABLE_YAHOO", False)
TRADE_OUTCOME_LABEL_MAX_ROWS = max(1, int(os.getenv("HB_TRADE_OUTCOME_LABEL_MAX_ROWS", os.getenv("HB_LABEL_MAX_ROWS", "300"))))
TRADE_OUTCOME_LABEL_STRICT = _env_flag("HB_TRADE_OUTCOME_LABEL_STRICT", _env_flag("HB_LABEL_STRICT", True))
TRADE_OUTCOME_OPPORTUNITY_1S_PCT = float(os.getenv("HB_TRADE_OUTCOME_OPPORTUNITY_1S_PCT", os.getenv("HB_LABEL_OPPORTUNITY_1S_PCT", "0.35")))
TRADE_OUTCOME_OPPORTUNITY_3S_PCT = float(os.getenv("HB_TRADE_OUTCOME_OPPORTUNITY_3S_PCT", os.getenv("HB_LABEL_OPPORTUNITY_3S_PCT", "0.75")))
SCORECARD_LOOKBACK_DAYS = max(1, int(os.getenv("HB_SCORECARD_LOOKBACK_DAYS", "14")))
SCORECARD_ACTIONABLE_ONLY = _env_flag("HB_SCORECARD_ACTIONABLE_ONLY", True)
SCORECARD_RETUNE_MIN_SAMPLE = max(6, int(os.getenv("HB_SCORECARD_RETUNE_MIN_SAMPLE", "8")))
CONFIDENCE_COMPONENT_WEIGHTS = {
    "optionsFlow": 0.42,
    "technical": 0.28,
    "macroProfile": 0.18,
    "fundamental": 0.12,
}
NY_TZ = ZoneInfo("America/New_York") if ZoneInfo else timezone(timedelta(hours=-5))

# Wider rotating coverage with strict timing controls
UNIVERSE_SCAN_BATCH_SIZE = 12
UNIVERSE_DAILY_DEEPEN_LIMIT = 4
UNIVERSE_SCAN_TIME_BUDGET_SEC = max(1.8, min(45.0, float(os.getenv("HB_UNIVERSE_SCAN_BUDGET_SEC", "3.6"))))
UNIVERSE_SOFT_BUDGET_UTILIZATION = 0.88
UNIVERSE_SOFT_BUDGET_UTILIZATION_MIN = 0.70
UNIVERSE_SOFT_BUDGET_UTILIZATION_MAX = 0.92
UNIVERSE_DEEPEN_TIMEOUT_MIN_SEC = 0.25
UNIVERSE_DEEPEN_TIMEOUT_MAX_SEC = 0.75
UNIVERSE_DEEPEN_TIMEOUT_FLOOR_FORCE_SEC = 0.16
UNIVERSE_DEEPEN_MIN_ATTEMPTS = 1
UNIVERSE_BATCH_ANTI_SHRINK_FLOOR = 6
UNIVERSE_TIMEOUT_STREAK_MAX = 4
UNIVERSE_BUDGET_PRESSURE_MAX = 5
UNIVERSE_BATCH_MIN_NORMAL = 6
UNIVERSE_BATCH_MIN_STRESSED = 5
UNIVERSE_PREEMPTIVE_TIMEOUT_RATE_WARN = 0.16
UNIVERSE_PREEMPTIVE_TIMEOUT_RATE_HIGH = 0.22
UNIVERSE_PREEMPTIVE_TIMEOUT_SAMPLE_MIN = 12
UNIVERSE_PREEMPTIVE_ATTEMPTED_RATIO_WARN = 0.68
UNIVERSE_PREEMPTIVE_PROCESSED_RATIO_WARN = 0.64
UNIVERSE_PREEMPTIVE_COVERAGE_DRIFT_WARN = -0.08
UNIVERSE_PREEMPTIVE_BUCKET_SHARE_WARN = 0.55
UNIVERSE_PREEMPTIVE_DIVERSITY_WARN = 0.74
UNIVERSE_MIN_ATTEMPTS_PER_BUCKET = 1
UNIVERSE_MAX_ATTEMPTS_PER_BUCKET = 6
UNIVERSE_TARGET_MIN_ATTEMPTS_NORMAL = 2
UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED = 1
UNIVERSE_BUCKET_CAP_NORMAL = 5
UNIVERSE_BUCKET_CAP_STRESSED = 3
UNIVERSE_BUCKET_FAIL_STREAK_COOLDOWN = 2
UNIVERSE_PRESSURE_TIMEOUT_CAP_SEC = 0.8
UNIVERSE_QUOTE_TIMEOUT_FLOOR_NORMAL_SEC = 0.34
UNIVERSE_QUOTE_TIMEOUT_FLOOR_STRESSED_SEC = 0.24
UNIVERSE_QUOTE_TIMEOUT_FLOOR_POST_COVERAGE_SEC = 0.20
UNIVERSE_BATCH_CEILING_DEFAULT = 12
UNIVERSE_BATCH_CEILING_TIMEOUT_HEAVY = 10
UNIVERSE_BATCH_CEILING_TIMEOUT_MED = 11
UNIVERSE_BUCKET_MAX_SHARE_NORMAL = 0.50
UNIVERSE_BUCKET_MAX_SHARE_STRESSED = 0.60
UNIVERSE_BUCKET_MAX_SHARE_HEAVY_STRESS = 0.52
UNIVERSE_STARVATION_RELIABILITY_PENALTY = 0.65
UNIVERSE_STARVATION_RESCUE_THRESHOLD = 0.84
UNIVERSE_STARVATION_RESCUE_MIN_ALLOC = 2
UNIVERSE_STARVATION_RESCUE_RELIABILITY_MIN = 0.20

CALIBRATION_ALERT_ONLY_EVIDENCE = 0.22
STRICT_RECENT_BLEND_MIN_FACTOR = 0.40
STRICT_RECENT_BRIER_PENALTY_THRESHOLD = 0.23
STRICT_RECENT_BRIER_PENALTY_MAX = 0.22
COVERAGE_EXPANSION_SOFT_STOP_MAX = 0.58
COVERAGE_EXPANSION_RECENT_SOFT_STOP_MAX = 0.72
COVERAGE_EXPANSION_RECENT_TIMEOUT_MAX = 0.18
COVERAGE_EXPANSION_MIN_PROCESSED_RATIO = 0.62
COVERAGE_EXPANSION_MIN_EFFECTIVE_BREADTH = 0.58
COVERAGE_EXPANSION_MIN_SYMBOL_DIVERSITY = 0.74
COVERAGE_EXPANSION_MIN_SYMBOL_DIVERSITY_RECOVERY = 0.70
COVERAGE_EXPANSION_MIN_SYMBOL_DIVERSITY_FAST_RECOVERY = 0.66
COVERAGE_EXPANSION_MAX_RECENT_BUCKET_SHARE = 0.54
COVERAGE_EXPANSION_MAX_BUCKET_SHARE_TREND = 0.05

CALIBRATION_RECENT_BRIER_DRIFT_FREE = 0.02
CALIBRATION_RECENT_BRIER_DRIFT_MAX = 0.08
CALIBRATION_RECENT_STRICT_VOLATILITY_BASE = 0.26
CALIBRATION_RECENT_STRICT_VOLATILITY_MAX = 0.42
CALIBRATION_HI_CONF_STRICT_BRIER_GOOD = 0.22
CALIBRATION_HI_CONF_STRICT_BRIER_WEAK = 0.31
CALIBRATION_HI_CONF_STRICT_BRIER_DRIFT_FREE = 0.015
CALIBRATION_HI_CONF_STRICT_BRIER_DRIFT_MAX = 0.10
CALIBRATION_HI_CONF_STRICT_HORIZON_DRIFT_FREE = -0.01
CALIBRATION_HI_CONF_STRICT_HORIZON_DRIFT_MAX = -0.16
CALIBRATION_STRICT_SHARE_DRIFT_FREE = -0.03
CALIBRATION_STRICT_SHARE_DRIFT_MAX = -0.18
CALIBRATION_ALERT_ONLY_PRESSURE_START = 0.40
CALIBRATION_ALERT_ONLY_PRESSURE_MAX = 0.78
CALIBRATION_ALERT_ONLY_PRESSURE_MAX_DAMP = 0.22
CALIBRATION_HI_CONF_ALERT_ONLY_PRESSURE_START = 0.48
CALIBRATION_HI_CONF_ALERT_ONLY_PRESSURE_MAX = 0.86
CALIBRATION_HI_CONF_ALERT_ONLY_PRESSURE_MAX_DAMP = 0.16
CALIBRATION_ALERT_ONLY_DRIFT_FREE = 0.05
CALIBRATION_ALERT_ONLY_DRIFT_MAX = 0.28
CALIBRATION_ALERT_ONLY_DRIFT_MAX_DAMP = 0.18

RUNTIME_FALLBACK_THIN_SAMPLE_RUNS = 14
RUNTIME_FALLBACK_TIMEOUT_CAUTION = 0.10

UNIVERSE_SOFT_STOP_MIN_PROCESSED_RATIO_CALM = 0.38
UNIVERSE_SOFT_STOP_MIN_ATTEMPTED_RATIO_CALM = 0.62
RUNTIME_CONF_STRESS_RECENT_SHARE_MIN = 0.40
RUNTIME_CONF_STRESS_RECENT_GAP_MAX = -0.09
RUNTIME_CONF_STRESS_RECENT_SEVERE_SHARE_MIN = 0.46
RUNTIME_CONF_STRESS_RECENT_SEVERE_GAP_MAX = -0.15
RUNTIME_CONF_COVERAGE_GAP_START = 0.09
RUNTIME_CONF_COVERAGE_GAP_MAX = 0.22
RUNTIME_CONF_COVERAGE_GAP_MAX_DAMP = 0.08

RUNTIME_HISTORY_QUALITY_FLOOR = 0.82
RUNTIME_HISTORY_QUALITY_RECENT_FALLBACK_DAMP = 0.10
RUNTIME_HISTORY_QUALITY_WIDENED_DAMP = 0.05
RUNTIME_HISTORY_QUALITY_BUDGET_MATCH_MIN = 0.55

UNIVERSE_BUCKETS = {
    "SPX": {
        "JPM": "jpm.us", "XOM": "xom.us", "UNH": "unh.us", "JNJ": "jnj.us", "LLY": "lly.us",
        "HD": "hd.us", "PG": "pg.us", "V": "v.us", "MA": "ma.us", "BAC": "bac.us",
        "WMT": "wmt.us", "KO": "ko.us", "PEP": "pep.us", "CVX": "cvx.us",
        "XLF": "xlf.us", "XLE": "xle.us", "XLV": "xlv.us", "XLI": "xli.us", "XLB": "xlb.us",
    },
    "NDX": {
        "AAPL": "aapl.us", "MSFT": "msft.us", "NVDA": "nvda.us", "AMZN": "amzn.us", "GOOGL": "googl.us",
        "META": "meta.us", "AVGO": "avgo.us", "COST": "cost.us", "AMD": "amd.us", "NFLX": "nflx.us", "ORCL": "orcl.us",
        "SMH": "smh.us", "SOXX": "soxx.us", "CRM": "crm.us", "ADBE": "adbe.us", "PANW": "panw.us",
    },
    "R3K": {
        "URI": "uri.us", "FANG": "fang.us", "TT": "tt.us", "AXON": "axon.us", "DECK": "deck.us",
        "PWR": "pwr.us", "EME": "eme.us", "JBL": "jbl.us", "PODD": "podd.us", "WSM": "wsm.us",
        "GDX": "gdx.us", "GDXJ": "gdxj.us", "SIL": "sil.us", "PAAS": "paas.us", "WPM": "wpm.us",
        "AG": "ag.us", "HL": "hl.us", "CDE": "cde.us", "FSM": "fsm.us", "NEM": "nem.us",
    },
}


OPTIONS_SCAN_BUCKETS = {
    "MEGA_TECH": [
        "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "ORCL", "ADBE",
        "CRM", "NOW", "INTU", "PANW", "SNOW", "CRWD", "DDOG", "NET",
    ],
    "AI_SEMI_INFRA": [
        "AMD", "AVGO", "MRVL", "MU", "ARM", "ASML", "TSM", "AMAT",
        "LRCX", "KLAC", "ON", "SMCI", "ANET", "MCHP", "TXN", "NXPI",
    ],
    "SOFTWARE_FINTECH": [
        "SQ", "PYPL", "AFRM", "HOOD", "SOFI", "UPST", "BILL", "HUBS",
        "SHOP", "TEAM", "MDB", "ZS", "OKTA", "DOCU", "TWLO", "U",
    ],
    "BIOTECH_MEDTECH": [
        "MRNA", "BNTX", "REGN", "GILD", "VRTX", "BIIB", "ALNY", "CRSP",
        "EXEL", "NBIX", "SRPT", "IOVA", "TMDX", "ILMN", "DXCM", "HIMS",
    ],
    "ENERGY_MATERIALS": [
        "XOM", "CVX", "COP", "EOG", "OXY", "SLB", "HAL", "DVN",
        "FANG", "APA", "NEM", "FCX", "AA", "MP", "TECK", "CLF",
    ],
    "INDUSTRIAL_DEFENSE": [
        "BA", "RTX", "LMT", "NOC", "GD", "CAT", "DE", "ETN",
        "GE", "HON", "PH", "URI", "TT", "PWR", "EME", "JCI",
    ],
    "CONSUMER_TRAVEL": [
        "TSLA", "GM", "F", "RIVN", "NIO", "DKNG", "ABNB", "MAR",
        "RCL", "CCL", "NCLH", "WYNN", "LVS", "CZR", "CHWY", "TPR",
    ],
    "SMID_GROWTH": [
        "CELH", "CAVA", "APP", "RDDT", "PLTR", "IONQ", "ASTS", "RKLB",
        "SOUN", "TEM", "DUOL", "ELF", "ONON", "CROX", "RBLX", "W",
    ],
    "EVENT_DRIVEN": [
        "GME", "AMC", "CVNA", "COIN", "MSTR", "RIOT", "MARA", "CLSK",
        "HUT", "BBAI", "QBTS", "LAZR", "SPCE", "DNA", "ENVX", "FUBO",
    ],
    "GLOBAL_ADR": [
        "BABA", "PDD", "BIDU", "JD", "BEKE", "LI", "XPEV", "TME",
        "FUTU", "BILI", "TIGR", "NVO", "SE", "GCT", "NVTS", "ALAB",
    ],
}


def universe_bucket_defaults(v=0):
    return {k: v for k in UNIVERSE_BUCKETS.keys()}


def options_scan_bucket_defaults(v=0):
    return {k: v for k in OPTIONS_SCAN_BUCKETS.keys()}


def _load_symbols_from_file(path):
    p = str(path or "").strip()
    if not p:
        return []
    try:
        if not os.path.exists(p):
            return []
        with open(p, "r", encoding="utf-8") as f:
            raw = f.read()
    except Exception:
        return []
    parts = []
    for line in raw.splitlines():
        clean = line.split("#", 1)[0].strip()
        if not clean:
            continue
        clean = clean.replace(",", " ")
        parts.extend(chunk.strip().upper() for chunk in clean.split() if chunk.strip())
    return _dedupe_symbols(parts)


def _dedupe_symbols(symbols):
    out = []
    seen = set()
    for symbol in symbols or []:
        s = str(symbol or "").strip().upper()
        if not s or s in seen:
            continue
        seen.add(s)
        out.append(s)
    return out


def load_pending_followup_symbols(limit=OPTIONS_PENDING_FOLLOWUP_SYMBOLS_MAX):
    try:
        conn = init_db()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT symbol
            FROM options_trigger_followups
            WHERE status = 'pending'
            ORDER BY created_ts_utc ASC
            LIMIT ?
            """,
            (int(max(1, limit)),),
        )
        rows = cur.fetchall()
        conn.close()
        return _dedupe_symbols((row[0] for row in rows if row and row[0]))
    except Exception:
        return []


def resolve_stooq_symbol(symbol):
    s = str(symbol or "").strip().upper()
    if not s:
        return None
    if s in SYMS:
        return SYMS[s]
    for bucket in UNIVERSE_BUCKETS.values():
        if s in bucket:
            return bucket[s]
    return f"{s.lower()}.us"


def build_options_scan_universe(base_symbols, state):
    state = state if isinstance(state, dict) else {}
    base = _dedupe_symbols(base_symbols)
    file_symbols = _load_symbols_from_file(OPTIONS_SCAN_SYMBOLS_FILE)
    recent = _dedupe_symbols(state.get("optionsLastWatchSymbols") or [])
    pending_followups = load_pending_followup_symbols(limit=OPTIONS_PENDING_FOLLOWUP_SYMBOLS_MAX)
    full_bucket_symbols = _dedupe_symbols(
        symbol
        for bucket in OPTIONS_SCAN_BUCKETS.values()
        for symbol in (bucket or [])
    )
    offsets = state.get("optionsBucketOffsets")
    if not isinstance(offsets, dict):
        offsets = options_scan_bucket_defaults(0)
    for bucket_name in OPTIONS_SCAN_BUCKETS.keys():
        offsets.setdefault(bucket_name, 0)

    rotated = []
    for bucket_name, bucket in OPTIONS_SCAN_BUCKETS.items():
        tickers = [str(t or "").strip().upper() for t in (bucket or []) if str(t or "").strip()]
        if not tickers:
            continue
        off = int(offsets.get(bucket_name, 0) or 0) % len(tickers)
        take = min(OPTIONS_SCAN_PER_BUCKET, len(tickers))
        for i in range(take):
            rotated.append(tickers[(off + i) % len(tickers)])
        offsets[bucket_name] = (off + take) % len(tickers)

    # Keep anchor/base symbols first so coverage always includes core market proxies,
    # then inject file-driven expansion before bucket rotation.
    universe_all = _dedupe_symbols(recent + pending_followups + base + file_symbols + rotated)
    universe_offset = int(state.get("optionsUniverseOffset", 0) or 0)
    offset_used = 0
    if universe_all:
        offset_used = universe_offset % len(universe_all)
        if offset_used:
            universe_all = universe_all[offset_used:] + universe_all[:offset_used]
        state["optionsUniverseOffset"] = (offset_used + int(max(1, OPTIONS_SCAN_MAX_SYMBOLS))) % len(universe_all)
    merged = universe_all[:OPTIONS_SCAN_MAX_SYMBOLS]
    state["optionsBucketOffsets"] = offsets
    return merged, {
        "baseSymbols": base,
        "recentSymbols": recent[:OPTIONS_CONFIRMATION_TOP],
        "pendingFollowupSymbols": pending_followups[:OPTIONS_PENDING_FOLLOWUP_SYMBOLS_MAX],
        "pendingFollowupCount": len(pending_followups),
        "fileSymbolsCount": len(file_symbols),
        "fileSymbolsPath": OPTIONS_SCAN_SYMBOLS_FILE or None,
        "rotatedSymbols": rotated,
        "candidateUniverseSize": len(_dedupe_symbols(base + recent + pending_followups + file_symbols + full_bucket_symbols)),
        "offsetUsed": offset_used,
        "nextOffset": state.get("optionsUniverseOffset"),
        "maxSymbols": OPTIONS_SCAN_MAX_SYMBOLS,
        "perBucket": OPTIONS_SCAN_PER_BUCKET,
        "selectedCount": len(merged),
    }


def clamp(v, lo, hi):
    return max(lo, min(hi, v))


def step_toward(current, target, step=1):
    cur = int(current)
    tgt = int(target)
    if cur < tgt:
        return min(cur + step, tgt)
    if cur > tgt:
        return max(cur - step, tgt)
    return cur


def strict_recent_brier_penalty_factor(recent_strict_share, recent_brier):
    if not isinstance(recent_strict_share, (int, float)):
        return 1.0
    if not isinstance(recent_brier, (int, float)):
        return 1.0
    if recent_strict_share >= 0.26:
        return 1.0
    brier_excess = max(0.0, float(recent_brier) - STRICT_RECENT_BRIER_PENALTY_THRESHOLD)
    if brier_excess <= 0:
        return 1.0
    penalty = clamp(brier_excess / 0.10, 0.0, STRICT_RECENT_BRIER_PENALTY_MAX)
    return clamp(1.0 - penalty, 1.0 - STRICT_RECENT_BRIER_PENALTY_MAX, 1.0)


def recent_brier_drift_factor(base_brier, recent_brier):
    if not isinstance(base_brier, (int, float)):
        return 1.0
    if not isinstance(recent_brier, (int, float)):
        return 1.0
    drift = float(recent_brier) - float(base_brier)
    if drift <= CALIBRATION_RECENT_BRIER_DRIFT_FREE:
        return 1.0
    scale = (drift - CALIBRATION_RECENT_BRIER_DRIFT_FREE) / max(1e-9, (CALIBRATION_RECENT_BRIER_DRIFT_MAX - CALIBRATION_RECENT_BRIER_DRIFT_FREE))
    penalty = clamp(scale, 0.0, 1.0) * 0.22
    return clamp(1.0 - penalty, 0.78, 1.0)


def strict_share_drift_factor(global_share, recent_share):
    if not isinstance(global_share, (int, float)):
        return 1.0
    if not isinstance(recent_share, (int, float)):
        return 1.0
    drift = float(recent_share) - float(global_share)
    if drift >= CALIBRATION_STRICT_SHARE_DRIFT_FREE:
        return 1.0
    scale = (CALIBRATION_STRICT_SHARE_DRIFT_FREE - drift) / max(1e-9, (CALIBRATION_STRICT_SHARE_DRIFT_FREE - CALIBRATION_STRICT_SHARE_DRIFT_MAX))
    penalty = clamp(scale, 0.0, 1.0) * 0.24
    return clamp(1.0 - penalty, 0.76, 1.0)


def coverage_expansion_allowed(timeout_rate, broad_coverage_rate, avg_elapsed_ratio, timeout_trend_stressed, soft_stop_rate, recent_timeout_rate, processed_ratio=None, recent_soft_stop_rate=None, recent_effective_breadth=None, recent_symbol_concentration=None, symbol_concentration_trend=None, recent_symbol_diversity=None, symbol_diversity_trend=None, recent_bucket_share=None, bucket_share_trend=None, symbol_coverage_trend=None):
    if timeout_rate > 0.12:
        return False
    if broad_coverage_rate < 0.72:
        return False
    if isinstance(avg_elapsed_ratio, (int, float)) and avg_elapsed_ratio > 0.88:
        return False
    if timeout_trend_stressed:
        return False
    if isinstance(soft_stop_rate, (int, float)) and soft_stop_rate > COVERAGE_EXPANSION_SOFT_STOP_MAX:
        return False
    if isinstance(recent_soft_stop_rate, (int, float)) and recent_soft_stop_rate > COVERAGE_EXPANSION_RECENT_SOFT_STOP_MAX:
        return False
    if isinstance(recent_timeout_rate, (int, float)) and recent_timeout_rate > COVERAGE_EXPANSION_RECENT_TIMEOUT_MAX:
        return False
    # Expansion is safe only when recent throughput and breadth are healthy.
    if isinstance(processed_ratio, (int, float)) and processed_ratio < COVERAGE_EXPANSION_MIN_PROCESSED_RATIO:
        return False
    if isinstance(recent_effective_breadth, (int, float)) and recent_effective_breadth < COVERAGE_EXPANSION_MIN_EFFECTIVE_BREADTH:
        return False
    # Avoid expansion when recent symbol rotation is already concentrated.
    if isinstance(recent_symbol_concentration, (int, float)) and recent_symbol_concentration > 0.18:
        return False
    if isinstance(symbol_concentration_trend, (int, float)) and symbol_concentration_trend > 0.05:
        return False
    # Low or deteriorating per-run symbol diversity is an early timeout precursor.
    # Recovery carve-out: allow cautious expansion when timeout pressure is very low,
    # effective breadth is healthy, and diversity is improving from a shallow base.
    if isinstance(recent_symbol_diversity, (int, float)):
        diversity_floor = COVERAGE_EXPANSION_MIN_SYMBOL_DIVERSITY
        diversity_recovery_ok = (
            isinstance(recent_timeout_rate, (int, float))
            and recent_timeout_rate <= 0.08
            and isinstance(recent_effective_breadth, (int, float))
            and recent_effective_breadth >= 0.62
            and isinstance(symbol_diversity_trend, (int, float))
            and symbol_diversity_trend >= 0.03
            and isinstance(symbol_coverage_trend, (int, float))
            and symbol_coverage_trend >= -0.02
        )
        fast_diversity_recovery_ok = (
            isinstance(recent_timeout_rate, (int, float))
            and recent_timeout_rate <= 0.06
            and isinstance(recent_effective_breadth, (int, float))
            and recent_effective_breadth >= 0.66
            and isinstance(symbol_diversity_trend, (int, float))
            and symbol_diversity_trend >= 0.05
            and isinstance(symbol_coverage_trend, (int, float))
            and symbol_coverage_trend >= 0.00
            and isinstance(recent_bucket_share, (int, float))
            and recent_bucket_share <= 0.50
        )
        if fast_diversity_recovery_ok:
            diversity_floor = COVERAGE_EXPANSION_MIN_SYMBOL_DIVERSITY_FAST_RECOVERY
        elif diversity_recovery_ok:
            diversity_floor = COVERAGE_EXPANSION_MIN_SYMBOL_DIVERSITY_RECOVERY
        if recent_symbol_diversity < diversity_floor:
            return False
    if isinstance(symbol_diversity_trend, (int, float)) and symbol_diversity_trend <= -0.08:
        return False
    # Expansion should pause if bucket concentration is already elevated.
    if isinstance(recent_bucket_share, (int, float)) and recent_bucket_share > COVERAGE_EXPANSION_MAX_RECENT_BUCKET_SHARE:
        return False
    if isinstance(bucket_share_trend, (int, float)) and bucket_share_trend > COVERAGE_EXPANSION_MAX_BUCKET_SHARE_TREND:
        return False
    return True


def _throttle_http(provider="generic"):
    now = time.monotonic()
    cooldown_until = _HTTP_PROVIDER_COOLDOWN_UNTIL.get(provider)
    if isinstance(cooldown_until, (int, float)) and cooldown_until > now:
        time.sleep(cooldown_until - now)
        now = time.monotonic()
    last = _LAST_HTTP_TS.get(provider)
    if provider == "yahoo":
        min_interval = YAHOO_MIN_INTERVAL_SEC
    elif provider == "cboe":
        min_interval = CBOE_MIN_INTERVAL_SEC
    else:
        min_interval = HTTP_MIN_INTERVAL_SEC
    if last is not None:
        wait = min_interval - (now - last)
        if wait > 0:
            time.sleep(wait)
    _LAST_HTTP_TS[provider] = time.monotonic()


def _parse_retry_after_seconds(raw):
    s = str(raw or "").strip()
    if not s:
        return None
    if re.fullmatch(r"\d+(\.\d+)?", s):
        try:
            return max(0.0, float(s))
        except Exception:
            return None
    try:
        dt = parsedate_to_datetime(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = (dt.astimezone(timezone.utc) - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, float(delta))
    except Exception:
        return None


def _provider_stats_snapshot():
    providers = set(_HTTP_PROVIDER_429_COUNT.keys()) | set(_HTTP_PROVIDER_RETRY_COUNT.keys()) | set(_HTTP_PROVIDER_CONSEC_429.keys())
    out = {}
    now = time.monotonic()
    for provider in providers:
        cooldown_until = _HTTP_PROVIDER_COOLDOWN_UNTIL.get(provider)
        cooldown_remaining = 0.0
        if isinstance(cooldown_until, (int, float)):
            cooldown_remaining = max(0.0, float(cooldown_until) - now)
        out[str(provider)] = {
            "http429Count": int(_HTTP_PROVIDER_429_COUNT.get(provider) or 0),
            "retryCount": int(_HTTP_PROVIDER_RETRY_COUNT.get(provider) or 0),
            "consecutive429": int(_HTTP_PROVIDER_CONSEC_429.get(provider) or 0),
            "cooldownRemainingSec": round(float(cooldown_remaining), 2),
            "skipDuringCooldown": bool(_HTTP_PROVIDER_SKIP_DURING_COOLDOWN.get(provider)),
        }
    return out


def _json_get_with_backoff(url, timeout=20, provider="generic", headers=None):
    last_err = None
    for attempt in range(1, HTTP_RETRY_MAX + 1):
        cooldown_until = _HTTP_PROVIDER_COOLDOWN_UNTIL.get(provider)
        if (
            bool(_HTTP_PROVIDER_SKIP_DURING_COOLDOWN.get(provider))
            and isinstance(cooldown_until, (int, float))
            and cooldown_until > time.monotonic()
        ):
            remaining = max(0.0, float(cooldown_until) - time.monotonic())
            if HTTP_RETRY_LOG:
                _log_stderr(
                    "http cooldown-skip "
                    f"provider={provider} remaining={remaining:.2f}s url={_compact_http_url(url)}"
                )
            last_err = urllib.error.HTTPError(url, 429, "provider-cooldown-active", None, None)
            break
        try:
            _throttle_http(provider)
            req = urllib.request.Request(url, headers=headers or {})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                _HTTP_PROVIDER_CONSEC_429[provider] = 0
                _HTTP_PROVIDER_SKIP_DURING_COOLDOWN[provider] = False
                return json.load(r)
        except urllib.error.HTTPError as e:
            last_err = e
            if int(e.code) == 429:
                _HTTP_PROVIDER_429_COUNT[provider] = int(_HTTP_PROVIDER_429_COUNT.get(provider) or 0) + 1
            # Backoff aggressively on rate limits and temporary upstream issues.
            if e.code in (429, 500, 502, 503, 504) and attempt < HTTP_RETRY_MAX:
                wait = HTTP_BACKOFF_BASE_SEC * (2 ** (attempt - 1))
                retry_after = None
                soft_cooldown = False
                if int(e.code) == 429:
                    _HTTP_PROVIDER_CONSEC_429[provider] = int(_HTTP_PROVIDER_CONSEC_429.get(provider) or 0) + 1
                    retry_after = _parse_retry_after_seconds((e.headers or {}).get("Retry-After"))
                    if retry_after is None and int(_HTTP_PROVIDER_CONSEC_429.get(provider) or 0) >= HTTP_429_CONSECUTIVE_SOFT_COOLDOWN:
                        soft_cooldown = True
                        retry_after = HTTP_429_SOFT_COOLDOWN_SEC
                    if retry_after is not None:
                        wait = max(wait, retry_after)
                    wait = min(HTTP_429_COOLDOWN_MAX_SEC, max(wait, HTTP_429_COOLDOWN_MIN_SEC))
                    cooldown_until = time.monotonic() + wait
                    prev_until = _HTTP_PROVIDER_COOLDOWN_UNTIL.get(provider)
                    if isinstance(prev_until, (int, float)):
                        cooldown_until = max(float(prev_until), float(cooldown_until))
                    _HTTP_PROVIDER_COOLDOWN_UNTIL[provider] = cooldown_until
                    _HTTP_PROVIDER_SKIP_DURING_COOLDOWN[provider] = bool(soft_cooldown)
                else:
                    _HTTP_PROVIDER_CONSEC_429[provider] = 0
                    _HTTP_PROVIDER_SKIP_DURING_COOLDOWN[provider] = False
                _HTTP_PROVIDER_RETRY_COUNT[provider] = int(_HTTP_PROVIDER_RETRY_COUNT.get(provider) or 0) + 1
                if HTTP_RETRY_LOG:
                    retry_after_txt = f" retryAfter={retry_after:.2f}s" if isinstance(retry_after, (int, float)) else ""
                    consec_txt = f" consec429={int(_HTTP_PROVIDER_CONSEC_429.get(provider) or 0)}" if int(e.code) == 429 else ""
                    _log_stderr(
                        "http retry "
                        f"provider={provider} attempt={attempt}/{HTTP_RETRY_MAX} code={e.code} "
                        f"wait={wait:.2f}s{retry_after_txt}{consec_txt} url={_compact_http_url(url)}"
                    )
                if soft_cooldown:
                    if HTTP_RETRY_LOG:
                        _log_stderr(
                            "http cooldown "
                            f"provider={provider} cooldown={wait:.2f}s reason=repeated-429-no-retry-after "
                            f"url={_compact_http_url(url)}"
                        )
                    break
                time.sleep(wait)
                continue
            _HTTP_PROVIDER_CONSEC_429[provider] = 0
            _HTTP_PROVIDER_SKIP_DURING_COOLDOWN[provider] = False
            break
        except Exception as e:
            last_err = e
            if attempt < HTTP_RETRY_MAX:
                wait = HTTP_BACKOFF_BASE_SEC * (2 ** (attempt - 1))
                _HTTP_PROVIDER_RETRY_COUNT[provider] = int(_HTTP_PROVIDER_RETRY_COUNT.get(provider) or 0) + 1
                if HTTP_RETRY_LOG:
                    _log_stderr(
                        "http retry "
                        f"provider={provider} attempt={attempt}/{HTTP_RETRY_MAX} err={type(e).__name__} "
                        f"wait={wait:.2f}s url={_compact_http_url(url)}"
                    )
                time.sleep(wait)
                continue
            break
    raise last_err if last_err else RuntimeError("unknown HTTP failure")


def _load_yahoo_options_cache(symbol=PRIMARY_MARKET_PROXY_SYMBOL):
    try:
        if not os.path.exists(YAHOO_OPTIONS_CACHE_PATH):
            return None
        with open(YAHOO_OPTIONS_CACHE_PATH, "r", encoding="utf-8") as f:
            blob = json.load(f)
        if not isinstance(blob, dict):
            return None
        row = blob.get(symbol)
        if not isinstance(row, dict):
            return None
        ts = float(row.get("ts", 0))
        age = time.time() - ts
        if age < 0:
            return None
        return {"ageSec": age, "data": row.get("data")}
    except Exception:
        return None


def _save_yahoo_options_cache(symbol, payload):
    if not isinstance(payload, dict):
        return
    try:
        os.makedirs(os.path.dirname(YAHOO_OPTIONS_CACHE_PATH), exist_ok=True)
        blob = {}
        if os.path.exists(YAHOO_OPTIONS_CACHE_PATH):
            with open(YAHOO_OPTIONS_CACHE_PATH, "r", encoding="utf-8") as f:
                maybe = json.load(f)
                if isinstance(maybe, dict):
                    blob = maybe
        blob[symbol] = {"ts": time.time(), "data": payload}
        with open(YAHOO_OPTIONS_CACHE_PATH, "w", encoding="utf-8") as f:
            json.dump(blob, f)
    except Exception:
        return


def fetch_csv(url, timeout=3.0, allow_stale=True):
    if url in _FETCH_CACHE:
        return _FETCH_CACHE[url]
    try:
        _throttle_http("stooq")
        with urllib.request.urlopen(url, timeout=timeout) as r:
            txt = r.read().decode("utf-8", errors="ignore")
        _FETCH_CACHE[url] = txt
        return txt
    except Exception:
        if allow_stale and url in _FETCH_CACHE:
            return _FETCH_CACHE[url]
        raise


def parse_quote(sym, timeout=2.5):
    txt = fetch_csv(STOOQ_QUOTE.format(sym=sym), timeout=timeout)
    row = list(csv.DictReader(io.StringIO(txt)))[0]
    if row.get("Close") in (None, "N/D", ""):
        return None
    return {
        "date": row["Date"],
        "open": float(row["Open"]),
        "high": float(row["High"]),
        "low": float(row["Low"]),
        "close": float(row["Close"]),
        "volume": float(row["Volume"]) if row.get("Volume") not in (None, "", "N/D") else None,
    }


def parse_daily(sym, timeout=3.0):
    txt = fetch_csv(STOOQ_DAILY.format(sym=sym), timeout=timeout)
    out = []
    for r in csv.DictReader(io.StringIO(txt)):
        try:
            c = float(r["Close"])
            v = float(r["Volume"]) if r.get("Volume") not in (None, "", "N/D") else None
            out.append({"date": r["Date"], "close": c, "volume": v})
        except Exception:
            continue
    return out


def pct(a, b):
    if not b:
        return 0.0
    return (a / b - 1.0) * 100.0


def returns(series):
    rets = []
    for i in range(1, len(series)):
        if series[i - 1] > 0:
            rets.append(series[i] / series[i - 1] - 1.0)
    return rets


def corr(a, b):
    n = min(len(a), len(b))
    if n < 5:
        return None
    xa, xb = a[-n:], b[-n:]
    ma, mb = statistics.fmean(xa), statistics.fmean(xb)
    da = [x - ma for x in xa]
    db = [x - mb for x in xb]
    va = math.sqrt(sum(x * x for x in da))
    vb = math.sqrt(sum(x * x for x in db))
    if va == 0 or vb == 0:
        return None
    return sum(x * y for x, y in zip(da, db)) / (va * vb)


def load_state():
    try:
        if os.path.exists(STATE_PATH):
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
    except Exception as e:
        print(f"[heartbeat] state load warning: {_err_text(e)}", file=sys.stderr)
    return {
        "date": None,
        "alertsSent": 0,
        "prevConfidence": 52,
        "optionsBucketOffsets": options_scan_bucket_defaults(0),
        "optionsLastWatchSymbols": [],
        "optionsUniverseOffset": 0,
        "universeOffsets": universe_bucket_defaults(0),
        "universeBatchSize": 8,
        "universeBucketCursor": 0,
        "universeTimeoutStreak": 0,
        "universeBudgetPressure": 0,
        "universeBucketFailStreak": universe_bucket_defaults(0),
        "universeLastAlloc": universe_bucket_defaults(0),
        "universeStableRuns": 0,
        "universeDeepenCap": UNIVERSE_DAILY_DEEPEN_LIMIT,
        "universeBucketStarvation": universe_bucket_defaults(0.0),
    }


def save_state(state):
    os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(state, f)


def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS heartbeat_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_utc TEXT NOT NULL,
            traffic_light TEXT,
            confidence INTEGER,
            critical INTEGER,
            should_alert INTEGER,
            alerts_sent_today INTEGER,
            alert_cap INTEGER,
            options_mode TEXT,
            trigger_count INTEGER,
            payload_json TEXT NOT NULL
        )
    """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS universe_signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_ts_utc TEXT NOT NULL,
            ticker TEXT NOT NULL,
            r1 REAL,
            score INTEGER,
            bucket TEXT NOT NULL
        )
    """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS options_flow_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_utc TEXT NOT NULL,
            symbol TEXT NOT NULL,
            source TEXT NOT NULL,
            call_vol INTEGER,
            put_vol INTEGER,
            call_oi INTEGER,
            put_oi INTEGER,
            put_call_vol REAL,
            summary_json TEXT
        )
    """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS options_universe_scans (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_ts_utc TEXT NOT NULL,
            symbol TEXT NOT NULL,
            source_session_date TEXT,
            source_freshness TEXT,
            state TEXT,
            mode TEXT,
            free_score INTEGER,
            source TEXT,
            source_age_minutes REAL,
            total_vol INTEGER,
            total_oi INTEGER,
            call_vol INTEGER,
            put_vol INTEGER,
            call_oi INTEGER,
            put_oi INTEGER,
            put_call_vol REAL,
            total_premium_notional REAL,
            long_dte_total_vol INTEGER,
            long_dte_total_premium_notional REAL,
            long_dte_put_call_vol REAL,
            long_dte_put_call_premium REAL,
            anomaly_score REAL,
            bias TEXT,
            directional_confidence_pct INTEGER,
            trigger_flag INTEGER,
            significance_tier TEXT,
            largest_trade_json TEXT,
            summary_json TEXT
        )
    """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS options_contract_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_ts_utc TEXT NOT NULL,
            source_session_date TEXT,
            source_freshness TEXT,
            symbol TEXT NOT NULL,
            contract_key TEXT NOT NULL,
            contract_symbol TEXT,
            source TEXT,
            side TEXT,
            expiry_date TEXT,
            strike REAL,
            dte INTEGER,
            open_interest INTEGER,
            volume INTEGER,
            contract_price REAL,
            premium_notional REAL,
            payload_json TEXT
        )
    """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS signal_events (
            event_id TEXT PRIMARY KEY,
            ts_utc TEXT NOT NULL,
            symbol TEXT NOT NULL,
            regime TEXT,
            direction_bias TEXT,
            confidence INTEGER,
            trigger_count INTEGER,
            expected_horizon_sessions INTEGER,
            invalidation_level_json TEXT,
            trigger_family TEXT,
            reason_codes_json TEXT,
            options_state TEXT,
            options_mode TEXT,
            options_free_score INTEGER,
            signal_bucket TEXT,
            should_alert INTEGER,
            critical INTEGER,
            actionability TEXT,
            playbook_action TEXT,
            trade_decision TEXT,
            decision_reason TEXT,
            risk_constraints_json TEXT,
            payload_json TEXT
        )
    """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS trade_outcomes (
            event_id TEXT PRIMARY KEY,
            ts_utc TEXT NOT NULL,
            symbol TEXT NOT NULL,
            regime TEXT,
            signal_bucket TEXT,
            trigger_family TEXT,
            direction_bias TEXT,
            confidence INTEGER,
            expected_horizon_sessions INTEGER,
            playbook_action TEXT,
            trade_decision TEXT,
            trade_taken INTEGER DEFAULT 0,
            trade_structure TEXT,
            entry_quality TEXT,
            invalidation_hit INTEGER,
            horizon_1s_move_pct REAL,
            horizon_3s_move_pct REAL,
            directional_hit_1s INTEGER,
            directional_hit_3s INTEGER,
            opportunity_1s INTEGER,
            opportunity_3s INTEGER,
            notes TEXT,
            grade TEXT,
            updated_ts_utc TEXT
        )
    """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS options_trigger_followups (
            followup_id TEXT PRIMARY KEY,
            created_ts_utc TEXT NOT NULL,
            source_run_ts_utc TEXT NOT NULL,
            source_session_date TEXT NOT NULL,
            symbol TEXT NOT NULL,
            bias TEXT,
            anomaly_score REAL,
            direction_confidence_pct INTEGER,
            trigger_text TEXT,
            anchor_side TEXT,
            anchor_expiry_date TEXT,
            anchor_strike REAL,
            anchor_dte INTEGER,
            anchor_contract_symbol TEXT,
            anchor_contract_open_interest INTEGER,
            anchor_volume INTEGER,
            anchor_premium_notional REAL,
            baseline_total_oi INTEGER,
            baseline_call_oi INTEGER,
            baseline_put_oi INTEGER,
            baseline_long_call_oi INTEGER,
            baseline_long_put_oi INTEGER,
            baseline_anchor_call_oi INTEGER,
            baseline_anchor_put_oi INTEGER,
            baseline_anchor_side_oi INTEGER,
            status TEXT NOT NULL DEFAULT 'pending',
            check_ts_utc TEXT,
            check_session_date TEXT,
            current_total_oi INTEGER,
            current_call_oi INTEGER,
            current_put_oi INTEGER,
            current_long_call_oi INTEGER,
            current_long_put_oi INTEGER,
            current_anchor_call_oi INTEGER,
            current_anchor_put_oi INTEGER,
            current_anchor_side_oi INTEGER,
            oi_delta_anchor_side INTEGER,
            oi_delta_anchor_side_pct REAL,
            current_anchor_contract_open_interest INTEGER,
            oi_delta_anchor_contract INTEGER,
            verdict TEXT,
            verdict_score INTEGER,
            verdict_reason TEXT,
            payload_json TEXT
        )
    """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_heartbeat_runs_ts ON heartbeat_runs(ts_utc)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_universe_signals_ts ON universe_signals(run_ts_utc)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_flow_runs_ts ON options_flow_runs(ts_utc)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_universe_scans_run ON options_universe_scans(run_ts_utc)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_universe_scans_symbol_session ON options_universe_scans(symbol, source_session_date)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_universe_scans_trigger ON options_universe_scans(trigger_flag)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_contract_snapshots_run ON options_contract_snapshots(run_ts_utc)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_contract_snapshots_key_session ON options_contract_snapshots(contract_key, source_session_date)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_contract_snapshots_symbol_session ON options_contract_snapshots(symbol, source_session_date)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_signal_events_ts ON signal_events(ts_utc)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_signal_events_actionability ON signal_events(actionability)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_signal_events_symbol ON signal_events(symbol)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_trade_outcomes_ts ON trade_outcomes(ts_utc)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_followups_status ON options_trigger_followups(status)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_followups_symbol ON options_trigger_followups(symbol)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_options_followups_source_session ON options_trigger_followups(source_session_date)")
    conn.commit()
    return conn


def store_run(out):
    conn = init_db()
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO heartbeat_runs
        (ts_utc, traffic_light, confidence, critical, should_alert, alerts_sent_today, alert_cap, options_mode, trigger_count, payload_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            out.get("asOf"),
            out.get("trafficLight"),
            out.get("confidence"),
            1 if out.get("critical") else 0,
            1 if out.get("shouldAlert") else 0,
            out.get("alertsSentToday"),
            out.get("alertCap"),
            out.get("optionsMode"),
            len(out.get("triggers", [])),
            json.dumps(out),
        ),
    )
    ts = out.get("asOf")
    for row in out.get("universeLeaders", []):
        cur.execute(
            "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
            (ts, row.get("ticker"), row.get("r1"), row.get("score"), "leader"),
        )
    for row in out.get("universeLaggards", []):
        cur.execute(
            "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
            (ts, row.get("ticker"), row.get("r1"), row.get("score"), "laggard"),
        )
    for row in out.get("universeSampled", []):
        cur.execute(
            "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
            (ts, row.get("ticker"), row.get("r1"), row.get("score"), f"sample:{row.get('bucket', 'unknown')}"),
        )
    conn.commit()
    conn.close()


def backup_db():
    if not BACKUP_DB_PATH:
        return True, None
    try:
        os.makedirs(os.path.dirname(BACKUP_DB_PATH), exist_ok=True)
        if os.path.exists(DB_PATH):
            shutil.copy2(DB_PATH, BACKUP_DB_PATH)
        return True, None
    except Exception as e:
        return False, _err_text(e)


def write_latest_snapshot(out):
    try:
        os.makedirs(os.path.dirname(LATEST_SNAPSHOT_PATH), exist_ok=True)
        with open(LATEST_SNAPSHOT_PATH, "w", encoding="utf-8") as f:
            json.dump(out, f)
        return True, None
    except Exception as e:
        return False, _err_text(e)


def write_latest_error_snapshot(payload):
    try:
        os.makedirs(os.path.dirname(LATEST_ERROR_PATH), exist_ok=True)
        with open(LATEST_ERROR_PATH, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        return True, None
    except Exception as e:
        return False, _err_text(e)


def strict_data_issues(*, quotes, hist, data_errors, options_state, options_mode, options_summary):
    issues = []
    offhours_prior = _allow_offhours_prior_session(options_summary if isinstance(options_summary, dict) else None)

    for symbol in STRICT_REQUIRED_SYMBOLS:
        q = quotes.get(symbol)
        if not isinstance(q, dict) or not isinstance(q.get("close"), (int, float)):
            issues.append(f"MISSING_QUOTE:{symbol}")
        bars = len(hist.get(symbol, []) or [])
        if bars < STRICT_REQUIRED_HIST_BARS:
            issues.append(f"HISTORY_TOO_SHORT:{symbol}:{bars}<{STRICT_REQUIRED_HIST_BARS}")

    if STRICT_REQUIRE_NO_DATA_ERRORS and data_errors:
        for err in data_errors:
            issues.append(f"DATA_ERROR:{err}")

    if STRICT_REQUIRE_OPTIONS_ON_FREE:
        if options_state != "ON_FREE" and not offhours_prior:
            issues.append(f"OPTIONS_STATE_NOT_ON_FREE:{options_state}")
        if options_mode == "fallback-proxy":
            issues.append("OPTIONS_SOURCE_FALLBACK_PROXY")
        if not isinstance(options_summary, dict):
            issues.append("OPTIONS_SUMMARY_MISSING")
        else:
            if not isinstance(options_summary.get("totalVol"), (int, float)):
                issues.append("OPTIONS_TOTAL_VOL_MISSING")
            if not isinstance(options_summary.get("putCallVol"), (int, float)):
                issues.append("OPTIONS_PUTCALL_VOL_MISSING")

    return issues


def infer_trigger_family(triggers):
    families = []
    for t in triggers or []:
        tl = str(t).lower()
        if "fib" in tl:
            families.append("fib")
        elif "options" in tl:
            families.append("options")
        elif "corr break" in tl:
            families.append("correlation")
        elif "vol regime" in tl:
            families.append("volatility")
        elif "volume anomaly" in tl:
            families.append("volume")
        else:
            families.append("other")
    if not families:
        return "none"
    # Keep up to 3 unique families for compact logging.
    uniq = []
    for f in families:
        if f not in uniq:
            uniq.append(f)
        if len(uniq) >= 3:
            break
    return "+".join(uniq)


def infer_playbook_action(triggers, lead_row=None):
    bias = infer_direction_bias(triggers, lead_row=lead_row)
    if bias == "bullish":
        if isinstance(lead_row, dict) and bool(lead_row.get("longFlowGatePass")):
            return "call_debit_spread"
        return "bullish_bias_wait_confirm"
    if bias == "bearish":
        if isinstance(lead_row, dict) and bool(lead_row.get("longFlowGatePass")):
            return "put_debit_spread"
        return "bearish_bias_wait_confirm"
    return "no_trade"


def infer_direction_bias(triggers, lead_row=None):
    if isinstance(lead_row, dict):
        lead_bias = str(lead_row.get("bias") or "").strip().lower()
        if lead_bias in {"bullish", "bearish"}:
            return lead_bias

    trigger_text = " | ".join(str(x) for x in (triggers or [])).lower()
    if (
        "put volume jump" in trigger_text
        or "put-side skew" in trigger_text
        or "buyers leaned into long-dated puts" in trigger_text
    ):
        return "bearish"
    if (
        "call volume jump" in trigger_text
        or "call-side skew" in trigger_text
        or "buyers leaned into long-dated calls" in trigger_text
    ):
        return "bullish"
    return "neutral"


def build_reason_codes(triggers, options_state, data_errors, lead_row=None):
    codes = []
    lead_bias = str((lead_row or {}).get("bias") or "").strip().lower() if isinstance(lead_row, dict) else ""
    for t in triggers or []:
        tl = str(t).lower()
        if "below 50% fib" in tl:
            codes.append("FIB_BREAK_50_DOWN")
        elif "below 61.8% fib" in tl:
            codes.append("FIB_BREAK_618_DOWN")
        elif "above 23.6% fib resistance" in tl:
            codes.append("FIB_RECLAIM_236_UP")
        elif "volume anomaly" in tl:
            codes.append("VOLUME_ANOMALY")
        elif "vol regime shift" in tl:
            codes.append("VOL_REGIME_SHIFT")
        elif "corr break" in tl:
            codes.append("CORRELATION_BREAK")
        elif "unusual options activity" in tl:
            codes.append("OPTIONS_FLOW_ANOMALY")
            if "put-side skew" in tl or lead_bias == "bearish":
                codes.append("OPTIONS_FLOW_BEARISH")
            elif "call-side skew" in tl or lead_bias == "bullish":
                codes.append("OPTIONS_FLOW_BULLISH")
        else:
            codes.append("OTHER_TRIGGER")

    if options_state != "ON_FREE":
        codes.append("OPTIONS_FLOW_DEGRADED")
    if data_errors:
        codes.append("DATA_QUALITY_WARN")

    uniq = []
    for code in codes:
        if code not in uniq:
            uniq.append(code)
    return uniq


def infer_signal_bucket(options_state, reason_codes):
    has_options_signal = any(code.startswith("OPTIONS_") and code != "OPTIONS_FLOW_DEGRADED" for code in reason_codes or [])
    if options_state == "ON_FREE" and has_options_signal:
        return "options_enhanced"
    return "price_volume_only"


def derive_expected_horizon_sessions(trigger_family):
    families = set((trigger_family or "none").split("+"))
    if "volatility" in families or "volume" in families or "fib" in families:
        return 1
    if "options" in families or "correlation" in families:
        return 3
    return 2


def is_single_options_actionable_candidate(row, confidence, thresholds=None):
    if not isinstance(row, dict) or not row.get("trigger"):
        return False
    score_min = float(OPTIONS_SINGLE_ACTIONABLE_SCORE_MIN)
    direction_min = int(OPTIONS_SINGLE_ACTIONABLE_DIRECTION_CONFIDENCE_MIN)
    confidence_min = int(OPTIONS_SINGLE_ACTIONABLE_CONFIDENCE_MIN)
    required_tiers = {"high", "extreme"}
    if isinstance(thresholds, dict):
        score_min = float(thresholds.get("scoreMin") or score_min)
        direction_min = int(thresholds.get("directionConfidenceMin") or direction_min)
        confidence_min = int(thresholds.get("confidenceMin") or confidence_min)
        required_tiers = {
            str(x).strip().lower()
            for x in (thresholds.get("requiredSignificanceTiers") or list(required_tiers))
            if str(x).strip()
        } or required_tiers
    candidate_state = str(row.get("state") or "OFF")
    if candidate_state != "ON_FREE" and not bool(row.get("offhoursPriorSessionAllowed")):
        return False
    if not bool(row.get("longFlowGatePass")):
        return False
    if _to_float(row.get("anomalyScore")) < score_min:
        return False
    if int(row.get("directionalConfidencePct") or 0) < direction_min:
        return False
    if int(confidence or 0) < confidence_min:
        return False
    if str(row.get("significanceTier") or "").lower() not in required_tiers:
        return False
    directional = row.get("directionalEvidence") if isinstance(row.get("directionalEvidence"), dict) else {}
    supporting = directional.get("supporting") if isinstance(directional.get("supporting"), list) else []
    contradicting = directional.get("contradicting") if isinstance(directional.get("contradicting"), list) else []
    if supporting and len(supporting) <= len(contradicting):
        return False
    freshness = str(row.get("sourceFreshness") or "").lower()
    if freshness == "stale" and not bool(row.get("offhoursPriorSessionAllowed")):
        return False
    return True


def is_critical_options_candidate(row, confidence, recommendation_thresholds=None):
    if not is_single_options_actionable_candidate(row, confidence, thresholds=recommendation_thresholds):
        return False
    if not isinstance(row, dict):
        return False
    if str(row.get("significanceTier") or "").lower() != "extreme":
        return False
    if _to_float(row.get("anomalyScore")) < float(max(float(OPTIONS_CRITICAL_SCORE_MIN), float((recommendation_thresholds or {}).get("scoreMin") or OPTIONS_SINGLE_ACTIONABLE_SCORE_MIN))):
        return False
    if int(row.get("directionalConfidencePct") or 0) < int(max(int(OPTIONS_CRITICAL_DIRECTION_CONFIDENCE_MIN), int((recommendation_thresholds or {}).get("directionConfidenceMin") or OPTIONS_SINGLE_ACTIONABLE_DIRECTION_CONFIDENCE_MIN))):
        return False
    long_premium = _to_float(row.get("longDteTotalPremiumNotional")) or 0.0
    if long_premium < float(OPTIONS_CRITICAL_PREMIUM_MIN):
        return False
    return True


def derive_invalidation_level(triggers, focus_symbol, focus_quote, lead_row=None):
    symbol = str(((lead_row or {}).get("symbol")) or focus_symbol or PRIMARY_MARKET_PROXY_SYMBOL).upper()
    ref_price = None
    if isinstance(focus_quote, dict) and isinstance(focus_quote.get("close"), (int, float)):
        ref_price = float(focus_quote.get("close"))
    elif isinstance(lead_row, dict) and isinstance(lead_row.get("spot"), (int, float)):
        ref_price = float(lead_row.get("spot"))
    if not isinstance(ref_price, float) or ref_price <= 0:
        return None
    bias = infer_direction_bias(triggers, lead_row=lead_row)
    if bias == "bearish":
        return {
            "symbol": symbol,
            "rule": "close_above",
            "price": round(ref_price * 1.015, 2),
            "note": "Bearish setup invalidates on a 1.5% adverse close above the reference spot.",
        }
    if bias == "bullish":
        return {
            "symbol": symbol,
            "rule": "close_below",
            "price": round(ref_price * 0.985, 2),
            "note": "Bullish setup invalidates on a 1.5% adverse close below the reference spot.",
        }
    return {
        "symbol": symbol,
        "rule": "close_below",
        "price": round(ref_price * 0.985, 2),
        "note": "Default 1.5% adverse-close invalidation proxy",
    }


def current_actionable_signal_load(symbol=PRIMARY_MARKET_PROXY_SYMBOL, lookback_hours=RISK_LOOKBACK_HOURS):
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=max(1, int(lookback_hours)))).isoformat()
    out = {
        "lookbackHours": int(max(1, int(lookback_hours))),
        "actionableSignals": 0,
        "symbolActionableSignals": 0,
    }
    try:
        conn = init_db()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT
                COUNT(*),
                SUM(CASE WHEN symbol = ? THEN 1 ELSE 0 END)
            FROM signal_events
            WHERE ts_utc >= ?
              AND actionability = 'actionable'
            """,
            (symbol, cutoff),
        )
        row = cur.fetchone()
        conn.close()
        if row:
            out["actionableSignals"] = int(row[0] or 0)
            out["symbolActionableSignals"] = int(row[1] or 0)
    except Exception:
        pass
    return out


def build_risk_guardrails(
    *,
    should_alert,
    critical,
    confidence,
    trigger_count,
    options_state,
    trigger_family,
    data_error_count,
    risk_load,
    recommendation_ready=False,
    single_trigger_options_actionable=False,
):
    constraints = {
        "executionMode": EXECUTION_MODE,
        "humanExecutionOnly": True,
        "maxDailyLossPct": RISK_MAX_DAILY_LOSS_PCT,
        "maxConcurrentActionableSignals": RISK_MAX_CONCURRENT_ACTIONABLE,
        "maxActionablePerInstrument": RISK_MAX_SYMBOL_ACTIONABLE,
        "minConfidenceForActionable": RISK_MIN_CONFIDENCE_ACTIONABLE,
        "minTriggerCountForActionable": RISK_MIN_TRIGGER_COUNT_ACTIONABLE,
        "singleTriggerOptionsActionable": bool(single_trigger_options_actionable),
        "recommendationReady": bool(recommendation_ready),
        "maxDataErrorsForActionable": RISK_MAX_DATA_ERRORS_ACTIONABLE,
        "lookbackHours": int(risk_load.get("lookbackHours") or RISK_LOOKBACK_HOURS),
    }

    no_trade_reasons = []
    if not should_alert and not critical:
        no_trade_reasons.append("ALERT_GATE_BLOCKED")
    if int(confidence or 0) < RISK_MIN_CONFIDENCE_ACTIONABLE:
        no_trade_reasons.append("LOW_CONFIDENCE")
    if (
        int(trigger_count or 0) < RISK_MIN_TRIGGER_COUNT_ACTIONABLE
        and not critical
        and not bool(single_trigger_options_actionable)
    ):
        no_trade_reasons.append("TRIGGER_SUPPORT_INSUFFICIENT")
    if int(data_error_count or 0) > RISK_MAX_DATA_ERRORS_ACTIONABLE:
        no_trade_reasons.append("DATA_QUALITY_TOO_WEAK")
    if "options" in str(trigger_family or "") and options_state != "ON_FREE":
        no_trade_reasons.append("OPTIONS_NOT_TRADABLE_QUALITY")
    if "options" in str(trigger_family or "") and not bool(recommendation_ready):
        no_trade_reasons.append("RECOMMENDATION_BAR_NOT_CLEARED")
    if int(risk_load.get("actionableSignals") or 0) >= RISK_MAX_CONCURRENT_ACTIONABLE:
        no_trade_reasons.append("MAX_CONCURRENT_ACTIONABLE_REACHED")
    if int(risk_load.get("symbolActionableSignals") or 0) >= RISK_MAX_SYMBOL_ACTIONABLE:
        no_trade_reasons.append("MAX_SYMBOL_ACTIONABLE_REACHED")

    actionability = "actionable" if should_alert and not no_trade_reasons else "no_trade"
    decision = "WATCHLIST_ALERT" if actionability == "actionable" else "NO_TRADE"
    if decision == "WATCHLIST_ALERT":
        if bool(single_trigger_options_actionable):
            decision_reason = "Single high-quality options trigger passed elevated actionability gate"
        else:
            decision_reason = "Meets confidence/trigger/risk constraints for human review"
    else:
        decision_reason = "; ".join(no_trade_reasons) if no_trade_reasons else "No-trade policy gate"

    return {
        "decision": decision,
        "actionability": actionability,
        "decisionReason": decision_reason,
        "noTradeReasons": no_trade_reasons,
        "constraints": constraints,
        "runtime": risk_load,
    }


def append_alert_outcome_stub(out):
    if not out.get("shouldAlert"):
        return True
    try:
        os.makedirs(os.path.dirname(ALERT_OUTCOME_LOG_PATH), exist_ok=True)
        exists = os.path.exists(ALERT_OUTCOME_LOG_PATH)
        fieldnames = [
            "timestamp_ct", "alert_id", "symbol", "trigger_family", "regime", "direction_bias",
            "confidence", "playbook_action", "horizon_1s_move_pct", "horizon_3s_move_pct",
            "directional_hit_1s", "directional_hit_3s", "trade_taken", "trade_structure",
            "entry_quality", "notes", "grade"
        ]
        local_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        triggers = out.get("triggers", [])
        direction_bias = out.get("directionBias") or infer_direction_bias(triggers)
        focus_symbol = str(out.get("focusSymbol") or out.get("optionsPrimarySymbol") or PRIMARY_MARKET_PROXY_SYMBOL).upper()

        row = {
            "timestamp_ct": local_ts,
            "alert_id": out.get("eventId") or out.get("asOf"),
            "symbol": focus_symbol,
            "trigger_family": infer_trigger_family(triggers),
            "regime": out.get("trafficLight", "Neutral"),
            "direction_bias": direction_bias,
            "confidence": out.get("confidence"),
            "playbook_action": infer_playbook_action(triggers),
            "horizon_1s_move_pct": "",
            "horizon_3s_move_pct": "",
            "directional_hit_1s": "",
            "directional_hit_3s": "",
            "trade_taken": "",
            "trade_structure": "",
            "entry_quality": "",
            "notes": "auto-log heartbeat alert",
            "grade": "",
        }

        with open(ALERT_OUTCOME_LOG_PATH, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            if not exists:
                w.writeheader()
            w.writerow(row)
        return True
    except Exception:
        return False


def store_signal_event_and_outcome_stub(out):
    event_id = out.get("eventId")
    if not event_id:
        return False
    try:
        conn = init_db()
        cur = conn.cursor()
        rg = out.get("riskGuardrails") or {}
        constraints = rg.get("constraints") or {}
        invalidation = out.get("invalidationLevel")
        reason_codes = out.get("reasonCodes") or []
        focus_symbol = str(out.get("focusSymbol") or out.get("optionsPrimarySymbol") or PRIMARY_MARKET_PROXY_SYMBOL).upper()
        cur.execute(
            """
            INSERT OR REPLACE INTO signal_events (
                event_id, ts_utc, symbol, regime, direction_bias, confidence, trigger_count,
                expected_horizon_sessions, invalidation_level_json, trigger_family, reason_codes_json,
                options_state, options_mode, options_free_score, signal_bucket, should_alert, critical,
                actionability, playbook_action, trade_decision, decision_reason, risk_constraints_json, payload_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                out.get("asOf"),
                focus_symbol,
                out.get("trafficLight"),
                out.get("directionBias"),
                out.get("confidence"),
                len(out.get("triggers", [])),
                out.get("expectedHorizonSessions"),
                json.dumps(invalidation) if invalidation is not None else None,
                out.get("triggerFamily"),
                json.dumps(reason_codes),
                out.get("optionsState"),
                out.get("optionsMode"),
                out.get("optionsFreeScore"),
                out.get("signalBucket"),
                1 if out.get("shouldAlert") else 0,
                1 if out.get("critical") else 0,
                rg.get("actionability"),
                out.get("playbookAction"),
                rg.get("decision"),
                rg.get("decisionReason"),
                json.dumps(constraints),
                json.dumps(out),
            ),
        )
        if out.get("shouldAlert"):
            now_utc = datetime.now(timezone.utc).isoformat()
            trade_structure = out.get("playbookAction") or infer_playbook_action(out.get("triggers", []))
            rg = out.get("riskGuardrails") or {}
            actionability = str(rg.get("actionability") or out.get("actionability") or "no_trade")
            confidence = int(out.get("confidence") or 0)
            if actionability == "actionable" and confidence >= 70:
                entry_quality = "high"
            elif actionability == "actionable" and confidence >= 60:
                entry_quality = "medium"
            elif actionability == "actionable":
                entry_quality = "guarded"
            else:
                entry_quality = "watchlist"
            cur.execute(
                """
                INSERT OR IGNORE INTO trade_outcomes (
                    event_id, ts_utc, symbol, regime, signal_bucket, trigger_family, direction_bias,
                    confidence, expected_horizon_sessions, playbook_action, trade_decision,
                    trade_taken, trade_structure, entry_quality, notes, updated_ts_utc
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    out.get("asOf"),
                    focus_symbol,
                    out.get("trafficLight"),
                    out.get("signalBucket"),
                    out.get("triggerFamily"),
                    out.get("directionBias"),
                    out.get("confidence"),
                    out.get("expectedHorizonSessions"),
                    out.get("playbookAction"),
                    rg.get("decision"),
                    0,
                    trade_structure,
                    entry_quality,
                    "auto-created outcome stub; outcome labeling runs automatically on later heartbeats",
                    now_utc,
                ),
            )
        conn.commit()
        conn.close()
        return True
    except Exception:
        return False


def _parse_iso_dt(raw):
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _parse_iso_date(raw):
    if not raw:
        return None
    try:
        return datetime.strptime(str(raw), "%Y-%m-%d").date()
    except Exception:
        return None


def _daily_entry_index(rows, event_dt):
    if not isinstance(rows, list) or not rows or event_dt is None:
        return None
    event_date = event_dt.date()
    if ZoneInfo is not None:
        event_local = event_dt.astimezone(ZoneInfo("America/New_York"))
    else:
        event_local = event_dt
    after_close = (event_local.hour, event_local.minute) >= (16, 0)
    for idx, row in enumerate(rows):
        row_date = _parse_iso_date((row or {}).get("date"))
        if row_date is None:
            continue
        if after_close:
            if row_date >= event_date:
                return idx
        else:
            if row_date > event_date:
                return idx
    return None


def _label_move_pct(entry_close, exit_close):
    if not isinstance(entry_close, (int, float)) or not isinstance(exit_close, (int, float)) or float(entry_close) == 0.0:
        return None
    return ((float(exit_close) / float(entry_close)) - 1.0) * 100.0


def _label_direction_hit(direction_bias, move_pct):
    if move_pct is None:
        return None
    b = str(direction_bias or "").strip().lower()
    if b == "bullish":
        return 1 if float(move_pct) > 0 else 0
    if b == "bearish":
        return 1 if float(move_pct) < 0 else 0
    return None


def _label_opportunity(move_pct, threshold_pct):
    if move_pct is None:
        return None
    return 1 if abs(float(move_pct)) >= float(threshold_pct) else 0


def _derive_outcome_grade(d1_hit, d3_hit, opp1, opp3):
    hits = [int(v) for v in (d1_hit, d3_hit) if v in (0, 1)]
    if not hits:
        return None
    hit_count = sum(hits)
    strong_follow_through = opp1 == 1 or opp3 == 1
    if hit_count == len(hits):
        if len(hits) >= 2 and strong_follow_through:
            return "A"
        return "B"
    if hit_count >= 1:
        return "C"
    return "D"


def _derive_entry_quality(actionability, confidence):
    actionability = str(actionability or "no_trade")
    conf = int(confidence or 0)
    if actionability != "actionable":
        return "watchlist"
    if conf >= 70:
        return "high"
    if conf >= 60:
        return "medium"
    return "guarded"


def is_strict_signal_row(row):
    if not isinstance(row, dict):
        return False
    if int(row.get("trigger_count", 0) or 0) >= 1:
        return True
    if int(row.get("critical", 0) or 0) == 1:
        return True
    return bool(row.get("singleTriggerOptionsActionable"))


def run_trade_outcome_labeling(max_rows=TRADE_OUTCOME_LABEL_MAX_ROWS, strict=False, now_utc=None):
    now_utc = now_utc if isinstance(now_utc, datetime) else datetime.now(timezone.utc)
    payload = {
        "status": "ok",
        "asOf": now_utc.isoformat(),
        "dbPath": DB_PATH,
        "strictMode": bool(strict),
        "maxRows": int(max_rows),
        "checkedRows": 0,
        "updatedRows": 0,
        "scoredRows": 0,
        "skippedRows": 0,
        "errors": [],
    }

    if not os.path.exists(DB_PATH):
        payload["status"] = "missing-db"
        return payload

    conn = None
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('signal_events', 'trade_outcomes')")
        names = {row["name"] for row in cur.fetchall()}
        if "signal_events" not in names or "trade_outcomes" not in names:
            payload["status"] = "missing-schema"
            payload["requiredTables"] = ["signal_events", "trade_outcomes"]
            return payload

        cur.execute(
            """
            SELECT
                o.event_id,
                e.ts_utc,
                e.symbol,
                e.direction_bias,
                e.actionability,
                e.confidence,
                e.playbook_action,
                o.directional_hit_1s,
                o.directional_hit_3s,
                o.horizon_1s_move_pct,
                o.horizon_3s_move_pct,
                o.opportunity_1s,
                o.opportunity_3s,
                o.trade_structure,
                o.entry_quality,
                o.grade,
                o.notes
            FROM trade_outcomes o
            JOIN signal_events e ON e.event_id = o.event_id
            WHERE (
                o.directional_hit_1s IS NULL OR
                o.directional_hit_3s IS NULL OR
                o.horizon_1s_move_pct IS NULL OR
                o.horizon_3s_move_pct IS NULL OR
                o.opportunity_1s IS NULL OR
                o.opportunity_3s IS NULL OR
                o.trade_structure IS NULL OR TRIM(o.trade_structure) = '' OR
                o.entry_quality IS NULL OR TRIM(o.entry_quality) = '' OR
                o.grade IS NULL OR TRIM(o.grade) = ''
            )
            ORDER BY e.ts_utc ASC
            LIMIT ?
            """,
            (int(max(1, max_rows)),),
        )
        rows = cur.fetchall()
        payload["checkedRows"] = len(rows)
        if not rows:
            payload["status"] = "no-pending"
            return payload

        daily_cache = {}
        fetch_errors = {}
        label_stamp = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

        for row in rows:
            symbol = str(row["symbol"] or "").strip().upper()
            event_id = row["event_id"]
            try:
                if not symbol:
                    raise ValueError("missing symbol")
                event_dt = _parse_iso_dt(row["ts_utc"])
                if event_dt is None:
                    raise ValueError(f"invalid ts_utc:{row['ts_utc']}")
                if symbol in fetch_errors:
                    raise RuntimeError(fetch_errors[symbol])
                if symbol not in daily_cache:
                    stooq_symbol = resolve_stooq_symbol(symbol)
                    if not stooq_symbol:
                        raise ValueError(f"unsupported symbol mapping:{symbol}")
                    daily_cache[symbol] = parse_daily(stooq_symbol, timeout=3.0)
                daily = daily_cache[symbol]
                if not daily:
                    raise RuntimeError(f"no daily rows:{symbol}")
                entry_idx = _daily_entry_index(daily, event_dt)
                if entry_idx is None or entry_idx >= len(daily):
                    payload["skippedRows"] += 1
                    continue

                entry_close = daily[entry_idx]["close"]
                h1_move = row["horizon_1s_move_pct"]
                h3_move = row["horizon_3s_move_pct"]
                d1_hit = row["directional_hit_1s"]
                d3_hit = row["directional_hit_3s"]
                opp1 = row["opportunity_1s"]
                opp3 = row["opportunity_3s"]

                if (entry_idx + 1) < len(daily):
                    h1_move = _label_move_pct(entry_close, daily[entry_idx + 1]["close"])
                    d1_hit = _label_direction_hit(row["direction_bias"], h1_move)
                    opp1 = _label_opportunity(h1_move, TRADE_OUTCOME_OPPORTUNITY_1S_PCT)
                if (entry_idx + 3) < len(daily):
                    h3_move = _label_move_pct(entry_close, daily[entry_idx + 3]["close"])
                    d3_hit = _label_direction_hit(row["direction_bias"], h3_move)
                    opp3 = _label_opportunity(h3_move, TRADE_OUTCOME_OPPORTUNITY_3S_PCT)

                trade_structure = (row["trade_structure"] or "").strip() or (row["playbook_action"] or "").strip() or "watchlist"
                entry_quality = (row["entry_quality"] or "").strip() or _derive_entry_quality(row["actionability"], row["confidence"])
                grade = _derive_outcome_grade(d1_hit, d3_hit, opp1, opp3) or ((row["grade"] or "").strip().upper() or None)
                if grade in {"A", "B", "C", "D"}:
                    payload["scoredRows"] += 1

                prior_notes = str(row["notes"] or "").strip()
                label_note = f"auto-label:{label_stamp}"
                notes = prior_notes if label_note in prior_notes else f"{prior_notes}; {label_note}".strip("; ").strip()

                cur.execute(
                    """
                    UPDATE trade_outcomes
                    SET
                        horizon_1s_move_pct = ?,
                        horizon_3s_move_pct = ?,
                        directional_hit_1s = ?,
                        directional_hit_3s = ?,
                        opportunity_1s = ?,
                        opportunity_3s = ?,
                        trade_structure = ?,
                        entry_quality = ?,
                        grade = ?,
                        notes = ?,
                        updated_ts_utc = ?
                    WHERE event_id = ?
                    """,
                    (
                        h1_move,
                        h3_move,
                        d1_hit,
                        d3_hit,
                        opp1,
                        opp3,
                        trade_structure,
                        entry_quality,
                        grade,
                        notes,
                        now_utc.isoformat(),
                        event_id,
                    ),
                )
                payload["updatedRows"] += 1
            except Exception as e:
                err = _err_text(e)
                payload["errors"].append({"eventId": event_id, "symbol": symbol or None, "error": err})
                fetch_errors[symbol] = err

        if payload["errors"] and strict:
            conn.rollback()
            payload["status"] = "error"
            payload["note"] = "Strict trade-outcome labeling rolled back partial updates."
            return payload

        conn.commit()
        return payload
    except Exception as e:
        payload["status"] = "error"
        payload["fatalError"] = _err_text(e)
        return payload
    finally:
        if conn is not None:
            conn.close()


def load_scorecard_summary(
    lookback_days=SCORECARD_LOOKBACK_DAYS,
    actionable_only=SCORECARD_ACTIONABLE_ONLY,
    now_utc=None,
):
    out = {
        "status": "ok",
        "lookbackDays": int(max(1, lookback_days)),
        "actionableOnly": bool(actionable_only),
        "signalsInWindow": 0,
        "signals": 0,
        "actionable": 0,
        "actionableRate": None,
        "labeled1s": 0,
        "labeled3s": 0,
        "directionalHitRate1s": None,
        "directionalHitRate3s": None,
        "avgMovePct1s": None,
        "avgMovePct3s": None,
        "gradeCounts": {},
    }
    if not os.path.exists(DB_PATH):
        out["status"] = "missing-db"
        return out
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('signal_events', 'trade_outcomes')")
        names = {row["name"] for row in cur.fetchall()}
        if "signal_events" not in names or "trade_outcomes" not in names:
            out["status"] = "missing-schema"
            return out
        anchor = now_utc if isinstance(now_utc, datetime) else datetime.now(timezone.utc)
        if anchor.tzinfo is None:
            anchor = anchor.replace(tzinfo=timezone.utc)
        start_ts = (anchor.astimezone(timezone.utc) - timedelta(days=int(max(1, lookback_days)))).isoformat()
        cur.execute(
            """
            SELECT
                e.actionability,
                o.directional_hit_1s,
                o.directional_hit_3s,
                o.horizon_1s_move_pct,
                o.horizon_3s_move_pct,
                o.grade
            FROM signal_events e
            LEFT JOIN trade_outcomes o ON o.event_id = e.event_id
            WHERE e.ts_utc >= ?
            ORDER BY e.ts_utc ASC
            """,
            (start_ts,),
        )
        rows = cur.fetchall()
        out["signalsInWindow"] = len(rows)
        if not rows:
            out["status"] = "no-signals"
            return out
        eligible_rows = []
        for row in rows:
            if bool(actionable_only) and str(row["actionability"] or "") != "actionable":
                continue
            eligible_rows.append(row)

        out["signals"] = len(eligible_rows)
        if not eligible_rows:
            out["status"] = "no-actionable-signals" if actionable_only else "no-signals"
            return out

        hit1 = 0
        hit3 = 0
        grade_counts = {}
        move1 = []
        move3 = []
        for row in eligible_rows:
            if str(row["actionability"] or "") == "actionable":
                out["actionable"] += 1
            if row["directional_hit_1s"] in (0, 1):
                out["labeled1s"] += 1
                hit1 += int(row["directional_hit_1s"])
            if row["directional_hit_3s"] in (0, 1):
                out["labeled3s"] += 1
                hit3 += int(row["directional_hit_3s"])
            if isinstance(row["horizon_1s_move_pct"], (int, float)):
                move1.append(float(row["horizon_1s_move_pct"]))
            if isinstance(row["horizon_3s_move_pct"], (int, float)):
                move3.append(float(row["horizon_3s_move_pct"]))
            grade = str(row["grade"] or "").strip().upper()
            if grade in {"A", "B", "C", "D"}:
                grade_counts[grade] = int(grade_counts.get(grade, 0)) + 1

        if out["signals"]:
            if bool(actionable_only):
                out["actionableRate"] = 1.0
            else:
                out["actionableRate"] = round(out["actionable"] / float(out["signals"]), 3)
        out["directionalHitRate1s"] = round(hit1 / float(out["labeled1s"]), 3) if out["labeled1s"] else None
        out["directionalHitRate3s"] = round(hit3 / float(out["labeled3s"]), 3) if out["labeled3s"] else None
        out["avgMovePct1s"] = round(sum(move1) / len(move1), 4) if move1 else None
        out["avgMovePct3s"] = round(sum(move3) / len(move3), 4) if move3 else None
        out["gradeCounts"] = dict(sorted(grade_counts.items()))
        return out
    except Exception as e:
        out["status"] = "error"
        out["error"] = _err_text(e)
        return out
    finally:
        if conn is not None:
            conn.close()


def derive_options_recommendation_thresholds(scorecard_summary):
    out = {
        "status": "base",
        "scorecardActionableOnly": bool((scorecard_summary or {}).get("actionableOnly", SCORECARD_ACTIONABLE_ONLY)),
        "scoreMin": round(float(OPTIONS_SINGLE_ACTIONABLE_SCORE_MIN), 2),
        "directionConfidenceMin": int(OPTIONS_SINGLE_ACTIONABLE_DIRECTION_CONFIDENCE_MIN),
        "confidenceMin": int(OPTIONS_SINGLE_ACTIONABLE_CONFIDENCE_MIN),
        "requiredSignificanceTiers": ["high", "extreme"],
        "sampleSize1s": int((scorecard_summary or {}).get("labeled1s") or 0),
        "sampleSize3s": int((scorecard_summary or {}).get("labeled3s") or 0),
        "hitRate1s": scorecard_summary.get("directionalHitRate1s") if isinstance(scorecard_summary, dict) else None,
        "hitRate3s": scorecard_summary.get("directionalHitRate3s") if isinstance(scorecard_summary, dict) else None,
        "note": "Base paper-trade bar is active.",
    }
    if not isinstance(scorecard_summary, dict) or str(scorecard_summary.get("status")) != "ok":
        out["status"] = "unavailable"
        out["note"] = "Scorecard unavailable; using base paper-trade bar."
        return out
    if not bool(scorecard_summary.get("actionableOnly")):
        out["status"] = "scope-mismatch"
        out["note"] = "Scorecard was not scoped to actionable setups; using base paper-trade bar."
        return out

    labeled1 = int(scorecard_summary.get("labeled1s") or 0)
    if labeled1 < SCORECARD_RETUNE_MIN_SAMPLE:
        out["status"] = "insufficient-sample"
        out["note"] = f"Only {labeled1} actionable T+1 setup(s) are labeled; paper-trade bar stays at base."
        return out

    hit1 = _to_float(scorecard_summary.get("directionalHitRate1s"))
    hit3 = _to_float(scorecard_summary.get("directionalHitRate3s"))
    grade_counts = scorecard_summary.get("gradeCounts") if isinstance(scorecard_summary.get("gradeCounts"), dict) else {}
    graded_total = sum(int(grade_counts.get(k) or 0) for k in ("A", "B", "C", "D"))
    d_share = (int(grade_counts.get("D") or 0) / float(graded_total)) if graded_total else 0.0
    c_or_worse_share = (
        (int(grade_counts.get("C") or 0) + int(grade_counts.get("D") or 0)) / float(graded_total)
        if graded_total
        else 0.0
    )

    if (
        (isinstance(hit1, float) and hit1 < 0.40)
        or (isinstance(hit3, float) and hit3 < 0.25)
        or d_share >= 0.45
    ):
        out["status"] = "tightened-hard"
        out["scoreMin"] = round(float(out["scoreMin"]) + 10.0, 2)
        out["directionConfidenceMin"] = int(out["directionConfidenceMin"]) + 8
        out["confidenceMin"] = int(out["confidenceMin"]) + 6
        out["requiredSignificanceTiers"] = ["extreme"]
        out["note"] = "Recent actionable outcomes are weak, so the paper-trade bar was tightened hard."
        return out

    if (
        (isinstance(hit1, float) and hit1 < 0.50)
        or (isinstance(hit3, float) and hit3 < 0.35)
        or d_share >= 0.35
        or c_or_worse_share >= 0.60
    ):
        out["status"] = "tightened-moderate"
        out["scoreMin"] = round(float(out["scoreMin"]) + 6.0, 2)
        out["directionConfidenceMin"] = int(out["directionConfidenceMin"]) + 5
        out["confidenceMin"] = int(out["confidenceMin"]) + 4
        out["note"] = "Recent actionable outcomes are mixed, so the paper-trade bar was tightened."
        return out

    out["note"] = "Recent actionable outcomes support keeping the base paper-trade bar."
    return out


def _nearest_atm_iv(calls, puts, spot):
    if not isinstance(spot, (int, float)) or spot <= 0:
        return None
    band = max(0.15, spot * 0.02)
    ivs = []
    for row in (calls or []) + (puts or []):
        strike = row.get("strike")
        iv = row.get("impliedVolatility")
        if not isinstance(strike, (int, float)) or not isinstance(iv, (int, float)):
            continue
        if abs(float(strike) - float(spot)) <= band and iv > 0:
            ivs.append(float(iv))
    if not ivs:
        return None
    return float(statistics.fmean(ivs))


def _yahoo_chain_totals(calls, puts):
    call_vol = put_vol = call_oi = put_oi = 0
    call_prem = put_prem = 0.0

    for row in calls or []:
        vol = _to_int(row.get("volume"))
        oi = _to_int(row.get("openInterest"))
        px = _estimate_option_contract_price(
            last_price=row.get("lastPrice"),
            bid=row.get("bid"),
            ask=row.get("ask"),
            mark=row.get("mark"),
        )
        call_vol += vol
        call_oi += oi
        call_prem += _estimate_contract_premium_notional(vol, px)

    for row in puts or []:
        vol = _to_int(row.get("volume"))
        oi = _to_int(row.get("openInterest"))
        px = _estimate_option_contract_price(
            last_price=row.get("lastPrice"),
            bid=row.get("bid"),
            ask=row.get("ask"),
            mark=row.get("mark"),
        )
        put_vol += vol
        put_oi += oi
        put_prem += _estimate_contract_premium_notional(vol, px)

    total_oi = call_oi + put_oi
    oi_skew = ((put_oi - call_oi) / total_oi) if total_oi else None
    total_prem = float(call_prem + put_prem)
    return {
        "callVol": int(call_vol),
        "putVol": int(put_vol),
        "callOI": int(call_oi),
        "putOI": int(put_oi),
        "putCallVol": (put_vol / call_vol) if call_vol else None,
        "callPremiumNotional": round(float(call_prem), 2),
        "putPremiumNotional": round(float(put_prem), 2),
        "putCallPremium": (float(put_prem) / float(call_prem)) if call_prem > 0 else None,
        "totalPremiumNotional": round(total_prem, 2),
        "oiSkew": oi_skew,
    }


def _to_float(v):
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        s = v.replace(",", "").replace("$", "").strip()
        if s in ("", "--", "N/A", "None"):
            return None
        try:
            return float(s)
        except Exception:
            return None
    return None


def _to_int(v):
    fv = _to_float(v)
    if fv is None:
        return 0
    return int(fv)


def _estimate_option_contract_price(*, last_price=None, bid=None, ask=None, mark=None):
    last_v = _to_float(last_price)
    bid_v = _to_float(bid)
    ask_v = _to_float(ask)
    mark_v = _to_float(mark)
    if isinstance(bid_v, (int, float)) and isinstance(ask_v, (int, float)) and bid_v > 0 and ask_v > 0:
        return float((bid_v + ask_v) / 2.0)
    for candidate in (last_v, mark_v, ask_v, bid_v):
        if isinstance(candidate, (int, float)) and candidate > 0:
            return float(candidate)
    return None


def _estimate_contract_premium_notional(volume, contract_price):
    vol = _to_int(volume)
    px = _to_float(contract_price)
    if vol <= 0 or not isinstance(px, (int, float)) or px <= 0:
        return 0.0
    return float(vol * px * OPTIONS_CONTRACT_MULTIPLIER)


def _fmt_usd_compact(v):
    val = _to_float(v)
    if not isinstance(val, (int, float)) or val <= 0:
        return "$0"
    abs_v = abs(float(val))
    if abs_v >= 1_000_000_000:
        return f"${abs_v / 1_000_000_000:.2f}B"
    if abs_v >= 1_000_000:
        return f"${abs_v / 1_000_000:.2f}M"
    if abs_v >= 1_000:
        return f"${abs_v / 1_000:.1f}K"
    return f"${abs_v:.0f}"


def _options_significance_tier(*, long_total_vol, long_premium_notional):
    vol = int(long_total_vol or 0)
    prem = _to_float(long_premium_notional) or 0.0
    score = 0.0
    if vol > 0:
        score += min(2.4, math.log10(max(1, vol)) - 3.6)
    if prem > 0:
        score += min(2.4, math.log10(max(1.0, prem)) - 6.2)
    if score >= 2.7:
        return "extreme"
    if score >= 1.8:
        return "high"
    if score >= 1.0:
        return "medium"
    return "low"


def _normalize_option_side(side):
    token = str(side or "").strip().upper()
    if token in {"C", "CALL"}:
        return "CALL"
    if token in {"P", "PUT"}:
        return "PUT"
    return None


def _build_contract_key(symbol, expiry_date, side, strike):
    sym = str(symbol or "").strip().upper()
    expiry_key = _coerce_iso_date(expiry_date)
    side_norm = _normalize_option_side(side)
    strike_txt = _normalize_strike_token(strike)
    if not sym or not expiry_key or not side_norm or not strike_txt:
        return None
    return f"{sym}|{expiry_key}|{side_norm}|{strike_txt}"


def _build_long_dte_trade_candidate(
    *,
    symbol=None,
    source,
    expiry,
    expiry_label=None,
    side=None,
    strike=None,
    volume=None,
    contract_price=None,
    contract_open_interest=None,
    asof_utc=None,
    contract_symbol=None,
):
    side_norm = _normalize_option_side(side)
    if side_norm is None:
        return None
    vol = _to_int(volume)
    price = _to_float(contract_price)
    if vol <= 0 or not isinstance(price, (int, float)) or price <= 0:
        return None
    exp_dt = _parse_expiry_utc(expiry, expiry_label)
    if not isinstance(exp_dt, datetime):
        return None
    ref_dt = asof_utc if isinstance(asof_utc, datetime) else datetime.now(timezone.utc)
    dte = int((exp_dt.date() - ref_dt.date()).days)
    if dte < OPTIONS_FLOW_LONG_DTE_MIN:
        return None
    premium_notional = _estimate_contract_premium_notional(vol, price)
    if premium_notional <= 0:
        return None
    strike_val = _to_float(strike)
    out = {
        "source": str(source or "unknown"),
        "side": side_norm,
        "expiryDate": exp_dt.date().isoformat(),
        "dte": int(dte),
        "volume": int(vol),
        "contractPrice": round(float(price), 4),
        "premiumNotional": round(float(premium_notional), 2),
    }
    if isinstance(strike_val, (int, float)):
        out["strike"] = round(float(strike_val), 4)
        contract_key = _build_contract_key(symbol, exp_dt.date().isoformat(), side_norm, strike_val)
        if contract_key:
            out["contractKey"] = contract_key
    oi_val = _to_int(contract_open_interest)
    if oi_val > 0:
        out["contractOpenInterest"] = int(oi_val)
    if contract_symbol:
        out["contractSymbol"] = str(contract_symbol)
    return out


def _index_contract_rows(contract_rows):
    rows = contract_rows if isinstance(contract_rows, list) else []
    out = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        key = str(row.get("contractKey") or "").strip().upper()
        if not key:
            continue
        existing = out.get(key)
        if not isinstance(existing, dict):
            out[key] = row
            continue
        existing_prem = float(existing.get("premiumNotional") or 0.0)
        row_prem = float(row.get("premiumNotional") or 0.0)
        if row_prem > existing_prem:
            out[key] = row
            continue
        if row_prem < existing_prem:
            continue
        existing_vol = int(existing.get("volume") or 0)
        row_vol = int(row.get("volume") or 0)
        if row_vol > existing_vol:
            out[key] = row
    return out


def _pick_largest_long_dte_trade(existing, candidate):
    if not isinstance(candidate, dict):
        return existing
    if not isinstance(existing, dict):
        return candidate
    cand_prem = float(candidate.get("premiumNotional") or 0.0)
    best_prem = float(existing.get("premiumNotional") or 0.0)
    if cand_prem > best_prem:
        return candidate
    if cand_prem < best_prem:
        return existing
    cand_vol = int(candidate.get("volume") or 0)
    best_vol = int(existing.get("volume") or 0)
    if cand_vol > best_vol:
        return candidate
    if cand_vol < best_vol:
        return existing
    cand_dte = int(candidate.get("dte") or 0)
    best_dte = int(existing.get("dte") or 0)
    if cand_dte > best_dte:
        return candidate
    return existing


def _format_largest_long_dte_trade(trade):
    if not isinstance(trade, dict):
        return None
    side = str(trade.get("side") or "").upper()
    expiry = str(trade.get("expiryDate") or "")
    if side not in {"CALL", "PUT"} or not expiry:
        return None
    strike_v = _to_float(trade.get("strike"))
    strike_txt = f"${strike_v:g}" if isinstance(strike_v, (int, float)) else "strike n/a"
    volume = int(trade.get("volume") or 0)
    premium = _fmt_usd_compact(trade.get("premiumNotional"))
    dte = trade.get("dte")
    dte_txt = f", {int(dte)} DTE" if isinstance(dte, (int, float)) and int(dte) >= 0 else ""
    return f"{side} {expiry} {strike_txt} x{volume:,} (~{premium}){dte_txt}"


def _parse_dt_utc(raw, assume_tz=timezone.utc):
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        try:
            val = float(raw)
            if val < 10**8:
                return None
            return datetime.fromtimestamp(val, tz=timezone.utc)
        except Exception:
            return None
    s = str(raw).strip()
    if not s:
        return None
    if re.fullmatch(r"\d{9,12}", s):
        try:
            return datetime.fromtimestamp(float(s), tz=timezone.utc)
        except Exception:
            return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", s):
        s = s.replace(" ", "T")
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=assume_tz or timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_nasdaq_last_trade_asof(raw):
    s = str(raw or "").strip()
    if not s:
        return None
    m = re.search(r"AS OF\s+([A-Z]{3}\s+\d{1,2},\s+\d{4})(?:,\s*([0-9: ]+[AP]M))?", s.upper())
    if not m:
        return None
    try:
        d = datetime.strptime(m.group(1).title(), "%b %d, %Y")
    except Exception:
        return None
    t_raw = (m.group(2) or "").strip()
    if t_raw:
        parsed = None
        for fmt in ("%I:%M %p", "%I:%M:%S %p"):
            try:
                parsed = datetime.strptime(t_raw, fmt)
                break
            except Exception:
                continue
        if parsed is not None:
            d = d.replace(hour=parsed.hour, minute=parsed.minute, second=parsed.second)
        else:
            d = d.replace(hour=16, minute=0, second=0)
    else:
        d = d.replace(hour=16, minute=0, second=0)
    return d.replace(tzinfo=NY_TZ).astimezone(timezone.utc)


def _most_recent_completed_session_date(run_ts_utc):
    if not isinstance(run_ts_utc, datetime):
        return None
    run_ny = run_ts_utc.astimezone(NY_TZ)
    run_date = run_ny.date()
    minutes = (run_ny.hour * 60) + run_ny.minute
    open_minutes = (9 * 60) + 30
    if run_ny.weekday() >= 5:
        days_back = run_ny.weekday() - 4
        return run_date - timedelta(days=days_back)
    if minutes < open_minutes:
        prev = run_date - timedelta(days=1)
        while prev.weekday() >= 5:
            prev -= timedelta(days=1)
        return prev
    return run_date


def _previous_business_day(d):
    if not hasattr(d, "weekday"):
        return None
    prev = d - timedelta(days=1)
    while prev.weekday() >= 5:
        prev -= timedelta(days=1)
    return prev


def _is_market_opening_grace_window(run_ts_utc):
    if not isinstance(run_ts_utc, datetime):
        return False
    ny = run_ts_utc.astimezone(NY_TZ)
    if ny.weekday() >= 5:
        return False
    minutes = (ny.hour * 60) + ny.minute
    open_minutes = (9 * 60) + 30
    return open_minutes <= minutes <= (open_minutes + OPTIONS_PRIOR_SESSION_OPEN_GRACE_MIN)


def _is_prior_session_grace_window(source_asof_utc, run_ts_utc):
    if not isinstance(source_asof_utc, datetime) or not isinstance(run_ts_utc, datetime):
        return False
    run_ny = run_ts_utc.astimezone(NY_TZ)
    source_ny = source_asof_utc.astimezone(NY_TZ)
    if source_ny.date() == run_ny.date():
        return False
    age_minutes = max(0.0, (run_ts_utc - source_asof_utc).total_seconds() / 60.0)
    if age_minutes > float(OPTIONS_OFFHOURS_PRIOR_SESSION_MAX_HOURS * 60):
        return False

    expected_session_date = _most_recent_completed_session_date(run_ts_utc)
    if expected_session_date is not None and source_ny.date() == expected_session_date:
        return True

    # Allow prior completed session to be treated as valid during the opening lag window.
    if _is_market_opening_grace_window(run_ts_utc):
        prev_session_date = _previous_business_day(run_ny.date())
        if prev_session_date is not None and source_ny.date() == prev_session_date:
            return True
    return False


def _compute_source_freshness(source_asof_utc, run_ts_utc):
    if not isinstance(source_asof_utc, datetime):
        return {
            "status": "unknown",
            "ageMinutes": None,
            "sessionDate": run_ts_utc.date().isoformat(),
            "weekendPriorSession": False,
        }
    age_minutes = int(max(0, round((run_ts_utc - source_asof_utc).total_seconds() / 60.0)))
    prior_session_grace = bool(
        OPTIONS_WEEKEND_PRIOR_SESSION_AS_DELAYED
        and _is_prior_session_grace_window(source_asof_utc, run_ts_utc)
    )
    if age_minutes <= 180:
        status = "fresh"
    elif prior_session_grace:
        status = "delayed"
    elif age_minutes <= OPTIONS_FLOW_STALE_MAX_MINUTES:
        status = "delayed"
    else:
        status = "stale"
    return {
        "status": status,
        "ageMinutes": age_minutes,
        "sessionDate": source_asof_utc.date().isoformat(),
        "priorSessionGrace": prior_session_grace,
        "weekendPriorSession": prior_session_grace,
    }


def _is_us_equity_market_open(run_ts_utc):
    if not isinstance(run_ts_utc, datetime):
        return False
    ny = run_ts_utc.astimezone(NY_TZ)
    if ny.weekday() >= 5:
        return False
    minutes = (ny.hour * 60) + ny.minute
    open_minutes = (9 * 60) + 30
    close_minutes = (16 * 60) + 15
    return open_minutes <= minutes <= close_minutes


def _allow_offhours_prior_session(summary):
    if not OPTIONS_ALLOW_OFFHOURS_PRIOR_SESSION or not isinstance(summary, dict):
        return False
    if bool(summary.get("priorSessionGrace") or summary.get("weekendPriorSession")):
        return True
    freshness = str(summary.get("sourceFreshness") or "").lower()
    if freshness not in {"stale", "delayed"}:
        return False
    run_ts = _parse_dt_utc(summary.get("capturedAtUtc"), assume_tz=timezone.utc) or datetime.now(timezone.utc)
    if _is_us_equity_market_open(run_ts):
        return False
    age_minutes = summary.get("sourceAgeMinutes")
    if not isinstance(age_minutes, (int, float)):
        return False
    return float(age_minutes) <= float(OPTIONS_OFFHOURS_PRIOR_SESSION_MAX_HOURS * 60)


def _parse_expiry_utc(expiry, expiry_label=None):
    direct = _parse_dt_utc(expiry, assume_tz=NY_TZ)
    if isinstance(direct, datetime):
        return direct
    s = str(expiry or "").strip()
    if re.fullmatch(r"\d{6}", s):
        try:
            return datetime.strptime(s, "%y%m%d").replace(tzinfo=NY_TZ).astimezone(timezone.utc)
        except Exception:
            return None
    label = str(expiry_label or "").strip()
    if label:
        for fmt in ("%b %d %Y", "%b %d, %Y", "%Y-%m-%d"):
            try:
                return datetime.strptime(label, fmt).replace(tzinfo=NY_TZ).astimezone(timezone.utc)
            except Exception:
                continue
    return None


def _summarize_expiry_flow(expiry_rows, asof_utc):
    long_call = long_put = long_oi_call = long_oi_put = 0
    near_call = near_put = near_oi_call = near_oi_put = 0
    long_call_prem = long_put_prem = 0.0
    near_call_prem = near_put_prem = 0.0
    parsed_rows = 0
    unknown_rows = 0
    for row in expiry_rows or []:
        exp_dt = _parse_expiry_utc(row.get("expiry"), row.get("expiryLabel"))
        if not isinstance(exp_dt, datetime):
            unknown_rows += 1
            continue
        parsed_rows += 1
        dte = (exp_dt.date() - asof_utc.date()).days
        call_vol = int(row.get("callVol") or 0)
        put_vol = int(row.get("putVol") or 0)
        call_oi = int(row.get("callOI") or 0)
        put_oi = int(row.get("putOI") or 0)
        call_prem = float(row.get("callPremiumNotional") or 0.0)
        put_prem = float(row.get("putPremiumNotional") or 0.0)
        if dte >= OPTIONS_FLOW_LONG_DTE_MIN:
            long_call += call_vol
            long_put += put_vol
            long_oi_call += call_oi
            long_oi_put += put_oi
            long_call_prem += call_prem
            long_put_prem += put_prem
        else:
            near_call += call_vol
            near_put += put_vol
            near_oi_call += call_oi
            near_oi_put += put_oi
            near_call_prem += call_prem
            near_put_prem += put_prem
    long_total = long_call + long_put
    near_total = near_call + near_put
    all_total = long_total + near_total
    long_total_prem = float(long_call_prem + long_put_prem)
    near_total_prem = float(near_call_prem + near_put_prem)
    all_total_prem = float(long_total_prem + near_total_prem)
    return {
        "longDteMin": OPTIONS_FLOW_LONG_DTE_MIN,
        "rowsParsed": parsed_rows,
        "rowsUnknown": unknown_rows,
        "longDte": {
            "callVol": int(long_call),
            "putVol": int(long_put),
            "callOI": int(long_oi_call),
            "putOI": int(long_oi_put),
            "totalVol": int(long_total),
            "totalOI": int(long_oi_call + long_oi_put),
            "callPremiumNotional": round(float(long_call_prem), 2),
            "putPremiumNotional": round(float(long_put_prem), 2),
            "totalPremiumNotional": round(float(long_total_prem), 2),
            "avgPremiumPerContract": round((float(long_total_prem) / max(1.0, float(long_total))), 2),
        },
        "nearDte": {
            "callVol": int(near_call),
            "putVol": int(near_put),
            "callOI": int(near_oi_call),
            "putOI": int(near_oi_put),
            "totalVol": int(near_total),
            "totalOI": int(near_oi_call + near_oi_put),
            "callPremiumNotional": round(float(near_call_prem), 2),
            "putPremiumNotional": round(float(near_put_prem), 2),
            "totalPremiumNotional": round(float(near_total_prem), 2),
            "avgPremiumPerContract": round((float(near_total_prem) / max(1.0, float(near_total))), 2),
        },
        "longPutCallVol": (long_put / long_call) if long_call else None,
        "longPutCallPremium": (float(long_put_prem) / float(long_call_prem)) if long_call_prem > 0 else None,
        "longShareVol": round((long_total / max(1, all_total)), 4),
        "longSharePremium": round((long_total_prem / max(1.0, all_total_prem)), 4),
        "longPremiumNotional": round(float(long_total_prem), 2),
        "longPremiumThreshold": OPTIONS_FLOW_LONG_PREMIUM_NOTIONAL_MIN,
        "longPremiumThresholdMet": bool(long_total_prem >= float(OPTIONS_FLOW_LONG_PREMIUM_NOTIONAL_MIN)),
    }


def _build_frozen_session_record(summary, state):
    if not isinstance(summary, dict):
        return None
    session_date = summary.get("sourceSessionDate")
    if not session_date:
        return None
    return {
        "sessionDate": session_date,
        "source": summary.get("source"),
        "state": state,
        "runTsUtc": summary.get("capturedAtUtc"),
        "sourceAsOfUtc": summary.get("sourceAsOfUtc"),
        "sourceFreshness": summary.get("sourceFreshness"),
        "sourceAgeMinutes": summary.get("sourceAgeMinutes"),
        "priorSessionGrace": bool(summary.get("priorSessionGrace")),
        "weekendPriorSession": bool(summary.get("weekendPriorSession")),
        "openingGraceWindow": bool(summary.get("openingGraceWindow")),
        "callVol": summary.get("callVol"),
        "putVol": summary.get("putVol"),
        "callOI": summary.get("callOI"),
        "putOI": summary.get("putOI"),
        "putCallVol": summary.get("putCallVol"),
        "callPremiumNotional": summary.get("callPremiumNotional"),
        "putPremiumNotional": summary.get("putPremiumNotional"),
        "putCallPremium": summary.get("putCallPremium"),
        "totalPremiumNotional": summary.get("totalPremiumNotional"),
        "totalVol": summary.get("totalVol"),
        "totalOI": summary.get("totalOI"),
        "largestLongDteTrade": summary.get("largestLongDteTrade"),
        "expiryFlow": summary.get("expiryFlow"),
    }


def _load_options_session_freeze():
    try:
        if not os.path.exists(OPTIONS_SESSION_FREEZE_PATH):
            return {"symbols": {}}
        with open(OPTIONS_SESSION_FREEZE_PATH, "r", encoding="utf-8") as f:
            blob = json.load(f)
        if not isinstance(blob, dict):
            return {"symbols": {}}
        symbols = blob.get("symbols")
        if not isinstance(symbols, dict):
            blob["symbols"] = {}
        return blob
    except Exception:
        return {"symbols": {}}


def _save_options_session_freeze(freeze_blob):
    if not isinstance(freeze_blob, dict):
        return False
    try:
        os.makedirs(os.path.dirname(OPTIONS_SESSION_FREEZE_PATH), exist_ok=True)
        with open(OPTIONS_SESSION_FREEZE_PATH, "w", encoding="utf-8") as f:
            json.dump(freeze_blob, f)
        return True
    except Exception:
        return False


def _freeze_get_prior_session(freeze_blob, symbol, current_session_date):
    symbols = (freeze_blob or {}).get("symbols") or {}
    row = symbols.get(symbol) or {}
    previous = row.get("previous")
    current = row.get("current")
    if isinstance(previous, dict) and str(previous.get("sessionDate") or "") < str(current_session_date or ""):
        return previous
    if isinstance(current, dict) and str(current.get("sessionDate") or "") < str(current_session_date or ""):
        return current
    return None


def _freeze_upsert_session(freeze_blob, symbol, session_record):
    if not isinstance(session_record, dict):
        return
    session_date = str(session_record.get("sessionDate") or "")
    if not session_date:
        return
    symbols = freeze_blob.setdefault("symbols", {})
    row = symbols.setdefault(symbol, {})
    current = row.get("current")
    previous = row.get("previous")
    current_date = str((current or {}).get("sessionDate") or "")
    previous_date = str((previous or {}).get("sessionDate") or "")
    if not isinstance(current, dict):
        row["current"] = session_record
        return
    if session_date > current_date:
        row["previous"] = current
        row["current"] = session_record
        return
    if session_date == current_date:
        cur_ts = str(current.get("runTsUtc") or "")
        new_ts = str(session_record.get("runTsUtc") or "")
        if new_ts >= cur_ts:
            row["current"] = session_record
        return
    if not isinstance(previous, dict) or session_date > previous_date:
        row["previous"] = session_record


def _attach_prior_session_delta(summary, prior_session):
    if not isinstance(summary, dict):
        return {}
    if not isinstance(prior_session, dict):
        return {}
    curr_flow = (summary.get("expiryFlow") or {}).get("longDte") or {}
    prev_flow = (prior_session.get("expiryFlow") or {}).get("longDte") or {}
    delta = {
        "sessionDate": prior_session.get("sessionDate"),
        "callVol": (summary.get("callVol") or 0) - (prior_session.get("callVol") or 0),
        "putVol": (summary.get("putVol") or 0) - (prior_session.get("putVol") or 0),
        "callPremiumNotional": (summary.get("callPremiumNotional") or 0.0) - (prior_session.get("callPremiumNotional") or 0.0),
        "putPremiumNotional": (summary.get("putPremiumNotional") or 0.0) - (prior_session.get("putPremiumNotional") or 0.0),
        "totalPremiumNotional": (summary.get("totalPremiumNotional") or 0.0) - (prior_session.get("totalPremiumNotional") or 0.0),
        "totalVol": (summary.get("totalVol") or 0) - (prior_session.get("totalVol") or 0),
        "longCallVol": (curr_flow.get("callVol") or 0) - (prev_flow.get("callVol") or 0),
        "longPutVol": (curr_flow.get("putVol") or 0) - (prev_flow.get("putVol") or 0),
        "longTotalVol": (curr_flow.get("totalVol") or 0) - (prev_flow.get("totalVol") or 0),
        "longCallPremiumNotional": (curr_flow.get("callPremiumNotional") or 0.0) - (prev_flow.get("callPremiumNotional") or 0.0),
        "longPutPremiumNotional": (curr_flow.get("putPremiumNotional") or 0.0) - (prev_flow.get("putPremiumNotional") or 0.0),
        "longTotalPremiumNotional": (curr_flow.get("totalPremiumNotional") or 0.0) - (prev_flow.get("totalPremiumNotional") or 0.0),
    }
    summary["deltaVsPriorSession"] = delta
    return delta


def _compute_directional_bias_evidence(summary, bias_hint):
    if not isinstance(summary, dict):
        return {"bias": "neutral", "confidencePct": 50, "supporting": [], "contradicting": [], "availableSignals": 0}
    expiry_flow = summary.get("expiryFlow") or {}
    long_pcv = expiry_flow.get("longPutCallVol")
    long_pcp = expiry_flow.get("longPutCallPremium")
    total_pcv = summary.get("putCallVol")
    oi_skew = summary.get("oiSkew")
    long_share_vol = expiry_flow.get("longShareVol")
    long_share_prem = expiry_flow.get("longSharePremium")

    candidate_biases = []
    if str(bias_hint or "").lower() in {"bearish", "bullish"}:
        candidate_biases.append(str(bias_hint).lower())
    if not candidate_biases:
        for candidate in ("bearish", "bullish"):
            if candidate not in candidate_biases:
                candidate_biases.append(candidate)

    scored = []
    for bias in candidate_biases:
        points = 0.0
        supporting = []
        contradicting = []
        available = 0

        def _mark(name, supportive, detail, pts_support=0.0, pts_contra=0.0):
            nonlocal points, available
            available += 1
            payload = {"name": name, "detail": detail}
            if supportive is True:
                supporting.append(payload)
                points += float(pts_support)
            elif supportive is False:
                contradicting.append(payload)
                points -= float(pts_contra)

        if isinstance(long_pcv, (int, float)):
            if bias == "bearish":
                if float(long_pcv) >= OPTIONS_FLOW_LONG_PUTCALL_BEARISH:
                    _mark(
                        "longPutCallVol",
                        True,
                        f"{float(long_pcv):.2f} >= {OPTIONS_FLOW_LONG_PUTCALL_BEARISH:.2f}",
                        pts_support=30.0 + min(8.0, (float(long_pcv) - OPTIONS_FLOW_LONG_PUTCALL_BEARISH) * 6.0),
                    )
                else:
                    _mark(
                        "longPutCallVol",
                        False,
                        f"{float(long_pcv):.2f} < {OPTIONS_FLOW_LONG_PUTCALL_BEARISH:.2f}",
                        pts_contra=20.0,
                    )
            else:
                if float(long_pcv) <= OPTIONS_FLOW_LONG_PUTCALL_BULLISH:
                    _mark(
                        "longPutCallVol",
                        True,
                        f"{float(long_pcv):.2f} <= {OPTIONS_FLOW_LONG_PUTCALL_BULLISH:.2f}",
                        pts_support=30.0 + min(8.0, (OPTIONS_FLOW_LONG_PUTCALL_BULLISH - float(long_pcv)) * 10.0),
                    )
                else:
                    _mark(
                        "longPutCallVol",
                        False,
                        f"{float(long_pcv):.2f} > {OPTIONS_FLOW_LONG_PUTCALL_BULLISH:.2f}",
                        pts_contra=20.0,
                    )

        if isinstance(long_pcp, (int, float)):
            if bias == "bearish":
                if float(long_pcp) >= OPTIONS_FLOW_LONG_PUTCALL_BEARISH:
                    _mark(
                        "longPutCallPremium",
                        True,
                        f"{float(long_pcp):.2f} >= {OPTIONS_FLOW_LONG_PUTCALL_BEARISH:.2f}",
                        pts_support=16.0,
                    )
                else:
                    _mark(
                        "longPutCallPremium",
                        False,
                        f"{float(long_pcp):.2f} < {OPTIONS_FLOW_LONG_PUTCALL_BEARISH:.2f}",
                        pts_contra=10.0,
                    )
            else:
                if float(long_pcp) <= OPTIONS_FLOW_LONG_PUTCALL_BULLISH:
                    _mark(
                        "longPutCallPremium",
                        True,
                        f"{float(long_pcp):.2f} <= {OPTIONS_FLOW_LONG_PUTCALL_BULLISH:.2f}",
                        pts_support=16.0,
                    )
                else:
                    _mark(
                        "longPutCallPremium",
                        False,
                        f"{float(long_pcp):.2f} > {OPTIONS_FLOW_LONG_PUTCALL_BULLISH:.2f}",
                        pts_contra=10.0,
                    )

        if isinstance(total_pcv, (int, float)):
            if bias == "bearish":
                if float(total_pcv) >= 1.05:
                    _mark("totalPutCallVol", True, f"{float(total_pcv):.2f} >= 1.05", pts_support=9.0)
                elif float(total_pcv) <= 0.95:
                    _mark("totalPutCallVol", False, f"{float(total_pcv):.2f} <= 0.95", pts_contra=8.0)
                else:
                    _mark("totalPutCallVol", None, f"{float(total_pcv):.2f} neutral")
            else:
                if float(total_pcv) <= 0.95:
                    _mark("totalPutCallVol", True, f"{float(total_pcv):.2f} <= 0.95", pts_support=9.0)
                elif float(total_pcv) >= 1.05:
                    _mark("totalPutCallVol", False, f"{float(total_pcv):.2f} >= 1.05", pts_contra=8.0)
                else:
                    _mark("totalPutCallVol", None, f"{float(total_pcv):.2f} neutral")

        if isinstance(oi_skew, (int, float)):
            if bias == "bearish":
                if float(oi_skew) >= 0.05:
                    _mark("oiSkew", True, f"{float(oi_skew):+.2f} >= +0.05", pts_support=8.0)
                elif float(oi_skew) <= -0.05:
                    _mark("oiSkew", False, f"{float(oi_skew):+.2f} <= -0.05", pts_contra=8.0)
                else:
                    _mark("oiSkew", None, f"{float(oi_skew):+.2f} neutral")
            else:
                if float(oi_skew) <= -0.05:
                    _mark("oiSkew", True, f"{float(oi_skew):+.2f} <= -0.05", pts_support=8.0)
                elif float(oi_skew) >= 0.05:
                    _mark("oiSkew", False, f"{float(oi_skew):+.2f} >= +0.05", pts_contra=8.0)
                else:
                    _mark("oiSkew", None, f"{float(oi_skew):+.2f} neutral")

        if isinstance(long_share_vol, (int, float)):
            if float(long_share_vol) >= 0.20:
                _mark("longShareVol", True, f"{float(long_share_vol):.2f} >= 0.20", pts_support=5.0)
            else:
                _mark("longShareVol", None, f"{float(long_share_vol):.2f} < 0.20")
        if isinstance(long_share_prem, (int, float)):
            if float(long_share_prem) >= 0.20:
                _mark("longSharePremium", True, f"{float(long_share_prem):.2f} >= 0.20", pts_support=5.0)
            else:
                _mark("longSharePremium", None, f"{float(long_share_prem):.2f} < 0.20")

        confidence = int(clamp(round(50.0 + points), 5, 95))
        scored.append({
            "bias": bias,
            "confidencePct": confidence,
            "supporting": supporting,
            "contradicting": contradicting,
            "availableSignals": available,
        })

    chosen = max(scored, key=lambda row: (int(row.get("confidencePct") or 0), len(row.get("supporting") or [])))
    if int(chosen.get("confidencePct") or 0) < 52:
        chosen["bias"] = "neutral"
    return chosen


def _compute_options_watch_signal(symbol, state, summary):
    if not isinstance(summary, dict):
        return {"score": 0, "bias": "neutral", "trigger": None, "reasons": [], "directionalEvidence": None}
    offhours_prior = _allow_offhours_prior_session(summary)
    prior_session_grace = bool(summary.get("priorSessionGrace") or summary.get("weekendPriorSession"))
    if state != "ON_FREE" and not offhours_prior:
        return {"score": 0, "bias": "neutral", "trigger": None, "reasons": [], "directionalEvidence": None}
    freshness = str(summary.get("sourceFreshness") or "unknown")
    if freshness == "stale" and not offhours_prior:
        return {"score": 0, "bias": "neutral", "trigger": None, "reasons": ["stale-source"], "directionalEvidence": None}
    expiry_flow = summary.get("expiryFlow") or {}
    long_flow = expiry_flow.get("longDte") or {}
    long_total = int(long_flow.get("totalVol") or 0)
    long_prem = float(long_flow.get("totalPremiumNotional") or 0.0)
    long_pcv = expiry_flow.get("longPutCallVol")
    long_pcp = expiry_flow.get("longPutCallPremium")
    delta = summary.get("deltaVsPriorSession") or {}
    score = 0.0
    reasons = []
    bias = "neutral"
    long_vol_gate_pass = bool(long_total >= OPTIONS_FLOW_LONG_TOTAL_VOL_MIN)
    long_prem_gate_pass = bool(long_prem >= float(OPTIONS_FLOW_LONG_PREMIUM_TRIGGER_MIN))
    long_flow_gate_pass = bool(long_vol_gate_pass or long_prem_gate_pass)
    if long_total >= OPTIONS_FLOW_LONG_TOTAL_VOL_MIN:
        score += min(40.0, 10.0 + (math.log10(max(1, long_total)) * 8.0))
        reasons.append(f"longVol={long_total}")
    if long_prem >= float(OPTIONS_FLOW_LONG_PREMIUM_NOTIONAL_MIN):
        score += min(18.0, 6.0 + (math.log10(max(1.0, long_prem)) - 6.0) * 3.6)
        reasons.append(f"longPrem={_fmt_usd_compact(long_prem)}")
    if isinstance(long_pcv, (int, float)):
        if long_pcv >= OPTIONS_FLOW_LONG_PUTCALL_BEARISH:
            score += min(28.0, (float(long_pcv) - OPTIONS_FLOW_LONG_PUTCALL_BEARISH) * 22.0 + 10.0)
            reasons.append(f"bearSkew={long_pcv:.2f}")
            bias = "bearish"
        elif long_pcv <= OPTIONS_FLOW_LONG_PUTCALL_BULLISH:
            score += min(28.0, (OPTIONS_FLOW_LONG_PUTCALL_BULLISH - float(long_pcv)) * 28.0 + 10.0)
            reasons.append(f"bullSkew={long_pcv:.2f}")
            bias = "bullish"
    long_put_delta = int(delta.get("longPutVol") or 0)
    long_call_delta = int(delta.get("longCallVol") or 0)
    long_put_prem_delta = float(delta.get("longPutPremiumNotional") or 0.0)
    long_call_prem_delta = float(delta.get("longCallPremiumNotional") or 0.0)
    if OPTIONS_USE_PRIOR_SESSION_BASELINE and delta:
        if long_put_delta >= OPTIONS_FLOW_LONG_DELTA_VOL_MIN and long_put_delta > max(1, long_call_delta) * 1.2:
            score += min(22.0, (long_put_delta / max(1.0, OPTIONS_FLOW_LONG_DELTA_VOL_MIN)) * 8.0)
            reasons.append(f"putDelta={long_put_delta}")
            bias = "bearish"
        if long_call_delta >= OPTIONS_FLOW_LONG_DELTA_VOL_MIN and long_call_delta > max(1, long_put_delta) * 1.2:
            score += min(22.0, (long_call_delta / max(1.0, OPTIONS_FLOW_LONG_DELTA_VOL_MIN)) * 8.0)
            reasons.append(f"callDelta={long_call_delta}")
            bias = "bullish"
        if (
            long_put_prem_delta >= OPTIONS_FLOW_LONG_DELTA_PREMIUM_MIN
            and long_put_prem_delta > max(1.0, long_call_prem_delta) * 1.2
        ):
            score += min(14.0, (long_put_prem_delta / max(1.0, float(OPTIONS_FLOW_LONG_DELTA_PREMIUM_MIN))) * 4.0)
            reasons.append(f"putPremDelta={_fmt_usd_compact(long_put_prem_delta)}")
            bias = "bearish"
        if (
            long_call_prem_delta >= OPTIONS_FLOW_LONG_DELTA_PREMIUM_MIN
            and long_call_prem_delta > max(1.0, long_put_prem_delta) * 1.2
        ):
            score += min(14.0, (long_call_prem_delta / max(1.0, float(OPTIONS_FLOW_LONG_DELTA_PREMIUM_MIN))) * 4.0)
            reasons.append(f"callPremDelta={_fmt_usd_compact(long_call_prem_delta)}")
            bias = "bullish"
    directional = _compute_directional_bias_evidence(summary, bias if bias in {"bearish", "bullish"} else None)
    direction_conf = int(directional.get("confidencePct") or 50)
    direction_bias = str(directional.get("bias") or "neutral")
    if direction_bias in {"bearish", "bullish"}:
        bias = direction_bias
    score += clamp((direction_conf - 50.0) * 0.22, -7.5, 9.0)
    reasons.append(f"directionConf={direction_conf}")
    if isinstance(long_pcp, (int, float)):
        reasons.append(f"longPremSkew={float(long_pcp):.2f}")
    if offhours_prior:
        if OPTIONS_WEEKEND_PRIOR_SESSION_NO_PENALTY and prior_session_grace:
            reasons.append("offhoursPriorSessionNoPenalty")
        else:
            score *= 0.82
            reasons.append("offhoursPriorSession")
    trigger = None
    if (
        score >= OPTIONS_FLOW_TRIGGER_SCORE_MIN
        and long_flow_gate_pass
        and direction_conf >= OPTIONS_FLOW_DIRECTION_CONFIDENCE_MIN
        and reasons
    ):
        long_prem_text = _fmt_usd_compact(long_prem)
        if bias == "bearish":
            trigger = (
                f"{symbol} unusual options activity (long-dated): put-side skew (put/call vol skew {float(long_pcv or 0.0):.2f}) "
                f"with long-dated volume {long_total} and est premium notional {long_prem_text}"
            )
        elif bias == "bullish":
            trigger = (
                f"{symbol} unusual options activity (long-dated): call-side skew (put/call vol skew {float(long_pcv or 0.0):.2f}) "
                f"with long-dated volume {long_total} and est premium notional {long_prem_text}"
            )
        if trigger and offhours_prior:
            trigger = f"{trigger} [off-hours prior-session]"
    return {
        "score": round(score, 2),
        "bias": bias,
        "trigger": trigger,
        "reasons": reasons,
        "directionalEvidence": directional,
        "longPremiumNotional": round(float(long_prem), 2),
        "longFlowGatePass": long_flow_gate_pass,
        "longFlowGateVolumePass": long_vol_gate_pass,
        "longFlowGatePremiumPass": long_prem_gate_pass,
        "significanceTier": _options_significance_tier(long_total_vol=long_total, long_premium_notional=long_prem),
    }


def fetch_nasdaq_options_summary(symbol=PRIMARY_MARKET_PROXY_SYMBOL):
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://www.nasdaq.com",
        "Referer": "https://www.nasdaq.com/",
    }
    # The wide-net universe is mostly stocks. Try stocks first, then ETF fallback.
    for asset_class in ("stocks", "etf"):
        try:
            url = f"https://api.nasdaq.com/api/quote/{urllib.parse.quote(symbol)}/option-chain?assetclass={asset_class}"
            data = _json_get_with_backoff(url, timeout=25, provider="nasdaq", headers=headers)
            data_node = (data or {}).get("data") or {}
            rows = ((data_node.get("table") or {}).get("rows")) or []
            if not rows:
                continue
            source_asof_raw = data_node.get("lastTrade")
            source_asof_utc = _parse_nasdaq_last_trade_asof(source_asof_raw)

            call_vol = put_vol = call_oi = put_oi = 0
            call_prem = put_prem = 0.0
            expiry_map = {}
            largest_long_dte_trade = None
            contract_rows = []
            for row in rows:
                strike = _to_float(row.get("strike"))
                if strike is None:
                    continue
                exp = row.get("expirygroup") or row.get("expiryDate") or "unknown"
                c_v = _to_int(row.get("c_Volume"))
                p_v = _to_int(row.get("p_Volume"))
                c_oi = _to_int(row.get("c_Openinterest"))
                p_oi = _to_int(row.get("p_Openinterest"))
                c_px = _estimate_option_contract_price(
                    last_price=row.get("c_Last") or row.get("c_LastSale"),
                    bid=row.get("c_Bid"),
                    ask=row.get("c_Ask"),
                    mark=row.get("c_Mark"),
                )
                p_px = _estimate_option_contract_price(
                    last_price=row.get("p_Last") or row.get("p_LastSale"),
                    bid=row.get("p_Bid"),
                    ask=row.get("p_Ask"),
                    mark=row.get("p_Mark"),
                )
                call_vol += c_v
                put_vol += p_v
                call_oi += c_oi
                put_oi += p_oi
                call_prem += _estimate_contract_premium_notional(c_v, c_px)
                put_prem += _estimate_contract_premium_notional(p_v, p_px)
                call_contract = _build_long_dte_trade_candidate(
                    symbol=symbol,
                    source="nasdaq-chain",
                    expiry=exp,
                    expiry_label=exp,
                    side="C",
                    strike=strike,
                    volume=c_v,
                    contract_price=c_px,
                    contract_open_interest=c_oi,
                    asof_utc=source_asof_utc,
                )
                if isinstance(call_contract, dict):
                    contract_rows.append(call_contract)
                largest_long_dte_trade = _pick_largest_long_dte_trade(largest_long_dte_trade, call_contract)
                put_contract = _build_long_dte_trade_candidate(
                    symbol=symbol,
                    source="nasdaq-chain",
                    expiry=exp,
                    expiry_label=exp,
                    side="P",
                    strike=strike,
                    volume=p_v,
                    contract_price=p_px,
                    contract_open_interest=p_oi,
                    asof_utc=source_asof_utc,
                )
                if isinstance(put_contract, dict):
                    contract_rows.append(put_contract)
                largest_long_dte_trade = _pick_largest_long_dte_trade(largest_long_dte_trade, put_contract)
                exp_row = expiry_map.setdefault(
                    exp,
                    {
                        "callVol": 0,
                        "putVol": 0,
                        "callOI": 0,
                        "putOI": 0,
                        "callPremiumNotional": 0.0,
                        "putPremiumNotional": 0.0,
                    },
                )
                exp_row["callVol"] += c_v
                exp_row["putVol"] += p_v
                exp_row["callOI"] += c_oi
                exp_row["putOI"] += p_oi
                exp_row["callPremiumNotional"] += _estimate_contract_premium_notional(c_v, c_px)
                exp_row["putPremiumNotional"] += _estimate_contract_premium_notional(p_v, p_px)

            total_oi = call_oi + put_oi
            exp_rows = []
            for i, (exp, vals) in enumerate(expiry_map.items()):
                exp_rows.append({
                    "expiry": i,
                    "expiryLabel": exp,
                    "atmIV": None,
                    **vals,
                    "totalPremiumNotional": round(float((vals.get("callPremiumNotional") or 0.0) + (vals.get("putPremiumNotional") or 0.0)), 2),
                    "putCallPremium": (
                        float(vals.get("putPremiumNotional") or 0.0) / float(vals.get("callPremiumNotional") or 0.0)
                    ) if float(vals.get("callPremiumNotional") or 0.0) > 0 else None,
                })

            return {
                "source": "nasdaq-chain",
                "symbol": symbol,
                "assetClass": asset_class,
                "spot": None,
                "expiriesRequested": len(exp_rows),
                "expiriesAnalyzed": len(exp_rows),
                "chainCompleteness": 1.0 if exp_rows else 0.0,
                "callVol": int(call_vol),
                "putVol": int(put_vol),
                "callOI": int(call_oi),
                "putOI": int(put_oi),
                "putCallVol": (put_vol / call_vol) if call_vol else None,
                "oiSkew": ((put_oi - call_oi) / total_oi) if total_oi else None,
                "callPremiumNotional": round(float(call_prem), 2),
                "putPremiumNotional": round(float(put_prem), 2),
                "putCallPremium": (float(put_prem) / float(call_prem)) if call_prem > 0 else None,
                "totalPremiumNotional": round(float(call_prem + put_prem), 2),
                "totalVol": int(call_vol + put_vol),
                "totalOI": int(total_oi),
                "atmIvTermSlope": None,
                "largestLongDteTrade": largest_long_dte_trade,
                "contractRows": contract_rows,
                "expiryRows": exp_rows,
                "cache": {"used": False, "stale": False, "ageSec": 0},
                "sourceAsOfRaw": source_asof_raw,
                "sourceAsOfUtc": source_asof_utc.isoformat() if isinstance(source_asof_utc, datetime) else None,
            }
        except Exception:
            continue
    return None


def fetch_cboe_options_summary(symbol=PRIMARY_MARKET_PROXY_SYMBOL):
    try:
        url = f"https://cdn.cboe.com/api/global/delayed_quotes/options/{urllib.parse.quote(symbol)}.json"
        data = _json_get_with_backoff(url, timeout=30, provider="cboe")
        data_node = (data or {}).get("data") or {}
        options = (data_node.get("options")) or []
        if not options:
            return None
        source_asof_raw = data_node.get("last_trade_time")
        source_asof_utc = _parse_dt_utc(source_asof_raw, assume_tz=NY_TZ)
        source_timestamp_raw = data.get("timestamp") if isinstance(data, dict) else None
        if not isinstance(source_asof_utc, datetime):
            source_asof_utc = _parse_dt_utc(source_timestamp_raw, assume_tz=NY_TZ)

        call_vol = put_vol = call_oi = put_oi = 0
        call_prem = put_prem = 0.0
        exp_iv = {}
        exp_rows = {}
        spot_hint = None
        largest_long_dte_trade = None
        contract_rows = []

        for row in options:
            code = str(row.get("option") or "")
            m = re.match(r'^[A-Z]+(\d{6})([CP])(\d+)$', code)
            if not m:
                continue
            exp = m.group(1)
            cp = m.group(2)
            strike_raw = m.group(3)
            strike = None
            if strike_raw:
                try:
                    strike = float(int(strike_raw)) / 1000.0
                except Exception:
                    strike = None
            vol = _to_int(row.get("volume"))
            oi = _to_int(row.get("open_interest"))
            iv = _to_float(row.get("iv"))
            px = _estimate_option_contract_price(
                last_price=row.get("last_trade_price"),
                bid=row.get("bid"),
                ask=row.get("ask"),
                mark=row.get("mark"),
            )

            if cp == "C":
                call_vol += vol
                call_oi += oi
                call_prem += _estimate_contract_premium_notional(vol, px)
            else:
                put_vol += vol
                put_oi += oi
                put_prem += _estimate_contract_premium_notional(vol, px)
            contract_row = _build_long_dte_trade_candidate(
                symbol=symbol,
                source="cboe-delayed",
                expiry=exp,
                side=cp,
                strike=strike,
                volume=vol,
                contract_price=px,
                contract_open_interest=oi,
                asof_utc=source_asof_utc,
                contract_symbol=code,
            )
            if isinstance(contract_row, dict):
                contract_rows.append(contract_row)
            largest_long_dte_trade = _pick_largest_long_dte_trade(largest_long_dte_trade, contract_row)

            er = exp_rows.setdefault(
                exp,
                {
                    "callVol": 0,
                    "putVol": 0,
                    "callOI": 0,
                    "putOI": 0,
                    "callPremiumNotional": 0.0,
                    "putPremiumNotional": 0.0,
                },
            )
            if cp == "C":
                er["callVol"] += vol
                er["callOI"] += oi
                er["callPremiumNotional"] += _estimate_contract_premium_notional(vol, px)
            else:
                er["putVol"] += vol
                er["putOI"] += oi
                er["putPremiumNotional"] += _estimate_contract_premium_notional(vol, px)

            if isinstance(iv, (int, float)) and iv > 0:
                exp_iv.setdefault(exp, []).append(float(iv))

            if spot_hint is None:
                ltp = _to_float(row.get("last_trade_price"))
                if isinstance(ltp, (int, float)) and ltp > 0:
                    spot_hint = ltp

        total_oi = call_oi + put_oi
        expiry_keys = sorted(exp_rows.keys())
        out_rows = []
        for exp in expiry_keys:
            ivs = exp_iv.get(exp, [])
            c_prem = float((exp_rows[exp] or {}).get("callPremiumNotional") or 0.0)
            p_prem = float((exp_rows[exp] or {}).get("putPremiumNotional") or 0.0)
            out_rows.append({
                "expiry": exp,
                "atmIV": float(statistics.fmean(ivs)) if ivs else None,
                **exp_rows[exp],
                "totalPremiumNotional": round(float(c_prem + p_prem), 2),
                "putCallPremium": (float(p_prem) / float(c_prem)) if c_prem > 0 else None,
            })

        iv_term_slope = None
        iv_only = [r for r in out_rows if isinstance(r.get("atmIV"), (int, float))]
        if len(iv_only) >= 2:
            iv_term_slope = float(iv_only[1]["atmIV"] - iv_only[0]["atmIV"])

        return {
            "source": "cboe-delayed",
            "symbol": symbol,
            "spot": spot_hint,
            "expiriesRequested": len(out_rows),
            "expiriesAnalyzed": len(out_rows),
            "chainCompleteness": 1.0 if out_rows else 0.0,
            "callVol": int(call_vol),
            "putVol": int(put_vol),
            "callOI": int(call_oi),
            "putOI": int(put_oi),
            "putCallVol": (put_vol / call_vol) if call_vol else None,
            "oiSkew": ((put_oi - call_oi) / total_oi) if total_oi else None,
            "callPremiumNotional": round(float(call_prem), 2),
            "putPremiumNotional": round(float(put_prem), 2),
            "putCallPremium": (float(put_prem) / float(call_prem)) if call_prem > 0 else None,
            "totalPremiumNotional": round(float(call_prem + put_prem), 2),
            "totalVol": int(call_vol + put_vol),
            "totalOI": int(total_oi),
            "atmIvTermSlope": iv_term_slope,
            "largestLongDteTrade": largest_long_dte_trade,
            "contractRows": contract_rows,
            "expiryRows": out_rows,
            "cache": {"used": False, "stale": False, "ageSec": 0},
            "sourceAsOfRaw": source_asof_raw or source_timestamp_raw,
            "sourceAsOfUtc": source_asof_utc.isoformat() if isinstance(source_asof_utc, datetime) else None,
        }
    except Exception:
        return None


def fetch_yahoo_options_summary(symbol=PRIMARY_MARKET_PROXY_SYMBOL, max_expiries=4):
    cached = _load_yahoo_options_cache(symbol)
    if cached and cached.get("ageSec", 10**9) <= YAHOO_OPTIONS_CACHE_TTL_SEC:
        payload = cached.get("data") or {}
        if isinstance(payload, dict):
            payload = dict(payload)
            payload["source"] = payload.get("source", "yahoo-chain")
            payload["cache"] = {"used": True, "stale": False, "ageSec": int(cached.get("ageSec", 0))}
            return payload

    if not YAHOO_NETWORK_ENABLED:
        if cached and cached.get("ageSec", 10**9) <= YAHOO_OPTIONS_CACHE_STALE_MAX_SEC:
            payload = cached.get("data") or {}
            if isinstance(payload, dict):
                payload = dict(payload)
                payload["source"] = payload.get("source", "yahoo-chain")
                payload["cache"] = {"used": True, "stale": True, "ageSec": int(cached.get("ageSec", 0))}
                return payload
        return None

    try:
        base_url = f"https://query2.finance.yahoo.com/v7/finance/options/{urllib.parse.quote(symbol)}"
        data = _json_get_with_backoff(base_url, timeout=20, provider="yahoo")

        result = ((data or {}).get("optionChain", {}).get("result") or [None])[0]
        if not result:
            raise RuntimeError("empty options result")

        quote = result.get("quote") or {}
        spot = quote.get("regularMarketPrice")
        source_asof_raw = quote.get("regularMarketTime")
        source_asof_utc = _parse_dt_utc(source_asof_raw, assume_tz=timezone.utc)
        effective_max_expiries = max(1, min(int(max_expiries), YAHOO_OPTIONS_MAX_EXPIRIES))
        expiries = list((result.get("expirationDates") or [])[:effective_max_expiries])

        expiry_rows = []
        attempted = 0
        largest_long_dte_trade = None
        contract_rows = []
        for expiry in expiries:
            attempted += 1
            try:
                url = f"{base_url}?{urllib.parse.urlencode({'date': int(expiry)})}"
                e_data = _json_get_with_backoff(url, timeout=20, provider="yahoo")
                e_result = ((e_data or {}).get("optionChain", {}).get("result") or [None])[0]
                if not e_result:
                    continue
                opts = e_result.get("options") or []
                if not opts:
                    continue
                chain = opts[0]
                calls = chain.get("calls") or []
                puts = chain.get("puts") or []
                if not calls and not puts:
                    continue
                for c in calls:
                    c_px = _estimate_option_contract_price(
                        last_price=c.get("lastPrice"),
                        bid=c.get("bid"),
                        ask=c.get("ask"),
                        mark=c.get("mark"),
                    )
                    call_contract = _build_long_dte_trade_candidate(
                        symbol=symbol,
                        source="yahoo-chain",
                        expiry=expiry,
                        side="C",
                        strike=c.get("strike"),
                        volume=c.get("volume"),
                        contract_price=c_px,
                        contract_open_interest=c.get("openInterest"),
                        asof_utc=source_asof_utc,
                        contract_symbol=c.get("contractSymbol"),
                    )
                    if isinstance(call_contract, dict):
                        contract_rows.append(call_contract)
                    largest_long_dte_trade = _pick_largest_long_dte_trade(largest_long_dte_trade, call_contract)
                for p in puts:
                    p_px = _estimate_option_contract_price(
                        last_price=p.get("lastPrice"),
                        bid=p.get("bid"),
                        ask=p.get("ask"),
                        mark=p.get("mark"),
                    )
                    put_contract = _build_long_dte_trade_candidate(
                        symbol=symbol,
                        source="yahoo-chain",
                        expiry=expiry,
                        side="P",
                        strike=p.get("strike"),
                        volume=p.get("volume"),
                        contract_price=p_px,
                        contract_open_interest=p.get("openInterest"),
                        asof_utc=source_asof_utc,
                        contract_symbol=p.get("contractSymbol"),
                    )
                    if isinstance(put_contract, dict):
                        contract_rows.append(put_contract)
                    largest_long_dte_trade = _pick_largest_long_dte_trade(largest_long_dte_trade, put_contract)
                totals = _yahoo_chain_totals(calls, puts)
                expiry_rows.append({
                    "expiry": int(expiry),
                    "atmIV": _nearest_atm_iv(calls, puts, spot),
                    **totals,
                })
            except Exception:
                continue

        # Fallback to inline options payload from base response if per-expiry fetches fail.
        if not expiry_rows:
            opts = result.get("options") or []
            if opts:
                chain = opts[0]
                calls = chain.get("calls") or []
                puts = chain.get("puts") or []
                if calls or puts:
                    fallback_expiry = int((expiries or [0])[0] or 0)
                    for c in calls:
                        c_px = _estimate_option_contract_price(
                            last_price=c.get("lastPrice"),
                            bid=c.get("bid"),
                            ask=c.get("ask"),
                            mark=c.get("mark"),
                        )
                        call_contract = _build_long_dte_trade_candidate(
                            symbol=symbol,
                            source="yahoo-chain",
                            expiry=fallback_expiry,
                            side="C",
                            strike=c.get("strike"),
                            volume=c.get("volume"),
                            contract_price=c_px,
                            contract_open_interest=c.get("openInterest"),
                            asof_utc=source_asof_utc,
                            contract_symbol=c.get("contractSymbol"),
                        )
                        if isinstance(call_contract, dict):
                            contract_rows.append(call_contract)
                        largest_long_dte_trade = _pick_largest_long_dte_trade(largest_long_dte_trade, call_contract)
                    for p in puts:
                        p_px = _estimate_option_contract_price(
                            last_price=p.get("lastPrice"),
                            bid=p.get("bid"),
                            ask=p.get("ask"),
                            mark=p.get("mark"),
                        )
                        put_contract = _build_long_dte_trade_candidate(
                            symbol=symbol,
                            source="yahoo-chain",
                            expiry=fallback_expiry,
                            side="P",
                            strike=p.get("strike"),
                            volume=p.get("volume"),
                            contract_price=p_px,
                            contract_open_interest=p.get("openInterest"),
                            asof_utc=source_asof_utc,
                            contract_symbol=p.get("contractSymbol"),
                        )
                        if isinstance(put_contract, dict):
                            contract_rows.append(put_contract)
                        largest_long_dte_trade = _pick_largest_long_dte_trade(largest_long_dte_trade, put_contract)
                    totals = _yahoo_chain_totals(calls, puts)
                    expiry_rows.append({
                        "expiry": fallback_expiry,
                        "atmIV": _nearest_atm_iv(calls, puts, spot),
                        **totals,
                    })

        if not expiry_rows:
            raise RuntimeError("no usable options rows")

        call_vol = sum(r.get("callVol") or 0 for r in expiry_rows)
        put_vol = sum(r.get("putVol") or 0 for r in expiry_rows)
        call_oi = sum(r.get("callOI") or 0 for r in expiry_rows)
        put_oi = sum(r.get("putOI") or 0 for r in expiry_rows)
        call_prem = sum(float(r.get("callPremiumNotional") or 0.0) for r in expiry_rows)
        put_prem = sum(float(r.get("putPremiumNotional") or 0.0) for r in expiry_rows)
        total_oi = call_oi + put_oi

        # Near-ATM IV term slope proxy: back minus front (positive => upward term structure)
        iv_rows = [r for r in expiry_rows if isinstance(r.get("atmIV"), (int, float))]
        iv_term_slope = None
        if len(iv_rows) >= 2:
            iv_term_slope = float(iv_rows[1]["atmIV"] - iv_rows[0]["atmIV"])

        completeness = (len(expiry_rows) / attempted) if attempted else (1.0 if expiry_rows else 0.0)

        out = {
            "source": "yahoo-chain",
            "symbol": symbol,
            "spot": spot,
            "expiriesRequested": len(expiries),
            "expiriesAnalyzed": len(expiry_rows),
            "chainCompleteness": round(completeness, 3),
            "callVol": int(call_vol),
            "putVol": int(put_vol),
            "callOI": int(call_oi),
            "putOI": int(put_oi),
            "putCallVol": (put_vol / call_vol) if call_vol else None,
            "oiSkew": ((put_oi - call_oi) / total_oi) if total_oi else None,
            "callPremiumNotional": round(float(call_prem), 2),
            "putPremiumNotional": round(float(put_prem), 2),
            "putCallPremium": (float(put_prem) / float(call_prem)) if call_prem > 0 else None,
            "totalPremiumNotional": round(float(call_prem + put_prem), 2),
            "totalVol": int(call_vol + put_vol),
            "totalOI": int(total_oi),
            "atmIvTermSlope": iv_term_slope,
            "largestLongDteTrade": largest_long_dte_trade,
            "contractRows": contract_rows,
            "expiryRows": expiry_rows,
            "cache": {"used": False, "stale": False, "ageSec": 0},
            "sourceAsOfRaw": source_asof_raw,
            "sourceAsOfUtc": source_asof_utc.isoformat() if isinstance(source_asof_utc, datetime) else None,
        }
        _save_yahoo_options_cache(symbol, out)
        return out
    except Exception:
        # Graceful fallback: stale cache beats hard OFF when endpoint is temporarily rate-limited.
        if cached and cached.get("ageSec", 10**9) <= YAHOO_OPTIONS_CACHE_STALE_MAX_SEC:
            payload = cached.get("data") or {}
            if isinstance(payload, dict):
                payload = dict(payload)
                payload["source"] = payload.get("source", "yahoo-chain")
                payload["cache"] = {"used": True, "stale": True, "ageSec": int(cached.get("ageSec", 0))}
                return payload
        return None


def latest_options_flow_snapshot(symbol=PRIMARY_MARKET_PROXY_SYMBOL):
    try:
        conn = init_db()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT ts_utc, call_vol, put_vol, call_oi, put_oi, put_call_vol
            FROM options_flow_runs
            WHERE symbol = ?
            ORDER BY id DESC
            LIMIT 1
            """,
            (symbol,),
        )
        row = cur.fetchone()
        conn.close()
        if not row:
            return None
        return {
            "ts": row[0],
            "callVol": row[1] or 0,
            "putVol": row[2] or 0,
            "callOI": row[3] or 0,
            "putOI": row[4] or 0,
            "putCallVol": row[5],
        }
    except Exception:
        return None


def store_options_flow_snapshot(symbol, source, summary):
    if not summary:
        return False
    try:
        conn = init_db()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO options_flow_runs
            (ts_utc, symbol, source, call_vol, put_vol, call_oi, put_oi, put_call_vol, summary_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                datetime.now(timezone.utc).isoformat(),
                symbol,
                source,
                int(summary.get("callVol") or 0),
                int(summary.get("putVol") or 0),
                int(summary.get("callOI") or 0),
                int(summary.get("putOI") or 0),
                float(summary.get("putCallVol")) if isinstance(summary.get("putCallVol"), (int, float)) else None,
                json.dumps(summary),
            ),
        )
        conn.commit()
        conn.close()
        return True
    except Exception:
        return False


def store_options_universe_scan_rows(run_ts_utc, scan_rows, options_by_symbol):
    rows = scan_rows if isinstance(scan_rows, list) else []
    by_symbol = options_by_symbol if isinstance(options_by_symbol, dict) else {}
    if not rows:
        return {"stored": 0, "skipped": 0}
    run_ts = run_ts_utc.isoformat() if isinstance(run_ts_utc, datetime) else datetime.now(timezone.utc).isoformat()
    payload = []
    skipped = 0
    for row in rows:
        if not isinstance(row, dict):
            skipped += 1
            continue
        symbol = str(row.get("symbol") or "").strip().upper()
        if not symbol:
            skipped += 1
            continue
        summary = by_symbol.get(symbol)
        if not isinstance(summary, dict):
            summary = {}
        largest_trade = row.get("largestLongDteTrade")
        if not isinstance(largest_trade, dict):
            largest_trade = summary.get("largestLongDteTrade")
        row_source = summary.get("source") or row.get("mode")
        payload.append(
            (
                run_ts,
                symbol,
                row.get("sourceSessionDate") or summary.get("sourceSessionDate"),
                row.get("sourceFreshness") or summary.get("sourceFreshness"),
                row.get("state"),
                row.get("mode"),
                int(row.get("freeScore")) if isinstance(row.get("freeScore"), (int, float)) else None,
                str(row_source) if row_source else None,
                float(row.get("sourceAgeMinutes")) if isinstance(row.get("sourceAgeMinutes"), (int, float)) else None,
                int(summary.get("totalVol")) if isinstance(summary.get("totalVol"), (int, float)) else int(row.get("totalVol")) if isinstance(row.get("totalVol"), (int, float)) else None,
                int(summary.get("totalOI")) if isinstance(summary.get("totalOI"), (int, float)) else None,
                int(summary.get("callVol")) if isinstance(summary.get("callVol"), (int, float)) else None,
                int(summary.get("putVol")) if isinstance(summary.get("putVol"), (int, float)) else None,
                int(summary.get("callOI")) if isinstance(summary.get("callOI"), (int, float)) else None,
                int(summary.get("putOI")) if isinstance(summary.get("putOI"), (int, float)) else None,
                float(summary.get("putCallVol")) if isinstance(summary.get("putCallVol"), (int, float)) else None,
                float(summary.get("totalPremiumNotional")) if isinstance(summary.get("totalPremiumNotional"), (int, float)) else None,
                int(row.get("longDteTotalVol")) if isinstance(row.get("longDteTotalVol"), (int, float)) else None,
                float(row.get("longDteTotalPremiumNotional")) if isinstance(row.get("longDteTotalPremiumNotional"), (int, float)) else None,
                float(row.get("longDtePutCallVol")) if isinstance(row.get("longDtePutCallVol"), (int, float)) else None,
                float(row.get("longDtePutCallPremium")) if isinstance(row.get("longDtePutCallPremium"), (int, float)) else None,
                float(row.get("anomalyScore")) if isinstance(row.get("anomalyScore"), (int, float)) else None,
                str(row.get("bias") or "neutral"),
                int(row.get("directionalConfidencePct")) if isinstance(row.get("directionalConfidencePct"), (int, float)) else None,
                1 if row.get("trigger") else 0,
                str(row.get("significanceTier") or ""),
                json.dumps(largest_trade) if isinstance(largest_trade, dict) else None,
                json.dumps(summary) if isinstance(summary, dict) else None,
            )
        )
    if not payload:
        return {"stored": 0, "skipped": skipped}
    try:
        conn = init_db()
        cur = conn.cursor()
        cur.executemany(
            """
            INSERT INTO options_universe_scans (
                run_ts_utc, symbol, source_session_date, source_freshness, state, mode, free_score, source,
                source_age_minutes, total_vol, total_oi, call_vol, put_vol, call_oi, put_oi, put_call_vol,
                total_premium_notional, long_dte_total_vol, long_dte_total_premium_notional, long_dte_put_call_vol,
                long_dte_put_call_premium, anomaly_score, bias, directional_confidence_pct, trigger_flag,
                significance_tier, largest_trade_json, summary_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            payload,
        )
        conn.commit()
        conn.close()
        return {"stored": len(payload), "skipped": skipped}
    except Exception as e:
        return {"stored": 0, "skipped": skipped, "error": _err_text(e)}


def store_options_contract_snapshots(run_ts_utc, contract_rows_by_symbol, options_by_symbol):
    rows_by_symbol = contract_rows_by_symbol if isinstance(contract_rows_by_symbol, dict) else {}
    by_symbol = options_by_symbol if isinstance(options_by_symbol, dict) else {}
    if not rows_by_symbol:
        return {"stored": 0, "skipped": 0}
    run_ts = run_ts_utc.isoformat() if isinstance(run_ts_utc, datetime) else datetime.now(timezone.utc).isoformat()
    payload = []
    skipped = 0
    for symbol, contract_rows in rows_by_symbol.items():
        symbol_key = str(symbol or "").strip().upper()
        summary = by_symbol.get(symbol_key) if isinstance(by_symbol.get(symbol_key), dict) else {}
        source_session_date = _coerce_iso_date(summary.get("sourceSessionDate"))
        source_freshness = str(summary.get("sourceFreshness") or "") or None
        for row in (contract_rows or []):
            if not isinstance(row, dict):
                skipped += 1
                continue
            contract_key = str(row.get("contractKey") or "").strip().upper()
            if not symbol_key or not contract_key:
                skipped += 1
                continue
            payload.append(
                (
                    run_ts,
                    source_session_date,
                    source_freshness,
                    symbol_key,
                    contract_key,
                    str(row.get("contractSymbol") or "") or None,
                    str(row.get("source") or "") or None,
                    str(row.get("side") or "") or None,
                    _coerce_iso_date(row.get("expiryDate")),
                    float(row.get("strike")) if isinstance(row.get("strike"), (int, float)) else None,
                    int(row.get("dte")) if isinstance(row.get("dte"), (int, float)) else None,
                    int(row.get("contractOpenInterest")) if isinstance(row.get("contractOpenInterest"), (int, float)) else None,
                    int(row.get("volume")) if isinstance(row.get("volume"), (int, float)) else None,
                    float(row.get("contractPrice")) if isinstance(row.get("contractPrice"), (int, float)) else None,
                    float(row.get("premiumNotional")) if isinstance(row.get("premiumNotional"), (int, float)) else None,
                    json.dumps(
                        {
                            **row,
                            "sourceSessionDate": source_session_date,
                            "sourceFreshness": source_freshness,
                        }
                    ),
                )
            )
    if not payload:
        return {"stored": 0, "skipped": skipped}
    try:
        conn = init_db()
        cur = conn.cursor()
        cur.executemany(
            """
            INSERT INTO options_contract_snapshots (
                run_ts_utc, source_session_date, source_freshness, symbol, contract_key, contract_symbol,
                source, side, expiry_date, strike, dte, open_interest, volume, contract_price,
                premium_notional, payload_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            payload,
        )
        conn.commit()
        conn.close()
        return {"stored": len(payload), "skipped": skipped}
    except Exception as e:
        return {"stored": 0, "skipped": skipped, "error": _err_text(e)}


def load_options_source_health(lookback_runs=24):
    try:
        conn = init_db()
        cur = conn.cursor()
        cur.execute("SELECT payload_json FROM heartbeat_runs ORDER BY id DESC LIMIT ?", (int(max(1, lookback_runs)),))
        rows = cur.fetchall()
        conn.close()
    except Exception:
        return {"status": "unavailable", "lookbackRuns": int(max(1, lookback_runs))}

    if not rows:
        return {"status": "no-history", "lookbackRuns": int(max(1, lookback_runs))}

    sources = {}
    state_counts = {"OFF": 0, "DEGRADED": 0, "ON_FREE": 0}
    on_free = 0
    off = 0

    for (payload_json,) in rows:
        try:
            payload = json.loads(payload_json)
        except Exception:
            continue
        mode = payload.get("optionsMode") or "unknown"
        st = payload.get("optionsState") or "OFF"
        state_counts[st] = state_counts.get(st, 0) + 1
        if st == "ON_FREE":
            on_free += 1
        if st == "OFF":
            off += 1
        src = str((payload.get("optionsSummary") or {}).get("source") or mode)
        bucket = sources.setdefault(src, {"runs": 0, "onFree": 0, "degraded": 0, "off": 0})
        bucket["runs"] += 1
        if st == "ON_FREE":
            bucket["onFree"] += 1
        elif st == "DEGRADED":
            bucket["degraded"] += 1
        else:
            bucket["off"] += 1

    total = sum(v["runs"] for v in sources.values()) or 1
    source_rows = []
    for src, vals in sources.items():
        source_rows.append({
            "source": src,
            "runs": vals["runs"],
            "share": round(vals["runs"] / total, 3),
            "onFreeRate": round(vals["onFree"] / max(1, vals["runs"]), 3),
            "degradedRate": round(vals["degraded"] / max(1, vals["runs"]), 3),
            "offRate": round(vals["off"] / max(1, vals["runs"]), 3),
        })
    source_rows.sort(key=lambda x: x["runs"], reverse=True)

    return {
        "status": "ok",
        "lookbackRuns": len(rows),
        "stateCounts": state_counts,
        "onFreeRate": round(on_free / max(1, len(rows)), 3),
        "offRate": round(off / max(1, len(rows)), 3),
        "bySource": source_rows,
    }


def _coerce_iso_date(raw):
    s = str(raw or "").strip()
    if not s:
        return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s
    dt = _parse_expiry_utc(raw, s)
    if isinstance(dt, datetime):
        return dt.date().isoformat()
    return None


def _normalize_strike_token(strike):
    val = _to_float(strike)
    if not isinstance(val, (int, float)):
        return None
    txt = f"{float(val):.4f}".rstrip("0").rstrip(".")
    return txt if txt else "0"


def _build_options_followup_id(*, source_session_date, symbol, anchor_side, anchor_expiry_date, anchor_strike):
    strike_txt = _normalize_strike_token(anchor_strike) or "na"
    side = _normalize_option_side(anchor_side) or "NA"
    session = _coerce_iso_date(source_session_date) or "unknown"
    expiry = _coerce_iso_date(anchor_expiry_date) or "unknown"
    sym = str(symbol or "").strip().upper() or "UNKNOWN"
    return f"{session}|{sym}|{side}|{expiry}|{strike_txt}"


def _expected_anchor_side(bias, anchor_side):
    side = _normalize_option_side(anchor_side)
    if side:
        return side
    bias_norm = str(bias or "").strip().lower()
    if bias_norm == "bullish":
        return "CALL"
    if bias_norm == "bearish":
        return "PUT"
    return None


def _summary_expiry_side_oi(summary, anchor_expiry_date):
    target = _coerce_iso_date(anchor_expiry_date)
    if not target or not isinstance(summary, dict):
        return {"callOI": None, "putOI": None}
    for row in (summary.get("expiryRows") or []):
        row_date = _coerce_iso_date(row.get("expiry") or row.get("expiryLabel"))
        if row_date != target:
            continue
        call_oi = row.get("callOI")
        put_oi = row.get("putOI")
        return {
            "callOI": int(call_oi) if isinstance(call_oi, (int, float)) else None,
            "putOI": int(put_oi) if isinstance(put_oi, (int, float)) else None,
        }
    return {"callOI": None, "putOI": None}


def register_options_trigger_followups(run_ts_utc, trigger_candidates, options_by_symbol):
    out = {"registered": 0, "duplicates": 0, "skipped": 0}
    rows = trigger_candidates if isinstance(trigger_candidates, list) else []
    if not rows:
        return out

    created_ts = run_ts_utc.isoformat() if isinstance(run_ts_utc, datetime) else datetime.now(timezone.utc).isoformat()
    conn = None
    try:
        conn = init_db()
        cur = conn.cursor()
        for row in rows[:OPTIONS_TRIGGER_FOLLOWUP_MAX_PER_RUN]:
            if not isinstance(row, dict) or not row.get("trigger"):
                out["skipped"] += 1
                continue
            symbol = str(row.get("symbol") or "").strip().upper()
            summary = options_by_symbol.get(symbol) if isinstance(options_by_symbol, dict) else None
            if not symbol or not isinstance(summary, dict):
                out["skipped"] += 1
                continue
            source_session_date = _coerce_iso_date(row.get("sourceSessionDate") or summary.get("sourceSessionDate"))
            if not source_session_date:
                out["skipped"] += 1
                continue

            anchor = row.get("largestLongDteTrade") if isinstance(row.get("largestLongDteTrade"), dict) else summary.get("largestLongDteTrade")
            anchor = anchor if isinstance(anchor, dict) else {}
            anchor_side = _expected_anchor_side(row.get("bias"), anchor.get("side"))
            anchor_expiry_date = _coerce_iso_date(anchor.get("expiryDate"))
            if not anchor_side or not anchor_expiry_date:
                out["skipped"] += 1
                continue

            anchor_side_oi = _summary_expiry_side_oi(summary, anchor_expiry_date)
            baseline_anchor_call_oi = anchor_side_oi.get("callOI")
            baseline_anchor_put_oi = anchor_side_oi.get("putOI")
            baseline_anchor_side_oi = baseline_anchor_call_oi if anchor_side == "CALL" else baseline_anchor_put_oi

            long_flow = (summary.get("expiryFlow") or {}).get("longDte") or {}
            followup_id = _build_options_followup_id(
                source_session_date=source_session_date,
                symbol=symbol,
                anchor_side=anchor_side,
                anchor_expiry_date=anchor_expiry_date,
                anchor_strike=anchor.get("strike"),
            )
            cur.execute(
                """
                INSERT OR IGNORE INTO options_trigger_followups (
                    followup_id, created_ts_utc, source_run_ts_utc, source_session_date,
                    symbol, bias, anomaly_score, direction_confidence_pct, trigger_text,
                    anchor_side, anchor_expiry_date, anchor_strike, anchor_dte, anchor_contract_symbol,
                    anchor_contract_open_interest, anchor_volume, anchor_premium_notional,
                    baseline_total_oi, baseline_call_oi, baseline_put_oi,
                    baseline_long_call_oi, baseline_long_put_oi,
                    baseline_anchor_call_oi, baseline_anchor_put_oi, baseline_anchor_side_oi,
                    payload_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    followup_id,
                    created_ts,
                    str(summary.get("capturedAtUtc") or created_ts),
                    source_session_date,
                    symbol,
                    str(row.get("bias") or "neutral"),
                    float(row.get("anomalyScore")) if isinstance(row.get("anomalyScore"), (int, float)) else None,
                    int(row.get("directionalConfidencePct")) if isinstance(row.get("directionalConfidencePct"), (int, float)) else None,
                    str(row.get("trigger") or ""),
                    anchor_side,
                    anchor_expiry_date,
                    float(anchor.get("strike")) if isinstance(anchor.get("strike"), (int, float)) else None,
                    int(anchor.get("dte")) if isinstance(anchor.get("dte"), (int, float)) else None,
                    str(anchor.get("contractSymbol") or "") or None,
                    int(anchor.get("contractOpenInterest")) if isinstance(anchor.get("contractOpenInterest"), (int, float)) else None,
                    int(anchor.get("volume")) if isinstance(anchor.get("volume"), (int, float)) else None,
                    float(anchor.get("premiumNotional")) if isinstance(anchor.get("premiumNotional"), (int, float)) else None,
                    int(summary.get("totalOI")) if isinstance(summary.get("totalOI"), (int, float)) else None,
                    int(summary.get("callOI")) if isinstance(summary.get("callOI"), (int, float)) else None,
                    int(summary.get("putOI")) if isinstance(summary.get("putOI"), (int, float)) else None,
                    int(long_flow.get("callOI")) if isinstance(long_flow.get("callOI"), (int, float)) else None,
                    int(long_flow.get("putOI")) if isinstance(long_flow.get("putOI"), (int, float)) else None,
                    baseline_anchor_call_oi,
                    baseline_anchor_put_oi,
                    baseline_anchor_side_oi,
                    json.dumps(
                        {
                            "sourceFreshness": summary.get("sourceFreshness"),
                            "offhoursPriorSessionAllowed": bool(summary.get("offhoursPriorSessionAllowed")),
                            "longDteTotalVol": row.get("longDteTotalVol"),
                            "longDteTotalPremiumNotional": row.get("longDteTotalPremiumNotional"),
                        }
                    ),
                ),
            )
            if cur.rowcount == 1:
                out["registered"] += 1
            else:
                out["duplicates"] += 1
        conn.commit()
    except Exception as e:
        out["error"] = _err_text(e)
    finally:
        try:
            if conn is not None:
                conn.close()
        except Exception:
            pass
    return out


def _followup_oi_delta_threshold(baseline_anchor_side_oi):
    base = int(baseline_anchor_side_oi or 0)
    rel = int(math.ceil(max(0.0, float(base)) * float(OPTIONS_TRIGGER_FOLLOWUP_OI_DELTA_PCT_MIN)))
    return max(int(OPTIONS_TRIGGER_FOLLOWUP_OI_DELTA_MIN), rel)


def _followup_contract_oi_delta_threshold(baseline_contract_oi):
    base = int(baseline_contract_oi or 0)
    rel = int(math.ceil(max(0.0, float(base)) * float(OPTIONS_TRIGGER_FOLLOWUP_CONTRACT_OI_DELTA_PCT_MIN)))
    return max(int(OPTIONS_TRIGGER_FOLLOWUP_CONTRACT_OI_DELTA_MIN), rel)


def _load_latest_options_universe_summary_after_session(symbol, source_session_date, run_ts_utc=None):
    symbol_key = str(symbol or "").strip().upper()
    source_session_key = _coerce_iso_date(source_session_date)
    if not symbol_key or not source_session_key:
        return None
    run_ts = run_ts_utc.isoformat() if isinstance(run_ts_utc, datetime) else None
    try:
        conn = init_db()
        cur = conn.cursor()
        if run_ts:
            cur.execute(
                """
                SELECT summary_json
                FROM options_universe_scans
                WHERE symbol = ?
                  AND source_session_date > ?
                  AND run_ts_utc <= ?
                ORDER BY source_session_date DESC, run_ts_utc DESC
                LIMIT 1
                """,
                (symbol_key, source_session_key, run_ts),
            )
        else:
            cur.execute(
                """
                SELECT summary_json
                FROM options_universe_scans
                WHERE symbol = ?
                  AND source_session_date > ?
                ORDER BY source_session_date DESC, run_ts_utc DESC
                LIMIT 1
                """,
                (symbol_key, source_session_key),
            )
        row = cur.fetchone()
        conn.close()
        if not row or not row[0]:
            return None
        payload = json.loads(row[0])
        return payload if isinstance(payload, dict) else None
    except Exception:
        return None


def _load_latest_contract_snapshot_after_session(contract_key, source_session_date, run_ts_utc=None):
    contract_key_norm = str(contract_key or "").strip().upper()
    source_session_key = _coerce_iso_date(source_session_date)
    if not contract_key_norm or not source_session_key:
        return None
    run_ts = run_ts_utc.isoformat() if isinstance(run_ts_utc, datetime) else None
    try:
        conn = init_db()
        cur = conn.cursor()
        if run_ts:
            cur.execute(
                """
                SELECT payload_json
                FROM options_contract_snapshots
                WHERE contract_key = ?
                  AND source_session_date > ?
                  AND run_ts_utc <= ?
                ORDER BY source_session_date DESC, run_ts_utc DESC
                LIMIT 1
                """,
                (contract_key_norm, source_session_key, run_ts),
            )
        else:
            cur.execute(
                """
                SELECT payload_json
                FROM options_contract_snapshots
                WHERE contract_key = ?
                  AND source_session_date > ?
                ORDER BY source_session_date DESC, run_ts_utc DESC
                LIMIT 1
                """,
                (contract_key_norm, source_session_key),
            )
        row = cur.fetchone()
        conn.close()
        if not row or not row[0]:
            return None
        payload = json.loads(row[0])
        return payload if isinstance(payload, dict) else None
    except Exception:
        return None


def evaluate_options_trigger_followups(options_by_symbol, run_ts_utc, contract_rows_by_symbol=None):
    out = {
        "checked": 0,
        "confirmed": 0,
        "rejected": 0,
        "failed": 0,
        "unresolved": 0,
        "notReady": 0,
        "missingSymbol": 0,
        "historyFallbackUsed": 0,
        "contractHistoryUsed": 0,
        "pending": 0,
        "activeConfirmed": 0,
        "latestEvaluations": [],
    }
    contract_index_by_symbol = {
        str(symbol or "").strip().upper(): _index_contract_rows(rows)
        for symbol, rows in (contract_rows_by_symbol or {}).items()
    }
    conn = None
    try:
        conn = init_db()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT
                followup_id,
                source_session_date,
                symbol,
                bias,
                anchor_side,
                anchor_expiry_date,
                anchor_strike,
                anchor_contract_symbol,
                anchor_contract_open_interest,
                baseline_anchor_side_oi,
                baseline_anchor_call_oi,
                baseline_anchor_put_oi,
                status,
                check_session_date
            FROM options_trigger_followups
            WHERE status IN ('pending', 'confirmed')
            ORDER BY created_ts_utc ASC
            LIMIT ?
            """,
            (int(OPTIONS_TRIGGER_FOLLOWUP_PENDING_SCAN_LIMIT),),
        )
        pending_rows = cur.fetchall()

        check_ts = run_ts_utc.isoformat() if isinstance(run_ts_utc, datetime) else datetime.now(timezone.utc).isoformat()
        for row in pending_rows:
            (
                followup_id,
                source_session_date,
                symbol,
                bias,
                anchor_side,
                anchor_expiry_date,
                anchor_strike,
                anchor_contract_symbol,
                anchor_contract_open_interest,
                baseline_anchor_side_oi,
                baseline_anchor_call_oi,
                baseline_anchor_put_oi,
                prior_status,
                prior_check_session_date,
            ) = row
            symbol_key = str(symbol or "").upper()
            source_session_key = _coerce_iso_date(source_session_date)
            anchor_contract_key = _build_contract_key(symbol_key, anchor_expiry_date, anchor_side, anchor_strike)
            summary = options_by_symbol.get(symbol_key) if isinstance(options_by_symbol, dict) else None
            current_session_date = _coerce_iso_date(summary.get("sourceSessionDate")) if isinstance(summary, dict) else None
            evaluation_source = "current-run"
            if not source_session_key:
                out["notReady"] += 1
                continue
            if not isinstance(summary, dict) or not current_session_date or current_session_date <= source_session_key:
                history_summary = _load_latest_options_universe_summary_after_session(
                    symbol_key,
                    source_session_key,
                    run_ts_utc=run_ts_utc,
                )
                if isinstance(history_summary, dict):
                    summary = history_summary
                    current_session_date = _coerce_iso_date(summary.get("sourceSessionDate"))
                    evaluation_source = "historical-scan"
                    out["historyFallbackUsed"] += 1
            contract_snapshot = None
            contract_source = "unavailable"
            current_contract_rows = contract_index_by_symbol.get(symbol_key) or {}
            if anchor_contract_key and current_session_date and current_session_date > source_session_key:
                contract_snapshot = current_contract_rows.get(anchor_contract_key)
                if isinstance(contract_snapshot, dict):
                    contract_source = "current-run"
            if not isinstance(contract_snapshot, dict) and anchor_contract_key:
                history_contract = _load_latest_contract_snapshot_after_session(
                    anchor_contract_key,
                    source_session_key,
                    run_ts_utc=run_ts_utc,
                )
                if isinstance(history_contract, dict):
                    contract_snapshot = history_contract
                    contract_source = "historical-scan"
                    out["contractHistoryUsed"] += 1
                    contract_session_date = _coerce_iso_date(contract_snapshot.get("sourceSessionDate"))
                    if not current_session_date or (contract_session_date and contract_session_date > current_session_date):
                        current_session_date = contract_session_date
            if not isinstance(summary, dict) and not isinstance(contract_snapshot, dict):
                out["missingSymbol"] += 1
                continue
            if not current_session_date or current_session_date <= source_session_key:
                out["notReady"] += 1
                continue
            prior_check_key = _coerce_iso_date(prior_check_session_date)
            if str(prior_status or "").strip().lower() == "confirmed" and prior_check_key and current_session_date <= prior_check_key:
                out["notReady"] += 1
                continue

            summary = summary if isinstance(summary, dict) else {}
            anchor_side_norm = _expected_anchor_side(bias, anchor_side)
            anchor_expiry_key = _coerce_iso_date(anchor_expiry_date)
            anchor_oi = _summary_expiry_side_oi(summary, anchor_expiry_key)
            current_anchor_call_oi = anchor_oi.get("callOI")
            current_anchor_put_oi = anchor_oi.get("putOI")
            current_anchor_side_oi = current_anchor_call_oi if anchor_side_norm == "CALL" else current_anchor_put_oi

            baseline_side_val = int(baseline_anchor_side_oi) if isinstance(baseline_anchor_side_oi, (int, float)) else None
            oi_delta_anchor_side = None
            oi_delta_anchor_side_pct = None
            expiry_threshold = _followup_oi_delta_threshold(baseline_side_val or 0)
            if isinstance(current_anchor_side_oi, int) and isinstance(baseline_side_val, int):
                oi_delta_anchor_side = int(current_anchor_side_oi - baseline_side_val)
                if baseline_side_val > 0:
                    oi_delta_anchor_side_pct = float(oi_delta_anchor_side / max(1.0, float(baseline_side_val)))

            current_anchor_contract_open_interest = None
            oi_delta_anchor_contract = None
            anchor_contract_symbol_norm = str(anchor_contract_symbol or "").strip().upper()
            contract_threshold = _followup_contract_oi_delta_threshold(anchor_contract_open_interest or 0)
            if isinstance(contract_snapshot, dict):
                cur_contract_oi = contract_snapshot.get("contractOpenInterest")
                if isinstance(cur_contract_oi, (int, float)):
                    current_anchor_contract_open_interest = int(cur_contract_oi)
                    if isinstance(anchor_contract_open_interest, (int, float)):
                        oi_delta_anchor_contract = int(current_anchor_contract_open_interest - int(anchor_contract_open_interest))

            prior_status_norm = str(prior_status or "pending").strip().lower()
            status = "unresolved"
            verdict = "insufficient-data"
            verdict_score = 50
            verdict_reason = "No comparable anchor OI snapshot available for this session."
            verification_model = "expiry-side-oi"
            if isinstance(oi_delta_anchor_contract, int):
                verification_model = "contract-oi"
                ratio = float(oi_delta_anchor_contract / max(1.0, float(contract_threshold)))
                verdict_score = int(clamp(round(50.0 + (ratio * 24.0)), 0, 100))
                if oi_delta_anchor_contract >= contract_threshold:
                    status = "confirmed"
                    verdict = "opening-follow-through" if prior_status_norm != "confirmed" else "still-confirmed"
                elif oi_delta_anchor_contract <= -contract_threshold:
                    if prior_status_norm == "confirmed":
                        status = "failed"
                        verdict = "failed-follow-through"
                    else:
                        status = "rejected"
                        verdict = "likely-closing-or-roll"
                else:
                    status = "confirmed" if prior_status_norm == "confirmed" else "unresolved"
                    verdict = "still-confirmed" if prior_status_norm == "confirmed" else "flat-follow-through"
                baseline_txt = (
                    f"{int(anchor_contract_open_interest):,}"
                    if isinstance(anchor_contract_open_interest, (int, float))
                    else "n/a"
                )
                current_txt = f"{current_anchor_contract_open_interest:,}" if isinstance(current_anchor_contract_open_interest, int) else "n/a"
                verdict_reason = (
                    f"Anchor contract OI moved {oi_delta_anchor_contract:+,} "
                    f"(baseline {baseline_txt} -> current {current_txt}; threshold {contract_threshold:,})."
                )
                if isinstance(oi_delta_anchor_side, int):
                    verdict_reason = f"{verdict_reason} Expiry-side OI {oi_delta_anchor_side:+,}."
            elif isinstance(oi_delta_anchor_side, int):
                ratio = float(oi_delta_anchor_side / max(1.0, float(expiry_threshold)))
                verdict_score = int(clamp(round(50.0 + (ratio * 24.0)), 0, 100))
                if oi_delta_anchor_side >= expiry_threshold:
                    status = "confirmed"
                    verdict = "opening-follow-through" if prior_status_norm != "confirmed" else "still-confirmed"
                elif oi_delta_anchor_side <= -expiry_threshold:
                    if prior_status_norm == "confirmed":
                        status = "failed"
                        verdict = "failed-follow-through"
                    else:
                        status = "rejected"
                        verdict = "likely-closing-or-roll"
                else:
                    status = "confirmed" if prior_status_norm == "confirmed" else "unresolved"
                    verdict = "still-confirmed" if prior_status_norm == "confirmed" else "flat-follow-through"
                baseline_txt = f"{baseline_side_val:,}" if isinstance(baseline_side_val, int) else "n/a"
                current_txt = f"{current_anchor_side_oi:,}" if isinstance(current_anchor_side_oi, int) else "n/a"
                verdict_reason = (
                    f"Anchor {anchor_side_norm or 'side'} expiry OI moved {oi_delta_anchor_side:+,} "
                    f"(baseline {baseline_txt} -> current {current_txt}; threshold {expiry_threshold:,})."
                )

            long_flow = (summary.get("expiryFlow") or {}).get("longDte") or {}
            cur.execute(
                """
                UPDATE options_trigger_followups
                SET
                    status = ?,
                    check_ts_utc = ?,
                    check_session_date = ?,
                    current_total_oi = ?,
                    current_call_oi = ?,
                    current_put_oi = ?,
                    current_long_call_oi = ?,
                    current_long_put_oi = ?,
                    current_anchor_call_oi = ?,
                    current_anchor_put_oi = ?,
                    current_anchor_side_oi = ?,
                    oi_delta_anchor_side = ?,
                    oi_delta_anchor_side_pct = ?,
                    current_anchor_contract_open_interest = ?,
                    oi_delta_anchor_contract = ?,
                    verdict = ?,
                    verdict_score = ?,
                    verdict_reason = ?,
                    payload_json = ?
                WHERE followup_id = ?
                """,
                (
                    status,
                    check_ts,
                    current_session_date,
                    int(summary.get("totalOI")) if isinstance(summary.get("totalOI"), (int, float)) else None,
                    int(summary.get("callOI")) if isinstance(summary.get("callOI"), (int, float)) else None,
                    int(summary.get("putOI")) if isinstance(summary.get("putOI"), (int, float)) else None,
                    int(long_flow.get("callOI")) if isinstance(long_flow.get("callOI"), (int, float)) else None,
                    int(long_flow.get("putOI")) if isinstance(long_flow.get("putOI"), (int, float)) else None,
                    current_anchor_call_oi,
                    current_anchor_put_oi,
                    current_anchor_side_oi,
                    oi_delta_anchor_side,
                    round(float(oi_delta_anchor_side_pct), 4) if isinstance(oi_delta_anchor_side_pct, float) else None,
                    current_anchor_contract_open_interest,
                    oi_delta_anchor_contract,
                    verdict,
                    verdict_score,
                    verdict_reason,
                    json.dumps(
                        {
                            "sourceFreshness": summary.get("sourceFreshness") if isinstance(summary, dict) else None,
                            "offhoursPriorSessionAllowed": bool((summary or {}).get("offhoursPriorSessionAllowed")),
                            "currentSourceSessionDate": current_session_date,
                            "evaluationSource": evaluation_source,
                            "contractEvaluationSource": contract_source,
                            "verificationModel": verification_model,
                        }
                    ),
                    followup_id,
                ),
            )

            out["checked"] += 1
            if status == "confirmed":
                out["confirmed"] += 1
            elif status == "rejected":
                out["rejected"] += 1
            elif status == "failed":
                out["failed"] += 1
            else:
                out["unresolved"] += 1
            out["latestEvaluations"].append(
                {
                    "followupId": followup_id,
                    "symbol": symbol_key,
                    "bias": str(bias or "neutral").lower(),
                    "sourceSessionDate": source_session_key,
                    "checkSessionDate": current_session_date,
                    "status": status,
                    "verdict": verdict,
                    "verdictScore": verdict_score,
                    "verdictReason": verdict_reason,
                    "evaluationSource": evaluation_source,
                    "contractEvaluationSource": contract_source,
                    "verificationModel": verification_model,
                    "anchor": {
                        "side": anchor_side_norm,
                        "expiryDate": anchor_expiry_key,
                        "strike": float(anchor_strike) if isinstance(anchor_strike, (int, float)) else None,
                        "contractSymbol": anchor_contract_symbol_norm or None,
                        "contractKey": anchor_contract_key,
                    },
                    "oiDeltaAnchorSide": oi_delta_anchor_side,
                    "oiDeltaAnchorSidePct": round(float(oi_delta_anchor_side_pct), 4) if isinstance(oi_delta_anchor_side_pct, float) else None,
                    "oiDeltaAnchorContract": oi_delta_anchor_contract,
                }
            )

        out["latestEvaluations"] = sorted(
            out["latestEvaluations"],
            key=lambda x: (
                4 if x.get("status") == "confirmed" else 3 if x.get("status") == "failed" else 2 if x.get("status") == "rejected" else 1,
                int(x.get("verdictScore") or 0),
            ),
            reverse=True,
        )[:10]
        cur.execute("SELECT COUNT(*) FROM options_trigger_followups WHERE status = 'pending'")
        row = cur.fetchone()
        out["pending"] = int((row or [0])[0] or 0)
        cur.execute("SELECT COUNT(*) FROM options_trigger_followups WHERE status = 'confirmed'")
        row = cur.fetchone()
        out["activeConfirmed"] = int((row or [0])[0] or 0)
        conn.commit()
    except Exception as e:
        out["error"] = _err_text(e)
    finally:
        try:
            if conn is not None:
                conn.close()
        except Exception:
            pass
    return out


def load_followup_tracking_snapshot(max_days=5, active_limit=12):
    out = {
        "status": "ok",
        "windowDays": int(max(1, max_days)),
        "days": [],
        "activeConfirmed": [],
        "activeConfirmedCount": 0,
    }
    conn = None
    try:
        conn = init_db()
        cur = conn.cursor()
        today_key = datetime.now(NY_TZ).date().isoformat()
        cur.execute(
            """
            SELECT DISTINCT check_session_date
            FROM options_trigger_followups
            WHERE check_session_date IS NOT NULL
              AND check_session_date <= ?
              AND status IN ('confirmed', 'rejected', 'failed')
            ORDER BY check_session_date DESC
            LIMIT ?
            """,
            (today_key, int(max(1, max_days))),
        )
        days = [str((row or [None])[0]) for row in (cur.fetchall() or []) if row and row[0]]
        for day in days:
            cur.execute(
                """
                SELECT status, COUNT(*)
                FROM options_trigger_followups
                WHERE check_session_date = ?
                  AND status IN ('confirmed', 'rejected', 'failed')
                GROUP BY status
                """,
                (day,),
            )
            counts = {str(r[0]): int(r[1] or 0) for r in (cur.fetchall() or [])}
            cur.execute(
                """
                SELECT symbol, status
                FROM options_trigger_followups
                WHERE check_session_date = ?
                  AND status IN ('confirmed', 'rejected', 'failed')
                ORDER BY anomaly_score DESC, symbol ASC
                """,
                (day,),
            )
            rows = cur.fetchall() or []
            day_item = {
                "date": day,
                "confirmed": int(counts.get("confirmed") or 0),
                "rejected": int(counts.get("rejected") or 0),
                "failed": int(counts.get("failed") or 0),
                "symbols": {
                    "confirmed": [str(r[0]) for r in rows if str(r[1]) == "confirmed"],
                    "rejected": [str(r[0]) for r in rows if str(r[1]) == "rejected"],
                    "failed": [str(r[0]) for r in rows if str(r[1]) == "failed"],
                },
            }
            out["days"].append(day_item)

        cur.execute(
            """
            SELECT
                symbol,
                bias,
                source_session_date,
                check_session_date,
                anchor_side,
                anchor_expiry_date,
                anchor_strike,
                oi_delta_anchor_contract,
                oi_delta_anchor_side,
                verdict,
                verdict_reason
            FROM options_trigger_followups
            WHERE status = 'confirmed'
              AND (check_session_date IS NULL OR check_session_date <= ?)
            ORDER BY check_session_date DESC, anomaly_score DESC
            LIMIT ?
            """,
            (today_key, int(max(1, active_limit))),
        )
        active_rows = cur.fetchall() or []
        for r in active_rows:
            out["activeConfirmed"].append(
                {
                    "symbol": r[0],
                    "bias": r[1],
                    "sourceSessionDate": r[2],
                    "checkSessionDate": r[3],
                    "anchor": {
                        "side": r[4],
                        "expiryDate": r[5],
                        "strike": r[6],
                    },
                    "oiDeltaAnchorContract": r[7],
                    "oiDeltaAnchorSide": r[8],
                    "verdict": r[9],
                    "verdictReason": r[10],
                }
            )
        cur.execute(
            "SELECT COUNT(*) FROM options_trigger_followups WHERE status = 'confirmed' AND (check_session_date IS NULL OR check_session_date <= ?)",
            (today_key,),
        )
        row = cur.fetchone()
        out["activeConfirmedCount"] = int((row or [0])[0] or 0)
    except Exception as e:
        out["status"] = "error"
        out["error"] = _err_text(e)
    finally:
        try:
            if conn is not None:
                conn.close()
        except Exception:
            pass
    return out


def _options_source_order(symbol_idx, run_ts_utc):
    base = ["cboe", "nasdaq", "yahoo"]
    mode = OPTIONS_SOURCE_ROTATION_MODE
    if mode in {"round_robin", "rotate", "rotating"}:
        day_seed = 0
        if isinstance(run_ts_utc, datetime):
            try:
                day_seed = int(run_ts_utc.astimezone(NY_TZ).strftime("%j"))
            except Exception:
                day_seed = 0
        shift = int((symbol_idx + day_seed) % len(base))
        return base[shift:] + base[:shift]
    return list(base)


def collect_options_universe(symbols, run_ts_utc):
    rows = []
    contract_rows_by_symbol = {}
    freeze_blob = _load_options_session_freeze()
    fallback_policy = {
        "sourceRotationMode": OPTIONS_SOURCE_ROTATION_MODE,
        "nasdaqLimit": int(max(0, OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT)),
        "yahooLimit": int(max(0, OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT)),
        "limitByAttempts": True,
    }
    fallback_stats = {
        "symbolsScanned": 0,
        "cboeAttempts": 0,
        "nasdaqAttempts": 0,
        "yahooAttempts": 0,
        "cboeHits": 0,
        "nasdaqHits": 0,
        "yahooHits": 0,
        "noData": 0,
        "nasdaqSkippedByLimit": 0,
        "yahooSkippedByLimit": 0,
    }
    provider_attempts = {"cboe": 0, "nasdaq": 0, "yahoo": 0}
    scan_started_mono = time.monotonic()
    state_counts = {"ON_FREE": 0, "DEGRADED": 0, "OFF": 0}
    _write_heartbeat_progress(
        "options-scan-start",
        {
            "scanned": 0,
            "total": int(len(symbols)),
            "elapsedSec": 0.0,
            "scanStats": dict(fallback_stats),
            "stateCounts": dict(state_counts),
        },
        force_log=True,
    )

    for symbol_idx, symbol in enumerate(symbols):
        fallback_stats["symbolsScanned"] += 1
        options_mode = "fallback-proxy"
        options_state = "OFF"
        options_summary = None
        options_free_score = 0
        prev_opt = latest_options_flow_snapshot(symbol)
        options_sources_attempted = []
        options_sources_skipped = []
        contract_rows = []
        source_order = _options_source_order(symbol_idx, run_ts_utc)
        symbol_fallback_policy = {
            "index": symbol_idx,
            "sourceOrder": list(source_order),
            "nasdaqLimit": fallback_policy["nasdaqLimit"],
            "yahooLimit": fallback_policy["yahooLimit"],
            "providerAttemptsBefore": dict(provider_attempts),
        }

        opt = None
        for provider in source_order:
            if provider == "cboe":
                provider_attempts["cboe"] += 1
                fallback_stats["cboeAttempts"] += 1
                options_sources_attempted.append("cboe-delayed")
                opt = fetch_cboe_options_summary(symbol)
                if opt:
                    fallback_stats["cboeHits"] += 1
                    break
                continue
            if provider == "nasdaq":
                nasdaq_limit = int(fallback_policy["nasdaqLimit"] or 0)
                if nasdaq_limit <= 0 or int(provider_attempts["nasdaq"]) >= nasdaq_limit:
                    fallback_stats["nasdaqSkippedByLimit"] += 1
                    options_sources_skipped.append("nasdaq-chain(limit)")
                    continue
                provider_attempts["nasdaq"] += 1
                fallback_stats["nasdaqAttempts"] += 1
                options_sources_attempted.append("nasdaq-chain")
                opt = fetch_nasdaq_options_summary(symbol)
                if opt:
                    fallback_stats["nasdaqHits"] += 1
                    break
                continue
            if provider == "yahoo":
                if not YAHOO_NETWORK_ENABLED:
                    fallback_stats["yahooSkippedByLimit"] += 1
                    options_sources_skipped.append("yahoo-chain(disabled)")
                    continue
                yahoo_limit = int(fallback_policy["yahooLimit"] or 0)
                if yahoo_limit <= 0 or int(provider_attempts["yahoo"]) >= yahoo_limit:
                    fallback_stats["yahooSkippedByLimit"] += 1
                    options_sources_skipped.append("yahoo-chain(limit)")
                    continue
                provider_attempts["yahoo"] += 1
                fallback_stats["yahooAttempts"] += 1
                options_sources_attempted.append("yahoo-chain")
                opt = fetch_yahoo_options_summary(symbol, max_expiries=YAHOO_OPTIONS_MAX_EXPIRIES)
                if opt:
                    fallback_stats["yahooHits"] += 1
                    break
                continue
        symbol_fallback_policy["providerAttemptsAfter"] = dict(provider_attempts)

        if opt:
            options_mode = str(opt.get("source") or "free-chain")
            contract_rows = [row for row in (opt.get("contractRows") or []) if isinstance(row, dict)]
            if contract_rows:
                contract_rows_by_symbol[str(symbol).upper()] = contract_rows
            pcv = opt.get("putCallVol")
            tot_vol = opt.get("totalVol") or 0
            total_oi = opt.get("totalOI") or ((opt.get("callOI") or 0) + (opt.get("putOI") or 0))
            completeness = float(opt.get("chainCompleteness") or 0.0)
            cache_meta = opt.get("cache") or {}
            cache_used = bool(cache_meta.get("used"))
            cache_stale = bool(cache_meta.get("stale"))
            source_asof_utc = _parse_dt_utc(opt.get("sourceAsOfUtc"), assume_tz=NY_TZ)
            freshness = _compute_source_freshness(source_asof_utc, run_ts_utc)
            session_date = freshness.get("sessionDate")
            prior_session_grace = bool(freshness.get("priorSessionGrace"))
            opening_grace = _is_market_opening_grace_window(run_ts_utc)
            min_state_total_vol = OPTIONS_STATE_OPENING_MIN_TOTAL_VOL if opening_grace else OPTIONS_STATE_MIN_TOTAL_VOL
            min_state_total_oi = OPTIONS_STATE_MIN_TOTAL_OI

            put_vol_chg = None
            call_vol_chg = None
            put_call_skew_chg = None
            oi_shift_abs = None
            if prev_opt:
                put_vol_chg = (opt.get("putVol") or 0) - (prev_opt.get("putVol") or 0)
                call_vol_chg = (opt.get("callVol") or 0) - (prev_opt.get("callVol") or 0)
                prev_oi_total = (prev_opt.get("callOI") or 0) + (prev_opt.get("putOI") or 0)
                oi_shift_abs = abs(total_oi - prev_oi_total)
                if isinstance(pcv, (int, float)) and isinstance(prev_opt.get("putCallVol"), (int, float)):
                    put_call_skew_chg = float(pcv) - float(prev_opt.get("putCallVol"))

            if (cache_stale or freshness.get("status") == "stale") and not prior_session_grace:
                options_state = "DEGRADED"
            elif (
                completeness >= OPTIONS_STATE_MIN_COMPLETENESS
                and total_oi >= min_state_total_oi
                and tot_vol >= min_state_total_vol
            ):
                options_state = "ON_FREE"
            elif completeness >= max(0.90, OPTIONS_STATE_MIN_COMPLETENESS + 0.12) and total_oi >= int(min_state_total_oi * 0.5):
                options_state = "ON_FREE"
            elif completeness > 0.0:
                options_state = "DEGRADED"
            else:
                options_state = "OFF"

            score = 0
            score += int(clamp(completeness * 35, 0, 35))
            score += int(clamp((math.log10(max(1, tot_vol)) - 3.5) * 18, 0, 18))
            score += int(clamp((math.log10(max(1, total_oi)) - 4.5) * 18, 0, 18))
            score += 12 if isinstance(opt.get("atmIvTermSlope"), (int, float)) else 0
            score += 10 if isinstance(pcv, (int, float)) else 0
            score += 7 if isinstance(opt.get("oiSkew"), (int, float)) else 0
            options_free_score = int(clamp(score, 0, 100))

            options_summary = {
                "symbol": symbol,
                "source": options_mode,
                "state": options_state,
                "sourcesAttempted": options_sources_attempted,
                "sourcesSkipped": options_sources_skipped or None,
                "fallbackPolicy": symbol_fallback_policy,
                "freeScore": options_free_score,
                "callVol": opt.get("callVol"),
                "putVol": opt.get("putVol"),
                "callOI": opt.get("callOI"),
                "putOI": opt.get("putOI"),
                "putCallVol": pcv,
                "callPremiumNotional": opt.get("callPremiumNotional"),
                "putPremiumNotional": opt.get("putPremiumNotional"),
                "putCallPremium": opt.get("putCallPremium"),
                "totalPremiumNotional": opt.get("totalPremiumNotional"),
                "oiSkew": opt.get("oiSkew"),
                "atmIvTermSlope": opt.get("atmIvTermSlope"),
                "chainCompleteness": completeness,
                "expiriesRequested": opt.get("expiriesRequested"),
                "expiriesAnalyzed": opt.get("expiriesAnalyzed"),
                "totalVol": tot_vol,
                "totalOI": total_oi,
                "largestLongDteTrade": opt.get("largestLongDteTrade"),
                "contractRowCount": len(contract_rows),
                "expiryRows": opt.get("expiryRows") or [],
                "sourceAsOfRaw": opt.get("sourceAsOfRaw"),
                "sourceAsOfUtc": source_asof_utc.isoformat() if isinstance(source_asof_utc, datetime) else None,
                "sourceSessionDate": session_date,
                "sourceFreshness": freshness.get("status"),
                "sourceAgeMinutes": freshness.get("ageMinutes"),
                "priorSessionGrace": bool(freshness.get("priorSessionGrace")),
                "weekendPriorSession": bool(freshness.get("weekendPriorSession")),
                "openingGraceWindow": bool(opening_grace),
                "capturedAtUtc": run_ts_utc.isoformat(),
                "cache": cache_meta,
                "note": "Using cached free options snapshot" if cache_used else None,
                "deltaVsPrevRun": {
                    "callVol": call_vol_chg,
                    "putVol": put_vol_chg,
                    "putCallVol": put_call_skew_chg,
                    "oiShiftAbs": oi_shift_abs,
                    "prevTs": prev_opt.get("ts") if prev_opt else None,
                },
            }
            options_summary["expiryFlow"] = _summarize_expiry_flow(options_summary.get("expiryRows"), run_ts_utc)
            prior_session = _freeze_get_prior_session(freeze_blob, symbol, session_date)
            _attach_prior_session_delta(options_summary, prior_session)
            if prior_session:
                options_summary["priorSession"] = {
                    "sessionDate": prior_session.get("sessionDate"),
                    "runTsUtc": prior_session.get("runTsUtc"),
                    "source": prior_session.get("source"),
                }
            options_summary["offhoursPriorSessionAllowed"] = _allow_offhours_prior_session(options_summary)
            freeze_record = _build_frozen_session_record(options_summary, options_state)
            if options_state == "ON_FREE" and freeze_record:
                _freeze_upsert_session(freeze_blob, symbol, freeze_record)
            store_options_flow_snapshot(symbol, f"{options_mode}:{options_state.lower()}", options_summary)
        else:
            fallback_stats["noData"] += 1
            missing_note = "No live options chain available on this run"
            if options_sources_skipped:
                missing_note = f"{missing_note}; deep fallback tiers skipped: {', '.join(options_sources_skipped)}"
            options_summary = {
                "symbol": symbol,
                "source": "fallback-proxy",
                "sourcesAttempted": options_sources_attempted,
                "sourcesSkipped": options_sources_skipped or None,
                "fallbackPolicy": symbol_fallback_policy,
                "state": "OFF",
                "freeScore": 0,
                "sourceFreshness": "unknown",
                "sourceSessionDate": run_ts_utc.date().isoformat(),
                "sourceAgeMinutes": None,
                "priorSessionGrace": False,
                "weekendPriorSession": False,
                "openingGraceWindow": bool(_is_market_opening_grace_window(run_ts_utc)),
                "callPremiumNotional": 0.0,
                "putPremiumNotional": 0.0,
                "putCallPremium": None,
                "totalPremiumNotional": 0.0,
                "capturedAtUtc": run_ts_utc.isoformat(),
                "note": missing_note,
                "deltaVsPrevRun": {"prevTs": prev_opt.get("ts") if prev_opt else None},
            }
            options_summary["offhoursPriorSessionAllowed"] = _allow_offhours_prior_session(options_summary)

        watch = _compute_options_watch_signal(symbol, options_state, options_summary)
        state_counts[options_state] = int(state_counts.get(options_state, 0) or 0) + 1
        rows.append({
            "symbol": symbol,
            "mode": options_mode,
            "state": options_state,
            "freeScore": options_free_score,
            "summary": options_summary,
            "watch": watch,
        })
        if (
            symbol_idx == 0
            or (symbol_idx + 1) == len(symbols)
            or ((symbol_idx + 1) % HEARTBEAT_PROGRESS_EVERY_SYMBOLS) == 0
        ):
            _write_heartbeat_progress(
                "options-scan",
                {
                    "scanned": int(symbol_idx + 1),
                    "total": int(len(symbols)),
                    "symbol": str(symbol),
                    "elapsedSec": round(float(time.monotonic() - scan_started_mono), 1),
                    "scanStats": dict(fallback_stats),
                    "stateCounts": dict(state_counts),
                },
            )

    _save_options_session_freeze(freeze_blob)
    if not rows:
        _write_heartbeat_progress(
            "options-scan-complete",
            {
                "scanned": int(fallback_stats.get("symbolsScanned") or 0),
                "total": int(len(symbols)),
                "elapsedSec": round(float(time.monotonic() - scan_started_mono), 1),
                "scanStats": dict(fallback_stats),
                "stateCounts": dict(state_counts),
                "empty": True,
            },
            force_log=True,
        )
        return {
            "primary": None,
            "watchlist": [],
            "allRows": [],
            "bySymbol": {},
            "contractRowsBySymbol": {},
            "notes": ["Options universe scan returned no symbols"],
            "scanPolicy": fallback_policy,
            "scanStats": fallback_stats,
        }

    def _rank_key(row):
        state_rank = 3 if row.get("state") == "ON_FREE" else 2 if row.get("state") == "DEGRADED" else 1
        watch_score = float((row.get("watch") or {}).get("score") or 0.0)
        total_vol = float(((row.get("summary") or {}).get("totalVol") or 0.0))
        return (state_rank, watch_score, total_vol)

    def _anomaly_rank_key(row):
        watch = row.get("watch") or {}
        summary = row.get("summary") or {}
        expiry_flow = summary.get("expiryFlow") or {}
        long_flow = expiry_flow.get("longDte") or {}
        watch_score = float(watch.get("score") or 0.0)
        long_prem = float(long_flow.get("totalPremiumNotional") or 0.0)
        long_vol = float(long_flow.get("totalVol") or 0.0)
        state_rank = 3 if row.get("state") == "ON_FREE" else 2 if row.get("state") == "DEGRADED" else 1
        return (watch_score, long_prem, long_vol, state_rank)

    def _serialize_watch_row(row):
        summary = row.get("summary") or {}
        expiry_flow = summary.get("expiryFlow") or {}
        long_flow = expiry_flow.get("longDte") or {}
        watch = row.get("watch") or {}
        return {
            "symbol": row.get("symbol"),
            "state": row.get("state"),
            "mode": row.get("mode"),
            "freeScore": row.get("freeScore"),
            "spot": summary.get("spot"),
            "sourceFreshness": summary.get("sourceFreshness"),
            "sourceAgeMinutes": summary.get("sourceAgeMinutes"),
            "sourceSessionDate": summary.get("sourceSessionDate"),
            "putCallVol": summary.get("putCallVol"),
            "totalVol": summary.get("totalVol"),
            "longDteMin": expiry_flow.get("longDteMin"),
            "longDteTotalVol": long_flow.get("totalVol"),
            "longDteTotalPremiumNotional": long_flow.get("totalPremiumNotional"),
            "longDteAvgPremiumPerContract": long_flow.get("avgPremiumPerContract"),
            "longDtePutCallVol": expiry_flow.get("longPutCallVol"),
            "longDtePutCallPremium": expiry_flow.get("longPutCallPremium"),
            "longDteShareVol": expiry_flow.get("longShareVol"),
            "longDteSharePremium": expiry_flow.get("longSharePremium"),
            "largestLongDteTrade": summary.get("largestLongDteTrade"),
            "anomalyScore": watch.get("score"),
            "bias": watch.get("bias"),
            "significanceTier": watch.get("significanceTier"),
            "longFlowGatePass": watch.get("longFlowGatePass"),
            "longFlowGateVolumePass": watch.get("longFlowGateVolumePass"),
            "longFlowGatePremiumPass": watch.get("longFlowGatePremiumPass"),
            "directionalEvidence": watch.get("directionalEvidence"),
            "directionalConfidencePct": (watch.get("directionalEvidence") or {}).get("confidencePct"),
            "trigger": watch.get("trigger"),
            "reasons": watch.get("reasons"),
            "deltaVsPriorSession": summary.get("deltaVsPriorSession"),
            "offhoursPriorSessionAllowed": summary.get("offhoursPriorSessionAllowed"),
            "sourcesAttempted": summary.get("sourcesAttempted"),
        }

    ranked = sorted(rows, key=_rank_key, reverse=True)
    anomaly_ranked = sorted(rows, key=_anomaly_rank_key, reverse=True)
    primary = ranked[0]
    watchlist = [_serialize_watch_row(row) for row in ranked[:OPTIONS_FLOW_WATCHLIST_MAX]]
    trigger_candidates = []
    for row in anomaly_ranked:
        watch = row.get("watch") or {}
        if not watch.get("trigger"):
            continue
        trigger_candidates.append(_serialize_watch_row(row))
        if len(trigger_candidates) >= OPTIONS_TRIGGER_CANDIDATES_MAX:
            break
    notes = []
    skipped_deep = int(fallback_stats.get("nasdaqSkippedByLimit") or 0) + int(fallback_stats.get("yahooSkippedByLimit") or 0)
    if skipped_deep > 0:
        notes.append(
            f"Fallback tier caps active: Nasdaq skipped {int(fallback_stats.get('nasdaqSkippedByLimit') or 0)}, "
            f"Yahoo skipped {int(fallback_stats.get('yahooSkippedByLimit') or 0)}."
        )
    if int(fallback_stats.get("noData") or 0) > 0:
        notes.append(
            f"No options chain found for {int(fallback_stats.get('noData') or 0)} / "
            f"{int(fallback_stats.get('symbolsScanned') or 0)} scanned symbols."
        )
    if trigger_candidates:
        notes.append(
            "Options triggers sourced from highest anomaly scores across full scan "
            f"({len(trigger_candidates)} candidates), not watchlist cap."
        )
    _write_heartbeat_progress(
        "options-scan-complete",
        {
            "scanned": int(fallback_stats.get("symbolsScanned") or 0),
            "total": int(len(symbols)),
            "elapsedSec": round(float(time.monotonic() - scan_started_mono), 1),
            "scanStats": dict(fallback_stats),
            "stateCounts": dict(state_counts),
            "triggerCandidates": int(len(trigger_candidates)),
        },
        force_log=True,
    )
    return {
        "primary": primary,
        "watchlist": watchlist,
        "allRows": [_serialize_watch_row(row) for row in rows],
        "triggerCandidates": trigger_candidates,
        "bySymbol": {r.get("symbol"): r.get("summary") for r in rows},
        "contractRowsBySymbol": contract_rows_by_symbol,
        "notes": notes,
        "scanPolicy": fallback_policy,
        "scanStats": fallback_stats,
    }


def _load_yahoo_fundamental_cache(symbol):
    try:
        if not os.path.exists(YAHOO_FUNDAMENTAL_CACHE_PATH):
            return None
        with open(YAHOO_FUNDAMENTAL_CACHE_PATH, "r", encoding="utf-8") as f:
            blob = json.load(f)
        row = blob.get(str(symbol or "").upper()) if isinstance(blob, dict) else None
        if not isinstance(row, dict):
            return None
        ts = float(row.get("ts") or 0.0)
        age = max(0.0, time.time() - ts)
        return {"ageSec": age, "data": row.get("data")}
    except Exception:
        return None


def _save_yahoo_fundamental_cache(symbol, payload):
    if not isinstance(payload, dict):
        return
    key = str(symbol or "").upper()
    if not key:
        return
    try:
        os.makedirs(os.path.dirname(YAHOO_FUNDAMENTAL_CACHE_PATH), exist_ok=True)
        blob = {}
        if os.path.exists(YAHOO_FUNDAMENTAL_CACHE_PATH):
            with open(YAHOO_FUNDAMENTAL_CACHE_PATH, "r", encoding="utf-8") as f:
                maybe = json.load(f)
                if isinstance(maybe, dict):
                    blob = maybe
        blob[key] = {"ts": time.time(), "data": payload}
        with open(YAHOO_FUNDAMENTAL_CACHE_PATH, "w", encoding="utf-8") as f:
            json.dump(blob, f)
    except Exception:
        return


def _yahoo_raw_value(v):
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, dict):
        raw = v.get("raw")
        if isinstance(raw, (int, float)):
            return float(raw)
        fmt = v.get("fmt")
        if isinstance(fmt, (int, float)):
            return float(fmt)
    return None


def fetch_yahoo_fundamental_snapshot(symbol):
    s = str(symbol or "").strip().upper()
    if not s:
        return None
    cached = _load_yahoo_fundamental_cache(s)
    if cached and cached.get("ageSec", 10**9) <= YAHOO_FUNDAMENTAL_CACHE_TTL_SEC:
        payload = cached.get("data") or {}
        if isinstance(payload, dict):
            payload = dict(payload)
            payload["cache"] = {"used": True, "stale": False, "ageSec": int(cached.get("ageSec", 0))}
            return payload

    if not YAHOO_NETWORK_ENABLED:
        if cached and cached.get("ageSec", 10**9) <= YAHOO_FUNDAMENTAL_CACHE_STALE_MAX_SEC:
            payload = cached.get("data") or {}
            if isinstance(payload, dict):
                payload = dict(payload)
                payload["cache"] = {"used": True, "stale": True, "ageSec": int(cached.get("ageSec", 0))}
                return payload
        return None

    try:
        modules = "summaryDetail,defaultKeyStatistics,financialData,price"
        url = (
            f"https://query2.finance.yahoo.com/v10/finance/quoteSummary/"
            f"{urllib.parse.quote(s)}?modules={urllib.parse.quote(modules)}"
        )
        data = _json_get_with_backoff(url, timeout=18, provider="yahoo")
        node = ((data or {}).get("quoteSummary", {}).get("result") or [None])[0]
        if not isinstance(node, dict):
            raise RuntimeError("empty quoteSummary result")

        sd = node.get("summaryDetail") or {}
        dk = node.get("defaultKeyStatistics") or {}
        fd = node.get("financialData") or {}
        pr = node.get("price") or {}

        out = {
            "symbol": s,
            "source": "yahoo-fundamental",
            "quoteType": (pr.get("quoteType") or pr.get("quoteTypeName")),
            "shortName": pr.get("shortName"),
            "capturedAtUtc": datetime.now(timezone.utc).isoformat(),
            "metrics": {
                "marketCap": _yahoo_raw_value(sd.get("marketCap") or pr.get("marketCap")),
                "forwardPE": _yahoo_raw_value(sd.get("forwardPE") or dk.get("forwardPE")),
                "trailingPE": _yahoo_raw_value(sd.get("trailingPE") or dk.get("trailingPE")),
                "priceToBook": _yahoo_raw_value(sd.get("priceToBook") or dk.get("priceToBook")),
                "profitMargins": _yahoo_raw_value(fd.get("profitMargins")),
                "returnOnEquity": _yahoo_raw_value(fd.get("returnOnEquity")),
                "debtToEquity": _yahoo_raw_value(fd.get("debtToEquity")),
                "quickRatio": _yahoo_raw_value(fd.get("quickRatio")),
                "currentRatio": _yahoo_raw_value(fd.get("currentRatio")),
            },
            "cache": {"used": False, "stale": False, "ageSec": 0},
        }
        _save_yahoo_fundamental_cache(s, out)
        return out
    except Exception:
        if cached and cached.get("ageSec", 10**9) <= YAHOO_FUNDAMENTAL_CACHE_STALE_MAX_SEC:
            payload = cached.get("data") or {}
            if isinstance(payload, dict):
                payload = dict(payload)
                payload["cache"] = {"used": True, "stale": True, "ageSec": int(cached.get("ageSec", 0))}
                return payload
        return None


def score_fundamental_snapshot(snapshot):
    neutral = {
        "status": "unavailable",
        "score": 50.0,
        "quality": 0.30,
        "coverage": 0.0,
        "reasons": ["fundamental-data-missing"],
    }
    if not isinstance(snapshot, dict):
        return neutral

    symbol = str(snapshot.get("symbol") or "").upper()
    quote_type = str(snapshot.get("quoteType") or "").lower()
    etf_like = {
        "SLV", "SPY", "QQQ", "IWM", "GLD", "TLT", "UUP", "UDN", "VIXY",
        "IWV", "XLF", "XLE", "XLV", "XLI", "XLB", "SMH", "SOXX", "GDX", "GDXJ", "SIL",
    }
    if quote_type in {"etf", "fund"} or symbol in etf_like:
        return {
            "status": "not-applicable-etf",
            "score": 50.0,
            "quality": 0.35,
            "coverage": 0.0,
            "reasons": ["fundamental-model-skipped-for-etf"],
        }

    m = snapshot.get("metrics") if isinstance(snapshot.get("metrics"), dict) else {}
    score = 50.0
    checks = 0
    reasons = []

    margin = m.get("profitMargins")
    if isinstance(margin, (int, float)):
        checks += 1
        if margin >= 0.18:
            score += 10
            reasons.append("strong-profit-margins")
        elif margin >= 0.10:
            score += 6
            reasons.append("healthy-profit-margins")
        elif margin < 0.0:
            score -= 12
            reasons.append("negative-profit-margins")
        elif margin < 0.05:
            score -= 5
            reasons.append("thin-profit-margins")

    roe = m.get("returnOnEquity")
    if isinstance(roe, (int, float)):
        checks += 1
        if roe >= 0.18:
            score += 9
            reasons.append("high-roe")
        elif roe >= 0.10:
            score += 5
            reasons.append("solid-roe")
        elif roe < 0.0:
            score -= 9
            reasons.append("negative-roe")

    debt = m.get("debtToEquity")
    if isinstance(debt, (int, float)):
        checks += 1
        if debt <= 80:
            score += 7
            reasons.append("conservative-leverage")
        elif debt <= 150:
            score += 3
            reasons.append("manageable-leverage")
        elif debt >= 260:
            score -= 8
            reasons.append("elevated-leverage")

    quick = m.get("quickRatio")
    if isinstance(quick, (int, float)):
        checks += 1
        if quick >= 1.2:
            score += 6
            reasons.append("strong-liquidity")
        elif quick < 0.8:
            score -= 6
            reasons.append("tight-liquidity")

    pe = m.get("forwardPE") if isinstance(m.get("forwardPE"), (int, float)) else m.get("trailingPE")
    if isinstance(pe, (int, float)):
        checks += 1
        if 5 <= pe <= 35:
            score += 4
            reasons.append("reasonable-pe")
        elif pe > 60:
            score -= 6
            reasons.append("stretched-pe")
        elif pe <= 0:
            score -= 5
            reasons.append("non-positive-pe")

    pb = m.get("priceToBook")
    if isinstance(pb, (int, float)):
        checks += 1
        if 0 < pb <= 6:
            score += 3
            reasons.append("reasonable-price-to-book")
        elif pb > 12:
            score -= 4
            reasons.append("high-price-to-book")

    coverage = checks / 6.0
    quality = clamp(0.30 + (0.70 * coverage), 0.30, 1.0)
    status = "ok" if checks > 0 else "insufficient-data"
    if checks == 0:
        reasons.append("fundamental-fields-unavailable")

    return {
        "status": status,
        "score": float(clamp(score, 25.0, 85.0)),
        "quality": float(quality),
        "coverage": round(coverage, 3),
        "reasons": reasons,
    }


def collect_fundamental_confirmations(symbols, max_symbols=OPTIONS_CONFIRMATION_TOP):
    selected = _dedupe_symbols(symbols)[: max(1, int(max_symbols))]
    rows = []
    for symbol in selected:
        snap = fetch_yahoo_fundamental_snapshot(symbol)
        scored = score_fundamental_snapshot(snap)
        rows.append({
            "symbol": symbol,
            "status": scored.get("status"),
            "score": round(float(scored.get("score") or 50.0), 2),
            "quality": round(float(scored.get("quality") or 0.30), 3),
            "coverage": round(float(scored.get("coverage") or 0.0), 3),
            "reasons": scored.get("reasons") or [],
            "metrics": (snap or {}).get("metrics") if isinstance(snap, dict) else {},
            "source": (snap or {}).get("source") if isinstance(snap, dict) else None,
            "cache": (snap or {}).get("cache") if isinstance(snap, dict) else None,
        })

    if not rows:
        return {
            "symbols": [],
            "rows": [],
            "aggregateScore": 50.0,
            "aggregateQuality": 0.30,
            "status": "unavailable",
        }

    w_sum = 0.0
    s_sum = 0.0
    for row in rows:
        w = clamp(float(row.get("quality") or 0.30), 0.20, 1.0)
        s = float(row.get("score") or 50.0)
        w_sum += w
        s_sum += (s * w)
    aggregate_score = (s_sum / max(1e-9, w_sum))
    aggregate_quality = statistics.fmean([float(r.get("quality") or 0.30) for r in rows])
    aggregate_status = "ok" if any(r.get("status") == "ok" for r in rows) else "limited"
    return {
        "symbols": selected,
        "rows": rows,
        "aggregateScore": round(float(clamp(aggregate_score, 30.0, 80.0)), 2),
        "aggregateQuality": round(float(clamp(aggregate_quality, 0.30, 1.0)), 3),
        "status": aggregate_status,
    }


def fetch_symbol_technical_snapshot(symbol):
    sym = str(symbol or "").strip().upper()
    stooq_symbol = resolve_stooq_symbol(sym)
    if not stooq_symbol:
        return None
    quote = None
    daily = []
    try:
        quote = parse_quote(stooq_symbol, timeout=1.8)
    except Exception:
        quote = None
    try:
        daily = parse_daily(stooq_symbol, timeout=2.6)
    except Exception:
        daily = []
    if not quote and not daily:
        return None

    closes = [x.get("close") for x in daily if isinstance(x.get("close"), (int, float))]
    vols = [x.get("volume") for x in daily if isinstance(x.get("volume"), (int, float))]
    close = quote.get("close") if isinstance(quote, dict) else (closes[-1] if closes else None)
    open_px = quote.get("open") if isinstance(quote, dict) else None
    r1 = pct(close, open_px) if isinstance(close, (int, float)) and isinstance(open_px, (int, float)) and open_px else None
    r5 = None
    if len(closes) >= 6 and closes[-6]:
        r5 = pct(closes[-1], closes[-6])
    sma20 = statistics.fmean(closes[-20:]) if len(closes) >= 20 else None
    sma50 = statistics.fmean(closes[-50:]) if len(closes) >= 50 else None
    vol_ratio20 = None
    if isinstance(quote, dict) and isinstance(quote.get("volume"), (int, float)) and len(vols) >= 21:
        base = [v for v in vols[-21:-1] if isinstance(v, (int, float))]
        if base:
            avg20 = statistics.fmean(base)
            if avg20 > 0:
                vol_ratio20 = float(quote["volume"]) / float(avg20)
    return {
        "symbol": sym,
        "stooqSymbol": stooq_symbol,
        "close": close,
        "r1Pct": r1,
        "r5Pct": r5,
        "sma20": sma20,
        "sma50": sma50,
        "volumeRatio20": vol_ratio20,
        "bars": len(closes),
    }


def compute_technical_confirmation(triggers, focus_symbol, options_watchlist):
    t = [str(x) for x in (triggers or [])]
    trigger_text = " | ".join(t).lower()
    options_hits = sum(1 for x in t if "unusual options activity" in str(x).lower())
    fib_hits = sum(1 for x in t if "fib" in str(x).lower())
    vol_hits = sum(1 for x in t if "volume anomaly" in str(x).lower())
    corr_hits = sum(1 for x in t if "corr break" in str(x).lower())
    regime_hits = sum(1 for x in t if "vol regime shift" in str(x).lower())

    score = 48.0
    score += min(20.0, options_hits * 8.0)
    score += min(14.0, fib_hits * 6.0)
    score += min(10.0, vol_hits * 5.0)
    score += min(8.0, corr_hits * 4.0)
    score += min(8.0, regime_hits * 4.0)

    watch_with_trigger = sum(1 for row in (options_watchlist or []) if row.get("trigger"))
    score += min(8.0, watch_with_trigger * 3.0)
    snapshot = fetch_symbol_technical_snapshot(focus_symbol)
    coverage = 0.0
    if isinstance(snapshot, dict):
        coverage += 0.45
        close = snapshot.get("close")
        sma20 = snapshot.get("sma20")
        sma50 = snapshot.get("sma50")
        r1 = snapshot.get("r1Pct")
        v20 = snapshot.get("volumeRatio20")
        if isinstance(close, (int, float)) and isinstance(sma20, (int, float)):
            coverage += 0.20
            if close > sma20:
                score += 6.0
            else:
                score -= 5.0
        if isinstance(sma20, (int, float)) and isinstance(sma50, (int, float)):
            coverage += 0.20
            if sma20 > sma50:
                score += 5.0
            else:
                score -= 4.0
        if isinstance(r1, (int, float)):
            coverage += 0.10
            if abs(float(r1)) >= 1.25:
                score += 3.0
        if isinstance(v20, (int, float)):
            coverage += 0.05
            if float(v20) >= 1.5:
                score += 4.0

    quality = clamp(0.42 + (0.58 * clamp(coverage, 0.0, 1.0)), 0.42, 1.0)
    if "no high-confidence trigger detected" in trigger_text:
        score -= 4.0
    return {
        "score": round(float(clamp(score, 25.0, 90.0)), 2),
        "quality": round(float(quality), 3),
        "snapshot": snapshot,
        "triggerBreakdown": {
            "options": options_hits,
            "fib": fib_hits,
            "volume": vol_hits,
            "correlation": corr_hits,
            "volatility": regime_hits,
            "watchTriggeredSymbols": watch_with_trigger,
        },
    }


def compute_macro_profile_confirmation(mp, quotes, hist):
    score = 50.0
    coverage = 0.0
    reasons = []
    spy = quotes.get("SPY") if isinstance(quotes, dict) else None
    if isinstance(mp, dict) and isinstance(spy, dict) and isinstance(spy.get("close"), (int, float)):
        close = float(spy["close"])
        val = mp.get("val")
        vah = mp.get("vah")
        poc = mp.get("poc")
        if isinstance(val, (int, float)) and isinstance(vah, (int, float)):
            coverage += 0.40
            if close > float(vah):
                score += 11.0
                reasons.append("spy-above-value-area")
            elif close < float(val):
                score -= 11.0
                reasons.append("spy-below-value-area")
            else:
                score += 3.0
                reasons.append("spy-inside-value-area")
        if isinstance(poc, (int, float)):
            coverage += 0.15
            dist = abs(close - float(poc)) / max(1e-9, abs(float(poc)))
            if dist <= 0.01:
                score += 2.0
                reasons.append("spy-near-poc")

    spy_hist = hist.get("SPY") if isinstance(hist, dict) else []
    closes = [x.get("close") for x in (spy_hist or []) if isinstance(x.get("close"), (int, float))]
    if len(closes) >= 61:
        coverage += 0.30
        r = returns(closes)
        if len(r) >= 60:
            rv20 = statistics.pstdev(r[-20:]) * math.sqrt(252) * 100
            rv60 = statistics.pstdev(r[-60:]) * math.sqrt(252) * 100
            if rv20 > (rv60 * 1.25):
                score -= 8.0
                reasons.append("volatility-expanding")
            elif rv20 < (rv60 * 0.90):
                score += 5.0
                reasons.append("volatility-normalizing")

    uup = quotes.get("UUP") if isinstance(quotes, dict) else None
    tlt = quotes.get("TLT") if isinstance(quotes, dict) else None
    if isinstance(uup, dict) and isinstance(tlt, dict):
        coverage += 0.15
        uup_r1 = pct(float(uup["close"]), float(uup["open"])) if uup.get("open") else 0.0
        tlt_r1 = pct(float(tlt["close"]), float(tlt["open"])) if tlt.get("open") else 0.0
        if uup_r1 > 0.7 and tlt_r1 > 0.7:
            score -= 5.0
            reasons.append("risk-off-cross-asset-bid")
        elif uup_r1 < -0.5 and tlt_r1 < -0.5:
            score += 4.0
            reasons.append("risk-on-cross-asset")

    quality = clamp(0.38 + (0.62 * clamp(coverage, 0.0, 1.0)), 0.38, 1.0)
    return {
        "score": round(float(clamp(score, 25.0, 88.0)), 2),
        "quality": round(float(quality), 3),
        "coverage": round(float(clamp(coverage, 0.0, 1.0)), 3),
        "reasons": reasons,
    }


def compute_options_flow_component(options_state, options_summary, options_watchlist):
    summary = options_summary if isinstance(options_summary, dict) else {}
    watch = options_watchlist if isinstance(options_watchlist, list) else []
    free_score = float(summary.get("freeScore") or 0.0)
    top_anomaly = 0.0
    top_direction_conf = 0.0
    top_long_prem = 0.0
    triggered = 0
    fresh = 0
    for row in watch:
        a = row.get("anomalyScore")
        if isinstance(a, (int, float)):
            top_anomaly = max(top_anomaly, float(a))
        d = row.get("directionalConfidencePct")
        if isinstance(d, (int, float)):
            top_direction_conf = max(top_direction_conf, float(d))
        lp = row.get("longDteTotalPremiumNotional")
        if isinstance(lp, (int, float)):
            top_long_prem = max(top_long_prem, float(lp))
        if row.get("trigger"):
            triggered += 1
        if str(row.get("sourceFreshness") or "").lower() == "fresh":
            fresh += 1
    freshness = str(summary.get("sourceFreshness") or "").lower()
    score = (
        (free_score * 0.54)
        + (top_anomaly * 0.62)
        + (min(triggered, 3) * 6.0)
        + clamp((top_direction_conf - 50.0) * 0.20, -6.0, 8.0)
    )
    if top_long_prem >= float(OPTIONS_FLOW_LONG_PREMIUM_NOTIONAL_MIN):
        score += min(7.0, (math.log10(max(1.0, top_long_prem)) - 6.5) * 2.2)
    if freshness == "stale":
        score -= 8.0
    elif freshness == "fresh":
        score += 5.0
    if options_state != "ON_FREE":
        score -= 7.0
    quality = 1.0 if options_state == "ON_FREE" else 0.70 if options_state == "DEGRADED" else 0.42
    if freshness == "stale":
        quality *= 0.82
    if watch:
        quality *= clamp(0.78 + (0.22 * (fresh / max(1, len(watch)))), 0.72, 1.0)
        if top_direction_conf > 0:
            quality *= clamp(0.72 + (0.28 * (top_direction_conf / 100.0)), 0.68, 1.0)
    return {
        "score": round(float(clamp(score, 20.0, 92.0)), 2),
        "quality": round(float(clamp(quality, 0.35, 1.0)), 3),
        "topAnomaly": round(top_anomaly, 2),
        "topDirectionConfidencePct": int(round(top_direction_conf)) if top_direction_conf > 0 else None,
        "topLongPremiumNotional": round(float(top_long_prem), 2),
        "triggeredSymbols": triggered,
        "freshSymbols": fresh,
        "watchlistSize": len(watch),
    }


def compute_confidence_composite(
    *,
    triggers,
    focus_symbol,
    options_state,
    options_summary,
    options_watchlist,
    quotes,
    hist,
    mp,
    data_errors,
):
    options_component = compute_options_flow_component(options_state, options_summary, options_watchlist)
    technical_component = compute_technical_confirmation(triggers, focus_symbol, options_watchlist)
    macro_component = compute_macro_profile_confirmation(mp, quotes, hist)

    focus_candidates = [focus_symbol]
    focus_candidates.extend(
        row.get("symbol")
        for row in (options_watchlist or [])
        if row.get("trigger")
    )
    if not any(row.get("trigger") for row in (options_watchlist or [])):
        focus_candidates.extend(row.get("symbol") for row in (options_watchlist or [])[:OPTIONS_CONFIRMATION_TOP])
    fundamental = collect_fundamental_confirmations(focus_candidates, max_symbols=OPTIONS_CONFIRMATION_TOP)
    fundamental_component = {
        "score": float(fundamental.get("aggregateScore") or 50.0),
        "quality": float(fundamental.get("aggregateQuality") or 0.30),
        "status": fundamental.get("status"),
        "rows": fundamental.get("rows") or [],
    }

    components = {
        "optionsFlow": options_component,
        "technical": technical_component,
        "macroProfile": macro_component,
        "fundamental": fundamental_component,
    }

    effective_weights = {}
    weighted_sum = 0.0
    weight_sum = 0.0
    component_rows = []
    for name, base_weight in CONFIDENCE_COMPONENT_WEIGHTS.items():
        comp = components.get(name) or {}
        quality = clamp(float(comp.get("quality") or 0.35), 0.25, 1.0)
        score = float(comp.get("score") or 50.0)
        eff_w = float(base_weight) * quality
        effective_weights[name] = eff_w
        weight_sum += eff_w
        weighted_sum += (score * eff_w)
        component_rows.append({
            "name": name,
            "score": round(score, 2),
            "quality": round(quality, 3),
            "baseWeight": round(float(base_weight), 3),
            "effectiveWeight": round(float(eff_w), 3),
            "weightedContribution": round(float(score * eff_w), 3),
        })
    pre_penalty = weighted_sum / max(1e-9, weight_sum)

    penalties = []
    if options_state != "ON_FREE":
        penalties.append({"name": "options_state_penalty", "points": -4.0})
    if data_errors:
        penalties.append({"name": "data_error_penalty", "points": -min(8.0, len(data_errors) * 2.0)})
    if not triggers:
        penalties.append({"name": "no_trigger_penalty", "points": -3.0})
    stale_watch = sum(
        1
        for row in (options_watchlist or [])
        if str(row.get("sourceFreshness") or "").lower() == "stale"
        and not bool(row.get("offhoursPriorSessionAllowed"))
    )
    if stale_watch > 0:
        penalties.append({"name": "stale_watchlist_penalty", "points": -min(4.0, stale_watch * 1.5)})

    post_penalty = pre_penalty + sum(float(p.get("points") or 0.0) for p in penalties)
    raw_conf = int(clamp(round(post_penalty), 40, 85))
    return raw_conf, {
        "status": "ok",
        "weights": {k: round(float(v), 3) for k, v in CONFIDENCE_COMPONENT_WEIGHTS.items()},
        "components": component_rows,
        "prePenaltyScore": round(float(pre_penalty), 2),
        "penalties": penalties,
        "preCalibrationConfidence": raw_conf,
        "fundamental": fundamental,
        "technical": {
            "focusSymbol": focus_symbol,
            "snapshot": technical_component.get("snapshot"),
            "triggerBreakdown": technical_component.get("triggerBreakdown"),
        },
        "macroProfile": {
            "summary": macro_component,
            "marketProfileSPY": mp,
        },
        "optionsFlow": options_component,
    }


def build_human_readable_sections(out):
    return _build_human_readable_snapshot(out if isinstance(out, dict) else {})


def _hr_to_int(v, default=0):
    try:
        return int(round(float(v)))
    except Exception:
        if default is None:
            return None
        return int(default)


def _hr_to_float(v, default=0.0):
    try:
        return float(v)
    except Exception:
        if default is None:
            return None
        return float(default)


def _hr_fmt_num(v):
    return f"{_hr_to_int(v):,}"


def _hr_fmt_ratio(v):
    if v is None:
        return "n/a"
    try:
        return f"{float(v):.2f}"
    except Exception:
        return "n/a"


def _hr_fmt_money(v):
    x = _hr_to_float(v, 0.0)
    if x >= 1_000_000_000:
        return f"${x / 1_000_000_000:.2f}B"
    if x >= 1_000_000:
        return f"${x / 1_000_000:.2f}M"
    if x >= 1_000:
        return f"${x / 1_000:.1f}K"
    return f"${x:,.0f}"


def _hr_fmt_pct(v):
    return f"{_hr_to_int(v)}%"


def _hr_fmt_age(v):
    if v is None:
        return "n/a"
    try:
        return f"{int(round(float(v)))}m"
    except Exception:
        return "n/a"


def _hr_asof_et(raw):
    if not raw:
        return "n/a"
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        if ZoneInfo is not None:
            dt = dt.astimezone(ZoneInfo("America/New_York"))
            return dt.strftime("%a %b %d, %Y %I:%M %p ET")
        return dt.astimezone().strftime("%a %b %d, %Y %I:%M %p %Z")
    except Exception:
        return str(raw)


def _hr_fmt_strike(v):
    x = _hr_to_float(v, None)
    if x is None:
        return "n/a"
    if abs(x - int(x)) < 1e-9:
        return f"${int(x)}"
    return f"${x:.2f}".rstrip("0").rstrip(".")


def _hr_fmt_largest_trade(row):
    trade = (row or {}).get("largestLongDteTrade")
    if not isinstance(trade, dict):
        return None
    side = str(trade.get("side") or "").upper()
    expiry = str(trade.get("expiryDate") or "")
    if side not in {"CALL", "PUT"} or not expiry:
        return None
    strike_txt = _hr_fmt_strike(trade.get("strike"))
    volume_txt = _hr_fmt_num(trade.get("volume"))
    premium_txt = _hr_fmt_money(trade.get("premiumNotional"))
    dte_txt = ""
    dte_raw = trade.get("dte")
    if isinstance(dte_raw, (int, float)):
        dte_txt = f" | {int(dte_raw)} DTE"
    return f"{side} {expiry} {strike_txt} x{volume_txt} | est premium {premium_txt}{dte_txt}"


def _hr_norm_bias(v):
    b = str(v or "neutral").strip().lower()
    return b if b in {"bullish", "bearish", "neutral"} else "neutral"


def _hr_flow_tone(rows):
    rows = rows if isinstance(rows, list) else []
    bull = sum(1 for row in rows if _hr_norm_bias((row or {}).get("bias")) == "bullish")
    bear = sum(1 for row in rows if _hr_norm_bias((row or {}).get("bias")) == "bearish")
    if bull > bear:
        return f"bullish tilt ({bull} bullish vs {bear} bearish)"
    if bear > bull:
        return f"bearish tilt ({bear} bearish vs {bull} bullish)"
    return f"mixed ({bull} bullish vs {bear} bearish)"


def _hr_flow_read(row):
    if not isinstance(row, dict):
        return "mixed directional flow"
    bias = _hr_norm_bias(row.get("bias"))
    pc_vol = row.get("longDtePutCallVol")
    pc_prem = row.get("longDtePutCallPremium")
    if bias == "bullish":
        if isinstance(pc_vol, (int, float)) and isinstance(pc_prem, (int, float)) and pc_vol < 1 and pc_prem < 1:
            return "call-side pressure dominates"
        return "bullish call tilt"
    if bias == "bearish":
        if isinstance(pc_vol, (int, float)) and isinstance(pc_prem, (int, float)) and pc_vol > 1 and pc_prem > 1:
            return "put-side pressure dominates"
        return "bearish put tilt"
    return "mixed directional flow"


def _hr_fmt_signed_num(v):
    n = _hr_to_int(v, 0)
    if n > 0:
        return f"+{n:,}"
    if n < 0:
        return f"-{abs(n):,}"
    return "0"


def _hr_fmt_signed_money(v):
    x = _hr_to_float(v, 0.0)
    if x > 0:
        return f"+{_hr_fmt_money(abs(x))}"
    if x < 0:
        return f"-{_hr_fmt_money(abs(x))}"
    return "$0"


def _hr_direction_consensus(row):
    ev = (row or {}).get("directionalEvidence") or {}
    supporting = ev.get("supporting") if isinstance(ev.get("supporting"), list) else []
    contradicting = ev.get("contradicting") if isinstance(ev.get("contradicting"), list) else []
    sup = len(supporting)
    con = len(contradicting)
    avail = _hr_to_int(ev.get("availableSignals"), 0)
    if avail <= 0:
        return "limited directional confirmation"
    if sup >= max(3, con + 2):
        return f"strong directional confirmation ({sup} supporting / {con} contradicting)"
    if sup > con:
        return f"moderate directional confirmation ({sup} supporting / {con} contradicting)"
    if sup == con:
        return f"mixed directional confirmation ({sup} supporting / {con} contradicting)"
    return f"conflicting directional confirmation ({sup} supporting / {con} contradicting)"


def _hr_opening_closing_read(row):
    if not isinstance(row, dict):
        return "unconfirmed", "no prior-session comparison available"
    delta = row.get("deltaVsPriorSession")
    if not isinstance(delta, dict) or not delta:
        return "unconfirmed", "no prior-session comparison available"
    bias = _hr_norm_bias(row.get("bias"))
    long_total = max(1, _hr_to_int(row.get("longDteTotalVol"), 0))
    d_total = _hr_to_int(delta.get("longTotalVol"), 0)
    d_call = _hr_to_int(delta.get("longCallVol"), 0)
    d_put = _hr_to_int(delta.get("longPutVol"), 0)
    d_call_p = _hr_to_float(delta.get("longCallPremiumNotional"), 0.0)
    d_put_p = _hr_to_float(delta.get("longPutPremiumNotional"), 0.0)
    if bias == "bullish":
        supportive_vol = d_call - d_put
        supportive_prem = d_call_p - d_put_p
    elif bias == "bearish":
        supportive_vol = d_put - d_call
        supportive_prem = d_put_p - d_call_p
    else:
        supportive_vol = 0
        supportive_prem = 0.0
    participation = abs(d_total) / max(1.0, float(long_total))
    if d_total > 0 and supportive_vol > 0 and supportive_prem > 0 and participation >= 0.10:
        label = "likely fresh opening pressure"
    elif d_total > 0 and (supportive_vol > 0 or supportive_prem > 0):
        label = "possible fresh positioning"
    elif d_total <= 0:
        label = "possible rolls/closing flow"
    else:
        label = "mixed opening/closing signal"
    detail = (
        f"Δlong vol {_hr_fmt_signed_num(d_total)} ({participation * 100:.0f}% of current long-DTE vol), "
        f"Δcall {_hr_fmt_signed_num(d_call)} / Δput {_hr_fmt_signed_num(d_put)}, "
        f"Δcall prem {_hr_fmt_signed_money(d_call_p)} / Δput prem {_hr_fmt_signed_money(d_put_p)}"
    )
    return label, detail


def _hr_strike_step(strike):
    s = abs(_hr_to_float(strike, 0.0))
    if s >= 200:
        return 5.0
    if s >= 50:
        return 2.5
    if s >= 10:
        return 1.0
    if s >= 2:
        return 0.5
    return 0.1


def _hr_round_to_step(x, step):
    if step <= 0:
        return x
    return round(round(float(x) / step) * step, 4)


def _hr_band_bounds(low, high, step):
    lo = _hr_round_to_step(low, step)
    hi = _hr_round_to_step(high, step)
    if abs(lo - hi) < max(0.0001, step * 0.25):
        hi = _hr_round_to_step(hi + step, step)
    return lo, hi


def _hr_fmt_band(a, b):
    lo = min(a, b)
    hi = max(a, b)
    return f"{_hr_fmt_strike(lo)} to {_hr_fmt_strike(hi)}"


def _hr_retail_anchor_hint(row):
    trade = (row or {}).get("largestLongDteTrade")
    if not isinstance(trade, dict):
        return "anchor unavailable; start from the highest-volume long-DTE strikes"
    side = str(trade.get("side") or "").upper()
    expiry = str(trade.get("expiryDate") or "")
    strike = _hr_fmt_strike(trade.get("strike"))
    px = _hr_to_float(trade.get("contractPrice"), None)
    if isinstance(px, float) and px > 0:
        px_txt = f"quoted ~${px:.2f} (about {_hr_fmt_money(px * 100.0)} for 1 contract)"
    else:
        px_txt = "price n/a"
    return f"{side} {expiry} {strike} ({px_txt})"


def _hr_target_option_side(row):
    bias = _hr_norm_bias((row or {}).get("bias"))
    if bias == "bullish":
        return "CALL"
    if bias == "bearish":
        return "PUT"
    trade = (row or {}).get("largestLongDteTrade")
    side = str((trade or {}).get("side") or "").upper()
    return side if side in {"CALL", "PUT"} else None


def _hr_anchor_side_note(row):
    trade = (row or {}).get("largestLongDteTrade")
    anchor_side = str((trade or {}).get("side") or "").upper()
    target_side = _hr_target_option_side(row)
    bias = _hr_norm_bias((row or {}).get("bias")).upper()
    if anchor_side in {"CALL", "PUT"} and target_side in {"CALL", "PUT"} and anchor_side != target_side and bias in {"BULLISH", "BEARISH"}:
        return f"anchor was {anchor_side}, but aggregated flow still scores {bias}; do not blindly copy the anchor side"
    return None


def _hr_retail_target_lane(row):
    trade = (row or {}).get("largestLongDteTrade")
    if not isinstance(trade, dict):
        return "strike lane unavailable", "duration lane unavailable"
    side = _hr_target_option_side(row)
    strike = _hr_to_float(trade.get("strike"), None)
    spot = _hr_to_float((row or {}).get("spot"), None)
    dte = _hr_to_int(trade.get("dte"), None)
    if strike is None or side not in {"CALL", "PUT"}:
        return "strike lane unavailable", "duration lane unavailable"
    step = _hr_strike_step(strike)
    use_spot_lane = bool(isinstance(spot, float) and spot > 0 and abs(strike - spot) / max(1e-9, abs(spot)) >= 0.20)
    if side == "CALL":
        if use_spot_lane:
            spot_step = _hr_strike_step(spot)
            cons_lo, cons_hi = _hr_band_bounds(spot * 0.98, spot * 1.05, spot_step)
            agg_lo, agg_hi = _hr_band_bounds(spot * 1.05, spot * 1.12, spot_step)
            strike_lane = (
                "calls: anchor is far from spot, so start near the tape instead of copying it; "
                f"conservative {_hr_fmt_band(cons_lo, cons_hi)}; aggressive {_hr_fmt_band(agg_lo, agg_hi)}"
            )
        else:
            cons_lo, cons_hi = _hr_band_bounds(strike * 0.92, strike, step)
            agg_lo, agg_hi = _hr_band_bounds(strike, strike * 1.08, step)
            strike_lane = f"calls: conservative {_hr_fmt_band(cons_lo, cons_hi)}; aggressive {_hr_fmt_band(agg_lo, agg_hi)}"
    else:
        if use_spot_lane:
            spot_step = _hr_strike_step(spot)
            cons_lo, cons_hi = _hr_band_bounds(spot, spot * 1.05, spot_step)
            agg_lo, agg_hi = _hr_band_bounds(spot * 0.90, spot, spot_step)
            strike_lane = (
                "puts: anchor is far from spot, so start near the tape instead of copying it; "
                f"conservative {_hr_fmt_band(cons_lo, cons_hi)}; aggressive {_hr_fmt_band(agg_lo, agg_hi)}"
            )
        else:
            cons_lo, cons_hi = _hr_band_bounds(strike, strike * 1.08, step)
            agg_lo, agg_hi = _hr_band_bounds(strike * 0.92, strike, step)
            strike_lane = f"puts: conservative {_hr_fmt_band(cons_lo, cons_hi)}; aggressive {_hr_fmt_band(agg_lo, agg_hi)}"
    if dte is None:
        duration_lane = "use same expiry first; secondary lane 90-180 DTE"
    elif dte <= 120:
        duration_lane = f"same expiry is primary ({dte} DTE); secondary lane 60-120 DTE"
    elif dte <= 300:
        duration_lane = f"same expiry is valid ({dte} DTE); retail secondary lane 90-180 DTE"
    else:
        duration_lane = f"anchor is very long dated ({dte} DTE); retail lane 120-240 DTE in same direction"
    return strike_lane, duration_lane


def _hr_retail_budget_hint(row):
    trade = (row or {}).get("largestLongDteTrade")
    if not isinstance(trade, dict):
        return "small-account budget lane unavailable"
    px = _hr_to_float(trade.get("contractPrice"), None)
    if not isinstance(px, float) or px <= 0:
        return "small-account budget lane unavailable"
    if px >= 20:
        return "small-account lane: use farther OTM strikes until quoted premium is roughly $2-$8 (about $200-$800 for 1 contract)"
    if px >= 8:
        return "small-account lane: target quoted premium roughly $1.5-$6 (about $150-$600 for 1 contract)"
    if px >= 3:
        return "small-account lane: anchor or 1 strike away often fits quoted premium $1-$4 (about $100-$400 for 1 contract)"
    return "small-account lane: anchor is already low-ticket; prioritize liquidity and spread quality"


def _hr_retail_management_template(row):
    trade = (row or {}).get("largestLongDteTrade")
    if not isinstance(trade, dict):
        return "management template unavailable"
    px = _hr_to_float(trade.get("contractPrice"), None)
    if not isinstance(px, float) or px <= 0:
        return "management template unavailable"
    dte = _hr_to_int(trade.get("dte"), 120)
    if dte >= 300:
        stop_pct = 0.25
        trim1_pct = 0.30
        trim2_pct = 0.60
    elif dte >= 120:
        stop_pct = 0.30
        trim1_pct = 0.35
        trim2_pct = 0.70
    else:
        stop_pct = 0.35
        trim1_pct = 0.40
        trim2_pct = 0.80
    one_lot = px * 100.0
    stop_amt = one_lot * stop_pct
    trim1_amt = one_lot * trim1_pct
    trim2_amt = one_lot * trim2_pct
    return (
        "premium-buying management template (not a forecast): "
        f"stop near -{int(round(stop_pct * 100))}% (~-{_hr_fmt_money(stop_amt)}), "
        f"trim 1 near +{int(round(trim1_pct * 100))}% (~+{_hr_fmt_money(trim1_amt)}), "
        f"trim 2 near +{int(round(trim2_pct * 100))}% (~+{_hr_fmt_money(trim2_amt)})"
    )


def _hr_layman_flow_read(row):
    if not isinstance(row, dict):
        return "the flow read is mixed, so there is no clean directional edge yet"
    bias = _hr_norm_bias(row.get("bias"))
    long_vol = _hr_fmt_num(row.get("longDteTotalVol"))
    long_prem = _hr_fmt_money(row.get("longDteTotalPremiumNotional"))
    pc_vol = row.get("longDtePutCallVol")
    if bias == "bullish":
        if isinstance(pc_vol, (int, float)) and pc_vol < 1:
            return f"buyers leaned into long-dated calls, with {long_vol} contracts and about {long_prem} in premium changing hands"
        return f"bullish flow led the scan, with {long_vol} long-dated contracts and about {long_prem} in premium"
    if bias == "bearish":
        if isinstance(pc_vol, (int, float)) and pc_vol > 1:
            return f"buyers leaned into long-dated puts, with {long_vol} contracts and about {long_prem} in premium changing hands"
        return f"bearish flow led the scan, with {long_vol} long-dated contracts and about {long_prem} in premium"
    return f"flow was active ({long_vol} long-dated contracts / {long_prem} premium), but direction is still mixed"


def _hr_layman_action_read(row, summary):
    age_min = _hr_to_int((summary or {}).get("sourceAgeMinutes"), 0)
    freshness = str((summary or {}).get("sourceFreshness") or "unknown")
    if age_min >= 720:
        return "Use this as a watchlist only. Wait for the next live session and only paper-enter after the flow still points the same way."
    if freshness in {"delayed", "stale", "stale-prior-session"}:
        return "Do not chase this blindly. Re-check the live chain, spreads, and open interest before any paper entry."
    return "Start with the conservative lane, then only paper-enter if the opening tape and OI follow-through still agree with the signal."


def _hr_layman_risk_read(row):
    label, _detail = _hr_opening_closing_read(row)
    if label == "likely fresh opening pressure":
        return "Best case: the trade was new positioning, not just noise."
    if label == "possible fresh positioning":
        return "Promising, but not clean enough to trust without next-session OI confirmation."
    if label == "possible rolls/closing flow":
        return "High caution: this can still be old positions rolling or closing."
    return "High caution: the opening-versus-closing read is mixed."


def _hr_fmt_anchor_from_followup(item):
    anchor = (item or {}).get("anchor")
    if not isinstance(anchor, dict):
        return "anchor n/a"
    side = str(anchor.get("side") or "").upper()
    expiry = str(anchor.get("expiryDate") or "")
    strike = _hr_fmt_strike(anchor.get("strike"))
    if side in {"CALL", "PUT"} and expiry:
        return f"{side} {expiry} {strike}"
    return "anchor n/a"


def _hr_fmt_followup_status(item):
    status = str((item or {}).get("status") or "unresolved").strip().lower()
    if status == "confirmed":
        return "CONFIRMED"
    if status == "rejected":
        return "REJECTED"
    if status == "failed":
        return "FAILED"
    return "UNRESOLVED"


def _hr_fmt_followup_delta(item):
    if not isinstance(item, dict):
        return "OI comparison not available yet"
    delta = item.get("oiDeltaAnchorContract")
    side_delta = item.get("oiDeltaAnchorSide")
    side_pct = item.get("oiDeltaAnchorSidePct")
    if isinstance(delta, (int, float)) and isinstance(side_delta, (int, float)):
        contract_txt = f"same contract OI {_hr_fmt_signed_num(delta)}"
        side_txt = _hr_fmt_signed_num(side_delta)
        if isinstance(side_pct, (int, float)):
            side_txt = f"{side_txt} ({side_pct * 100:+.1f}%)"
        if (float(delta) > 0 > float(side_delta)) or (float(delta) < 0 < float(side_delta)):
            return f"{contract_txt} (primary), expiry-side mixed {side_txt}"
        return f"{contract_txt} | expiry-side OI {side_txt}"
    bits = []
    if isinstance(delta, (int, float)):
        bits.append(f"same contract OI {_hr_fmt_signed_num(delta)}")
    if isinstance(side_delta, (int, float)):
        side_txt = _hr_fmt_signed_num(side_delta)
        if isinstance(side_pct, (int, float)):
            bits.append(f"expiry-side OI {side_txt} ({side_pct * 100:+.1f}%)")
        else:
            bits.append(f"expiry-side OI {side_txt}")
    return " | ".join(bits) if bits else "OI comparison not available yet"


def _hr_scorecard_line(scorecard):
    if not isinstance(scorecard, dict) or str(scorecard.get("status")) != "ok":
        return None
    labeled1 = _hr_to_int(scorecard.get("labeled1s"), 0)
    hit1 = scorecard.get("directionalHitRate1s")
    if labeled1 <= 0 or not isinstance(hit1, (int, float)):
        return None
    lookback = _hr_to_int(scorecard.get("lookbackDays"), SCORECARD_LOOKBACK_DAYS)
    labeled3 = _hr_to_int(scorecard.get("labeled3s"), 0)
    hit3 = scorecard.get("directionalHitRate3s")
    scope = "actionable" if bool(scorecard.get("actionableOnly")) else "labeled"
    if labeled3 > 0 and isinstance(hit3, (int, float)):
        return (
            f"- Recent track record: last {lookback}d {scope} alerts hit direction "
            f"{int(round(hit1 * 100))}% at T+1 ({labeled1} setups) and {int(round(hit3 * 100))}% at T+3 ({labeled3} setups)."
        )
    return (
        f"- Recent track record: last {lookback}d {scope} alerts hit direction "
        f"{int(round(hit1 * 100))}% at T+1 over {labeled1} setup(s)."
    )


def _hr_scorecard_plain_english(scorecard, recommendation_criteria):
    if not isinstance(scorecard, dict) or str(scorecard.get("status")) != "ok":
        return None
    lookback = _hr_to_int(scorecard.get("lookbackDays"), SCORECARD_LOOKBACK_DAYS)
    labeled1 = _hr_to_int(scorecard.get("labeled1s"), 0)
    hit1 = scorecard.get("directionalHitRate1s")
    if labeled1 <= 0 or not isinstance(hit1, (int, float)):
        return None
    labeled3 = _hr_to_int(scorecard.get("labeled3s"), 0)
    hit3 = scorecard.get("directionalHitRate3s")
    good1 = int(round(float(hit1) * labeled1))
    if labeled3 > 0 and isinstance(hit3, (int, float)):
        good3 = int(round(float(hit3) * labeled3))
        base = (
            f"- Reality check: over the last {lookback} days, {good1} of {labeled1} paper-trade setups were right the next session "
            f"and {good3} of {labeled3} still held up by day 3."
        )
    else:
        base = f"- Reality check: over the last {lookback} days, {good1} of {labeled1} paper-trade setups were right the next session."
    if isinstance(recommendation_criteria, dict) and str(recommendation_criteria.get("status")) in {"tightened-hard", "tightened-moderate"}:
        return base + " Until that improves, trade cards stay strict."
    return base


def _hr_market_timing_plain_english(summary, asof_raw=None):
    summary = summary if isinstance(summary, dict) else {}
    run_ts = _parse_dt_utc(asof_raw, assume_tz=timezone.utc) or _parse_dt_utc(summary.get("capturedAtUtc"), assume_tz=timezone.utc)
    source_session = str(summary.get("sourceSessionDate") or "").strip()
    weekend_prior = bool(summary.get("weekendPriorSession"))
    prior_session = bool(summary.get("priorSessionGrace"))
    freshness = str(summary.get("sourceFreshness") or "unknown").lower()
    age_txt = _hr_fmt_age(summary.get("sourceAgeMinutes"))
    if weekend_prior:
        return (
            f"- Market status: US market is closed. This is the most recent completed session ({source_session}), "
            "so use it to build the next-session watchlist and wait for fresh live chain/OI before any paper entry."
        )
    if isinstance(run_ts, datetime) and not _is_us_equity_market_open(run_ts):
        run_ny = run_ts.astimezone(NY_TZ)
        run_session = run_ny.date().isoformat()
        after_close = run_ny.weekday() < 5 and ((run_ny.hour * 60) + run_ny.minute) > ((16 * 60) + 15)
        if after_close and source_session and source_session == run_session:
            return (
                f"- Market status: cash session is over. This is the completed {source_session} recap, "
                "so use it to plan the next session and wait for the next source update before acting."
            )
    if isinstance(run_ts, datetime) and not _is_us_equity_market_open(run_ts) and prior_session:
        return (
            f"- Market status: off-hours. This is prior-session carry from {source_session}, "
            "so use it for prep and wait for the next open before acting."
        )
    if freshness in {"delayed", "stale", "stale-prior-session"}:
        return f"- Data timing: {freshness} ({age_txt} old), so treat this as research first and re-check the live chain before any entry."
    return None


def _hr_watchlist_filter_note(trigger_rows, recommended_rows):
    if not trigger_rows:
        return None
    if recommended_rows:
        dropped = max(0, len(trigger_rows) - len(recommended_rows))
        if dropped > 0:
            return f"- Translation: the trigger board cast a wide net, but only {len(recommended_rows)} setup(s) were strong enough to earn trade cards."
        return None
    return "- Translation: unusual flow showed up, but none of it was strong enough for a paper-trade card yet."


def _hr_watchlist_anchor_line(row, idx=None):
    if not isinstance(row, dict):
        return None
    prefix = f"{idx}. " if isinstance(idx, int) else ""
    largest = _hr_fmt_largest_trade(row)
    if not largest:
        return None
    side_note = _hr_anchor_side_note(row)
    parts = [
        f"{prefix}{row.get('symbol', 'n/a')} | {str(row.get('bias') or 'neutral').upper()}",
        f"anchor print {largest}",
    ]
    if side_note:
        parts.append(side_note)
    return " | ".join(parts)


def _build_human_readable_snapshot(out):
    payload = out if isinstance(out, dict) else {}
    scan_meta = payload.get("optionsScanMeta") or {}
    scan_stats = payload.get("optionsScanStats") or {}
    scan_persistence = payload.get("optionsScanPersistence") or {}
    contract_persistence = payload.get("optionsContractPersistence") or {}
    provider_stats = payload.get("httpProviderStats") or {}
    summary = payload.get("optionsSummary") or {}
    scorecard = payload.get("scorecardSummary") or {}
    labeling = payload.get("tradeOutcomeLabeling") or {}
    watch = payload.get("optionsWatchlist") or []
    trigger_candidates = payload.get("optionsTriggerCandidates") or []
    recommendation_rows = payload.get("recommendedOptionsSetups") or []
    recommendation_criteria = payload.get("optionsRecommendationCriteria") or {}
    followups = payload.get("optionsTriggerFollowups") or {}
    trigger_criteria = payload.get("optionsTriggerCriteria") or {}
    top = recommendation_rows[0] if recommendation_rows else (trigger_candidates[0] if trigger_candidates else (watch[0] if watch else {}))
    followup_checked = _hr_to_int(followups.get("checked"), 0)
    followup_confirmed = _hr_to_int(followups.get("confirmed"), 0)
    followup_rejected = _hr_to_int(followups.get("rejected"), 0)
    followup_failed = _hr_to_int(followups.get("failed"), 0)
    followup_unresolved = _hr_to_int(followups.get("unresolved"), 0)
    followup_pending = _hr_to_int(followups.get("pending"), 0)
    followup_active_confirmed = _hr_to_int(followups.get("activeConfirmed"), 0)
    followup_registered = _hr_to_int(followups.get("registered"), 0)
    followup_latest = followups.get("latestEvaluations") if isinstance(followups.get("latestEvaluations"), list) else []
    followup_tracking = followups.get("trackingSnapshot") if isinstance(followups.get("trackingSnapshot"), dict) else {}

    score_gate = _hr_to_float(trigger_criteria.get("scoreMin"), _hr_to_float(os.getenv("HB_OPTIONS_TRIGGER_SCORE_MIN", "24"), 24.0))
    long_vol_gate = _hr_to_int(trigger_criteria.get("longDteTotalVolMin"), _hr_to_int(os.getenv("HB_OPTIONS_LONG_TOTAL_VOL_MIN", "30000"), 30000))
    long_prem_gate = _hr_to_float(
        trigger_criteria.get("longDteTotalPremiumNotionalMin"),
        _hr_to_float(os.getenv("HB_OPTIONS_LONG_PREMIUM_TRIGGER_MIN", "25000000"), 25000000.0),
    )
    long_gate_mode = str(trigger_criteria.get("longFlowGateMode") or "volume_or_premium")
    dir_gate = _hr_to_int(trigger_criteria.get("directionConfidenceMin"), _hr_to_int(os.getenv("HB_OPTIONS_DIRECTION_CONFIDENCE_MIN", "54"), 54))
    long_dte_gate = _hr_to_int(trigger_criteria.get("longDteMin"), _hr_to_int(os.getenv("HB_OPTIONS_LONG_DTE_MIN", "60"), 60))

    score_val = _hr_to_float(top.get("anomalyScore"), 0.0)
    long_val = _hr_to_int(top.get("longDteTotalVol"), 0)
    long_prem_val = _hr_to_float(top.get("longDteTotalPremiumNotional"), 0.0)
    dir_val = _hr_to_int(top.get("directionalConfidencePct"), 0)
    candidate_state = str(top.get("state") or payload.get("optionsState") or "OFF")
    state_pass = candidate_state == "ON_FREE" or bool(top.get("offhoursPriorSessionAllowed"))
    score_pass = score_val >= score_gate
    long_pass = long_val >= long_vol_gate
    long_prem_pass = long_prem_val >= long_prem_gate
    long_flow_pass = long_pass if long_gate_mode == "volume_only" else (long_pass or long_prem_pass)
    dir_pass = dir_val >= dir_gate
    all_pass = score_pass and long_flow_pass and dir_pass and state_pass

    cc = payload.get("confidenceComposite") or {}
    component_rows = cc.get("components") if isinstance(cc, dict) else []
    component_map = {}
    for row in (component_rows or []):
        if isinstance(row, dict) and row.get("name"):
            component_map[str(row.get("name"))] = row

    trigger_rows = [row for row in trigger_candidates if isinstance(row, dict) and row.get("trigger")]
    recommended_rows = [row for row in recommendation_rows if isinstance(row, dict) and row.get("trigger")]
    if not trigger_rows:
        trigger_rows = [row for row in watch if isinstance(row, dict) and row.get("trigger")]
    leaders = trigger_candidates if trigger_candidates else watch
    leader_rows = [row for row in leaders if _hr_to_float((row or {}).get("anomalyScore"), 0.0) > 0.0] or leaders

    freshness = str(summary.get("sourceFreshness") or "unknown")
    age_min = _hr_to_int(summary.get("sourceAgeMinutes"), 0)
    trade_decision = str(payload.get("tradeDecision", "NO_TRADE"))
    actionability = str(payload.get("actionability", "no_trade"))
    should_alert = bool(payload.get("shouldAlert"))
    actionable_label = (
        "paper-trade ready"
        if recommended_rows and should_alert and actionability != "no_trade"
        else "watchlist only"
        if trigger_rows
        else "stand aside"
    )

    plain_english_lines = []
    if trigger_rows:
        plain_english_lines.append(
            f"- Lead setup: {top.get('symbol', 'n/a')} ({_hr_norm_bias(top.get('bias')).upper()}) | confidence {_hr_fmt_pct(payload.get('confidence'))} | posture {actionable_label}."
        )
        if bool(payload.get("singleTriggerOptionsActionable")):
            plain_english_lines.append("- Why it made the cut: one unusually strong options setup cleared the higher single-trigger actionability bar on its own.")
        plain_english_lines.append(f"- Why it matters: {_hr_layman_flow_read(top)}.")
        if recommended_rows:
            plain_english_lines.append(f"- What to do next: {_hr_layman_action_read(top, summary)}")
        else:
            plain_english_lines.append("- What to do next: keep this on the watchlist only. The trigger board found flow, but none of it cleared the tighter paper-trade bar.")
        plain_english_lines.append(f"- Risk lens: {_hr_layman_risk_read(top)}")
        scorecard_line = _hr_scorecard_plain_english(scorecard, recommendation_criteria)
        if scorecard_line:
            plain_english_lines.append(scorecard_line)
        filter_note = _hr_watchlist_filter_note(trigger_rows, recommended_rows)
        if filter_note:
            plain_english_lines.append(filter_note)
        anchor_note = _hr_anchor_side_note(top)
        if anchor_note:
            plain_english_lines.append(f"- Important nuance: {anchor_note}.")
        timing_line = _hr_market_timing_plain_english(summary, payload.get("asOf"))
        if timing_line:
            plain_english_lines.append(timing_line)
        elif age_min >= 720:
            plain_english_lines.append("- Market status: prior-session carry. Use it as a pre-open watchlist, not a blind entry signal.")
    else:
        plain_english_lines.append("- No clean trigger fired. Treat this run as a scouting pass and wait for better confirmation.")
        if leader_rows:
            plain_english_lines.append(
                f"- Best watchlist name: {leader_rows[0].get('symbol', 'n/a')} ({_hr_norm_bias((leader_rows[0] or {}).get('bias')).upper()}) with score {_hr_fmt_ratio((leader_rows[0] or {}).get('anomalyScore'))}."
            )

    action_card_lines = []
    if recommended_rows:
        for idx, row in enumerate(recommended_rows[:2], 1):
            strike_lane, duration_lane = _hr_retail_target_lane(row)
            management = _hr_retail_management_template(row)
            budget_hint = _hr_retail_budget_hint(row)
            anchor_hint = _hr_retail_anchor_hint(row)
            largest_trade = _hr_fmt_largest_trade(row) or "anchor print unavailable"
            target_side = _hr_target_option_side(row)
            side_word = "calls" if target_side == "CALL" else "puts" if target_side == "PUT" else "options"
            anchor_note = _hr_anchor_side_note(row)
            card = (
                f"{idx}. {row.get('symbol', 'n/a')} | {str(row.get('bias') or 'neutral').upper()} | anchor {anchor_hint}; "
                f"largest print {largest_trade}; start with {side_word}; "
                f"{strike_lane}; {duration_lane}; {management}."
            )
            if budget_hint and "unavailable" not in budget_hint and "already low-ticket" not in budget_hint:
                card = f"{card} Budget lane: {budget_hint}."
            if anchor_note:
                card = f"{card} Note: {anchor_note}."
            action_card_lines.append(card)
        action_card_lines.append("- Entry filter: only paper-enter after the open if price action and OI follow-through still agree with the signal.")
        action_card_lines.append("- OI rule: exact anchor-contract OI is preferred; expiry-side OI is fallback only.")
    elif trigger_rows:
        action_card_lines.append("- No paper-trade card this pass. Triggers exist, but none cleared the tighter recommendation bar.")
        action_card_lines.append("- Watchlist anchor prints to inspect:")
        for idx, row in enumerate(trigger_rows[:2], 1):
            anchor_line = _hr_watchlist_anchor_line(row, idx=idx)
            if anchor_line:
                action_card_lines.append(anchor_line)
    else:
        action_card_lines.append("- No action cards this pass because no setup cleared the trigger gate.")

    verification_lines = []
    if followup_checked > 0:
        verification_lines.append(
            f"- Prior triggers checked: {followup_confirmed} confirmed / {followup_rejected} rejected / {followup_failed} failed / {followup_unresolved} unresolved."
        )
        for idx, item in enumerate(followup_latest[:2], 1):
            verification_lines.append(
                f"{idx}. {item.get('symbol', 'n/a')} | {_hr_fmt_followup_status(item)} | {_hr_fmt_anchor_from_followup(item)} | {_hr_fmt_followup_delta(item)}"
            )
    elif followup_pending > 0:
        verification_lines.append(f"- Pending: {followup_pending} trigger(s) still waiting for a newer source session.")
    else:
        verification_lines.append("- No queued follow-up checks on this pass.")
    if followup_active_confirmed > 0:
        verification_lines.append(f"- Active confirmed triggers being tracked: {followup_active_confirmed}.")
    if isinstance(followup_tracking, dict) and isinstance(followup_tracking.get("days"), list) and followup_tracking.get("days"):
        verification_lines.append("- Last 5 trading days (confirm/reject/fail):")
        for day in (followup_tracking.get("days") or [])[:5]:
            if not isinstance(day, dict):
                continue
            verification_lines.append(
                f"  • {day.get('date', 'n/a')}: C {int(day.get('confirmed') or 0)} | R {int(day.get('rejected') or 0)} | F {int(day.get('failed') or 0)}"
            )
    if isinstance(followup_tracking, dict) and isinstance(followup_tracking.get("activeConfirmed"), list) and followup_tracking.get("activeConfirmed"):
        act = followup_tracking.get("activeConfirmed")[:3]
        verification_lines.append("- Active board (sample):")
        for idx, item in enumerate(act, 1):
            a = item.get("anchor") if isinstance(item.get("anchor"), dict) else {}
            verification_lines.append(
                f"  {idx}. {item.get('symbol', 'n/a')} | {str(item.get('bias') or 'neutral').upper()} | {a.get('side', 'n/a')} {a.get('expiryDate', 'n/a')} {_hr_fmt_strike(a.get('strike'))}"
            )
    if followup_registered > 0:
        verification_lines.append(f"- New anchors queued for next-session OI verification: {followup_registered}.")
    if followups.get("registrationError"):
        verification_lines.append("- Follow-up registration warning: review technical notes.")
    labeled_rows = _hr_to_int(labeling.get("updatedRows"), 0)
    if labeled_rows > 0:
        verification_lines.append(f"- Scorecard refresh: labeled {labeled_rows} older alert(s) this run.")

    technical_lines = []
    technical_lines.append(
        f"- Scan {_hr_fmt_num(scan_meta.get('selectedCount'))}/{_hr_fmt_num(scan_meta.get('candidateUniverseSize'))} | "
        f"feed {payload.get('optionsState', 'OFF')} via {payload.get('optionsMode', 'unknown')} | "
        f"session {summary.get('sourceSessionDate', 'n/a')} | age {_hr_fmt_age(summary.get('sourceAgeMinutes'))}"
    )
    technical_lines.append(
        f"- Coverage CBOE {_hr_fmt_num(scan_stats.get('cboeHits'))} | Nasdaq {_hr_fmt_num(scan_stats.get('nasdaqHits'))} | "
        f"Yahoo {_hr_fmt_num(scan_stats.get('yahooHits'))} | no-chain {_hr_fmt_num(scan_stats.get('noData'))}"
    )
    if isinstance(provider_stats, dict) and provider_stats:
        provider_bits = []
        for provider in ("cboe", "nasdaq", "yahoo"):
            row = provider_stats.get(provider)
            if isinstance(row, dict):
                provider_bits.append(f"{provider} 429={_hr_fmt_num(row.get('http429Count'))}/retry={_hr_fmt_num(row.get('retryCount'))}")
        if provider_bits:
            technical_lines.append("- Rate pressure: " + " | ".join(provider_bits))
    if component_map:
        technical_lines.append(
            f"- Decision {trade_decision} ({actionability}) | components O/T/M/F "
            f"{component_map.get('optionsFlow', {}).get('score')}/"
            f"{component_map.get('technical', {}).get('score')}/"
            f"{component_map.get('macroProfile', {}).get('score')}/"
            f"{component_map.get('fundamental', {}).get('score')}"
        )
    else:
        technical_lines.append(f"- Decision {trade_decision} ({actionability}) | confidence {_hr_fmt_pct(payload.get('confidence'))}")
    if bool(payload.get("singleTriggerOptionsActionable")):
        technical_lines.append("- Actionability override: single high-quality options trigger cleared the elevated gate.")
    technical_lines.append(
        f"- Gate summary: score>={score_gate:.0f}; long flow {'vol only' if long_gate_mode == 'volume_only' else f'vol>={long_vol_gate:,} or prem>={_hr_fmt_money(long_prem_gate)}'}; "
        f"direction>={dir_gate}%; state ON_FREE/prior-session grace"
    )
    if isinstance(recommendation_criteria, dict) and recommendation_criteria:
        rec_tiers = "/".join(str(x).upper() for x in (recommendation_criteria.get("requiredSignificanceTiers") or []))
        technical_lines.append(
            f"- Recommendation bar: {recommendation_criteria.get('status', 'base')} | "
            f"score>={_hr_fmt_ratio(recommendation_criteria.get('scoreMin'))} | "
            f"direction>={_hr_fmt_num(recommendation_criteria.get('directionConfidenceMin'))}% | "
            f"confidence>={_hr_fmt_num(recommendation_criteria.get('confidenceMin'))}% | "
            f"tiers {rec_tiers or 'HIGH/EXTREME'}"
        )
    if top:
        technical_lines.append(
            f"- Lead technicals: {top.get('symbol', 'n/a')} score {_hr_fmt_ratio(top.get('anomalyScore'))} | "
            f"longDTE vol {_hr_fmt_num(top.get('longDteTotalVol'))} | premium {_hr_fmt_money(top.get('longDteTotalPremiumNotional'))} | "
            f"put/call vol {_hr_fmt_ratio(top.get('longDtePutCallVol'))} | direction {_hr_fmt_pct(top.get('directionalConfidencePct'))}"
        )
    if trigger_rows:
        top_technical = []
        for row in trigger_rows[:5]:
            top_technical.append(
                f"{row.get('symbol')} {_hr_fmt_ratio(row.get('anomalyScore'))} {str(row.get('bias') or 'neutral').upper()}"
            )
        technical_lines.append("- Trigger board: " + " | ".join(top_technical))
    stored_scan_rows = _hr_to_int(scan_persistence.get("stored"), 0)
    stored_contract_rows = _hr_to_int(contract_persistence.get("stored"), 0)
    if stored_scan_rows > 0 or stored_contract_rows > 0:
        technical_lines.append(
            f"- History capture: scans {_hr_fmt_num(stored_scan_rows)} | contracts {_hr_fmt_num(stored_contract_rows)}"
        )
    if isinstance(scorecard, dict) and str(scorecard.get("status")) == "ok" and _hr_to_int(scorecard.get("labeled1s"), 0) > 0:
        grade_counts = scorecard.get("gradeCounts") if isinstance(scorecard.get("gradeCounts"), dict) else {}
        grade_bits = []
        for key in ("A", "B", "C", "D"):
            if key in grade_counts:
                grade_bits.append(f"{key}:{_hr_fmt_num(grade_counts.get(key))}")
        scorecard_label = "actionable-only" if bool(scorecard.get("actionableOnly")) else "all-signals"
        base = (
            f"- Scorecard {scorecard_label} { _hr_to_int(scorecard.get('lookbackDays'), SCORECARD_LOOKBACK_DAYS) }d: "
            f"T+1 {_hr_fmt_pct(round(float(scorecard.get('directionalHitRate1s', 0.0)) * 100))}/{_hr_fmt_num(scorecard.get('labeled1s'))}"
        )
        if _hr_to_int(scorecard.get("labeled3s"), 0) > 0 and isinstance(scorecard.get("directionalHitRate3s"), (int, float)):
            base += f" | T+3 {_hr_fmt_pct(round(float(scorecard.get('directionalHitRate3s', 0.0)) * 100))}/{_hr_fmt_num(scorecard.get('labeled3s'))}"
        if grade_bits:
            base += " | grades " + " ".join(grade_bits)
        technical_lines.append(base)
    return {
        "plainEnglish": plain_english_lines,
        "actionCards": action_card_lines,
        "verificationQueue": verification_lines,
        "technicalAppendix": technical_lines,
    }


def render_human_readable_slack_message(out):
    snapshot = _build_human_readable_snapshot(out)
    lines = [f"Heartbeat daily ({_hr_asof_et((out or {}).get('asOf'))})", "", "Plain-English Plan (non-technical)"]
    lines.extend(snapshot.get("plainEnglish") or ["- No layman summary available."])
    lines.extend(["", "Trade Cards (paper trade ideas)"])
    lines.extend(snapshot.get("actionCards") or ["- No trade cards available."])
    lines.extend(["", "Verification Queue"])
    lines.extend(snapshot.get("verificationQueue") or ["- No verification summary available."])
    lines.extend(["", "Technical Appendix (advanced)"])
    lines.extend(snapshot.get("technicalAppendix") or ["- No technical appendix available."])
    return "\n".join(lines)


def attach_human_readable_payload(out, human_readable=None):
    payload = dict(human_readable or {})
    payload.update(_build_human_readable_snapshot(out))
    payload["slackMessage"] = render_human_readable_slack_message(out)
    return payload


def build_rotating_batch(state):
    offsets = state.get("universeOffsets", {})
    timeout_streak = int(state.get("universeTimeoutStreak", 0))
    budget_pressure = int(state.get("universeBudgetPressure", 0))
    min_batch = UNIVERSE_BATCH_MIN_STRESSED if (timeout_streak >= 3 or budget_pressure >= 4) else UNIVERSE_BATCH_MIN_NORMAL
    batch_ceiling = int(clamp(state.get("universeBatchCeiling", UNIVERSE_BATCH_CEILING_DEFAULT), UNIVERSE_BATCH_MIN_STRESSED, UNIVERSE_BATCH_CEILING_DEFAULT))
    target_batch = int(clamp(state.get("universeBatchSize", UNIVERSE_SCAN_BATCH_SIZE), min_batch, batch_ceiling))
    # If we are in a timeout streak, shave the active batch slightly to protect budget while still rotating coverage.
    if timeout_streak >= 2:
        target_batch = int(clamp(target_batch - 1, min_batch, batch_ceiling))
    if budget_pressure >= 2:
        target_batch = int(clamp(target_batch - 1, min_batch, batch_ceiling))

    # Preemptive timeout guard from recent SQLite runtime history: when timeout
    # pressure is already elevated, trim the active batch even before streaks
    # accumulate so rotating coverage stays broad without hard timeouts.
    runtime_timeout_rate = state.get("universeRecentTimeoutRate")
    runtime_sample_runs = int(state.get("universeRuntimeSampleRuns", 0) or 0)
    runtime_recent_attempted_ratio = state.get("universeRecentAttemptedCoverageRatio")
    runtime_recent_processed_ratio = state.get("universeRecentProcessedRatio")
    runtime_recent_bucket_share = state.get("universeRecentMaxBucketShareAvg")
    runtime_recent_diversity = state.get("universeRecentSymbolDiversityRatio")
    runtime_attempted_trend = state.get("universeAttemptedCoverageTrend")
    runtime_processed_trend = state.get("universeProcessedRatioTrend")
    if (
        isinstance(runtime_timeout_rate, (int, float))
        and runtime_sample_runs >= UNIVERSE_PREEMPTIVE_TIMEOUT_SAMPLE_MIN
        and timeout_streak <= 1
    ):
        timeout_rate = float(runtime_timeout_rate)
        if timeout_rate >= UNIVERSE_PREEMPTIVE_TIMEOUT_RATE_HIGH:
            target_batch = int(clamp(target_batch - 2, min_batch, batch_ceiling))
        elif timeout_rate >= UNIVERSE_PREEMPTIVE_TIMEOUT_RATE_WARN:
            target_batch = int(clamp(target_batch - 1, min_batch, batch_ceiling))

    # Preemptive coverage-stress trim: reduce batch slightly when SQLite runtime
    # history shows attempted/processed coverage drifting down before hard timeout
    # streaks appear. This keeps broader rotation reliable under changing latency.
    if runtime_sample_runs >= UNIVERSE_PREEMPTIVE_TIMEOUT_SAMPLE_MIN and timeout_streak <= 1:
        attempted_warn = (
            isinstance(runtime_recent_attempted_ratio, (int, float))
            and float(runtime_recent_attempted_ratio) < UNIVERSE_PREEMPTIVE_ATTEMPTED_RATIO_WARN
        )
        processed_warn = (
            isinstance(runtime_recent_processed_ratio, (int, float))
            and float(runtime_recent_processed_ratio) < UNIVERSE_PREEMPTIVE_PROCESSED_RATIO_WARN
        )
        drift_warn = (
            (isinstance(runtime_attempted_trend, (int, float)) and float(runtime_attempted_trend) <= UNIVERSE_PREEMPTIVE_COVERAGE_DRIFT_WARN)
            or (isinstance(runtime_processed_trend, (int, float)) and float(runtime_processed_trend) <= UNIVERSE_PREEMPTIVE_COVERAGE_DRIFT_WARN)
        )
        if drift_warn and (attempted_warn or processed_warn):
            target_batch = int(clamp(target_batch - 1, min_batch, batch_ceiling))

        # SQLite concentration early-warning: when recent max-bucket-share is high
        # and diversity is soft, pre-trim the batch slightly so broad rotation can
        # recover before hard timeout streaks begin.
        if (
            isinstance(runtime_recent_bucket_share, (int, float))
            and float(runtime_recent_bucket_share) >= UNIVERSE_PREEMPTIVE_BUCKET_SHARE_WARN
            and isinstance(runtime_recent_diversity, (int, float))
            and float(runtime_recent_diversity) <= UNIVERSE_PREEMPTIVE_DIVERSITY_WARN
            and (attempted_warn or processed_warn)
        ):
            target_batch = int(clamp(target_batch - 1, min_batch, batch_ceiling))
    bucket_names = list(UNIVERSE_BUCKETS.keys())
    if not bucket_names:
        return []

    base = target_batch // len(bucket_names)
    remainder = target_batch % len(bucket_names)
    cursor = int(state.get("universeBucketCursor", 0)) % len(bucket_names)

    # Distribute remainders across buckets in rotating order for broader coverage.
    alloc = {b: base for b in bucket_names}

    # Calm-regime starvation-aware remainder distribution: if a bucket has been
    # persistently under-rotated, let it consume spare slots first (without
    # increasing total batch size). This improves breadth recovery while staying
    # within the same timeout budget envelope.
    starvation = state.get("universeBucketStarvation", {}) or {}
    if remainder > 0 and timeout_streak < 2 and budget_pressure < 3 and starvation:
        bucket_order = sorted(
            bucket_names,
            key=lambda b: (
                -clamp(float(starvation.get(b, 0.0) or 0.0), 0.0, 1.0),
                (bucket_names.index(b) - cursor) % len(bucket_names),
            ),
        )
    else:
        bucket_order = [bucket_names[(cursor + i) % len(bucket_names)] for i in range(len(bucket_names))]

    for i in range(remainder):
        b = bucket_order[i % len(bucket_order)]
        alloc[b] += 1

    # Nudge allocation toward buckets with weaker recent coverage.
    # Recompute priorities each move so stronger +/- bias magnitudes can shift
    # more than one slot when capacity allows (without collapsing breadth).
    cov_bias = state.get("universeCoverageBias", {}) or {}
    max_bias_moves = max(0, target_batch // 2)
    for _ in range(max_bias_moves):
        under = sorted((b for b in bucket_names if cov_bias.get(b, 0) > 0), key=lambda b: cov_bias.get(b, 0), reverse=True)
        over = sorted((b for b in bucket_names if cov_bias.get(b, 0) < 0), key=lambda b: cov_bias.get(b, 0))
        if not under or not over:
            break

        src = over[0]
        dst = under[0]
        if alloc.get(src, 0) <= 1:
            cov_bias[src] = min(0, cov_bias.get(src, 0) + 1)
            continue

        alloc[src] -= 1
        alloc[dst] += 1
        cov_bias[src] = cov_bias.get(src, 0) + 1
        cov_bias[dst] = cov_bias.get(dst, 0) - 1

    # In stable regimes, enforce a small per-bucket floor so rotating coverage stays broad.
    # Default to a broader floor in calm conditions unless runtime tuning explicitly overrides it.
    default_min_attempts = UNIVERSE_TARGET_MIN_ATTEMPTS_NORMAL if (timeout_streak < 2 and budget_pressure < 3) else UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED
    runtime_min_attempts = int(clamp(state.get("universeMinAttemptsPerBucket", default_min_attempts), UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED, UNIVERSE_TARGET_MIN_ATTEMPTS_NORMAL))
    if runtime_min_attempts > 1 and timeout_streak < 2 and budget_pressure < 3 and target_batch >= (len(bucket_names) * runtime_min_attempts):
        for b in bucket_names:
            while alloc.get(b, 0) < runtime_min_attempts:
                donors = sorted((x for x in bucket_names if alloc.get(x, 0) > runtime_min_attempts), key=lambda x: alloc.get(x, 0), reverse=True)
                if not donors:
                    break
                donor = donors[0]
                alloc[donor] -= 1
                alloc[b] += 1

    # Coverage-bias rescue floor: in calm regimes, ensure strongly under-rotated
    # buckets receive at least two slots so broader symbol coverage can recover
    # without increasing total batch size.
    if timeout_streak < 2 and budget_pressure < 3 and target_batch >= (len(bucket_names) * UNIVERSE_MIN_ATTEMPTS_PER_BUCKET):
        for rescue_bucket in [b for b in bucket_names if int(cov_bias.get(b, 0)) >= 2 and alloc.get(b, 0) < 2]:
            while alloc.get(rescue_bucket, 0) < 2:
                donors = sorted(
                    (
                        b for b in bucket_names
                        if b != rescue_bucket and alloc.get(b, 0) > 1
                    ),
                    key=lambda b: (int(cov_bias.get(b, 0)), -alloc.get(b, 0)),
                )
                if not donors:
                    break
                donor = donors[0]
                alloc[donor] -= 1
                alloc[rescue_bucket] += 1

    fail_streak = state.get("universeBucketFailStreak", {})
    healthy = [b for b in bucket_names if int(fail_streak.get(b, 0)) < UNIVERSE_BUCKET_FAIL_STREAK_COOLDOWN]
    if healthy and len(healthy) < len(bucket_names):
        # Keep at least one slot for each bucket, but bias spare slots to healthy buckets.
        used = 0
        for b in bucket_names:
            alloc[b] = 1 if alloc[b] > 0 else 0
            used += alloc[b]
        spare = max(0, target_batch - used)
        i = 0
        while spare > 0 and healthy:
            b = healthy[(cursor + i) % len(healthy)]
            alloc[b] += 1
            spare -= 1
            i += 1

    reliability = state.get("universeBucketReliability", {}) or {}
    starvation = state.get("universeBucketStarvation", {}) or {}

    def effective_reliability(bucket_name):
        base_rel = float(reliability.get(bucket_name, 0.6))
        starve = clamp(float(starvation.get(bucket_name, 0.0) or 0.0), 0.0, 1.0)
        if timeout_streak >= 1 or budget_pressure >= 1:
            return clamp(base_rel * (1.0 - (UNIVERSE_STARVATION_RELIABILITY_PENALTY * starve)), 0.02, 1.0)
        # Even in calm regimes, persistent starvation should gently reduce effective reliability
        # so rotation can recover before timeout pressure appears.
        calm_starve_penalty = 0.18 * clamp((starve - 0.55) / 0.45, 0.0, 1.0)
        return clamp(base_rel * (1.0 - calm_starve_penalty), 0.02, 1.0)

    # Rebalance one slot at a time away from persistently low quote-reliability buckets.
    weak_reliability_threshold = 0.18
    if timeout_streak == 0 and budget_pressure == 0:
        max_starvation = max((clamp(float(v or 0.0), 0.0, 1.0) for v in starvation.values()), default=0.0)
        if max_starvation >= 0.85:
            weak_reliability_threshold = 0.24

    for _ in range(len(bucket_names)):
        weak = sorted(bucket_names, key=effective_reliability)
        strong = sorted(bucket_names, key=effective_reliability, reverse=True)
        moved = False
        for src in weak:
            if alloc.get(src, 0) <= 1:
                continue
            if effective_reliability(src) >= weak_reliability_threshold:
                continue
            for dst in strong:
                if dst == src:
                    continue
                if effective_reliability(dst) <= (effective_reliability(src) + 0.12):
                    continue
                alloc[src] -= 1
                alloc[dst] += 1
                moved = True
                break
            if moved:
                break
        if not moved:
            break

    # Keep normal-regime batches broad: avoid one bucket consuming most of the scan.
    if timeout_streak >= 3 or budget_pressure >= 4:
        max_share = UNIVERSE_BUCKET_MAX_SHARE_HEAVY_STRESS
    elif timeout_streak >= 2 or budget_pressure >= 3:
        max_share = UNIVERSE_BUCKET_MAX_SHARE_STRESSED
    else:
        max_share = UNIVERSE_BUCKET_MAX_SHARE_NORMAL
    runtime_max_share = state.get("universeBucketMaxShare")
    if isinstance(runtime_max_share, (int, float)):
        max_share = min(max_share, clamp(float(runtime_max_share), 0.40, UNIVERSE_BUCKET_MAX_SHARE_STRESSED))
    max_per_bucket = max(2, int(math.ceil(target_batch * max_share)))
    overflow_share = 0
    for b in bucket_names:
        if alloc.get(b, 0) > max_per_bucket:
            overflow_share += alloc[b] - max_per_bucket
            alloc[b] = max_per_bucket

    if overflow_share > 0:
        # Push overflow toward healthier / under-allocated buckets first.
        refill_order = sorted(
            bucket_names,
            key=lambda b: (
                alloc.get(b, 0),
                -(effective_reliability(b)),
            ),
        )
        i = 0
        while overflow_share > 0 and refill_order:
            b = refill_order[i % len(refill_order)]
            if alloc.get(b, 0) < max_per_bucket:
                alloc[b] += 1
                overflow_share -= 1
            i += 1
            if i > len(refill_order) * 6:
                break

    # Calm-regime starvation rescue: if one bucket is persistently under-rotated,
    # reserve a small floor allocation so broader symbol coverage can recover
    # before timeout pressure appears.
    if timeout_streak == 0 and budget_pressure == 0 and target_batch >= (len(bucket_names) * UNIVERSE_MIN_ATTEMPTS_PER_BUCKET):
        rescue_candidates = [
            b for b in bucket_names
            if clamp(float(starvation.get(b, 0.0) or 0.0), 0.0, 1.0) >= UNIVERSE_STARVATION_RESCUE_THRESHOLD
            and effective_reliability(b) >= UNIVERSE_STARVATION_RESCUE_RELIABILITY_MIN
            and alloc.get(b, 0) < UNIVERSE_STARVATION_RESCUE_MIN_ALLOC
        ]
        for rescue_bucket in rescue_candidates:
            while alloc.get(rescue_bucket, 0) < UNIVERSE_STARVATION_RESCUE_MIN_ALLOC:
                donors = sorted(
                    (
                        b for b in bucket_names
                        if b != rescue_bucket and alloc.get(b, 0) > UNIVERSE_STARVATION_RESCUE_MIN_ALLOC
                    ),
                    key=lambda b: (
                        alloc.get(b, 0),
                        -clamp(float(starvation.get(b, 0.0) or 0.0), 0.0, 1.0),
                        effective_reliability(b),
                    ),
                    reverse=True,
                )
                if not donors:
                    break
                donor = donors[0]
                alloc[donor] -= 1
                alloc[rescue_bucket] += 1

    # Under sustained budget stress, cap per-bucket allocation before fetching.
    # This avoids building oversized batches that immediately hit per-bucket attempt skips,
    # preserving broad coverage while reducing timeout risk.
    pre_cap = None
    if timeout_streak >= 2 or budget_pressure >= 3:
        pre_cap = UNIVERSE_BUCKET_CAP_STRESSED
    elif budget_pressure >= 1:
        pre_cap = UNIVERSE_BUCKET_CAP_NORMAL

    if pre_cap is not None:
        overflow = 0
        for b in bucket_names:
            if alloc.get(b, 0) > pre_cap:
                overflow += alloc[b] - pre_cap
                alloc[b] = pre_cap

        # Redistribute extra slots to healthier buckets that still have room.
        healthy_bias = sorted(bucket_names, key=effective_reliability, reverse=True)
        i = 0
        while overflow > 0 and healthy_bias:
            b = healthy_bias[(cursor + i) % len(healthy_bias)]
            if alloc.get(b, 0) < pre_cap:
                alloc[b] += 1
                overflow -= 1
            i += 1
            if i > len(healthy_bias) * 4:
                break

    bucket_rows = {}
    for bucket_name in bucket_names:
        bucket = UNIVERSE_BUCKETS[bucket_name]
        items = list(bucket.items())
        n = len(items)
        off = int(offsets.get(bucket_name, 0)) % max(1, n)
        take = min(alloc[bucket_name], n)
        rows = []
        for i in range(take):
            t, s = items[(off + i) % n]
            rows.append((bucket_name, t, s))
        bucket_rows[bucket_name] = rows
        offsets[bucket_name] = (off + take) % max(1, n)

    # Interleave buckets in rotating order so timeout cuts still preserve broad coverage.
    # Under coverage stress, lightly prioritize under-covered buckets earlier in the pass
    # so soft-budget exits still improve symbol rotation quality.
    base_order = [bucket_names[(cursor + j) % len(bucket_names)] for j in range(len(bucket_names))]
    interleave_order = list(base_order)
    cov_bias_for_order = state.get("universeCoverageBias", {}) or {}
    if cov_bias_for_order:
        interleave_order = sorted(
            base_order,
            key=lambda b: (-int(cov_bias_for_order.get(b, 0)), base_order.index(b)),
        )

    batch = []
    max_take = max((len(v) for v in bucket_rows.values()), default=0)
    for i in range(max_take):
        for b in interleave_order:
            rows = bucket_rows.get(b, [])
            if i < len(rows):
                batch.append(rows[i])

    # Do not advance offsets here. We advance only by attempted symbols after the scan
    # so early soft-stops/timeouts do not silently skip unattempted tickers.
    state["universeLastAlloc"] = alloc
    return batch


def analyze_universe_batch(state):
    start = time.monotonic()
    soft_budget_util = clamp(
        float(state.get("universeSoftBudgetUtilization", UNIVERSE_SOFT_BUDGET_UTILIZATION)),
        UNIVERSE_SOFT_BUDGET_UTILIZATION_MIN,
        UNIVERSE_SOFT_BUDGET_UTILIZATION_MAX,
    )
    leaders = []
    batch = build_rotating_batch(state)

    coarse = []
    attempted = 0
    timed_out = False
    soft_budget_stop = False
    bucket_attempts = {k: 0 for k in UNIVERSE_BUCKETS.keys()}
    bucket_hits = {k: 0 for k in UNIVERSE_BUCKETS.keys()}

    last_alloc = state.get("universeLastAlloc", {})
    default_cap = int(clamp(math.ceil(len(batch) / max(1, len(UNIVERSE_BUCKETS))), UNIVERSE_MIN_ATTEMPTS_PER_BUCKET, UNIVERSE_MAX_ATTEMPTS_PER_BUCKET))
    bucket_caps = {
        b: int(clamp(last_alloc.get(b, default_cap), UNIVERSE_MIN_ATTEMPTS_PER_BUCKET, UNIVERSE_MAX_ATTEMPTS_PER_BUCKET))
        for b in UNIVERSE_BUCKETS.keys()
    }

    # Keep runtime caps aligned with current batch share guardrails so one bucket
    # cannot consume excessive attempts when pressure builds.
    runtime_max_share = state.get("universeBucketMaxShare")
    if isinstance(runtime_max_share, (int, float)):
        share_cap = max(2, int(math.ceil(len(batch) * clamp(float(runtime_max_share), 0.40, UNIVERSE_BUCKET_MAX_SHARE_STRESSED))))
        bucket_caps = {b: min(v, share_cap) for b, v in bucket_caps.items()}

    pressure = int(state.get("universeBudgetPressure", 0))
    timeout_streak = int(state.get("universeTimeoutStreak", 0))
    stable_runs = int(state.get("universeStableRuns", 0))

    if pressure >= 3 or timeout_streak >= 2:
        bucket_caps = {b: min(v, UNIVERSE_BUCKET_CAP_STRESSED) for b, v in bucket_caps.items()}
    elif pressure >= 1:
        bucket_caps = {b: min(v, UNIVERSE_BUCKET_CAP_NORMAL) for b, v in bucket_caps.items()}

    reliability_map = state.get("universeBucketReliability", {}) or {}
    if pressure >= 2 or timeout_streak >= 2:
        # Under timeout stress, cap chronic low-reliability buckets more aggressively
        # so broad rotation can continue without over-spending budget on repeated misses.
        for b, rel in reliability_map.items():
            if float(rel or 0.0) < 0.12:
                bucket_caps[b] = min(bucket_caps.get(b, UNIVERSE_BUCKET_CAP_STRESSED), 2)

    required_buckets = {b for (b, _, _) in batch}
    min_attempts_per_bucket = int(clamp(state.get("universeMinAttemptsPerBucket", UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED), UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED, UNIVERSE_TARGET_MIN_ATTEMPTS_NORMAL))
    required_attempts_by_bucket = {
        b: min(min_attempts_per_bucket, int(bucket_caps.get(b, default_cap)))
        for b in required_buckets
    }

    for idx, (bucket_name, ticker, sym) in enumerate(batch):
        elapsed_now = time.monotonic() - start
        if elapsed_now >= UNIVERSE_SCAN_TIME_BUDGET_SEC:
            timed_out = True
            break

        # Soft-stop before hard timeout once each active bucket has at least one look.
        # Use active-batch buckets rather than full universe so stress pre-caps don't block stops.
        bucket_coverage_ok = all(bucket_attempts.get(b, 0) >= required_attempts_by_bucket.get(b, 1) for b in required_buckets)

        # In calm regimes, avoid exiting too early when coverage has attempts but very few
        # successful quotes. This keeps symbol rotation broader without relaxing timeout caps.
        hit_bucket_count = sum(1 for b in required_buckets if bucket_hits.get(b, 0) > 0)
        min_hit_buckets = max(1, int(math.ceil(len(required_buckets) * 0.67)))
        coverage_quality_ok = (hit_bucket_count >= min_hit_buckets)
        if pressure >= 1 or timeout_streak >= 1:
            coverage_quality_ok = True

        processed_success_ratio = (len(coarse) / attempted) if attempted > 0 else 0.0
        attempted_coverage_ratio = (attempted / len(batch)) if len(batch) > 0 else 0.0
        processed_quality_ok = True
        attempted_quality_ok = True
        if pressure == 0 and timeout_streak == 0:
            # In calm regimes, avoid soft-stopping when too many attempts are misses.
            # This preserves broader rotating symbol coverage without relaxing hard budget caps.
            processed_quality_ok = processed_success_ratio >= UNIVERSE_SOFT_STOP_MIN_PROCESSED_RATIO_CALM
            # Also require most of the active batch to be attempted before soft-stop.
            # This improves rotating universe breadth while preserving timeout safety.
            attempted_quality_ok = attempted_coverage_ratio >= UNIVERSE_SOFT_STOP_MIN_ATTEMPTED_RATIO_CALM

        if bucket_coverage_ok and coverage_quality_ok and processed_quality_ok and attempted_quality_ok and elapsed_now >= (UNIVERSE_SCAN_TIME_BUDGET_SEC * soft_budget_util):
            soft_budget_stop = True
            break

        if bucket_attempts.get(bucket_name, 0) >= bucket_caps.get(bucket_name, default_cap):
            continue
        attempted += 1
        bucket_attempts[bucket_name] = bucket_attempts.get(bucket_name, 0) + 1
        remaining = max(0.20, UNIVERSE_SCAN_TIME_BUDGET_SEC - (time.monotonic() - start))
        timeout_cap = UNIVERSE_PRESSURE_TIMEOUT_CAP_SEC if pressure >= 3 else 1.0
        timeout_floor = UNIVERSE_QUOTE_TIMEOUT_FLOOR_STRESSED_SEC if (pressure >= 2 or timeout_streak >= 2) else UNIVERSE_QUOTE_TIMEOUT_FLOOR_NORMAL_SEC
        # After minimum breadth is achieved, allow slightly shorter per-quote floors to
        # keep rotation broad and reduce hard timeout risk under heavy latency.
        if bucket_coverage_ok:
            timeout_floor = min(timeout_floor, UNIVERSE_QUOTE_TIMEOUT_FLOOR_POST_COVERAGE_SEC)
        reliability = float((state.get("universeBucketReliability", {}) or {}).get(bucket_name, 0.55))
        # Lower-reliability buckets get a slightly shorter timeout so broad rotation can continue.
        timeout_mult = clamp(0.75 + (reliability * 0.55), 0.70, 1.15)

        # Coverage catch-up bias: when some active buckets still have not reached
        # minimum attempts, trim per-quote timeout for already-covered buckets so
        # we can rotate into uncovered buckets before budget exhaustion.
        uncovered_buckets = sum(
            1
            for b in required_buckets
            if bucket_attempts.get(b, 0) < required_attempts_by_bucket.get(b, 1)
        )
        if uncovered_buckets > 0 and bucket_attempts.get(bucket_name, 0) >= required_attempts_by_bucket.get(bucket_name, 1):
            uncovered_ratio = uncovered_buckets / max(1, len(required_buckets))
            timeout_mult *= (1.0 - (0.14 * uncovered_ratio))

        # In-run miss control: if a bucket has repeated misses and other buckets
        # still need coverage, trim timeout slightly to preserve broad rotation
        # and avoid end-of-budget hard timeouts.
        miss_count = max(0, int(bucket_attempts.get(bucket_name, 0)) - int(bucket_hits.get(bucket_name, 0)))
        if uncovered_buckets > 0 and miss_count >= 2:
            miss_scale = clamp((miss_count - 1) / 3.0, 0.0, 1.0)
            timeout_mult *= (1.0 - (0.12 * miss_scale))

        per_quote_timeout = clamp((remaining / max(1, len(batch) - idx)) * timeout_mult, timeout_floor, timeout_cap)
        try:
            q = parse_quote(sym, timeout=per_quote_timeout)
            if not q:
                continue
            r1 = pct(q["close"], q["open"]) if q.get("open") else 0.0
            coarse_score = 1 if r1 > 0.9 else (-1 if r1 < -0.9 else 0)
            coarse.append({"bucket": bucket_name, "ticker": ticker, "sym": sym, "r1": r1, "score": coarse_score})
            bucket_hits[bucket_name] = bucket_hits.get(bucket_name, 0) + 1
        except Exception:
            continue

    timed_out_hard = timed_out and attempted < max(4, len(batch) // 2)

    # Advance rotation by what we actually attempted (not what we planned).
    # This preserves broad coverage under soft-budget exits by retrying unattempted symbols
    # on the next run instead of skipping over them.
    bucket_names = list(UNIVERSE_BUCKETS.keys())
    offsets = state.get("universeOffsets", {}) or {}
    for b in bucket_names:
        members_n = max(1, len(UNIVERSE_BUCKETS.get(b, {})))
        cur_off = int(offsets.get(b, 0)) % members_n
        offsets[b] = (cur_off + int(bucket_attempts.get(b, 0))) % members_n
    state["universeOffsets"] = offsets
    if bucket_names:
        state["universeBucketCursor"] = (int(state.get("universeBucketCursor", 0)) + 1) % len(bucket_names)

    if not coarse:
        fail_streak = state.get("universeBucketFailStreak", {})
        for b in UNIVERSE_BUCKETS.keys():
            if bucket_attempts.get(b, 0) > 0 and bucket_hits.get(b, 0) == 0:
                fail_streak[b] = int(fail_streak.get(b, 0)) + 1
            elif bucket_hits.get(b, 0) > 0:
                fail_streak[b] = 0
        state["universeBucketFailStreak"] = fail_streak
        meta = {
            "batchSize": len(batch),
            "attempted": attempted,
            "timedOut": timed_out_hard,
            "softBudgetStop": soft_budget_stop,
            "bucketAttempts": bucket_attempts,
            "bucketHits": bucket_hits,
            "bucketCap": bucket_caps,
            "requiredBuckets": sorted(required_buckets),
            "requiredAttemptsPerBucket": required_attempts_by_bucket,
            "nextBatchSize": state.get("universeBatchSize", len(batch)),
            "budgetPressure": state.get("universeBudgetPressure", 0),
            "softBudgetUtilization": round(soft_budget_util, 3),
            "scanBudgetSec": round(UNIVERSE_SCAN_TIME_BUDGET_SEC, 3),
            "bucketFailStreak": state.get("universeBucketFailStreak", {}),
        }
        return [], [], [], meta

    # Deepen only strongest movers while respecting timeout budget.
    runtime_deepen_cap = int(clamp(state.get("universeDeepenCap", UNIVERSE_DAILY_DEEPEN_LIMIT), 1, UNIVERSE_DAILY_DEEPEN_LIMIT))
    deepen_ceiling = max(1, min(runtime_deepen_cap, UNIVERSE_DAILY_DEEPEN_LIMIT - min(2, timeout_streak)))
    if pressure >= 3:
        deepen_ceiling = max(1, deepen_ceiling - 1)
    if stable_runs >= 3 and pressure == 0:
        deepen_ceiling = min(UNIVERSE_DAILY_DEEPEN_LIMIT + 1, deepen_ceiling + 1)
    deepen_limit = min(deepen_ceiling, max(1, len(coarse) // 3 + 1))
    deepen = sorted(coarse, key=lambda x: abs(x["r1"]), reverse=True)[:deepen_limit]
    # Ensure at least one deepen attempt when we have any coarse movers.
    if not deepen and coarse:
        deepen = sorted(coarse, key=lambda x: abs(x["r1"]), reverse=True)[:UNIVERSE_DEEPEN_MIN_ATTEMPTS]
    deepen_map = {(x["ticker"], x["sym"]): x for x in deepen}

    deepened = 0
    deepen_budget_skips = 0
    deepen_targets_left = len(deepen_map)
    for row in coarse:
        final = dict(row)
        key = (row["ticker"], row["sym"])
        # Leave headroom so deepening cannot blow the scan budget.
        if key in deepen_map:
            remaining_budget = UNIVERSE_SCAN_TIME_BUDGET_SEC - (time.monotonic() - start)
            min_deepen_budget = UNIVERSE_DEEPEN_TIMEOUT_FLOOR_FORCE_SEC if deepened < UNIVERSE_DEEPEN_MIN_ATTEMPTS else UNIVERSE_DEEPEN_TIMEOUT_MIN_SEC
            if remaining_budget <= min_deepen_budget:
                deepen_budget_skips += 1
                deepen_targets_left = max(0, deepen_targets_left - 1)
            else:
                per_daily_timeout = clamp(
                    remaining_budget / max(1, deepen_targets_left + 1),
                    min_deepen_budget,
                    UNIVERSE_DEEPEN_TIMEOUT_MAX_SEC,
                )
                deepen_targets_left = max(0, deepen_targets_left - 1)
                try:
                    d = parse_daily(row["sym"], timeout=per_daily_timeout)
                    if len(d) >= 60:
                        closes = [x["close"] for x in d]
                        final["r1"] = pct(closes[-1], closes[-2])
                        sma20 = statistics.fmean(closes[-20:])
                        sma50 = statistics.fmean(closes[-50:])
                        score = 0
                        if closes[-1] > sma20:
                            score += 1
                        if sma20 > sma50:
                            score += 1
                        if final["r1"] > 1.25:
                            score += 1
                        if final["r1"] < -1.25:
                            score -= 1
                        final["score"] = score
                        deepened += 1
                except Exception:
                    pass
        leaders.append({"ticker": final["ticker"], "r1": final["r1"], "score": final["score"], "bucket": final["bucket"]})

    elapsed = time.monotonic() - start
    prev_streak = int(state.get("universeTimeoutStreak", 0))
    if timed_out_hard:
        new_streak = min(UNIVERSE_TIMEOUT_STREAK_MAX, prev_streak + 1)
        state["universeTimeoutStreak"] = new_streak
        state["universeStableRuns"] = 0
        if new_streak >= 2:
            pressure_now = int(state.get("universeBudgetPressure", 0))
            shrink_floor = UNIVERSE_BATCH_MIN_STRESSED if (new_streak >= 3 or pressure_now >= 4) else UNIVERSE_BATCH_ANTI_SHRINK_FLOOR
            state["universeBatchSize"] = int(clamp(state.get("universeBatchSize", len(batch)) - 1, shrink_floor, 12))
    else:
        state["universeTimeoutStreak"] = 0
        stable_runs = int(state.get("universeStableRuns", 0)) + 1
        state["universeStableRuns"] = stable_runs
        if attempted >= len(batch) and elapsed < (UNIVERSE_SCAN_TIME_BUDGET_SEC * 0.70):
            step = 2 if (stable_runs >= 4 and state.get("universeBudgetPressure", 0) == 0) else 1
            state["universeBatchSize"] = int(clamp(state.get("universeBatchSize", len(batch)) + step, UNIVERSE_BATCH_MIN_NORMAL, 12))

    prev_pressure = int(state.get("universeBudgetPressure", 0))
    if timed_out:
        state["universeBudgetPressure"] = min(UNIVERSE_BUDGET_PRESSURE_MAX, prev_pressure + 1)
    elif elapsed < (UNIVERSE_SCAN_TIME_BUDGET_SEC * 0.75):
        state["universeBudgetPressure"] = max(0, prev_pressure - 1)

    fail_streak = state.get("universeBucketFailStreak", {})
    for b in UNIVERSE_BUCKETS.keys():
        if bucket_attempts.get(b, 0) > 0 and bucket_hits.get(b, 0) == 0:
            fail_streak[b] = int(fail_streak.get(b, 0)) + 1
        elif bucket_hits.get(b, 0) > 0:
            fail_streak[b] = 0
    state["universeBucketFailStreak"] = fail_streak

    sampled = list(leaders)
    leaders.sort(key=lambda x: (x["score"], x["r1"]), reverse=True)
    laggards = sorted(sampled, key=lambda x: (x["score"], x["r1"]))
    meta = {
        "batchSize": len(batch),
        "attempted": attempted,
        "processed": len(coarse),
        "deepened": deepened,
        "deepenBudgetSkips": deepen_budget_skips,
        "timedOut": timed_out_hard,
        "softBudgetStop": soft_budget_stop,
        "timeoutStreak": state.get("universeTimeoutStreak", 0),
        "budgetHit": timed_out,
        "elapsedSec": round(elapsed, 3),
        "bucketAttempts": bucket_attempts,
        "bucketHits": bucket_hits,
        "bucketCap": bucket_caps,
        "requiredBuckets": sorted(required_buckets),
        "requiredAttemptsPerBucket": required_attempts_by_bucket,
        "nextBatchSize": state.get("universeBatchSize", len(batch)),
        "budgetPressure": state.get("universeBudgetPressure", 0),
        "softBudgetUtilization": round(soft_budget_util, 3),
        "scanBudgetSec": round(UNIVERSE_SCAN_TIME_BUDGET_SEC, 3),
        "bucketFailStreak": state.get("universeBucketFailStreak", {}),
    }
    return leaders[:3], laggards[:3], sampled, meta


def market_profile_spy(spy_daily, bins=24, lookback=60):
    rows = [r for r in spy_daily[-lookback:] if r.get("close") and r.get("volume")]
    if len(rows) < 20:
        return None
    closes = [r["close"] for r in rows]
    vols = [r["volume"] for r in rows]
    lo, hi = min(closes), max(closes)
    if hi <= lo:
        return None
    step = (hi - lo) / bins
    bucket_vol = [0.0 for _ in range(bins)]
    for c, v in zip(closes, vols):
        idx = min(bins - 1, max(0, int((c - lo) / step)))
        bucket_vol[idx] += v

    poc_idx = max(range(bins), key=lambda i: bucket_vol[i])
    poc_price = lo + (poc_idx + 0.5) * step

    total = sum(bucket_vol)
    target = total * 0.70
    used = bucket_vol[poc_idx]
    selected = {poc_idx}
    l, r = poc_idx - 1, poc_idx + 1
    while used < target and (l >= 0 or r < bins):
        lv = bucket_vol[l] if l >= 0 else -1
        rv = bucket_vol[r] if r < bins else -1
        if rv >= lv:
            if r < bins:
                selected.add(r)
                used += bucket_vol[r]
                r += 1
            elif l >= 0:
                selected.add(l)
                used += bucket_vol[l]
                l -= 1
        else:
            if l >= 0:
                selected.add(l)
                used += bucket_vol[l]
                l -= 1
            elif r < bins:
                selected.add(r)
                used += bucket_vol[r]
                r += 1

    val_idx = min(selected)
    vah_idx = max(selected)
    val = lo + val_idx * step
    vah = lo + (vah_idx + 1) * step
    return {"poc": round(poc_price, 2), "val": round(val, 2), "vah": round(vah, 2), "lookbackDays": lookback}


def strict_calibration_outcome(row):
    return 1.0 if is_strict_signal_row(row) else 0.0


def strict_calibration_outcome_horizon(rows, idx):
    if idx + 1 >= len(rows):
        return None
    next1 = strict_calibration_outcome(rows[idx + 1])
    if idx + 2 >= len(rows):
        return next1
    next2 = strict_calibration_outcome(rows[idx + 2])
    return (next1 * 0.7) + (next2 * 0.3)


def calibration_outcome(row):
    # Confidence calibration should be anchored primarily to realized trigger/critical
    # persistence. should_alert is policy-derived, so treat alert-only rows as partial
    # evidence instead of full positives to reduce circularity in SQLite calibration.
    if strict_calibration_outcome(row) == 1.0:
        return 1.0
    if row.get("should_alert", 0) == 1:
        return CALIBRATION_ALERT_ONLY_EVIDENCE
    return 0.0


def confidence_to_prob(conf):
    return clamp((float(conf) - 40.0) / 45.0, 0.05, 0.95)


def calibration_outcome_horizon(rows, idx):
    # Actionable-signal quality should reward persistence, not one-off noise.
    if idx + 1 >= len(rows):
        return None
    next1 = calibration_outcome(rows[idx + 1])
    if idx + 2 >= len(rows):
        return next1
    next2 = calibration_outcome(rows[idx + 2])
    return (next1 * 0.7) + (next2 * 0.3)


def build_empirical_quality_pairs(rows, window=90):
    recent = rows[-window:] if len(rows) > window else rows
    if len(recent) < 20:
        return []
    pairs = []
    n = len(recent)
    for i in range(n - 1):
        cur = recent[i]
        outcome = calibration_outcome_horizon(recent, i)
        if outcome is None:
            continue
        recency = 0.99 ** (n - 2 - i)
        pairs.append((float(cur["confidence"]), outcome, recency))
    return pairs


def horizon_outcomes(rows, window=None):
    recent = rows[-window:] if (window and len(rows) > window) else rows
    out = []
    for i in range(len(recent) - 1):
        h = calibration_outcome_horizon(recent, i)
        if h is not None:
            out.append(h)
    return out


def empirical_quality_from_rows(rows, raw_conf, window=90):
    pairs = build_empirical_quality_pairs(rows, window=window)
    if len(pairs) < 20:
        return None

    lo = max(40.0, raw_conf - 7.0)
    hi = min(85.0, raw_conf + 7.0)
    local = [(y, w) for x, y, w in pairs if lo <= x <= hi]
    local_w_sum = sum(w for _, w in local)
    if local_w_sum < 8.0:
        local = []

    # Confidence-bin estimate for stability when local neighborhood is sparse.
    bin_w = 5.0
    bins = {}
    for x, y, w in pairs:
        b = int((x // bin_w) * bin_w)
        bins.setdefault(b, []).append((y, w))
    b0 = int((raw_conf // bin_w) * bin_w)
    bin_vals = bins.get(b0, []) + bins.get(b0 - int(bin_w), []) + bins.get(b0 + int(bin_w), [])
    bin_w_sum = sum(w for _, w in bin_vals)

    # Bayesian shrinkage toward neutral baseline to reduce noisy swings.
    prior_mean = 0.50
    prior_weight = 10.0
    est_local = ((sum(y * w for y, w in local) + prior_mean * prior_weight) / (local_w_sum + prior_weight)) if local else None
    est_bin = ((sum(y * w for y, w in bin_vals) + prior_mean * prior_weight) / (bin_w_sum + prior_weight)) if bin_w_sum >= 8.0 else None
    if est_local is not None and est_bin is not None:
        return (est_local * 0.6) + (est_bin * 0.4)
    return est_local if est_local is not None else est_bin


def empirical_quality_details_from_rows(rows, raw_conf, window=90):
    q = empirical_quality_from_rows(rows, raw_conf, window=window)
    if q is None:
        return None

    pairs = build_empirical_quality_pairs(rows, window=window)
    if not pairs:
        return None

    lo = max(40.0, raw_conf - 7.0)
    hi = min(85.0, raw_conf + 7.0)
    local = [(y, w) for x, y, w in pairs if lo <= x <= hi]
    local_w_sum = sum(w for _, w in local)
    if local_w_sum < 8.0:
        local = []

    bin_w = 5.0
    bins = {}
    for x, y, w in pairs:
        b = int((x // bin_w) * bin_w)
        bins.setdefault(b, []).append((y, w))
    b0 = int((raw_conf // bin_w) * bin_w)
    bin_vals = bins.get(b0, []) + bins.get(b0 - int(bin_w), []) + bins.get(b0 + int(bin_w), [])

    active = local if local else bin_vals
    support = sum(w for _, w in active)
    support_eff_num = support * support
    support_eff_den = sum(w * w for _, w in active)
    support_eff = (support_eff_num / support_eff_den) if support_eff_den > 1e-9 else support

    # Higher uncertainty => weaker empirical influence.
    err = math.sqrt((q * (1.0 - q)) / max(1.0, support_eff))
    confidence = clamp(1.0 - (err / 0.20), 0.15, 1.0)
    conservative_q = clamp(q - min(0.12, 1.28 * err), 0.0, 1.0)
    return {
        "quality": q,
        "conservativeQuality": conservative_q,
        "support": round(support_eff, 1),
        "stderr": round(err, 4),
        "confidence": confidence,
    }


def strict_empirical_quality_details(rows, raw_conf, window=170, band=5.0):
    vals = [r for r in rows if r.get("confidence") is not None]
    if len(vals) < 55:
        return None

    recent = vals[-window:] if len(vals) > window else vals
    weighted = []
    n = len(recent)
    for i, row in enumerate(recent):
        conf = row.get("confidence")
        if conf is None:
            continue
        conf_f = float(conf)
        dist = abs(conf_f - float(raw_conf))
        if dist > (band + 3.0):
            continue

        out = strict_calibration_outcome_horizon(recent, i)
        if out is None:
            continue

        proximity = clamp(1.0 - (dist / max(1e-9, (band + 3.0))), 0.20, 1.0)
        recency = 0.992 ** (n - 1 - i)
        w = proximity * recency
        weighted.append((float(out), confidence_to_prob(conf_f), w))

    w_sum = sum(w for _, _, w in weighted)
    if w_sum < 7.0:
        return None

    observed = sum(o * w for o, _, w in weighted) / w_sum
    expected = sum(e * w for _, e, w in weighted) / w_sum
    gap = observed - expected
    err = math.sqrt((observed * (1.0 - observed)) / max(1.0, w_sum))
    conservative_observed = clamp(observed - min(0.14, 1.28 * err), 0.0, 1.0)

    return {
        "observed": observed,
        "conservativeObserved": conservative_observed,
        "expected": expected,
        "gap": gap,
        "stderr": err,
        "support": w_sum,
        "window": len(recent),
    }


def compute_calibration_from_rows(rows, min_samples=30):
    if len(rows) < max(3, min_samples):
        return None

    samples = []
    n = len(rows)
    for i in range(n - 1):
        cur = rows[i]
        outcome = calibration_outcome_horizon(rows, i)
        if outcome is None:
            continue

        # Recency weighting prevents stale history from dominating calibration.
        recency = 0.985 ** (n - 2 - i)
        weight = 1.0 * recency
        if cur["critical"] == 1:
            weight += 0.35 * recency
        if cur["trigger_count"] >= 3:
            weight += 0.2 * recency
        if bool(cur.get("singleTriggerOptionsActionable")):
            weight += 0.18 * recency
        samples.append((float(cur["confidence"]), outcome, weight))

    if len(samples) < min_samples:
        return None

    w_sum = sum(w for _, _, w in samples)
    w2_sum = sum(w * w for _, _, w in samples)
    eff_n = (w_sum * w_sum / w2_sum) if w2_sum > 1e-9 else float(len(samples))
    x_bar = sum(x * w for x, _, w in samples) / w_sum
    y_bar = sum(y * w for _, y, w in samples) / w_sum

    cov = sum(w * (x - x_bar) * (y - y_bar) for x, y, w in samples)
    var = sum(w * (x - x_bar) ** 2 for x, _, w in samples)
    if var <= 1e-9:
        return None

    slope = cov / var
    intercept = y_bar - slope * x_bar

    y_var = sum(w * (y - y_bar) ** 2 for _, y, w in samples)
    r2 = 0.0
    if y_var > 1e-9:
        r2 = clamp((cov * cov) / (var * y_var), 0.0, 1.0)

    hi = [(y, w) for x, y, w in samples if x >= 65.0]
    lo = [(y, w) for x, y, w in samples if x <= 55.0]
    hi_rate = (sum(y * w for y, w in hi) / sum(w for _, w in hi)) if hi and sum(w for _, w in hi) > 0 else y_bar
    lo_rate = (sum(y * w for y, w in lo) / sum(w for _, w in lo)) if lo and sum(w for _, w in lo) > 0 else y_bar
    lift = hi_rate - lo_rate

    recent = samples[-45:] if len(samples) > 45 else samples
    recent_hi = [y for x, y, _ in recent if x >= 65.0]
    recent_lo = [y for x, y, _ in recent if x <= 55.0]
    recent_hi_rate = statistics.fmean(recent_hi) if recent_hi else y_bar
    recent_lo_rate = statistics.fmean(recent_lo) if recent_lo else y_bar
    recent_lift = recent_hi_rate - recent_lo_rate

    # Weighted Brier score on naive confidence->probability mapping.
    brier_num = 0.0
    for x, y, w in samples:
        p = confidence_to_prob(x)
        brier_num += w * ((p - y) ** 2)
    brier = (brier_num / w_sum) if w_sum > 0 else 0.25

    recent_w_sum = sum(w for _, _, w in recent)
    recent_brier_num = 0.0
    for x, y, w in recent:
        p = confidence_to_prob(x)
        recent_brier_num += w * ((p - y) ** 2)
    recent_brier = (recent_brier_num / recent_w_sum) if recent_w_sum > 0 else brier

    return {
        "slope": slope,
        "intercept": intercept,
        "samples": len(samples),
        "effectiveSamples": round(eff_n, 1),
        "observedRate": y_bar,
        "r2": r2,
        "weightedSum": round(w_sum, 3),
        "brier": round(brier, 4),
        "recentBrier": round(recent_brier, 4),
        "hiRate": round(hi_rate, 3),
        "loRate": round(lo_rate, 3),
        "lift": round(lift, 3),
        "recentLift": round(recent_lift, 3),
        "recentHiRate": round(recent_hi_rate, 3),
        "recentLoRate": round(recent_lo_rate, 3),
        "outcomeMode": "next_run_70_next2_30",
    }


def blend_calibrations(base_cal, recent_cal):
    if not base_cal and not recent_cal:
        return None
    if base_cal and not recent_cal:
        out = dict(base_cal)
        out["mode"] = "base-only"
        return out
    if recent_cal and not base_cal:
        out = dict(recent_cal)
        out["mode"] = "recent-only"
        return out

    base_eff = float(base_cal.get("effectiveSamples", base_cal.get("samples", 0)) or 0.0)
    recent_eff = float(recent_cal.get("effectiveSamples", recent_cal.get("samples", 0)) or 0.0)
    base_r2 = clamp(float(base_cal.get("r2", 0.0)), 0.0, 1.0)
    recent_r2 = clamp(float(recent_cal.get("r2", 0.0)), 0.0, 1.0)

    base_brier = base_cal.get("brier")
    recent_brier = recent_cal.get("recentBrier", recent_cal.get("brier"))
    base_reliability = clamp((0.30 - float(base_brier)) / 0.16, 0.35, 1.0) if isinstance(base_brier, (int, float)) else 0.8
    recent_reliability = clamp((0.30 - float(recent_brier)) / 0.16, 0.35, 1.0) if isinstance(recent_brier, (int, float)) else 0.8

    base_lift = float(base_cal.get("recentLift", base_cal.get("lift", 0.0)) or 0.0)
    recent_lift = float(recent_cal.get("recentLift", recent_cal.get("lift", 0.0)) or 0.0)
    base_lift_reliability = clamp((base_lift + 0.04) / 0.16, 0.35, 1.0)
    recent_lift_reliability = clamp((recent_lift + 0.04) / 0.16, 0.35, 1.0)

    base_w = max(0.05, base_eff * (0.25 + base_r2) * base_reliability * base_lift_reliability)
    recent_w = max(0.05, recent_eff * (0.35 + recent_r2) * recent_reliability * recent_lift_reliability)
    total_w = base_w + recent_w

    w_base = base_w / total_w
    w_recent = recent_w / total_w

    out = {
        "slope": (base_cal["slope"] * w_base) + (recent_cal["slope"] * w_recent),
        "intercept": (base_cal["intercept"] * w_base) + (recent_cal["intercept"] * w_recent),
        "samples": int(round((base_cal.get("samples", 0) * w_base) + (recent_cal.get("samples", 0) * w_recent))),
        "effectiveSamples": round((base_eff * w_base) + (recent_eff * w_recent), 1),
        "baseEffectiveSamples": round(base_eff, 1),
        "recentEffectiveSamples": round(recent_eff, 1),
        "observedRate": (base_cal.get("observedRate", 0.5) * w_base) + (recent_cal.get("observedRate", 0.5) * w_recent),
        "r2": (base_r2 * w_base) + (recent_r2 * w_recent),
        "weightedSum": round((float(base_cal.get("weightedSum", base_eff)) * w_base) + (float(recent_cal.get("weightedSum", recent_eff)) * w_recent), 3),
        "brier": round((float(base_cal.get("brier", 0.25)) * w_base) + (float(recent_cal.get("brier", 0.25)) * w_recent), 4),
        "recentBrier": round(float(recent_cal.get("recentBrier", recent_cal.get("brier", 0.25))), 4),
        "hiRate": round((float(base_cal.get("hiRate", base_cal.get("observedRate", 0.5))) * w_base) + (float(recent_cal.get("hiRate", recent_cal.get("observedRate", 0.5))) * w_recent), 3),
        "loRate": round((float(base_cal.get("loRate", base_cal.get("observedRate", 0.5))) * w_base) + (float(recent_cal.get("loRate", recent_cal.get("observedRate", 0.5))) * w_recent), 3),
        "lift": round((float(base_cal.get("lift", 0.0)) * w_base) + (float(recent_cal.get("lift", 0.0)) * w_recent), 3),
        "recentLift": recent_cal.get("recentLift", base_cal.get("recentLift", 0.0)),
        "recentHiRate": recent_cal.get("recentHiRate", base_cal.get("recentHiRate", 0.5)),
        "recentLoRate": recent_cal.get("recentLoRate", base_cal.get("recentLoRate", 0.5)),
        "outcomeMode": recent_cal.get("outcomeMode", base_cal.get("outcomeMode", "next_run_70_next2_30")),
        "mode": "blended-base-recent",
        "blendWeights": {"base": round(w_base, 3), "recent": round(w_recent, 3)},
        "blendDiagnostics": {
            "slopeDelta": round(abs(float(recent_cal.get("slope", 0.0)) - float(base_cal.get("slope", 0.0))), 4),
            "liftDelta": round(abs(float(recent_cal.get("lift", 0.0)) - float(base_cal.get("lift", 0.0))), 4),
            "brierDelta": round(abs(float(recent_cal.get("recentBrier", recent_cal.get("brier", 0.25))) - float(base_cal.get("brier", 0.25))), 4),
            "baseReliability": round(base_reliability, 3),
            "recentReliability": round(recent_reliability, 3),
            "baseLiftReliability": round(base_lift_reliability, 3),
            "recentLiftReliability": round(recent_lift_reliability, 3),
        },
    }
    return out


def strict_signal_share(rows):
    if not rows:
        return 0.0
    strict_hits = 0
    for r in rows:
        if strict_calibration_outcome(r) >= 1.0:
            strict_hits += 1
    return strict_hits / float(len(rows))


def strict_evidence_factor_from_rows(rows, recent_window=120):
    if not rows:
        return 1.0, {"status": "insufficient-history", "recentStrictSignalShare": None, "globalStrictSignalShare": None}

    xs = rows[-recent_window:] if len(rows) > recent_window else rows
    if len(xs) < 24:
        return 1.0, {
            "status": "insufficient-history",
            "recentStrictSignalShare": round(strict_signal_share(xs), 3),
            "globalStrictSignalShare": round(strict_signal_share(rows), 3),
            "window": len(xs),
        }

    recent_share = strict_signal_share(xs)
    global_share = strict_signal_share(rows)
    # When calibration history is dominated by alert-only outcomes, damp confidence fit
    # influence so SQLite-derived calibration stays anchored to strict trigger/critical evidence.
    mix_share = (recent_share * 0.65) + (global_share * 0.35)
    factor = clamp((mix_share - 0.12) / 0.38, 0.42, 1.0)
    return factor, {
        "status": "ok",
        "recentStrictSignalShare": round(recent_share, 3),
        "globalStrictSignalShare": round(global_share, 3),
        "mixStrictSignalShare": round(mix_share, 3),
        "window": len(xs),
    }


def strict_high_confidence_evidence_factor(rows, recent_window=140, conf_floor=66.0):
    if not rows:
        return 1.0, {"status": "insufficient-history"}

    xs = rows[-recent_window:] if len(rows) > recent_window else rows
    hi = [r for r in xs if r.get("confidence") is not None and float(r.get("confidence")) >= conf_floor]
    if len(hi) < 10:
        return 1.0, {
            "status": "insufficient-history",
            "window": len(xs),
            "highConfidenceRows": len(hi),
            "confFloor": conf_floor,
        }

    strict_vals = [strict_calibration_outcome(r) for r in hi]
    strict_rate = statistics.fmean(strict_vals) if strict_vals else 0.0
    expected = statistics.fmean([confidence_to_prob(float(r.get("confidence"))) for r in hi])
    # Dampen only when recent strict high-confidence outcomes materially underperform
    # confidence-implied expectation. Keep a floor so calibration can still adapt.
    gap = strict_rate - expected
    factor = clamp(1.0 + (gap / 0.30), 0.52, 1.0)
    return factor, {
        "status": "ok",
        "window": len(xs),
        "highConfidenceRows": len(hi),
        "confFloor": conf_floor,
        "strictRate": round(strict_rate, 3),
        "expectedRate": round(expected, 3),
        "gap": round(gap, 3),
    }


def strict_high_confidence_brier_factor(rows, recent_window=140, conf_floor=66.0):
    if not rows:
        return 1.0, {"status": "insufficient-history"}

    xs = rows[-recent_window:] if len(rows) > recent_window else rows
    hi_idx = [i for i, r in enumerate(xs[:-1]) if r.get("confidence") is not None and float(r.get("confidence")) >= conf_floor]
    if len(hi_idx) < 10:
        return 1.0, {
            "status": "insufficient-history",
            "window": len(xs),
            "highConfidenceRows": len(hi_idx),
            "confFloor": conf_floor,
        }

    pairs = []
    for i in hi_idx:
        outcome = strict_calibration_outcome_horizon(xs, i)
        if outcome is None:
            continue
        conf = float(xs[i].get("confidence"))
        pred = confidence_to_prob(conf)
        pairs.append((pred, float(outcome)))

    if len(pairs) < 8:
        return 1.0, {
            "status": "insufficient-support",
            "window": len(xs),
            "highConfidenceRows": len(hi_idx),
            "support": len(pairs),
            "confFloor": conf_floor,
        }

    brier = statistics.fmean([(p - o) ** 2 for p, o in pairs])
    if brier <= CALIBRATION_HI_CONF_STRICT_BRIER_GOOD:
        factor = 1.0
    else:
        scale = (brier - CALIBRATION_HI_CONF_STRICT_BRIER_GOOD) / max(
            1e-9,
            (CALIBRATION_HI_CONF_STRICT_BRIER_WEAK - CALIBRATION_HI_CONF_STRICT_BRIER_GOOD),
        )
        factor = clamp(1.0 - (0.24 * clamp(scale, 0.0, 1.0)), 0.76, 1.0)

    return factor, {
        "status": "ok",
        "window": len(xs),
        "highConfidenceRows": len(hi_idx),
        "support": len(pairs),
        "confFloor": conf_floor,
        "strictBrier": round(brier, 4),
    }


def strict_high_confidence_brier_drift_factor(rows, recent_window=120, conf_floor=66.0):
    if not rows or len(rows) < 90:
        return 1.0, {"status": "insufficient-history"}

    recent = rows[-recent_window:] if len(rows) > recent_window else rows
    base = rows

    def hi_brier(xs):
        hi_idx = [i for i, r in enumerate(xs[:-1]) if r.get("confidence") is not None and float(r.get("confidence")) >= conf_floor]
        if len(hi_idx) < 10:
            return None, len(hi_idx), 0
        pairs = []
        for i in hi_idx:
            outcome = strict_calibration_outcome_horizon(xs, i)
            if outcome is None:
                continue
            pred = confidence_to_prob(float(xs[i].get("confidence")))
            pairs.append((pred, float(outcome)))
        support = len(pairs)
        if support < 8:
            return None, len(hi_idx), support
        brier = statistics.fmean([(p - o) ** 2 for p, o in pairs])
        return float(brier), len(hi_idx), support

    recent_brier, recent_hi_rows, recent_support = hi_brier(recent)
    base_brier, base_hi_rows, base_support = hi_brier(base)
    if recent_brier is None or base_brier is None:
        return 1.0, {
            "status": "insufficient-support",
            "window": len(recent),
            "confFloor": conf_floor,
            "recentHighConfidenceRows": recent_hi_rows,
            "baseHighConfidenceRows": base_hi_rows,
            "recentSupport": recent_support,
            "baseSupport": base_support,
        }

    drift = float(recent_brier) - float(base_brier)
    if drift <= CALIBRATION_HI_CONF_STRICT_BRIER_DRIFT_FREE:
        factor = 1.0
    else:
        scale = (drift - CALIBRATION_HI_CONF_STRICT_BRIER_DRIFT_FREE) / max(
            1e-9,
            (CALIBRATION_HI_CONF_STRICT_BRIER_DRIFT_MAX - CALIBRATION_HI_CONF_STRICT_BRIER_DRIFT_FREE),
        )
        factor = clamp(1.0 - (0.18 * clamp(scale, 0.0, 1.0)), 0.82, 1.0)

    return factor, {
        "status": "ok",
        "window": len(recent),
        "confFloor": conf_floor,
        "recentHighConfidenceRows": recent_hi_rows,
        "baseHighConfidenceRows": base_hi_rows,
        "recentSupport": recent_support,
        "baseSupport": base_support,
        "recentStrictBrier": round(recent_brier, 4),
        "baseStrictBrier": round(base_brier, 4),
        "strictBrierDrift": round(drift, 4),
    }


def high_confidence_strict_rate_drift_factor(rows, recent_window=110, conf_floor=66.0):
    if not rows or len(rows) < 90:
        return 1.0, {"status": "insufficient-history"}

    recent = rows[-recent_window:] if len(rows) > recent_window else rows
    base = rows

    def hi_rate(xs):
        idxs = [i for i, r in enumerate(xs[:-1]) if r.get("confidence") is not None and float(r.get("confidence")) >= conf_floor]
        if len(idxs) < 10:
            return None, len(idxs), 0
        vals = []
        for i in idxs:
            out = strict_calibration_outcome_horizon(xs, i)
            if out is not None:
                vals.append(float(out))
        if len(vals) < 8:
            return None, len(idxs), len(vals)
        return float(statistics.fmean(vals)), len(idxs), len(vals)

    recent_rate, recent_hi_rows, recent_support = hi_rate(recent)
    base_rate, base_hi_rows, base_support = hi_rate(base)
    if recent_rate is None or base_rate is None:
        return 1.0, {
            "status": "insufficient-support",
            "window": len(recent),
            "confFloor": conf_floor,
            "recentHighConfidenceRows": recent_hi_rows,
            "baseHighConfidenceRows": base_hi_rows,
            "recentSupport": recent_support,
            "baseSupport": base_support,
        }

    drift = float(recent_rate) - float(base_rate)
    if drift >= -0.02:
        factor = 1.0
    else:
        scale = clamp((-0.02 - drift) / 0.18, 0.0, 1.0)
        factor = clamp(1.0 - (0.16 * scale), 0.84, 1.0)

    return factor, {
        "status": "ok",
        "window": len(recent),
        "confFloor": conf_floor,
        "recentHighConfidenceRows": recent_hi_rows,
        "baseHighConfidenceRows": base_hi_rows,
        "recentSupport": recent_support,
        "baseSupport": base_support,
        "recentStrictRate": round(recent_rate, 3),
        "baseStrictRate": round(base_rate, 3),
        "strictRateDrift": round(drift, 3),
    }


def high_confidence_strict_horizon_drift_factor(rows, recent_window=120, baseline_window=280, conf_floor=66.0):
    if not rows or len(rows) < 90:
        return 1.0, {"status": "insufficient-history"}

    recent = rows[-recent_window:] if len(rows) > recent_window else rows
    baseline = rows[-baseline_window:] if len(rows) > baseline_window else rows

    def strict_hi_horizon(xs):
        vals = []
        support = 0
        for i in range(len(xs) - 1):
            conf = xs[i].get("confidence")
            if not isinstance(conf, (int, float)) or float(conf) < conf_floor:
                continue
            support += 1
            out = strict_calibration_outcome_horizon(xs, i)
            if out is not None:
                vals.append(float(out))
        return (statistics.fmean(vals) if vals else None), support, len(vals)

    recent_rate, recent_rows, recent_support = strict_hi_horizon(recent)
    base_rate, base_rows, base_support = strict_hi_horizon(baseline)
    if recent_rate is None or base_rate is None or recent_support < 8 or base_support < 12:
        return 1.0, {
            "status": "insufficient-support",
            "window": len(recent),
            "baselineWindow": len(baseline),
            "confFloor": conf_floor,
            "recentHighConfidenceRows": recent_rows,
            "baseHighConfidenceRows": base_rows,
            "recentSupport": recent_support,
            "baseSupport": base_support,
        }

    drift = float(recent_rate) - float(base_rate)
    if drift >= CALIBRATION_HI_CONF_STRICT_HORIZON_DRIFT_FREE:
        factor = 1.0
    else:
        scale = (
            CALIBRATION_HI_CONF_STRICT_HORIZON_DRIFT_FREE - drift
        ) / max(1e-9, (CALIBRATION_HI_CONF_STRICT_HORIZON_DRIFT_FREE - CALIBRATION_HI_CONF_STRICT_HORIZON_DRIFT_MAX))
        factor = clamp(1.0 - (0.14 * clamp(scale, 0.0, 1.0)), 0.86, 1.0)

    return factor, {
        "status": "ok",
        "window": len(recent),
        "baselineWindow": len(baseline),
        "confFloor": conf_floor,
        "recentHighConfidenceRows": recent_rows,
        "baseHighConfidenceRows": base_rows,
        "recentSupport": recent_support,
        "baseSupport": base_support,
        "recentHighConfidenceStrictHorizonRate": round(recent_rate, 3),
        "baseHighConfidenceStrictHorizonRate": round(base_rate, 3),
        "highConfidenceStrictHorizonDrift": round(drift, 3),
    }


def high_confidence_strict_horizon_volatility_factor(rows, recent_window=120, conf_floor=66.0):
    if not rows or len(rows) < 70:
        return 1.0, {"status": "insufficient-history"}

    recent = rows[-recent_window:] if len(rows) > recent_window else rows
    vals = []
    hi_rows = 0
    for i in range(len(recent) - 1):
        conf = recent[i].get("confidence")
        if not isinstance(conf, (int, float)) or float(conf) < conf_floor:
            continue
        hi_rows += 1
        out = strict_calibration_outcome_horizon(recent, i)
        if out is not None:
            vals.append(float(out))

    support = len(vals)
    if support < 10:
        return 1.0, {
            "status": "insufficient-support",
            "window": len(recent),
            "confFloor": conf_floor,
            "recentHighConfidenceRows": hi_rows,
            "recentSupport": support,
        }

    mean_rate = statistics.fmean(vals)
    vol = statistics.pstdev(vals) if support >= 2 else 0.0
    if vol <= 0.30 or mean_rate >= 0.48:
        factor = 1.0
    else:
        # When strict follow-through is both weak and noisy in recent SQLite history,
        # keep confidence calibration conservative until stability returns.
        vol_scale = clamp((vol - 0.30) / 0.20, 0.0, 1.0)
        weak_scale = clamp((0.48 - mean_rate) / 0.24, 0.0, 1.0)
        factor = clamp(1.0 - (0.12 * vol_scale * weak_scale), 0.88, 1.0)

    return factor, {
        "status": "ok",
        "window": len(recent),
        "confFloor": conf_floor,
        "recentHighConfidenceRows": hi_rows,
        "recentSupport": support,
        "recentHighConfidenceStrictHorizonRate": round(mean_rate, 3),
        "recentHighConfidenceStrictHorizonVolatility": round(vol, 3),
    }


def strict_recent_outcome_drift_factor(rows, recent_window=120):
    if not rows or len(rows) < 70:
        return 1.0, {"status": "insufficient-history"}

    recent = rows[-recent_window:] if len(rows) > recent_window else rows
    base = rows

    def strict_horizon_rate(xs):
        vals = []
        for i in range(len(xs) - 1):
            out = strict_calibration_outcome_horizon(xs, i)
            if out is not None:
                vals.append(float(out))
        return (statistics.fmean(vals) if vals else None), len(vals)

    recent_rate, recent_n = strict_horizon_rate(recent)
    base_rate, base_n = strict_horizon_rate(base)
    if recent_rate is None or base_rate is None or recent_n < 20 or base_n < 35:
        return 1.0, {
            "status": "insufficient-support",
            "recentSupport": recent_n,
            "baseSupport": base_n,
            "window": len(recent),
        }

    drift = float(recent_rate) - float(base_rate)
    # Dampen fit when strict trigger/critical follow-through degrades in recent history.
    factor = 1.0
    if drift <= -0.02:
        factor = clamp(1.0 + (drift / 0.20), 0.72, 1.0)

    return factor, {
        "status": "ok",
        "recentStrictRate": round(recent_rate, 3),
        "baseStrictRate": round(base_rate, 3),
        "strictRateDrift": round(drift, 3),
        "recentSupport": recent_n,
        "baseSupport": base_n,
        "window": len(recent),
    }


def strict_recent_outcome_volatility_factor(rows, recent_window=120):
    if not rows or len(rows) < 70:
        return 1.0, {"status": "insufficient-history"}

    recent = rows[-recent_window:] if len(rows) > recent_window else rows
    vals = []
    for i in range(len(recent) - 1):
        out = strict_calibration_outcome_horizon(recent, i)
        if out is not None:
            vals.append(float(out))
    if len(vals) < 20:
        return 1.0, {"status": "insufficient-support", "support": len(vals), "window": len(recent)}

    recent_mean = statistics.fmean(vals)
    recent_std = statistics.pstdev(vals) if len(vals) > 1 else 0.0
    # If strict follow-through becomes highly unstable while mean quality is weak,
    # taper fit influence so confidence tracks realized signal quality.
    if recent_std <= CALIBRATION_RECENT_STRICT_VOLATILITY_BASE or recent_mean >= 0.44:
        return 1.0, {
            "status": "ok",
            "recentStrictMean": round(recent_mean, 3),
            "recentStrictStd": round(recent_std, 3),
            "support": len(vals),
            "window": len(recent),
        }

    excess = (recent_std - CALIBRATION_RECENT_STRICT_VOLATILITY_BASE) / max(
        1e-9,
        (CALIBRATION_RECENT_STRICT_VOLATILITY_MAX - CALIBRATION_RECENT_STRICT_VOLATILITY_BASE),
    )
    mean_penalty = clamp((0.44 - recent_mean) / 0.24, 0.0, 1.0)
    penalty = clamp(excess, 0.0, 1.0) * mean_penalty
    factor = clamp(1.0 - (0.20 * penalty), 0.80, 1.0)
    return factor, {
        "status": "ok",
        "recentStrictMean": round(recent_mean, 3),
        "recentStrictStd": round(recent_std, 3),
        "support": len(vals),
        "window": len(recent),
        "volatilityPenalty": round(penalty, 3),
    }


def alert_only_pressure_factor(rows, hi_conf_threshold=64):
    if not rows or len(rows) < 24:
        return 1.0, {
            "status": "insufficient-history",
            "support": len(rows) if rows else 0,
            "hiConfSupport": 0,
        }

    alert_rows = [r for r in rows if (r.get("should_alert", 0) or 0) == 1]
    support = len(alert_rows)
    if support < 10:
        return 1.0, {
            "status": "insufficient-alert-support",
            "support": support,
            "hiConfSupport": 0,
        }

    alert_only = [r for r in alert_rows if strict_calibration_outcome(r) <= 0.0]
    alert_only_share = (len(alert_only) / float(support)) if support > 0 else 0.0

    hi_rows = [r for r in alert_rows if isinstance(r.get("confidence"), (int, float)) and float(r.get("confidence")) >= hi_conf_threshold]
    hi_support = len(hi_rows)
    hi_alert_only_share = None
    if hi_support > 0:
        hi_alert_only = [r for r in hi_rows if strict_calibration_outcome(r) <= 0.0]
        hi_alert_only_share = len(hi_alert_only) / float(hi_support)

    base_penalty_scale = clamp(
        (alert_only_share - CALIBRATION_ALERT_ONLY_PRESSURE_START)
        / max(1e-9, (CALIBRATION_ALERT_ONLY_PRESSURE_MAX - CALIBRATION_ALERT_ONLY_PRESSURE_START)),
        0.0,
        1.0,
    )
    factor = 1.0 - (CALIBRATION_ALERT_ONLY_PRESSURE_MAX_DAMP * base_penalty_scale)

    hi_penalty_scale = 0.0
    if isinstance(hi_alert_only_share, (int, float)) and hi_support >= 8:
        hi_penalty_scale = clamp(
            (float(hi_alert_only_share) - CALIBRATION_HI_CONF_ALERT_ONLY_PRESSURE_START)
            / max(1e-9, (CALIBRATION_HI_CONF_ALERT_ONLY_PRESSURE_MAX - CALIBRATION_HI_CONF_ALERT_ONLY_PRESSURE_START)),
            0.0,
            1.0,
        )
        factor -= (CALIBRATION_HI_CONF_ALERT_ONLY_PRESSURE_MAX_DAMP * hi_penalty_scale)

    factor = clamp(factor, 0.62, 1.0)
    return factor, {
        "status": "ok",
        "support": support,
        "alertOnlyShare": round(alert_only_share, 3),
        "hiConfSupport": hi_support,
        "hiConfThreshold": hi_conf_threshold,
        "hiConfAlertOnlyShare": round(float(hi_alert_only_share), 3) if isinstance(hi_alert_only_share, (int, float)) else None,
        "basePenalty": round(base_penalty_scale, 3),
        "hiPenalty": round(hi_penalty_scale, 3),
    }


def alert_only_pressure_drift_factor(rows, recent_window=120):
    if not rows or len(rows) < 70:
        return 1.0, {"status": "insufficient-history", "support": len(rows) if rows else 0}

    recent = rows[-recent_window:] if len(rows) > recent_window else rows

    def alert_only_share(xs):
        alerts = [r for r in xs if (r.get("should_alert", 0) or 0) == 1]
        support = len(alerts)
        if support < 10:
            return None, support
        only = [r for r in alerts if strict_calibration_outcome(r) <= 0.0]
        return (len(only) / float(support)), support

    base_share, base_support = alert_only_share(rows)
    recent_share, recent_support = alert_only_share(recent)
    if not isinstance(base_share, (int, float)) or not isinstance(recent_share, (int, float)):
        return 1.0, {
            "status": "insufficient-support",
            "baseSupport": base_support,
            "recentSupport": recent_support,
            "window": len(recent),
        }

    drift = float(recent_share) - float(base_share)
    if drift <= CALIBRATION_ALERT_ONLY_DRIFT_FREE:
        return 1.0, {
            "status": "ok",
            "baseAlertOnlyShare": round(base_share, 3),
            "recentAlertOnlyShare": round(recent_share, 3),
            "drift": round(drift, 3),
            "baseSupport": base_support,
            "recentSupport": recent_support,
            "window": len(recent),
        }

    scale = clamp(
        (drift - CALIBRATION_ALERT_ONLY_DRIFT_FREE)
        / max(1e-9, (CALIBRATION_ALERT_ONLY_DRIFT_MAX - CALIBRATION_ALERT_ONLY_DRIFT_FREE)),
        0.0,
        1.0,
    )
    factor = clamp(1.0 - (CALIBRATION_ALERT_ONLY_DRIFT_MAX_DAMP * scale), 1.0 - CALIBRATION_ALERT_ONLY_DRIFT_MAX_DAMP, 1.0)
    return factor, {
        "status": "ok",
        "baseAlertOnlyShare": round(base_share, 3),
        "recentAlertOnlyShare": round(recent_share, 3),
        "drift": round(drift, 3),
        "baseSupport": base_support,
        "recentSupport": recent_support,
        "window": len(recent),
    }


def recent_universe_health_factor(rows, recent_window=90):
    xs = rows[-recent_window:] if len(rows) > recent_window else rows
    if not xs:
        return 1.0, {"status": "no-data", "window": 0}

    timeout_hits = 0
    soft_stop_hits = 0
    processed_ratios = []
    breadth_ratios = []
    support = 0

    for row in xs:
        scan = row.get("universeScan") if isinstance(row, dict) else None
        if not isinstance(scan, dict) or not scan:
            continue
        support += 1
        if scan.get("timedOut") or scan.get("budgetHit"):
            timeout_hits += 1
        if scan.get("softBudgetStop"):
            soft_stop_hits += 1

        batch = scan.get("batchSize")
        processed = scan.get("processed")
        if isinstance(batch, (int, float)) and batch > 0 and isinstance(processed, (int, float)) and processed >= 0:
            processed_ratios.append(float(processed) / float(batch))

        bucket_attempts = scan.get("bucketAttempts") or {}
        if isinstance(bucket_attempts, dict) and bucket_attempts:
            active = sum(1 for b in UNIVERSE_BUCKETS.keys() if float(bucket_attempts.get(b, 0) or 0) > 0)
            breadth_ratios.append(active / max(1, len(UNIVERSE_BUCKETS)))

    if support < 10:
        return 1.0, {"status": "insufficient-support", "window": len(xs), "support": support}

    timeout_rate = timeout_hits / float(support)
    soft_stop_rate = soft_stop_hits / float(support)
    processed_ratio = statistics.fmean(processed_ratios) if processed_ratios else None
    breadth_ratio = statistics.fmean(breadth_ratios) if breadth_ratios else None

    factor = 1.0
    if timeout_rate > 0.16:
        scale = clamp((timeout_rate - 0.16) / 0.20, 0.0, 1.0)
        factor *= (1.0 - (0.18 * scale))
    if isinstance(processed_ratio, (int, float)) and processed_ratio < 0.68:
        scale = clamp((0.68 - float(processed_ratio)) / 0.20, 0.0, 1.0)
        factor *= (1.0 - (0.14 * scale))
    if isinstance(breadth_ratio, (int, float)) and breadth_ratio < 0.82:
        scale = clamp((0.82 - float(breadth_ratio)) / 0.30, 0.0, 1.0)
        factor *= (1.0 - (0.10 * scale))
    if soft_stop_rate > 0.62:
        scale = clamp((soft_stop_rate - 0.62) / 0.26, 0.0, 1.0)
        factor *= (1.0 - (0.08 * scale))

    factor = clamp(factor, 0.72, 1.0)
    return factor, {
        "status": "ok",
        "window": len(xs),
        "support": support,
        "timeoutRate": round(timeout_rate, 3),
        "softStopRate": round(soft_stop_rate, 3),
        "processedRatio": round(processed_ratio, 3) if isinstance(processed_ratio, (int, float)) else None,
        "breadthRatio": round(breadth_ratio, 3) if isinstance(breadth_ratio, (int, float)) else None,
    }


def recent_runtime_tuning_quality_factor(rows, recent_window=70):
    xs = rows[-recent_window:] if len(rows) > recent_window else rows
    if not xs:
        return 1.0, {"status": "no-data", "window": 0}

    support = 0
    exp_conf = []
    timeout_vals = []
    broad_cov_vals = []
    symbol_cov_vals = []
    diversity_vals = []
    concentration_vals = []
    starvation_vals = []
    bucket_imbalance_vals = []
    bucket_share_vals = []
    effective_breadth_vals = []
    processed_ratio_vals = []
    attempted_ratio_vals = []
    rotation_repeat_vals = []

    # Preserve per-run ordering so calibration can react to runtime drift,
    # not just absolute averages from SQLite history.
    runtime_seq = []

    for row in xs:
        tuning = row.get("universeRuntimeTuning") if isinstance(row, dict) else None
        if not isinstance(tuning, dict) or not tuning:
            continue
        support += 1

        ec = tuning.get("expansionConfidence")
        ec_val = float(ec) if isinstance(ec, (int, float)) else None
        if ec_val is not None:
            exp_conf.append(ec_val)

        rt = tuning.get("recentTimeoutRate")
        rt_val = float(rt) if isinstance(rt, (int, float)) else None
        if rt_val is not None:
            timeout_vals.append(rt_val)

        bcov = tuning.get("broadCoverageRate")
        bcov_val = float(bcov) if isinstance(bcov, (int, float)) else None
        if bcov_val is not None:
            broad_cov_vals.append(bcov_val)

        rsc = tuning.get("recentSymbolCoverageRate")
        rsc_val = float(rsc) if isinstance(rsc, (int, float)) else None
        if rsc_val is not None:
            symbol_cov_vals.append(rsc_val)

        rsd = tuning.get("recentSymbolDiversityRatio")
        rsd_val = float(rsd) if isinstance(rsd, (int, float)) else None
        if rsd_val is not None:
            diversity_vals.append(rsd_val)

        rcon = tuning.get("recentSymbolConcentration")
        rcon_val = float(rcon) if isinstance(rcon, (int, float)) else None
        if rcon_val is not None:
            concentration_vals.append(rcon_val)

        rst = tuning.get("recentStarvationRate")
        rst_val = float(rst) if isinstance(rst, (int, float)) else None
        if rst_val is not None:
            starvation_vals.append(rst_val)

        rimb = tuning.get("recentBucketCoverageImbalance")
        rimb_val = float(rimb) if isinstance(rimb, (int, float)) else None
        if rimb_val is not None:
            bucket_imbalance_vals.append(rimb_val)

        rshare = tuning.get("recentMaxBucketShareAvg")
        rshare_val = float(rshare) if isinstance(rshare, (int, float)) else None
        if rshare_val is not None:
            bucket_share_vals.append(rshare_val)

        reb = tuning.get("recentEffectiveBreadth")
        reb_val = float(reb) if isinstance(reb, (int, float)) else None
        if reb_val is not None:
            effective_breadth_vals.append(reb_val)

        rpr = tuning.get("recentProcessedRatio")
        rpr_val = float(rpr) if isinstance(rpr, (int, float)) else None
        if rpr_val is not None:
            processed_ratio_vals.append(rpr_val)

        rar = tuning.get("recentAttemptedCoverageRatio")
        rar_val = float(rar) if isinstance(rar, (int, float)) else None
        if rar_val is not None:
            attempted_ratio_vals.append(rar_val)

        rrr = tuning.get("recentRotationRepeatRate")
        rrr_val = float(rrr) if isinstance(rrr, (int, float)) else None
        if rrr_val is not None:
            rotation_repeat_vals.append(rrr_val)

        runtime_seq.append({
            "expansionConfidence": ec_val,
            "recentTimeoutRate": rt_val,
            "broadCoverageRate": bcov_val,
            "recentSymbolCoverageRate": rsc_val,
            "recentSymbolDiversityRatio": rsd_val,
            "recentSymbolConcentration": rcon_val,
            "recentStarvationRate": rst_val,
            "recentBucketCoverageImbalance": rimb_val,
            "recentMaxBucketShareAvg": rshare_val,
            "recentEffectiveBreadth": reb_val,
            "recentProcessedRatio": rpr_val,
            "recentAttemptedCoverageRatio": rar_val,
            "recentRotationRepeatRate": rrr_val,
        })

    if support < 10:
        return 1.0, {"status": "insufficient-support", "window": len(xs), "support": support}

    avg_exp_conf = statistics.fmean(exp_conf) if exp_conf else None
    avg_recent_timeout = statistics.fmean(timeout_vals) if timeout_vals else None
    avg_broad_cov = statistics.fmean(broad_cov_vals) if broad_cov_vals else None
    avg_recent_symbol_cov = statistics.fmean(symbol_cov_vals) if symbol_cov_vals else None
    avg_recent_symbol_div = statistics.fmean(diversity_vals) if diversity_vals else None
    avg_recent_symbol_conc = statistics.fmean(concentration_vals) if concentration_vals else None
    avg_recent_starvation = statistics.fmean(starvation_vals) if starvation_vals else None
    avg_recent_bucket_imbalance = statistics.fmean(bucket_imbalance_vals) if bucket_imbalance_vals else None
    avg_recent_bucket_share = statistics.fmean(bucket_share_vals) if bucket_share_vals else None
    avg_recent_effective_breadth = statistics.fmean(effective_breadth_vals) if effective_breadth_vals else None
    avg_recent_processed_ratio = statistics.fmean(processed_ratio_vals) if processed_ratio_vals else None
    avg_recent_attempted_ratio = statistics.fmean(attempted_ratio_vals) if attempted_ratio_vals else None
    avg_rotation_repeat_rate = statistics.fmean(rotation_repeat_vals) if rotation_repeat_vals else None

    # Recency stress composite from SQLite runtime rows: sustained timeout +
    # concentration + weak throughput should damp confidence even when global
    # averages still look acceptable.
    recent_slice = runtime_seq[-min(18, len(runtime_seq)):] if runtime_seq else []
    rec_timeout = [float(r.get("recentTimeoutRate")) for r in recent_slice if isinstance(r.get("recentTimeoutRate"), (int, float))]
    rec_broad = [float(r.get("broadCoverageRate")) for r in recent_slice if isinstance(r.get("broadCoverageRate"), (int, float))]
    rec_div = [float(r.get("recentSymbolDiversityRatio")) for r in recent_slice if isinstance(r.get("recentSymbolDiversityRatio"), (int, float))]
    rec_conc = [float(r.get("recentSymbolConcentration")) for r in recent_slice if isinstance(r.get("recentSymbolConcentration"), (int, float))]
    rec_proc = [float(r.get("recentProcessedRatio")) for r in recent_slice if isinstance(r.get("recentProcessedRatio"), (int, float))]
    rec_attempted = [float(r.get("recentAttemptedCoverageRatio")) for r in recent_slice if isinstance(r.get("recentAttemptedCoverageRatio"), (int, float))]
    rec_imb = [float(r.get("recentBucketCoverageImbalance")) for r in recent_slice if isinstance(r.get("recentBucketCoverageImbalance"), (int, float))]
    rec_share = [float(r.get("recentMaxBucketShareAvg")) for r in recent_slice if isinstance(r.get("recentMaxBucketShareAvg"), (int, float))]
    rec_repeat = [float(r.get("recentRotationRepeatRate")) for r in recent_slice if isinstance(r.get("recentRotationRepeatRate"), (int, float))]

    recent_timeout_avg = statistics.fmean(rec_timeout) if rec_timeout else None
    recent_broad_avg = statistics.fmean(rec_broad) if rec_broad else None
    recent_div_avg = statistics.fmean(rec_div) if rec_div else None
    recent_conc_avg = statistics.fmean(rec_conc) if rec_conc else None
    recent_proc_avg = statistics.fmean(rec_proc) if rec_proc else None
    recent_attempted_avg = statistics.fmean(rec_attempted) if rec_attempted else None
    recent_imb_avg = statistics.fmean(rec_imb) if rec_imb else None
    recent_share_avg = statistics.fmean(rec_share) if rec_share else None
    recent_repeat_avg = statistics.fmean(rec_repeat) if rec_repeat else None

    # SQLite recent-window concentration pressure used by confidence calibration.
    concentration_pressure = 0.0
    if isinstance(recent_share_avg, (int, float)) and float(recent_share_avg) > 0.54:
        concentration_pressure += clamp((float(recent_share_avg) - 0.54) / 0.12, 0.0, 1.0) * 0.40
    if isinstance(recent_div_avg, (int, float)) and float(recent_div_avg) < 0.76:
        concentration_pressure += clamp((0.76 - float(recent_div_avg)) / 0.16, 0.0, 1.0) * 0.30
    if isinstance(recent_timeout_avg, (int, float)) and float(recent_timeout_avg) > 0.10:
        concentration_pressure += clamp((float(recent_timeout_avg) - 0.10) / 0.16, 0.0, 1.0) * 0.30

    factor = 1.0
    if isinstance(avg_exp_conf, (int, float)) and avg_exp_conf < 0.64:
        scale = clamp((0.64 - float(avg_exp_conf)) / 0.20, 0.0, 1.0)
        factor *= (1.0 - (0.12 * scale))
    if isinstance(avg_recent_timeout, (int, float)) and avg_recent_timeout > 0.12:
        scale = clamp((float(avg_recent_timeout) - 0.12) / 0.16, 0.0, 1.0)
        factor *= (1.0 - (0.11 * scale))
    if isinstance(avg_broad_cov, (int, float)) and avg_broad_cov < 0.74:
        scale = clamp((0.74 - float(avg_broad_cov)) / 0.22, 0.0, 1.0)
        factor *= (1.0 - (0.08 * scale))
    if isinstance(avg_recent_symbol_cov, (int, float)) and avg_recent_symbol_cov < 0.72:
        scale = clamp((0.72 - float(avg_recent_symbol_cov)) / 0.22, 0.0, 1.0)
        cov_penalty = 0.10 * scale
        # Recovery carve-out: low recent symbol-coverage can appear during healthy
        # rotation resets. If diversity is strong and timeout pressure is low,
        # soften this penalty so confidence calibration is not over-damped.
        if (
            isinstance(avg_recent_symbol_div, (int, float)) and avg_recent_symbol_div >= 0.90
            and isinstance(avg_recent_timeout, (int, float)) and avg_recent_timeout <= 0.10
            and isinstance(avg_exp_conf, (int, float)) and avg_exp_conf >= 0.70
        ):
            cov_penalty *= 0.55
        factor *= (1.0 - cov_penalty)
    if isinstance(avg_recent_symbol_div, (int, float)) and avg_recent_symbol_div < 0.78:
        scale = clamp((0.78 - float(avg_recent_symbol_div)) / 0.18, 0.0, 1.0)
        factor *= (1.0 - (0.08 * scale))
    if isinstance(avg_recent_symbol_conc, (int, float)) and avg_recent_symbol_conc > 0.19:
        scale = clamp((float(avg_recent_symbol_conc) - 0.19) / 0.10, 0.0, 1.0)
        factor *= (1.0 - (0.09 * scale))
    if concentration_pressure > 0.0:
        factor *= (1.0 - (0.07 * clamp(concentration_pressure, 0.0, 1.0)))
    if isinstance(avg_recent_starvation, (int, float)) and avg_recent_starvation > 0.24:
        scale = clamp((float(avg_recent_starvation) - 0.24) / 0.24, 0.0, 1.0)
        factor *= (1.0 - (0.08 * scale))
    if isinstance(avg_recent_bucket_imbalance, (int, float)) and avg_recent_bucket_imbalance > 0.24:
        scale = clamp((float(avg_recent_bucket_imbalance) - 0.24) / 0.16, 0.0, 1.0)
        factor *= (1.0 - (0.07 * scale))
    if isinstance(avg_recent_bucket_share, (int, float)) and avg_recent_bucket_share > 0.53:
        scale = clamp((float(avg_recent_bucket_share) - 0.53) / 0.10, 0.0, 1.0)
        factor *= (1.0 - (0.07 * scale))
    if isinstance(avg_recent_effective_breadth, (int, float)) and avg_recent_effective_breadth < 0.66:
        scale = clamp((0.66 - float(avg_recent_effective_breadth)) / 0.22, 0.0, 1.0)
        factor *= (1.0 - (0.09 * scale))
    if isinstance(avg_recent_processed_ratio, (int, float)) and avg_recent_processed_ratio < 0.68:
        scale = clamp((0.68 - float(avg_recent_processed_ratio)) / 0.20, 0.0, 1.0)
        factor *= (1.0 - (0.09 * scale))
    if isinstance(avg_recent_attempted_ratio, (int, float)) and avg_recent_attempted_ratio < 0.72:
        scale = clamp((0.72 - float(avg_recent_attempted_ratio)) / 0.22, 0.0, 1.0)
        factor *= (1.0 - (0.07 * scale))
    # SQLite-derived attempted-vs-broad-coverage gap: if broad coverage claims stay
    # healthy while attempted coverage drops, damp confidence fit quality.
    coverage_gap = None
    if isinstance(avg_broad_cov, (int, float)) and isinstance(avg_recent_attempted_ratio, (int, float)):
        coverage_gap = float(avg_broad_cov) - float(avg_recent_attempted_ratio)
        if coverage_gap > RUNTIME_CONF_COVERAGE_GAP_START:
            gap_scale = clamp(
                (coverage_gap - RUNTIME_CONF_COVERAGE_GAP_START)
                / max(1e-9, (RUNTIME_CONF_COVERAGE_GAP_MAX - RUNTIME_CONF_COVERAGE_GAP_START)),
                0.0,
                1.0,
            )
            factor *= (1.0 - (RUNTIME_CONF_COVERAGE_GAP_MAX_DAMP * gap_scale))
    if isinstance(avg_rotation_repeat_rate, (int, float)) and avg_rotation_repeat_rate > 0.64:
        scale = clamp((float(avg_rotation_repeat_rate) - 0.64) / 0.24, 0.0, 1.0)
        factor *= (1.0 - (0.07 * scale))

    # Additional recency-pressure gate from SQLite history.
    if (
        isinstance(recent_timeout_avg, (int, float))
        and recent_timeout_avg > 0.11
        and isinstance(recent_div_avg, (int, float))
        and recent_div_avg < 0.76
    ):
        rec_scale = clamp((recent_timeout_avg - 0.11) / 0.16, 0.0, 1.0)
        div_scale = clamp((0.76 - recent_div_avg) / 0.18, 0.0, 1.0)
        factor *= (1.0 - (0.08 * ((rec_scale * 0.6) + (div_scale * 0.4))))

    if (
        isinstance(recent_broad_avg, (int, float))
        and recent_broad_avg < 0.68
        and isinstance(recent_timeout_avg, (int, float))
        and recent_timeout_avg > 0.10
    ):
        broad_scale = clamp((0.68 - recent_broad_avg) / 0.18, 0.0, 1.0)
        timeout_scale = clamp((recent_timeout_avg - 0.10) / 0.16, 0.0, 1.0)
        factor *= (1.0 - (0.06 * ((broad_scale * 0.55) + (timeout_scale * 0.45))))

    if (
        isinstance(recent_conc_avg, (int, float))
        and recent_conc_avg > 0.20
        and isinstance(recent_proc_avg, (int, float))
        and recent_proc_avg < 0.66
    ):
        conc_scale = clamp((recent_conc_avg - 0.20) / 0.10, 0.0, 1.0)
        proc_scale = clamp((0.66 - recent_proc_avg) / 0.20, 0.0, 1.0)
        factor *= (1.0 - (0.07 * ((conc_scale * 0.55) + (proc_scale * 0.45))))

    if (
        isinstance(recent_attempted_avg, (int, float))
        and recent_attempted_avg < 0.70
        and isinstance(recent_timeout_avg, (int, float))
        and recent_timeout_avg > 0.09
    ):
        attempted_scale = clamp((0.70 - recent_attempted_avg) / 0.20, 0.0, 1.0)
        timeout_scale = clamp((recent_timeout_avg - 0.09) / 0.16, 0.0, 1.0)
        factor *= (1.0 - (0.06 * ((attempted_scale * 0.60) + (timeout_scale * 0.40))))

    if isinstance(recent_imb_avg, (int, float)) and recent_imb_avg > 0.28:
        imb_scale = clamp((recent_imb_avg - 0.28) / 0.14, 0.0, 1.0)
        factor *= (1.0 - (0.05 * imb_scale))

    if (
        isinstance(recent_repeat_avg, (int, float))
        and recent_repeat_avg > 0.68
        and isinstance(recent_broad_avg, (int, float))
        and recent_broad_avg < 0.74
    ):
        repeat_scale = clamp((recent_repeat_avg - 0.68) / 0.22, 0.0, 1.0)
        breadth_scale = clamp((0.74 - recent_broad_avg) / 0.18, 0.0, 1.0)
        factor *= (1.0 - (0.06 * ((repeat_scale * 0.60) + (breadth_scale * 0.40))))

    # Recency concentration gate: when newest SQLite tuning rows show bucket-share
    # concentration rising alongside weaker breadth/throughput, damp confidence fit
    # even if full-window averages still look acceptable.
    if (
        isinstance(recent_share_avg, (int, float))
        and recent_share_avg > 0.55
        and isinstance(recent_broad_avg, (int, float))
        and recent_broad_avg < 0.70
    ):
        share_scale = clamp((recent_share_avg - 0.55) / 0.12, 0.0, 1.0)
        broad_scale = clamp((0.70 - recent_broad_avg) / 0.18, 0.0, 1.0)
        proc_scale = 0.0
        if isinstance(recent_proc_avg, (int, float)):
            proc_scale = clamp((0.70 - recent_proc_avg) / 0.18, 0.0, 1.0)
        timeout_scale = 0.0
        if isinstance(recent_timeout_avg, (int, float)):
            timeout_scale = clamp((recent_timeout_avg - 0.09) / 0.14, 0.0, 1.0)
        stress_mix = (share_scale * 0.35) + (broad_scale * 0.30) + (proc_scale * 0.20) + (timeout_scale * 0.15)
        factor *= (1.0 - (0.07 * stress_mix))

    drift_timeout = None
    drift_broad_cov = None
    drift_symbol_cov = None
    drift_symbol_div = None
    drift_symbol_conc = None
    drift_starvation = None
    drift_exp_conf = None
    drift_bucket_imbalance = None
    drift_bucket_share = None
    drift_effective_breadth = None
    drift_processed_ratio = None
    drift_attempted_ratio = None
    drift_rotation_repeat = None
    if len(runtime_seq) >= 12:
        split = max(6, len(runtime_seq) // 2)
        older = runtime_seq[:split]
        newer = runtime_seq[-split:]

        def _avg_metric(chunk, key):
            vals = [float(r.get(key)) for r in chunk if isinstance(r.get(key), (int, float))]
            return statistics.fmean(vals) if vals else None

        old_timeout = _avg_metric(older, "recentTimeoutRate")
        new_timeout = _avg_metric(newer, "recentTimeoutRate")
        old_broad_cov = _avg_metric(older, "broadCoverageRate")
        new_broad_cov = _avg_metric(newer, "broadCoverageRate")
        old_cov = _avg_metric(older, "recentSymbolCoverageRate")
        new_cov = _avg_metric(newer, "recentSymbolCoverageRate")
        old_div = _avg_metric(older, "recentSymbolDiversityRatio")
        new_div = _avg_metric(newer, "recentSymbolDiversityRatio")
        old_conc = _avg_metric(older, "recentSymbolConcentration")
        new_conc = _avg_metric(newer, "recentSymbolConcentration")
        old_starvation = _avg_metric(older, "recentStarvationRate")
        new_starvation = _avg_metric(newer, "recentStarvationRate")
        old_ec = _avg_metric(older, "expansionConfidence")
        new_ec = _avg_metric(newer, "expansionConfidence")
        old_imb = _avg_metric(older, "recentBucketCoverageImbalance")
        new_imb = _avg_metric(newer, "recentBucketCoverageImbalance")
        old_share = _avg_metric(older, "recentMaxBucketShareAvg")
        new_share = _avg_metric(newer, "recentMaxBucketShareAvg")
        old_eff_breadth = _avg_metric(older, "recentEffectiveBreadth")
        new_eff_breadth = _avg_metric(newer, "recentEffectiveBreadth")
        old_processed = _avg_metric(older, "recentProcessedRatio")
        new_processed = _avg_metric(newer, "recentProcessedRatio")
        old_attempted = _avg_metric(older, "recentAttemptedCoverageRatio")
        new_attempted = _avg_metric(newer, "recentAttemptedCoverageRatio")
        old_repeat = _avg_metric(older, "recentRotationRepeatRate")
        new_repeat = _avg_metric(newer, "recentRotationRepeatRate")

        if isinstance(old_timeout, (int, float)) and isinstance(new_timeout, (int, float)):
            drift_timeout = float(new_timeout) - float(old_timeout)
            if drift_timeout > 0.05:
                scale = clamp((drift_timeout - 0.05) / 0.18, 0.0, 1.0)
                factor *= (1.0 - (0.08 * scale))
        if isinstance(old_broad_cov, (int, float)) and isinstance(new_broad_cov, (int, float)):
            drift_broad_cov = float(new_broad_cov) - float(old_broad_cov)
            if drift_broad_cov < -0.05:
                scale = clamp((abs(drift_broad_cov) - 0.05) / 0.20, 0.0, 1.0)
                factor *= (1.0 - (0.07 * scale))
        if isinstance(old_cov, (int, float)) and isinstance(new_cov, (int, float)):
            drift_symbol_cov = float(new_cov) - float(old_cov)
            if drift_symbol_cov < -0.04:
                scale = clamp((abs(drift_symbol_cov) - 0.04) / 0.18, 0.0, 1.0)
                factor *= (1.0 - (0.07 * scale))
        if isinstance(old_div, (int, float)) and isinstance(new_div, (int, float)):
            drift_symbol_div = float(new_div) - float(old_div)
            if drift_symbol_div < -0.03:
                scale = clamp((abs(drift_symbol_div) - 0.03) / 0.15, 0.0, 1.0)
                factor *= (1.0 - (0.06 * scale))
        if isinstance(old_conc, (int, float)) and isinstance(new_conc, (int, float)):
            drift_symbol_conc = float(new_conc) - float(old_conc)
            if drift_symbol_conc > 0.03:
                scale = clamp((drift_symbol_conc - 0.03) / 0.12, 0.0, 1.0)
                factor *= (1.0 - (0.06 * scale))
        if isinstance(old_starvation, (int, float)) and isinstance(new_starvation, (int, float)):
            drift_starvation = float(new_starvation) - float(old_starvation)
            if drift_starvation > 0.04:
                scale = clamp((drift_starvation - 0.04) / 0.20, 0.0, 1.0)
                factor *= (1.0 - (0.06 * scale))
        if isinstance(old_imb, (int, float)) and isinstance(new_imb, (int, float)):
            drift_bucket_imbalance = float(new_imb) - float(old_imb)
            if drift_bucket_imbalance > 0.03:
                scale = clamp((drift_bucket_imbalance - 0.03) / 0.14, 0.0, 1.0)
                factor *= (1.0 - (0.06 * scale))
        if isinstance(old_share, (int, float)) and isinstance(new_share, (int, float)):
            drift_bucket_share = float(new_share) - float(old_share)
            if drift_bucket_share > 0.03:
                scale = clamp((drift_bucket_share - 0.03) / 0.12, 0.0, 1.0)
                factor *= (1.0 - (0.05 * scale))
        if isinstance(old_eff_breadth, (int, float)) and isinstance(new_eff_breadth, (int, float)):
            drift_effective_breadth = float(new_eff_breadth) - float(old_eff_breadth)
            if drift_effective_breadth < -0.03:
                scale = clamp((abs(drift_effective_breadth) - 0.03) / 0.15, 0.0, 1.0)
                factor *= (1.0 - (0.06 * scale))
        if isinstance(old_ec, (int, float)) and isinstance(new_ec, (int, float)):
            drift_exp_conf = float(new_ec) - float(old_ec)
            if drift_exp_conf < -0.05:
                scale = clamp((abs(drift_exp_conf) - 0.05) / 0.18, 0.0, 1.0)
                factor *= (1.0 - (0.08 * scale))
        if isinstance(old_processed, (int, float)) and isinstance(new_processed, (int, float)):
            drift_processed_ratio = float(new_processed) - float(old_processed)
            if drift_processed_ratio < -0.05:
                scale = clamp((abs(drift_processed_ratio) - 0.05) / 0.20, 0.0, 1.0)
                factor *= (1.0 - (0.07 * scale))
        if isinstance(old_attempted, (int, float)) and isinstance(new_attempted, (int, float)):
            drift_attempted_ratio = float(new_attempted) - float(old_attempted)
            if drift_attempted_ratio < -0.05:
                scale = clamp((abs(drift_attempted_ratio) - 0.05) / 0.20, 0.0, 1.0)
                factor *= (1.0 - (0.06 * scale))
        if isinstance(old_repeat, (int, float)) and isinstance(new_repeat, (int, float)):
            drift_rotation_repeat = float(new_repeat) - float(old_repeat)
            if drift_rotation_repeat > 0.04:
                scale = clamp((drift_rotation_repeat - 0.04) / 0.18, 0.0, 1.0)
                factor *= (1.0 - (0.06 * scale))

    factor = clamp(factor, 0.70, 1.0)
    return factor, {
        "status": "ok",
        "window": len(xs),
        "support": support,
        "expansionConfidence": round(avg_exp_conf, 3) if isinstance(avg_exp_conf, (int, float)) else None,
        "recentTimeoutRate": round(avg_recent_timeout, 3) if isinstance(avg_recent_timeout, (int, float)) else None,
        "broadCoverageRate": round(avg_broad_cov, 3) if isinstance(avg_broad_cov, (int, float)) else None,
        "recentSymbolCoverageRate": round(avg_recent_symbol_cov, 3) if isinstance(avg_recent_symbol_cov, (int, float)) else None,
        "recentSymbolDiversityRatio": round(avg_recent_symbol_div, 3) if isinstance(avg_recent_symbol_div, (int, float)) else None,
        "recentSymbolConcentration": round(avg_recent_symbol_conc, 3) if isinstance(avg_recent_symbol_conc, (int, float)) else None,
        "recentStarvationRate": round(avg_recent_starvation, 3) if isinstance(avg_recent_starvation, (int, float)) else None,
        "recentBucketCoverageImbalance": round(avg_recent_bucket_imbalance, 3) if isinstance(avg_recent_bucket_imbalance, (int, float)) else None,
        "recentMaxBucketShareAvg": round(avg_recent_bucket_share, 3) if isinstance(avg_recent_bucket_share, (int, float)) else None,
        "recentEffectiveBreadth": round(avg_recent_effective_breadth, 3) if isinstance(avg_recent_effective_breadth, (int, float)) else None,
        "recentProcessedRatio": round(avg_recent_processed_ratio, 3) if isinstance(avg_recent_processed_ratio, (int, float)) else None,
        "recentAttemptedCoverageRatio": round(avg_recent_attempted_ratio, 3) if isinstance(avg_recent_attempted_ratio, (int, float)) else None,
        "coverageGap": round(coverage_gap, 3) if isinstance(coverage_gap, (int, float)) else None,
        "rotationRepeatRate": round(avg_rotation_repeat_rate, 3) if isinstance(avg_rotation_repeat_rate, (int, float)) else None,
        "recentSliceTimeoutRate": round(recent_timeout_avg, 3) if isinstance(recent_timeout_avg, (int, float)) else None,
        "recentSliceBroadCoverage": round(recent_broad_avg, 3) if isinstance(recent_broad_avg, (int, float)) else None,
        "recentSliceSymbolDiversity": round(recent_div_avg, 3) if isinstance(recent_div_avg, (int, float)) else None,
        "recentSliceSymbolConcentration": round(recent_conc_avg, 3) if isinstance(recent_conc_avg, (int, float)) else None,
        "recentSliceProcessedRatio": round(recent_proc_avg, 3) if isinstance(recent_proc_avg, (int, float)) else None,
        "recentSliceAttemptedCoverage": round(recent_attempted_avg, 3) if isinstance(recent_attempted_avg, (int, float)) else None,
        "recentSliceBucketImbalance": round(recent_imb_avg, 3) if isinstance(recent_imb_avg, (int, float)) else None,
        "recentSliceMaxBucketShare": round(recent_share_avg, 3) if isinstance(recent_share_avg, (int, float)) else None,
        "recentSliceRotationRepeat": round(recent_repeat_avg, 3) if isinstance(recent_repeat_avg, (int, float)) else None,
        "concentrationPressure": round(concentration_pressure, 3),
        "concentrationPressureActive": concentration_pressure > 0.0,
        "driftTimeoutRate": round(drift_timeout, 3) if isinstance(drift_timeout, (int, float)) else None,
        "driftBroadCoverage": round(drift_broad_cov, 3) if isinstance(drift_broad_cov, (int, float)) else None,
        "driftSymbolCoverage": round(drift_symbol_cov, 3) if isinstance(drift_symbol_cov, (int, float)) else None,
        "driftSymbolDiversity": round(drift_symbol_div, 3) if isinstance(drift_symbol_div, (int, float)) else None,
        "driftSymbolConcentration": round(drift_symbol_conc, 3) if isinstance(drift_symbol_conc, (int, float)) else None,
        "driftStarvationRate": round(drift_starvation, 3) if isinstance(drift_starvation, (int, float)) else None,
        "driftBucketCoverageImbalance": round(drift_bucket_imbalance, 3) if isinstance(drift_bucket_imbalance, (int, float)) else None,
        "driftMaxBucketShare": round(drift_bucket_share, 3) if isinstance(drift_bucket_share, (int, float)) else None,
        "driftEffectiveBreadth": round(drift_effective_breadth, 3) if isinstance(drift_effective_breadth, (int, float)) else None,
        "driftProcessedRatio": round(drift_processed_ratio, 3) if isinstance(drift_processed_ratio, (int, float)) else None,
        "driftAttemptedCoverage": round(drift_attempted_ratio, 3) if isinstance(drift_attempted_ratio, (int, float)) else None,
        "driftRotationRepeat": round(drift_rotation_repeat, 3) if isinstance(drift_rotation_repeat, (int, float)) else None,
        "driftExpansionConfidence": round(drift_exp_conf, 3) if isinstance(drift_exp_conf, (int, float)) else None,
    }


def _derive_runtime_tuning_from_scan(scan):
    if not isinstance(scan, dict) or not scan:
        return None

    batch = scan.get("batchSize")
    attempted = scan.get("attempted")
    processed = scan.get("processed")
    bucket_attempts = scan.get("bucketAttempts") or {}

    processed_ratio = None
    attempted_ratio = None
    if isinstance(batch, (int, float)) and batch > 0:
        if isinstance(processed, (int, float)) and processed >= 0:
            processed_ratio = clamp(float(processed) / float(batch), 0.0, 1.0)
        if isinstance(attempted, (int, float)) and attempted >= 0:
            attempted_ratio = clamp(float(attempted) / float(batch), 0.0, 1.0)

    timeout_flag = 1.0 if (scan.get("timedOut") or scan.get("budgetHit")) else 0.0

    broad_cov = None
    bucket_imbalance = None
    bucket_share = None
    if isinstance(bucket_attempts, dict) and bucket_attempts:
        vals = [float(bucket_attempts.get(b, 0) or 0.0) for b in UNIVERSE_BUCKETS.keys()]
        active = sum(1 for v in vals if v > 0)
        broad_cov = active / max(1, len(UNIVERSE_BUCKETS))
        total = sum(vals)
        if total > 0:
            shares = [v / total for v in vals]
            bucket_share = max(shares)
            bucket_imbalance = max(shares) - min(shares)

    # Conservative one-run proxy so older SQLite rows (before runtime tuning payload)
    # can still contribute to confidence calibration quality checks.
    exp_conf = 0.62
    if processed_ratio is not None:
        exp_conf += (processed_ratio - 0.70) * 0.40
    if attempted_ratio is not None:
        exp_conf += (attempted_ratio - 0.75) * 0.20
    if broad_cov is not None:
        exp_conf += (broad_cov - 0.85) * 0.18
    exp_conf -= timeout_flag * 0.20
    exp_conf = clamp(exp_conf, 0.45, 0.90)

    # Legacy-scan enrichment: map one-run scan features into the runtime-tuning
    # shape used by SQLite-backed confidence calibration. These are intentionally
    # conservative proxies (not exact equivalents), but they provide better signal
    # than missing values for older rows.
    recent_effective_breadth = None
    if isinstance(broad_cov, (int, float)) and isinstance(processed_ratio, (int, float)):
        recent_effective_breadth = float(broad_cov) * float(processed_ratio)
        # One-run breadth should be discounted when a single bucket dominates,
        # otherwise legacy SQLite rows can overstate rotation quality.
        if isinstance(bucket_share, (int, float)) and bucket_share > 0.52:
            conc_scale = clamp((float(bucket_share) - 0.52) / 0.24, 0.0, 1.0)
            recent_effective_breadth *= (1.0 - (0.22 * conc_scale))
        recent_effective_breadth = clamp(recent_effective_breadth, 0.0, 1.0)

    symbol_diversity_proxy = None
    if isinstance(bucket_imbalance, (int, float)):
        # bucket_imbalance = max_share - min_share, so invert for diversity proxy.
        symbol_diversity_proxy = clamp(1.0 - float(bucket_imbalance), 0.0, 1.0)

    symbol_concentration_proxy = bucket_share if isinstance(bucket_share, (int, float)) else None

    # Coverage proxy for legacy rows: broad bucket participation is useful, but
    # it should be discounted when attempted/processed coverage is shallow or
    # timeout/concentration pressure is visible. This keeps SQLite confidence
    # calibration from over-trusting sparse one-run snapshots.
    symbol_coverage_proxy = None
    if isinstance(broad_cov, (int, float)):
        symbol_coverage_proxy = float(broad_cov)
        if isinstance(attempted_ratio, (int, float)):
            symbol_coverage_proxy *= (0.70 + (0.30 * float(attempted_ratio)))
            # Thin attempted coverage should be penalized more than linear scaling
            # so sparse legacy snapshots do not look broader than they are.
            if float(attempted_ratio) < 0.60:
                thin_attempt_scale = clamp((float(attempted_ratio) - 0.25) / 0.35, 0.40, 1.0)
                symbol_coverage_proxy *= thin_attempt_scale
        if isinstance(processed_ratio, (int, float)):
            symbol_coverage_proxy *= (0.74 + (0.26 * float(processed_ratio)))
        if isinstance(bucket_share, (int, float)) and bucket_share > 0.52:
            share_scale = clamp((float(bucket_share) - 0.52) / 0.24, 0.0, 1.0)
            symbol_coverage_proxy *= (1.0 - (0.16 * share_scale))
        if timeout_flag > 0:
            symbol_coverage_proxy *= 0.84
        symbol_coverage_proxy = clamp(symbol_coverage_proxy, 0.0, 1.0)

    return {
        "expansionConfidence": round(exp_conf, 3),
        "recentTimeoutRate": round(timeout_flag, 3),
        "broadCoverageRate": round(broad_cov, 3) if isinstance(broad_cov, (int, float)) else None,
        "recentProcessedRatio": round(processed_ratio, 3) if isinstance(processed_ratio, (int, float)) else None,
        "recentAttemptedCoverageRatio": round(attempted_ratio, 3) if isinstance(attempted_ratio, (int, float)) else None,
        "recentBucketCoverageImbalance": round(bucket_imbalance, 3) if isinstance(bucket_imbalance, (int, float)) else None,
        "recentMaxBucketShareAvg": round(bucket_share, 3) if isinstance(bucket_share, (int, float)) else None,
        "recentSymbolCoverageRate": round(symbol_coverage_proxy, 3) if isinstance(symbol_coverage_proxy, (int, float)) else None,
        "recentSymbolDiversityRatio": round(symbol_diversity_proxy, 3) if isinstance(symbol_diversity_proxy, (int, float)) else None,
        "recentSymbolConcentration": round(symbol_concentration_proxy, 3) if isinstance(symbol_concentration_proxy, (int, float)) else None,
        "recentEffectiveBreadth": round(recent_effective_breadth, 3) if isinstance(recent_effective_breadth, (int, float)) else None,
    }


def load_confidence_calibration(conn, lookback=260):
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT confidence, trigger_count, critical, should_alert, payload_json
            FROM heartbeat_runs
            WHERE confidence IS NOT NULL
            ORDER BY id DESC
            LIMIT ?
            """,
            (lookback,),
        )
        rows = cur.fetchall()
    except sqlite3.OperationalError:
        cur.execute(
            """
            SELECT confidence, trigger_count, critical, should_alert
            FROM heartbeat_runs
            WHERE confidence IS NOT NULL
            ORDER BY id DESC
            LIMIT ?
            """,
            (lookback,),
        )
        rows = [tuple(list(r) + [None]) for r in cur.fetchall()]
    rows = list(reversed(rows))
    norm = []
    for r in rows:
        if r[0] is None:
            continue
        row = {
            "confidence": r[0],
            "trigger_count": r[1] or 0,
            "critical": r[2] or 0,
            "should_alert": r[3] or 0,
            "singleTriggerOptionsActionable": False,
        }
        if len(r) >= 5 and r[4]:
            try:
                payload = json.loads(r[4])
                row["singleTriggerOptionsActionable"] = bool(payload.get("singleTriggerOptionsActionable"))
                scan = payload.get("universeScan")
                if isinstance(scan, dict) and scan:
                    row["universeScan"] = scan
                tuning = payload.get("universeRuntimeTuning")
                if isinstance(tuning, dict) and tuning:
                    row["universeRuntimeTuning"] = tuning
                elif isinstance(scan, dict) and scan:
                    derived_tuning = _derive_runtime_tuning_from_scan(scan)
                    if isinstance(derived_tuning, dict) and derived_tuning:
                        row["universeRuntimeTuning"] = derived_tuning
            except Exception:
                pass
        norm.append(row)

    # Adaptive base window: recent regime weakness should not be drowned out by older
    # SQLite history when confidence quality is deteriorating.
    base_window = len(norm)
    if len(norm) >= 200:
        global_share = strict_signal_share(norm)
        recent_probe = norm[-90:]
        recent_share_probe = strict_signal_share(recent_probe)
        if recent_share_probe <= max(0.17, global_share - 0.11):
            base_window = min(base_window, 190)
        if recent_share_probe <= 0.14:
            base_window = min(base_window, 170)
    base_rows = norm[-base_window:] if base_window < len(norm) else norm
    base_cal = compute_calibration_from_rows(base_rows)

    default_recent_window = 120
    recent_rows = norm[-default_recent_window:] if len(norm) > default_recent_window else norm
    recent_strict_share = strict_signal_share(recent_rows)
    # If the recent window is dominated by alert-only outcomes, widen the SQL-backed
    # sample so fit terms are anchored to stronger trigger/critical evidence.
    if recent_strict_share < 0.22 and len(norm) > default_recent_window:
        widened = min(len(norm), 180)
        recent_rows = norm[-widened:]
        recent_strict_share = strict_signal_share(recent_rows)

        # If strict evidence is still very thin after the first widen, take one
        # additional expansion step so SQLite calibration is less driven by
        # alert-only streaks in fast regime changes.
        if recent_strict_share < 0.18 and len(norm) > widened:
            widened2 = min(len(norm), max(220, widened + 24))
            if widened2 > widened:
                recent_rows = norm[-widened2:]
                recent_strict_share = strict_signal_share(recent_rows)
    recent_cal = compute_calibration_from_rows(recent_rows, min_samples=20)

    # SQLite support gate: if recent high-confidence rows are sparse, damp fit influence
    # so calibration stays conservative until enough support accumulates.
    recent_high_conf_support = sum(1 for r in recent_rows if isinstance(r.get("confidence"), (int, float)) and float(r.get("confidence")) >= 64.0)
    recent_high_conf_support_factor = clamp(recent_high_conf_support / 24.0, 0.62, 1.0)

    # Quality-first gate: high-confidence rows should include adequate strict
    # trigger/critical evidence, not just alert-only marks.
    recent_high_conf_strict_support = sum(
        1
        for r in recent_rows
        if isinstance(r.get("confidence"), (int, float))
        and float(r.get("confidence")) >= 64.0
        and is_strict_signal_row(r)
    )
    recent_high_conf_strict_support_factor = clamp(recent_high_conf_strict_support / 12.0, 0.58, 1.0)
    # Absolute support can look adequate in larger windows while strict quality share
    # is still weak; add a share gate so high-confidence calibration tracks realized quality.
    recent_high_conf_strict_share = (
        (recent_high_conf_strict_support / float(recent_high_conf_support))
        if recent_high_conf_support > 0
        else 0.0
    )
    recent_high_conf_strict_share_factor = clamp((recent_high_conf_strict_share - 0.20) / 0.50, 0.56, 1.0)

    # Extra recency gate from SQLite history: even when total support is adequate,
    # thin strict follow-through in the newest high-confidence rows should keep
    # calibration conservative until quality improves.
    recent_hi_window_rows = recent_rows[-90:] if len(recent_rows) > 90 else recent_rows
    recent_hi_window_support = sum(
        1
        for r in recent_hi_window_rows
        if isinstance(r.get("confidence"), (int, float)) and float(r.get("confidence")) >= 64.0
    )
    recent_hi_window_strict_support = sum(
        1
        for r in recent_hi_window_rows
        if isinstance(r.get("confidence"), (int, float))
        and float(r.get("confidence")) >= 64.0
        and is_strict_signal_row(r)
    )
    recent_hi_window_support_factor = clamp(recent_hi_window_strict_support / 12.0, 0.55, 1.0)
    recent_hi_window_strict_share = (
        (recent_hi_window_strict_support / float(recent_hi_window_support))
        if recent_hi_window_support > 0
        else 0.0
    )
    recent_hi_window_strict_share_factor = clamp((recent_hi_window_strict_share - 0.18) / 0.52, 0.55, 1.0)

    # Horizon-aware strict evidence gate from newest SQLite history. This focuses on
    # realized follow-through quality for the exact horizon used by calibration,
    # reducing false precision when recent strict support is sparse.
    strict_horizon_recent = recent_rows[-80:] if len(recent_rows) > 80 else recent_rows
    strict_horizon_vals = []
    for i in range(len(strict_horizon_recent) - 1):
        out = strict_calibration_outcome_horizon(strict_horizon_recent, i)
        if out is not None:
            strict_horizon_vals.append(float(out))
    strict_horizon_support = len(strict_horizon_vals)
    strict_horizon_rate = statistics.fmean(strict_horizon_vals) if strict_horizon_vals else None
    strict_horizon_support_floor = 0.58
    strict_horizon_support_target = 18.0
    # If recent high-confidence support is thin and strict share is weak,
    # damp horizon-based fit influence more aggressively until SQLite evidence improves.
    if recent_high_conf_support < 10 and recent_strict_share < 0.22:
        strict_horizon_support_floor = 0.50
        strict_horizon_support_target = 22.0
    strict_horizon_support_factor = clamp(strict_horizon_support / strict_horizon_support_target, strict_horizon_support_floor, 1.0)
    strict_horizon_hi_conf_guard = 1.0
    if recent_high_conf_support < 10 and recent_strict_share < 0.22:
        strict_horizon_hi_conf_guard = clamp(recent_high_conf_support / 12.0, 0.50, 1.0)
        strict_horizon_support_factor = clamp(strict_horizon_support_factor * strict_horizon_hi_conf_guard, 0.50, 1.0)
    strict_horizon_rate_factor = 1.0
    if isinstance(strict_horizon_rate, (int, float)):
        strict_horizon_rate_factor = clamp((float(strict_horizon_rate) - 0.14) / 0.44, 0.60, 1.0)

    global_strict_share = strict_signal_share(norm)
    global_strict_factor, global_strict_meta = strict_evidence_factor_from_rows(norm, recent_window=len(recent_rows))
    strict_share_drift = recent_strict_share - global_strict_share
    strict_share_drift_gate = strict_share_drift_factor(global_strict_share, recent_strict_share)
    hi_conf_strict_factor, hi_conf_strict_meta = strict_high_confidence_evidence_factor(recent_rows)
    hi_conf_strict_brier_factor, hi_conf_strict_brier_meta = strict_high_confidence_brier_factor(recent_rows)
    hi_conf_strict_brier_drift_factor, hi_conf_strict_brier_drift_meta = strict_high_confidence_brier_drift_factor(norm, recent_window=len(recent_rows))
    hi_conf_strict_rate_drift_factor, hi_conf_strict_rate_drift_meta = high_confidence_strict_rate_drift_factor(norm, recent_window=len(recent_rows))
    hi_conf_strict_horizon_drift_factor, hi_conf_strict_horizon_drift_meta = high_confidence_strict_horizon_drift_factor(norm, recent_window=len(recent_rows))
    hi_conf_strict_horizon_vol_factor, hi_conf_strict_horizon_vol_meta = high_confidence_strict_horizon_volatility_factor(norm, recent_window=len(recent_rows))
    strict_recent_drift_factor, strict_recent_drift_meta = strict_recent_outcome_drift_factor(norm, recent_window=len(recent_rows))
    strict_recent_volatility_factor, strict_recent_volatility_meta = strict_recent_outcome_volatility_factor(norm, recent_window=len(recent_rows))
    alert_only_factor, alert_only_meta = alert_only_pressure_factor(recent_rows)
    alert_only_drift_factor, alert_only_drift_meta = alert_only_pressure_drift_factor(norm, recent_window=len(recent_rows))

    # SQLite confidence-bin coverage checks:
    # - recent window guards against short-regime overfit
    # - global window guards against narrow long-run confidence distributions
    #   that can still leak into blended calibration behavior.
    recent_bin_cov_factor, recent_bin_cov_meta = confidence_bin_coverage_factor(recent_rows)
    global_bin_cov_factor, global_bin_cov_meta = confidence_bin_coverage_factor(norm)

    recent_universe_factor, recent_universe_meta = recent_universe_health_factor(recent_rows)
    recent_runtime_factor, recent_runtime_meta = recent_runtime_tuning_quality_factor(recent_rows)

    # Additional SQLite runtime-regime drift gate: when recent symbol coverage is
    # slipping while timeout pressure rises, damp confidence fit influence even if
    # aggregate runtime quality has not fully degraded yet.
    runtime_regime_drift_factor = 1.0
    runtime_regime_drift_meta = {"status": "n/a"}
    if isinstance(recent_runtime_meta, dict) and recent_runtime_meta.get("status") == "ok":
        rr_timeout = recent_runtime_meta.get("recentTimeoutRate")
        rr_cov = recent_runtime_meta.get("recentSymbolCoverageRate")
        rr_div = recent_runtime_meta.get("recentSymbolDiversityRatio")
        rr_imb = recent_runtime_meta.get("recentBucketCoverageImbalance")
        rr_cov_drift = recent_runtime_meta.get("driftSymbolCoverage")
        rr_attempted_drift = recent_runtime_meta.get("driftAttemptedCoverage")
        rr_eff_breadth_drift = recent_runtime_meta.get("driftEffectiveBreadth")
        pressure = 0.0
        if isinstance(rr_timeout, (int, float)) and isinstance(rr_cov, (int, float)):
            if rr_timeout >= 0.14 and rr_cov <= 0.70:
                pressure += clamp((rr_timeout - 0.14) / 0.12, 0.0, 1.0) * 0.45
                pressure += clamp((0.70 - rr_cov) / 0.18, 0.0, 1.0) * 0.30
        if isinstance(rr_cov_drift, (int, float)) and rr_cov_drift <= -0.05:
            pressure += clamp((abs(rr_cov_drift) - 0.05) / 0.12, 0.0, 1.0) * 0.18
        # Broader-universe guard: attempted and effective breadth drift often worsen
        # before outright timeout spikes, so include them in regime pressure.
        if isinstance(rr_attempted_drift, (int, float)) and rr_attempted_drift <= -0.06:
            pressure += clamp((abs(rr_attempted_drift) - 0.06) / 0.14, 0.0, 1.0) * 0.12
        if isinstance(rr_eff_breadth_drift, (int, float)) and rr_eff_breadth_drift <= -0.05:
            pressure += clamp((abs(rr_eff_breadth_drift) - 0.05) / 0.14, 0.0, 1.0) * 0.10
        if isinstance(rr_div, (int, float)) and rr_div < 0.76:
            pressure += clamp((0.76 - rr_div) / 0.14, 0.0, 1.0) * 0.12
        if isinstance(rr_imb, (int, float)) and rr_imb > 0.30:
            pressure += clamp((rr_imb - 0.30) / 0.20, 0.0, 1.0) * 0.14

        severe_breadth_drift = (
            isinstance(rr_attempted_drift, (int, float))
            and isinstance(rr_eff_breadth_drift, (int, float))
            and rr_attempted_drift <= -0.10
            and rr_eff_breadth_drift <= -0.08
        )
        if severe_breadth_drift:
            pressure += 0.10

        runtime_regime_floor = 0.80 if severe_breadth_drift else 0.84
        runtime_regime_drift_factor = clamp(1.0 - pressure, runtime_regime_floor, 1.0)
        runtime_regime_drift_meta = {
            "status": "ok",
            "pressure": round(pressure, 3),
            "recentTimeoutRate": round(rr_timeout, 3) if isinstance(rr_timeout, (int, float)) else None,
            "recentSymbolCoverageRate": round(rr_cov, 3) if isinstance(rr_cov, (int, float)) else None,
            "driftSymbolCoverage": round(rr_cov_drift, 3) if isinstance(rr_cov_drift, (int, float)) else None,
            "driftAttemptedCoverage": round(rr_attempted_drift, 3) if isinstance(rr_attempted_drift, (int, float)) else None,
            "driftEffectiveBreadth": round(rr_eff_breadth_drift, 3) if isinstance(rr_eff_breadth_drift, (int, float)) else None,
            "recentSymbolDiversityRatio": round(rr_div, 3) if isinstance(rr_div, (int, float)) else None,
            "recentBucketCoverageImbalance": round(rr_imb, 3) if isinstance(rr_imb, (int, float)) else None,
            "severeBreadthDrift": bool(severe_breadth_drift),
            "floor": runtime_regime_floor,
        }

    # Runtime coverage-gap guard from recent SQLite tuning rows.
    # If attempted/processed coverage is slipping while the broad-coverage proxy
    # still reads high, taper confidence-fit influence to avoid over-trusting
    # thin rotation quality in fast regime changes.
    runtime_coverage_gap_guard_factor = 1.0
    runtime_coverage_gap_guard_meta = {"status": "n/a"}
    if isinstance(recent_runtime_meta, dict) and recent_runtime_meta.get("status") == "ok":
        rr_cov_gap = recent_runtime_meta.get("coverageGap")
        rr_recent_attempted = recent_runtime_meta.get("recentSliceAttemptedCoverage")
        rr_recent_processed = recent_runtime_meta.get("recentSliceProcessedRatio")
        rr_attempted_drift = recent_runtime_meta.get("driftAttemptedCoverage")
        rr_processed_drift = recent_runtime_meta.get("driftProcessedRatio")

        pressure = 0.0
        if isinstance(rr_cov_gap, (int, float)) and float(rr_cov_gap) > 0.12:
            pressure += clamp((float(rr_cov_gap) - 0.12) / 0.14, 0.0, 1.0) * 0.45
        if isinstance(rr_recent_attempted, (int, float)) and float(rr_recent_attempted) < 0.70:
            pressure += clamp((0.70 - float(rr_recent_attempted)) / 0.22, 0.0, 1.0) * 0.28
        if isinstance(rr_recent_processed, (int, float)) and float(rr_recent_processed) < 0.66:
            pressure += clamp((0.66 - float(rr_recent_processed)) / 0.20, 0.0, 1.0) * 0.17
        if isinstance(rr_attempted_drift, (int, float)) and float(rr_attempted_drift) <= -0.07:
            pressure += clamp((abs(float(rr_attempted_drift)) - 0.07) / 0.14, 0.0, 1.0) * 0.08
        if isinstance(rr_processed_drift, (int, float)) and float(rr_processed_drift) <= -0.07:
            pressure += clamp((abs(float(rr_processed_drift)) - 0.07) / 0.14, 0.0, 1.0) * 0.08

        runtime_coverage_gap_guard_factor = clamp(1.0 - pressure, 0.82, 1.0)
        runtime_coverage_gap_guard_meta = {
            "status": "ok",
            "pressure": round(pressure, 3),
            "coverageGap": round(rr_cov_gap, 3) if isinstance(rr_cov_gap, (int, float)) else None,
            "recentSliceAttemptedCoverage": round(rr_recent_attempted, 3) if isinstance(rr_recent_attempted, (int, float)) else None,
            "recentSliceProcessedRatio": round(rr_recent_processed, 3) if isinstance(rr_recent_processed, (int, float)) else None,
            "driftAttemptedCoverage": round(rr_attempted_drift, 3) if isinstance(rr_attempted_drift, (int, float)) else None,
            "driftProcessedRatio": round(rr_processed_drift, 3) if isinstance(rr_processed_drift, (int, float)) else None,
        }

    # Composite SQLite quality gate: combine strict horizon follow-through with
    # runtime rotation quality so confidence fit stays conservative during
    # low-quality + weak-coverage regimes.
    recent_quality_composite_factor = 1.0
    recent_quality_composite_meta = {
        "status": "ok",
        "strictHorizonRate": round(strict_horizon_rate, 3) if isinstance(strict_horizon_rate, (int, float)) else None,
        "runtimeFactor": round(recent_runtime_factor, 3),
        "universeFactor": round(recent_universe_factor, 3),
    }
    if isinstance(strict_horizon_rate, (int, float)):
        strict_horizon_quality = clamp((float(strict_horizon_rate) - 0.16) / 0.34, 0.62, 1.0)
        recent_quality_composite_factor *= strict_horizon_quality
        recent_quality_composite_meta["strictHorizonQualityFactor"] = round(strict_horizon_quality, 3)
    if isinstance(recent_runtime_factor, (int, float)) and isinstance(recent_universe_factor, (int, float)):
        runtime_universe_blend = clamp((float(recent_runtime_factor) * 0.65) + (float(recent_universe_factor) * 0.35), 0.70, 1.0)
        recent_quality_composite_factor *= runtime_universe_blend
        recent_quality_composite_meta["runtimeUniverseBlend"] = round(runtime_universe_blend, 3)

    # If recent strict high-confidence support is thin, tighten this composite gate
    # so SQLite calibration remains quality-first until support recovers.
    if recent_high_conf_support < 10 and recent_strict_share < 0.22:
        recent_quality_composite_factor = clamp(recent_quality_composite_factor * 0.93, 0.58, 1.0)
        recent_quality_composite_meta["thinHighConfidenceSupportGuard"] = True
    else:
        recent_quality_composite_meta["thinHighConfidenceSupportGuard"] = False
    recent_quality_composite_factor = clamp(recent_quality_composite_factor, 0.58, 1.0)

    recent_strict_factor = 1.0
    if recent_cal is not None:
        # Guard against alert-only dominated windows over-influencing SQLite calibration blending.
        # Keep a floor so recent regimes still contribute when strict evidence is thin.
        base_recent_factor = clamp(
            (recent_strict_share - 0.14) / 0.34,
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )
        recent_strict_factor = clamp(
            base_recent_factor * clamp(global_strict_factor, 0.75, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # If strict trigger/critical share drops sharply vs long-run SQLite history,
        # damp fit influence even when recent window widening is active.
        recent_strict_factor = clamp(
            recent_strict_factor * strict_share_drift_gate,
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        recent_brier = recent_cal.get("recentBrier", recent_cal.get("brier"))
        strict_brier_penalty = strict_recent_brier_penalty_factor(recent_strict_share, recent_brier)
        recent_strict_factor = clamp(
            recent_strict_factor * strict_brier_penalty,
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        base_brier = base_cal.get("brier") if isinstance(base_cal, dict) else None
        brier_drift_factor = recent_brier_drift_factor(base_brier, recent_brier)
        recent_strict_factor = clamp(
            recent_strict_factor * brier_drift_factor,
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        if isinstance(recent_brier, (int, float)):
            recent_cal["strictBrierPenaltyFactor"] = round(strict_brier_penalty, 3)
            recent_cal["strictBrierPenaltyBrier"] = round(float(recent_brier), 4)
        if isinstance(base_brier, (int, float)) and isinstance(recent_brier, (int, float)):
            recent_cal["recentBrierDriftFactor"] = round(brier_drift_factor, 3)
            recent_cal["recentBrierDrift"] = round(float(recent_brier) - float(base_brier), 4)

        # Blend in confidence-bin coverage health from the same SQLite window.
        # Keep a floor so recent regime changes still contribute.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_bin_cov_factor), 0.55, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Global confidence-bin health should also taper fit influence when the
        # long-run SQLite distribution is too narrow (helps reduce false precision).
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(global_bin_cov_factor), 0.70, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Additional strict high-confidence gate from SQLite history: if recent
        # >=66 confidence runs are not delivering strict follow-through, taper
        # calibration influence to improve signal quality.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(hi_conf_strict_factor), 0.55, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Additional high-confidence strict Brier gate from SQLite history: if
        # high-confidence rows are poorly calibrated to strict outcomes, taper
        # fit influence even when raw strict-rate support appears adequate.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(hi_conf_strict_brier_factor), 0.76, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Drift guard: if recent high-confidence strict Brier worsens versus
        # long-run SQLite history, taper fit influence before confidence quality degrades further.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(hi_conf_strict_brier_drift_factor), 0.82, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Complementary high-confidence strict-rate drift gate (SQLite-backed):
        # if recent >=66 confidence runs show weaker strict follow-through vs baseline,
        # keep confidence calibration conservative.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(hi_conf_strict_rate_drift_factor), 0.84, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Additional horizon-aware drift gate for high-confidence rows: if
        # follow-through in the current SQLite regime underperforms baseline,
        # keep fit influence conservative until quality recovers.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(hi_conf_strict_horizon_drift_factor), 0.86, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Newest high-confidence strict outcomes should also be stable; when
        # follow-through is weak and noisy, taper calibration influence.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(hi_conf_strict_horizon_vol_factor), 0.88, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # If strict follow-through weakens in the recent window vs. baseline,
        # reduce fit aggressiveness so SQLite calibration tracks realized quality.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(strict_recent_drift_factor), 0.72, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Volatile strict outcomes in recent history (especially when mean quality is weak)
        # should temper calibration fit influence to reduce false precision.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(strict_recent_volatility_factor), 0.80, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # If recent SQLite alerts are mostly alert-only (without trigger/critical follow-through),
        # keep confidence calibration conservative to improve realized signal quality.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(alert_only_factor), 0.62, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # If recent alert-only share drifts materially above long-run history,
        # taper fit influence so confidence quality tracks the current regime.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(alert_only_drift_factor), 0.82, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Require adequate recent high-confidence support from SQLite history before
        # allowing full-strength confidence fit influence.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_high_conf_support_factor), 0.62, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Additional strict-support gate for high-confidence rows: if few high-confidence
        # points are backed by trigger/critical evidence, keep fit conservative.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_high_conf_strict_support_factor), 0.58, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Share-based gate: even with enough absolute rows, a weak strict share in
        # high-confidence history should damp fit influence.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_high_conf_strict_share_factor), 0.56, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Newest high-confidence rows get an extra strict-support gate so stale
        # history cannot mask recent quality decay in SQLite calibration.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_hi_window_support_factor), 0.55, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_hi_window_strict_share_factor), 0.55, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Horizon-aware strict support/quality gate from newest SQLite rows.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(strict_horizon_support_factor), 0.58, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(strict_horizon_rate_factor), 0.60, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Runtime-quality guard from SQLite universe history: if recent scans show
        # timeout/coverage degradation, keep confidence fit conservative.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_universe_factor), 0.72, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Runtime-tuning quality guard from SQLite history: if the latest
        # expansion/rotation regime is weak, keep confidence fit conservative.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_runtime_factor), 0.72, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Runtime-regime drift guard: when coverage deteriorates while timeout
        # pressure rises, taper fit influence before quality metrics fully roll over.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(runtime_regime_drift_factor), 0.84, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Runtime coverage-gap guard: reduce fit influence when attempted/processed
        # coverage quality drops while broad-coverage proxy remains elevated.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(runtime_coverage_gap_guard_factor), 0.82, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        # Composite strict+runtime quality gate from SQLite history.
        recent_strict_factor = clamp(
            recent_strict_factor * clamp(float(recent_quality_composite_factor), 0.58, 1.0),
            STRICT_RECENT_BLEND_MIN_FACTOR,
            1.0,
        )

        if recent_strict_factor < 0.999:
            if isinstance(recent_cal.get("effectiveSamples"), (int, float)):
                recent_cal["effectiveSamples"] = round(float(recent_cal["effectiveSamples"]) * recent_strict_factor, 1)
            if isinstance(recent_cal.get("weightedSum"), (int, float)):
                recent_cal["weightedSum"] = round(float(recent_cal["weightedSum"]) * recent_strict_factor, 3)
            # Reduce fit aggressiveness when strict evidence is thin so calibration stays quality-first.
            if isinstance(recent_cal.get("r2"), (int, float)):
                recent_cal["r2"] = round(float(recent_cal["r2"]) * recent_strict_factor, 4)
            if isinstance(recent_cal.get("lift"), (int, float)):
                recent_cal["lift"] = round(float(recent_cal["lift"]) * recent_strict_factor, 4)
            if isinstance(recent_cal.get("recentLift"), (int, float)):
                recent_cal["recentLift"] = round(float(recent_cal["recentLift"]) * recent_strict_factor, 4)

    cal = blend_calibrations(base_cal, recent_cal)
    if cal is not None:
        cal["baseWindow"] = len(base_rows)
        cal["recentWindow"] = len(recent_rows)
        cal["recentStrictSignalShare"] = round(recent_strict_share, 3)
        cal["recentStrictEvidenceFactor"] = round(recent_strict_factor, 3)
        cal["recentBinCoverageFactor"] = round(recent_bin_cov_factor, 3)
        cal["recentBinCoverageMeta"] = recent_bin_cov_meta
        cal["globalBinCoverageFactor"] = round(global_bin_cov_factor, 3)
        cal["globalBinCoverageMeta"] = global_bin_cov_meta
        cal["globalStrictEvidenceFactor"] = round(global_strict_factor, 3)
        cal["globalStrictEvidenceMeta"] = global_strict_meta
        cal["globalStrictSignalShare"] = round(global_strict_share, 3)
        cal["strictShareDrift"] = round(strict_share_drift, 3)
        cal["strictShareDriftFactor"] = round(strict_share_drift_gate, 3)
        cal["highConfidenceStrictEvidenceFactor"] = round(hi_conf_strict_factor, 3)
        cal["highConfidenceStrictEvidenceMeta"] = hi_conf_strict_meta
        cal["highConfidenceStrictBrierFactor"] = round(hi_conf_strict_brier_factor, 3)
        cal["highConfidenceStrictBrierMeta"] = hi_conf_strict_brier_meta
        cal["highConfidenceStrictBrierDriftFactor"] = round(hi_conf_strict_brier_drift_factor, 3)
        cal["highConfidenceStrictBrierDriftMeta"] = hi_conf_strict_brier_drift_meta
        cal["highConfidenceStrictRateDriftFactor"] = round(hi_conf_strict_rate_drift_factor, 3)
        cal["highConfidenceStrictRateDriftMeta"] = hi_conf_strict_rate_drift_meta
        cal["highConfidenceStrictHorizonDriftFactor"] = round(hi_conf_strict_horizon_drift_factor, 3)
        cal["highConfidenceStrictHorizonDriftMeta"] = hi_conf_strict_horizon_drift_meta
        cal["highConfidenceStrictHorizonVolatilityFactor"] = round(hi_conf_strict_horizon_vol_factor, 3)
        cal["highConfidenceStrictHorizonVolatilityMeta"] = hi_conf_strict_horizon_vol_meta
        cal["recentHighConfidenceSupport"] = int(recent_high_conf_support)
        cal["recentHighConfidenceSupportFactor"] = round(recent_high_conf_support_factor, 3)
        cal["recentHighConfidenceStrictSupport"] = int(recent_high_conf_strict_support)
        cal["recentHighConfidenceStrictSupportFactor"] = round(recent_high_conf_strict_support_factor, 3)
        cal["recentHighConfidenceStrictShare"] = round(recent_high_conf_strict_share, 3)
        cal["recentHighConfidenceStrictShareFactor"] = round(recent_high_conf_strict_share_factor, 3)
        cal["recentWindowHighConfidenceSupport"] = int(recent_hi_window_support)
        cal["recentWindowHighConfidenceStrictSupport"] = int(recent_hi_window_strict_support)
        cal["recentWindowHighConfidenceStrictShare"] = round(recent_hi_window_strict_share, 3)
        cal["recentWindowHighConfidenceSupportFactor"] = round(recent_hi_window_support_factor, 3)
        cal["recentWindowHighConfidenceStrictShareFactor"] = round(recent_hi_window_strict_share_factor, 3)
        cal["strictHorizonRecentSupport"] = int(strict_horizon_support)
        cal["strictHorizonRecentRate"] = round(strict_horizon_rate, 3) if isinstance(strict_horizon_rate, (int, float)) else None
        cal["strictHorizonRecentSupportFactor"] = round(strict_horizon_support_factor, 3)
        cal["strictHorizonRecentHiConfGuard"] = round(strict_horizon_hi_conf_guard, 3)
        cal["strictHorizonRecentRateFactor"] = round(strict_horizon_rate_factor, 3)
        cal["recentUniverseHealthFactor"] = round(recent_universe_factor, 3)
        cal["recentUniverseHealthMeta"] = recent_universe_meta
        cal["recentRuntimeTuningFactor"] = round(recent_runtime_factor, 3)
        cal["recentRuntimeTuningMeta"] = recent_runtime_meta
        cal["runtimeRegimeDriftFactor"] = round(runtime_regime_drift_factor, 3)
        cal["runtimeRegimeDriftMeta"] = runtime_regime_drift_meta
        cal["runtimeCoverageGapGuardFactor"] = round(runtime_coverage_gap_guard_factor, 3)
        cal["runtimeCoverageGapGuardMeta"] = runtime_coverage_gap_guard_meta
        cal["recentQualityCompositeFactor"] = round(recent_quality_composite_factor, 3)
        cal["recentQualityCompositeMeta"] = recent_quality_composite_meta
        cal["strictRecentOutcomeDriftFactor"] = round(strict_recent_drift_factor, 3)
        cal["strictRecentOutcomeDriftMeta"] = strict_recent_drift_meta
        cal["strictRecentOutcomeVolatilityFactor"] = round(strict_recent_volatility_factor, 3)
        cal["strictRecentOutcomeVolatilityMeta"] = strict_recent_volatility_meta
        cal["alertOnlyPressureFactor"] = round(alert_only_factor, 3)
        cal["alertOnlyPressureMeta"] = alert_only_meta
        cal["alertOnlyPressureDriftFactor"] = round(alert_only_drift_factor, 3)
        cal["alertOnlyPressureDriftMeta"] = alert_only_drift_meta
        if recent_cal and isinstance(recent_cal.get("strictBrierPenaltyFactor"), (int, float)):
            cal["recentStrictBrierPenaltyFactor"] = recent_cal.get("strictBrierPenaltyFactor")
            cal["recentStrictBrierPenaltyBrier"] = recent_cal.get("strictBrierPenaltyBrier")
        if recent_cal and isinstance(recent_cal.get("recentBrierDriftFactor"), (int, float)):
            cal["recentBrierDriftFactor"] = recent_cal.get("recentBrierDriftFactor")
            cal["recentBrierDrift"] = recent_cal.get("recentBrierDrift")
    return cal, norm


def load_universe_runtime_tuning(conn, lookback=36):
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT ts_utc, payload_json
            FROM heartbeat_runs
            ORDER BY id DESC
            LIMIT ?
            """,
            (lookback,),
        )
        rows = cur.fetchall()
    except sqlite3.OperationalError:
        # Backward compatibility for test/in-memory schemas that only store payload_json.
        cur.execute(
            """
            SELECT payload_json
            FROM heartbeat_runs
            ORDER BY id DESC
            LIMIT ?
            """,
            (lookback,),
        )
        rows = [(None, r[0]) for r in cur.fetchall()]
    if not rows:
        return {"batchCeiling": UNIVERSE_BATCH_CEILING_DEFAULT, "deepenCap": UNIVERSE_DAILY_DEEPEN_LIMIT, "coverageBias": {}, "timeoutRate": 0.0, "sampleRuns": 0, "minAttemptsPerBucket": UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED, "recommendedBucketMaxShare": UNIVERSE_BUCKET_MAX_SHARE_NORMAL}

    # Budget-aware tuning: prioritize runs from a similar scan-budget regime.
    # This prevents old strict-budget history from over-throttling after budget increases.
    current_budget = float(UNIVERSE_SCAN_TIME_BUDGET_SEC)
    parsed = []
    for ts_utc, raw in rows:
        try:
            payload = json.loads(raw)
            scan = payload.get("universeScan", {})
            row_budget = scan.get("scanBudgetSec")
            if not isinstance(row_budget, (int, float)):
                row_budget = current_budget
            parsed.append((ts_utc, payload, float(row_budget)))
        except Exception:
            continue

    budget_matched = [x for x in parsed if abs(x[2] - current_budget) / max(1e-9, current_budget) <= 0.20]
    budget_match_mode = "strict"
    if len(budget_matched) >= 10:
        selected = budget_matched
    else:
        # If strict budget match is thin (e.g., after budget changes), prefer a
        # moderately widened budget window before falling back to pure recency.
        near_budget = [x for x in parsed if abs(x[2] - current_budget) / max(1e-9, current_budget) <= 0.35]
        fallback_recent_limit = int(clamp(max(12, min(lookback, 24)), 10, max(10, lookback)))
        if len(near_budget) >= 8:
            selected = near_budget[:fallback_recent_limit]
            budget_match_mode = "widened"
        else:
            # Fallback should stay recency-biased so stale regimes do not dominate
            # timeout/coverage tuning when budget-matched history is thin.
            selected = parsed[:fallback_recent_limit]
            budget_match_mode = "recent-fallback"
    selected_payloads = [x[1] for x in selected]
    budget_match_ratio = (len(budget_matched) / len(parsed)) if parsed else 0.0

    runtime_history_quality_factor = 1.0
    if budget_match_mode == "recent-fallback":
        runtime_history_quality_factor *= (1.0 - RUNTIME_HISTORY_QUALITY_RECENT_FALLBACK_DAMP)
    elif budget_match_mode == "widened":
        runtime_history_quality_factor *= (1.0 - RUNTIME_HISTORY_QUALITY_WIDENED_DAMP)
    budget_match_support_factor = clamp(
        budget_match_ratio / RUNTIME_HISTORY_QUALITY_BUDGET_MATCH_MIN,
        RUNTIME_HISTORY_QUALITY_FLOOR,
        1.0,
    )
    runtime_history_quality_factor *= budget_match_support_factor

    timeout_hits = 0
    soft_stop_hits = 0
    batch_sizes = []
    attempted_counts = []
    processed_counts = []
    elapsed_ratios = []
    broad_coverage_hits = 0
    attempts = {k: 0.0 for k in UNIVERSE_BUCKETS.keys()}
    hits = {k: 0.0 for k in UNIVERSE_BUCKETS.keys()}
    starvation_hits = {k: 0 for k in UNIVERSE_BUCKETS.keys()}
    run_count = 0
    for payload in selected_payloads:
        try:
            scan = payload.get("universeScan", {})
            bucket_attempts = scan.get("bucketAttempts", {})
            bucket_hits = scan.get("bucketHits", {})
            if not bucket_attempts:
                continue
            run_count += 1
            if scan.get("timedOut") or scan.get("budgetHit"):
                timeout_hits += 1
            if scan.get("softBudgetStop"):
                soft_stop_hits += 1

            bs = scan.get("batchSize")
            at = scan.get("attempted")
            pr = scan.get("processed")
            if isinstance(bs, (int, float)) and bs > 0:
                batch_sizes.append(float(bs))
            if isinstance(at, (int, float)) and at >= 0:
                attempted_counts.append(float(at))
            if isinstance(pr, (int, float)) and pr >= 0:
                processed_counts.append(float(pr))

            elapsed = scan.get("elapsedSec")
            run_budget = scan.get("scanBudgetSec", current_budget)
            if isinstance(elapsed, (int, float)) and isinstance(run_budget, (int, float)) and run_budget > 0:
                elapsed_ratios.append(float(elapsed) / float(run_budget))

            if all((bucket_attempts.get(b, 0) or 0) >= 1 for b in UNIVERSE_BUCKETS.keys()):
                broad_coverage_hits += 1

            for b in UNIVERSE_BUCKETS.keys():
                b_attempts = float(bucket_attempts.get(b, 0) or 0)
                attempts[b] += b_attempts
                hits[b] += float(bucket_hits.get(b, 0) or 0)
                if b_attempts <= 0:
                    starvation_hits[b] += 1
        except Exception:
            continue

    if run_count <= 0:
        return {"batchCeiling": UNIVERSE_BATCH_CEILING_DEFAULT, "deepenCap": UNIVERSE_DAILY_DEEPEN_LIMIT, "coverageBias": {}, "timeoutRate": 0.0, "sampleRuns": 0, "minAttemptsPerBucket": UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED, "recommendedBucketMaxShare": UNIVERSE_BUCKET_MAX_SHARE_NORMAL}

    selected_ts = [x[0] for x in selected if x and x[0]]
    universe_symbol_total = sum(len(v) for v in UNIVERSE_BUCKETS.values())
    symbol_coverage_rate = 0.0
    recent_symbol_coverage_rate = None
    symbol_coverage_trend = None
    if selected_ts and universe_symbol_total > 0:
        ph = ",".join("?" for _ in selected_ts)
        try:
            cur.execute(
                f"""
                SELECT DISTINCT ticker
                FROM universe_signals
                WHERE run_ts_utc IN ({ph})
                  AND bucket LIKE 'sample:%'
                """,
                selected_ts,
            )
            covered = {r[0] for r in cur.fetchall() if r and r[0]}
            symbol_coverage_rate = len(covered) / float(universe_symbol_total)

            recent_ts = selected_ts[: min(12, len(selected_ts))]
            if recent_ts:
                ph_recent = ",".join("?" for _ in recent_ts)
                cur.execute(
                    f"""
                    SELECT DISTINCT ticker
                    FROM universe_signals
                    WHERE run_ts_utc IN ({ph_recent})
                      AND bucket LIKE 'sample:%'
                    """,
                    recent_ts,
                )
                recent_covered = {r[0] for r in cur.fetchall() if r and r[0]}
                recent_symbol_coverage_rate = len(recent_covered) / float(universe_symbol_total)
                symbol_coverage_trend = recent_symbol_coverage_rate - symbol_coverage_rate
        except Exception:
            symbol_coverage_rate = 0.0
            recent_symbol_coverage_rate = None
            symbol_coverage_trend = None

    # Symbol-level diversity per run (distinct sampled tickers / processed rows)
    # complements coverage totals to catch repetitive rotation before timeouts increase.
    avg_symbol_diversity_ratio = None
    recent_symbol_diversity_ratio = None
    symbol_diversity_trend = None
    if selected_ts:
        ph_div = ",".join("?" for _ in selected_ts)
        try:
            cur.execute(
                f"""
                SELECT run_ts_utc, COUNT(DISTINCT ticker)
                FROM universe_signals
                WHERE run_ts_utc IN ({ph_div})
                  AND bucket LIKE 'sample:%'
                GROUP BY run_ts_utc
                """,
                selected_ts,
            )
            sampled_counts = {r[0]: int(r[1] or 0) for r in cur.fetchall() if r and r[0]}
            run_diversity = []
            for ts_utc, payload, _ in selected:
                if not ts_utc:
                    continue
                scan = payload.get("universeScan", {})
                processed = scan.get("processed")
                sampled = sampled_counts.get(ts_utc, 0)
                if isinstance(processed, (int, float)) and processed > 0:
                    run_diversity.append(clamp(sampled / float(processed), 0.0, 1.0))
            if run_diversity:
                avg_symbol_diversity_ratio = statistics.fmean(run_diversity)
                recent_slice = run_diversity[: min(12, len(run_diversity))]
                if recent_slice:
                    recent_symbol_diversity_ratio = statistics.fmean(recent_slice)
                    symbol_diversity_trend = recent_symbol_diversity_ratio - avg_symbol_diversity_ratio
        except Exception:
            avg_symbol_diversity_ratio = None
            recent_symbol_diversity_ratio = None
            symbol_diversity_trend = None

    # Symbol concentration check: if a few names dominate sampled rows,
    # tighten allocation before timeout pressure appears.
    symbol_concentration = None
    recent_symbol_concentration = None
    symbol_concentration_trend = None
    if selected_ts:
        try:
            ph_all = ",".join("?" for _ in selected_ts)
            cur.execute(
                f"""
                SELECT ticker, COUNT(*)
                FROM universe_signals
                WHERE run_ts_utc IN ({ph_all})
                  AND bucket LIKE 'sample:%'
                GROUP BY ticker
                """,
                selected_ts,
            )
            all_counts = [int(r[1] or 0) for r in cur.fetchall() if r and r[1] is not None]
            all_total = sum(all_counts)
            if all_total > 0 and all_counts:
                symbol_concentration = max(all_counts) / float(all_total)

            recent_ts = selected_ts[: min(12, len(selected_ts))]
            if recent_ts:
                ph_recent = ",".join("?" for _ in recent_ts)
                cur.execute(
                    f"""
                    SELECT ticker, COUNT(*)
                    FROM universe_signals
                    WHERE run_ts_utc IN ({ph_recent})
                      AND bucket LIKE 'sample:%'
                    GROUP BY ticker
                    """,
                    recent_ts,
                )
                recent_counts = [int(r[1] or 0) for r in cur.fetchall() if r and r[1] is not None]
                recent_total = sum(recent_counts)
                if recent_total > 0 and recent_counts:
                    recent_symbol_concentration = max(recent_counts) / float(recent_total)
                    if isinstance(symbol_concentration, (int, float)):
                        symbol_concentration_trend = recent_symbol_concentration - symbol_concentration
        except Exception:
            symbol_concentration = None
            recent_symbol_concentration = None
            symbol_concentration_trend = None

    rotation_repeat_rate = None
    recent_rotation_repeat_rate = None
    rotation_repeat_trend = None
    if selected_ts:
        try:
            ph_rep = ",".join("?" for _ in selected_ts)
            cur.execute(
                f"""
                SELECT run_ts_utc, ticker
                FROM universe_signals
                WHERE run_ts_utc IN ({ph_rep})
                  AND bucket LIKE 'sample:%'
                """,
                selected_ts,
            )
            by_run = {}
            for ts_utc, ticker in cur.fetchall():
                if not ts_utc or not ticker:
                    continue
                by_run.setdefault(ts_utc, set()).add(ticker)

            overlaps = []
            ordered_ts = [ts for ts in selected_ts if ts in by_run]
            for i in range(len(ordered_ts) - 1):
                a = by_run.get(ordered_ts[i], set())
                b = by_run.get(ordered_ts[i + 1], set())
                union = a | b
                if not union:
                    continue
                overlaps.append(len(a & b) / float(len(union)))

            if overlaps:
                rotation_repeat_rate = statistics.fmean(overlaps)
                recent_n = min(8, len(overlaps))
                recent_slice = overlaps[:recent_n]
                recent_rotation_repeat_rate = statistics.fmean(recent_slice) if recent_slice else None
                if isinstance(recent_rotation_repeat_rate, (int, float)):
                    rotation_repeat_trend = recent_rotation_repeat_rate - rotation_repeat_rate
        except Exception:
            rotation_repeat_rate = None
            recent_rotation_repeat_rate = None
            rotation_repeat_trend = None

    timeout_rate = timeout_hits / run_count
    soft_stop_rate = soft_stop_hits / run_count

    # Expansion confidence from SQLite runtime history: avoid widening rotation too
    # aggressively when budget-matched evidence is still thin.
    expansion_sample_factor = clamp(run_count / 18.0, 0.55, 1.0)
    expansion_budget_factor = clamp(0.70 + (0.30 * budget_match_ratio), 0.70, 1.0)

    # Runtime-quality factor: broadening rotation should stay conservative when
    # timeout pressure is already elevated in SQLite history.
    expansion_runtime_factor = clamp(1.0 - max(0.0, timeout_rate - 0.08) * 1.25, 0.62, 1.0)

    expansion_confidence = clamp(
        expansion_sample_factor * expansion_budget_factor * expansion_runtime_factor * runtime_history_quality_factor,
        0.50,
        1.0,
    )

    # React faster when timeout pressure rises in the most recent slice of history.
    recent_window = min(10, run_count)
    recent_timeout_rate = 0.0
    recent_soft_stop_rate = None
    timeout_trend = 0.0
    timeout_trend_stressed = False
    recent_processed_ratio = None
    recent_attempted_coverage_ratio = None
    processed_ratio_trend = None
    attempted_coverage_trend = None
    processed_trend_stressed = False
    if recent_window >= 6:
        recent_payloads = selected_payloads[:recent_window]
        recent_timeout_hits = 0
        recent_soft_stop_hits = 0
        recent_processed_rows = []
        recent_attempted_rows = []
        for payload in recent_payloads:
            scan = payload.get("universeScan", {})
            if scan.get("timedOut") or scan.get("budgetHit"):
                recent_timeout_hits += 1
            if scan.get("softBudgetStop"):
                recent_soft_stop_hits += 1
            bs = scan.get("batchSize")
            at = scan.get("attempted")
            pr = scan.get("processed")
            if isinstance(bs, (int, float)) and bs > 0:
                if isinstance(pr, (int, float)) and pr >= 0:
                    recent_processed_rows.append(float(pr) / float(bs))
                if isinstance(at, (int, float)) and at >= 0:
                    recent_attempted_rows.append(float(at) / float(bs))
        recent_timeout_rate = recent_timeout_hits / recent_window
        recent_soft_stop_rate = recent_soft_stop_hits / recent_window
        timeout_trend = recent_timeout_rate - timeout_rate
        timeout_trend_stressed = (recent_timeout_rate >= 0.28 and timeout_trend >= 0.08)
        if recent_processed_rows:
            recent_processed_ratio = statistics.fmean(recent_processed_rows)
        if recent_attempted_rows:
            recent_attempted_coverage_ratio = statistics.fmean(recent_attempted_rows)

    # Trend-aware expansion damping: when recent timeout pressure is rising faster
    # than long-run history, keep coverage expansion confidence conservative so
    # broader rotation improvements do not reintroduce timeout regressions.
    recent_timeout_expansion_factor = 1.0
    if recent_window >= 6:
        timeout_pressure = max(0.0, recent_timeout_rate - 0.10)
        timeout_drift = max(0.0, timeout_trend)
        recent_timeout_expansion_factor = clamp(1.0 - (timeout_pressure * 0.90) - (timeout_drift * 0.80), 0.58, 1.0)

    run_support_factor = clamp(run_count / 18.0, RUNTIME_HISTORY_QUALITY_FLOOR, 1.0)
    if budget_match_mode != "strict":
        runtime_history_quality_factor *= run_support_factor
    if recent_window >= 6 and recent_timeout_rate >= 0.16 and timeout_trend >= 0.04:
        runtime_history_quality_factor *= 0.93
    runtime_history_quality_factor = clamp(runtime_history_quality_factor, RUNTIME_HISTORY_QUALITY_FLOOR, 1.0)

    if timeout_rate >= 0.35:
        ceiling = UNIVERSE_BATCH_CEILING_TIMEOUT_HEAVY
    elif timeout_rate >= 0.20:
        ceiling = UNIVERSE_BATCH_CEILING_TIMEOUT_MED
    else:
        ceiling = UNIVERSE_BATCH_CEILING_DEFAULT

    if timeout_rate >= 0.30:
        deepen_cap = max(1, UNIVERSE_DAILY_DEEPEN_LIMIT - 2)
    elif timeout_rate >= 0.18 or soft_stop_rate >= 0.55:
        deepen_cap = max(1, UNIVERSE_DAILY_DEEPEN_LIMIT - 1)
    else:
        deepen_cap = UNIVERSE_DAILY_DEEPEN_LIMIT

    if timeout_trend_stressed:
        ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
        deepen_cap = max(1, deepen_cap - 1)

    avg_batch = statistics.fmean(batch_sizes) if batch_sizes else 0.0
    avg_attempted = statistics.fmean(attempted_counts) if attempted_counts else 0.0
    avg_processed = statistics.fmean(processed_counts) if processed_counts else 0.0
    avg_elapsed_ratio = statistics.fmean(elapsed_ratios) if elapsed_ratios else None
    processed_ratio = (avg_processed / avg_batch) if avg_batch > 0 else 0.0
    attempted_coverage_ratio = (avg_attempted / avg_batch) if avg_batch > 0 else 0.0
    if isinstance(recent_processed_ratio, (int, float)):
        processed_ratio_trend = recent_processed_ratio - processed_ratio
        processed_trend_stressed = (recent_processed_ratio <= 0.62 and processed_ratio_trend <= -0.10)
    if isinstance(recent_attempted_coverage_ratio, (int, float)):
        attempted_coverage_trend = recent_attempted_coverage_ratio - attempted_coverage_ratio
    broad_coverage_rate = (broad_coverage_hits / run_count) if run_count > 0 else 0.0
    starvation_rates = {
        b: ((starvation_hits.get(b, 0) / run_count) if run_count > 0 else 0.0)
        for b in UNIVERSE_BUCKETS.keys()
    }
    avg_starvation_rate = statistics.fmean(starvation_rates.values()) if starvation_rates else 0.0

    breadth_ratios = []
    for payload in selected_payloads:
        try:
            scan = payload.get("universeScan", {})
            ba = scan.get("bucketAttempts", {}) or {}
            if not ba:
                continue
            active = sum(1 for b in UNIVERSE_BUCKETS.keys() if float(ba.get(b, 0) or 0) > 0)
            breadth_ratios.append(active / max(1, len(UNIVERSE_BUCKETS)))
        except Exception:
            continue
    avg_breadth_ratio = statistics.fmean(breadth_ratios) if breadth_ratios else 0.0

    # Effective breadth (normalized inverse-HHI on attempt shares) catches concentration
    # even when nominal bucket coverage looks acceptable.
    effective_breadth_ratios = []
    for payload in selected_payloads:
        try:
            scan = payload.get("universeScan", {})
            ba = scan.get("bucketAttempts", {}) or {}
            total_ba = sum(float(ba.get(b, 0) or 0) for b in UNIVERSE_BUCKETS.keys())
            if total_ba <= 0:
                continue
            shares = [(float(ba.get(b, 0) or 0) / total_ba) for b in UNIVERSE_BUCKETS.keys()]
            hhi = sum(s * s for s in shares)
            if hhi <= 0:
                continue
            eff = (1.0 / hhi) / max(1, len(UNIVERSE_BUCKETS))
            effective_breadth_ratios.append(eff)
        except Exception:
            continue
    avg_effective_breadth = statistics.fmean(effective_breadth_ratios) if effective_breadth_ratios else None

    # Recent starvation trend: if breadth dropped in the most recent slice,
    # pre-emptively trim batch/share before hard timeout pressure appears.
    recent_starvation_rate = None
    starvation_trend = None
    recent_breadth_ratio = None
    breadth_trend = None
    recent_effective_breadth = None
    effective_breadth_trend = None
    if recent_window >= 6:
        recent_payloads = selected_payloads[:recent_window]
        recent_starv_sum = 0.0
        recent_starv_n = 0
        for payload in recent_payloads:
            scan = payload.get("universeScan", {})
            ba = scan.get("bucketAttempts", {}) or {}
            if not ba:
                continue
            starv = sum(1 for b in UNIVERSE_BUCKETS.keys() if float(ba.get(b, 0) or 0) <= 0)
            recent_starv_sum += (starv / max(1, len(UNIVERSE_BUCKETS)))
            recent_starv_n += 1
        if recent_starv_n > 0:
            recent_starvation_rate = recent_starv_sum / recent_starv_n
            starvation_trend = recent_starvation_rate - avg_starvation_rate
        if breadth_ratios:
            recent_breadth = breadth_ratios[:recent_window]
            recent_breadth_ratio = statistics.fmean(recent_breadth) if recent_breadth else None
            if isinstance(recent_breadth_ratio, (int, float)):
                breadth_trend = recent_breadth_ratio - avg_breadth_ratio
        if effective_breadth_ratios:
            recent_eff = effective_breadth_ratios[:recent_window]
            recent_effective_breadth = statistics.fmean(recent_eff) if recent_eff else None
            if isinstance(recent_effective_breadth, (int, float)) and isinstance(avg_effective_breadth, (int, float)):
                effective_breadth_trend = recent_effective_breadth - avg_effective_breadth

    coverage_timeout_stress = False
    stress_score = 0
    if recent_window >= 6:
        if recent_timeout_rate >= 0.22:
            stress_score += 1
        if isinstance(recent_starvation_rate, (int, float)) and recent_starvation_rate >= 0.22:
            stress_score += 1
        if isinstance(recent_breadth_ratio, (int, float)) and recent_breadth_ratio <= 0.80:
            stress_score += 1
        if isinstance(recent_effective_breadth, (int, float)) and recent_effective_breadth <= 0.64:
            stress_score += 1
        if processed_trend_stressed:
            stress_score += 1
        if isinstance(recent_attempted_coverage_ratio, (int, float)) and recent_attempted_coverage_ratio <= 0.72:
            stress_score += 1
        coverage_timeout_stress = stress_score >= 2

    bucket_shares = []
    for payload in selected_payloads:
        try:
            scan = payload.get("universeScan", {})
            ba = scan.get("bucketAttempts", {}) or {}
            total_ba = sum(float(ba.get(b, 0) or 0) for b in UNIVERSE_BUCKETS.keys())
            if total_ba <= 0:
                continue
            bucket_shares.append(max((float(ba.get(b, 0) or 0) / total_ba) for b in UNIVERSE_BUCKETS.keys()))
        except Exception:
            continue
    max_bucket_share_avg = statistics.fmean(bucket_shares) if bucket_shares else 0.0
    recent_max_bucket_share_avg = None
    max_bucket_share_trend = None
    if bucket_shares and recent_window >= 6:
        recent_bucket_shares = bucket_shares[:recent_window]
        if recent_bucket_shares:
            recent_max_bucket_share_avg = statistics.fmean(recent_bucket_shares)
            max_bucket_share_trend = recent_max_bucket_share_avg - max_bucket_share_avg

    # Lower soft-stop threshold during timeout-heavy periods to preserve broader rotation
    # while avoiding hard budget breaches.
    soft_budget_util = UNIVERSE_SOFT_BUDGET_UTILIZATION
    recommended_bucket_max_share = UNIVERSE_BUCKET_MAX_SHARE_NORMAL
    if max_bucket_share_avg >= 0.54:
        recommended_bucket_max_share = 0.45
    elif max_bucket_share_avg >= 0.50:
        recommended_bucket_max_share = 0.47
    elif max_bucket_share_avg >= 0.46:
        recommended_bucket_max_share = 0.49
    elif timeout_rate <= 0.10 and broad_coverage_rate >= 0.80:
        recommended_bucket_max_share = 0.52

    if isinstance(recent_max_bucket_share_avg, (int, float)):
        # Recent bucket concentration trend is an early warning before hard timeouts.
        if recent_max_bucket_share_avg >= 0.58 or (
            isinstance(max_bucket_share_trend, (int, float)) and max_bucket_share_trend >= 0.06
        ):
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.43)
            soft_budget_util = min(soft_budget_util, 0.79)
        elif recent_max_bucket_share_avg >= 0.54:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.45)
            soft_budget_util = min(soft_budget_util, 0.82)

    # Rotation-repeat guard: if adjacent runs keep recycling the same symbols,
    # tighten concentration/share limits slightly so broader interleaving can recover.
    if isinstance(recent_rotation_repeat_rate, (int, float)):
        if recent_rotation_repeat_rate >= 0.74 or (
            isinstance(rotation_repeat_trend, (int, float)) and rotation_repeat_trend >= 0.08
        ):
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
            soft_budget_util = min(soft_budget_util, 0.81)
            deepen_cap = min(deepen_cap, max(1, UNIVERSE_DAILY_DEEPEN_LIMIT - 1))
        elif recent_rotation_repeat_rate >= 0.66:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.46)

    # If buckets are frequently skipped despite low timeout rate, tighten share caps
    # and stop slightly earlier once minimum breadth is achieved.
    if avg_starvation_rate >= 0.28:
        recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
    elif avg_starvation_rate >= 0.18:
        recommended_bucket_max_share = min(recommended_bucket_max_share, 0.46)

    if isinstance(recent_starvation_rate, (int, float)):
        if recent_starvation_rate >= 0.30 or (isinstance(starvation_trend, (int, float)) and starvation_trend >= 0.10):
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
        elif recent_starvation_rate >= 0.22:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.46)

    if timeout_rate >= 0.30:
        soft_budget_util = 0.76
    elif timeout_rate >= 0.18:
        soft_budget_util = 0.82
    elif timeout_rate <= 0.08 and broad_coverage_rate >= 0.70:
        soft_budget_util = 0.90

    if timeout_trend_stressed:
        soft_budget_util = min(soft_budget_util, 0.80)

    if processed_trend_stressed:
        # If recent processed coverage thins out even before timeout spikes,
        # stop earlier to preserve breadth and avoid hard-budget drift.
        soft_budget_util = min(soft_budget_util, 0.82)
        recommended_bucket_max_share = min(recommended_bucket_max_share, 0.46)

    if isinstance(recent_breadth_ratio, (int, float)):
        # If recent runs are touching fewer buckets, tighten share and stop earlier
        # before hard timeout rates spike.
        if recent_breadth_ratio <= 0.72 or (isinstance(breadth_trend, (int, float)) and breadth_trend <= -0.12):
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
            soft_budget_util = min(soft_budget_util, 0.80)
        elif recent_breadth_ratio <= 0.80:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.46)
            soft_budget_util = min(soft_budget_util, 0.83)

    if isinstance(recent_effective_breadth, (int, float)):
        # Concentration-aware guardrail: if attempts cluster in one bucket,
        # tighten share and finish a bit earlier to keep rotation broad.
        if recent_effective_breadth <= 0.58 or (isinstance(effective_breadth_trend, (int, float)) and effective_breadth_trend <= -0.12):
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.43)
            soft_budget_util = min(soft_budget_util, 0.79)
        elif recent_effective_breadth <= 0.66:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.45)
            soft_budget_util = min(soft_budget_util, 0.82)

    if isinstance(recent_symbol_diversity_ratio, (int, float)):
        # If per-run sampled symbols repeat too much, rebalance sooner to keep
        # broader rotating coverage while preserving timeout headroom.
        if recent_symbol_diversity_ratio <= 0.70 or (isinstance(symbol_diversity_trend, (int, float)) and symbol_diversity_trend <= -0.10):
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
            soft_budget_util = min(soft_budget_util, 0.80)
        elif recent_symbol_diversity_ratio <= 0.78:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.46)
            soft_budget_util = min(soft_budget_util, 0.83)

    if isinstance(recent_symbol_concentration, (int, float)):
        # If recent rotation is overly concentrated in a few symbols, bias toward broader scans.
        if recent_symbol_concentration >= 0.20 or (
            isinstance(symbol_concentration_trend, (int, float)) and symbol_concentration_trend >= 0.05
        ):
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.43)
            soft_budget_util = min(soft_budget_util, 0.79)
        elif recent_symbol_concentration >= 0.16:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.45)
            soft_budget_util = min(soft_budget_util, 0.82)

    if coverage_timeout_stress:
        # Combined timeout + breadth stress: shrink moderately and preserve rotation quality.
        ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
        deepen_cap = max(1, min(deepen_cap, UNIVERSE_DAILY_DEEPEN_LIMIT - 1))
        recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
        soft_budget_util = min(soft_budget_util, 0.79)

    if avg_starvation_rate >= 0.28:
        soft_budget_util = min(soft_budget_util, 0.80)
    elif avg_starvation_rate >= 0.18:
        soft_budget_util = min(soft_budget_util, 0.84)

    target = avg_batch if avg_batch > 0 else UNIVERSE_BATCH_MIN_NORMAL
    if timeout_rate >= 0.30:
        timeout_safe = max(UNIVERSE_BATCH_MIN_STRESSED, avg_attempted if avg_attempted > 0 else target - 1)
        target = min(target, timeout_safe)
    elif timeout_rate >= 0.18:
        timeout_safe = max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted + 0.5) if avg_attempted > 0 else target)
        target = min(target, timeout_safe)
    elif timeout_rate <= 0.10 and broad_coverage_rate >= 0.75 and processed_ratio >= 0.78:
        target = target + 1

    # Early friction guard: if recent symbol rotation is weakening while throughput
    # is soft, trim expansion pressure before hard timeout rates rise.
    rotation_friction_guard = (
        isinstance(recent_symbol_coverage_rate, (int, float))
        and isinstance(symbol_coverage_trend, (int, float))
        and recent_symbol_coverage_rate < 0.70
        and symbol_coverage_trend <= -0.04
        and (
            (isinstance(recent_processed_ratio, (int, float)) and recent_processed_ratio < 0.70)
            or (isinstance(recent_soft_stop_rate, (int, float)) and recent_soft_stop_rate >= 0.62)
        )
    )
    if rotation_friction_guard:
        ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
        soften_target = avg_attempted if avg_attempted > 0 else target
        target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, soften_target))
        recommended_bucket_max_share = min(recommended_bucket_max_share, 0.45)
        soft_budget_util = min(soft_budget_util, 0.82)

    # Broader rotating universe coverage recovery (symbol-level, not just bucket-level).
    coverage_expansion_ok = coverage_expansion_allowed(
        timeout_rate=timeout_rate,
        broad_coverage_rate=broad_coverage_rate,
        avg_elapsed_ratio=avg_elapsed_ratio,
        timeout_trend_stressed=timeout_trend_stressed,
        soft_stop_rate=soft_stop_rate,
        recent_timeout_rate=recent_timeout_rate,
        processed_ratio=processed_ratio,
        recent_soft_stop_rate=recent_soft_stop_rate,
        recent_effective_breadth=recent_effective_breadth,
        recent_symbol_concentration=recent_symbol_concentration,
        symbol_concentration_trend=symbol_concentration_trend,
        recent_symbol_diversity=recent_symbol_diversity_ratio,
        symbol_diversity_trend=symbol_diversity_trend,
        recent_bucket_share=recent_max_bucket_share_avg,
        bucket_share_trend=max_bucket_share_trend,
        symbol_coverage_trend=symbol_coverage_trend,
    )
    if symbol_coverage_rate > 0 and coverage_expansion_ok:
        expansion_steps = 0
        if symbol_coverage_rate <= 0.78:
            expansion_steps += 1
        if isinstance(recent_symbol_coverage_rate, (int, float)) and recent_symbol_coverage_rate <= 0.74:
            expansion_steps += 1

        # If runtime remains healthy but symbol rotation is still stale, allow one
        # extra slot so interleaving can touch new names without loosening timeout guardrails.
        if (
            symbol_coverage_rate <= 0.66
            and processed_ratio >= 0.74
            and (recent_symbol_diversity_ratio is None or recent_symbol_diversity_ratio >= 0.80)
            and (recent_symbol_concentration is None or recent_symbol_concentration <= 0.18)
            and (recent_processed_ratio is None or recent_processed_ratio >= 0.70)
        ):
            expansion_steps += 1

        # Expansion should scale with runtime headroom. This keeps broader symbol
        # rotation gains while reducing timeout regressions when budget is tightening.
        expansion_cap = 2
        if (
            (isinstance(avg_elapsed_ratio, (int, float)) and avg_elapsed_ratio >= 0.84)
            or (isinstance(recent_timeout_rate, (int, float)) and recent_timeout_rate >= 0.14)
            or (isinstance(recent_processed_ratio, (int, float)) and recent_processed_ratio < 0.66)
            or (isinstance(recent_soft_stop_rate, (int, float)) and recent_soft_stop_rate >= 0.68)
            or coverage_timeout_stress
        ):
            expansion_cap = 1
        if (
            (isinstance(avg_elapsed_ratio, (int, float)) and avg_elapsed_ratio >= 0.90)
            or (isinstance(recent_timeout_rate, (int, float)) and recent_timeout_rate >= 0.20)
            or (isinstance(recent_processed_ratio, (int, float)) and recent_processed_ratio < 0.58)
            or (isinstance(recent_soft_stop_rate, (int, float)) and recent_soft_stop_rate >= 0.76)
        ):
            expansion_cap = 0

        # Concentration early-warning guardrail: avoid adding coverage slots when
        # recent rotation is still clustering in one bucket or symbol set.
        bucket_share_guard_threshold = 0.52
        # Healthy low-timeout recovery: allow one notch more bucket concentration before
        # blocking expansion when throughput/headroom remains strong.
        if (
            isinstance(recent_timeout_rate, (int, float))
            and recent_timeout_rate <= 0.06
            and (not isinstance(recent_processed_ratio, (int, float)) or recent_processed_ratio >= 0.72)
            and (not isinstance(recent_soft_stop_rate, (int, float)) or recent_soft_stop_rate <= 0.62)
            and (not isinstance(symbol_diversity_trend, (int, float)) or symbol_diversity_trend >= 0.03)
        ):
            bucket_share_guard_threshold = 0.55

        concentration_guard = (
            (isinstance(recent_max_bucket_share_avg, (int, float)) and recent_max_bucket_share_avg >= bucket_share_guard_threshold)
            or (isinstance(recent_symbol_diversity_ratio, (int, float)) and recent_symbol_diversity_ratio <= 0.76)
            or (isinstance(symbol_diversity_trend, (int, float)) and symbol_diversity_trend <= -0.08)
        )
        imbalance_guard = (
            isinstance(recent_max_bucket_share_avg, (int, float))
            and recent_max_bucket_share_avg >= 0.56
            and (
                (isinstance(recent_processed_ratio, (int, float)) and recent_processed_ratio < 0.68)
                or (isinstance(processed_ratio_trend, (int, float)) and processed_ratio_trend <= -0.08)
                or (isinstance(recent_timeout_rate, (int, float)) and recent_timeout_rate >= 0.10)
            )
        )
        if concentration_guard or imbalance_guard:
            expansion_cap = 0

        # Recovery carve-out: allow one cautious expansion slot when concentration
        # warnings are improving and runtime headroom is clearly healthy.
        if (
            concentration_guard
            and expansion_cap == 0
            and isinstance(recent_symbol_diversity_ratio, (int, float))
            and recent_symbol_diversity_ratio >= 0.74
            and isinstance(symbol_diversity_trend, (int, float))
            and symbol_diversity_trend >= 0.05
            and (not isinstance(recent_max_bucket_share_avg, (int, float)) or recent_max_bucket_share_avg <= 0.54)
            and isinstance(recent_effective_breadth, (int, float))
            and recent_effective_breadth >= 0.62
            and (not isinstance(effective_breadth_trend, (int, float)) or effective_breadth_trend >= 0.03)
            and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.06)
            and (not isinstance(avg_elapsed_ratio, (int, float)) or avg_elapsed_ratio <= 0.74)
            and (not isinstance(recent_soft_stop_rate, (int, float)) or recent_soft_stop_rate <= 0.62)
            and (not isinstance(recent_processed_ratio, (int, float)) or recent_processed_ratio >= 0.72)
        ):
            expansion_cap = 1

        # Breadth-starvation stress guard: avoid expansion when recent runs are already
        # skipping buckets and shrinking breadth, even before hard timeouts spike.
        if (
            isinstance(recent_starvation_rate, (int, float))
            and recent_starvation_rate >= 0.22
            and isinstance(recent_breadth_ratio, (int, float))
            and recent_breadth_ratio <= 0.85
        ):
            expansion_cap = 0

        # Recovery override: when timeout pressure is very low and symbol diversity
        # is improving, allow a single expansion step for coverage catch-up.
        if (
            expansion_cap == 0
            and (not imbalance_guard)
            and isinstance(recent_symbol_diversity_ratio, (int, float))
            and recent_symbol_diversity_ratio <= 0.76
            and isinstance(symbol_diversity_trend, (int, float))
            and symbol_diversity_trend >= 0.04
            and isinstance(recent_symbol_coverage_rate, (int, float))
            and recent_symbol_coverage_rate < 0.72
            and isinstance(recent_timeout_rate, (int, float))
            and recent_timeout_rate <= 0.06
            and (not isinstance(avg_elapsed_ratio, (int, float)) or avg_elapsed_ratio <= 0.74)
            and (not isinstance(recent_processed_ratio, (int, float)) or recent_processed_ratio >= 0.72)
            and (not isinstance(recent_soft_stop_rate, (int, float)) or recent_soft_stop_rate <= 0.62)
            and (not isinstance(processed_ratio_trend, (int, float)) or processed_ratio_trend >= -0.06)
            and (not isinstance(recent_max_bucket_share_avg, (int, float)) or recent_max_bucket_share_avg <= 0.50)
        ):
            expansion_cap = 1

        # When budget matching falls back to sparse/recent history, keep expansion
        # conservative so broader coverage improvements do not reintroduce timeouts.
        if budget_match_mode != "strict" and run_count < 14:
            expansion_cap = min(expansion_cap, 1)
        if budget_match_mode == "recent-fallback" and (
            (isinstance(recent_timeout_rate, (int, float)) and recent_timeout_rate >= 0.12)
            or (isinstance(avg_elapsed_ratio, (int, float)) and avg_elapsed_ratio >= 0.80)
        ):
            expansion_cap = 0

        # If recent symbol coverage is stagnant/declining while runtime is near budget,
        # skip expansion to avoid timeout regressions from broadening too aggressively.
        if (
            isinstance(recent_symbol_coverage_rate, (int, float))
            and isinstance(symbol_coverage_rate, (int, float))
            and recent_symbol_coverage_rate <= (symbol_coverage_rate + 0.01)
            and (
                (isinstance(avg_elapsed_ratio, (int, float)) and avg_elapsed_ratio >= 0.78)
                or (isinstance(recent_processed_ratio, (int, float)) and recent_processed_ratio < 0.70)
                or (isinstance(recent_timeout_rate, (int, float)) and recent_timeout_rate >= 0.10)
            )
        ):
            expansion_cap = 0

        target = target + min(expansion_steps, expansion_cap)

    # If soft-budget exits are frequent and processing ratio is weak, trim target modestly
    # to preserve broad rotation without hitting hard budget edges.
    if soft_stop_rate >= 0.60 and processed_ratio < 0.68:
        target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, avg_attempted if avg_attempted > 0 else target - 1))

    if processed_trend_stressed:
        target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.5) if avg_attempted > 0 else target - 1))

    # If one bucket dominates attempts too often, keep batch modest to preserve interleaved breadth.
    if max_bucket_share_avg >= 0.54 and timeout_rate >= 0.16:
        target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, avg_attempted if avg_attempted > 0 else target - 1))

    if isinstance(recent_max_bucket_share_avg, (int, float)):
        if recent_max_bucket_share_avg >= 0.58 or (
            isinstance(max_bucket_share_trend, (int, float)) and max_bucket_share_trend >= 0.06
        ):
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.8) if avg_attempted > 0 else target - 1))
            ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
        elif recent_max_bucket_share_avg >= 0.54:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.4) if avg_attempted > 0 else target - 1))

    # Even without hard timeouts, repeated bucket starvation means breadth is not landing in time.
    if avg_starvation_rate >= 0.25:
        target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, avg_attempted if avg_attempted > 0 else target - 1))

    if isinstance(recent_starvation_rate, (int, float)):
        if recent_starvation_rate >= 0.30 or (isinstance(starvation_trend, (int, float)) and starvation_trend >= 0.10):
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.5) if avg_attempted > 0 else target - 1))
        elif recent_starvation_rate >= 0.22:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, avg_attempted if avg_attempted > 0 else target - 1))

    if isinstance(recent_breadth_ratio, (int, float)):
        if recent_breadth_ratio <= 0.72 or (isinstance(breadth_trend, (int, float)) and breadth_trend <= -0.12):
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.8) if avg_attempted > 0 else target - 1))
            ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
            deepen_cap = max(1, min(deepen_cap, UNIVERSE_DAILY_DEEPEN_LIMIT - 1))
        elif recent_breadth_ratio <= 0.80:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.4) if avg_attempted > 0 else target - 1))

    if isinstance(recent_effective_breadth, (int, float)):
        if recent_effective_breadth <= 0.58 or (isinstance(effective_breadth_trend, (int, float)) and effective_breadth_trend <= -0.12):
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 1.0) if avg_attempted > 0 else target - 1))
            ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
            deepen_cap = max(1, min(deepen_cap, UNIVERSE_DAILY_DEEPEN_LIMIT - 1))
        elif recent_effective_breadth <= 0.66:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.5) if avg_attempted > 0 else target - 1))

    if isinstance(recent_symbol_diversity_ratio, (int, float)):
        if recent_symbol_diversity_ratio <= 0.70 or (isinstance(symbol_diversity_trend, (int, float)) and symbol_diversity_trend <= -0.10):
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.7) if avg_attempted > 0 else target - 1))
            ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
        elif recent_symbol_diversity_ratio <= 0.78:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.3) if avg_attempted > 0 else target - 1))

    if isinstance(recent_symbol_concentration, (int, float)):
        if recent_symbol_concentration >= 0.20 or (
            isinstance(symbol_concentration_trend, (int, float)) and symbol_concentration_trend >= 0.05
        ):
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.8) if avg_attempted > 0 else target - 1))
            ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
        elif recent_symbol_concentration >= 0.16:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.4) if avg_attempted > 0 else target - 1))

    # Expansion confidence should also reflect rotation quality in recent SQLite history.
    if isinstance(avg_elapsed_ratio, (int, float)):
        elapsed_expansion_factor = clamp(1.0 - max(0.0, float(avg_elapsed_ratio) - 0.80) * 1.35, 0.72, 1.0)
        expansion_runtime_factor *= elapsed_expansion_factor
        expansion_confidence *= elapsed_expansion_factor
    if isinstance(recent_symbol_concentration, (int, float)):
        concentration_expansion_factor = clamp(1.0 - max(0.0, float(recent_symbol_concentration) - 0.17) * 2.0, 0.74, 1.0)
        expansion_runtime_factor *= concentration_expansion_factor
        expansion_confidence *= concentration_expansion_factor
    if isinstance(recent_symbol_diversity_ratio, (int, float)):
        diversity_expansion_factor = clamp(0.86 + (float(recent_symbol_diversity_ratio) * 0.20), 0.78, 1.0)
        expansion_runtime_factor *= diversity_expansion_factor
        expansion_confidence *= diversity_expansion_factor
    if isinstance(recent_processed_ratio, (int, float)):
        # Throughput quality guardrail: if recent runs process only a small share of
        # attempted symbols, keep expansion confidence conservative to reduce timeout risk.
        processed_expansion_factor = clamp(0.72 + (float(recent_processed_ratio) * 0.35), 0.72, 1.0)
        expansion_runtime_factor *= processed_expansion_factor
        expansion_confidence *= processed_expansion_factor
    if isinstance(recent_timeout_expansion_factor, (int, float)) and recent_timeout_expansion_factor < 0.999:
        expansion_runtime_factor *= recent_timeout_expansion_factor
        expansion_confidence *= recent_timeout_expansion_factor

    # Trend-aware rotation guard: if symbol coverage is slipping, keep expansion
    # conservative even when absolute timeout rate still looks healthy.
    symbol_coverage_trend_expansion_factor = 1.0
    if isinstance(symbol_coverage_trend, (int, float)):
        if symbol_coverage_trend <= -0.08:
            symbol_coverage_trend_expansion_factor = 0.74
        elif symbol_coverage_trend <= -0.04:
            symbol_coverage_trend_expansion_factor = 0.86
    expansion_runtime_factor *= symbol_coverage_trend_expansion_factor
    expansion_confidence *= symbol_coverage_trend_expansion_factor

    # Healthy headroom recovery: when recent runtime is calm and broad enough,
    # slightly loosen expansion confidence so rotation coverage can improve
    # without waiting for perfect long-run history.
    if (
        isinstance(recent_timeout_rate, (int, float))
        and recent_timeout_rate <= 0.04
        and (not isinstance(recent_soft_stop_rate, (int, float)) or recent_soft_stop_rate <= 0.54)
        and (not isinstance(recent_processed_ratio, (int, float)) or recent_processed_ratio >= 0.76)
        and (not isinstance(recent_effective_breadth, (int, float)) or recent_effective_breadth >= 0.66)
    ):
        expansion_runtime_factor = clamp(expansion_runtime_factor * 1.03, 0.62, 1.0)
        expansion_confidence = clamp(expansion_confidence * 1.03, 0.50, 1.0)

    expansion_confidence = clamp(expansion_confidence, 0.50, 1.0)

    # Coverage-first recovery: if recent symbol-level rotation is slipping, trim throughput
    # before timeout rates spike so breadth can recover without hard budget failures.
    symbol_rotation_soft_stress = False
    symbol_rotation_recovery_override = False
    if isinstance(recent_symbol_coverage_rate, (int, float)):
        severe_low_coverage = recent_symbol_coverage_rate <= 0.62
        deteriorating_coverage = isinstance(symbol_coverage_trend, (int, float)) and symbol_coverage_trend <= -0.08
        # If the latest slice already recovered diversity/breadth with low timeout
        # pressure, avoid forcing stress mode from lagging global-vs-recent coverage drift.
        symbol_rotation_recovery_override = (
            isinstance(recent_symbol_diversity_ratio, (int, float))
            and recent_symbol_diversity_ratio >= 0.92
            and isinstance(recent_effective_breadth, (int, float))
            and recent_effective_breadth >= 0.88
            and isinstance(recent_timeout_rate, (int, float))
            and recent_timeout_rate <= 0.10
            and (not isinstance(recent_processed_ratio, (int, float)) or recent_processed_ratio >= 0.78)
        )
        if (severe_low_coverage or deteriorating_coverage) and not symbol_rotation_recovery_override:
            symbol_rotation_soft_stress = True
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
            soft_budget_util = min(soft_budget_util, 0.81)
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.5) if avg_attempted > 0 else target - 1))
            ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
            # Keep per-bucket floors lighter so each run can rotate more names.
            min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED

    if timeout_trend_stressed:
        # Trend-aware trim keeps rotation stable when recent timeout pressure accelerates.
        trend_safe = max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.5) if avg_attempted > 0 else target - 1)
        target = min(target, trend_safe)

    if coverage_timeout_stress:
        stress_safe = max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 1.0) if avg_attempted > 0 else target - 1)
        target = min(target, stress_safe)

    # Elapsed-budget ratio is a direct timeout precursor; trim before hard timeouts rise.
    if isinstance(avg_elapsed_ratio, (int, float)):
        if avg_elapsed_ratio >= 0.92:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, avg_attempted if avg_attempted > 0 else target - 1))
        elif avg_elapsed_ratio <= 0.68 and timeout_rate <= 0.10 and processed_ratio >= 0.74 and broad_coverage_rate >= 0.70:
            target = target + 1

    fallback_thin_guard = False
    recommended_batch_size = int(clamp(round(target), UNIVERSE_BATCH_MIN_STRESSED, ceiling))
    if timeout_rate <= 0.12 and broad_coverage_rate >= 0.80 and expansion_confidence >= 0.62:
        recommended_batch_size = max(recommended_batch_size, min(ceiling, UNIVERSE_BATCH_ANTI_SHRINK_FLOOR))

    if budget_match_mode != "strict" and runtime_history_quality_factor < 0.94:
        # Sparse/weakly matched SQLite runtime history should not drive aggressive
        # broad-universe expansion; keep batch close to realized attempted throughput.
        conservative_target = avg_attempted + (0.45 if runtime_history_quality_factor >= 0.88 else 0.20)
        recommended_batch_size = min(
            recommended_batch_size,
            max(UNIVERSE_BATCH_MIN_STRESSED, int(round(conservative_target)) if avg_attempted > 0 else recommended_batch_size),
        )

    if budget_match_mode == "recent-fallback" and run_count < RUNTIME_FALLBACK_THIN_SAMPLE_RUNS:
        # Thin fallback samples can look temporarily healthy but are fragile; keep
        # rotation recovery conservative until more budget-matched evidence accumulates.
        fallback_timeout_or_budget_risk = (
            (isinstance(recent_timeout_rate, (int, float)) and recent_timeout_rate >= RUNTIME_FALLBACK_TIMEOUT_CAUTION)
            or (isinstance(avg_elapsed_ratio, (int, float)) and avg_elapsed_ratio >= 0.76)
            or (isinstance(recent_soft_stop_rate, (int, float)) and recent_soft_stop_rate >= 0.62)
        )
        fallback_rotation_risk = (
            (isinstance(recent_symbol_diversity_ratio, (int, float)) and recent_symbol_diversity_ratio <= 0.76)
            or (isinstance(recent_symbol_coverage_rate, (int, float)) and recent_symbol_coverage_rate <= 0.74)
            or (isinstance(recent_effective_breadth, (int, float)) and recent_effective_breadth <= 0.62)
        )
        if fallback_timeout_or_budget_risk or fallback_rotation_risk:
            ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
            recommended_batch_size = min(
                recommended_batch_size,
                max(UNIVERSE_BATCH_MIN_STRESSED, int(round((avg_attempted - 0.4) if avg_attempted > 0 else (target - 1)))),
            )
            deepen_cap = max(1, min(deepen_cap, UNIVERSE_DAILY_DEEPEN_LIMIT - 1))
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.45)
            soft_budget_util = min(soft_budget_util, 0.82)
            fallback_thin_guard = True

    # Healthy-runtime expansion: widen rotating coverage by one slot only when
    # timeout pressure, concentration, and bucket imbalance are all controlled.
    if (
        expansion_confidence >= 0.70
        and timeout_rate <= 0.06
        and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.08)
        and broad_coverage_rate >= 0.74
        and processed_ratio >= 0.74
        and (not isinstance(recent_symbol_concentration, (int, float)) or recent_symbol_concentration <= 0.16)
        and (not isinstance(avg_elapsed_ratio, (int, float)) or avg_elapsed_ratio <= 0.78)
        and (not isinstance(recent_symbol_diversity_ratio, (int, float)) or recent_symbol_diversity_ratio >= 0.80)
        and (not isinstance(recent_effective_breadth, (int, float)) or recent_effective_breadth >= 0.64)
        and (not isinstance(recent_soft_stop_rate, (int, float)) or recent_soft_stop_rate <= 0.62)
        and (not isinstance(processed_ratio_trend, (int, float)) or processed_ratio_trend >= -0.06)
    ):
        recommended_batch_size = min(ceiling, max(recommended_batch_size, int(round(avg_attempted + 1.0)) if avg_attempted > 0 else recommended_batch_size + 1))

    # After budget increases (e.g. 3.6s+), allow moderate throughput recovery
    # when matched-budget history shows broad and reliable coverage.
    if (
        expansion_confidence >= 0.74
        and current_budget >= 3.6
        and broad_coverage_rate >= 0.80
        and avg_attempted >= 5.5
        and processed_ratio >= 0.55
        and (not isinstance(recent_symbol_diversity_ratio, (int, float)) or recent_symbol_diversity_ratio >= 0.78)
        and (not isinstance(recent_soft_stop_rate, (int, float)) or recent_soft_stop_rate <= 0.66)
        and (not isinstance(recent_effective_breadth, (int, float)) or recent_effective_breadth >= 0.62)
    ):
        coverage_floor = 7
        if (
            isinstance(symbol_coverage_rate, (int, float))
            and symbol_coverage_rate < 0.84
            and timeout_rate <= 0.08
            and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.10)
            and (not isinstance(avg_elapsed_ratio, (int, float)) or avg_elapsed_ratio <= 0.74)
            and processed_ratio >= 0.70
            and (not isinstance(recent_processed_ratio, (int, float)) or recent_processed_ratio >= 0.70)
            and (not isinstance(processed_ratio_trend, (int, float)) or processed_ratio_trend >= -0.06)
            and (not isinstance(recent_symbol_diversity_ratio, (int, float)) or recent_symbol_diversity_ratio >= 0.80)
            and (not isinstance(recent_symbol_concentration, (int, float)) or recent_symbol_concentration <= 0.18)
        ):
            # Mild expansion step for symbol coverage catch-up only in low-timeout regimes.
            coverage_floor = 8
        recommended_batch_size = max(recommended_batch_size, min(ceiling, coverage_floor))
        deepen_cap = max(deepen_cap, 3)

    # Coverage-recovery mode: when symbol rotation stalls but timeout pressure stays low,
    # prioritize breadth safely by trimming deepens and tightening share/soft-stop guardrails.
    if (
        isinstance(recent_symbol_coverage_rate, (int, float))
        and recent_symbol_coverage_rate <= 0.72
        and recent_symbol_coverage_rate <= (symbol_coverage_rate + 0.01)
        and timeout_rate <= 0.08
        and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.10)
        and (not isinstance(avg_elapsed_ratio, (int, float)) or avg_elapsed_ratio <= 0.74)
        and processed_ratio >= 0.70
    ):
        coverage_floor = 7
        # When global symbol coverage is still lagging but runtime remains healthy,
        # keep one extra slot so interleaving can rotate into previously unseen names
        # without loosening timeout guardrails.
        if (
            isinstance(symbol_coverage_rate, (int, float))
            and symbol_coverage_rate < 0.78
            and (not isinstance(recent_symbol_diversity_ratio, (int, float)) or recent_symbol_diversity_ratio >= 0.80)
            and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.08)
        ):
            coverage_floor = 8
        recommended_batch_size = max(recommended_batch_size, min(ceiling, max(coverage_floor, int(round(avg_attempted)))))
        deepen_cap = min(deepen_cap, max(1, UNIVERSE_DAILY_DEEPEN_LIMIT - 1))
        recommended_bucket_max_share = min(recommended_bucket_max_share, 0.45)
        soft_budget_util = min(soft_budget_util, 0.82)

        # Healthy-runtime broadening carve-out: if timeout pressure is very low and
        # recent rotation diversity is improving, allow one extra slot to accelerate
        # symbol coverage recovery without relaxing timeout guardrails.
        if (
            ceiling >= 9
            and timeout_rate <= 0.06
            and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.08)
            and (not isinstance(avg_elapsed_ratio, (int, float)) or avg_elapsed_ratio <= 0.68)
            and processed_ratio >= 0.74
            and (not isinstance(recent_processed_ratio, (int, float)) or recent_processed_ratio >= 0.72)
            and isinstance(symbol_coverage_rate, (int, float)) and symbol_coverage_rate < 0.72
            and (not isinstance(recent_symbol_coverage_rate, (int, float)) or recent_symbol_coverage_rate <= 0.70)
            and (not isinstance(recent_symbol_diversity_ratio, (int, float)) or recent_symbol_diversity_ratio >= 0.82)
            and (not isinstance(symbol_diversity_trend, (int, float)) or symbol_diversity_trend >= 0.02)
            and (not isinstance(recent_effective_breadth, (int, float)) or recent_effective_breadth >= 0.66)
        ):
            recommended_batch_size = max(recommended_batch_size, min(ceiling, 9))
            deepen_cap = min(deepen_cap, max(1, UNIVERSE_DAILY_DEEPEN_LIMIT - 2))
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
            soft_budget_util = min(soft_budget_util, 0.81)

    min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED
    if timeout_rate <= 0.10 and broad_coverage_rate >= 0.75 and processed_ratio >= 0.72:
        min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_NORMAL
    if fallback_thin_guard:
        min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED

    # If symbol-level rotation is lagging, keep per-bucket floors lighter so each run
    # can touch more unique tickers without expanding timeout risk.
    if symbol_coverage_rate > 0 and symbol_coverage_rate < 0.86:
        min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED
    if isinstance(recent_symbol_diversity_ratio, (int, float)) and recent_symbol_diversity_ratio < 0.80:
        min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED
    if symbol_rotation_soft_stress:
        min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED

    # Bucket-level symbol rotation health from SQLite sample history.
    # This complements attempt-share bias so under-rotated buckets can recover coverage
    # without waiting for timeout pressure.
    bucket_symbol_universe = {b: set(members.keys()) for b, members in UNIVERSE_BUCKETS.items()}
    bucket_symbol_coverage = {b: 0.0 for b in UNIVERSE_BUCKETS.keys()}
    recent_bucket_symbol_coverage = {b: 0.0 for b in UNIVERSE_BUCKETS.keys()}
    if selected_ts:
        try:
            ph_cov = ",".join("?" for _ in selected_ts)
            cur.execute(
                f"""
                SELECT ticker, COUNT(DISTINCT run_ts_utc)
                FROM universe_signals
                WHERE run_ts_utc IN ({ph_cov})
                  AND bucket LIKE 'sample:%'
                GROUP BY ticker
                """,
                selected_ts,
            )
            all_seen = {b: set() for b in UNIVERSE_BUCKETS.keys()}
            for ticker, _ in cur.fetchall():
                for b, members in UNIVERSE_BUCKETS.items():
                    if ticker in members:
                        all_seen[b].add(ticker)
                        break
            for b in UNIVERSE_BUCKETS.keys():
                denom = max(1, len(bucket_symbol_universe[b]))
                bucket_symbol_coverage[b] = len(all_seen[b]) / float(denom)

            recent_ts_cov = selected_ts[: min(12, len(selected_ts))]
            if recent_ts_cov:
                ph_recent_cov = ",".join("?" for _ in recent_ts_cov)
                cur.execute(
                    f"""
                    SELECT ticker, COUNT(DISTINCT run_ts_utc)
                    FROM universe_signals
                    WHERE run_ts_utc IN ({ph_recent_cov})
                      AND bucket LIKE 'sample:%'
                    GROUP BY ticker
                    """,
                    recent_ts_cov,
                )
                recent_seen = {b: set() for b in UNIVERSE_BUCKETS.keys()}
                for ticker, _ in cur.fetchall():
                    for b, members in UNIVERSE_BUCKETS.items():
                        if ticker in members:
                            recent_seen[b].add(ticker)
                            break
                for b in UNIVERSE_BUCKETS.keys():
                    denom = max(1, len(bucket_symbol_universe[b]))
                    recent_bucket_symbol_coverage[b] = len(recent_seen[b]) / float(denom)
        except Exception:
            pass

    # If recent bucket symbol rotation slips, keep scans broad and nudge rebalance.
    if timeout_rate <= 0.18:
        weak_recent_buckets = [b for b, v in recent_bucket_symbol_coverage.items() if v > 0 and v < 0.34]
        if weak_recent_buckets:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.45)
            soft_budget_util = min(soft_budget_util, 0.82)
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.4) if avg_attempted > 0 else target - 1))
            min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED

    bucket_cov_vals = [v for v in bucket_symbol_coverage.values() if isinstance(v, (int, float))]
    recent_bucket_cov_vals = [v for v in recent_bucket_symbol_coverage.values() if isinstance(v, (int, float))]
    bucket_coverage_imbalance = (max(bucket_cov_vals) - min(bucket_cov_vals)) if len(bucket_cov_vals) >= 2 else 0.0
    recent_bucket_coverage_imbalance = (max(recent_bucket_cov_vals) - min(recent_bucket_cov_vals)) if len(recent_bucket_cov_vals) >= 2 else None

    # Keep bucket-level symbol rotation balanced before timeout pressure rises.
    if timeout_rate <= 0.20 and isinstance(recent_bucket_coverage_imbalance, (int, float)):
        healthy_recovery = (
            timeout_rate <= 0.08
            and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.10)
            and processed_ratio >= 0.72
            and (not isinstance(recent_processed_ratio, (int, float)) or recent_processed_ratio >= 0.70)
            and (not isinstance(recent_symbol_diversity_ratio, (int, float)) or recent_symbol_diversity_ratio >= 0.78)
            and (not isinstance(recent_symbol_concentration, (int, float)) or recent_symbol_concentration <= 0.20)
        )
        if recent_bucket_coverage_imbalance >= 0.32:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.44)
            soft_budget_util = min(soft_budget_util, 0.80)
            if healthy_recovery:
                # Keep enough breadth attempts in healthy low-timeout regimes so
                # imbalanced buckets can catch up without reintroducing timeout risk.
                target = max(target, min(ceiling, 8))
            else:
                target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.6) if avg_attempted > 0 else target - 1))
            min_attempts_per_bucket = UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED
        elif recent_bucket_coverage_imbalance >= 0.24:
            recommended_bucket_max_share = min(recommended_bucket_max_share, 0.46)
            soft_budget_util = min(soft_budget_util, 0.83)
            if healthy_recovery:
                target = max(target, min(ceiling, 8))

    # If recent bucket-level symbol rotation is imbalanced, trim throughput slightly
    # so interleaving can recover breadth without drifting into timeout-heavy scans.
    if isinstance(recent_bucket_coverage_imbalance, (int, float)):
        if recent_bucket_coverage_imbalance >= 0.34:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 1.2) if avg_attempted > 0 else target - 1))
            ceiling = min(ceiling, UNIVERSE_BATCH_CEILING_TIMEOUT_MED)
        elif recent_bucket_coverage_imbalance >= 0.26:
            target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_attempted - 0.6) if avg_attempted > 0 else target - 1))

    # Joint stress guardrail: when recent bucket imbalance remains elevated and
    # recent timeout drift is non-trivial, keep per-bucket share tighter and
    # slow expansion to protect runtime while breadth recovers.
    if (
        isinstance(recent_bucket_coverage_imbalance, (int, float))
        and recent_bucket_coverage_imbalance >= 0.30
        and isinstance(recent_timeout_rate, (int, float))
        and recent_timeout_rate >= 0.10
    ):
        recommended_bucket_max_share = min(recommended_bucket_max_share, 0.43)
        soft_budget_util = min(soft_budget_util, 0.79)
        target = min(target, max(UNIVERSE_BATCH_MIN_STRESSED, (avg_processed - 0.8) if avg_processed > 0 else target - 1))

    total_attempts = sum(attempts.values())
    coverage_bias = {}
    coverage_health = {}
    if total_attempts > 0:
        expected_share = 1.0 / max(1, len(UNIVERSE_BUCKETS))
        effective_attempts = {}
        for b, v in attempts.items():
            hit_rate = (hits[b] / v) if v > 0 else 0.0
            coverage_health[b] = round(hit_rate, 3)
            # Buckets with persistent quote misses should not be over-weighted by coverage rebalance.
            eff_v = v * clamp(hit_rate / 0.55, 0.4, 1.1)
            effective_attempts[b] = eff_v

        eff_total = sum(effective_attempts.values())
        if eff_total <= 0:
            eff_total = total_attempts

        for b, v in effective_attempts.items():
            share = v / eff_total
            hit_rate = coverage_health.get(b, 0.0)
            if share < (expected_share - 0.06):
                # Don't boost buckets with persistently low quote reliability.
                coverage_bias[b] = 1 if hit_rate >= 0.25 else 0
            elif share > (expected_share + 0.06):
                coverage_bias[b] = -1
            else:
                coverage_bias[b] = 0

            # Symbol-coverage under-rotation should gently bias allocation back to this bucket
            # when quote reliability is adequate.
            b_cov = bucket_symbol_coverage.get(b, 0.0)
            b_recent_cov = recent_bucket_symbol_coverage.get(b, 0.0)
            if hit_rate >= 0.22:
                if (
                    b_recent_cov <= 0
                    and b_cov > 0
                    and b_cov < 0.40
                    and hit_rate >= 0.28
                    and timeout_rate <= 0.12
                    and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.14)
                    and (not isinstance(recent_starvation_rate, (int, float)) or recent_starvation_rate <= 0.22)
                ):
                    # Recovery nudge for buckets that dropped out of the recent slice.
                    # Keep it mild (+1) so rotation broadens without timeout regressions.
                    coverage_bias[b] = max(coverage_bias[b], 1)
                elif (
                    b_recent_cov > 0
                    and b_recent_cov < 0.22
                    and hit_rate >= 0.28
                    and timeout_rate <= 0.16
                    and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.20)
                    and (not isinstance(recent_starvation_rate, (int, float)) or recent_starvation_rate <= 0.26)
                ):
                    # Severe recent under-rotation with healthy quotes: push stronger rebalance
                    # only while timeout/coverage pressure is controlled.
                    coverage_bias[b] = max(coverage_bias[b], 2)
                elif (
                    b_recent_cov > 0
                    and b_recent_cov < 0.28
                    and hit_rate >= 0.30
                    and isinstance(symbol_coverage_rate, (int, float))
                    and symbol_coverage_rate < 0.84
                    and timeout_rate <= 0.10
                    and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.12)
                    and (not isinstance(recent_symbol_diversity_ratio, (int, float)) or recent_symbol_diversity_ratio >= 0.80)
                ):
                    # Moderate under-rotation in otherwise healthy runtime: give a mild
                    # extra catch-up nudge to broaden symbol coverage without raising batch size.
                    coverage_bias[b] = max(coverage_bias[b], 2)
                elif b_recent_cov > 0 and b_recent_cov < 0.34:
                    coverage_bias[b] = max(coverage_bias[b], 1)
                elif b_cov > 0 and b_cov < 0.46:
                    coverage_bias[b] = max(coverage_bias[b], 1)

                # If global symbol rotation is still low but runtime is healthy,
                # bias under-rotated buckets slightly more to recover breadth
                # without opening timeout risk.
                if (
                    symbol_coverage_rate > 0
                    and symbol_coverage_rate < 0.88
                    and timeout_rate <= 0.12
                    and (not isinstance(recent_timeout_rate, (int, float)) or recent_timeout_rate <= 0.16)
                    and (not isinstance(recent_starvation_rate, (int, float)) or recent_starvation_rate <= 0.24)
                    and (not isinstance(avg_elapsed_ratio, (int, float)) or avg_elapsed_ratio <= 0.84)
                    and b_recent_cov > 0
                    and b_recent_cov < 0.30
                    and hit_rate >= 0.30
                ):
                    coverage_bias[b] = max(coverage_bias[b], 2)

            # Under timeout pressure, lightly de-prioritize buckets already over-rotated
            # by recent symbol coverage so breadth can recover without increasing batch size.
            if (
                timeout_rate >= 0.18
                and b_recent_cov > 0.55
                and hit_rate >= 0.24
            ):
                coverage_bias[b] = min(coverage_bias[b], -1)

    return {
        "batchCeiling": ceiling,
        "deepenCap": deepen_cap,
        "coverageBias": coverage_bias,
        "coverageHealth": coverage_health,
        "softBudgetUtilization": round(clamp(soft_budget_util, UNIVERSE_SOFT_BUDGET_UTILIZATION_MIN, UNIVERSE_SOFT_BUDGET_UTILIZATION_MAX), 3),
        "timeoutRate": round(timeout_rate, 3),
        "recentTimeoutRate": round(recent_timeout_rate, 3) if recent_window >= 6 else None,
        "timeoutTrend": round(timeout_trend, 3) if recent_window >= 6 else None,
        "softBudgetStopRate": round(soft_stop_rate, 3),
        "recentSoftStopRate": round(recent_soft_stop_rate, 3) if isinstance(recent_soft_stop_rate, (int, float)) else None,
        "avgBatchSize": round(avg_batch, 2),
        "avgAttempted": round(avg_attempted, 2),
        "avgProcessed": round(avg_processed, 2),
        "avgElapsedBudgetRatio": round(avg_elapsed_ratio, 3) if isinstance(avg_elapsed_ratio, (int, float)) else None,
        "processedRatio": round(processed_ratio, 3),
        "recentProcessedRatio": round(recent_processed_ratio, 3) if isinstance(recent_processed_ratio, (int, float)) else None,
        "attemptedCoverageRatio": round(attempted_coverage_ratio, 3),
        "recentAttemptedCoverageRatio": round(recent_attempted_coverage_ratio, 3) if isinstance(recent_attempted_coverage_ratio, (int, float)) else None,
        "processedRatioTrend": round(processed_ratio_trend, 3) if isinstance(processed_ratio_trend, (int, float)) else None,
        "attemptedCoverageTrend": round(attempted_coverage_trend, 3) if isinstance(attempted_coverage_trend, (int, float)) else None,
        "broadCoverageRate": round(broad_coverage_rate, 3),
        "avgStarvationRate": round(avg_starvation_rate, 3),
        "recentStarvationRate": round(recent_starvation_rate, 3) if isinstance(recent_starvation_rate, (int, float)) else None,
        "starvationTrend": round(starvation_trend, 3) if isinstance(starvation_trend, (int, float)) else None,
        "avgBreadthRatio": round(avg_breadth_ratio, 3),
        "recentBreadthRatio": round(recent_breadth_ratio, 3) if isinstance(recent_breadth_ratio, (int, float)) else None,
        "breadthTrend": round(breadth_trend, 3) if isinstance(breadth_trend, (int, float)) else None,
        "avgEffectiveBreadth": round(avg_effective_breadth, 3) if isinstance(avg_effective_breadth, (int, float)) else None,
        "recentEffectiveBreadth": round(recent_effective_breadth, 3) if isinstance(recent_effective_breadth, (int, float)) else None,
        "effectiveBreadthTrend": round(effective_breadth_trend, 3) if isinstance(effective_breadth_trend, (int, float)) else None,
        "coverageTimeoutStress": coverage_timeout_stress,
        "stressScore": stress_score,
        "starvationRates": {k: round(v, 3) for k, v in starvation_rates.items()},
        "maxBucketShareAvg": round(max_bucket_share_avg, 3),
        "recentMaxBucketShareAvg": round(recent_max_bucket_share_avg, 3) if isinstance(recent_max_bucket_share_avg, (int, float)) else None,
        "maxBucketShareTrend": round(max_bucket_share_trend, 3) if isinstance(max_bucket_share_trend, (int, float)) else None,
        "rotationRepeatRate": round(rotation_repeat_rate, 3) if isinstance(rotation_repeat_rate, (int, float)) else None,
        "recentRotationRepeatRate": round(recent_rotation_repeat_rate, 3) if isinstance(recent_rotation_repeat_rate, (int, float)) else None,
        "rotationRepeatTrend": round(rotation_repeat_trend, 3) if isinstance(rotation_repeat_trend, (int, float)) else None,
        "recommendedBucketMaxShare": round(clamp(recommended_bucket_max_share, 0.40, UNIVERSE_BUCKET_MAX_SHARE_STRESSED), 3),
        "recommendedBatchSize": recommended_batch_size,
        "minAttemptsPerBucket": min_attempts_per_bucket,
        "symbolCoverageRate": round(symbol_coverage_rate, 3),
        "recentSymbolCoverageRate": round(recent_symbol_coverage_rate, 3) if isinstance(recent_symbol_coverage_rate, (int, float)) else None,
        "symbolCoverageTrend": round(symbol_coverage_trend, 3) if isinstance(symbol_coverage_trend, (int, float)) else None,
        "symbolRotationSoftStress": symbol_rotation_soft_stress,
        "symbolRotationRecoveryOverride": symbol_rotation_recovery_override,
        "rotationFrictionGuard": rotation_friction_guard,
        "avgSymbolDiversityRatio": round(avg_symbol_diversity_ratio, 3) if isinstance(avg_symbol_diversity_ratio, (int, float)) else None,
        "recentSymbolDiversityRatio": round(recent_symbol_diversity_ratio, 3) if isinstance(recent_symbol_diversity_ratio, (int, float)) else None,
        "symbolDiversityTrend": round(symbol_diversity_trend, 3) if isinstance(symbol_diversity_trend, (int, float)) else None,
        "symbolConcentration": round(symbol_concentration, 3) if isinstance(symbol_concentration, (int, float)) else None,
        "recentSymbolConcentration": round(recent_symbol_concentration, 3) if isinstance(recent_symbol_concentration, (int, float)) else None,
        "symbolConcentrationTrend": round(symbol_concentration_trend, 3) if isinstance(symbol_concentration_trend, (int, float)) else None,
        "bucketSymbolCoverage": {k: round(v, 3) for k, v in bucket_symbol_coverage.items()},
        "recentBucketSymbolCoverage": {k: round(v, 3) for k, v in recent_bucket_symbol_coverage.items()},
        "bucketCoverageImbalance": round(bucket_coverage_imbalance, 3),
        "recentBucketCoverageImbalance": round(recent_bucket_coverage_imbalance, 3) if isinstance(recent_bucket_coverage_imbalance, (int, float)) else None,
        "universeSymbolCount": universe_symbol_total,
        "sampleRuns": run_count,
        "budgetMatchedRuns": len(budget_matched),
        "budgetMatchRatio": round(budget_match_ratio, 3),
        "budgetMatchMode": budget_match_mode,
        "runtimeHistoryQualityFactor": round(runtime_history_quality_factor, 3),
        "expansionConfidence": round(expansion_confidence, 3),
        "expansionRuntimeFactor": round(clamp(expansion_runtime_factor, 0.50, 1.0), 3),
        "recentTimeoutExpansionFactor": round(recent_timeout_expansion_factor, 3) if recent_window >= 6 else None,
        "symbolCoverageTrendExpansionFactor": round(symbol_coverage_trend_expansion_factor, 3),
        "scanBudgetSec": round(current_budget, 3),
    }


def confidence_regime_adjustment(rows, raw_conf, window=36):
    if len(rows) < 40:
        return 0, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    long = rows[-180:] if len(rows) > 180 else rows

    def mean_outcome(xs):
        vals = horizon_outcomes(xs)
        return statistics.fmean(vals) if vals else 0.0

    def mean_residual(xs):
        vals = []
        for x in xs:
            conf = x.get("confidence")
            if conf is None:
                continue
            vals.append(calibration_outcome(x) - confidence_to_prob(conf))
        return statistics.fmean(vals) if vals else 0.0

    recent_rate = mean_outcome(recent)
    long_rate = mean_outcome(long)
    delta = recent_rate - long_rate

    recent_resid = mean_residual(recent)
    long_resid = mean_residual(long)
    delta_resid = recent_resid - long_resid

    adj = 0
    if raw_conf >= 67 and (delta <= -0.10 or delta_resid <= -0.08):
        adj = -2
    elif raw_conf >= 60 and (delta <= -0.06 or delta_resid <= -0.05):
        adj = -1
    elif raw_conf <= 54 and (delta >= 0.12 or delta_resid >= 0.09):
        adj = 1

    return adj, {
        "status": "ok",
        "recentRate": round(recent_rate, 3),
        "longRate": round(long_rate, 3),
        "delta": round(delta, 3),
        "recentResidual": round(recent_resid, 3),
        "longResidual": round(long_resid, 3),
        "deltaResidual": round(delta_resid, 3),
        "window": len(recent),
    }


def confidence_overconfidence_penalty(rows, raw_conf):
    if raw_conf < 62 or len(rows) < 45:
        return 0, {"status": "insufficient-history"}

    recent = rows[-140:] if len(rows) > 140 else rows
    hi = [r for r in recent if r.get("confidence") is not None and float(r.get("confidence")) >= 68.0]
    mid = [r for r in recent if r.get("confidence") is not None and 62.0 <= float(r.get("confidence")) < 68.0]

    def bucket_gap(xs):
        if len(xs) < 12:
            return None, None, None
        pairs = []
        for i in range(len(xs) - 1):
            o = calibration_outcome_horizon(xs, i)
            if o is None:
                continue
            conf = xs[i].get("confidence")
            if conf is None:
                continue
            pairs.append((o, confidence_to_prob(float(conf))))
        if len(pairs) < 8:
            return None, None, None
        obs = statistics.fmean(x[0] for x in pairs)
        exp = statistics.fmean(x[1] for x in pairs)
        return obs - exp, obs, exp

    hi_gap, hi_obs, hi_exp = bucket_gap(hi)
    mid_gap, mid_obs, mid_exp = bucket_gap(mid)

    penalty = 0
    if raw_conf >= 68 and hi_gap is not None:
        if hi_gap <= -0.14:
            penalty = -2
        elif hi_gap <= -0.08:
            penalty = -1
    elif raw_conf >= 64 and mid_gap is not None:
        if mid_gap <= -0.11:
            penalty = -1

    return penalty, {
        "status": "ok",
        "hiGap": round(hi_gap, 3) if hi_gap is not None else None,
        "hiObserved": round(hi_obs, 3) if hi_obs is not None else None,
        "hiExpected": round(hi_exp, 3) if hi_exp is not None else None,
        "hiN": len(hi),
        "midGap": round(mid_gap, 3) if mid_gap is not None else None,
        "midObserved": round(mid_obs, 3) if mid_obs is not None else None,
        "midExpected": round(mid_exp, 3) if mid_exp is not None else None,
        "midN": len(mid),
    }


def confidence_high_bucket_precision_adjustment(rows, raw_conf, window=180):
    # Strict (trigger/critical-only) precision check for high-confidence buckets.
    # This avoids should_alert circularity and helps prevent confidence inflation
    # when recent high-confidence runs do not persist into actionable follow-through.
    if raw_conf < 64 or len(rows) < 80:
        return 0, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    hi_rows = []
    n = len(recent)
    for i, row in enumerate(recent):
        conf = row.get("confidence")
        if conf is None:
            continue
        conf_f = float(conf)
        if conf_f < 64.0:
            continue
        out = strict_calibration_outcome_horizon(recent, i)
        if out is None:
            continue
        recency = 0.989 ** (n - 2 - i)
        proximity = clamp(1.0 - (abs(conf_f - float(raw_conf)) / 10.0), 0.45, 1.0)
        weight = recency * proximity
        hi_rows.append((out, confidence_to_prob(conf_f), weight))

    if len(hi_rows) < 14:
        return 0, {"status": "insufficient-support", "n": len(hi_rows)}

    w_sum = sum(x[2] for x in hi_rows)
    if w_sum < 8.5:
        return 0, {"status": "insufficient-support", "n": len(hi_rows), "weightedSupport": round(w_sum, 2)}

    observed = sum(x[0] * x[2] for x in hi_rows) / w_sum
    expected = sum(x[1] * x[2] for x in hi_rows) / w_sum
    gap = observed - expected

    adj = 0
    if raw_conf >= 70 and gap <= -0.14:
        adj = -2
    elif raw_conf >= 66 and gap <= -0.09:
        adj = -1

    # Guard against noisy tails.
    if w_sum < 11.0:
        adj = int(clamp(adj, -1, 0))

    return adj, {
        "status": "ok",
        "n": len(hi_rows),
        "weightedSupport": round(w_sum, 2),
        "observed": round(observed, 3),
        "expected": round(expected, 3),
        "gap": round(gap, 3),
        "window": len(recent),
    }


def confidence_runtime_history_adjustment(rows, raw_conf, window=130):
    # Use SQLite-backed runtime history (timeout/coverage quality) as a final
    # confidence safety gate. This keeps high scores conservative when recent
    # high-confidence runs were produced under degraded rotation quality.
    if raw_conf < 63 or len(rows) < 70:
        return 0, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    stressed_pairs = []
    n = len(recent)

    for i, row in enumerate(recent):
        conf = row.get("confidence") if isinstance(row, dict) else None
        if conf is None:
            continue
        conf_f = float(conf)
        if conf_f < 64.0:
            continue

        out = strict_calibration_outcome_horizon(recent, i)
        if out is None:
            continue

        scan = row.get("universeScan") if isinstance(row, dict) else None
        if not isinstance(scan, dict) or not scan:
            continue

        timeout_flag = 1.0 if (scan.get("timedOut") or scan.get("budgetHit")) else 0.0
        soft_flag = 1.0 if scan.get("softBudgetStop") else 0.0

        batch = scan.get("batchSize")
        processed = scan.get("processed")
        processed_ratio = None
        if isinstance(batch, (int, float)) and batch > 0 and isinstance(processed, (int, float)):
            processed_ratio = float(processed) / float(batch)

        breadth_ratio = None
        bucket_attempts = scan.get("bucketAttempts") or {}
        if isinstance(bucket_attempts, dict) and bucket_attempts:
            active = sum(1 for b in UNIVERSE_BUCKETS.keys() if float(bucket_attempts.get(b, 0) or 0) > 0)
            breadth_ratio = active / max(1, len(UNIVERSE_BUCKETS))

        runtime_stress = timeout_flag
        if soft_flag > 0.0 and (processed_ratio is None or processed_ratio < 0.74):
            runtime_stress = max(runtime_stress, 0.8)
        if isinstance(breadth_ratio, (int, float)) and breadth_ratio < 0.67:
            runtime_stress = max(runtime_stress, 0.7)

        if runtime_stress < 0.65:
            continue

        recency = 0.989 ** (n - 2 - i)
        confidence_proximity = clamp(1.0 - (abs(conf_f - float(raw_conf)) / 10.0), 0.45, 1.0)
        w = recency * confidence_proximity * clamp(runtime_stress, 0.65, 1.0)
        stressed_pairs.append((float(out), confidence_to_prob(conf_f), w, runtime_stress))

    if len(stressed_pairs) < 10:
        return 0, {"status": "insufficient-support", "n": len(stressed_pairs)}

    w_sum = sum(x[2] for x in stressed_pairs)
    if w_sum < 6.5:
        return 0, {"status": "insufficient-support", "n": len(stressed_pairs), "weightedSupport": round(w_sum, 2)}

    observed = sum(x[0] * x[2] for x in stressed_pairs) / w_sum
    expected = sum(x[1] * x[2] for x in stressed_pairs) / w_sum
    avg_stress = sum(x[3] * x[2] for x in stressed_pairs) / w_sum
    gap = observed - expected

    recent_cut = min(24, len(stressed_pairs))
    recent_pairs = stressed_pairs[-recent_cut:] if recent_cut > 0 else []
    recent_w_sum = sum(x[2] for x in recent_pairs)
    recent_share = (recent_w_sum / w_sum) if w_sum > 0 else 0.0
    recent_gap = None
    if recent_w_sum >= 2.5:
        recent_obs = sum(x[0] * x[2] for x in recent_pairs) / recent_w_sum
        recent_exp = sum(x[1] * x[2] for x in recent_pairs) / recent_w_sum
        recent_gap = recent_obs - recent_exp

    adj = 0
    if raw_conf >= 69 and avg_stress >= 0.82 and gap <= -0.13:
        adj = -2
    elif raw_conf >= 65 and avg_stress >= 0.75 and gap <= -0.08:
        adj = -1

    # Recent SQLite runtime stress should weigh slightly more than distant history
    # when stressed high-confidence calibration quality is decaying.
    if (
        raw_conf >= 66
        and isinstance(recent_gap, (int, float))
        and recent_share >= RUNTIME_CONF_STRESS_RECENT_SHARE_MIN
        and recent_gap <= RUNTIME_CONF_STRESS_RECENT_GAP_MAX
    ):
        adj = min(adj, -1)

    # Stronger recency gate: when most stressed support is recent and that slice
    # materially underperforms expectation, cap high-confidence output harder.
    if (
        raw_conf >= 70
        and avg_stress >= 0.78
        and isinstance(recent_gap, (int, float))
        and recent_share >= RUNTIME_CONF_STRESS_RECENT_SEVERE_SHARE_MIN
        and recent_gap <= RUNTIME_CONF_STRESS_RECENT_SEVERE_GAP_MAX
    ):
        adj = min(adj, -2)

    if w_sum < 9.0:
        adj = int(clamp(adj, -1, 0))

    return adj, {
        "status": "ok",
        "n": len(stressed_pairs),
        "weightedSupport": round(w_sum, 2),
        "observed": round(observed, 3),
        "expected": round(expected, 3),
        "gap": round(gap, 3),
        "avgStress": round(avg_stress, 3),
        "recentShare": round(recent_share, 3),
        "recentGap": round(recent_gap, 3) if isinstance(recent_gap, (int, float)) else None,
        "window": len(recent),
    }


def confidence_local_residual_adjustment(rows, raw_conf, window=160, band=4.0):
    if len(rows) < 60:
        return 0, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    weighted = []
    n = len(recent)
    for i, row in enumerate(recent):
        conf = row.get("confidence")
        if conf is None:
            continue
        dist = abs(float(conf) - float(raw_conf))
        if dist > (band + 3.0):
            continue

        outcome = calibration_outcome_horizon(recent, i)
        if outcome is None:
            continue

        proximity = clamp(1.0 - (dist / max(1e-9, (band + 3.0))), 0.15, 1.0)
        recency = 0.992 ** (n - 1 - i)
        w = proximity * recency
        expected = confidence_to_prob(float(conf))
        weighted.append((outcome - expected, w))

    w_sum = sum(w for _, w in weighted)
    if w_sum < 8.0:
        return 0, {"status": "insufficient-support", "weightedSupport": round(w_sum, 3)}

    resid = sum(x * w for x, w in weighted) / w_sum
    variance = sum(w * ((x - resid) ** 2) for x, w in weighted) / max(1e-9, w_sum)
    stderr = math.sqrt(max(0.0, variance) / max(6.0, w_sum))

    adj = 0
    if resid <= -0.12 and raw_conf >= 66:
        adj = -2
    elif resid <= -0.07 and raw_conf >= 60:
        adj = -1
    elif resid >= 0.14 and raw_conf <= 54:
        adj = 1

    if stderr > 0.08:
        adj = int(clamp(adj, -1, 1))

    return int(adj), {
        "status": "ok",
        "residual": round(resid, 3),
        "stderr": round(stderr, 4),
        "weightedSupport": round(w_sum, 2),
        "band": band,
        "window": len(recent),
    }


def confidence_alert_precision_adjustment(rows, raw_conf, window=160):
    if raw_conf < 60 or len(rows) < 70:
        return 0, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    flagged = []
    local_flagged = []
    n = len(recent)

    # For fired-alert precision, measure whether *subsequent market triggers/critical states*
    # validated the alert. Including should_alert itself in the target would be circular.

    for i, row in enumerate(recent):
        if int(row.get("should_alert", 0) or 0) != 1:
            continue
        outcome = strict_calibration_outcome_horizon(recent, i)
        if outcome is None:
            continue
        conf = row.get("confidence")
        if conf is None:
            continue
        conf_f = float(conf)
        expected = confidence_to_prob(conf_f)
        recency = 0.988 ** (n - 2 - i)
        # Keep penalty focused near the current confidence neighborhood.
        proximity = clamp(1.0 - (abs(conf_f - float(raw_conf)) / 14.0), 0.45, 1.0)
        weight = recency * proximity
        flagged.append((outcome, expected, weight, conf_f))
        if abs(conf_f - float(raw_conf)) <= 5.0:
            local_flagged.append((outcome, expected, weight, conf_f))

    if len(flagged) < 12:
        return 0, {"status": "insufficient-support", "n": len(flagged)}

    def wmean(vals, idx):
        w = sum(x[2] for x in vals)
        if w <= 1e-9:
            return None
        return sum(x[idx] * x[2] for x in vals) / w

    obs = wmean(flagged, 0)
    exp = wmean(flagged, 1)
    gap = (obs - exp) if obs is not None and exp is not None else 0.0

    local_obs = wmean(local_flagged, 0) if len(local_flagged) >= 6 else None
    local_exp = wmean(local_flagged, 1) if len(local_flagged) >= 6 else None
    local_gap = (local_obs - local_exp) if local_obs is not None and local_exp is not None else None

    blend_gap = gap
    if local_gap is not None:
        blend_gap = (gap * 0.55) + (local_gap * 0.45)

    support_w = sum(x[2] for x in flagged)
    local_support_w = sum(x[2] for x in local_flagged) if local_flagged else 0.0

    adj = 0
    if raw_conf >= 68 and blend_gap <= -0.12:
        adj = -2
    elif raw_conf >= 64 and blend_gap <= -0.07:
        adj = -1

    # Thin weighted support should not produce aggressive penalties.
    if support_w < 8.0:
        adj = int(clamp(adj, -1, 1))

    return adj, {
        "status": "ok",
        "n": len(flagged),
        "weightedSupport": round(support_w, 2),
        "localN": len(local_flagged),
        "localWeightedSupport": round(local_support_w, 2),
        "observed": round(obs, 3) if obs is not None else None,
        "expected": round(exp, 3) if exp is not None else None,
        "gap": round(gap, 3),
        "localGap": round(local_gap, 3) if local_gap is not None else None,
        "blendedGap": round(blend_gap, 3),
    }


def confidence_strict_empirical_penalty(rows, raw_conf):
    # SQLite strict-outcome backstop: when nearby confidence bands have recently
    # over-predicted strict follow-through, add a small penalty for signal quality.
    if raw_conf < 62 or len(rows) < 70:
        return 0, {"status": "insufficient-history"}

    strict_emp = strict_empirical_quality_details(rows, raw_conf)
    if not strict_emp:
        return 0, {"status": "insufficient-support"}

    gap = float(strict_emp.get("gap", 0.0))
    support = float(strict_emp.get("support", 0.0))
    conservative_obs = float(strict_emp.get("conservativeObserved", strict_emp.get("observed", 0.0)))
    expected = float(strict_emp.get("expected", confidence_to_prob(raw_conf)))
    conservative_gap = conservative_obs - expected

    penalty = 0
    if raw_conf >= 68 and conservative_gap <= -0.14:
        penalty = -2
    elif raw_conf >= 64 and conservative_gap <= -0.09:
        penalty = -1

    if support < 9.0:
        penalty = int(clamp(penalty, -1, 0))

    meta = {
        "status": "ok",
        "support": round(support, 2),
        "gap": round(gap, 3),
        "conservativeGap": round(conservative_gap, 3),
        "observed": round(strict_emp.get("observed", 0.0), 3),
        "conservativeObserved": round(conservative_obs, 3),
        "expected": round(expected, 3),
        "stderr": round(strict_emp.get("stderr", 0.0), 4),
    }
    return penalty, meta


def confidence_strict_empirical_factor(rows, raw_conf):
    # Smooth damping factor from strict SQLite outcomes around this confidence band.
    # This complements stepwise penalties with a gradual fit taper when strict quality drifts.
    if len(rows) < 70:
        return 0.9, {"status": "insufficient-history"}

    strict_emp = strict_empirical_quality_details(rows, raw_conf)
    if not strict_emp:
        return 0.9, {"status": "insufficient-support"}

    support = float(strict_emp.get("support", 0.0) or 0.0)
    conservative_obs = float(strict_emp.get("conservativeObserved", strict_emp.get("observed", 0.0)) or 0.0)
    expected = float(strict_emp.get("expected", confidence_to_prob(raw_conf)) or 0.0)
    conservative_gap = conservative_obs - expected

    # Negative strict-gap means high-confidence mapping is over-predicting strict follow-through.
    if conservative_gap >= -0.03:
        factor = 1.0
    elif conservative_gap <= -0.16:
        factor = 0.56
    else:
        factor = clamp(1.0 - ((abs(conservative_gap) - 0.03) / 0.22), 0.56, 1.0)

    support_factor = clamp(support / 18.0, 0.55, 1.0)
    factor = min(factor, support_factor) if factor < 1.0 else factor
    return factor, {
        "status": "ok",
        "support": round(support, 2),
        "conservativeGap": round(conservative_gap, 3),
        "conservativeObserved": round(conservative_obs, 3),
        "expected": round(expected, 3),
    }


def confidence_distribution_stats(rows):
    if not rows:
        return None
    vals = sorted(float(r.get("confidence")) for r in rows if r.get("confidence") is not None)
    if len(vals) < 20:
        return None

    def q(p):
        idx = int(clamp(round((len(vals) - 1) * p), 0, len(vals) - 1))
        return vals[idx]

    p10 = q(0.10)
    p90 = q(0.90)
    span = p90 - p10
    hi_count = sum(1 for v in vals if v >= 65)
    lo_count = sum(1 for v in vals if v <= 55)
    return {
        "p10": round(p10, 2),
        "p90": round(p90, 2),
        "span": round(span, 2),
        "hiCount": hi_count,
        "loCount": lo_count,
        "n": len(vals),
    }


def confidence_bin_coverage_factor(rows, bin_w=5.0):
    vals = [float(r.get("confidence")) for r in rows if r.get("confidence") is not None]
    if len(vals) < 40:
        return 0.8, {"status": "insufficient-history"}

    buckets = {}
    for v in vals:
        b = int((v // bin_w) * bin_w)
        buckets[b] = buckets.get(b, 0) + 1

    occupied = len(buckets)
    dense_bins = sum(1 for c in buckets.values() if c >= 4)
    occupancy = occupied / 10.0  # typical 40..85 map spans ~9 bins at width=5
    dense_ratio = dense_bins / max(1, occupied)

    factor = clamp(0.15 + 0.50 * occupancy + 0.25 * dense_ratio, 0.25, 1.0)
    return factor, {
        "status": "ok",
        "occupiedBins": occupied,
        "denseBins": dense_bins,
        "denseRatio": round(dense_ratio, 3),
    }


def confidence_recent_support_factor(rows, raw_conf, window=90, band=6.0):
    if len(rows) < 30:
        return 0.8, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    vals = [float(r.get("confidence")) for r in recent if r.get("confidence") is not None]
    if len(vals) < 20:
        return 0.8, {"status": "insufficient-support", "n": len(vals)}

    local_n = sum(1 for v in vals if abs(v - float(raw_conf)) <= band)
    local_factor = clamp(local_n / 18.0, 0.55, 1.0)

    tail_factor = 1.0
    if raw_conf >= 65:
        hi_n = sum(1 for v in vals if v >= 65.0)
        tail_factor = clamp(hi_n / 14.0, 0.5, 1.0)
    elif raw_conf <= 55:
        lo_n = sum(1 for v in vals if v <= 55.0)
        tail_factor = clamp(lo_n / 14.0, 0.5, 1.0)

    factor = min(local_factor, tail_factor)
    return factor, {
        "status": "ok",
        "window": len(vals),
        "localSupport": local_n,
        "band": band,
        "tailFactor": round(tail_factor, 3),
    }


def confidence_strict_local_support_factor(rows, raw_conf, window=100, band=7.0):
    # SQLite confidence calibration should be conservative when nearby strict
    # evidence (trigger/critical) is thin, especially in higher-confidence zones.
    if len(rows) < 36:
        return 0.84, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    conf_vals = []
    strict_vals = []
    for row in recent:
        conf = row.get("confidence")
        if conf is None:
            continue
        c = float(conf)
        conf_vals.append(c)
        if strict_calibration_outcome(row) >= 1.0:
            strict_vals.append(c)

    if len(conf_vals) < 24:
        return 0.84, {"status": "insufficient-support", "window": len(conf_vals)}

    strict_share = len(strict_vals) / float(max(1, len(conf_vals)))
    local_n = sum(1 for v in conf_vals if abs(v - float(raw_conf)) <= band)
    strict_local_n = sum(1 for v in strict_vals if abs(v - float(raw_conf)) <= band)

    local_factor = clamp(strict_local_n / 6.0, 0.5, 1.0)
    share_factor = clamp((strict_share - 0.12) / 0.34, 0.55, 1.0)

    high_tail_factor = 1.0
    if raw_conf >= 66:
        strict_hi_n = sum(1 for v in strict_vals if v >= 66.0)
        high_tail_factor = clamp(strict_hi_n / 5.0, 0.45, 1.0)

    factor = min(local_factor, share_factor, high_tail_factor)
    return factor, {
        "status": "ok",
        "window": len(conf_vals),
        "strictShare": round(strict_share, 3),
        "localSupport": local_n,
        "strictLocalSupport": strict_local_n,
        "band": band,
        "highTailFactor": round(high_tail_factor, 3),
    }


def confidence_brier_trend_factor(rows, split_window=60):
    vals = [r for r in rows if r.get("confidence") is not None]
    if len(vals) < max(50, split_window + 20):
        return 0.88, {"status": "insufficient-history"}

    outcomes = []
    probs = []
    for i in range(len(vals) - 1):
        o = calibration_outcome_horizon(vals, i)
        if o is None:
            continue
        outcomes.append(o)
        probs.append(confidence_to_prob(float(vals[i].get("confidence"))))

    if len(outcomes) < max(30, split_window // 2):
        return 0.88, {"status": "insufficient-support"}

    split = min(split_window, len(outcomes) // 2)
    older_o, recent_o = outcomes[:-split], outcomes[-split:]
    older_p, recent_p = probs[:-split], probs[-split:]
    if len(older_o) < 20 or len(recent_o) < 20:
        return 0.88, {"status": "insufficient-support"}

    older_brier = statistics.fmean((p - y) ** 2 for p, y in zip(older_p, older_o))
    recent_brier = statistics.fmean((p - y) ** 2 for p, y in zip(recent_p, recent_o))
    delta = recent_brier - older_brier

    # If recent reliability worsens materially, taper calibration influence.
    factor = clamp(1.0 - (delta / 0.14), 0.5, 1.0)
    return factor, {
        "status": "ok",
        "olderBrier": round(older_brier, 4),
        "recentBrier": round(recent_brier, 4),
        "delta": round(delta, 4),
        "split": split,
    }


def confidence_recent_brier_stability_factor(rows, raw_conf, window=140, chunk=20, band=7.0):
    # SQLite confidence calibration should be damped when local recent reliability
    # is unstable across adjacent slices (prevents overreacting in regime churn).
    vals = [r for r in rows if r.get("confidence") is not None]
    if len(vals) < max(70, chunk * 2):
        return 0.9, {"status": "insufficient-history"}

    recent = vals[-window:] if len(vals) > window else vals
    pairs = []
    for i in range(len(recent) - 1):
        conf = recent[i].get("confidence")
        if conf is None:
            continue
        if abs(float(conf) - float(raw_conf)) > band:
            continue
        out = calibration_outcome_horizon(recent, i)
        if out is None:
            continue
        p = confidence_to_prob(float(conf))
        pairs.append((p, float(out)))

    if len(pairs) < max(24, chunk + 6):
        return 0.9, {"status": "insufficient-support", "pairs": len(pairs)}

    # Build fixed-size chunks in chronological order.
    briers = []
    for i in range(0, len(pairs), chunk):
        block = pairs[i:i + chunk]
        if len(block) < max(8, chunk // 2):
            continue
        b = statistics.fmean((p - y) ** 2 for p, y in block)
        briers.append(b)

    if len(briers) < 2:
        return 0.9, {"status": "insufficient-chunks", "chunks": len(briers)}

    mean_brier = statistics.fmean(briers)
    stdev_brier = statistics.pstdev(briers)
    cv = stdev_brier / max(1e-9, mean_brier)

    # Moderate instability is acceptable; large chunk-to-chunk swings should damp fit.
    factor = clamp(1.0 - ((cv - 0.18) / 0.65), 0.58, 1.0)
    return factor, {
        "status": "ok",
        "chunks": len(briers),
        "chunkSize": chunk,
        "meanBrier": round(mean_brier, 4),
        "brierCV": round(cv, 4),
        "band": band,
    }


def confidence_window_agreement_factor(rows, raw_conf):
    if len(rows) < 80:
        return 0.85, {"status": "insufficient-history"}

    short = empirical_quality_from_rows(rows, raw_conf, window=60)
    medium = empirical_quality_from_rows(rows, raw_conf, window=120)
    if short is None or medium is None:
        return 0.85, {"status": "insufficient-support"}

    delta = abs(short - medium)
    # Divergence between nearby-history estimates indicates unstable calibration regime.
    factor = clamp(1.0 - (delta / 0.22), 0.5, 1.0)
    return factor, {
        "status": "ok",
        "shortQuality": round(short, 3),
        "mediumQuality": round(medium, 3),
        "delta": round(delta, 3),
    }


def confidence_recent_quality_factor(rows, raw_conf):
    if len(rows) < 70:
        return 0.88, {"status": "insufficient-history"}

    short = empirical_quality_from_rows(rows, raw_conf, window=45)
    long = empirical_quality_from_rows(rows, raw_conf, window=150)
    if short is None or long is None:
        return 0.88, {"status": "insufficient-support"}

    delta = short - long
    # If recent realized quality at this confidence degrades vs longer baseline,
    # damp calibration influence to avoid stale overconfidence.
    if delta >= 0:
        factor = 1.0
    else:
        factor = clamp(1.0 + (delta / 0.20), 0.5, 1.0)
    return factor, {
        "status": "ok",
        "recentQuality": round(short, 3),
        "longQuality": round(long, 3),
        "delta": round(delta, 3),
    }


def confidence_residual_drift_factor(rows, raw_conf, window=120, band=6.0):
    vals = [r for r in rows if r.get("confidence") is not None]
    if len(vals) < 90:
        return 0.9, {"status": "insufficient-history"}

    recent = vals[-window:] if len(vals) > window else vals
    baseline = vals[-260:] if len(vals) > 260 else vals

    def residual_stats(xs):
        residuals = []
        for i in range(len(xs) - 1):
            conf = xs[i].get("confidence")
            out = calibration_outcome_horizon(xs, i)
            if conf is None or out is None:
                continue
            if abs(float(conf) - float(raw_conf)) <= band:
                residuals.append(float(out) - confidence_to_prob(float(conf)))
        if len(residuals) < 10:
            return None
        return statistics.fmean(residuals), len(residuals)

    base_stats = residual_stats(baseline)
    recent_stats = residual_stats(recent)
    if not base_stats or not recent_stats:
        return 0.9, {"status": "insufficient-support"}

    base_resid, base_n = base_stats
    recent_resid, recent_n = recent_stats
    delta = recent_resid - base_resid

    # Negative drift => recent outcomes are weaker than model expectation in this band.
    if delta >= 0:
        factor = 1.0
    else:
        severity = clamp((-delta - 0.015) / 0.16, 0.0, 1.0)
        support = clamp(min(base_n, recent_n) / 26.0, 0.45, 1.0)
        factor = clamp(1.0 - (severity * support), 0.5, 1.0)

    return factor, {
        "status": "ok",
        "window": len(recent),
        "band": band,
        "baseResidual": round(base_resid, 4),
        "recentResidual": round(recent_resid, 4),
        "deltaResidual": round(delta, 4),
        "baseSupport": base_n,
        "recentSupport": recent_n,
    }


def confidence_tail_reliability_factor(rows):
    if len(rows) < 80:
        return 0.85, {"status": "insufficient-history"}

    recent = rows[-140:] if len(rows) > 140 else rows
    hi = []
    lo = []
    for i in range(len(recent) - 1):
        conf = recent[i].get("confidence")
        if conf is None:
            continue
        out = calibration_outcome_horizon(recent, i)
        if out is None:
            continue
        c = float(conf)
        if c >= 68.0:
            hi.append(out)
        elif c <= 52.0:
            lo.append(out)
    if len(hi) < 10 or len(lo) < 10:
        return 0.85, {"status": "insufficient-tail-support", "hiN": len(hi), "loN": len(lo)}

    hi_rate = statistics.fmean(hi)
    lo_rate = statistics.fmean(lo)
    # Reward clear separation and enough support in both tails.
    separation = hi_rate - lo_rate
    support_factor = clamp(min(len(hi), len(lo)) / 26.0, 0.5, 1.0)
    sep_factor = clamp((separation + 0.04) / 0.20, 0.45, 1.0)
    factor = clamp(min(support_factor, sep_factor), 0.45, 1.0)
    return factor, {
        "status": "ok",
        "hiRate": round(hi_rate, 3),
        "loRate": round(lo_rate, 3),
        "separation": round(separation, 3),
        "hiN": len(hi),
        "loN": len(lo),
    }


def confidence_monotonicity_factor(rows, bins=6):
    vals = [r for r in rows if r.get("confidence") is not None]
    if len(vals) < 36:
        return 0.8, {"status": "insufficient-history"}

    # Build confidence/outcome pairs in chronological order first; then bucket by confidence.
    # This avoids mixing horizon outcomes on confidence-sorted rows (non-temporal leakage).
    pairs = []
    for i in range(len(vals) - 1):
        out = calibration_outcome_horizon(vals, i)
        conf = vals[i].get("confidence")
        if out is None or conf is None:
            continue
        pairs.append((float(conf), float(out)))

    if len(pairs) < 24:
        return 0.8, {"status": "insufficient-support", "n": len(pairs)}

    ordered = sorted(pairs, key=lambda x: x[0])
    chunk = max(6, len(ordered) // bins)
    agg = []
    for i in range(0, len(ordered), chunk):
        block = ordered[i:i + chunk]
        if len(block) < 5:
            continue
        conf = statistics.fmean(x[0] for x in block)
        outcome = statistics.fmean(x[1] for x in block)
        agg.append((conf, outcome))

    if len(agg) < 4:
        return 0.8, {"status": "insufficient-bins", "pairBins": len(agg)}

    slope_pos = 0
    slope_total = 0
    for i in range(1, len(agg)):
        d = agg[i][1] - agg[i - 1][1]
        if abs(d) < 1e-6:
            continue
        slope_total += 1
        if d > 0:
            slope_pos += 1

    if slope_total <= 0:
        return 0.75, {"status": "flat", "pairBins": len(agg)}

    ratio = slope_pos / slope_total
    factor = clamp(0.42 + 0.68 * ratio, 0.42, 1.0)
    return factor, {
        "status": "ok",
        "positiveStepRatio": round(ratio, 3),
        "bins": len(agg),
        "pairCount": len(pairs),
    }


def confidence_outcome_balance_factor(rows, window=140):
    if len(rows) < 50:
        return 0.85, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    outcomes = []
    for i in range(len(recent) - 1):
        o = calibration_outcome_horizon(recent, i)
        if o is not None:
            outcomes.append(o)

    if len(outcomes) < 24:
        return 0.85, {"status": "insufficient-support", "n": len(outcomes)}

    rate = statistics.fmean(outcomes)
    distance = abs(rate - 0.5)
    factor = clamp(1.0 - (distance / 0.42), 0.5, 1.0)
    return factor, {
        "status": "ok",
        "outcomeRate": round(rate, 3),
        "distanceFromBalanced": round(distance, 3),
        "n": len(outcomes),
    }



def confidence_strict_signal_mix_factor(rows, raw_conf, window=150, band=7.0):
    # SQLite calibration quality is strongest when nearby outcomes are backed by
    # realized trigger/critical persistence rather than alert-only policy signals.
    if len(rows) < 50:
        return 1.0, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    weighted = []
    n = len(recent)
    for i, row in enumerate(recent):
        conf = row.get("confidence")
        if conf is None:
            continue
        conf_f = float(conf)
        dist = abs(conf_f - float(raw_conf))
        if dist > (band + 3.0):
            continue

        strict_out = strict_calibration_outcome_horizon(recent, i)
        full_out = calibration_outcome_horizon(recent, i)
        if strict_out is None or full_out is None:
            continue

        recency = 0.991 ** (n - 2 - i)
        proximity = clamp(1.0 - (dist / max(1e-9, (band + 3.0))), 0.30, 1.0)
        w = recency * proximity
        weighted.append((strict_out, full_out, w))

    support = sum(w for _, _, w in weighted)
    if support < 8.0:
        return 1.0, {"status": "insufficient-support", "weightedSupport": round(support, 2), "n": len(weighted)}

    strict_rate = sum(s * w for s, _, w in weighted) / support
    full_rate = sum(f * w for _, f, w in weighted) / support
    if full_rate <= 0:
        return 1.0, {
            "status": "ok",
            "strictRate": round(strict_rate, 3),
            "fullRate": round(full_rate, 3),
            "strictSignalShare": 1.0,
            "weightedSupport": round(support, 2),
        }

    strict_share = clamp(strict_rate / full_rate, 0.0, 1.2)
    factor = 1.0
    if raw_conf >= 66 and strict_share < 0.50:
        factor = 0.72
    elif raw_conf >= 62 and strict_share < 0.62:
        factor = 0.82
    elif strict_share < 0.74:
        factor = 0.90

    # Lighter damping when support is still developing.
    if support < 13.0 and factor < 1.0:
        factor = min(0.94, (factor * 0.65) + 0.35)

    return factor, {
        "status": "ok",
        "strictRate": round(strict_rate, 3),
        "fullRate": round(full_rate, 3),
        "strictSignalShare": round(strict_share, 3),
        "weightedSupport": round(support, 2),
        "window": len(recent),
    }

def confidence_strict_recent_trend_factor(rows, raw_conf, recent_window=70, baseline_window=220, band=7.0):
    # Drift check: if nearby confidence buckets recently rely more on alert-only evidence
    # and strict follow-through weakens vs baseline, taper calibration influence.
    vals = [r for r in rows if r.get("confidence") is not None]
    if len(vals) < 90:
        return 0.9, {"status": "insufficient-history"}

    baseline = vals[-baseline_window:] if len(vals) > baseline_window else vals
    recent = vals[-recent_window:] if len(vals) > recent_window else vals

    def strict_mix(xs):
        weighted = []
        n = len(xs)
        for i, row in enumerate(xs):
            conf = row.get("confidence")
            if conf is None:
                continue
            conf_f = float(conf)
            dist = abs(conf_f - float(raw_conf))
            if dist > (band + 3.0):
                continue

            strict_out = strict_calibration_outcome_horizon(xs, i)
            full_out = calibration_outcome_horizon(xs, i)
            if strict_out is None or full_out is None:
                continue

            recency = 0.992 ** (n - 2 - i)
            proximity = clamp(1.0 - (dist / max(1e-9, (band + 3.0))), 0.25, 1.0)
            w = recency * proximity
            weighted.append((strict_out, full_out, w))

        support = sum(w for _, _, w in weighted)
        if support < 7.0:
            return None

        strict_rate = sum(s * w for s, _, w in weighted) / support
        full_rate = sum(f * w for _, f, w in weighted) / support
        strict_share = clamp((strict_rate / full_rate), 0.0, 1.25) if full_rate > 1e-9 else 1.0
        return {
            "strictRate": strict_rate,
            "fullRate": full_rate,
            "strictShare": strict_share,
            "support": support,
        }

    base = strict_mix(baseline)
    rec = strict_mix(recent)
    if not base or not rec:
        return 0.9, {
            "status": "insufficient-support",
            "baselineSupport": round(base.get("support", 0.0), 2) if base else 0.0,
            "recentSupport": round(rec.get("support", 0.0), 2) if rec else 0.0,
        }

    share_delta = rec["strictShare"] - base["strictShare"]
    strict_rate_delta = rec["strictRate"] - base["strictRate"]

    factor = 1.0
    if rec["strictShare"] <= 0.54 and share_delta <= -0.10:
        factor = 0.66
    elif rec["strictShare"] <= 0.62 and share_delta <= -0.07:
        factor = 0.78
    elif strict_rate_delta <= -0.10:
        factor = 0.84

    support_factor = clamp(min(base["support"], rec["support"]) / 18.0, 0.55, 1.0)
    factor = min(factor, support_factor) if factor < 1.0 else factor

    return factor, {
        "status": "ok",
        "baselineStrictShare": round(base["strictShare"], 3),
        "recentStrictShare": round(rec["strictShare"], 3),
        "strictShareDelta": round(share_delta, 3),
        "baselineStrictRate": round(base["strictRate"], 3),
        "recentStrictRate": round(rec["strictRate"], 3),
        "strictRateDelta": round(strict_rate_delta, 3),
        "baselineSupport": round(base["support"], 2),
        "recentSupport": round(rec["support"], 2),
        "recentWindow": len(recent),
        "baselineWindow": len(baseline),
    }


def confidence_model_empirical_agreement_factor(model_q, empirical):
    if not empirical:
        return 0.9, {"status": "insufficient-empirical"}

    anchor = empirical.get("conservativeQuality")
    if anchor is None:
        anchor = empirical.get("quality")
    if anchor is None:
        return 0.9, {"status": "missing-anchor"}

    support = float(empirical.get("support") or 0.0)
    delta = abs(float(model_q) - float(anchor))
    support_factor = clamp(support / 22.0, 0.45, 1.0)
    disagreement_factor = clamp(1.0 - (delta / 0.22), 0.45, 1.0)
    factor = min(support_factor, disagreement_factor)
    return factor, {
        "status": "ok",
        "modelQ": round(float(model_q), 3),
        "empiricalAnchor": round(float(anchor), 3),
        "delta": round(delta, 3),
        "support": round(support, 1),
    }


def confidence_recent_bucket_alignment_factor(rows, raw_conf, window=120, band=5.0):
    if len(rows) < 45:
        return 0.9, {"status": "insufficient-history"}

    recent = rows[-window:] if len(rows) > window else rows
    vals = []
    n = len(recent)
    for i, row in enumerate(recent):
        conf = row.get("confidence")
        if conf is None:
            continue
        conf_f = float(conf)
        dist = abs(conf_f - float(raw_conf))
        if dist > (band + 2.5):
            continue

        out = calibration_outcome_horizon(recent, i)
        if out is None:
            continue

        proximity = clamp(1.0 - (dist / max(1e-9, (band + 2.5))), 0.20, 1.0)
        recency = 0.994 ** (n - 1 - i)
        w = proximity * recency
        vals.append((float(out), confidence_to_prob(conf_f), w))

    w_sum = sum(w for _, _, w in vals)
    if w_sum < 7.5:
        return 0.9, {"status": "insufficient-support", "weightedSupport": round(w_sum, 2)}

    obs = sum(o * w for o, _, w in vals) / w_sum
    exp = sum(e * w for _, e, w in vals) / w_sum
    gap = obs - exp

    # Positive gap means mapping is underconfident; negative means overconfident.
    # Keep this conservative: primarily damp aggressive calibration when recent local history disagrees.
    if gap <= -0.16:
        factor = 0.52
    elif gap <= -0.10:
        factor = 0.66
    elif gap <= -0.06:
        factor = 0.78
    elif gap >= 0.14:
        factor = 0.92
    else:
        factor = 1.0

    support_factor = clamp(w_sum / 20.0, 0.55, 1.0)
    factor = min(factor, support_factor) if factor < 1.0 else factor
    return factor, {
        "status": "ok",
        "weightedSupport": round(w_sum, 2),
        "observed": round(obs, 3),
        "expected": round(exp, 3),
        "gap": round(gap, 3),
        "window": len(recent),
    }


def confidence_strict_quality_factor(rows, raw_conf, window=150, band=6.0):
    vals = [r for r in rows if r.get("confidence") is not None]
    if len(vals) < 70:
        return 0.9, {"status": "insufficient-history"}

    recent = vals[-window:] if len(vals) > window else vals
    weighted = []
    n = len(recent)
    for i, row in enumerate(recent):
        conf = row.get("confidence")
        if conf is None:
            continue
        conf_f = float(conf)
        dist = abs(conf_f - float(raw_conf))
        if dist > (band + 3.0):
            continue
        out = strict_calibration_outcome_horizon(recent, i)
        if out is None:
            continue

        proximity = clamp(1.0 - (dist / max(1e-9, (band + 3.0))), 0.20, 1.0)
        recency = 0.992 ** (n - 1 - i)
        w = proximity * recency
        weighted.append((float(out), confidence_to_prob(conf_f), w))

    w_sum = sum(w for _, _, w in weighted)
    if w_sum < 7.0:
        return 0.9, {"status": "insufficient-support", "weightedSupport": round(w_sum, 2)}

    observed = sum(o * w for o, _, w in weighted) / w_sum
    expected = sum(e * w for _, e, w in weighted) / w_sum
    gap = observed - expected

    if gap <= -0.15 and raw_conf >= 68:
        factor = 0.56
    elif gap <= -0.10 and raw_conf >= 64:
        factor = 0.68
    elif gap <= -0.06 and raw_conf >= 60:
        factor = 0.80
    else:
        factor = 1.0

    support_factor = clamp(w_sum / 18.0, 0.55, 1.0)
    factor = min(factor, support_factor) if factor < 1.0 else factor

    return factor, {
        "status": "ok",
        "weightedSupport": round(w_sum, 2),
        "observed": round(observed, 3),
        "expected": round(expected, 3),
        "gap": round(gap, 3),
        "window": len(recent),
    }


def confidence_recent_regime_quality_factor(rows, raw_conf, recent_window=56, baseline_window=220, band=6.0):
    vals = [r for r in rows if r.get("confidence") is not None]
    if len(vals) < 90:
        return 0.9, {"status": "insufficient-history"}

    baseline = vals[-baseline_window:] if len(vals) > baseline_window else vals
    recent = vals[-recent_window:] if len(vals) > recent_window else vals

    def weighted_strict_quality(xs):
        weighted = []
        n = len(xs)
        for i, row in enumerate(xs):
            conf = row.get("confidence")
            if conf is None:
                continue
            conf_f = float(conf)
            dist = abs(conf_f - float(raw_conf))
            if dist > (band + 3.0):
                continue
            out = strict_calibration_outcome_horizon(xs, i)
            if out is None:
                continue
            proximity = clamp(1.0 - (dist / max(1e-9, (band + 3.0))), 0.20, 1.0)
            recency = 0.993 ** (n - 1 - i)
            w = proximity * recency
            weighted.append((float(out), confidence_to_prob(conf_f), w))

        support = sum(w for _, _, w in weighted)
        if support < 7.0:
            return None

        observed = sum(o * w for o, _, w in weighted) / support
        expected = sum(e * w for _, e, w in weighted) / support
        return {
            "support": support,
            "observed": observed,
            "expected": expected,
            "gap": observed - expected,
        }

    baseline_q = weighted_strict_quality(baseline)
    recent_q = weighted_strict_quality(recent)
    if not baseline_q or not recent_q:
        return 0.9, {
            "status": "insufficient-support",
            "baselineSupport": round(baseline_q.get("support", 0.0), 2) if baseline_q else 0.0,
            "recentSupport": round(recent_q.get("support", 0.0), 2) if recent_q else 0.0,
        }

    recent_gap = recent_q["gap"]
    baseline_gap = baseline_q["gap"]
    gap_delta = recent_gap - baseline_gap

    factor = 1.0
    if recent_gap <= -0.14 and gap_delta <= -0.08 and raw_conf >= 64:
        factor = 0.56
    elif recent_gap <= -0.10 and gap_delta <= -0.06 and raw_conf >= 60:
        factor = 0.68
    elif recent_gap <= -0.06 and gap_delta <= -0.04:
        factor = 0.82

    support_factor = clamp(min(baseline_q["support"], recent_q["support"]) / 16.0, 0.55, 1.0)
    factor = min(factor, support_factor) if factor < 1.0 else factor
    return factor, {
        "status": "ok",
        "baselineGap": round(baseline_gap, 3),
        "recentGap": round(recent_gap, 3),
        "gapDelta": round(gap_delta, 3),
        "baselineSupport": round(baseline_q["support"], 2),
        "recentSupport": round(recent_q["support"], 2),
        "recentWindow": len(recent),
        "baselineWindow": len(baseline),
    }


def apply_confidence_calibration(raw_conf, cal, rows=None):
    if not cal:
        return raw_conf, {"status": "insufficient-history"}
    q = cal["intercept"] + cal["slope"] * raw_conf
    q = clamp(q, 0.10, 0.92)

    empirical = empirical_quality_details_from_rows(rows or [], raw_conf)
    empirical_q = empirical["quality"] if empirical else None
    empirical_q_cons = empirical.get("conservativeQuality") if empirical else None
    model_q_before_blend = q
    strict_blend_factor, _strict_blend_meta = strict_evidence_factor_from_rows(rows or [])
    cal_strict_blend = cal.get("globalStrictEvidenceFactor") if isinstance(cal, dict) else None
    if not isinstance(cal_strict_blend, (int, float)):
        cal_strict_blend = cal.get("recentStrictEvidenceFactor") if isinstance(cal, dict) else None

    strict_blend_gate = strict_blend_factor
    if isinstance(cal_strict_blend, (int, float)):
        strict_blend_gate = min(strict_blend_gate, clamp(float(cal_strict_blend), 0.45, 1.0))
    if empirical_q is not None:
        # Blend model fit with nearby empirical hit-rate; use conservative estimate when support is thin.
        empirical_weight = 0.20 + 0.30 * empirical.get("confidence", 0.15)
        # If SQLite history is alert-only dominated, keep empirical blend conservative.
        empirical_weight *= clamp(0.60 + (0.40 * strict_blend_gate), 0.55, 1.0)
        empirical_anchor = empirical_q_cons if empirical_q_cons is not None else empirical_q
        q = (q * (1.0 - empirical_weight)) + (empirical_anchor * empirical_weight)

    # Additional shrink toward long-run observed outcome rate when support is narrow.
    # This stabilizes confidence mapping in sparse/tail-light SQLite histories.
    prior_rate = clamp(float(cal.get("observedRate", 0.5)), 0.10, 0.90)
    prior_weight = 0.0
    if rows:
        dist_tmp = confidence_distribution_stats(rows)
        if dist_tmp:
            span = float(dist_tmp.get("span", 0.0))
            tail = min(float(dist_tmp.get("hiCount", 0.0)), float(dist_tmp.get("loCount", 0.0)))
            span_gate = clamp((12.0 - span) / 12.0, 0.0, 0.45)
            tail_gate = clamp((8.0 - tail) / 8.0, 0.0, 0.45)
            prior_weight = max(prior_weight, span_gate, tail_gate)
    eff_tmp = float(cal.get("effectiveSamples", cal.get("samples", 0)) or 0.0)
    if eff_tmp < 55:
        prior_weight = max(prior_weight, clamp((55.0 - eff_tmp) / 80.0, 0.0, 0.35))

    if prior_weight > 0:
        q = (q * (1.0 - prior_weight)) + (prior_rate * prior_weight)

    # Conservative mapping: calibration nudges confidence, never dominates.
    target = round(42 + q * 42)  # 46..81 typical
    base_adj = target - raw_conf

    # Sample-aware damping + fit-quality damping for noisy calibration windows.
    eff_samples = cal.get("effectiveSamples", cal.get("samples", 0))
    sample_factor = clamp(eff_samples / 120.0, 0.35, 1.0)
    fit_factor = clamp(0.22 + cal.get("r2", 0.0), 0.22, 1.0)
    brier = cal.get("brier")
    recent_brier = cal.get("recentBrier")
    reliability_factor = 1.0
    effective_brier = None
    if isinstance(brier, (int, float)) and isinstance(recent_brier, (int, float)):
        effective_brier = (float(brier) * 0.55) + (float(recent_brier) * 0.45)
    elif isinstance(brier, (int, float)):
        effective_brier = float(brier)
    elif isinstance(recent_brier, (int, float)):
        effective_brier = float(recent_brier)
    if effective_brier is not None:
        # Lower factor when historical confidence mapping has poor reliability.
        reliability_factor = clamp((0.30 - effective_brier) / 0.16, 0.35, 1.0)
    fit_factor *= reliability_factor

    recent_lift = cal.get("recentLift")
    recent_lift_factor = 1.0
    if isinstance(recent_lift, (int, float)):
        # If recent confidence separation weakens, taper calibration influence.
        recent_lift_factor = clamp((float(recent_lift) + 0.05) / 0.12, 0.3, 1.0)
        fit_factor *= recent_lift_factor

    dist = confidence_distribution_stats(rows or [])
    distribution_factor = 1.0
    if dist:
        # Thin confidence range or missing tails => avoid overfitting tiny local regimes.
        span_factor = clamp((dist["span"] - 8.0) / 10.0, 0.35, 1.0)
        tail_factor = clamp(min(dist["hiCount"], dist["loCount"]) / 10.0, 0.35, 1.0)
        distribution_factor = min(span_factor, tail_factor)
        fit_factor *= distribution_factor

    monotonicity_factor, monotonicity_meta = confidence_monotonicity_factor(rows or [])
    fit_factor *= monotonicity_factor

    bin_coverage_factor, bin_coverage_meta = confidence_bin_coverage_factor(rows or [])
    fit_factor *= bin_coverage_factor

    window_agreement_factor, window_agreement_meta = confidence_window_agreement_factor(rows or [], raw_conf)
    fit_factor *= window_agreement_factor

    recent_quality_factor, recent_quality_meta = confidence_recent_quality_factor(rows or [], raw_conf)
    fit_factor *= recent_quality_factor

    residual_drift_factor, residual_drift_meta = confidence_residual_drift_factor(rows or [], raw_conf)
    fit_factor *= residual_drift_factor

    recent_support_factor, recent_support_meta = confidence_recent_support_factor(rows or [], raw_conf)
    fit_factor *= recent_support_factor

    strict_local_support_factor, strict_local_support_meta = confidence_strict_local_support_factor(rows or [], raw_conf)
    fit_factor *= strict_local_support_factor

    brier_trend_factor, brier_trend_meta = confidence_brier_trend_factor(rows or [])
    fit_factor *= brier_trend_factor

    recent_brier_stability_factor, recent_brier_stability_meta = confidence_recent_brier_stability_factor(rows or [], raw_conf)
    fit_factor *= recent_brier_stability_factor

    tail_reliability_factor, tail_reliability_meta = confidence_tail_reliability_factor(rows or [])
    fit_factor *= tail_reliability_factor

    outcome_balance_factor, outcome_balance_meta = confidence_outcome_balance_factor(rows or [])
    fit_factor *= outcome_balance_factor

    strict_signal_mix_factor, strict_signal_mix_meta = confidence_strict_signal_mix_factor(rows or [], raw_conf)
    fit_factor *= strict_signal_mix_factor

    strict_evidence_factor, strict_evidence_meta = strict_evidence_factor_from_rows(rows or [])
    fit_factor *= strict_evidence_factor

    # Loader-level strict evidence factors are SQLite-derived and may use widened
    # windows; honor them so weak strict-signal regimes are damped consistently.
    cal_recent_strict_factor = cal.get("recentStrictEvidenceFactor")
    if isinstance(cal_recent_strict_factor, (int, float)):
        fit_factor *= clamp(float(cal_recent_strict_factor), STRICT_RECENT_BLEND_MIN_FACTOR, 1.0)
    cal_global_strict_factor = cal.get("globalStrictEvidenceFactor")
    if isinstance(cal_global_strict_factor, (int, float)):
        fit_factor *= clamp(float(cal_global_strict_factor), 0.45, 1.0)

    cal_hi_conf_strict_factor = cal.get("highConfidenceStrictEvidenceFactor")
    if isinstance(cal_hi_conf_strict_factor, (int, float)):
        fit_factor *= clamp(float(cal_hi_conf_strict_factor), 0.55, 1.0)

    cal_recent_strict_share = cal.get("recentStrictSignalShare")
    recent_strict_share_factor = 1.0
    if isinstance(cal_recent_strict_share, (int, float)):
        share = float(cal_recent_strict_share)
        # If recent SQLite history is alert-only heavy, taper calibration influence
        # at higher confidence levels to reduce optimistic drift.
        if raw_conf >= 64:
            recent_strict_share_factor = clamp((share - 0.11) / 0.22, 0.52, 1.0)
        elif raw_conf >= 60:
            recent_strict_share_factor = clamp((share - 0.10) / 0.24, 0.60, 1.0)
        else:
            recent_strict_share_factor = clamp((share - 0.08) / 0.28, 0.68, 1.0)
        fit_factor *= recent_strict_share_factor

    cal_strict_share_drift_factor = cal.get("strictShareDriftFactor")
    if isinstance(cal_strict_share_drift_factor, (int, float)):
        fit_factor *= clamp(float(cal_strict_share_drift_factor), 0.76, 1.0)

    cal_recent_bin_cov_factor = cal.get("recentBinCoverageFactor")
    if isinstance(cal_recent_bin_cov_factor, (int, float)):
        # Loader metadata remains useful even when row history is sparse/unavailable.
        fit_factor *= clamp(float(cal_recent_bin_cov_factor), 0.55, 1.0)

    cal_global_bin_cov_factor = cal.get("globalBinCoverageFactor")
    if isinstance(cal_global_bin_cov_factor, (int, float)):
        fit_factor *= clamp(float(cal_global_bin_cov_factor), 0.70, 1.0)

    cal_recent_brier_drift_factor = cal.get("recentBrierDriftFactor")
    if isinstance(cal_recent_brier_drift_factor, (int, float)):
        # SQLite loader computes this from base vs recent calibration windows.
        # Keep fit conservative when recent quality drift is negative.
        fit_factor *= clamp(float(cal_recent_brier_drift_factor), 0.78, 1.0)

    cal_recent_strict_brier_penalty_factor = cal.get("recentStrictBrierPenaltyFactor")
    if isinstance(cal_recent_strict_brier_penalty_factor, (int, float)):
        # Loader-level strict high-confidence brier gate from SQLite history.
        # Apply it directly so high-confidence confidence mapping stays quality-first.
        fit_factor *= clamp(float(cal_recent_strict_brier_penalty_factor), 0.55, 1.0)

    cal_hi_conf_strict_brier_drift_factor = cal.get("highConfidenceStrictBrierDriftFactor")
    if isinstance(cal_hi_conf_strict_brier_drift_factor, (int, float)):
        # If recent high-confidence strict Brier drifts worse than baseline,
        # taper fit influence to keep confidence quality conservative.
        fit_factor *= clamp(float(cal_hi_conf_strict_brier_drift_factor), 0.82, 1.0)

    cal_hi_conf_strict_horizon_drift_factor = cal.get("highConfidenceStrictHorizonDriftFactor")
    if isinstance(cal_hi_conf_strict_horizon_drift_factor, (int, float)):
        fit_factor *= clamp(float(cal_hi_conf_strict_horizon_drift_factor), 0.86, 1.0)

    cal_hi_conf_strict_horizon_vol_factor = cal.get("highConfidenceStrictHorizonVolatilityFactor")
    if isinstance(cal_hi_conf_strict_horizon_vol_factor, (int, float)):
        fit_factor *= clamp(float(cal_hi_conf_strict_horizon_vol_factor), 0.88, 1.0)

    cal_strict_recent_outcome_drift_factor = cal.get("strictRecentOutcomeDriftFactor")
    if isinstance(cal_strict_recent_outcome_drift_factor, (int, float)):
        # Loader-level strict drift gate is useful when row history isn't available at apply time.
        fit_factor *= clamp(float(cal_strict_recent_outcome_drift_factor), 0.72, 1.0)

    cal_alert_only_pressure_factor = cal.get("alertOnlyPressureFactor")
    if isinstance(cal_alert_only_pressure_factor, (int, float)):
        # Loader-level SQLite alert-only pressure guard for confidence quality.
        fit_factor *= clamp(float(cal_alert_only_pressure_factor), 0.62, 1.0)

    cal_alert_only_drift_factor = cal.get("alertOnlyPressureDriftFactor")
    if isinstance(cal_alert_only_drift_factor, (int, float)):
        # Loader-level drift guard: if recent alert-only share worsened vs baseline,
        # taper fit influence to reduce false precision in changing regimes.
        fit_factor *= clamp(float(cal_alert_only_drift_factor), 0.82, 1.0)

    cal_recent_runtime_tuning_factor = cal.get("recentRuntimeTuningFactor")
    if isinstance(cal_recent_runtime_tuning_factor, (int, float)):
        # SQLite runtime tuning quality gate (coverage/diversity/timeout health)
        # protects confidence quality when universe expansion conditions deteriorate.
        fit_factor *= clamp(float(cal_recent_runtime_tuning_factor), 0.72, 1.0)

    cal_runtime_regime_drift_factor = cal.get("runtimeRegimeDriftFactor")
    if isinstance(cal_runtime_regime_drift_factor, (int, float)):
        # SQLite drift gate: catches early runtime degradation (coverage slip + timeout pressure)
        # before broader calibration metrics fully deteriorate.
        fit_factor *= clamp(float(cal_runtime_regime_drift_factor), 0.84, 1.0)

    runtime_expansion_guard_factor = 1.0
    runtime_expansion_guard_meta = {"status": "n/a"}
    runtime_meta = cal.get("recentRuntimeTuningMeta") if isinstance(cal.get("recentRuntimeTuningMeta"), dict) else {}
    if runtime_meta:
        expansion_conf = runtime_meta.get("expansionConfidence")
        trend_factor = runtime_meta.get("symbolCoverageTrendExpansionFactor")
        recent_timeout = runtime_meta.get("recentTimeoutRate")
        if isinstance(expansion_conf, (int, float)):
            expansion_gate = clamp(0.76 + (0.24 * float(expansion_conf)), 0.76, 1.0)
            runtime_expansion_guard_factor *= expansion_gate
        if isinstance(trend_factor, (int, float)):
            runtime_expansion_guard_factor *= clamp(float(trend_factor), 0.74, 1.0)
        if isinstance(recent_timeout, (int, float)) and float(recent_timeout) >= 0.16:
            timeout_pressure_gate = clamp(1.0 - ((float(recent_timeout) - 0.16) * 0.8), 0.84, 1.0)
            runtime_expansion_guard_factor *= timeout_pressure_gate
        runtime_expansion_guard_factor = clamp(runtime_expansion_guard_factor, 0.72, 1.0)
        fit_factor *= runtime_expansion_guard_factor
        runtime_expansion_guard_meta = {
            "status": "ok",
            "expansionConfidence": round(float(expansion_conf), 3) if isinstance(expansion_conf, (int, float)) else None,
            "symbolCoverageTrendExpansionFactor": round(float(trend_factor), 3) if isinstance(trend_factor, (int, float)) else None,
            "recentTimeoutRate": round(float(recent_timeout), 3) if isinstance(recent_timeout, (int, float)) else None,
        }

    runtime_history_quality_guard_factor = 1.0
    runtime_history_quality_guard_meta = {"status": "n/a"}
    runtime_history_quality = runtime_meta.get("runtimeHistoryQualityFactor") if runtime_meta else None
    if isinstance(runtime_history_quality, (int, float)):
        runtime_history_quality_guard_factor = clamp(float(runtime_history_quality), RUNTIME_HISTORY_QUALITY_FLOOR, 1.0)
        fit_factor *= runtime_history_quality_guard_factor
        runtime_history_quality_guard_meta = {
            "status": "ok",
            "runtimeHistoryQualityFactor": round(float(runtime_history_quality), 3),
            "budgetMatchMode": runtime_meta.get("budgetMatchMode"),
            "budgetMatchRatio": runtime_meta.get("budgetMatchRatio"),
            "sampleRuns": runtime_meta.get("sampleRuns"),
        }

    runtime_support_guard_factor = 1.0
    runtime_support_guard_meta = {"status": "n/a"}
    runtime_meta = cal.get("recentRuntimeTuningMeta") if isinstance(cal.get("recentRuntimeTuningMeta"), dict) else {}
    if runtime_meta:
        runtime_support = runtime_meta.get("support")
        recent_w = float((cal.get("blendWeights") or {}).get("recent", 0.5)) if isinstance(cal.get("blendWeights"), dict) else 0.5
        if isinstance(runtime_support, (int, float)) and recent_w >= 0.45:
            support_floor = 11.0 + (7.0 * clamp((recent_w - 0.45) / 0.55, 0.0, 1.0))
            runtime_support_guard_factor = clamp(float(runtime_support) / support_floor, 0.86, 1.0)
            fit_factor *= runtime_support_guard_factor
            runtime_support_guard_meta = {
                "status": "ok",
                "support": int(runtime_support),
                "supportFloor": round(support_floor, 2),
                "recentBlendWeight": round(recent_w, 3),
            }

    cal_recent_quality_composite_factor = cal.get("recentQualityCompositeFactor")
    if isinstance(cal_recent_quality_composite_factor, (int, float)):
        # Cross-gate from SQLite strict horizon follow-through + runtime quality.
        # Keeps confidence influence conservative in low-quality/high-friction regimes.
        fit_factor *= clamp(float(cal_recent_quality_composite_factor), 0.58, 1.0)

    cal_recent_hi_conf_strict_support_factor = cal.get("recentHighConfidenceStrictSupportFactor")
    if isinstance(cal_recent_hi_conf_strict_support_factor, (int, float)):
        # Loader-level strict support gate: high-confidence fit should be limited
        # when nearby strict trigger/critical support is thin.
        fit_factor *= clamp(float(cal_recent_hi_conf_strict_support_factor), 0.58, 1.0)

    cal_recent_hi_conf_strict_share_factor = cal.get("recentHighConfidenceStrictShareFactor")
    if isinstance(cal_recent_hi_conf_strict_share_factor, (int, float)):
        # Even with enough absolute rows, a weak strict share in high-confidence
        # SQLite history should damp fit influence to improve realized signal quality.
        fit_factor *= clamp(float(cal_recent_hi_conf_strict_share_factor), 0.56, 1.0)

    cal_recent_window_hi_conf_support_factor = cal.get("recentWindowHighConfidenceSupportFactor")
    if isinstance(cal_recent_window_hi_conf_support_factor, (int, float)):
        # Newest-window high-confidence support gate from SQLite history.
        # This reacts faster to fresh quality decay than full-window support checks.
        fit_factor *= clamp(float(cal_recent_window_hi_conf_support_factor), 0.60, 1.0)

    cal_recent_window_hi_conf_strict_share_factor = cal.get("recentWindowHighConfidenceStrictShareFactor")
    if isinstance(cal_recent_window_hi_conf_strict_share_factor, (int, float)):
        # Newest-window strict-share quality gate for high-confidence rows.
        # Prevents stale history from masking a newly weak strict follow-through regime.
        fit_factor *= clamp(float(cal_recent_window_hi_conf_strict_share_factor), 0.58, 1.0)

    strict_recent_trend_factor, strict_recent_trend_meta = confidence_strict_recent_trend_factor(rows or [], raw_conf)
    fit_factor *= strict_recent_trend_factor

    model_empirical_agreement_factor, model_empirical_agreement_meta = confidence_model_empirical_agreement_factor(model_q_before_blend, empirical)
    fit_factor *= model_empirical_agreement_factor

    recent_bucket_alignment_factor, recent_bucket_alignment_meta = confidence_recent_bucket_alignment_factor(rows or [], raw_conf)
    fit_factor *= recent_bucket_alignment_factor

    strict_quality_factor, strict_quality_meta = confidence_strict_quality_factor(rows or [], raw_conf)
    fit_factor *= strict_quality_factor

    strict_empirical_factor, strict_empirical_factor_meta = confidence_strict_empirical_factor(rows or [], raw_conf)
    fit_factor *= strict_empirical_factor

    recent_regime_quality_factor, recent_regime_quality_meta = confidence_recent_regime_quality_factor(rows or [], raw_conf)
    fit_factor *= recent_regime_quality_factor

    empirical_support_factor = 0.88
    if empirical:
        support = float(empirical.get("support") or 0.0)
        confidence = float(empirical.get("confidence") or 0.0)
        support_gate = clamp(support / 16.0, 0.45, 1.0)
        confidence_gate = clamp(0.55 + (0.45 * confidence), 0.55, 1.0)
        empirical_support_factor = min(support_gate, confidence_gate)
    fit_factor *= empirical_support_factor

    blend_diag = cal.get("blendDiagnostics") if isinstance(cal.get("blendDiagnostics"), dict) else {}
    slope_delta = float(blend_diag.get("slopeDelta", 0.0) or 0.0)
    lift_delta = float(blend_diag.get("liftDelta", 0.0) or 0.0)
    brier_delta = float(blend_diag.get("brierDelta", 0.0) or 0.0)
    stability_factor = 1.0
    if cal.get("mode") == "blended-base-recent":
        # If calibration windows diverge sharply, taper influence to avoid overreacting to unstable history.
        slope_stability = clamp(1.0 - (slope_delta / 0.06), 0.45, 1.0)
        lift_stability = clamp(1.0 - (lift_delta / 0.20), 0.45, 1.0)
        brier_stability = clamp(1.0 - (brier_delta / 0.10), 0.45, 1.0)
        stability_factor = min(slope_stability, lift_stability, brier_stability)
        fit_factor *= stability_factor

    # SQLite history support calibration: if one blend window is thin relative to its weight,
    # damp fit influence so confidence quality remains stable.
    window_support_factor = 1.0
    window_support_meta = {"status": "n/a"}
    cal_recent_eff = cal.get("recentEffectiveSamples")
    cal_base_eff = cal.get("baseEffectiveSamples")
    blend_weights = cal.get("blendWeights") if isinstance(cal.get("blendWeights"), dict) else {}
    if isinstance(cal_recent_eff, (int, float)) and isinstance(cal_base_eff, (int, float)):
        recent_w = float(blend_weights.get("recent", 0.5))
        base_w = float(blend_weights.get("base", 0.5))
        # Higher blend weights require stronger effective support from that window.
        recent_support = clamp(float(cal_recent_eff) / (30.0 + (30.0 * recent_w)), 0.55, 1.0)
        base_support = clamp(float(cal_base_eff) / (50.0 + (35.0 * base_w)), 0.60, 1.0)
        window_support_factor = min(recent_support, base_support)
        fit_factor *= window_support_factor
        window_support_meta = {
            "status": "ok",
            "recentSupport": round(recent_support, 3),
            "baseSupport": round(base_support, 3),
            "recentEffectiveSamples": round(float(cal_recent_eff), 1),
            "baseEffectiveSamples": round(float(cal_base_eff), 1),
            "recentBlendWeight": round(recent_w, 3),
            "baseBlendWeight": round(base_w, 3),
        }

    # Weight-aware strict support gate: if blended calibration leans heavily on
    # the recent window but newest high-confidence strict evidence is thin, damp
    # fit influence to reduce optimistic drift.
    weighted_strict_support_factor = 1.0
    weighted_strict_support_meta = {"status": "n/a"}
    recent_window_strict_support = cal.get("recentWindowHighConfidenceStrictSupport")
    if (
        cal.get("mode") == "blended-base-recent"
        and isinstance(recent_window_strict_support, (int, float))
    ):
        recent_w = float(blend_weights.get("recent", 0.5))
        if recent_w >= 0.40:
            support_floor = 7.0 + (7.0 * clamp((recent_w - 0.40) / 0.60, 0.0, 1.0))
            weighted_strict_support_factor = clamp(float(recent_window_strict_support) / support_floor, 0.62, 1.0)
            fit_factor *= weighted_strict_support_factor
            weighted_strict_support_meta = {
                "status": "ok",
                "recentWindowHighConfidenceStrictSupport": int(recent_window_strict_support),
                "recentBlendWeight": round(recent_w, 3),
                "supportFloor": round(support_floor, 2),
            }

    status = "ok"
    if (
        cal.get("slope", 0.0) <= 0
        or cal.get("lift", 0.0) < 0.03
        or (isinstance(recent_lift, (int, float)) and recent_lift < 0.015)
        or (isinstance(effective_brier, (int, float)) and effective_brier >= 0.27)
        or (dist and (dist["span"] < 10.0 or min(dist["hiCount"], dist["loCount"]) < 4))
        or monotonicity_factor < 0.62
        or bin_coverage_factor < 0.56
        or recent_quality_factor < 0.58
        or residual_drift_factor < 0.58
        or recent_support_factor < 0.58
        or strict_local_support_factor < 0.56
        or brier_trend_factor < 0.62
        or recent_brier_stability_factor < 0.60
        or tail_reliability_factor < 0.52
        or outcome_balance_factor < 0.58
        or strict_signal_mix_factor < 0.58
        or strict_evidence_factor < 0.58
        or (isinstance(cal_hi_conf_strict_factor, (int, float)) and cal_hi_conf_strict_factor < 0.60)
        or (isinstance(cal_recent_strict_brier_penalty_factor, (int, float)) and cal_recent_strict_brier_penalty_factor < 0.62)
        or (isinstance(cal_hi_conf_strict_brier_drift_factor, (int, float)) and cal_hi_conf_strict_brier_drift_factor < 0.86)
        or (isinstance(cal_hi_conf_strict_horizon_drift_factor, (int, float)) and cal_hi_conf_strict_horizon_drift_factor < 0.88)
        or (isinstance(cal_hi_conf_strict_horizon_vol_factor, (int, float)) and cal_hi_conf_strict_horizon_vol_factor < 0.90)
        or (isinstance(cal_alert_only_pressure_factor, (int, float)) and cal_alert_only_pressure_factor < 0.66)
        or (isinstance(cal_alert_only_drift_factor, (int, float)) and cal_alert_only_drift_factor < 0.88)
        or (isinstance(cal_recent_runtime_tuning_factor, (int, float)) and cal_recent_runtime_tuning_factor < 0.82)
        or (isinstance(cal_runtime_regime_drift_factor, (int, float)) and cal_runtime_regime_drift_factor < 0.88)
        or (isinstance(cal_recent_hi_conf_strict_share_factor, (int, float)) and cal_recent_hi_conf_strict_share_factor < 0.60)
        or (isinstance(cal_recent_window_hi_conf_support_factor, (int, float)) and cal_recent_window_hi_conf_support_factor < 0.64)
        or (isinstance(cal_recent_window_hi_conf_strict_share_factor, (int, float)) and cal_recent_window_hi_conf_strict_share_factor < 0.60)
        or strict_recent_trend_factor < 0.58
        or empirical_support_factor < 0.52
        or recent_bucket_alignment_factor < 0.56
        or strict_quality_factor < 0.58
        or strict_empirical_factor < 0.58
        or recent_regime_quality_factor < 0.58
        or window_support_factor < 0.58
        or runtime_expansion_guard_factor < 0.76
        or weighted_strict_support_factor < 0.64
    ):
        # Inverted/flat fit, weak recent separation, or high error => weak calibration signal.
        status = "weak-signal"
        fit_factor = min(fit_factor, 0.35)

    adj = clamp(round(base_adj * sample_factor * fit_factor), -6, 5)
    if status == "weak-signal":
        adj = clamp(adj, -2, 2)
        if adj > 0:
            # Weak calibration signal should never inflate confidence.
            adj = 0

    if empirical and empirical.get("support", 0) < 6 and adj > 0:
        # Sparse local support can still generate optimistic noise; avoid upward drift.
        adj = 0

    regime_adj, regime_meta = confidence_regime_adjustment(rows or [], raw_conf)
    if isinstance(regime_adj, int) and regime_adj != 0:
        # Regime gate only applies a small correction from recent realized hit-rate drift.
        adj = int(clamp(adj + regime_adj, -6, 5))
        if status == "weak-signal":
            adj = int(clamp(adj, -2, 2))

    overconf_penalty, overconf_meta = confidence_overconfidence_penalty(rows or [], raw_conf)
    if isinstance(overconf_penalty, int) and overconf_penalty < 0:
        # If recent high-confidence buckets are over-predicting outcomes, damp confidence further.
        adj = int(clamp(adj + overconf_penalty, -6, 5))
        if status == "weak-signal":
            adj = int(clamp(adj, -2, 2))

    local_adj, local_meta = confidence_local_residual_adjustment(rows or [], raw_conf)
    if isinstance(local_adj, int) and local_adj != 0:
        # Local neighborhood residual catches confidence drift around current score.
        adj = int(clamp(adj + local_adj, -6, 5))
        if status == "weak-signal":
            adj = int(clamp(adj, -2, 2))

    alert_precision_adj, alert_precision_meta = confidence_alert_precision_adjustment(rows or [], raw_conf)
    if isinstance(alert_precision_adj, int) and alert_precision_adj < 0:
        # If recent fired alerts are underperforming, taper high-confidence inflation.
        adj = int(clamp(adj + alert_precision_adj, -6, 5))
        if status == "weak-signal":
            adj = int(clamp(adj, -2, 2))

    high_bucket_adj, high_bucket_meta = confidence_high_bucket_precision_adjustment(rows or [], raw_conf)
    if isinstance(high_bucket_adj, int) and high_bucket_adj < 0:
        # Strict high-confidence precision check (trigger/critical only) for anti-overfit damping.
        adj = int(clamp(adj + high_bucket_adj, -6, 5))
        if status == "weak-signal":
            adj = int(clamp(adj, -2, 2))

    runtime_hist_adj, runtime_hist_meta = confidence_runtime_history_adjustment(rows or [], raw_conf)
    if isinstance(runtime_hist_adj, int) and runtime_hist_adj < 0:
        # SQLite runtime stress gate: damp confidence when high-confidence rows underperform
        # during timeout / low-breadth regimes.
        adj = int(clamp(adj + runtime_hist_adj, -6, 5))
        if status == "weak-signal":
            adj = int(clamp(adj, -2, 2))

    strict_emp_penalty, strict_emp_meta = confidence_strict_empirical_penalty(rows or [], raw_conf)
    if isinstance(strict_emp_penalty, int) and strict_emp_penalty < 0:
        # Nearby strict empirical underperformance in SQLite history should directly damp confidence.
        adj = int(clamp(adj + strict_emp_penalty, -6, 5))
        if status == "weak-signal":
            adj = int(clamp(adj, -2, 2))

    out = int(clamp(raw_conf + adj, 40, 85))
    return out, {
        "status": status,
        "mode": cal.get("mode", "single-window"),
        "blendWeights": cal.get("blendWeights"),
        "samples": cal["samples"],
        "observedRate": round(cal["observedRate"], 3),
        "qualityEstimate": round(q, 3),
        "empiricalQuality": round(empirical_q, 3) if empirical_q is not None else None,
        "empiricalConservativeQuality": round(empirical_q_cons, 3) if empirical_q_cons is not None else None,
        "empiricalSupport": empirical.get("support") if empirical else None,
        "empiricalStderr": empirical.get("stderr") if empirical else None,
        "priorShrinkWeight": round(prior_weight, 3),
        "regimeAdjustment": regime_adj,
        "regimeMeta": regime_meta,
        "overconfidencePenalty": overconf_penalty,
        "overconfidenceMeta": overconf_meta,
        "localResidualAdjustment": local_adj,
        "localResidualMeta": local_meta,
        "alertPrecisionAdjustment": alert_precision_adj,
        "alertPrecisionMeta": alert_precision_meta,
        "highBucketPrecisionAdjustment": high_bucket_adj,
        "highBucketPrecisionMeta": high_bucket_meta,
        "runtimeHistoryAdjustment": runtime_hist_adj,
        "runtimeHistoryMeta": runtime_hist_meta,
        "strictEmpiricalPenalty": strict_emp_penalty,
        "strictEmpiricalMeta": strict_emp_meta,
        "adjustment": int(adj),
        "sampleFactor": round(sample_factor, 3),
        "fitR2": round(cal.get("r2", 0.0), 3),
        "fitFactor": round(fit_factor, 3),
        "reliabilityFactor": round(reliability_factor, 3),
        "recentLift": cal.get("recentLift"),
        "recentLiftFactor": round(recent_lift_factor, 3),
        "distributionFactor": round(distribution_factor, 3),
        "distributionStats": dist,
        "stabilityFactor": round(stability_factor, 3),
        "windowSupportFactor": round(window_support_factor, 3),
        "windowSupportMeta": window_support_meta,
        "runtimeExpansionGuardFactor": round(runtime_expansion_guard_factor, 3),
        "runtimeExpansionGuardMeta": runtime_expansion_guard_meta,
        "runtimeHistoryQualityGuardFactor": round(runtime_history_quality_guard_factor, 3),
        "runtimeHistoryQualityGuardMeta": runtime_history_quality_guard_meta,
        "runtimeSupportGuardFactor": round(runtime_support_guard_factor, 3),
        "runtimeSupportGuardMeta": runtime_support_guard_meta,
        "weightedStrictSupportFactor": round(weighted_strict_support_factor, 3),
        "weightedStrictSupportMeta": weighted_strict_support_meta,
        "monotonicityFactor": round(monotonicity_factor, 3),
        "monotonicityMeta": monotonicity_meta,
        "binCoverageFactor": round(bin_coverage_factor, 3),
        "binCoverageMeta": bin_coverage_meta,
        "windowAgreementFactor": round(window_agreement_factor, 3),
        "windowAgreementMeta": window_agreement_meta,
        "recentQualityFactor": round(recent_quality_factor, 3),
        "recentQualityMeta": recent_quality_meta,
        "residualDriftFactor": round(residual_drift_factor, 3),
        "residualDriftMeta": residual_drift_meta,
        "recentSupportFactor": round(recent_support_factor, 3),
        "recentSupportMeta": recent_support_meta,
        "strictLocalSupportFactor": round(strict_local_support_factor, 3),
        "strictLocalSupportMeta": strict_local_support_meta,
        "brierTrendFactor": round(brier_trend_factor, 3),
        "brierTrendMeta": brier_trend_meta,
        "recentBrierStabilityFactor": round(recent_brier_stability_factor, 3),
        "recentBrierStabilityMeta": recent_brier_stability_meta,
        "tailReliabilityFactor": round(tail_reliability_factor, 3),
        "tailReliabilityMeta": tail_reliability_meta,
        "outcomeBalanceFactor": round(outcome_balance_factor, 3),
        "outcomeBalanceMeta": outcome_balance_meta,
        "strictSignalMixFactor": round(strict_signal_mix_factor, 3),
        "strictSignalMixMeta": strict_signal_mix_meta,
        "strictEvidenceFactor": round(strict_evidence_factor, 3),
        "strictEvidenceMeta": strict_evidence_meta,
        "strictBlendGate": round(strict_blend_gate, 3),
        "calRecentStrictEvidenceFactor": round(cal_recent_strict_factor, 3) if isinstance(cal_recent_strict_factor, (int, float)) else None,
        "calGlobalStrictEvidenceFactor": round(cal_global_strict_factor, 3) if isinstance(cal_global_strict_factor, (int, float)) else None,
        "calHighConfidenceStrictEvidenceFactor": round(cal_hi_conf_strict_factor, 3) if isinstance(cal_hi_conf_strict_factor, (int, float)) else None,
        "calRecentStrictSignalShare": round(cal_recent_strict_share, 3) if isinstance(cal_recent_strict_share, (int, float)) else None,
        "calStrictShareDriftFactor": round(cal_strict_share_drift_factor, 3) if isinstance(cal_strict_share_drift_factor, (int, float)) else None,
        "recentStrictShareFactor": round(recent_strict_share_factor, 3),
        "calHighConfidenceStrictEvidenceMeta": cal.get("highConfidenceStrictEvidenceMeta") if isinstance(cal, dict) else None,
        "calRecentBinCoverageFactor": round(cal_recent_bin_cov_factor, 3) if isinstance(cal_recent_bin_cov_factor, (int, float)) else None,
        "calGlobalBinCoverageFactor": round(cal_global_bin_cov_factor, 3) if isinstance(cal_global_bin_cov_factor, (int, float)) else None,
        "calRecentBrierDriftFactor": round(cal_recent_brier_drift_factor, 3) if isinstance(cal_recent_brier_drift_factor, (int, float)) else None,
        "calRecentStrictBrierPenaltyFactor": round(cal_recent_strict_brier_penalty_factor, 3) if isinstance(cal_recent_strict_brier_penalty_factor, (int, float)) else None,
        "calRecentStrictBrierPenaltyBrier": cal.get("recentStrictBrierPenaltyBrier") if isinstance(cal, dict) else None,
        "calHighConfidenceStrictBrierDriftFactor": round(cal_hi_conf_strict_brier_drift_factor, 3) if isinstance(cal_hi_conf_strict_brier_drift_factor, (int, float)) else None,
        "calHighConfidenceStrictBrierDriftMeta": cal.get("highConfidenceStrictBrierDriftMeta") if isinstance(cal, dict) else None,
        "calHighConfidenceStrictHorizonDriftFactor": round(cal_hi_conf_strict_horizon_drift_factor, 3) if isinstance(cal_hi_conf_strict_horizon_drift_factor, (int, float)) else None,
        "calHighConfidenceStrictHorizonDriftMeta": cal.get("highConfidenceStrictHorizonDriftMeta") if isinstance(cal, dict) else None,
        "calHighConfidenceStrictHorizonVolatilityFactor": round(cal_hi_conf_strict_horizon_vol_factor, 3) if isinstance(cal_hi_conf_strict_horizon_vol_factor, (int, float)) else None,
        "calHighConfidenceStrictHorizonVolatilityMeta": cal.get("highConfidenceStrictHorizonVolatilityMeta") if isinstance(cal, dict) else None,
        "calStrictRecentOutcomeDriftFactor": round(cal_strict_recent_outcome_drift_factor, 3) if isinstance(cal_strict_recent_outcome_drift_factor, (int, float)) else None,
        "calStrictRecentOutcomeDriftMeta": cal.get("strictRecentOutcomeDriftMeta") if isinstance(cal, dict) else None,
        "calAlertOnlyPressureFactor": round(cal_alert_only_pressure_factor, 3) if isinstance(cal_alert_only_pressure_factor, (int, float)) else None,
        "calAlertOnlyPressureMeta": cal.get("alertOnlyPressureMeta") if isinstance(cal, dict) else None,
        "calAlertOnlyPressureDriftFactor": round(cal_alert_only_drift_factor, 3) if isinstance(cal_alert_only_drift_factor, (int, float)) else None,
        "calAlertOnlyPressureDriftMeta": cal.get("alertOnlyPressureDriftMeta") if isinstance(cal, dict) else None,
        "calRecentRuntimeTuningFactor": round(cal_recent_runtime_tuning_factor, 3) if isinstance(cal_recent_runtime_tuning_factor, (int, float)) else None,
        "calRecentRuntimeTuningMeta": cal.get("recentRuntimeTuningMeta") if isinstance(cal, dict) else None,
        "calRuntimeRegimeDriftFactor": round(cal_runtime_regime_drift_factor, 3) if isinstance(cal_runtime_regime_drift_factor, (int, float)) else None,
        "calRuntimeRegimeDriftMeta": cal.get("runtimeRegimeDriftMeta") if isinstance(cal, dict) else None,
        "calRecentHighConfidenceStrictShareFactor": round(cal_recent_hi_conf_strict_share_factor, 3) if isinstance(cal_recent_hi_conf_strict_share_factor, (int, float)) else None,
        "calRecentWindowHighConfidenceSupportFactor": round(cal_recent_window_hi_conf_support_factor, 3) if isinstance(cal_recent_window_hi_conf_support_factor, (int, float)) else None,
        "calRecentWindowHighConfidenceStrictShareFactor": round(cal_recent_window_hi_conf_strict_share_factor, 3) if isinstance(cal_recent_window_hi_conf_strict_share_factor, (int, float)) else None,
        "strictRecentTrendFactor": round(strict_recent_trend_factor, 3),
        "strictRecentTrendMeta": strict_recent_trend_meta,
        "modelEmpiricalAgreementFactor": round(model_empirical_agreement_factor, 3),
        "modelEmpiricalAgreementMeta": model_empirical_agreement_meta,
        "recentBucketAlignmentFactor": round(recent_bucket_alignment_factor, 3),
        "recentBucketAlignmentMeta": recent_bucket_alignment_meta,
        "strictQualityFactor": round(strict_quality_factor, 3),
        "strictQualityMeta": strict_quality_meta,
        "strictEmpiricalFactor": round(strict_empirical_factor, 3),
        "strictEmpiricalFactorMeta": strict_empirical_factor_meta,
        "recentRegimeQualityFactor": round(recent_regime_quality_factor, 3),
        "recentRegimeQualityMeta": recent_regime_quality_meta,
        "empiricalSupportFactor": round(empirical_support_factor, 3),
        "effectiveSamples": eff_samples,
        "brier": brier,
        "recentBrier": recent_brier,
        "effectiveBrier": round(effective_brier, 4) if isinstance(effective_brier, (int, float)) else None,
        "weightedSamples": cal.get("weightedSum"),
        "lift": cal.get("lift"),
        "hiRate": cal.get("hiRate"),
        "loRate": cal.get("loRate"),
    }


def build_universe_play_candidates(leaders, laggards, max_per_side=2):
    candidates = []
    for row in (laggards or [])[:max_per_side]:
        t = row.get("ticker")
        r1 = row.get("r1")
        if t:
            candidates.append({
                "ticker": t,
                "bias": "bearish",
                "idea": "put_debit_spread_bias",
                "reason": f"universe laggard r1={r1}",
            })
    for row in (leaders or [])[:max_per_side]:
        t = row.get("ticker")
        r1 = row.get("r1")
        if t:
            candidates.append({
                "ticker": t,
                "bias": "bullish",
                "idea": "call_debit_spread_bias",
                "reason": f"universe leader r1={r1}",
            })
    return candidates


def main():
    run_started_mono = time.monotonic()
    _write_heartbeat_progress("bootstrap", {"elapsedSec": 0.0}, force_log=True)
    quotes = {}
    hist = {}
    data_errors = []
    data_error_details = []
    for k, v in SYMS.items():
        try:
            quotes[k] = parse_quote(v)
        except Exception as e:
            quotes[k] = None
            data_errors.append(f"quote:{k}")
            data_error_details.append({"source": "quote", "symbol": k, "error": _err_text(e)})
        try:
            hist[k] = parse_daily(v)
        except Exception as e:
            hist[k] = []
            data_errors.append(f"daily:{k}")
            data_error_details.append({"source": "daily", "symbol": k, "error": _err_text(e)})

    slv = quotes.get("SLV")
    triggers = []
    drivers = []
    slv_hist = hist["SLV"]

    spy_closes = [x["close"] for x in hist["SPY"]]
    if len(spy_closes) >= 61:
        r = returns(spy_closes)
        rv20 = statistics.pstdev(r[-20:]) * math.sqrt(252) * 100
        rv60 = statistics.pstdev(r[-60:]) * math.sqrt(252) * 100
        if rv20 > rv60 * 1.25:
            triggers.append(f"Vol regime shift proxy: SPY RV20 {rv20:.1f}% > 1.25x RV60 {rv60:.1f}%")
        drivers.append(f"SPY RV20 {rv20:.1f}% vs RV60 {rv60:.1f}%")

    vixy_hist = hist.get("VIXY", [])
    if len(vixy_hist) >= 21:
        vixy_closes = [x["close"] for x in vixy_hist]
        vixy_ret = returns(vixy_closes)
        if len(vixy_ret) >= 20:
            vixy_z = 0.0
            mean20 = statistics.fmean(vixy_ret[-20:])
            std20 = statistics.pstdev(vixy_ret[-20:])
            if std20 > 1e-9:
                vixy_z = (vixy_ret[-1] - mean20) / std20
            if vixy_z >= 2.0:
                triggers.append(f"Vol regime shift proxy: VIXY return z-score {vixy_z:.2f} (>= 2.0)")
            drivers.append(f"VIXY 1d return z-score {vixy_z:.2f}")

    # SLV stays as macro context only. It no longer seeds trade triggers.
    if slv and len(slv_hist) >= 21 and slv["volume"]:
        vols = [x["volume"] for x in slv_hist[-21:-1] if x["volume"]]
        if vols:
            avg20 = statistics.fmean(vols)
            ratio = slv["volume"] / avg20 if avg20 else 0
            if ratio >= 1.8:
                drivers.append(f"SLV macro context: volume {ratio:.2f}x vs 20d")
    slv_r = returns([x["close"] for x in slv_hist])
    for k in ("SPY", "QQQ", "UUP", "UDN", "TLT"):
        r2 = returns([x["close"] for x in hist[k]])
        c20 = corr(slv_r[-20:], r2[-20:]) if len(slv_r) >= 20 and len(r2) >= 20 else None
        c60 = corr(slv_r[-60:], r2[-60:]) if len(slv_r) >= 60 and len(r2) >= 60 else None
        if c20 is not None and c60 is not None:
            delta = abs(c20 - c60)
            if delta >= 0.35:
                drivers.append(f"SLV macro corr shift vs {k}: 20d {c20:+.2f} vs 60d {c60:+.2f}")

    mp = market_profile_spy(hist.get("SPY", []), bins=24, lookback=60)
    if mp:
        drivers.append(f"SPY profile POC {mp['poc']} | VA {mp['val']}-{mp['vah']}")

    state = load_state()
    state.setdefault("universeBucketFailStreak", universe_bucket_defaults(0))
    state.setdefault("universeStableRuns", 0)
    state.setdefault("optionsBucketOffsets", options_scan_bucket_defaults(0))
    state.setdefault("optionsLastWatchSymbols", [])
    state.setdefault("optionsUniverseOffset", 0)
    today = datetime.now().strftime("%Y-%m-%d")
    if state.get("date") != today:
        state = {
            "date": today,
            "alertsSent": 0,
            "prevConfidence": 52,
            "optionsBucketOffsets": state.get("optionsBucketOffsets", options_scan_bucket_defaults(0)),
            "optionsLastWatchSymbols": state.get("optionsLastWatchSymbols", []),
            "optionsUniverseOffset": state.get("optionsUniverseOffset", 0),
            "universeOffsets": state.get("universeOffsets", universe_bucket_defaults(0)),
            "universeBatchSize": state.get("universeBatchSize", 8),
            "universeBucketCursor": state.get("universeBucketCursor", 0),
            "universeTimeoutStreak": state.get("universeTimeoutStreak", 0),
            "universeBudgetPressure": state.get("universeBudgetPressure", 0),
            "universeBucketFailStreak": state.get("universeBucketFailStreak", universe_bucket_defaults(0)),
            "universeLastAlloc": state.get("universeLastAlloc", universe_bucket_defaults(0)),
            "universeStableRuns": state.get("universeStableRuns", 0),
            "universeDeepenCap": state.get("universeDeepenCap", UNIVERSE_DAILY_DEEPEN_LIMIT),
            "universeBucketStarvation": state.get("universeBucketStarvation", universe_bucket_defaults(0.0)),
        }

    run_ts_utc = datetime.now(timezone.utc)
    _write_heartbeat_progress(
        "pre-options-scan",
        {
            "elapsedSec": round(float(time.monotonic() - run_started_mono), 1),
            "quoteErrors": int(sum(1 for x in data_errors if str(x).startswith("quote:"))),
            "dailyErrors": int(sum(1 for x in data_errors if str(x).startswith("daily:"))),
        },
        force_log=True,
    )
    options_symbols, options_scan_meta = build_options_scan_universe(
        OPTIONS_FLOW_SYMBOLS or (PRIMARY_MARKET_PROXY_SYMBOL,),
        state,
    )
    options_universe = collect_options_universe(options_symbols, run_ts_utc)
    options_primary = options_universe.get("primary") or {}
    options_watchlist = options_universe.get("watchlist") or []
    options_all_rows = options_universe.get("allRows") or []
    options_trigger_candidates = options_universe.get("triggerCandidates") or []
    options_by_symbol = options_universe.get("bySymbol") or {}
    options_contract_rows_by_symbol = options_universe.get("contractRowsBySymbol") or {}
    options_scan_notes = options_universe.get("notes") or []
    options_scan_policy = options_universe.get("scanPolicy") or {}
    options_scan_stats = options_universe.get("scanStats") or {}
    options_scan_persistence = store_options_universe_scan_rows(run_ts_utc, options_all_rows, options_by_symbol)
    options_contract_persistence = store_options_contract_snapshots(
        run_ts_utc,
        options_contract_rows_by_symbol,
        options_by_symbol,
    )
    options_trigger_followups = evaluate_options_trigger_followups(
        options_by_symbol,
        run_ts_utc,
        contract_rows_by_symbol=options_contract_rows_by_symbol,
    )

    options_mode = str(options_primary.get("mode") or "fallback-proxy")
    options_state = str(options_primary.get("state") or "OFF")
    options_summary = dict(options_primary.get("summary") or {})
    options_free_score = int(options_primary.get("freeScore") or 0)
    options_primary_symbol = str(options_primary.get("symbol") or PRIMARY_MARKET_PROXY_SYMBOL)
    focus_symbol = options_primary_symbol
    if options_trigger_candidates:
        focus_symbol = str(options_trigger_candidates[0].get("symbol") or options_primary_symbol)
    else:
        for row in options_watchlist:
            if row.get("trigger"):
                focus_symbol = str(row.get("symbol") or options_primary_symbol)
                break
    triggered_watch_symbols = [
        str(row.get("symbol") or "").upper()
        for row in options_trigger_candidates
        if row.get("trigger")
    ]
    if triggered_watch_symbols:
        state["optionsLastWatchSymbols"] = _dedupe_symbols(triggered_watch_symbols)[:OPTIONS_CONFIRMATION_TOP]
    else:
        state["optionsLastWatchSymbols"] = _dedupe_symbols(
            [row.get("symbol") for row in options_watchlist[:OPTIONS_CONFIRMATION_TOP]]
        )[:OPTIONS_CONFIRMATION_TOP]

    if not options_summary:
        options_summary = {
            "symbol": options_primary_symbol,
            "source": "fallback-proxy",
            "state": "OFF",
            "freeScore": 0,
            "sourceFreshness": "unknown",
            "sourceSessionDate": run_ts_utc.date().isoformat(),
            "sourceAgeMinutes": None,
            "priorSessionGrace": False,
            "weekendPriorSession": False,
            "openingGraceWindow": bool(_is_market_opening_grace_window(run_ts_utc)),
            "callPremiumNotional": 0.0,
            "putPremiumNotional": 0.0,
            "putCallPremium": None,
            "totalPremiumNotional": 0.0,
            "note": "No live options chain available on this run",
        }

    if options_watchlist:
        top = options_watchlist[0]
        top_bias = str(top.get("bias") or "neutral").lower()
        drivers.append(
            f"Options watchlist top {top.get('symbol')}[{top.get('state')}] longDTE vol {top.get('longDteTotalVol', 0)} "
            f"pcv {top.get('longDtePutCallVol')} bias {top_bias}"
        )
    if options_trigger_candidates:
        top_trigger = options_trigger_candidates[0]
        drivers.append(
            f"Options full-scan trigger lead {top_trigger.get('symbol')} score {top_trigger.get('anomalyScore')} "
            f"bias {top_trigger.get('bias')} longDTE vol {top_trigger.get('longDteTotalVol', 0)}"
        )
        seen_triggers = set(triggers)
        for row in options_trigger_candidates[:OPTIONS_CONFIRMATION_TOP]:
            trigger = row.get("trigger")
            if trigger and trigger not in seen_triggers:
                triggers.append(trigger)
                seen_triggers.add(trigger)
    elif options_watchlist:
        seen_triggers = set(triggers)
        for row in options_watchlist[:OPTIONS_CONFIRMATION_TOP]:
            trigger = row.get("trigger")
            if trigger and trigger not in seen_triggers:
                triggers.append(trigger)
                seen_triggers.add(trigger)
    strict_issues = strict_data_issues(
        quotes=quotes,
        hist=hist,
        data_errors=data_errors,
        options_state=options_state,
        options_mode=options_mode,
        options_summary=options_summary,
    )
    http_provider_stats = _provider_stats_snapshot()
    if STRICT_DATA_MODE and strict_issues:
        fail_payload = {
            "status": "error",
            "kind": "strict-data-gate",
            "asOf": datetime.now(timezone.utc).isoformat(),
            "executionMode": EXECUTION_MODE,
            "strictDataMode": True,
            "issues": strict_issues,
            "dataQuality": {"errors": data_errors, "errorCount": len(data_errors), "details": data_error_details},
            "optionsState": options_state,
            "optionsMode": options_mode,
            "optionsPrimarySymbol": options_primary_symbol,
            "focusSymbol": focus_symbol,
            "optionsScanUniverse": options_symbols,
            "optionsScanMeta": options_scan_meta,
            "optionsScanPolicy": options_scan_policy,
            "optionsScanStats": options_scan_stats,
            "optionsScanPersistence": options_scan_persistence,
            "optionsContractPersistence": options_contract_persistence,
            "optionsSummary": options_summary,
            "optionsWatchlist": options_watchlist,
            "optionsTriggerCandidates": options_trigger_candidates,
            "optionsUniverseBySymbol": options_by_symbol,
            "optionsTriggerFollowups": options_trigger_followups,
            "httpProviderStats": http_provider_stats,
            "requiredSymbols": STRICT_REQUIRED_SYMBOLS,
            "requiredHistoryBars": STRICT_REQUIRED_HIST_BARS,
            "notes": [
                "Fail-fast strict data mode blocked this run.",
                "Set HB_STRICT_DATA_MODE=0 only if you intentionally want degraded proxy behavior.",
            ],
        }
        if options_scan_notes:
            fail_payload.setdefault("notes", []).extend(options_scan_notes)
        if options_scan_persistence.get("error"):
            fail_payload.setdefault("notes", []).append(
                f"Options scan persistence warning: {options_scan_persistence.get('error')}"
            )
        _write_heartbeat_progress(
            "strict-data-gate-fail",
            {
                "elapsedSec": round(float(time.monotonic() - run_started_mono), 1),
                "issues": strict_issues,
                "optionsState": options_state,
                "optionsMode": options_mode,
                "scanStats": options_scan_stats,
            },
            force_log=True,
        )
        error_written, error_write_err = write_latest_error_snapshot(fail_payload)
        if not error_written:
            fail_payload.setdefault("notes", []).append(
                f"Latest strict error snapshot write warning: {error_write_err or 'unknown error'}"
            )
        print(json.dumps(fail_payload))
        sys.exit(STRICT_FAIL_EXIT_CODE)

    paid_data_gaps = []
    if options_state != "ON_FREE":
        paid_data_gaps.append("Options flow quality limited (proxy/fallback or degraded free chain). Cross-check with additional free sources before acting.")
    if data_errors:
        paid_data_gaps.append("Data continuity incomplete on some symbols; re-run and verify against alternate free feeds.")
    raw_conf, confidence_composite = compute_confidence_composite(
        triggers=triggers,
        focus_symbol=focus_symbol,
        options_state=options_state,
        options_summary=options_summary,
        options_watchlist=options_watchlist,
        quotes=quotes,
        hist=hist,
        mp=mp,
        data_errors=data_errors,
    )

    # SQLite-backed confidence calibration + runtime tuning from recent history
    cal_meta = {"status": "db-unavailable"}
    runtime_tuning = {"batchCeiling": UNIVERSE_BATCH_CEILING_DEFAULT, "deepenCap": UNIVERSE_DAILY_DEEPEN_LIMIT, "coverageBias": {}, "timeoutRate": 0.0, "sampleRuns": 0, "recommendedBucketMaxShare": UNIVERSE_BUCKET_MAX_SHARE_NORMAL}
    try:
        conn = init_db()
        cal, cal_rows = load_confidence_calibration(conn)
        runtime_tuning = load_universe_runtime_tuning(conn)
        conn.close()
        raw_conf, cal_meta = apply_confidence_calibration(raw_conf, cal, cal_rows)
    except Exception as e:
        cal_meta = {"status": "error", "error": _err_text(e)}

    state["universeBatchCeiling"] = runtime_tuning.get("batchCeiling", UNIVERSE_BATCH_CEILING_DEFAULT)
    state["universeDeepenCap"] = runtime_tuning.get("deepenCap", UNIVERSE_DAILY_DEEPEN_LIMIT)
    state["universeCoverageBias"] = runtime_tuning.get("coverageBias", {})
    state["universeBucketReliability"] = runtime_tuning.get("coverageHealth", {})
    state["universeBucketStarvation"] = runtime_tuning.get("starvationRates", {})
    state["universeSoftBudgetUtilization"] = runtime_tuning.get("softBudgetUtilization", UNIVERSE_SOFT_BUDGET_UTILIZATION)
    state["universeMinAttemptsPerBucket"] = int(clamp(runtime_tuning.get("minAttemptsPerBucket", UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED), UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED, UNIVERSE_TARGET_MIN_ATTEMPTS_NORMAL))
    state["universeBucketMaxShare"] = float(clamp(runtime_tuning.get("recommendedBucketMaxShare", UNIVERSE_BUCKET_MAX_SHARE_NORMAL), 0.40, UNIVERSE_BUCKET_MAX_SHARE_STRESSED))
    state["universeRecentTimeoutRate"] = float(clamp(runtime_tuning.get("timeoutRate", 0.0), 0.0, 1.0))
    state["universeRecentAttemptedCoverageRatio"] = runtime_tuning.get("recentAttemptedCoverageRatio")
    state["universeRecentProcessedRatio"] = runtime_tuning.get("recentProcessedRatio")
    state["universeRecentMaxBucketShareAvg"] = runtime_tuning.get("recentMaxBucketShareAvg")
    state["universeRecentSymbolDiversityRatio"] = runtime_tuning.get("recentSymbolDiversityRatio")
    state["universeAttemptedCoverageTrend"] = runtime_tuning.get("attemptedCoverageTrend")
    state["universeProcessedRatioTrend"] = runtime_tuning.get("processedRatioTrend")
    state["universeRuntimeSampleRuns"] = int(runtime_tuning.get("sampleRuns", 0) or 0)

    rec_batch = runtime_tuning.get("recommendedBatchSize")
    if isinstance(rec_batch, (int, float)):
        current_batch = int(state.get("universeBatchSize", UNIVERSE_SCAN_BATCH_SIZE))
        ceiling = int(state.get("universeBatchCeiling", UNIVERSE_BATCH_CEILING_DEFAULT))
        target_batch = int(clamp(rec_batch, UNIVERSE_BATCH_MIN_STRESSED, ceiling))
        state["universeBatchSize"] = step_toward(current_batch, target_batch, step=1)

    prev_conf = state.get("prevConfidence", 52)
    conf = round(prev_conf * 0.72 + raw_conf * 0.28)
    state["prevConfidence"] = conf
    confidence_composite["postCalibrationConfidence"] = int(raw_conf)
    confidence_composite["smoothedConfidence"] = int(conf)
    confidence_composite["smoothing"] = {
        "prevConfidence": int(prev_conf),
        "rawWeight": 0.28,
        "prevWeight": 0.72,
    }

    scorecard_summary_runtime = load_scorecard_summary(
        lookback_days=SCORECARD_LOOKBACK_DAYS,
        actionable_only=True,
    )
    options_recommendation_criteria = derive_options_recommendation_thresholds(scorecard_summary_runtime)
    recommended_options_setups = [
        row
        for row in options_trigger_candidates
        if is_single_options_actionable_candidate(row, conf, thresholds=options_recommendation_criteria)
    ]
    recommendation_ready = bool(recommended_options_setups)
    top_options_trigger = recommended_options_setups[0] if recommended_options_setups else (options_trigger_candidates[0] if options_trigger_candidates else None)
    single_trigger_options_actionable = bool(recommendation_ready and len(triggers) < RISK_MIN_TRIGGER_COUNT_ACTIONABLE)
    direction_bias = infer_direction_bias(triggers, lead_row=top_options_trigger)
    if (len(triggers) >= 2 and conf >= 55) or single_trigger_options_actionable:
        if direction_bias == "bullish":
            light = "Bull"
        elif direction_bias == "bearish":
            light = "Bear"
        else:
            light = "Neutral"
    else:
        light = "Neutral"

    top = []
    if not top and isinstance(options_summary, dict):
        top.append(
            f"{options_primary_symbol} options score {options_free_score} ({options_state}, {options_mode})"
        )
    top.extend(drivers[:2])
    component_map = {
        str(row.get("name")): row
        for row in (confidence_composite.get("components") or [])
        if isinstance(row, dict)
    }
    if component_map and len(top) < 3:
        top.append(
            "Composite confidence inputs "
            f"O:{component_map.get('optionsFlow', {}).get('score')} "
            f"T:{component_map.get('technical', {}).get('score')} "
            f"M:{component_map.get('macroProfile', {}).get('score')} "
            f"F:{component_map.get('fundamental', {}).get('score')}"
        )
    while len(top) < 3:
        top.append("No high-confidence trigger detected")

    critical = is_critical_options_candidate(
        top_options_trigger,
        conf,
        recommendation_thresholds=options_recommendation_criteria,
    )

    trigger_count = len(triggers)
    base_gate = (trigger_count >= 2 and conf >= 55) or critical or single_trigger_options_actionable
    should_alert = base_gate and (state["alertsSent"] < ALERT_CAP_PER_DAY or critical)
    if should_alert:
        state["alertsSent"] += 1

    trigger_family = infer_trigger_family(triggers)
    playbook_action = infer_playbook_action(triggers, lead_row=top_options_trigger)
    reason_codes = build_reason_codes(triggers, options_state, data_errors, lead_row=top_options_trigger)
    signal_bucket = infer_signal_bucket(options_state, reason_codes)
    expected_horizon_sessions = derive_expected_horizon_sessions(trigger_family)
    invalidation_level = derive_invalidation_level(triggers, focus_symbol, quotes.get(focus_symbol), top_options_trigger)
    risk_load = current_actionable_signal_load(symbol=focus_symbol, lookback_hours=RISK_LOOKBACK_HOURS)
    risk_guardrails = build_risk_guardrails(
        should_alert=should_alert,
        critical=critical,
        confidence=conf,
        trigger_count=trigger_count,
        options_state=options_state,
        trigger_family=trigger_family,
        data_error_count=len(data_errors),
        risk_load=risk_load,
        recommendation_ready=recommendation_ready,
        single_trigger_options_actionable=single_trigger_options_actionable,
    )
    trade_decision = risk_guardrails.get("decision")
    actionability = risk_guardrails.get("actionability")
    run_ts = run_ts_utc.isoformat()
    event_id = f"{run_ts}::{uuid.uuid4().hex[:12]}"

    leaders, laggards, sampled, universe_scan_meta = analyze_universe_batch(state)
    save_state(state)

    options_offhours_prior = bool(options_summary.get("offhoursPriorSessionAllowed"))
    options_status_line = (
        f"Options[{options_primary_symbol}]: {options_state} "
        f"(mode={options_mode}, score={options_free_score}, freshness={options_summary.get('sourceFreshness')}, "
        f"offhoursPrior={str(options_offhours_prior).lower()})"
    )
    data_mode_line = (
        "Strict mode: ON (fail-fast; ON_FREE options required during market hours, with capped off-hours prior-session allowance)."
        if STRICT_DATA_MODE
        else "Strict mode: OFF (degraded/fallback proxy paths allowed)."
    )
    options_source_health = load_options_source_health(lookback_runs=36)
    followup_registration = register_options_trigger_followups(run_ts_utc, options_trigger_candidates, options_by_symbol)
    followup_tracking_snapshot = load_followup_tracking_snapshot(max_days=5, active_limit=12)
    options_trigger_followups = dict(options_trigger_followups or {})
    options_trigger_followups["registered"] = int(followup_registration.get("registered") or 0)
    options_trigger_followups["duplicates"] = int(followup_registration.get("duplicates") or 0)
    options_trigger_followups["registrationSkipped"] = int(followup_registration.get("skipped") or 0)
    if followup_registration.get("error"):
        options_trigger_followups["registrationError"] = followup_registration.get("error")
    options_trigger_followups["trackingSnapshot"] = followup_tracking_snapshot

    out = {
        "asOf": run_ts,
        "eventId": event_id,
        "executionMode": EXECUTION_MODE,
        "humanExecutionOnly": True,
        "focusSymbol": focus_symbol,
        "strictDataMode": STRICT_DATA_MODE,
        "trafficLight": light,
        "confidence": conf,
        "topDrivers": top[:3],
        "optionsStatusLine": options_status_line,
        "triggers": triggers,
        "triggerFamily": trigger_family,
        "directionBias": direction_bias,
        "reasonCodes": reason_codes,
        "signalBucket": signal_bucket,
        "expectedHorizonSessions": expected_horizon_sessions,
        "invalidationLevel": invalidation_level,
        "playbookAction": playbook_action,
        "critical": critical,
        "shouldAlert": should_alert,
        "actionability": actionability,
        "tradeDecision": trade_decision,
        "alertsSentToday": state["alertsSent"],
        "alertCap": ALERT_CAP_PER_DAY,
        "optionsMode": options_mode,
        "optionsState": options_state,
        "optionsFreeScore": options_free_score,
        "optionsPrimarySymbol": options_primary_symbol,
        "optionsScanUniverse": options_symbols,
        "optionsScanMeta": options_scan_meta,
        "optionsScanPolicy": options_scan_policy,
        "optionsScanStats": options_scan_stats,
        "optionsScanPersistence": options_scan_persistence,
        "optionsContractPersistence": options_contract_persistence,
        "optionsSummary": options_summary,
        "httpProviderStats": http_provider_stats,
        "optionsTriggerCriteria": {
            "scoreMin": round(float(OPTIONS_FLOW_TRIGGER_SCORE_MIN), 2),
            "longDteMin": int(OPTIONS_FLOW_LONG_DTE_MIN),
            "longDteTotalVolMin": int(OPTIONS_FLOW_LONG_TOTAL_VOL_MIN),
            "longDteTotalPremiumNotionalMin": round(float(OPTIONS_FLOW_LONG_PREMIUM_TRIGGER_MIN), 2),
            "longFlowGateMode": "volume_or_premium",
            "directionConfidenceMin": int(OPTIONS_FLOW_DIRECTION_CONFIDENCE_MIN),
            "requiresOnFreeOrApprovedPriorSession": True,
        },
        "optionsRecommendationCriteria": dict(options_recommendation_criteria or {}),
        "optionsWatchlist": options_watchlist,
        "optionsTriggerCandidates": options_trigger_candidates,
        "recommendedOptionsSetups": recommended_options_setups,
        "optionsTriggerFollowups": options_trigger_followups,
        "optionsUniverseBySymbol": options_by_symbol,
        "optionsSourceHealth": options_source_health,
        "universeLeaders": leaders,
        "universeLaggards": laggards,
        "universeSampled": sampled,
        "candidatePlays": build_universe_play_candidates(leaders, laggards, max_per_side=2),
        "universeScan": universe_scan_meta,
        "universeRuntimeTuning": runtime_tuning,
        "marketProfileSPY": mp,
        "dataQuality": {"errors": data_errors, "errorCount": len(data_errors), "details": data_error_details},
        "riskGuardrails": risk_guardrails,
        "dbPath": DB_PATH,
        "dbBackupPath": BACKUP_DB_PATH,
        "alertGate": {
            "baseGate": base_gate,
            "rule": (
                "trigger_count>=2 and confidence>=55, OR CRITICAL, "
                "OR one high-quality options trigger passes the elevated single-trigger gate"
            ),
        },
        "singleTriggerOptionsActionable": bool(single_trigger_options_actionable),
        "dataGaps": paid_data_gaps,
        "paidDataGaps": paid_data_gaps,
        "confidenceComposite": confidence_composite,
        "confidenceCalibration": cal_meta,
        "humanReadable": {},
        "notes": [
            options_status_line,
            data_mode_line,
            f"Options wide-net scan ({len(options_symbols)} symbols) then watchlist whittle: {', '.join(options_symbols)}",
            f"Options candidate universe size: {int(options_scan_meta.get('candidateUniverseSize') or 0)} symbols.",
            "Broader rotating scan active with time-budgeted deepen step (SPX/NDX/R3K).",
            "Options anomaly score is a signal-strength metric (not a price).",
            (
                "Confidence path: "
                f"prePenalty={confidence_composite.get('prePenaltyScore')}, "
                f"preCal={confidence_composite.get('preCalibrationConfidence')}, "
                f"postCal={confidence_composite.get('postCalibrationConfidence')}, "
                f"smoothed={confidence_composite.get('smoothedConfidence')}."
            ),
        ],
    }
    if options_watchlist:
        top_watch = options_watchlist[0]
        out["notes"].append(
            "Top options watch significance: "
            f"{top_watch.get('symbol')} tier={top_watch.get('significanceTier')} "
            f"longPrem={_fmt_usd_compact(top_watch.get('longDteTotalPremiumNotional'))} "
            f"bias={str(top_watch.get('bias') or 'neutral').lower()} "
            f"directionConf={top_watch.get('directionalConfidencePct')}."
        )
    if options_scan_notes:
        out["notes"].extend(options_scan_notes)
    stored_scan_rows = int(options_scan_persistence.get("stored") or 0)
    if stored_scan_rows > 0:
        out["notes"].append(f"Persisted {stored_scan_rows} scanned option symbols for backward OI/volume analysis.")
    if options_scan_persistence.get("error"):
        out["notes"].append(f"Options scan persistence warning: {options_scan_persistence.get('error')}")
    stored_contract_rows = int(options_contract_persistence.get("stored") or 0)
    if stored_contract_rows > 0:
        out["notes"].append(f"Persisted {stored_contract_rows} long-DTE contract snapshots for contract-level OI follow-up.")
    if options_contract_persistence.get("error"):
        out["notes"].append(f"Options contract persistence warning: {options_contract_persistence.get('error')}")
    if options_source_health.get("status") == "ok":
        out["notes"].append(
            f"Options source health ({options_source_health.get('lookbackRuns')} runs): ON_FREE rate {int(round(100 * options_source_health.get('onFreeRate', 0.0)))}%"
        )
    followups_checked = int(options_trigger_followups.get("checked") or 0)
    followups_pending = int(options_trigger_followups.get("pending") or 0)
    if followups_checked > 0:
        out["notes"].append(
            "OI follow-up checks "
            f"confirmed={int(options_trigger_followups.get('confirmed') or 0)}, "
            f"rejected={int(options_trigger_followups.get('rejected') or 0)}, "
            f"failed={int(options_trigger_followups.get('failed') or 0)}, "
            f"unresolved={int(options_trigger_followups.get('unresolved') or 0)}."
        )
        history_used = int(options_trigger_followups.get("historyFallbackUsed") or 0)
        if history_used > 0:
            out["notes"].append(
                f"OI follow-up history fallback used for {history_used} symbol(s) from prior stored scans."
            )
    elif followups_pending > 0:
        out["notes"].append(f"OI follow-up pending queue: {followups_pending} trigger(s) awaiting next source session.")
    if int(options_trigger_followups.get("activeConfirmed") or 0) > 0:
        out["notes"].append(
            f"Active confirmed trigger lifecycle count: {int(options_trigger_followups.get('activeConfirmed') or 0)}."
        )
    if int(options_trigger_followups.get("registered") or 0) > 0:
        out["notes"].append(
            f"Tracked {int(options_trigger_followups.get('registered') or 0)} new trigger anchor(s) for next-session OI verification."
        )
    if isinstance(options_recommendation_criteria, dict):
        out["notes"].append(
            "Recommendation bar "
            f"{options_recommendation_criteria.get('status', 'base')}: "
            f"score>={options_recommendation_criteria.get('scoreMin')} "
            f"direction>={options_recommendation_criteria.get('directionConfidenceMin')} "
            f"confidence>={options_recommendation_criteria.get('confidenceMin')}."
        )
    if single_trigger_options_actionable:
        out["notes"].append("Single high-quality options trigger passed the elevated actionability gate.")
    if options_trigger_followups.get("registrationError"):
        out["notes"].append(f"Trigger follow-up registration warning: {options_trigger_followups.get('registrationError')}")
    tracking_status = (options_trigger_followups.get("trackingSnapshot") or {}).get("status")
    if tracking_status == "error":
        out["notes"].append(
            f"Trigger lifecycle tracking warning: {(options_trigger_followups.get('trackingSnapshot') or {}).get('error') or 'unknown error'}"
        )
    if trade_decision == "NO_TRADE":
        out["notes"].append(f"No-trade policy gate active: {risk_guardrails.get('decisionReason')}")
    trade_outcome_labeling = run_trade_outcome_labeling(
        max_rows=TRADE_OUTCOME_LABEL_MAX_ROWS,
        strict=False,
        now_utc=run_ts_utc,
    )
    out["tradeOutcomeLabeling"] = trade_outcome_labeling
    if int(trade_outcome_labeling.get("updatedRows") or 0) > 0:
        out["notes"].append(
            f"Scorecard refresh: labeled {int(trade_outcome_labeling.get('updatedRows') or 0)} prior alert outcome row(s)."
        )
    elif trade_outcome_labeling.get("status") not in {"ok", "no-pending"}:
        out["notes"].append(
            f"Scorecard refresh warning: {trade_outcome_labeling.get('status')} ({trade_outcome_labeling.get('fatalError') or trade_outcome_labeling.get('note') or 'see tradeOutcomeLabeling'})"
        )
    scorecard_summary = load_scorecard_summary(
        lookback_days=SCORECARD_LOOKBACK_DAYS,
        actionable_only=True,
    )
    out["scorecardSummary"] = scorecard_summary
    if (
        isinstance(scorecard_summary, dict)
        and str(scorecard_summary.get("status")) == "ok"
        and int(scorecard_summary.get("labeled1s") or 0) > 0
    ):
        hit1 = scorecard_summary.get("directionalHitRate1s")
        if isinstance(hit1, (int, float)):
            out["notes"].append(
                f"Actionable scorecard {int(scorecard_summary.get('lookbackDays') or SCORECARD_LOOKBACK_DAYS)}d: "
                f"T+1 directional hit rate {int(round(float(hit1) * 100))}% over {int(scorecard_summary.get('labeled1s') or 0)} labeled setups."
            )
    out["humanReadable"] = attach_human_readable_payload(out, out.get("humanReadable"))
    try:
        store_run(out)
        if not store_signal_event_and_outcome_stub(out):
            out.setdefault("notes", []).append("Signal event log warning: signal_events/trade_outcomes write failed")
        if not append_alert_outcome_stub(out):
            out.setdefault("notes", []).append("Alert outcome log warning: data/alert_outcome_log.csv append failed")
        backup_ok, backup_err = backup_db()
        if not backup_ok:
            out.setdefault("notes", []).append(
                f"DB backup warning: configured mirror copy failed ({backup_err or 'unknown error'})"
            )
    except Exception as e:
        out.setdefault("notes", []).append(f"DB write warning: {_err_text(e)}")

    snapshot_ok, snapshot_err = write_latest_snapshot(out)
    if not snapshot_ok:
        out.setdefault("notes", []).append(
            f"Latest snapshot write warning: data/latest_heartbeat.json ({snapshot_err or 'unknown error'})"
        )
    else:
        try:
            if os.path.exists(LATEST_ERROR_PATH):
                os.remove(LATEST_ERROR_PATH)
        except Exception as e:
            out.setdefault("notes", []).append(f"Latest error snapshot cleanup warning: {_err_text(e)}")

    _write_heartbeat_progress(
        "complete",
        {
            "elapsedSec": round(float(time.monotonic() - run_started_mono), 1),
            "optionsState": out.get("optionsState"),
            "optionsMode": out.get("optionsMode"),
            "triggerCount": int(len(out.get("triggers", []))),
            "confidence": out.get("confidence"),
            "scanStats": out.get("optionsScanStats"),
            "httpProviderStats": out.get("httpProviderStats"),
        },
        force_log=True,
    )
    print(json.dumps(out))


if __name__ == "__main__":
    main()
