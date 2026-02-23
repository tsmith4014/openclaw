#!/usr/bin/env python3
import csv
import io
import json
import os
import sqlite3
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone

DB_PATH = os.getenv("HB_DB_PATH", "data/market_heartbeat.sqlite")
MAX_ROWS = max(1, int(os.getenv("HB_LABEL_MAX_ROWS", "300")))
STRICT_MODE = str(os.getenv("HB_LABEL_STRICT", "1")).strip().lower() in {"1", "true", "yes", "on"}
H1_OPPORTUNITY_PCT = float(os.getenv("HB_LABEL_OPPORTUNITY_1S_PCT", "0.35"))
H3_OPPORTUNITY_PCT = float(os.getenv("HB_LABEL_OPPORTUNITY_3S_PCT", "0.75"))
RUN_LOG_PATH = os.getenv("HB_LABEL_RUN_LOG_PATH", "data/latest_labeling_run.json")

STOOQ_DAILY = "https://stooq.com/q/d/l/?s={sym}&i=d"
STOOQ_SYMBOLS = {
    "SLV": "slv.us",
    "GLD": "gld.us",
    "SPY": "spy.us",
    "QQQ": "qqq.us",
    "IWM": "iwm.us",
    "IWV": "iwv.us",
    "UUP": "uup.us",
    "UDN": "udn.us",
    "TLT": "tlt.us",
    "VIXY": "vixy.us",
}


def _err_text(exc):
    return f"{type(exc).__name__}: {exc}"


def _write_run_log(payload):
    try:
        out_dir = os.path.dirname(RUN_LOG_PATH)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(RUN_LOG_PATH, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        return True, None
    except Exception as e:
        err = _err_text(e)
        print(f"[label] run-log write failed: {RUN_LOG_PATH}: {err}", file=sys.stderr)
        return False, err


def _finalize(payload, exit_code):
    log_ok, log_err = _write_run_log(payload)
    if not log_ok:
        warnings = payload.setdefault("warnings", [])
        warnings.append(f"run-log-write-failed:{log_err}")
    print(json.dumps(payload))
    return exit_code


def _parse_date(text):
    return datetime.strptime(text, "%Y-%m-%d").date()


def _fetch_daily_stooq(symbol):
    stooq_sym = STOOQ_SYMBOLS.get((symbol or "").upper())
    if not stooq_sym:
        raise ValueError(f"unsupported symbol mapping for {symbol}")
    url = STOOQ_DAILY.format(sym=stooq_sym)
    with urllib.request.urlopen(url, timeout=5.0) as r:
        txt = r.read().decode("utf-8", errors="ignore")
    rows = []
    for row in csv.DictReader(io.StringIO(txt)):
        try:
            close = float(row["Close"])
            rows.append({"date": _parse_date(row["Date"]), "close": close})
        except Exception:
            continue
    if not rows:
        raise RuntimeError(f"no daily rows for {symbol} ({stooq_sym})")
    return rows


def _entry_index(rows, event_dt):
    event_date = event_dt.date()
    for idx, row in enumerate(rows):
        if row["date"] >= event_date:
            return idx
    return None


def _move_pct(entry_close, exit_close):
    if not isinstance(entry_close, (int, float)) or entry_close == 0:
        return None
    return ((float(exit_close) / float(entry_close)) - 1.0) * 100.0


def _direction_hit(direction_bias, move_pct):
    if move_pct is None:
        return None
    b = (direction_bias or "").strip().lower()
    if b == "bullish":
        return 1 if move_pct > 0 else 0
    if b == "bearish":
        return 1 if move_pct < 0 else 0
    return None


def _opportunity(move_pct, threshold_pct):
    if move_pct is None:
        return None
    return 1 if abs(float(move_pct)) >= float(threshold_pct) else 0


def main():
    now_utc = datetime.now(timezone.utc)
    payload = {
        "status": "ok",
        "asOf": now_utc.isoformat(),
        "dbPath": DB_PATH,
        "strictMode": STRICT_MODE,
        "maxRows": MAX_ROWS,
        "updatedRows": 0,
        "checkedRows": 0,
        "skippedRows": 0,
        "errors": [],
    }

    if not os.path.exists(DB_PATH):
        payload["status"] = "missing-db"
        return _finalize(payload, 1)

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
            return _finalize(payload, 1)

        cur.execute(
            """
            SELECT
                o.event_id,
                e.ts_utc,
                e.symbol,
                e.direction_bias,
                o.directional_hit_1s,
                o.directional_hit_3s,
                o.horizon_1s_move_pct,
                o.horizon_3s_move_pct,
                o.opportunity_1s,
                o.opportunity_3s,
                o.notes
            FROM trade_outcomes o
            JOIN signal_events e ON e.event_id = o.event_id
            WHERE (
                o.directional_hit_1s IS NULL OR
                o.directional_hit_3s IS NULL OR
                o.horizon_1s_move_pct IS NULL OR
                o.horizon_3s_move_pct IS NULL OR
                o.opportunity_1s IS NULL OR
                o.opportunity_3s IS NULL
            )
            ORDER BY e.ts_utc ASC
            LIMIT ?
            """,
            (MAX_ROWS,),
        )
        rows = cur.fetchall()

        payload["checkedRows"] = len(rows)
        if not rows:
            return _finalize(payload, 0)

        by_symbol = {}
        by_symbol_fetch_error = {}
        timestamp_label = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

        for row in rows:
            symbol = (row["symbol"] or "").strip().upper()
            event_id = row["event_id"]
            try:
                if not symbol:
                    raise ValueError("missing symbol on signal event")
                event_ts = row["ts_utc"]
                event_dt = datetime.fromisoformat(event_ts.replace("Z", "+00:00"))
                if symbol in by_symbol_fetch_error:
                    raise RuntimeError(by_symbol_fetch_error[symbol])
                if symbol not in by_symbol:
                    try:
                        by_symbol[symbol] = _fetch_daily_stooq(symbol)
                    except Exception as fetch_err:
                        by_symbol_fetch_error[symbol] = f"daily-fetch:{symbol}:{_err_text(fetch_err)}"
                        raise RuntimeError(by_symbol_fetch_error[symbol]) from fetch_err
                daily = by_symbol[symbol]
                eidx = _entry_index(daily, event_dt)
                if eidx is None:
                    payload["skippedRows"] += 1
                    continue

                entry_close = daily[eidx]["close"]

                h1_move = row["horizon_1s_move_pct"]
                h3_move = row["horizon_3s_move_pct"]
                d1_hit = row["directional_hit_1s"]
                d3_hit = row["directional_hit_3s"]
                opp1 = row["opportunity_1s"]
                opp3 = row["opportunity_3s"]

                if (eidx + 1) < len(daily):
                    h1_move = _move_pct(entry_close, daily[eidx + 1]["close"])
                    d1_hit = _direction_hit(row["direction_bias"], h1_move)
                    opp1 = _opportunity(h1_move, H1_OPPORTUNITY_PCT)
                if (eidx + 3) < len(daily):
                    h3_move = _move_pct(entry_close, daily[eidx + 3]["close"])
                    d3_hit = _direction_hit(row["direction_bias"], h3_move)
                    opp3 = _opportunity(h3_move, H3_OPPORTUNITY_PCT)

                if all(v is None for v in (h1_move, h3_move, d1_hit, d3_hit, opp1, opp3)):
                    payload["skippedRows"] += 1
                    continue

                prior_notes = (row["notes"] or "").strip()
                label_note = f"auto-label:{timestamp_label}"
                if label_note not in prior_notes:
                    notes = f"{prior_notes}; {label_note}".strip("; ").strip()
                else:
                    notes = prior_notes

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
                        notes,
                        now_utc.isoformat(),
                        event_id,
                    ),
                )
                payload["updatedRows"] += 1
            except (ValueError, RuntimeError, urllib.error.URLError) as e:
                payload["errors"].append({"eventId": event_id, "symbol": symbol or None, "error": _err_text(e)})
            except Exception as e:
                payload["errors"].append({"eventId": event_id, "symbol": symbol or None, "error": f"unexpected:{_err_text(e)}"})

        if payload["errors"] and STRICT_MODE:
            conn.rollback()
            payload["status"] = "error"
            payload["note"] = "Strict labeling mode failed on one or more rows; partial updates were rolled back."
            return _finalize(payload, 2)

        conn.commit()
    except Exception as e:
        payload["status"] = "error"
        payload["fatalError"] = _err_text(e)
        return _finalize(payload, 2 if STRICT_MODE else 1)
    finally:
        if conn is not None:
            conn.close()

    return _finalize(payload, 0)


if __name__ == "__main__":
    raise SystemExit(main())
