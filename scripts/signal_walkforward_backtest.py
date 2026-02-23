#!/usr/bin/env python3
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

DB_PATH = os.getenv("HB_DB_PATH", "data/market_heartbeat.sqlite")
LOOKBACK_DAYS = max(30, int(os.getenv("HB_WALKFORWARD_LOOKBACK_DAYS", "365")))
TRAIN_RATIO = float(os.getenv("HB_WALKFORWARD_TRAIN_RATIO", "0.60"))
VAL_RATIO = float(os.getenv("HB_WALKFORWARD_VAL_RATIO", "0.20"))
MIN_SAMPLES = max(30, int(os.getenv("HB_WALKFORWARD_MIN_SAMPLES", "80")))

SLIPPAGE_BPS = float(os.getenv("HB_BACKTEST_SLIPPAGE_BPS", "5"))
FEE_BPS = float(os.getenv("HB_BACKTEST_FEE_BPS", "1"))
LATENCY_BPS = float(os.getenv("HB_BACKTEST_LATENCY_BPS", "2"))
DEFAULT_MOVE_PCT = float(os.getenv("HB_BACKTEST_DEFAULT_MOVE_PCT", "0.35"))


def _rate(num, den, digits=4):
    if not den:
        return None
    return round(float(num) / float(den), digits)


def _safe_float(v):
    try:
        if v is None:
            return None
        return float(v)
    except Exception:
        return None


def _row_score(row):
    score = float(row["confidence"] or 0)
    score += 2.5 * float(row["trigger_count"] or 0)
    if row["signal_bucket"] == "options_enhanced":
        score += 2.0
    if row["critical"] == 1:
        score += 4.0
    return score


def _evaluate(rows, threshold):
    total_cost_pct = (SLIPPAGE_BPS + FEE_BPS + LATENCY_BPS) / 100.0
    predicted = 0
    labeled = 0
    tp = 0
    fp = 0
    opp = 0
    net_returns = []

    for r in rows:
        score = _row_score(r)
        take = score >= threshold
        if not take:
            continue
        predicted += 1

        hit = r["directional_hit_1s"]
        if hit not in (0, 1):
            continue

        labeled += 1
        if int(r["opportunity_1s"]) == 1:
            opp += 1

        move = _safe_float(r["horizon_1s_move_pct"])
        if move is None:
            move = DEFAULT_MOVE_PCT
        move = abs(move)

        if int(hit) == 1:
            tp += 1
            gross = move
        else:
            fp += 1
            gross = -move

        net_returns.append(gross - total_cost_pct)

    return {
        "threshold": threshold,
        "predictedTrades": predicted,
        "labeledTrades": labeled,
        "truePositives": tp,
        "falsePositives": fp,
        "precision": _rate(tp, labeled),
        "recall": _rate(tp, opp),
        "falsePositiveRate": _rate(fp, labeled),
        "avgNetReturnPct": round(sum(net_returns) / len(net_returns), 4) if net_returns else None,
        "netReturnPctTotal": round(sum(net_returns), 4) if net_returns else 0.0,
    }


def _window_info(rows):
    if not rows:
        return {"count": 0, "from": None, "to": None}
    return {
        "count": len(rows),
        "from": rows[0]["ts_utc"],
        "to": rows[-1]["ts_utc"],
    }


def main():
    if not os.path.exists(DB_PATH):
        print(json.dumps({"status": "missing-db", "path": DB_PATH}))
        return

    start_ts = (datetime.now(timezone.utc) - timedelta(days=LOOKBACK_DAYS)).isoformat()

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('signal_events', 'trade_outcomes')")
    table_names = {row["name"] for row in cur.fetchall()}
    if "signal_events" not in table_names or "trade_outcomes" not in table_names:
        conn.close()
        print(
            json.dumps(
                {
                    "status": "missing-schema",
                    "path": DB_PATH,
                    "requiredTables": ["signal_events", "trade_outcomes"],
                    "note": "Run heartbeat_report.py after schema upgrade and collect labeled outcomes.",
                }
            )
        )
        return

    cur.execute(
        """
        SELECT
            e.ts_utc,
            e.confidence,
            e.trigger_count,
            e.critical,
            e.signal_bucket,
            o.directional_hit_1s,
            o.horizon_1s_move_pct,
            COALESCE(o.opportunity_1s, 0) AS opportunity_1s
        FROM signal_events e
        LEFT JOIN trade_outcomes o ON o.event_id = e.event_id
        WHERE e.ts_utc >= ?
          AND e.confidence IS NOT NULL
          AND o.directional_hit_1s IN (0, 1)
        ORDER BY e.ts_utc ASC
        """,
        (start_ts,),
    )
    rows = cur.fetchall()
    conn.close()

    if len(rows) < MIN_SAMPLES:
        print(
            json.dumps(
                {
                    "status": "insufficient-data",
                    "minSamples": MIN_SAMPLES,
                    "samples": len(rows),
                    "lookbackDays": LOOKBACK_DAYS,
                    "note": "Need more labeled trade_outcomes rows with directional_hit_1s.",
                },
                indent=2,
            )
        )
        return

    n = len(rows)
    train_end = max(1, int(n * TRAIN_RATIO))
    val_end = min(n, train_end + max(1, int(n * VAL_RATIO)))

    train_rows = rows[:train_end]
    val_rows = rows[train_end:val_end]
    test_rows = rows[val_end:]

    thresholds = list(range(45, 96, 2))
    val_grid = []
    best = None
    for t in thresholds:
        stats = _evaluate(val_rows, t)
        val_grid.append(stats)
        score = (
            stats["avgNetReturnPct"] if isinstance(stats["avgNetReturnPct"], (int, float)) else -999.0,
            stats["precision"] if isinstance(stats["precision"], (int, float)) else -1.0,
            -abs((stats["predictedTrades"] or 0) - max(5, len(val_rows) // 10)),
        )
        if best is None or score > best[0]:
            best = (score, t, stats)

    chosen_threshold = best[1] if best else 60
    train_stats = _evaluate(train_rows, chosen_threshold)
    val_stats = _evaluate(val_rows, chosen_threshold)
    test_stats = _evaluate(test_rows, chosen_threshold)

    out = {
        "status": "ok",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "executionMode": "research_assist_human_execution",
        "policy": "Walk-forward only; no auto-execution.",
        "assumptions": {
            "slippageBps": SLIPPAGE_BPS,
            "feeBps": FEE_BPS,
            "latencyBps": LATENCY_BPS,
            "totalCostBps": SLIPPAGE_BPS + FEE_BPS + LATENCY_BPS,
            "defaultMovePctWhenMissing": DEFAULT_MOVE_PCT,
        },
        "dataset": {
            "lookbackDays": LOOKBACK_DAYS,
            "samples": n,
            "train": _window_info(train_rows),
            "validation": _window_info(val_rows),
            "test": _window_info(test_rows),
        },
        "model": {
            "scoreDefinition": "confidence + 2.5*trigger_count + 2(options_enhanced) + 4(critical)",
            "selectedThreshold": chosen_threshold,
        },
        "metrics": {
            "train": train_stats,
            "validation": val_stats,
            "test": test_stats,
        },
        "validationSearchTop": sorted(
            [x for x in val_grid if x["predictedTrades"] > 0],
            key=lambda x: (
                x["avgNetReturnPct"] if isinstance(x["avgNetReturnPct"], (int, float)) else -999.0,
                x["precision"] if isinstance(x["precision"], (int, float)) else -1.0,
            ),
            reverse=True,
        )[:5],
    }

    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
