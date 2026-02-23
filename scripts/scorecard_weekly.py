#!/usr/bin/env python3
import json
import os
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone

DB_PATH = os.getenv("HB_DB_PATH", "data/market_heartbeat.sqlite")
LOOKBACK_DAYS = max(1, int(os.getenv("HB_SCORECARD_LOOKBACK_DAYS", "7")))


def _rate(num, den, digits=3):
    if not den:
        return None
    return round(float(num) / float(den), digits)


def _metric_entry():
    return {
        "alerts": 0,
        "actionable": 0,
        "labeled1": 0,
        "hits1": 0,
        "falsePositives1": 0,
        "opportunities1": 0,
        "labeled3": 0,
        "hits3": 0,
        "opportunities3": 0,
    }


def _finalize_metrics(raw):
    out = {}
    for key, row in raw.items():
        alerts = row["alerts"]
        labeled1 = row["labeled1"]
        labeled3 = row["labeled3"]
        opp1 = row["opportunities1"]
        opp3 = row["opportunities3"]
        out[key] = {
            "alerts": alerts,
            "actionable": row["actionable"],
            "actionableRate": _rate(row["actionable"], alerts),
            "directionalHitRate1s": _rate(row["hits1"], labeled1),
            "directionalHitRate3s": _rate(row["hits3"], labeled3),
            "precision1s": _rate(row["hits1"], labeled1),
            "recall1s": _rate(row["hits1"], opp1),
            "recall3s": _rate(row["hits3"], opp3),
            "falsePositiveRate1s": _rate(row["falsePositives1"], labeled1),
            "labeled1s": labeled1,
            "labeled3s": labeled3,
            "opportunities1s": opp1,
            "opportunities3s": opp3,
        }
    return out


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
    if "signal_events" not in table_names:
        conn.close()
        print(
            json.dumps(
                {
                    "status": "missing-schema",
                    "path": DB_PATH,
                    "requiredTables": ["signal_events", "trade_outcomes"],
                    "note": "Run heartbeat_report.py at least once after schema upgrade.",
                }
            )
        )
        return

    cur.execute(
        """
        SELECT
            e.event_id,
            e.ts_utc,
            e.symbol,
            e.regime,
            e.direction_bias,
            e.confidence,
            e.trigger_family,
            e.signal_bucket,
            e.actionability,
            e.playbook_action,
            e.trade_decision,
            o.directional_hit_1s,
            o.directional_hit_3s,
            o.horizon_1s_move_pct,
            o.horizon_3s_move_pct,
            o.opportunity_1s,
            o.opportunity_3s,
            o.trade_taken,
            o.grade
        FROM signal_events e
        LEFT JOIN trade_outcomes o ON o.event_id = e.event_id
        WHERE e.ts_utc >= ?
        ORDER BY e.ts_utc ASC
        """,
        (start_ts,),
    )
    rows = cur.fetchall()
    conn.close()

    if not rows:
        print(
            json.dumps(
                {
                    "status": "ok",
                    "periodDays": LOOKBACK_DAYS,
                    "signals": 0,
                    "note": "No signal events in lookback.",
                },
                indent=2,
            )
        )
        return

    overall = _metric_entry()
    by_family = defaultdict(_metric_entry)
    by_bucket = defaultdict(_metric_entry)
    by_regime = defaultdict(_metric_entry)

    move_1s = []
    move_3s = []
    decision_counts = defaultdict(int)
    grade_counts = defaultdict(int)

    for row in rows:
        family = row["trigger_family"] or "none"
        bucket = row["signal_bucket"] or "unknown"
        regime = row["regime"] or "unknown"
        actionability = row["actionability"] or "unknown"
        trade_decision = row["trade_decision"] or "unknown"

        directional_hit_1s = row["directional_hit_1s"]
        directional_hit_3s = row["directional_hit_3s"]
        opportunity_1s = row["opportunity_1s"]
        opportunity_3s = row["opportunity_3s"]
        h1 = row["horizon_1s_move_pct"]
        h3 = row["horizon_3s_move_pct"]

        if isinstance(h1, (int, float)):
            move_1s.append(float(h1))
        if isinstance(h3, (int, float)):
            move_3s.append(float(h3))

        decision_counts[trade_decision] += 1
        grade = (row["grade"] or "").strip().upper()
        if grade in {"A", "B", "C", "D"}:
            grade_counts[grade] += 1

        for target in (overall, by_family[family], by_bucket[bucket], by_regime[regime]):
            target["alerts"] += 1
            if actionability == "actionable":
                target["actionable"] += 1
            if opportunity_1s in (0, 1):
                target["opportunities1"] += int(opportunity_1s)
            if opportunity_3s in (0, 1):
                target["opportunities3"] += int(opportunity_3s)
            if directional_hit_1s in (0, 1):
                target["labeled1"] += 1
                if int(directional_hit_1s) == 1:
                    target["hits1"] += 1
                else:
                    target["falsePositives1"] += 1
            if directional_hit_3s in (0, 1):
                target["labeled3"] += 1
                if int(directional_hit_3s) == 1:
                    target["hits3"] += 1

    result = {
        "status": "ok",
        "periodDays": LOOKBACK_DAYS,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "signals": len(rows),
        "overall": _finalize_metrics({"overall": overall})["overall"],
        "decisionCounts": dict(sorted(decision_counts.items())),
        "gradeCounts": dict(sorted(grade_counts.items())),
        "attribution": {
            "signalBucket": _finalize_metrics(by_bucket),
            "regime": _finalize_metrics(by_regime),
            "triggerFamily": _finalize_metrics(by_family),
        },
        "avgMovePct": {
            "horizon1s": round(sum(move_1s) / len(move_1s), 4) if move_1s else None,
            "horizon3s": round(sum(move_3s) / len(move_3s), 4) if move_3s else None,
        },
        "schema": {
            "primaryEventsTable": "signal_events",
            "primaryOutcomesTable": "trade_outcomes",
            "precisionDefinition": "directional_hit_1s == 1 over labeled directional_hit_1s",
            "recallDefinition": "directional_hit_* == 1 over labeled opportunity_* == 1",
        },
    }

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
