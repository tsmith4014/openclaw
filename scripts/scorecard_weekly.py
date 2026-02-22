#!/usr/bin/env python3
import csv
import json
import os
from collections import Counter
from datetime import datetime, timedelta, timezone

LOG_PATH = "data/alert_outcome_log.csv"


def parse_ts(s):
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"):
        try:
            dt = datetime.strptime(s, fmt)
            if dt.tzinfo is not None:
                # Normalize aware timestamps to naive UTC for consistent comparisons.
                return dt.astimezone(timezone.utc).replace(tzinfo=None)
            return dt
        except Exception:
            continue
    return None


def to_float(v):
    try:
        if v is None or str(v).strip() == "":
            return None
        return float(v)
    except Exception:
        return None


def to_int(v):
    try:
        if v is None or str(v).strip() == "":
            return None
        return int(float(v))
    except Exception:
        return None


def main():
    if not os.path.exists(LOG_PATH):
        print(json.dumps({"status": "missing-log", "path": LOG_PATH}))
        return

    now = datetime.utcnow()
    week_ago = now - timedelta(days=7)

    rows = []
    with open(LOG_PATH, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for r in reader:
            ts = parse_ts((r.get("timestamp_ct") or "").strip())
            if ts and ts >= week_ago:
                rows.append(r)

    if not rows:
        print(json.dumps({"status": "ok", "period_days": 7, "alerts": 0, "note": "No alerts logged in lookback."}, indent=2))
        return

    actionable = sum(1 for r in rows if (r.get("playbook_action") or "").strip() not in ("", "no_trade"))
    hit1_n = 0
    hit1_d = 0
    hit3_n = 0
    hit3_d = 0
    h1_moves = []
    h3_moves = []
    false_positive = 0
    no_trade_saves = 0
    grade_counts = Counter()
    family_counts = Counter()

    for r in rows:
        fam = (r.get("trigger_family") or "unknown").strip()
        family_counts[fam] += 1

        g = (r.get("grade") or "").strip().upper()
        if g in ("A", "B", "C", "D"):
            grade_counts[g] += 1

        d1 = to_int(r.get("directional_hit_1s"))
        if d1 is not None:
            hit1_d += 1
            hit1_n += d1

        d3 = to_int(r.get("directional_hit_3s"))
        if d3 is not None:
            hit3_d += 1
            hit3_n += d3

        m1 = to_float(r.get("horizon_1s_move_pct"))
        if m1 is not None:
            h1_moves.append(m1)

        m3 = to_float(r.get("horizon_3s_move_pct"))
        if m3 is not None:
            h3_moves.append(m3)

        bias = (r.get("direction_bias") or "").strip().lower()
        if d1 == 0 and bias in ("bullish", "bearish"):
            false_positive += 1

        notes = (r.get("notes") or "").lower()
        if "no-trade save" in notes or "no trade save" in notes:
            no_trade_saves += 1

    out = {
        "status": "ok",
        "period_days": 7,
        "alerts": len(rows),
        "actionable_alerts": actionable,
        "actionable_rate": round(actionable / len(rows), 3),
        "directional_hit_rate_1s": (round(hit1_n / hit1_d, 3) if hit1_d else None),
        "directional_hit_rate_3s": (round(hit3_n / hit3_d, 3) if hit3_d else None),
        "avg_horizon_1s_move_pct": (round(sum(h1_moves) / len(h1_moves), 4) if h1_moves else None),
        "avg_horizon_3s_move_pct": (round(sum(h3_moves) / len(h3_moves), 4) if h3_moves else None),
        "false_positive_count": false_positive,
        "no_trade_saves": no_trade_saves,
        "grade_counts": dict(grade_counts),
        "trigger_family_counts": dict(family_counts),
        "data_completeness": {
            "hit1_labeled": hit1_d,
            "hit3_labeled": hit3_d,
            "move1_labeled": len(h1_moves),
            "move3_labeled": len(h3_moves),
        },
    }

    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
