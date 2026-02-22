#!/usr/bin/env python3
import argparse
import json
import sqlite3
from collections import defaultdict
from statistics import fmean

from heartbeat_report import DB_PATH, UNIVERSE_BUCKETS


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=30, help="lookback run count")
    args = ap.parse_args()

    conn = sqlite3.connect(DB_PATH)
    try:
        cur = conn.cursor()

        cur.execute(
            """
            SELECT ts_utc
            FROM heartbeat_runs
            ORDER BY id DESC
            LIMIT ?
            """,
            (args.runs,),
        )
        run_rows = cur.fetchall()
        run_ts = [r[0] for r in run_rows]
        if not run_ts:
            print(json.dumps({"status": "no-runs"}, indent=2))
            return

        ph = ",".join("?" for _ in run_ts)
        cur.execute(
            f"""
            SELECT run_ts_utc, ticker, r1, score, bucket
            FROM universe_signals
            WHERE run_ts_utc IN ({ph})
              AND bucket LIKE 'sample:%'
            """,
            run_ts,
        )
        obs = cur.fetchall()
    finally:
        conn.close()

    by_ticker = defaultdict(list)
    for run_ts_utc, ticker, r1, score, bucket in obs:
        by_ticker[ticker].append(
            {
                "r1": float(r1) if r1 is not None else None,
                "score": int(score) if score is not None else 0,
                "bucket": bucket.split(":", 1)[1] if ":" in bucket else bucket,
                "ts": run_ts_utc,
            }
        )

    universe = {}
    for b, members in UNIVERSE_BUCKETS.items():
        for t in members.keys():
            universe[t] = b

    stats = []
    for t, bucket in universe.items():
        rows = by_ticker.get(t, [])
        n = len(rows)
        r1s = [abs(x["r1"]) for x in rows if isinstance(x.get("r1"), (int, float))]
        scores = [x.get("score", 0) for x in rows]
        avg_abs_r1 = fmean(r1s) if r1s else 0.0
        avg_score = fmean(scores) if scores else 0.0
        pos_rate = (sum(1 for s in scores if s > 0) / n) if n else 0.0
        neg_rate = (sum(1 for s in scores if s < 0) / n) if n else 0.0
        stats.append(
            {
                "ticker": t,
                "bucket": bucket,
                "samples": n,
                "avgAbsR1": round(avg_abs_r1, 3),
                "avgScore": round(avg_score, 3),
                "posRate": round(pos_rate, 3),
                "negRate": round(neg_rate, 3),
            }
        )

    covered = [s for s in stats if s["samples"] > 0]
    uncovered = [s["ticker"] for s in stats if s["samples"] == 0]

    promote = sorted(
        [
            s
            for s in covered
            if s["samples"] >= 2 and (s["avgAbsR1"] >= 1.0 or s["avgScore"] >= 0.75)
        ],
        key=lambda x: (x["avgScore"], x["avgAbsR1"], x["samples"]),
        reverse=True,
    )

    demote = sorted(
        [
            s
            for s in covered
            if s["samples"] >= 2 and s["avgAbsR1"] <= 0.35 and abs(s["avgScore"]) <= 0.1
        ],
        key=lambda x: (x["avgAbsR1"], x["samples"]),
    )

    out = {
        "status": "ok",
        "lookbackRuns": len(run_ts),
        "universeSize": len(universe),
        "coveredSymbols": len(covered),
        "coveragePct": round((len(covered) / max(1, len(universe))) * 100, 1),
        "uncoveredSymbols": uncovered,
        "promote": promote[:15],
        "demote": demote[:15],
        "topMomentum": sorted(covered, key=lambda x: x["avgAbsR1"], reverse=True)[:15],
    }
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
