#!/usr/bin/env python3
import json
import os
import sys
from datetime import datetime, timezone

import heartbeat_report as hr

MAX_ROWS = max(1, int(os.getenv("HB_TRADE_OUTCOME_LABEL_MAX_ROWS", os.getenv("HB_LABEL_MAX_ROWS", "300"))))
STRICT_MODE = hr.TRADE_OUTCOME_LABEL_STRICT
RUN_LOG_PATH = os.getenv("HB_LABEL_RUN_LOG_PATH", "data/latest_labeling_run.json")


def _write_run_log(payload):
    try:
        out_dir = os.path.dirname(RUN_LOG_PATH)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(RUN_LOG_PATH, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        return True, None
    except Exception as e:
        err = hr._err_text(e)
        print(f"[label] run-log write failed: {RUN_LOG_PATH}: {err}", file=sys.stderr)
        return False, err


def _finalize(payload, exit_code):
    log_ok, log_err = _write_run_log(payload)
    if not log_ok:
        payload.setdefault("warnings", []).append(f"run-log-write-failed:{log_err}")
    print(json.dumps(payload))
    return exit_code


def main():
    payload = hr.run_trade_outcome_labeling(
        max_rows=MAX_ROWS,
        strict=STRICT_MODE,
        now_utc=datetime.now(timezone.utc),
    )
    if payload.get("status") == "error":
        exit_code = 2 if STRICT_MODE else 1
    elif payload.get("status") in {"missing-db", "missing-schema"}:
        exit_code = 1
    else:
        exit_code = 0
    return _finalize(payload, exit_code)


if __name__ == "__main__":
    raise SystemExit(main())
