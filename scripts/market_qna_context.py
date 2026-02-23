#!/usr/bin/env python3
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

LATEST_PATH = Path("data/latest_heartbeat.json")
DB_PATH = Path("data/market_heartbeat.sqlite")
OUT_PATH = Path("data/market_qna_context.json")


def _load_latest_payload():
    if LATEST_PATH.exists():
        try:
            return json.loads(LATEST_PATH.read_text(encoding="utf-8"))
        except Exception:
            pass

    if DB_PATH.exists():
        conn = sqlite3.connect(str(DB_PATH))
        cur = conn.cursor()
        cur.execute("SELECT payload_json FROM heartbeat_runs ORDER BY id DESC LIMIT 1")
        row = cur.fetchone()
        conn.close()
        if row and row[0]:
            return json.loads(row[0])

    return None


def _extract_fib_state(triggers):
    fib_below_50 = any("below 50% fib" in t for t in triggers)
    fib_below_618 = any("below 61.8% fib" in t for t in triggers)
    fib_above_236 = any("above 23.6% fib" in t for t in triggers)
    return {
        "below50": fib_below_50,
        "below618": fib_below_618,
        "above236": fib_above_236,
    }


def _recommendation(payload):
    triggers = payload.get("triggers", []) or []
    options_mode = payload.get("optionsMode")
    options_state = payload.get("optionsState")
    options_score = payload.get("optionsFreeScore")
    trade_decision = payload.get("tradeDecision")
    risk_guardrails = payload.get("riskGuardrails") or {}
    fib = _extract_fib_state(triggers)

    bias = "neutral"
    setup = "wait"
    rationale = []

    if fib["below618"]:
        bias = "bearish"
        setup = "put_debit_spread_or_wait_for_reclaim"
        rationale.append("price below 61.8% fib")
    elif fib["below50"]:
        bias = "bearish_to_neutral"
        setup = "failed_retest_put_spread_preferred"
        rationale.append("price below 50% fib")
    elif fib["above236"]:
        bias = "bullish"
        setup = "calls_on_hold_above_reclaimed_level"
        rationale.append("price above 23.6% fib resistance")
    else:
        rationale.append("no major fib breach trigger")

    if options_state in ("OFF", "DEGRADED") or options_mode == "fallback-proxy":
        rationale.append("options flow confidence limited (fallback/degraded free chain)")
    else:
        rationale.append(f"free options chain active (state={options_state}, score={options_score})")

    if trade_decision == "NO_TRADE":
        setup = "no_trade_human_review_only"
        rationale.append(risk_guardrails.get("decisionReason") or "risk guardrails currently block actionability")

    return {
        "bias": bias,
        "preferredSetup": setup,
        "tradeDecision": trade_decision,
        "actionability": payload.get("actionability"),
        "rationale": rationale,
    }


def main():
    payload = _load_latest_payload()
    if not payload:
        out = {
            "asOf": datetime.now(timezone.utc).isoformat(),
            "ok": False,
            "error": "No heartbeat payload found",
        }
        OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        OUT_PATH.write_text(json.dumps(out, indent=2), encoding="utf-8")
        print(json.dumps(out))
        return

    triggers = payload.get("triggers", []) or []
    out = {
        "asOf": payload.get("asOf"),
        "eventId": payload.get("eventId"),
        "ok": True,
        "executionMode": payload.get("executionMode"),
        "humanExecutionOnly": payload.get("humanExecutionOnly"),
        "trafficLight": payload.get("trafficLight"),
        "confidence": payload.get("confidence"),
        "critical": payload.get("critical"),
        "actionability": payload.get("actionability"),
        "tradeDecision": payload.get("tradeDecision"),
        "triggerFamily": payload.get("triggerFamily"),
        "directionBias": payload.get("directionBias"),
        "reasonCodes": payload.get("reasonCodes", []),
        "signalBucket": payload.get("signalBucket"),
        "expectedHorizonSessions": payload.get("expectedHorizonSessions"),
        "invalidationLevel": payload.get("invalidationLevel"),
        "playbookAction": payload.get("playbookAction"),
        "optionsMode": payload.get("optionsMode"),
        "optionsState": payload.get("optionsState"),
        "optionsFreeScore": payload.get("optionsFreeScore"),
        "optionsSummary": payload.get("optionsSummary"),
        "optionsSourceHealth": payload.get("optionsSourceHealth"),
        "optionsStatusLine": payload.get("optionsStatusLine"),
        "topDrivers": payload.get("topDrivers", [])[:3],
        "triggers": triggers,
        "fibState": _extract_fib_state(triggers),
        "tradeLens": _recommendation(payload),
        "riskGuardrails": payload.get("riskGuardrails"),
        "dataGaps": payload.get("dataGaps") or payload.get("paidDataGaps", []),
        "paidDataGaps": payload.get("paidDataGaps", []),
    }

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(json.dumps(out))


if __name__ == "__main__":
    main()
