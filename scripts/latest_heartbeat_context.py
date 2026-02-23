#!/usr/bin/env python3
import json
import sqlite3
from pathlib import Path

DB_PATH = Path("data/market_heartbeat.sqlite")
OUT_PATH = Path("data/latest_heartbeat_context.json")


def main():
    if not DB_PATH.exists():
        print(json.dumps({"error": f"missing db: {DB_PATH}"}))
        return

    conn = sqlite3.connect(str(DB_PATH))
    cur = conn.cursor()
    cur.execute("SELECT id, ts_utc, payload_json FROM heartbeat_runs ORDER BY id DESC LIMIT 1")
    row = cur.fetchone()
    conn.close()

    if not row:
        print(json.dumps({"error": "no heartbeat runs found"}))
        return

    _, ts_utc, payload_json = row
    payload = json.loads(payload_json)

    context = {
        "asOf": ts_utc,
        "eventId": payload.get("eventId"),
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
        "triggers": payload.get("triggers", []),
        "topDrivers": payload.get("topDrivers", []),
        "riskGuardrails": payload.get("riskGuardrails"),
        "dataGaps": payload.get("dataGaps") or payload.get("paidDataGaps", []),
        "paidDataGaps": payload.get("paidDataGaps", []),
    }

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(context, indent=2), encoding="utf-8")
    print(json.dumps(context))


if __name__ == "__main__":
    main()
