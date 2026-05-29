from __future__ import annotations

import json
from pathlib import Path
from typing import Any

LATEST_HEARTBEAT_PATH = Path("data/latest_heartbeat_launchd.json")
LATEST_HEARTBEAT_CONTEXT_PATH = Path("data/latest_heartbeat_context.json")
MARKET_QNA_CONTEXT_PATH = Path("data/market_qna_context.json")


def _load_json(path: str | Path) -> dict[str, Any]:
    p = Path(path)
    if not p.exists():
        return {}
    with p.open("r", encoding="utf-8") as f:
        payload = json.load(f)
    return payload if isinstance(payload, dict) else {}


def load_latest_heartbeat(path: str | Path = LATEST_HEARTBEAT_PATH) -> dict[str, Any]:
    return _load_json(path)


def load_market_qna_context(path: str | Path = MARKET_QNA_CONTEXT_PATH) -> dict[str, Any]:
    return _load_json(path)


def legacy_context_summary() -> dict[str, Any]:
    """Expose the legacy heartbeat context behind a small app boundary."""
    heartbeat = load_latest_heartbeat()
    qna = load_market_qna_context()
    return {
        "heartbeatAsOf": heartbeat.get("asOf"),
        "trafficLight": heartbeat.get("trafficLight"),
        "confidence": heartbeat.get("confidence"),
        "focusSymbol": heartbeat.get("focusSymbol"),
        "qnaAsOf": qna.get("asOf"),
    }
