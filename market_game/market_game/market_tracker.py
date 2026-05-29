from __future__ import annotations

import json
import sqlite3
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable, Sequence

from .config import DEFAULT_SIGNALS_URL


@dataclass(frozen=True)
class Signal:
    symbol: str
    signal: str
    score: float | None
    confidence: str | None
    confidence_score: float | None
    close: float
    atr_pct: float | None
    rsi14: float | None
    generated_at: str


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def normalize_symbol(symbol: str) -> str:
    return symbol.strip().upper()


def normalize_direction(value: str) -> str:
    raw = value.strip().upper()
    if raw in {"BUY", "BULL", "BULLISH", "LONG"}:
        return "LONG"
    if raw in {"SELL", "BEAR", "BEARISH", "SHORT"}:
        return "SHORT"
    if raw == "NEUTRAL":
        return "NEUTRAL"
    raise ValueError(f"unsupported direction/signal: {value}")


def _float_or_none(value: object) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def load_signals_from_payload(payload: dict) -> list[Signal]:
    generated_at = str(payload.get("generated_at") or payload.get("asOf") or utc_now_iso())
    raw_signals = payload.get("signals")
    if not isinstance(raw_signals, list):
        raise ValueError("market tracker payload must contain a signals array")

    signals: list[Signal] = []
    for item in raw_signals:
        if not isinstance(item, dict):
            continue
        symbol = normalize_symbol(str(item.get("symbol") or ""))
        if not symbol:
            continue
        try:
            signal = normalize_direction(str(item.get("signal") or "NEUTRAL"))
        except ValueError:
            signal = "NEUTRAL"
        close = _float_or_none(item.get("close"))
        if close is None:
            continue
        signals.append(
            Signal(
                symbol=symbol,
                signal=signal,
                score=_float_or_none(item.get("score")),
                confidence=str(item.get("confidence")) if item.get("confidence") is not None else None,
                confidence_score=_float_or_none(item.get("confidence_score")),
                close=close,
                atr_pct=_float_or_none(item.get("atr_pct")),
                rsi14=_float_or_none(item.get("rsi14")),
                generated_at=generated_at,
            )
        )
    return signals


def fetch_signals(url: str = DEFAULT_SIGNALS_URL, timeout: float = 20.0) -> list[Signal]:
    req = urllib.request.Request(url, headers={"User-Agent": "openclaw-market-game/0.1"})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("market tracker response must be a JSON object")
    return load_signals_from_payload(payload)


def upsert_signals(conn: sqlite3.Connection, signals: Iterable[Signal], imported_at: str | None = None) -> int:
    ts = imported_at or utc_now_iso()
    rows = [
        (
            s.symbol,
            s.generated_at,
            s.signal,
            s.score,
            s.confidence,
            s.confidence_score,
            s.close,
            s.atr_pct,
            s.rsi14,
            ts,
        )
        for s in signals
    ]
    conn.executemany(
        """
        INSERT INTO imported_signals(
          symbol, generated_at, signal, score, confidence, confidence_score,
          close, atr_pct, rsi14, imported_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol, generated_at) DO UPDATE SET
          signal=excluded.signal,
          score=excluded.score,
          confidence=excluded.confidence,
          confidence_score=excluded.confidence_score,
          close=excluded.close,
          atr_pct=excluded.atr_pct,
          rsi14=excluded.rsi14,
          imported_at=excluded.imported_at
        """,
        rows,
    )
    conn.commit()
    return len(rows)


def latest_signal(conn: sqlite3.Connection, symbol: str) -> sqlite3.Row | None:
    return conn.execute(
        """
        SELECT * FROM imported_signals
        WHERE symbol = ?
        ORDER BY generated_at DESC, imported_at DESC
        LIMIT 1
        """,
        (normalize_symbol(symbol),),
    ).fetchone()


def latest_signals(
    conn: sqlite3.Connection,
    limit: int = 20,
    signal: str | None = None,
    symbols: Sequence[str] | None = None,
) -> list[sqlite3.Row]:
    filters: list[str] = []
    params: list[object] = []
    if signal:
        filters.append("s.signal = ?")
        params.append(normalize_direction(signal))
    if symbols:
        normalized = [normalize_symbol(s) for s in symbols if normalize_symbol(s)]
        if normalized:
            filters.append("s.symbol IN (%s)" % ",".join("?" for _ in normalized))
            params.extend(normalized)
    where = " AND " + " AND ".join(filters) if filters else ""
    params.append(max(1, int(limit)))
    return conn.execute(
        f"""
        SELECT s.*
        FROM imported_signals s
        JOIN (
          SELECT symbol, MAX(generated_at) AS generated_at
          FROM imported_signals
          GROUP BY symbol
        ) latest ON latest.symbol = s.symbol AND latest.generated_at = s.generated_at
        WHERE 1=1 {where}
        ORDER BY
          CASE s.signal WHEN 'LONG' THEN 0 WHEN 'SHORT' THEN 1 ELSE 2 END,
          ABS(COALESCE(s.score, 0)) DESC,
          s.symbol ASC
        LIMIT ?
        """,
        params,
    ).fetchall()
