from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from .config import DEFAULT_MAX_NOTIONAL, DEFAULT_TRADE_NOTIONAL
from .market_tracker import latest_signal, normalize_direction, normalize_symbol, utc_now_iso


@dataclass(frozen=True)
class OpenPosition:
    trade_id: int
    slack_user_id: str
    display_name: str | None
    symbol: str
    direction: str
    notional: float
    quantity: float
    entry_price: float
    mark_price: float
    opened_at: str
    unrealized_pnl: float
    unrealized_pct: float


@dataclass(frozen=True)
class ScoreboardRow:
    slack_user_id: str
    display_name: str | None
    realized_pnl: float
    unrealized_pnl: float
    total_pnl: float
    open_positions: int
    closed_trades: int


def _decimal(value: str | int | float | Decimal) -> Decimal:
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"invalid money amount: {value}") from exc
    if amount <= 0:
        raise ValueError("amount must be positive")
    return amount


def _ensure_player(conn: sqlite3.Connection, slack_user_id: str, display_name: str | None = None) -> None:
    now = utc_now_iso()
    conn.execute(
        """
        INSERT INTO players(slack_user_id, display_name, created_at, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(slack_user_id) DO UPDATE SET
          display_name=COALESCE(excluded.display_name, players.display_name),
          updated_at=excluded.updated_at
        """,
        (slack_user_id, display_name, now, now),
    )


def open_trade(
    conn: sqlite3.Connection,
    *,
    slack_user_id: str,
    symbol: str,
    direction: str,
    notional: str | int | float | Decimal = DEFAULT_TRADE_NOTIONAL,
    display_name: str | None = None,
    source: str = "market-tracker",
) -> sqlite3.Row:
    symbol_norm = normalize_symbol(symbol)
    direction_norm = normalize_direction(direction)
    if direction_norm == "NEUTRAL":
        raise ValueError("paper trades must be LONG or SHORT")

    amount = _decimal(notional)
    max_notional = _decimal(DEFAULT_MAX_NOTIONAL)
    if amount > max_notional:
        raise ValueError(f"notional cannot exceed {max_notional}")

    signal = latest_signal(conn, symbol_norm)
    if signal is None:
        raise ValueError(f"no imported market-tracker signal for {symbol_norm}")
    entry_price = float(signal["close"])
    if entry_price <= 0:
        raise ValueError(f"latest price for {symbol_norm} is not tradeable: {entry_price}")

    quantity = float(amount) / entry_price
    opened_at = utc_now_iso()
    _ensure_player(conn, slack_user_id, display_name)
    cur = conn.execute(
        """
        INSERT INTO paper_trades(
          slack_user_id, symbol, direction, notional, quantity, entry_price,
          entry_signal, entry_score, opened_at, status, source, metadata_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?)
        """,
        (
            slack_user_id,
            symbol_norm,
            direction_norm,
            float(amount),
            quantity,
            entry_price,
            signal["signal"],
            signal["score"],
            opened_at,
            source,
            json.dumps({"generated_at": signal["generated_at"], "confidence": signal["confidence"]}),
        ),
    )
    conn.commit()
    return get_trade(conn, int(cur.lastrowid))


def get_trade(conn: sqlite3.Connection, trade_id: int) -> sqlite3.Row:
    row = conn.execute(
        """
        SELECT t.*, p.display_name
        FROM paper_trades t
        LEFT JOIN players p ON p.slack_user_id = t.slack_user_id
        WHERE t.trade_id = ?
        """,
        (trade_id,),
    ).fetchone()
    if row is None:
        raise ValueError(f"paper trade not found: {trade_id}")
    return row


def pnl_for(direction: str, entry_price: float, mark_price: float, quantity: float) -> float:
    if direction == "LONG":
        return (mark_price - entry_price) * quantity
    if direction == "SHORT":
        return (entry_price - mark_price) * quantity
    raise ValueError(f"unsupported direction: {direction}")


def close_trade(
    conn: sqlite3.Connection,
    trade_id: int,
    price: float | None = None,
    slack_user_id: str | None = None,
) -> sqlite3.Row:
    row = get_trade(conn, trade_id)
    if slack_user_id is not None and row["slack_user_id"] != slack_user_id:
        raise ValueError("you can only close your own paper trades")
    if row["status"] == "CLOSED":
        return row
    mark = float(price) if price is not None else None
    if mark is None:
        signal = latest_signal(conn, row["symbol"])
        if signal is None:
            raise ValueError(f"no current signal price for {row['symbol']}")
        mark = float(signal["close"])
    if mark <= 0:
        raise ValueError("close price must be positive")
    realized = pnl_for(row["direction"], float(row["entry_price"]), mark, float(row["quantity"]))
    conn.execute(
        """
        UPDATE paper_trades
        SET status='CLOSED', close_price=?, closed_at=?, realized_pnl=?
        WHERE trade_id=?
        """,
        (mark, utc_now_iso(), realized, trade_id),
    )
    conn.commit()
    return get_trade(conn, trade_id)


def open_positions(conn: sqlite3.Connection, slack_user_id: str | None = None) -> list[OpenPosition]:
    params: list[object] = []
    where = "WHERE t.status='OPEN'"
    if slack_user_id:
        where += " AND t.slack_user_id=?"
        params.append(slack_user_id)
    rows = conn.execute(
        f"""
        SELECT t.*, p.display_name, s.close AS mark_price
        FROM paper_trades t
        LEFT JOIN players p ON p.slack_user_id = t.slack_user_id
        LEFT JOIN (
          SELECT s1.* FROM imported_signals s1
          JOIN (
            SELECT symbol, MAX(generated_at) AS generated_at
            FROM imported_signals
            GROUP BY symbol
          ) latest ON latest.symbol = s1.symbol AND latest.generated_at = s1.generated_at
        ) s ON s.symbol = t.symbol
        {where}
        ORDER BY t.opened_at ASC, t.trade_id ASC
        """,
        params,
    ).fetchall()
    positions: list[OpenPosition] = []
    for row in rows:
        mark = float(row["mark_price"] if row["mark_price"] is not None else row["entry_price"])
        qty = float(row["quantity"])
        entry = float(row["entry_price"])
        pnl = pnl_for(row["direction"], entry, mark, qty)
        pct = pnl / float(row["notional"]) if float(row["notional"]) else 0.0
        positions.append(
            OpenPosition(
                trade_id=int(row["trade_id"]),
                slack_user_id=row["slack_user_id"],
                display_name=row["display_name"],
                symbol=row["symbol"],
                direction=row["direction"],
                notional=float(row["notional"]),
                quantity=qty,
                entry_price=entry,
                mark_price=mark,
                opened_at=row["opened_at"],
                unrealized_pnl=pnl,
                unrealized_pct=pct,
            )
        )
    return positions


def scoreboard(conn: sqlite3.Connection) -> list[ScoreboardRow]:
    players = conn.execute(
        """
        SELECT p.slack_user_id, p.display_name,
               COALESCE(SUM(CASE WHEN t.status='CLOSED' THEN t.realized_pnl ELSE 0 END), 0) AS realized_pnl,
               SUM(CASE WHEN t.status='OPEN' THEN 1 ELSE 0 END) AS open_positions,
               SUM(CASE WHEN t.status='CLOSED' THEN 1 ELSE 0 END) AS closed_trades
        FROM players p
        LEFT JOIN paper_trades t ON t.slack_user_id = p.slack_user_id
        GROUP BY p.slack_user_id, p.display_name
        """
    ).fetchall()
    open_by_user: dict[str, float] = {}
    for pos in open_positions(conn):
        open_by_user[pos.slack_user_id] = open_by_user.get(pos.slack_user_id, 0.0) + pos.unrealized_pnl
    rows: list[ScoreboardRow] = []
    for player in players:
        realized = float(player["realized_pnl"] or 0.0)
        unrealized = float(open_by_user.get(player["slack_user_id"], 0.0))
        rows.append(
            ScoreboardRow(
                slack_user_id=player["slack_user_id"],
                display_name=player["display_name"],
                realized_pnl=realized,
                unrealized_pnl=unrealized,
                total_pnl=realized + unrealized,
                open_positions=int(player["open_positions"] or 0),
                closed_trades=int(player["closed_trades"] or 0),
            )
        )
    return sorted(rows, key=lambda r: (r.total_pnl, r.realized_pnl), reverse=True)
