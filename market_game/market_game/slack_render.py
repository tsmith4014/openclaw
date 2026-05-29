from __future__ import annotations

import re
import sqlite3
from decimal import Decimal

from .config import DEFAULT_BACKTEST_REPORT_URL, DEFAULT_SIGNALS_URL, DEFAULT_TRADE_NOTIONAL
from .market_tracker import latest_signals, normalize_direction
from .paper_trading import close_trade, open_positions, open_trade, scoreboard

MENTION_RE = re.compile(r"^<@[^>]+>\s*|^@openclaw\s*", re.IGNORECASE)


def money(value: float) -> str:
    sign = "-" if value < 0 else ""
    return f"{sign}${abs(value):,.2f}"


def pct(value: float) -> str:
    return f"{value * 100:+.2f}%"


def render_help() -> str:
    return (
        "Market game commands:\n"
        "- `@OpenClaw picks` shows current market-tracker picks.\n"
        "- `@OpenClaw paper buy AAPL 1000` opens a $1,000 long paper trade.\n"
        "- `@OpenClaw paper short BTC-USD 500` opens a $500 short paper trade.\n"
        "- `@OpenClaw paper close 12` closes trade #12 at the latest imported price.\n"
        "- `@OpenClaw portfolio` shows your open paper positions.\n"
        "- `@OpenClaw scoreboard` shows channel P&L.\n"
        f"Signals: {DEFAULT_SIGNALS_URL}\n"
        f"Backtest: {DEFAULT_BACKTEST_REPORT_URL}"
    )


def render_signal_rows(rows: list[sqlite3.Row], limit: int = 12) -> str:
    if not rows:
        return "No market-tracker signals are imported yet."
    lines = ["Market-tracker picks:"]
    for row in rows[:limit]:
        score = "n/a" if row["score"] is None else f"{float(row['score']):+.2f}"
        confidence = row["confidence"] or "n/a"
        lines.append(
            f"- {row['symbol']}: {row['signal']} score {score}, confidence {confidence}, close {float(row['close']):g}"
        )
    return "\n".join(lines)


def render_trade(row: sqlite3.Row, prefix: str = "Opened") -> str:
    return (
        f"{prefix} paper trade #{row['trade_id']}: {row['direction']} {row['symbol']} "
        f"notional {money(float(row['notional']))} at {float(row['entry_price']):g}."
    )


def render_closed_trade(row: sqlite3.Row) -> str:
    return (
        f"Closed paper trade #{row['trade_id']}: {row['direction']} {row['symbol']} "
        f"at {float(row['close_price']):g}, realized P&L {money(float(row['realized_pnl'] or 0.0))}."
    )


def render_portfolio(conn: sqlite3.Connection, slack_user_id: str) -> str:
    rows = open_positions(conn, slack_user_id=slack_user_id)
    if not rows:
        return "You have no open paper positions."
    lines = ["Your open paper positions:"]
    for pos in rows:
        lines.append(
            f"- #{pos.trade_id} {pos.direction} {pos.symbol}: entry {pos.entry_price:g}, "
            f"mark {pos.mark_price:g}, P&L {money(pos.unrealized_pnl)} ({pct(pos.unrealized_pct)})"
        )
    return "\n".join(lines)


def render_scoreboard(conn: sqlite3.Connection) -> str:
    rows = scoreboard(conn)
    if not rows:
        return "Market game scoreboard: no paper trades yet. Use `@OpenClaw picks` then `@OpenClaw paper buy AAPL 1000` to join."
    lines = ["Market game scoreboard:"]
    for idx, row in enumerate(rows[:10], start=1):
        name = row.display_name or row.slack_user_id
        lines.append(
            f"{idx}. {name}: total {money(row.total_pnl)} "
            f"(realized {money(row.realized_pnl)}, open {money(row.unrealized_pnl)}, positions {row.open_positions})"
        )
    return "\n".join(lines)


def _clean_text(text: str) -> str:
    return MENTION_RE.sub("", text.strip()).strip()


def handle_slack_text(
    conn: sqlite3.Connection,
    *,
    text: str,
    slack_user_id: str,
    display_name: str | None = None,
) -> str:
    clean = _clean_text(text)
    if not clean or clean.lower() in {"help", "market help", "paper help"}:
        return render_help()

    parts = clean.split()
    head = parts[0].lower()
    if head in {"picks", "signals"}:
        rows = latest_signals(conn, limit=12)
        return render_signal_rows(rows)
    if head == "scoreboard":
        return render_scoreboard(conn)
    if head == "portfolio":
        return render_portfolio(conn, slack_user_id)

    if head == "paper":
        if len(parts) < 2:
            return render_help()
        action = parts[1].lower()
        if action in {"buy", "long", "short", "sell"}:
            if len(parts) < 3:
                return "Missing symbol. Example: `@OpenClaw paper buy AAPL 1000`."
            direction = normalize_direction(action)
            symbol = parts[2]
            try:
                notional = Decimal(parts[3]) if len(parts) >= 4 else DEFAULT_TRADE_NOTIONAL
            except Exception:
                return "Invalid notional. Example: `@OpenClaw paper buy AAPL 1000`."
            row = open_trade(
                conn,
                slack_user_id=slack_user_id,
                display_name=display_name,
                symbol=symbol,
                direction=direction,
                notional=notional,
            )
            return render_trade(row)
        if action == "close":
            if len(parts) < 3 or not parts[2].isdigit():
                return "Missing trade id. Example: `@OpenClaw paper close 12`."
            try:
                row = close_trade(conn, int(parts[2]), slack_user_id=slack_user_id)
            except ValueError as exc:
                return str(exc)
            return render_closed_trade(row)

    return (
        "I did not recognize that market-game command. "
        "Try `@OpenClaw picks`, `@OpenClaw paper buy AAPL 1000`, or `@OpenClaw scoreboard`."
    )
