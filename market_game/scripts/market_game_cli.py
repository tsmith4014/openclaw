#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from market_game.config import DEFAULT_DB_PATH, DEFAULT_SIGNALS_URL  # noqa: E402
from market_game.db import connect  # noqa: E402
from market_game.market_tracker import fetch_signals, latest_signals, load_signals_from_payload, upsert_signals  # noqa: E402
from market_game.paper_trading import close_trade, open_trade  # noqa: E402
from market_game.slack_render import handle_slack_text, render_scoreboard, render_signal_rows, render_trade, render_closed_trade  # noqa: E402


def add_db_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="SQLite database path")


def load_fixture(path: str) -> list:
    with open(path, "r", encoding="utf-8") as f:
        payload = json.load(f)
    if not isinstance(payload, dict):
        raise SystemExit("fixture must contain a JSON object")
    return load_signals_from_payload(payload)


def cmd_import(args: argparse.Namespace) -> int:
    conn = connect(args.db)
    signals = load_fixture(args.fixture) if args.fixture else fetch_signals(args.url, timeout=args.timeout)
    count = upsert_signals(conn, signals)
    print(f"Imported {count} market-tracker signals into {args.db}")
    return 0


def cmd_picks(args: argparse.Namespace) -> int:
    conn = connect(args.db)
    rows = latest_signals(conn, limit=args.limit, signal=args.signal)
    print(render_signal_rows(rows, limit=args.limit))
    return 0


def cmd_open(args: argparse.Namespace) -> int:
    conn = connect(args.db)
    row = open_trade(
        conn,
        slack_user_id=args.user,
        display_name=args.name,
        symbol=args.symbol,
        direction=args.direction,
        notional=args.notional,
    )
    print(render_trade(row))
    return 0


def cmd_close(args: argparse.Namespace) -> int:
    conn = connect(args.db)
    row = close_trade(conn, args.trade_id, price=args.price)
    print(render_closed_trade(row))
    return 0


def cmd_scoreboard(args: argparse.Namespace) -> int:
    conn = connect(args.db)
    print(render_scoreboard(conn))
    return 0


def cmd_handle(args: argparse.Namespace) -> int:
    conn = connect(args.db)
    print(handle_slack_text(conn, text=args.text, slack_user_id=args.user, display_name=args.name))
    return 0


def cmd_daily(args: argparse.Namespace) -> int:
    conn = connect(args.db)
    try:
        signals = load_fixture(args.fixture) if args.fixture else fetch_signals(args.url, timeout=args.timeout)
        count = upsert_signals(conn, signals)
        print(f"Market game daily: imported {count} signals.")
    except Exception as exc:
        print(f"Market game daily: signal import failed: {exc}")
    print(render_scoreboard(conn))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="OpenClaw market-game paper trading CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("import-signals", help="Import market-tracker JSON signals")
    add_db_arg(p)
    p.add_argument("--url", default=DEFAULT_SIGNALS_URL, help="latest_signals.json URL")
    p.add_argument("--fixture", help="Load signals from a local JSON fixture instead of the network")
    p.add_argument("--timeout", type=float, default=20.0, help="HTTP timeout in seconds")
    p.set_defaults(func=cmd_import)

    p = sub.add_parser("picks", help="Print Slack-ready current picks")
    add_db_arg(p)
    p.add_argument("--limit", type=int, default=12)
    p.add_argument("--signal", choices=["LONG", "SHORT", "NEUTRAL"], help="Filter by signal")
    p.set_defaults(func=cmd_picks)

    p = sub.add_parser("open", help="Open a paper trade")
    add_db_arg(p)
    p.add_argument("--user", required=True, help="Slack user id")
    p.add_argument("--name", help="Slack display name")
    p.add_argument("--symbol", required=True)
    p.add_argument("--direction", required=True, choices=["LONG", "SHORT", "BUY", "SELL"])
    p.add_argument("--notional", default="1000")
    p.set_defaults(func=cmd_open)

    p = sub.add_parser("close", help="Close a paper trade")
    add_db_arg(p)
    p.add_argument("--trade-id", type=int, required=True)
    p.add_argument("--price", type=float, help="Override close price")
    p.set_defaults(func=cmd_close)

    p = sub.add_parser("scoreboard", help="Print Slack-ready scoreboard")
    add_db_arg(p)
    p.set_defaults(func=cmd_scoreboard)

    p = sub.add_parser("handle", help="Handle a Slack-style market command")
    add_db_arg(p)
    p.add_argument("--user", required=True, help="Slack user id")
    p.add_argument("--name", help="Slack display name")
    p.add_argument("--text", required=True, help="Slack message text")
    p.set_defaults(func=cmd_handle)

    p = sub.add_parser("daily", help="Import signals and print the daily Slack scoreboard")
    add_db_arg(p)
    p.add_argument("--url", default=DEFAULT_SIGNALS_URL, help="latest_signals.json URL")
    p.add_argument("--fixture", help="Load signals from a local JSON fixture instead of the network")
    p.add_argument("--timeout", type=float, default=20.0, help="HTTP timeout in seconds")
    p.set_defaults(func=cmd_daily)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except Exception as exc:
        print(f"market-game error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
