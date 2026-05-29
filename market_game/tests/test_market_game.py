from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
import sys
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from market_game.db import connect
from market_game.market_tracker import load_signals_from_payload, latest_signals, upsert_signals
from market_game.paper_trading import close_trade, open_trade, open_positions, scoreboard
from market_game.slack_render import handle_slack_text, render_scoreboard


PAYLOAD = {
    "generated_at": "2026-05-28T04:58:09+00:00",
    "signals": [
        {"symbol": "AAPL", "signal": "LONG", "score": 63.75, "confidence": "MEDIUM", "confidence_score": 0.643, "close": 100.0, "atr_pct": 1.71, "rsi14": 86.65},
        {"symbol": "BTC-USD", "signal": "SHORT", "score": -48.08, "confidence": "MEDIUM", "confidence_score": 0.523, "close": 50000.0, "atr_pct": 2.59, "rsi14": 19.56},
    ],
}


class MarketGameTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.conn = connect(Path(self.tmp.name) / "game.sqlite")
        self.signals = load_signals_from_payload(PAYLOAD)
        upsert_signals(self.conn, self.signals, imported_at="2026-05-28T05:00:00Z")

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    def test_imports_latest_signals(self):
        rows = latest_signals(self.conn, limit=5)
        self.assertEqual([r["symbol"] for r in rows], ["AAPL", "BTC-USD"])
        self.assertEqual(rows[0]["signal"], "LONG")

    def test_opens_and_marks_long_trade(self):
        trade = open_trade(
            self.conn,
            slack_user_id="U1",
            display_name="Pat",
            symbol="AAPL",
            direction="BUY",
            notional="1000",
        )
        self.assertEqual(trade["direction"], "LONG")

        updated = dict(PAYLOAD)
        updated["generated_at"] = "2026-05-29T04:58:09+00:00"
        updated["signals"] = [dict(PAYLOAD["signals"][0], close=110.0)]
        upsert_signals(self.conn, load_signals_from_payload(updated), imported_at="2026-05-29T05:00:00Z")

        positions = open_positions(self.conn, slack_user_id="U1")
        self.assertAlmostEqual(positions[0].unrealized_pnl, 100.0)
        board = scoreboard(self.conn)
        self.assertAlmostEqual(board[0].total_pnl, 100.0)

    def test_short_trade_pnl_and_close(self):
        trade = open_trade(
            self.conn,
            slack_user_id="U2",
            display_name="Lee",
            symbol="BTC-USD",
            direction="SHORT",
            notional="1000",
        )
        closed = close_trade(self.conn, trade["trade_id"], price=45000.0)
        self.assertEqual(closed["status"], "CLOSED")
        self.assertAlmostEqual(float(closed["realized_pnl"]), 100.0)

    def test_slack_handler_opens_trade_and_renders_scoreboard(self):
        opened = handle_slack_text(
            self.conn,
            text="@OpenClaw paper buy AAPL 1000",
            slack_user_id="U3",
            display_name="Sam",
        )
        self.assertIn("Opened paper trade #", opened)
        board = render_scoreboard(self.conn)
        self.assertIn("Sam", board)

    def test_slack_handler_cannot_close_another_users_trade(self):
        trade = open_trade(
            self.conn,
            slack_user_id="U4",
            display_name="Dana",
            symbol="AAPL",
            direction="LONG",
            notional="1000",
        )
        response = handle_slack_text(
            self.conn,
            text=f"@OpenClaw paper close {trade['trade_id']}",
            slack_user_id="U5",
            display_name="Riley",
        )
        self.assertIn("only close your own", response)


if __name__ == "__main__":
    unittest.main()
