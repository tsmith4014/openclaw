from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path

DEFAULT_SIGNALS_URL = "https://tsmith4014.github.io/market-tracker/latest_signals.json"
DEFAULT_BACKTEST_REPORT_URL = "https://tsmith4014.github.io/market-tracker/backtest_report.md"
DEFAULT_DB_PATH = Path(os.environ.get("MARKET_GAME_DB", "data/market_game.sqlite"))
DEFAULT_STARTING_CASH = Decimal(os.environ.get("MARKET_GAME_STARTING_CASH", "100000"))
DEFAULT_TRADE_NOTIONAL = Decimal(os.environ.get("MARKET_GAME_DEFAULT_NOTIONAL", "1000"))
DEFAULT_MAX_NOTIONAL = Decimal(os.environ.get("MARKET_GAME_MAX_NOTIONAL", "10000"))
