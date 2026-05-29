# OpenClaw Market Game

Slack-first paper trading layer for OpenClaw market signals.

This is intentionally isolated from the legacy heartbeat scripts so it can move into its own OpenClaw plugin or standalone app later. The current branch keeps it in-tree so the custom work is committed and pushed with the rest of the local OpenClaw setup.

## What It Does

- Imports daily stock and crypto picks from `https://tsmith4014.github.io/market-tracker/latest_signals.json`.
- Stores the latest signal, score, confidence, close, ATR percent, and RSI per symbol.
- Lets trusted Slack users open paper LONG or SHORT trades against imported symbols.
- Uses fixed-notional simulated trades, defaulting to `$1,000` and capped by `MARKET_GAME_MAX_NOTIONAL`.
- Marks open positions to the latest imported close.
- Renders a daily Slack-ready scoreboard with realized, unrealized, and total P&L.
- Keeps the existing unusual-options heartbeat behind `market_game.heartbeat_adapter` as a legacy boundary.

## Slack Command Shape

These are the intended Slack commands for the OpenClaw mention path:

- `@OpenClaw picks`
- `@OpenClaw paper buy AAPL 1000`
- `@OpenClaw paper short BTC-USD 500`
- `@OpenClaw paper close 12`
- `@OpenClaw portfolio`
- `@OpenClaw scoreboard`

The market game is paper-trading only. It does not connect to a broker and does not place real orders.

## CLI

Run from the OpenClaw workspace root:

```bash
python3 market_game/scripts/market_game_cli.py import-signals
python3 market_game/scripts/market_game_cli.py picks
python3 market_game/scripts/market_game_cli.py open --user U123 --symbol AAPL --direction LONG --notional 1000
python3 market_game/scripts/market_game_cli.py scoreboard
python3 market_game/scripts/market_game_cli.py daily
```

The default database is `data/market_game.sqlite`, which is ignored by git.

## Plugin Extraction Path

1. Keep this package as the domain layer: signal import, paper trading, scoring, and Slack renderers.
2. Add a thin OpenClaw plugin wrapper that routes Slack mentions to `handle_slack_text`.
3. Move the package to a separate repo once the Slack command surface stabilizes.
4. Keep the legacy heartbeat integration optional through `MARKET_GAME_ENABLE=1` in `scripts/run_heartbeat_pipeline.sh`.
