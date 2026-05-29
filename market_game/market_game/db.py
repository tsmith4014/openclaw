from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA_VERSION = 1


def connect(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    if path.parent and str(path.parent) != ".":
        path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    init_db(conn)
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS schema_meta (
          key TEXT PRIMARY KEY,
          value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS imported_signals (
          symbol TEXT NOT NULL,
          generated_at TEXT NOT NULL,
          signal TEXT NOT NULL,
          score REAL,
          confidence TEXT,
          confidence_score REAL,
          close REAL NOT NULL,
          atr_pct REAL,
          rsi14 REAL,
          imported_at TEXT NOT NULL,
          PRIMARY KEY (symbol, generated_at)
        );

        CREATE INDEX IF NOT EXISTS idx_imported_signals_generated
          ON imported_signals(generated_at DESC, imported_at DESC);

        CREATE TABLE IF NOT EXISTS players (
          slack_user_id TEXT PRIMARY KEY,
          display_name TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS paper_trades (
          trade_id INTEGER PRIMARY KEY AUTOINCREMENT,
          slack_user_id TEXT NOT NULL REFERENCES players(slack_user_id),
          symbol TEXT NOT NULL,
          direction TEXT NOT NULL CHECK(direction IN ('LONG', 'SHORT')),
          notional REAL NOT NULL,
          quantity REAL NOT NULL,
          entry_price REAL NOT NULL,
          entry_signal TEXT,
          entry_score REAL,
          opened_at TEXT NOT NULL,
          status TEXT NOT NULL CHECK(status IN ('OPEN', 'CLOSED')),
          close_price REAL,
          closed_at TEXT,
          realized_pnl REAL,
          source TEXT NOT NULL,
          metadata_json TEXT NOT NULL DEFAULT '{}'
        );

        CREATE INDEX IF NOT EXISTS idx_paper_trades_user_status
          ON paper_trades(slack_user_id, status);

        CREATE INDEX IF NOT EXISTS idx_paper_trades_symbol_status
          ON paper_trades(symbol, status);
        """
    )
    conn.execute(
        "INSERT OR REPLACE INTO schema_meta(key, value) VALUES('schema_version', ?)",
        (str(SCHEMA_VERSION),),
    )
    conn.commit()
