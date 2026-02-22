# HEARTBEAT.md

Financial monitoring heartbeat (lean v1).

## Purpose
Catch meaningful market state changes with low token burn.

## When to run checks (America/Chicago)
- 02:15 — London open context pulse
- 08:30 — US open pulse
- 09:15 — US open follow-up
- 11:45 — Europe close context pulse
- 12:00 — Midday pre-break pulse
- 14:30 — Midday post-break pulse
- 15:00 — US close pulse
- 15:45 — US close follow-up + EOD summary

If current time is outside these windows, do not run a full market pass; return HEARTBEAT_OK unless there is an outstanding unresolved alert.

## Instruments (v2)
- Core anchors: SLV, GLD, SPY, QQQ, IWV, IWM, BTC-USD
- Macro context: UUP + UDN (dollar proxy pair), TLT (rates proxy), VIXY (volatility proxy)
- Rotating breadth buckets:
  - SPX leadership + sectors (financials/energy/healthcare/industrials/materials)
  - NDX leadership + semis/software breadth
  - R3K growth/cyclicals + precious-metals miners basket

## Trigger checks
1) Fib breach levels (SLV priority)
2) Volume anomaly vs rolling baseline
3) Volatility regime shift (VIX + realized vol proxy)
4) Correlation break (SLV vs SPY/QQQ/DXY proxies)
5) Unusual options activity for SLV (volume/OI anomalies, notable call/put skew) — only trigger-grade when optionsState=ON_FREE

## Free options data policy (v1)
- `optionsState` must be emitted every run: OFF / DEGRADED / ON_FREE
- `optionsFreeScore` (0-100) should summarize current free-chain usability
- Multi-source free options stack (SLV):
  1. CBOE delayed options endpoint (primary)
  2. Nasdaq option-chain endpoint (secondary)
  3. Yahoo options chain + cache (tertiary)
- Report derived options features when available:
  - put/call volume ratio
  - OI skew
  - near-ATM IV term slope (front vs next expiry)
  - deltas vs prior snapshot (vol/OI/skew)
- If state is OFF/DEGRADED, keep options as context/confidence modifier (not primary trigger driver)
- Endpoint hygiene:
  - Pace requests, retry with backoff on 429/5xx, and prefer cached Yahoo chain snapshots before new fetches
  - Prioritize reliability over speed; slower heartbeat runtime is acceptable

## Alert policy
- Post every trigger to Slack (for calibration phase).
- Daily cap: 6 alerts/day (unless CRITICAL).
- Mark CRITICAL when major level breach + (volume OR volatility confirmation).
- Otherwise post standard trigger alert.
- Conservative sensitivity: prefer fewer, higher-quality triggers over frequent low-confidence alerts.

## Output format
- Traffic light: Bull / Neutral / Bear
- Confidence: 0-100
- Top 3 drivers
- Options status line: `Options: <OFF|DEGRADED|ON_FREE> (mode=<...>, score=<0-100>)`
- Expanded detail only on trigger events and at 15:45 EOD pass

## Token discipline
- Keep heartbeat output concise unless trigger detected.
- If no trigger and no window event: HEARTBEAT_OK
