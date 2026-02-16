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
5) Unusual options activity for SLV (volume/OI anomalies, notable call/put skew)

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
- Expanded detail only on trigger events and at 15:45 EOD pass

## Token discipline
- Keep heartbeat output concise unless trigger detected.
- If no trigger and no window event: HEARTBEAT_OK
