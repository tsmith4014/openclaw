# Financial Monitoring Pipeline Plan (v1)

## Objective
Stand up a conservative, low-noise heartbeat-driven market monitor with Slack alerts and a daily cap.

## Scope (v1)
- Instruments: SPY, QQQ, IWV, GLD, BTC-USD, DXY (UUP fallback), ^VIX, with SLV as metals/macro context only
- Trigger families:
  1) Broad unusual long-dated options activity (full-universe scan, state-gated with prior-session grace)
  2) Volume anomaly
  3) Volatility regime shift
  4) Market-profile / macro context shifts
  5) Correlation context shifts

## Free Options Data (v1 implementation)
- Source stack (free, fallback order):
  1) CBOE delayed options endpoint
  2) Nasdaq option chain endpoint
  3) Yahoo options chain snapshots (best-effort), multi-expiry aggregation + cache
- Runtime state machine:
  - `OFF`: no chain data
  - `DEGRADED`: partial/stale/low-completeness chain
  - `ON_FREE`: chain present with minimum completeness/liquidity thresholds
- New outputs:
  - `optionsState`
  - `optionsFreeScore` (0-100 quality/readiness score)
  - `optionsSummary` derived features (put/call vol ratio, OI skew, near-ATM IV term slope, OI/volume deltas vs prior snapshot)
- Trigger policy:
  - Build trigger candidates from highest anomaly scores across the full scanned universe.
  - `optionsWatchlist` is monitoring context, not the only trigger source.
  - Options triggers contribute to alert logic in `ON_FREE`, and in approved off-hours prior-session grace windows.
  - In `OFF`/`DEGRADED` outside grace windows, options acts as confidence modifier and context only.
- Output policy:
  - Always include directional bias (`bullish`/`bearish`/`neutral`) for options candidates.
  - Treat anomaly scores as signal strength, never as prices.
- Persistence:
  - Save every successful chain snapshot to `options_flow_runs`
  - Save every scanned symbol row to `options_universe_scans`
  - Save long-DTE contract snapshots to `options_contract_snapshots`
  - Save trigger follow-up state to `options_trigger_followups`
  - Save alert/recommendation rows to `signal_events` + `trade_outcomes`
  - Auto-label T+1 / T+3 directional outcomes from free daily closes
  - Use snapshot deltas and labeled outcomes to improve signal quality over time
- Endpoint protection:
  - Global HTTP pacing between outbound calls (favor reliability over speed)
  - Exponential backoff + retry on 429/5xx responses
  - Yahoo options cache-first behavior (fresh TTL + stale fallback window) to avoid lockouts
  - Reduced per-run Yahoo expiry fan-out to lower call volume
- Delivery: Slack thread/channel with daily cap 6 (unless CRITICAL)

## Execution Phases

### Phase 1 — Reliability plumbing (now)
- Verify cron delivery path with isolated `agentTurn` jobs + announce delivery.
- Replace one-shot tests with repeatable near-term tests.
- Confirm visible output appears in Slack.

### Phase 2 — Heartbeat logic integration
- Bind scheduled prompts to HEARTBEAT.md rules.
- Ensure off-window behavior returns HEARTBEAT_OK.
- Ensure trigger windows produce concise summary output.

### Phase 3 — Signal quality and guardrails
- Conservative thresholds by default.
- Alert cap enforcement (6/day) with CRITICAL override.
- Log trigger reasons and confidence for calibration.

### Phase 4 — Data hardening
- Keep lean/free sources first.
- Add fallback checks and mismatch detection.
- Prepare optional upgrade path to Schwab/TOS-informed inputs.

## Current Operating Loop
1. Run daily heartbeat in research/alert-only mode (no execution automation).
2. Review full-scan trigger candidates and confidence path.
3. Log outcomes and retune thresholds/fallback caps from observed false positives/false negatives.
4. Keep secret handling and backup exclusions hardened.
