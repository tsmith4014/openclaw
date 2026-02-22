# Financial Monitoring Pipeline Plan (v1)

## Objective
Stand up a conservative, low-noise heartbeat-driven market monitor with Slack alerts and a daily cap.

## Scope (v1)
- Instruments: SLV, GLD, SPY, QQQ, IWV, BTC-USD, DXY (UUP fallback), ^VIX
- Trigger families:
  1) Fib breach (SLV priority)
  2) Volume anomaly
  3) Volatility regime shift
  4) Correlation break
  5) Unusual options activity (SLV, state-gated)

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
  - Options triggers contribute to alert logic only in `ON_FREE`
  - In `OFF`/`DEGRADED`, options acts as confidence modifier and context only
- Persistence:
  - Save every successful chain snapshot to `options_flow_runs`
  - Use snapshot deltas to improve signal quality over time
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

## Immediate Next Actions
1. Run isolated cron delivery test in near-term window.
2. If successful, schedule the full daily heartbeat windows as isolated jobs.
3. Post first test report and first live heartbeat report.
4. Tune thresholds after initial trigger observations.
