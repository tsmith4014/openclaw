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
  5) Unusual options activity (SLV)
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
