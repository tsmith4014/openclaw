# HEARTBEAT.md

Financial monitoring heartbeat (lean v1).

## Purpose
Catch meaningful market state changes with low token burn.

## When to run checks (America/Chicago)
- 10:00 — live-session scan with fresher market data and same-day flow context
- 18:22 — after-close recap / next-session prep

Current launchd schedule is intentionally only twice daily. The morning run is the in-session read; the evening run is the recap/watchlist pass.

## Instruments (v2)
- Core anchors: SPY, QQQ, IWV, IWM, GLD, BTC-USD
- Macro context: SLV, UUP + UDN (dollar proxy pair), TLT (rates proxy), VIXY (volatility proxy)
- Rotating breadth buckets:
  - SPX leadership + sectors (financials/energy/healthcare/industrials/materials)
  - NDX leadership + semis/software breadth
  - R3K growth/cyclicals + precious-metals miners basket

## Trigger checks
1) Broad options-flow anomalies across the scanned universe
2) Volume anomaly vs rolling baseline
3) Volatility regime shift (VIX + realized vol proxy)
4) Market-profile / macro context shifts
5) Correlation context shifts (non-seeding; research context only)

Options trigger sourcing rules:
- Trigger candidates are selected from highest anomaly scores across the **full scan universe**.
- Watchlist is monitoring context and is not the only trigger source.
- Trigger-grade options flow requires ON_FREE or approved off-hours prior-session grace.
- SLV is tracked as metals/macro context only and does not seed trigger alerts.

## Free options data policy (v1)
- `optionsState` must be emitted every run: OFF / DEGRADED / ON_FREE
- `optionsFreeScore` (0-100) should summarize current free-chain usability
- Multi-source free options stack:
  1. CBOE delayed options endpoint (primary)
  2. Nasdaq option-chain endpoint (secondary)
  3. Yahoo options chain + cache (tertiary)
- Report derived options features when available:
  - put/call volume ratio
  - OI skew
  - near-ATM IV term slope (front vs next expiry)
  - deltas vs prior snapshot (vol/OI/skew)
- If state is OFF/DEGRADED, keep options as context/confidence modifier (not primary trigger driver)
- Off-hours prior-session grace:
  - Most recent completed session may be used outside market hours.
  - In grace windows (for example Sunday using Friday session), do not apply stale penalty.
- Endpoint hygiene:
  - Pace requests, retry with backoff on 429/5xx, and prefer cached Yahoo chain snapshots before new fetches
  - Prioritize reliability over speed; slower heartbeat runtime is acceptable

## Alert policy
- Post one heartbeat summary to Slack per run (include top triggers/candidates when present).
- Daily cap: 6 alerts/day (unless CRITICAL).
- CRITICAL is reserved for exceptional options flow only: extreme significance tier, premium scale, and direction confirmation all well above the normal recommendation bar.
- Standard trigger alerts may still post as watchlist-only when the recommendation bar is not cleared.
- Conservative sensitivity: prefer fewer, higher-quality triggers over frequent low-confidence alerts.

## Output format
- Plain-English Plan (non-technical):
  - lead setup
  - why it matters
  - what to do next
  - risk lens
- Trade Cards:
  - only recommendation-grade setups
  - strike lane / duration lane / management template
- Verification Queue:
  - prior trigger OI follow-up status
  - scorecard refresh status
- Technical Appendix:
  - scan coverage, thresholds, rate pressure, trigger board, scorecard summary

## Token discipline
- Keep heartbeat output concise unless trigger detected.
- If no trigger and no window event: HEARTBEAT_OK
