# Trading Decision Scorecard (v1)

Purpose: measure whether heartbeat alerts improve real trading decisions, not just model calibration.

## Core Principle
A signal is only valuable if it improves decisions (entry quality, risk control, consistency).

## Weekly KPIs (must track)
1. Alerts emitted
2. Actionable alerts (% that clear the tighter recommendation bar)
3. Directional hit rate at T+1 and T+3 sessions
4. Average forward move after alert (absolute and direction-adjusted)
5. False-positive rate (signal fired, no follow-through)
6. No-trade saves (times alert prevented bad trade)
7. Realized trade quality delta vs baseline discretionary behavior
8. Options-state attribution (OFF/DEGRADED/ON_FREE) for each alert
9. Incremental value of options-driven triggers vs price/volume-only triggers

## Alert Grading Rubric
- A: Clear setup + correct direction + manageable risk + playbook-compliant
- B: Correct direction but weaker follow-through or execution quality
- C: Mixed / unclear edge
- D: Wrong-way or low-information alert

## Evaluation Horizons
- Fast reaction: 1 session
- Swing confirmation: 3 sessions

## Current Automation
- `trade_outcomes` is now auto-labeled from stored `signal_events` plus free Stooq daily closes.
- Intraday alerts use the next session as the entry baseline to avoid same-day close lookahead.
- Post-close alerts use the same completed session close as the baseline.
- Heartbeat scorecard summaries are now scoped to `actionability='actionable'` by default so paper-trade tuning only reacts to recommendation-grade setups.
- Recommendation thresholds now auto-tighten when actionable T+1/T+3 history degrades.
- Current DB labels:
  - `horizon_1s_move_pct`
  - `horizon_3s_move_pct`
  - `directional_hit_1s`
  - `directional_hit_3s`
  - `opportunity_1s`
  - `opportunity_3s`
  - `grade`
- `grade` meaning:
  - `A`: correct at T+1 and T+3 with meaningful follow-through
  - `B`: correct, but follow-through is smaller or only partially mature
  - `C`: mixed / partial confirmation
  - `D`: wrong-way / low-information outcome

## Playbook Mapping (initial)
- Bearish long-dated unusual-options setup with strong direction confirmation -> Put debit spread bias
- Bullish long-dated unusual-options setup with strong direction confirmation -> Call debit spread bias
- Trigger board hit but recommendation bar not cleared -> Watchlist only / no paper trade
- Mixed signals / no confirmation -> No trade

## Process Rules
- Use controlled tuning only (no ad-hoc changes during a session).
- Any parameter change must include:
  - reason
  - expected KPI impact
  - rollback condition

## Weekly Review Template
- What improved:
- What degraded:
- Which trigger family added most value:
- Which trigger family added most noise:
- Keep / remove / retune decisions:
- Next week hypothesis:
