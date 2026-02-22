# Trading Decision Scorecard (v1)

Purpose: measure whether heartbeat alerts improve real trading decisions, not just model calibration.

## Core Principle
A signal is only valuable if it improves decisions (entry quality, risk control, consistency).

## Weekly KPIs (must track)
1. Alerts emitted
2. Actionable alerts (% with clear playbook action)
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

## Playbook Mapping (initial)
- Fib break below 50% + volume/vol confirmation + bearish skew -> Put debit spread bias
- Reclaim + hold above 50% + confirmation breadth -> Call debit spread bias
- Mixed signals / no confirmation -> No trade

## Process Rules
- Freeze tuning for 2 weeks while measuring this scorecard.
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
