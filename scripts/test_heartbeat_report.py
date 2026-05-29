import os
import json
import sys
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(__file__))
import heartbeat_report as hr


class HeartbeatCalibrationTests(unittest.TestCase):
    def test_calibration_insufficient_history(self):
        cal = hr.compute_calibration_from_rows([], min_samples=5)
        self.assertIsNone(cal)

    def test_calibration_positive_relation_nudges_up(self):
        rows = []
        # confidence rising with stronger persistent outcomes
        for i in range(50):
            conf = 40 + i
            rows.append({
                "confidence": conf,
                "trigger_count": 2 if i >= 25 else 0,
                "critical": 1 if i >= 40 else 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        self.assertIsNotNone(cal)
        adjusted, meta = hr.apply_confidence_calibration(60, cal)
        self.assertGreaterEqual(adjusted, 58)
        self.assertEqual(meta.get("status"), "ok")

    def test_strict_local_support_factor_damps_when_nearby_strict_history_is_thin(self):
        rows = []
        for i in range(100):
            conf = 58 + (i % 12)
            rows.append({
                "confidence": conf,
                "trigger_count": 1 if (i % 13 == 0 and conf <= 62) else 0,
                "critical": 0,
                "should_alert": 1,
            })

        factor, meta = hr.confidence_strict_local_support_factor(rows, raw_conf=68)
        self.assertLess(factor, 0.8)
        self.assertLess(meta.get("strictLocalSupport", 99), 3)

    def test_recent_brier_drift_factor_damps_when_recent_quality_worsens(self):
        self.assertEqual(hr.recent_brier_drift_factor(0.20, 0.21), 1.0)
        drifted = hr.recent_brier_drift_factor(0.20, 0.28)
        self.assertLess(drifted, 0.9)
        self.assertGreaterEqual(drifted, 0.78)

    def test_strict_share_drift_factor_damps_when_recent_strict_share_slumps(self):
        self.assertEqual(hr.strict_share_drift_factor(0.28, 0.27), 1.0)
        drifted = hr.strict_share_drift_factor(0.30, 0.10)
        self.assertLess(drifted, 0.9)
        self.assertGreaterEqual(drifted, 0.76)

    def test_strict_high_confidence_brier_factor_damps_when_hi_conf_predictions_miss(self):
        rows = []
        for i in range(130):
            rows.append({
                "confidence": 68 if i >= 50 else 56,
                "trigger_count": 0 if i >= 50 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 50 else 0,
            })

        factor, meta = hr.strict_high_confidence_brier_factor(rows)
        self.assertLess(factor, 0.9)
        self.assertEqual(meta.get("status"), "ok")

    def test_strict_high_confidence_brier_drift_factor_damps_when_recent_hi_conf_brier_worsens(self):
        rows = []
        # Older history: decent strict follow-through at high confidence.
        for i in range(110):
            rows.append({
                "confidence": 68,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        # Recent window: high confidence underperforms.
        for i in range(70):
            rows.append({
                "confidence": 68,
                "trigger_count": 1 if i % 8 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        factor, meta = hr.strict_high_confidence_brier_drift_factor(rows, recent_window=100)
        self.assertLess(factor, 0.92)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreater(meta.get("strictBrierDrift", 0.0), 0.01)

    def test_apply_calibration_surfaces_hi_conf_strict_brier_drift_meta(self):
        cal = {
            "slope": 0.09,
            "intercept": 0.06,
            "samples": 170,
            "effectiveSamples": 130.0,
            "observedRate": 0.50,
            "r2": 0.70,
            "lift": 0.12,
            "recentLift": 0.08,
            "brier": 0.19,
            "recentBrier": 0.20,
            "highConfidenceStrictBrierDriftFactor": 0.84,
            "highConfidenceStrictBrierDriftMeta": {"status": "ok", "strictBrierDrift": 0.06},
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertIn("calHighConfidenceStrictBrierDriftFactor", meta)
        self.assertEqual(meta.get("calHighConfidenceStrictBrierDriftFactor"), 0.84)
        self.assertEqual(meta.get("calHighConfidenceStrictBrierDriftMeta", {}).get("status"), "ok")
        self.assertLessEqual(adjusted, 68)

    def test_high_confidence_strict_horizon_volatility_factor_damps_when_recent_hi_conf_is_weak_and_noisy(self):
        rows = []
        for _ in range(140):
            rows.append({
                "confidence": 68,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
            })
        for i in range(80):
            rows.append({
                "confidence": 68,
                "trigger_count": 1 if (i % 10 in (0, 1)) else 0,
                "critical": 0,
                "should_alert": 0,
            })

        factor, meta = hr.high_confidence_strict_horizon_volatility_factor(rows, recent_window=90)
        self.assertLess(factor, 0.95)
        self.assertEqual(meta.get("status"), "ok")

    def test_apply_calibration_surfaces_hi_conf_strict_horizon_volatility_meta(self):
        cal = {
            "slope": 0.09,
            "intercept": 0.06,
            "samples": 170,
            "effectiveSamples": 130.0,
            "observedRate": 0.50,
            "r2": 0.70,
            "lift": 0.12,
            "recentLift": 0.08,
            "brier": 0.19,
            "recentBrier": 0.20,
            "highConfidenceStrictHorizonVolatilityFactor": 0.89,
            "highConfidenceStrictHorizonVolatilityMeta": {"status": "ok", "recentSupport": 24},
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertEqual(meta.get("calHighConfidenceStrictHorizonVolatilityFactor"), 0.89)
        self.assertEqual(meta.get("calHighConfidenceStrictHorizonVolatilityMeta", {}).get("status"), "ok")
        self.assertLessEqual(adjusted, 68)

    def test_strict_recent_outcome_volatility_factor_damps_when_recent_strict_history_is_noisy_and_weak(self):
        rows = []
        for i in range(140):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        for i in range(80):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 10 in (0, 4) else 0,
                "critical": 0,
                "should_alert": 0,
            })

        factor, meta = hr.strict_recent_outcome_volatility_factor(rows, recent_window=120)
        self.assertLess(factor, 0.99)
        self.assertEqual(meta.get("status"), "ok")

    def test_strict_recent_outcome_volatility_factor_stays_neutral_when_recent_quality_is_strong(self):
        rows = []
        for i in range(180):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        factor, meta = hr.strict_recent_outcome_volatility_factor(rows, recent_window=120)
        self.assertEqual(factor, 1.0)
        self.assertEqual(meta.get("status"), "ok")


    def test_load_calibration_derives_runtime_tuning_from_universe_scan_when_missing(self):
        conn = sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER,
                payload_json TEXT
            )
            """
        )

        for i in range(45):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 9,
                    "processed": 8 if i % 6 else 6,
                    "timedOut": bool(i % 11 == 0),
                    "budgetHit": False,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 3},
                }
            }
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert, payload_json) VALUES (?, ?, ?, ?, ?)",
                (60 + (i % 8), 1 if i % 3 == 0 else 0, 0, 1, json.dumps(payload)),
            )
        conn.commit()

        cal, rows = hr.load_confidence_calibration(conn, lookback=60)
        conn.close()

        with_tuning = [r for r in rows if isinstance(r.get("universeRuntimeTuning"), dict)]
        self.assertEqual(len(with_tuning), len(rows))
        self.assertIsNotNone(cal)
        self.assertIn("recentRuntimeTuningFactor", cal)

    def test_derive_runtime_tuning_from_scan_enriches_legacy_symbol_proxies(self):
        scan = {
            "batchSize": 10,
            "attempted": 9,
            "processed": 7,
            "timedOut": False,
            "budgetHit": False,
            "bucketAttempts": {"SPX": 5, "NDX": 3, "R3K": 1},
        }
        tuning = hr._derive_runtime_tuning_from_scan(scan)
        self.assertIsInstance(tuning, dict)
        self.assertIn("recentSymbolCoverageRate", tuning)
        self.assertIn("recentSymbolDiversityRatio", tuning)
        self.assertIn("recentSymbolConcentration", tuning)
        self.assertIn("recentEffectiveBreadth", tuning)
        self.assertGreater(tuning.get("recentSymbolCoverageRate", 0), 0.84)
        self.assertLess(tuning.get("recentSymbolDiversityRatio", 1), 1.0)

    def test_derive_runtime_tuning_from_scan_discounts_symbol_coverage_when_attempted_is_thin(self):
        scan = {
            "batchSize": 12,
            "attempted": 4,
            "processed": 3,
            "timedOut": False,
            "budgetHit": False,
            "bucketAttempts": {"SPX": 2, "NDX": 1, "R3K": 1},
        }
        tuning = hr._derive_runtime_tuning_from_scan(scan)
        self.assertIsInstance(tuning, dict)
        self.assertAlmostEqual(tuning.get("broadCoverageRate"), 1.0, places=3)
        self.assertLess(tuning.get("recentSymbolCoverageRate", 1.0), tuning.get("broadCoverageRate", 1.0))
        self.assertLess(tuning.get("recentSymbolCoverageRate", 1.0), 0.85)

    def test_derive_runtime_tuning_from_scan_applies_timeout_and_concentration_penalties(self):
        scan = {
            "batchSize": 12,
            "attempted": 11,
            "processed": 10,
            "timedOut": True,
            "budgetHit": False,
            "bucketAttempts": {"SPX": 9, "NDX": 1, "R3K": 1},
        }
        tuning = hr._derive_runtime_tuning_from_scan(scan)
        self.assertIsInstance(tuning, dict)
        self.assertLess(tuning.get("recentSymbolCoverageRate", 1.0), 0.80)
        self.assertGreater(tuning.get("recentMaxBucketShareAvg", 0.0), 0.70)
        self.assertLess(tuning.get("recentEffectiveBreadth", 1.0), 0.75)

    def test_derive_runtime_tuning_from_scan_strongly_damps_symbol_coverage_on_thin_attempted_rows(self):
        scan = {
            "batchSize": 12,
            "attempted": 4,
            "processed": 3,
            "timedOut": False,
            "budgetHit": False,
            "bucketAttempts": {"SPX": 2, "NDX": 1, "R3K": 1},
        }
        tuning = hr._derive_runtime_tuning_from_scan(scan)
        self.assertIsInstance(tuning, dict)
        self.assertLess(tuning.get("recentSymbolCoverageRate", 1.0), 0.70)

    def test_load_calibration_runtime_regime_drift_uses_attempted_and_effective_breadth_drifts(self):
        conn = sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER,
                payload_json TEXT
            )
            """
        )

        for i in range(72):
            if i < 36:
                tuning = {
                    "expansionConfidence": 0.68,
                    "recentTimeoutRate": 0.10,
                    "broadCoverageRate": 0.78,
                    "recentSymbolCoverageRate": 0.77,
                    "recentSymbolDiversityRatio": 0.86,
                    "recentSymbolConcentration": 0.18,
                    "recentBucketCoverageImbalance": 0.22,
                    "recentAttemptedCoverageRatio": 0.88,
                    "recentEffectiveBreadth": 0.72,
                }
            else:
                tuning = {
                    "expansionConfidence": 0.65,
                    "recentTimeoutRate": 0.11,
                    "broadCoverageRate": 0.76,
                    "recentSymbolCoverageRate": 0.75,
                    "recentSymbolDiversityRatio": 0.84,
                    "recentSymbolConcentration": 0.19,
                    "recentBucketCoverageImbalance": 0.23,
                    "recentAttemptedCoverageRatio": 0.66,
                    "recentEffectiveBreadth": 0.53,
                }
            payload = {"universeRuntimeTuning": tuning}
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert, payload_json) VALUES (?, ?, ?, ?, ?)",
                (60 + (i % 8), 1 if i % 3 == 0 else 0, 0, 1, json.dumps(payload)),
            )
        conn.commit()

        cal, _rows = hr.load_confidence_calibration(conn, lookback=90)
        conn.close()

        self.assertIsNotNone(cal)
        self.assertLess(cal.get("runtimeRegimeDriftFactor", 1.0), 0.97)
        meta = cal.get("runtimeRegimeDriftMeta", {})
        self.assertLess(meta.get("driftAttemptedCoverage", 0.0), -0.06)
        self.assertLess(meta.get("driftEffectiveBreadth", 0.0), -0.05)
        self.assertTrue(meta.get("severeBreadthDrift"))
        self.assertEqual(meta.get("floor"), 0.8)


class RotatingBatchTests(unittest.TestCase):
    def test_calm_soft_stop_requires_min_processed_ratio(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        original_build_batch = hr.build_rotating_batch
        original_monotonic = hr.time.monotonic
        try:
            batch = [
                ("SPX", "JPM", "jpm.us"),
                ("NDX", "AAPL", "aapl.us"),
                ("R3K", "URI", "uri.us"),
                ("SPX", "XOM", "xom.us"),
                ("NDX", "MSFT", "msft.us"),
                ("R3K", "FANG", "fang.us"),
            ]
            hr.build_rotating_batch = lambda state: list(batch)

            calls = {"n": 0}
            def fake_quote(sym, timeout=2.5):
                calls["n"] += 1
                if calls["n"] == 1:
                    return {
                        "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.6, "volume": 1200.0
                    }
                return None
            hr.parse_quote = fake_quote
            hr.parse_daily = lambda sym, timeout=3.0: []

            ticks = iter([0.0, 0.4, 0.9, 1.4, 1.9, 2.6, 3.2, 3.45, 3.7, 3.9, 4.1, 4.3])
            hr.time.monotonic = lambda: next(ticks, 4.5)

            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 6,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 0,
                "universeTimeoutStreak": 0,
                "universeLastAlloc": {"SPX": 2, "NDX": 2, "R3K": 2},
                "universeBucketFailStreak": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeStableRuns": 0,
            }

            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertFalse(meta.get("softBudgetStop"))
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily
            hr.build_rotating_batch = original_build_batch
            hr.time.monotonic = original_monotonic

    def test_stressed_pressure_caps_bucket_attempts(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        try:
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: []
            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 12,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 3,
                "universeTimeoutStreak": 2,
                "universeLastAlloc": {"SPX": 6, "NDX": 3, "R3K": 3},
                "universeBucketFailStreak": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeStableRuns": 0,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertLessEqual(meta["bucketCap"]["SPX"], hr.UNIVERSE_BUCKET_CAP_STRESSED)
            self.assertLessEqual(meta["bucketCap"]["NDX"], hr.UNIVERSE_BUCKET_CAP_STRESSED)
            self.assertLessEqual(meta["bucketCap"]["R3K"], hr.UNIVERSE_BUCKET_CAP_STRESSED)
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily

    def test_calibration_reports_effective_samples_and_brier(self):
        rows = []
        for i in range(50):
            rows.append({
                "confidence": 45 + i % 30,
                "trigger_count": 1 if i % 3 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i % 4 == 0 else 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        self.assertIn("effectiveSamples", cal)
        self.assertIn("brier", cal)
        self.assertIn("recentBrier", cal)
        self.assertGreater(cal["effectiveSamples"], 0)

    def test_unhealthy_bucket_gets_deprioritized_but_not_removed(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeBucketCursor": 0,
            "universeBucketFailStreak": {"SPX": 0, "NDX": 3, "R3K": 0},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertEqual(sum(counts.values()), 12)
        self.assertGreaterEqual(counts["NDX"], 1)
        self.assertLess(counts["NDX"], counts["SPX"])

    def test_starvation_penalty_deprioritizes_bucket_under_pressure(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeBucketCursor": 0,
            "universeBudgetPressure": 2,
            "universeBucketReliability": {"SPX": 0.34, "NDX": 0.30, "R3K": 0.31},
            "universeBucketStarvation": {"SPX": 0.95, "NDX": 0.10, "R3K": 0.10},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertLessEqual(counts["SPX"], 3)
        self.assertGreaterEqual(counts["NDX"], counts["SPX"])

    def test_calm_extreme_starvation_still_deprioritizes_bucket(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeBucketCursor": 0,
            "universeBudgetPressure": 0,
            "universeTimeoutStreak": 0,
            "universeBucketReliability": {"SPX": 0.26, "NDX": 0.38, "R3K": 0.36},
            "universeBucketStarvation": {"SPX": 0.96, "NDX": 0.08, "R3K": 0.12},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertLessEqual(counts["SPX"], 3)
        self.assertGreaterEqual(counts["NDX"], counts["SPX"])

    def test_calm_starvation_rescue_allocates_min_slots_for_under_rotated_bucket(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeBucketCursor": 0,
            "universeBudgetPressure": 0,
            "universeTimeoutStreak": 0,
            "universeBucketReliability": {"SPX": 0.34, "NDX": 0.36, "R3K": 0.35},
            "universeBucketStarvation": {"SPX": 0.10, "NDX": 0.95, "R3K": 0.12},
            "universeCoverageBias": {"SPX": 2, "NDX": -2, "R3K": 0},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertGreaterEqual(counts["NDX"], hr.UNIVERSE_STARVATION_RESCUE_MIN_ALLOC)
        self.assertEqual(sum(counts.values()), 12)

    def test_analyze_advances_offsets_by_attempted_symbols(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        try:
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: []
            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 9,
                "universeBucketCursor": 0,
            }
            hr.analyze_universe_batch(state)
            first_offsets = dict(state.get("universeOffsets", {}))
            hr.analyze_universe_batch(state)
            second_offsets = dict(state.get("universeOffsets", {}))
            self.assertNotEqual(first_offsets, second_offsets)
            self.assertTrue(any(int(v) > 0 for v in second_offsets.values()))
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily

    def test_coverage_bias_magnitude_can_shift_multiple_slots(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeBucketCursor": 0,
            "universeCoverageBias": {"SPX": -2, "NDX": 2, "R3K": 0},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertGreaterEqual(counts["NDX"] - counts["SPX"], 2)
        self.assertEqual(sum(counts.values()), 12)

    def test_coverage_bias_prioritizes_undercovered_bucket_early_in_interleave(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 9,
            "universeBucketCursor": 0,
            "universeCoverageBias": {"SPX": -1, "NDX": 2, "R3K": 0},
        }
        b = hr.build_rotating_batch(state)
        self.assertEqual(len(b), 9)
        self.assertEqual(b[0][0], "NDX")

    def test_strong_coverage_bias_gets_two_slot_rescue_floor(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 8,
            "universeBucketCursor": 0,
            "universeBudgetPressure": 0,
            "universeTimeoutStreak": 0,
            "universeCoverageBias": {"SPX": -2, "NDX": 2, "R3K": 0},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertGreaterEqual(counts["NDX"], 2)
        self.assertEqual(sum(counts.values()), 8)

    def test_starvation_aware_remainder_prefers_under_rotated_bucket_in_calm_regime(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 10,
            "universeBucketCursor": 0,
            "universeBudgetPressure": 0,
            "universeTimeoutStreak": 0,
            "universeBucketStarvation": {"SPX": 0.05, "NDX": 0.95, "R3K": 0.10},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertEqual(len(b), 10)
        self.assertGreaterEqual(counts["NDX"], counts["SPX"])

    def test_rotating_batch_respects_target_size(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 8,
            "universeBucketCursor": 0,
        }
        b = hr.build_rotating_batch(state)
        self.assertEqual(len(b), 8)

    def test_rotating_batch_interleaves_buckets_for_timeout_resilience(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 9,
            "universeBucketCursor": 0,
        }
        b = hr.build_rotating_batch(state)
        first_three = [x[0] for x in b[:3]]
        self.assertEqual(set(first_three), {"SPX", "NDX", "R3K"})

    def test_timeout_streak_reduces_batch_by_one(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 9,
            "universeTimeoutStreak": 2,
            "universeBucketCursor": 0,
        }
        b = hr.build_rotating_batch(state)
        self.assertEqual(len(b), 8)

    def test_budget_pressure_reduces_batch_by_one(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 9,
            "universeBudgetPressure": 2,
            "universeBucketCursor": 0,
        }
        b = hr.build_rotating_batch(state)
        self.assertEqual(len(b), 8)

    def test_severe_timeout_pressure_allows_lower_floor(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 5,
            "universeTimeoutStreak": 3,
            "universeBudgetPressure": 4,
            "universeBucketCursor": 0,
        }
        b = hr.build_rotating_batch(state)
        self.assertEqual(len(b), 5)

    def test_runtime_timeout_rate_preemptively_trims_batch_before_streaks(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 10,
            "universeTimeoutStreak": 0,
            "universeBudgetPressure": 0,
            "universeRecentTimeoutRate": 0.24,
            "universeRuntimeSampleRuns": 24,
            "universeBucketCursor": 0,
        }
        b = hr.build_rotating_batch(state)
        self.assertEqual(len(b), 8)

    def test_stressed_pre_cap_limits_total_batch_to_reduce_timeout_risk(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeTimeoutStreak": 3,
            "universeBudgetPressure": 4,
            "universeBucketCursor": 0,
            "universeLastAlloc": {"SPX": 8, "NDX": 2, "R3K": 2},
        }
        b = hr.build_rotating_batch(state)
        self.assertLessEqual(len(b), hr.UNIVERSE_BUCKET_CAP_STRESSED * 3)

    def test_soft_budget_stop_preserves_broad_coverage_without_hard_timeout(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        original_monotonic = hr.time.monotonic
        try:
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.6, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: [{"close": 100.0 + i, "volume": 1000.0} for i in range(65)]

            ticks = {"n": 0}
            def fake_monotonic():
                ticks["n"] += 1
                return ticks["n"] * 0.12
            hr.time.monotonic = fake_monotonic

            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 12,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 0,
                "universeTimeoutStreak": 0,
                "universeLastAlloc": {"SPX": 4, "NDX": 4, "R3K": 4},
                "universeBucketFailStreak": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeStableRuns": 0,
                "universeSoftBudgetUtilization": 0.70,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertTrue(meta.get("softBudgetStop"))
            self.assertFalse(meta.get("timedOut"))
            self.assertGreaterEqual(sum(1 for v in meta["bucketAttempts"].values() if v > 0), 3)
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily
            hr.time.monotonic = original_monotonic

    def test_deepen_floor_allows_one_attempt_with_tight_budget(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        original_monotonic = hr.time.monotonic
        original_build_rotating_batch = hr.build_rotating_batch
        try:
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.7, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: [{"close": 100.0 + i, "volume": 1000.0} for i in range(65)]
            hr.build_rotating_batch = lambda state: [("SPX", "JPM", "jpm.us")]

            seq = [0.00, 2.00, 2.05, 2.23, 2.24, 2.25, 2.26]
            idx = {"i": 0}
            def fake_monotonic():
                i = idx["i"]
                idx["i"] += 1
                return seq[i] if i < len(seq) else seq[-1]
            hr.time.monotonic = fake_monotonic

            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 6,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 0,
                "universeTimeoutStreak": 0,
                "universeLastAlloc": {"SPX": 1, "NDX": 0, "R3K": 0},
                "universeBucketFailStreak": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeStableRuns": 0,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertEqual(meta.get("attempted"), 1)
            self.assertGreaterEqual(meta.get("deepened", 0), 1)
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily
            hr.time.monotonic = original_monotonic
            hr.build_rotating_batch = original_build_rotating_batch

    def test_soft_stop_uses_active_batch_buckets_only(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        original_monotonic = hr.time.monotonic
        original_build_rotating_batch = hr.build_rotating_batch
        try:
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.4, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: []
            hr.build_rotating_batch = lambda state: [("SPX", "JPM", "jpm.us"), ("SPX", "XOM", "xom.us")]
            ticks = {"n": 0}
            def fake_monotonic():
                ticks["n"] += 1
                return float(ticks["n"])
            hr.time.monotonic = fake_monotonic

            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 6,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 0,
                "universeTimeoutStreak": 0,
                "universeSoftBudgetUtilization": 0.40,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertEqual(meta.get("requiredBuckets"), ["SPX"])
            self.assertFalse(meta.get("timedOut"))
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily
            hr.time.monotonic = original_monotonic
            hr.build_rotating_batch = original_build_rotating_batch

    def test_soft_stop_waits_for_min_hit_breadth_in_calm_regime(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        original_monotonic = hr.time.monotonic
        try:
            ndx_syms = set(hr.UNIVERSE_BUCKETS.get("NDX", {}).values())
            r3k_syms = set(hr.UNIVERSE_BUCKETS.get("R3K", {}).values())

            def flaky_quote(sym, timeout=2.5):
                if sym in ndx_syms or sym in r3k_syms:
                    return None
                return {
                    "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.4, "volume": 1000.0
                }

            hr.parse_quote = flaky_quote
            hr.parse_daily = lambda sym, timeout=3.0: []
            ticks = {"n": 0}

            def fake_monotonic():
                ticks["n"] += 1
                return ticks["n"] * 0.18

            hr.time.monotonic = fake_monotonic

            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 9,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 0,
                "universeTimeoutStreak": 0,
                "universeSoftBudgetUtilization": 0.45,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertFalse(meta.get("softBudgetStop"))
            self.assertLess(sum(1 for v in meta.get("bucketHits", {}).values() if v > 0), 2)
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily
            hr.time.monotonic = original_monotonic

    def test_calm_soft_stop_waits_for_attempted_coverage_ratio_floor(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        original_monotonic = hr.time.monotonic
        original_build_rotating_batch = hr.build_rotating_batch
        try:
            hr.build_rotating_batch = lambda state: [
                ("SPX", "JPM", "jpm.us"),
                ("NDX", "AAPL", "aapl.us"),
                ("R3K", "URI", "uri.us"),
                ("SPX", "XOM", "xom.us"),
                ("NDX", "MSFT", "msft.us"),
            ]
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: []

            ticks = iter([0.0, 0.3, 0.7, 1.0, 1.3, 1.6, 3.3, 3.5, 3.7, 3.9])
            hr.time.monotonic = lambda: next(ticks, 4.1)

            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 5,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 0,
                "universeTimeoutStreak": 0,
                "universeSoftBudgetUtilization": 0.50,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertGreaterEqual(meta.get("attempted", 0), 4)
            self.assertFalse(meta.get("timedOut"))
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily
            hr.time.monotonic = original_monotonic
            hr.build_rotating_batch = original_build_rotating_batch

    def test_stressed_low_reliability_bucket_cap_is_tighter(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        try:
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: []
            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 12,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 3,
                "universeTimeoutStreak": 2,
                "universeBucketReliability": {"SPX": 0.08, "NDX": 0.6, "R3K": 0.6},
                "universeLastAlloc": {"SPX": 6, "NDX": 3, "R3K": 3},
                "universeBucketFailStreak": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeStableRuns": 0,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertLessEqual(meta["bucketCap"]["SPX"], 2)
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily

    def test_runtime_min_attempts_per_bucket_reflected_in_scan_meta(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        try:
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: []
            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 9,
                "universeBucketCursor": 0,
                "universeMinAttemptsPerBucket": 2,
                "universeSoftBudgetUtilization": 0.7,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertEqual(meta.get("requiredAttemptsPerBucket"), {"SPX": 2, "NDX": 2, "R3K": 2})
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily

    def test_calm_default_min_attempts_per_bucket_is_two(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 9,
            "universeBucketCursor": 0,
            "universeBudgetPressure": 0,
            "universeTimeoutStreak": 0,
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertEqual(len(b), 9)
        self.assertGreaterEqual(min(counts.values()), 2)

    def test_runtime_bucket_share_guardrail_caps_bucket_attempts(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        try:
            hr.parse_quote = lambda sym, timeout=2.5: {
                "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0
            }
            hr.parse_daily = lambda sym, timeout=3.0: []
            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 11,
                "universeBucketCursor": 0,
                "universeBucketMaxShare": 0.45,
                "universeLastAlloc": {"SPX": 6, "NDX": 3, "R3K": 2},
                "universeSoftBudgetUtilization": 0.7,
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertLessEqual(meta["bucketCap"]["SPX"], 5)
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily


    def test_coverage_catchup_bias_shortens_timeout_for_already_covered_bucket(self):
        original_parse_quote = hr.parse_quote
        original_parse_daily = hr.parse_daily
        original_monotonic = hr.time.monotonic
        original_build_rotating_batch = hr.build_rotating_batch
        try:
            seen_timeouts = []

            def fake_quote(sym, timeout=2.5):
                seen_timeouts.append((sym, timeout))
                return {
                    "date": "2026-02-15", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 1000.0
                }

            hr.parse_quote = fake_quote
            hr.parse_daily = lambda sym, timeout=3.0: [{"close": 100.0 + i, "volume": 1000.0} for i in range(65)]
            hr.build_rotating_batch = lambda state: [
                ("SPX", "JPM", "jpm.us"),
                ("SPX", "XOM", "xom.us"),
                ("NDX", "MSFT", "msft.us"),
            ]

            ticks = {"n": 0}
            def fake_monotonic():
                ticks["n"] += 1
                return ticks["n"] * 0.65
            hr.time.monotonic = fake_monotonic

            state = {
                "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
                "universeBatchSize": 3,
                "universeBucketCursor": 0,
                "universeBudgetPressure": 0,
                "universeTimeoutStreak": 0,
                "universeSoftBudgetUtilization": 0.95,
                "universeMinAttemptsPerBucket": 1,
                "universeBucketReliability": {"SPX": 0.6, "NDX": 0.6, "R3K": 0.6},
            }
            _, _, _, meta = hr.analyze_universe_batch(state)
            self.assertGreaterEqual(meta.get("attempted", 0), 2)
            self.assertGreaterEqual(len(seen_timeouts), 2)
            # Second SPX attempt should be slightly shorter than the first because
            # NDX is still uncovered at that point.
            self.assertLess(seen_timeouts[1][1], seen_timeouts[0][1])
        finally:
            hr.parse_quote = original_parse_quote
            hr.parse_daily = original_parse_daily
            hr.time.monotonic = original_monotonic
            hr.build_rotating_batch = original_build_rotating_batch


class CalibrationQualityTests(unittest.TestCase):
    def test_blended_calibration_prefers_recent_high_quality_window(self):
        base = {
            "slope": 0.01,
            "intercept": 0.20,
            "samples": 140,
            "effectiveSamples": 120.0,
            "observedRate": 0.45,
            "r2": 0.15,
            "weightedSum": 90.0,
            "brier": 0.27,
            "recentBrier": 0.28,
            "hiRate": 0.48,
            "loRate": 0.43,
            "lift": 0.05,
            "recentLift": 0.03,
            "outcomeMode": "next_run_70_next2_30",
        }
        recent = {
            "slope": 0.06,
            "intercept": 0.08,
            "samples": 60,
            "effectiveSamples": 55.0,
            "observedRate": 0.56,
            "r2": 0.72,
            "weightedSum": 42.0,
            "brier": 0.18,
            "recentBrier": 0.17,
            "hiRate": 0.63,
            "loRate": 0.45,
            "lift": 0.18,
            "recentLift": 0.14,
            "outcomeMode": "next_run_70_next2_30",
        }
        blended = hr.blend_calibrations(base, recent)
        self.assertEqual(blended.get("mode"), "blended-base-recent")
        self.assertGreater(blended["slope"], base["slope"])
        self.assertLess(blended["intercept"], base["intercept"])
        self.assertGreater(blended["r2"], base["r2"])
        self.assertGreater(blended["blendWeights"]["recent"], 0.3)
        self.assertIn("blendDiagnostics", blended)

    def test_blend_downweights_recent_window_when_recent_brier_is_worse(self):
        base = {
            "slope": 0.04,
            "intercept": 0.12,
            "samples": 120,
            "effectiveSamples": 100.0,
            "observedRate": 0.50,
            "r2": 0.55,
            "weightedSum": 80.0,
            "brier": 0.18,
            "recentBrier": 0.19,
            "hiRate": 0.58,
            "loRate": 0.46,
            "lift": 0.12,
            "recentLift": 0.08,
        }
        recent = {
            "slope": 0.07,
            "intercept": 0.09,
            "samples": 120,
            "effectiveSamples": 100.0,
            "observedRate": 0.51,
            "r2": 0.70,
            "weightedSum": 80.0,
            "brier": 0.28,
            "recentBrier": 0.29,
            "hiRate": 0.57,
            "loRate": 0.48,
            "lift": 0.09,
            "recentLift": 0.04,
        }
        blended = hr.blend_calibrations(base, recent)
        self.assertLess(blended["blendWeights"]["recent"], 0.5)
        self.assertLess(blended["blendDiagnostics"].get("recentReliability", 1.0), blended["blendDiagnostics"].get("baseReliability", 0.0))

    def test_blend_recent_window_downweighted_when_recent_lift_weak(self):
        base = {
            "slope": 0.04,
            "intercept": 0.12,
            "samples": 120,
            "effectiveSamples": 100.0,
            "observedRate": 0.50,
            "r2": 0.55,
            "weightedSum": 80.0,
            "brier": 0.20,
            "recentBrier": 0.20,
            "hiRate": 0.58,
            "loRate": 0.46,
            "lift": 0.12,
            "recentLift": 0.10,
        }
        recent = {
            "slope": 0.07,
            "intercept": 0.09,
            "samples": 120,
            "effectiveSamples": 100.0,
            "observedRate": 0.51,
            "r2": 0.70,
            "weightedSum": 80.0,
            "brier": 0.19,
            "recentBrier": 0.19,
            "hiRate": 0.57,
            "loRate": 0.48,
            "lift": 0.04,
            "recentLift": -0.02,
        }
        blended = hr.blend_calibrations(base, recent)
        self.assertLess(blended["blendWeights"]["recent"], 0.5)
        self.assertLess(
            blended["blendDiagnostics"].get("recentLiftReliability", 1.0),
            blended["blendDiagnostics"].get("baseLiftReliability", 0.0),
        )

    def test_blend_instability_reduces_calibration_influence(self):
        stable_cal = {
            "slope": 0.08,
            "intercept": 0.05,
            "samples": 150,
            "effectiveSamples": 120.0,
            "observedRate": 0.55,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.17,
            "mode": "blended-base-recent",
            "blendDiagnostics": {"slopeDelta": 0.01, "liftDelta": 0.02},
        }
        unstable_cal = dict(stable_cal)
        unstable_cal["blendDiagnostics"] = {"slopeDelta": 0.10, "liftDelta": 0.28}

        _, stable_meta = hr.apply_confidence_calibration(66, stable_cal, rows=[])
        adjusted, meta = hr.apply_confidence_calibration(66, unstable_cal, rows=[])

        self.assertLess(meta.get("stabilityFactor", 1.0), stable_meta.get("stabilityFactor", 1.0))
        self.assertLessEqual(abs(meta.get("adjustment", 0)), abs(stable_meta.get("adjustment", 0)))
        self.assertTrue(40 <= adjusted <= 85)

    def test_blend_brier_divergence_reduces_stability_factor(self):
        base_cal = {
            "slope": 0.08,
            "intercept": 0.05,
            "samples": 150,
            "effectiveSamples": 120.0,
            "observedRate": 0.55,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.17,
            "mode": "blended-base-recent",
            "blendDiagnostics": {"slopeDelta": 0.01, "liftDelta": 0.02, "brierDelta": 0.01},
        }
        diverged = dict(base_cal)
        diverged["blendDiagnostics"] = {"slopeDelta": 0.01, "liftDelta": 0.02, "brierDelta": 0.12}

        _, stable_meta = hr.apply_confidence_calibration(66, base_cal, rows=[])
        adjusted, meta = hr.apply_confidence_calibration(66, diverged, rows=[])

        self.assertLess(meta.get("stabilityFactor", 1.0), stable_meta.get("stabilityFactor", 1.0))
        self.assertLessEqual(abs(meta.get("adjustment", 0)), abs(stable_meta.get("adjustment", 0)))
        self.assertTrue(40 <= adjusted <= 85)

    def test_window_support_factor_damps_thin_recent_window_in_blended_calibration(self):
        cal = {
            "slope": 0.08,
            "intercept": 0.05,
            "samples": 150,
            "effectiveSamples": 95.0,
            "baseEffectiveSamples": 120.0,
            "recentEffectiveSamples": 12.0,
            "observedRate": 0.55,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.17,
            "mode": "blended-base-recent",
            "blendWeights": {"base": 0.42, "recent": 0.58},
            "blendDiagnostics": {"slopeDelta": 0.01, "liftDelta": 0.02, "brierDelta": 0.01},
        }
        adjusted, meta = hr.apply_confidence_calibration(66, cal, rows=[])
        self.assertLess(meta.get("windowSupportFactor", 1.0), 0.8)
        self.assertEqual(meta.get("windowSupportMeta", {}).get("status"), "ok")
        self.assertLessEqual(adjusted, 66)

    def test_weighted_strict_support_factor_damps_thin_recent_strict_support(self):
        cal = {
            "slope": 0.08,
            "intercept": 0.05,
            "samples": 150,
            "effectiveSamples": 95.0,
            "baseEffectiveSamples": 130.0,
            "recentEffectiveSamples": 26.0,
            "observedRate": 0.56,
            "r2": 0.70,
            "lift": 0.12,
            "recentLift": 0.11,
            "brier": 0.19,
            "recentBrier": 0.18,
            "mode": "blended-base-recent",
            "blendWeights": {"base": 0.35, "recent": 0.65},
            "blendDiagnostics": {"slopeDelta": 0.01, "liftDelta": 0.02, "brierDelta": 0.01},
            "recentWindowHighConfidenceStrictSupport": 5,
        }
        adjusted, meta = hr.apply_confidence_calibration(67, cal, rows=[])
        self.assertLess(meta.get("weightedStrictSupportFactor", 1.0), 0.8)
        self.assertEqual(meta.get("weightedStrictSupportMeta", {}).get("status"), "ok")
        self.assertLessEqual(adjusted, 67)

    def test_weak_or_inverted_fit_is_damped(self):
        cal = {
            "slope": -0.01,
            "intercept": 0.6,
            "samples": 150,
            "observedRate": 0.45,
            "r2": 0.9,
            "lift": 0.08,
        }
        adjusted, meta = hr.apply_confidence_calibration(70, cal)
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertLessEqual(abs(meta.get("adjustment", 0)), 2)
        self.assertTrue(40 <= adjusted <= 85)

    def test_low_lift_fit_is_treated_as_weak_signal(self):
        cal = {
            "slope": 0.01,
            "intercept": 0.2,
            "samples": 150,
            "observedRate": 0.5,
            "r2": 0.7,
            "lift": 0.0,
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal)
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertLessEqual(abs(meta.get("adjustment", 0)), 2)
        self.assertTrue(40 <= adjusted <= 85)



    def test_weak_signal_does_not_inflate_confidence(self):
        cal = {
            "slope": 0.25,
            "intercept": 0.5,
            "samples": 80,
            "effectiveSamples": 65.0,
            "observedRate": 0.5,
            "r2": 0.7,
            "lift": 0.0,
            "recentLift": 0.0,
            "brier": 0.2,
        }
        adjusted, meta = hr.apply_confidence_calibration(60, cal, rows=[])
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertLessEqual(adjusted, 60)

    def test_high_brier_is_treated_as_weak_signal(self):
        cal = {
            "slope": 0.08,
            "intercept": 0.1,
            "samples": 160,
            "effectiveSamples": 110.0,
            "observedRate": 0.45,
            "r2": 0.6,
            "lift": 0.09,
            "brier": 0.31,
        }
        adjusted, meta = hr.apply_confidence_calibration(67, cal)
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertLessEqual(abs(meta.get("adjustment", 0)), 2)

    def test_negative_recent_lift_is_treated_as_weak_signal(self):
        cal = {
            "slope": 0.08,
            "intercept": 0.1,
            "samples": 160,
            "effectiveSamples": 110.0,
            "observedRate": 0.45,
            "r2": 0.6,
            "lift": 0.09,
            "recentLift": -0.02,
            "brier": 0.2,
        }
        adjusted, meta = hr.apply_confidence_calibration(67, cal)
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertLessEqual(abs(meta.get("adjustment", 0)), 2)

    def test_recent_strict_brier_penalty_factor_damps_and_surfaces_meta(self):
        cal = {
            "slope": 0.09,
            "intercept": 0.06,
            "samples": 170,
            "effectiveSamples": 130.0,
            "observedRate": 0.50,
            "r2": 0.70,
            "lift": 0.12,
            "recentLift": 0.09,
            "brier": 0.18,
            "recentBrier": 0.19,
            "recentStrictBrierPenaltyFactor": 0.58,
            "recentStrictBrierPenaltyBrier": 0.33,
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertEqual(meta.get("calRecentStrictBrierPenaltyFactor"), 0.58)
        self.assertEqual(meta.get("calRecentStrictBrierPenaltyBrier"), 0.33)
        self.assertLessEqual(adjusted, 68)

    def test_effective_brier_uses_recent_and_global_mix(self):
        cal = {
            "slope": 0.08,
            "intercept": 0.1,
            "samples": 160,
            "effectiveSamples": 110.0,
            "observedRate": 0.45,
            "r2": 0.6,
            "lift": 0.09,
            "recentLift": 0.06,
            "brier": 0.18,
            "recentBrier": 0.28,
        }
        adjusted, meta = hr.apply_confidence_calibration(67, cal)
        self.assertIsNotNone(meta.get("effectiveBrier"))
        self.assertTrue(0.18 <= meta.get("effectiveBrier") <= 0.28)
        self.assertTrue(40 <= adjusted <= 85)

    def test_alert_only_pressure_factor_damps_when_alert_only_history_is_heavy(self):
        rows = []
        for i in range(80):
            rows.append({
                "confidence": 66,
                "trigger_count": 0,
                "critical": 0,
                "should_alert": 1,
            })
        for i in range(25):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 3 == 0 else 0,
                "critical": 0,
                "should_alert": 1,
            })

        factor, meta = hr.alert_only_pressure_factor(rows)
        self.assertLess(factor, 0.85)
        self.assertEqual(meta.get("status"), "ok")

    def test_calibration_alert_only_pressure_factor_marks_weak_signal(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.04,
            "samples": 170,
            "effectiveSamples": 130.0,
            "observedRate": 0.52,
            "r2": 0.72,
            "lift": 0.12,
            "recentLift": 0.08,
            "brier": 0.19,
            "recentBrier": 0.20,
            "alertOnlyPressureFactor": 0.64,
            "alertOnlyPressureMeta": {"status": "ok", "support": 40},
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertEqual(meta.get("calAlertOnlyPressureFactor"), 0.64)
        self.assertLessEqual(adjusted, 68)

    def test_alert_only_pressure_drift_factor_damps_when_recent_alert_only_share_worsens(self):
        rows = []
        # Older history: mixed alert rows with meaningful strict outcomes.
        for i in range(120):
            rows.append({
                "confidence": 62,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 1,
            })
        # Recent history: alert rows become mostly alert-only.
        for i in range(70):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 10 == 0 else 0,
                "critical": 0,
                "should_alert": 1,
            })

        factor, drift_meta = hr.alert_only_pressure_drift_factor(rows, recent_window=80)
        self.assertLess(factor, 0.9)
        self.assertGreater(drift_meta.get("drift", 0.0), 0.08)

        cal = {
            "slope": 0.10,
            "intercept": 0.06,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.51,
            "r2": 0.74,
            "lift": 0.12,
            "recentLift": 0.09,
            "brier": 0.19,
            "recentBrier": 0.20,
            "alertOnlyPressureDriftFactor": factor,
            "alertOnlyPressureDriftMeta": drift_meta,
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertLess(meta.get("calAlertOnlyPressureDriftFactor", 1.0), 0.9)
        self.assertEqual(meta.get("calAlertOnlyPressureDriftMeta", {}).get("status"), "ok")
        self.assertTrue(40 <= adjusted <= 85)

    def test_recent_runtime_tuning_quality_factor_damps_on_rotation_and_timeout_stress(self):
        rows = []
        for i in range(95):
            rows.append({
                "confidence": 64,
                "trigger_count": 1 if i % 3 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.52,
                    "recentTimeoutRate": 0.19,
                    "recentSymbolCoverageRate": 0.64,
                    "recentSymbolDiversityRatio": 0.70,
                    "recentSymbolConcentration": 0.24,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.9)
        self.assertEqual(meta.get("status"), "ok")

    def test_recent_runtime_tuning_quality_factor_softens_low_coverage_penalty_when_rotation_is_healthy(self):
        rows = []
        for _ in range(90):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.74,
                    "recentTimeoutRate": 0.08,
                    "broadCoverageRate": 0.78,
                    "recentSymbolCoverageRate": 0.67,
                    "recentSymbolDiversityRatio": 0.95,
                    "recentSymbolConcentration": 0.12,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertGreater(factor, 0.95)
        self.assertEqual(meta.get("status"), "ok")

    def test_recent_runtime_tuning_quality_factor_damps_on_low_broad_coverage(self):
        rows = []
        for _ in range(80):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.69,
                    "recentTimeoutRate": 0.10,
                    "broadCoverageRate": 0.56,
                    "recentSymbolCoverageRate": 0.74,
                    "recentSymbolDiversityRatio": 0.82,
                    "recentSymbolConcentration": 0.14,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.95)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLess(meta.get("broadCoverageRate", 1.0), 0.65)

    def test_recent_runtime_tuning_quality_factor_damps_on_attempted_vs_broad_coverage_gap(self):
        rows = []
        for _ in range(75):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.72,
                    "recentTimeoutRate": 0.08,
                    "broadCoverageRate": 0.84,
                    "recentSymbolCoverageRate": 0.77,
                    "recentSymbolDiversityRatio": 0.84,
                    "recentSymbolConcentration": 0.13,
                    "recentProcessedRatio": 0.76,
                    "recentAttemptedCoverageRatio": 0.58,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.95)
        self.assertGreater(meta.get("coverageGap", 0.0), 0.20)
        self.assertEqual(meta.get("status"), "ok")

    def test_apply_calibration_surfaces_recent_runtime_tuning_factor(self):
        cal = {
            "slope": 0.09,
            "intercept": 0.05,
            "samples": 170,
            "effectiveSamples": 130.0,
            "observedRate": 0.50,
            "r2": 0.70,
            "lift": 0.12,
            "recentLift": 0.08,
            "brier": 0.19,
            "recentBrier": 0.20,
            "recentRuntimeTuningFactor": 0.79,
            "recentRuntimeTuningMeta": {"status": "ok", "support": 30},
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertEqual(meta.get("calRecentRuntimeTuningFactor"), 0.79)
        self.assertEqual(meta.get("calRecentRuntimeTuningMeta", {}).get("status"), "ok")
        self.assertLessEqual(adjusted, 68)

    def test_recent_runtime_tuning_quality_factor_recency_stress_penalty_surfaces_slice_metrics(self):
        rows = []
        for _ in range(55):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.72,
                    "recentTimeoutRate": 0.08,
                    "broadCoverageRate": 0.79,
                    "recentSymbolCoverageRate": 0.77,
                    "recentSymbolDiversityRatio": 0.84,
                    "recentSymbolConcentration": 0.14,
                    "recentProcessedRatio": 0.77,
                    "recentAttemptedCoverageRatio": 0.85,
                    "recentBucketCoverageImbalance": 0.22,
                },
            })
        for _ in range(20):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.59,
                    "recentTimeoutRate": 0.20,
                    "broadCoverageRate": 0.66,
                    "recentSymbolCoverageRate": 0.69,
                    "recentSymbolDiversityRatio": 0.71,
                    "recentSymbolConcentration": 0.24,
                    "recentProcessedRatio": 0.59,
                    "recentAttemptedCoverageRatio": 0.60,
                    "recentBucketCoverageImbalance": 0.34,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.88)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreater(meta.get("recentSliceTimeoutRate", 0.0), 0.12)
        self.assertLess(meta.get("recentSliceSymbolDiversity", 1.0), 0.78)
        self.assertGreater(meta.get("recentSliceBucketImbalance", 0.0), 0.28)
        self.assertLess(meta.get("recentSliceAttemptedCoverage", 1.0), 0.70)

    def test_recent_runtime_tuning_quality_factor_damps_when_attempted_coverage_collapses(self):
        rows = []
        for _ in range(70):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.71,
                    "recentTimeoutRate": 0.16,
                    "broadCoverageRate": 0.73,
                    "recentSymbolCoverageRate": 0.72,
                    "recentSymbolDiversityRatio": 0.80,
                    "recentSymbolConcentration": 0.18,
                    "recentProcessedRatio": 0.69,
                    "recentAttemptedCoverageRatio": 0.58,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.93)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLess(meta.get("recentAttemptedCoverageRatio", 1.0), 0.65)

    def test_recent_runtime_tuning_quality_factor_neutral_when_recent_slice_healthy(self):
        rows = []
        for _ in range(75):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.75,
                    "recentTimeoutRate": 0.06,
                    "broadCoverageRate": 0.80,
                    "recentSymbolCoverageRate": 0.78,
                    "recentSymbolDiversityRatio": 0.88,
                    "recentSymbolConcentration": 0.12,
                    "recentProcessedRatio": 0.79,
                    "recentBucketCoverageImbalance": 0.20,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertGreaterEqual(factor, 0.95)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLess(meta.get("recentSliceTimeoutRate", 1.0), 0.10)

    def test_recent_runtime_tuning_quality_factor_damps_when_recent_slice_broad_coverage_drops_with_timeout_pressure(self):
        rows = []
        for _ in range(55):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.74,
                    "recentTimeoutRate": 0.07,
                    "broadCoverageRate": 0.80,
                    "recentSymbolCoverageRate": 0.78,
                    "recentSymbolDiversityRatio": 0.86,
                    "recentSymbolConcentration": 0.13,
                    "recentProcessedRatio": 0.78,
                },
            })
        for _ in range(18):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.61,
                    "recentTimeoutRate": 0.19,
                    "broadCoverageRate": 0.62,
                    "recentSymbolCoverageRate": 0.69,
                    "recentSymbolDiversityRatio": 0.74,
                    "recentSymbolConcentration": 0.21,
                    "recentProcessedRatio": 0.63,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.9)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLess(meta.get("recentSliceBroadCoverage", 1.0), 0.68)
        self.assertGreater(meta.get("recentSliceTimeoutRate", 0.0), 0.10)

    def test_recent_runtime_tuning_quality_factor_damps_when_runtime_drift_worsens(self):
        rows = []
        for i in range(36):
            rows.append({
                "confidence": 64,
                "trigger_count": 1 if i % 3 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.72,
                    "recentTimeoutRate": 0.06,
                    "broadCoverageRate": 0.80,
                    "recentSymbolCoverageRate": 0.78,
                    "recentSymbolDiversityRatio": 0.83,
                    "recentSymbolConcentration": 0.13,
                },
            })
        for i in range(36):
            rows.append({
                "confidence": 64,
                "trigger_count": 1 if i % 5 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.55,
                    "recentTimeoutRate": 0.20,
                    "broadCoverageRate": 0.62,
                    "recentSymbolCoverageRate": 0.62,
                    "recentSymbolDiversityRatio": 0.71,
                    "recentSymbolConcentration": 0.23,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.9)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreater(meta.get("driftTimeoutRate", 0.0), 0.05)
        self.assertLess(meta.get("driftBroadCoverage", 0.0), -0.05)
        self.assertLess(meta.get("driftSymbolCoverage", 0.0), -0.04)

    def test_recent_runtime_tuning_quality_factor_damps_on_effective_breadth_decay(self):
        rows = []
        for _ in range(35):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.70,
                    "recentTimeoutRate": 0.07,
                    "recentSymbolCoverageRate": 0.79,
                    "recentSymbolDiversityRatio": 0.85,
                    "recentSymbolConcentration": 0.12,
                    "recentEffectiveBreadth": 0.83,
                },
            })
        for _ in range(35):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.62,
                    "recentTimeoutRate": 0.11,
                    "recentSymbolCoverageRate": 0.73,
                    "recentSymbolDiversityRatio": 0.78,
                    "recentSymbolConcentration": 0.18,
                    "recentEffectiveBreadth": 0.56,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.95)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLess(meta.get("driftEffectiveBreadth", 0.0), -0.03)

    def test_recent_runtime_tuning_quality_factor_damps_on_low_processed_ratio_and_drift(self):
        rows = []
        for _ in range(40):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.72,
                    "recentTimeoutRate": 0.07,
                    "recentSymbolCoverageRate": 0.78,
                    "recentSymbolDiversityRatio": 0.84,
                    "recentSymbolConcentration": 0.13,
                    "recentProcessedRatio": 0.80,
                },
            })
        for _ in range(40):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.61,
                    "recentTimeoutRate": 0.11,
                    "recentSymbolCoverageRate": 0.72,
                    "recentSymbolDiversityRatio": 0.78,
                    "recentSymbolConcentration": 0.18,
                    "recentProcessedRatio": 0.54,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.92)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLess(meta.get("recentProcessedRatio", 1.0), 0.70)
        self.assertLess(meta.get("driftProcessedRatio", 0.0), -0.10)

    def test_recent_runtime_tuning_quality_factor_tracks_bucket_imbalance_and_share_drift(self):
        rows = []
        for _ in range(40):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.70,
                    "recentTimeoutRate": 0.06,
                    "recentSymbolCoverageRate": 0.78,
                    "recentSymbolDiversityRatio": 0.83,
                    "recentSymbolConcentration": 0.13,
                    "recentBucketCoverageImbalance": 0.20,
                    "recentMaxBucketShareAvg": 0.49,
                },
            })
        for _ in range(40):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.60,
                    "recentTimeoutRate": 0.12,
                    "recentSymbolCoverageRate": 0.70,
                    "recentSymbolDiversityRatio": 0.75,
                    "recentSymbolConcentration": 0.19,
                    "recentBucketCoverageImbalance": 0.34,
                    "recentMaxBucketShareAvg": 0.57,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.9)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreater(meta.get("driftBucketCoverageImbalance", 0.0), 0.05)
        self.assertGreater(meta.get("driftMaxBucketShare", 0.0), 0.05)

    def test_recent_runtime_tuning_quality_factor_damps_on_starvation_pressure(self):
        rows = []
        for _ in range(80):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.63,
                    "recentTimeoutRate": 0.10,
                    "recentSymbolCoverageRate": 0.74,
                    "recentSymbolDiversityRatio": 0.80,
                    "recentSymbolConcentration": 0.17,
                    "recentStarvationRate": 0.42,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.94)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreater(meta.get("recentStarvationRate", 0.0), 0.30)

    def test_recent_runtime_tuning_quality_factor_tracks_starvation_drift(self):
        rows = []
        for _ in range(36):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.71,
                    "recentTimeoutRate": 0.07,
                    "recentSymbolCoverageRate": 0.78,
                    "recentSymbolDiversityRatio": 0.84,
                    "recentSymbolConcentration": 0.13,
                    "recentStarvationRate": 0.12,
                },
            })
        for _ in range(36):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.64,
                    "recentTimeoutRate": 0.10,
                    "recentSymbolCoverageRate": 0.73,
                    "recentSymbolDiversityRatio": 0.79,
                    "recentSymbolConcentration": 0.17,
                    "recentStarvationRate": 0.30,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.95)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreater(meta.get("driftStarvationRate", 0.0), 0.08)

    def test_recent_runtime_tuning_quality_factor_damps_on_rotation_repeat_drift(self):
        rows = []
        for _ in range(36):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.72,
                    "recentTimeoutRate": 0.08,
                    "broadCoverageRate": 0.78,
                    "recentSymbolCoverageRate": 0.76,
                    "recentSymbolDiversityRatio": 0.84,
                    "recentSymbolConcentration": 0.14,
                    "recentRotationRepeatRate": 0.52,
                },
            })
        for _ in range(36):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.64,
                    "recentTimeoutRate": 0.09,
                    "broadCoverageRate": 0.70,
                    "recentSymbolCoverageRate": 0.70,
                    "recentSymbolDiversityRatio": 0.77,
                    "recentSymbolConcentration": 0.19,
                    "recentRotationRepeatRate": 0.79,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.94)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreater(meta.get("recentSliceRotationRepeat", 0.0), 0.68)
        self.assertGreater(meta.get("driftRotationRepeat", 0.0), 0.04)

    def test_empirical_quality_blend_present_with_rows(self):
        rows = []
        for i in range(40):
            rows.append({
                "confidence": 60 + (i % 5),
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i % 3 == 0 else 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        adjusted, meta = hr.apply_confidence_calibration(62, cal, rows)
        self.assertIn("empiricalQuality", meta)
        self.assertIsNotNone(meta.get("empiricalQuality"))
        self.assertIsNotNone(meta.get("empiricalConservativeQuality"))
        self.assertIsNotNone(meta.get("empiricalSupport"))
        self.assertIsNotNone(meta.get("empiricalStderr"))
        self.assertTrue(40 <= adjusted <= 85)

    def test_empirical_quality_uses_bin_fallback_when_local_sparse(self):
        rows = []
        for i in range(60):
            rows.append({
                "confidence": 45 + ((i * 7) % 40),
                "trigger_count": 1 if i % 4 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i % 5 == 0 else 0,
            })
        q = hr.empirical_quality_from_rows(rows, 83, window=60)
        self.assertIsNotNone(q)
        self.assertTrue(0.0 <= q <= 1.0)

    def test_empirical_pairs_use_recency_weighting(self):
        rows = []
        for i in range(30):
            rows.append({
                "confidence": 50 + (i % 10),
                "trigger_count": 1 if i % 3 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        pairs = hr.build_empirical_quality_pairs(rows, window=30)
        self.assertGreater(len(pairs), 20)
        self.assertEqual(len(pairs[0]), 3)
        self.assertLess(pairs[0][2], pairs[-1][2])

    def test_empirical_quality_details_reports_effective_support(self):
        rows = []
        for i in range(45):
            rows.append({
                "confidence": 58 + (i % 6),
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i % 4 == 0 else 0,
            })
        d = hr.empirical_quality_details_from_rows(rows, 60, window=45)
        self.assertIsNotNone(d)
        self.assertGreater(d.get("support", 0), 0)
        self.assertIsInstance(d.get("support"), float)

    def test_should_alert_counts_as_actionable_outcome(self):
        rows = []
        for i in range(35):
            rows.append({
                "confidence": 50 + i,
                "trigger_count": 0,
                "critical": 0,
                "should_alert": 1 if i >= 15 else 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        self.assertIsNotNone(cal)

    def test_alert_only_outcome_uses_conservative_evidence_weight(self):
        row = {"confidence": 58, "trigger_count": 0, "critical": 0, "should_alert": 1}
        self.assertAlmostEqual(hr.calibration_outcome(row), hr.CALIBRATION_ALERT_ONLY_EVIDENCE, places=6)
        self.assertLess(hr.CALIBRATION_ALERT_ONLY_EVIDENCE, 0.35)

    def test_outcome_horizon_blends_next_two_runs(self):
        rows = [
            {"confidence": 55, "trigger_count": 0, "critical": 0, "should_alert": 0},
            {"confidence": 56, "trigger_count": 1, "critical": 0, "should_alert": 0},
            {"confidence": 57, "trigger_count": 0, "critical": 0, "should_alert": 0},
        ]
        out = hr.calibration_outcome_horizon(rows, 0)
        self.assertAlmostEqual(out, 0.7, places=4)

    def test_calibration_reports_outcome_mode(self):
        rows = []
        for i in range(40):
            rows.append({
                "confidence": 45 + i,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        self.assertEqual(cal.get("outcomeMode"), "next_run_70_next2_30")

    def test_narrow_confidence_distribution_damps_calibration(self):
        rows = []
        for i in range(60):
            rows.append({
                "confidence": 59 + (i % 3),
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i % 5 == 0 else 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        adjusted, meta = hr.apply_confidence_calibration(60, cal, rows)
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertLess(meta.get("distributionFactor", 1.0), 0.8)
        self.assertIsNotNone(meta.get("distributionStats"))
        self.assertTrue(40 <= adjusted <= 85)

    def test_non_monotonic_outcomes_reduce_monotonicity_factor(self):
        rows = []
        for i in range(72):
            conf = 45 + (i % 24)
            # intentionally noisy/non-monotonic mapping
            trig = 1 if (i % 5 in (0, 3)) else 0
            rows.append({
                "confidence": conf,
                "trigger_count": trig,
                "critical": 0,
                "should_alert": 0,
            })
        f, meta = hr.confidence_monotonicity_factor(rows)
        self.assertLess(f, 0.86)
        self.assertEqual(meta.get("status"), "ok")

    def test_sparse_confidence_bins_damp_calibration(self):
        rows = []
        for i in range(60):
            rows.append({
                "confidence": 59 if i % 2 == 0 else 60,
                "trigger_count": 1 if i % 3 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i % 4 == 0 else 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        adjusted, meta = hr.apply_confidence_calibration(60, cal, rows)
        self.assertLess(meta.get("binCoverageFactor", 1.0), 0.56)
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertLessEqual(adjusted, 60)

    def test_window_agreement_factor_drops_when_regimes_diverge(self):
        rows = []
        # Older regime optimistic at the same confidence
        for i in range(90):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        # Recent regime much weaker at the same confidence
        for i in range(50):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 6 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        f, meta = hr.confidence_window_agreement_factor(rows, raw_conf=66)
        self.assertLess(f, 0.9)
        self.assertEqual(meta.get("status"), "ok")

    def test_tail_reliability_factor_damps_when_hi_tail_underperforms(self):
        rows = []
        for i in range(120):
            rows.append({
                "confidence": 70 if i >= 60 else 50,
                "trigger_count": 0 if i >= 60 else 1,
                "critical": 0,
                "should_alert": 0,
            })
        f, meta = hr.confidence_tail_reliability_factor(rows)
        self.assertLess(f, 0.7)
        self.assertEqual(meta.get("status"), "ok")


    def test_outcome_balance_factor_damps_extreme_one_sided_history(self):
        rows = []
        for i in range(130):
            rows.append({
                "confidence": 66,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
            })
        f, meta = hr.confidence_outcome_balance_factor(rows)
        self.assertLess(f, 0.65)
        self.assertEqual(meta.get("status"), "ok")

    def test_recent_bucket_alignment_factor_damps_overconfident_local_history(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.06,
            "samples": 180,
            "effectiveSamples": 130.0,
            "observedRate": 0.52,
            "r2": 0.72,
            "lift": 0.13,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        rows = []
        for i in range(140):
            rows.append({
                "confidence": 56 + (i % 5),
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        # Local high-confidence pocket underperforms expectation.
        for i in range(40):
            rows.append({
                "confidence": 68,
                "trigger_count": 1 if i % 9 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows)
        self.assertIn("recentBucketAlignmentFactor", meta)
        self.assertIn("recentBucketAlignmentMeta", meta)
        self.assertLess(meta.get("recentBucketAlignmentFactor", 1.0), 0.9)
        self.assertLessEqual(adjusted, 68)

    def test_model_empirical_disagreement_damps_fit_influence(self):
        cal = {
            "slope": 0.09,
            "intercept": 0.05,
            "samples": 200,
            "effectiveSamples": 150.0,
            "observedRate": 0.55,
            "r2": 0.75,
            "lift": 0.16,
            "recentLift": 0.12,
            "brier": 0.17,
            "recentBrier": 0.18,
        }
        rows = []
        for i in range(170):
            rows.append({
                "confidence": 67 if i >= 60 else 56,
                "trigger_count": 0 if i >= 60 else 1,
                "critical": 0,
                "should_alert": 0,
            })
        adjusted, meta = hr.apply_confidence_calibration(67, cal, rows)
        self.assertIn("modelEmpiricalAgreementFactor", meta)
        self.assertIn("modelEmpiricalAgreementMeta", meta)
        self.assertLess(meta.get("modelEmpiricalAgreementFactor", 1.0), 1.0)
        self.assertLessEqual(adjusted, 67)

    def test_empirical_support_factor_damps_with_thin_local_history(self):
        cal = {
            "slope": 0.11,
            "intercept": 0.04,
            "samples": 150,
            "effectiveSamples": 120.0,
            "observedRate": 0.52,
            "r2": 0.70,
            "lift": 0.12,
            "recentLift": 0.09,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        rows = []
        for i in range(150):
            conf = 54 + (i % 6)
            if 136 <= i < 146:
                conf = 65
            elif i >= 146:
                conf = 68
            rows.append({
                "confidence": conf,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows)
        self.assertIn("empiricalSupportFactor", meta)
        self.assertLess(meta.get("empiricalSupportFactor", 1.0), 0.8)
        self.assertLessEqual(adjusted, 68)

    def test_prior_shrink_weight_engages_for_narrow_confidence_history(self):
        cal = {
            "slope": 0.14,
            "intercept": 0.01,
            "samples": 120,
            "effectiveSamples": 95.0,
            "observedRate": 0.44,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        rows = []
        for i in range(110):
            rows.append({
                "confidence": 59 + (i % 2),
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(60, cal, rows)
        self.assertIn("priorShrinkWeight", meta)
        self.assertGreater(meta.get("priorShrinkWeight", 0.0), 0.20)
        self.assertLessEqual(adjusted, 60)

    def test_recent_support_factor_damps_sparse_high_confidence_history(self):
        cal = {
            "slope": 0.12,
            "intercept": 0.02,
            "samples": 170,
            "effectiveSamples": 135.0,
            "observedRate": 0.53,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.17,
            "recentBrier": 0.18,
        }
        rows = []
        # Many mid-confidence points, but very sparse >=65 support.
        for i in range(140):
            rows.append({
                "confidence": 56 + (i % 5),
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        for i in range(6):
            rows.append({
                "confidence": 68,
                "trigger_count": 0,
                "critical": 0,
                "should_alert": 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows)
        self.assertIn("recentSupportFactor", meta)
        self.assertIn("recentSupportMeta", meta)
        self.assertLess(meta.get("recentSupportFactor", 1.0), 0.8)
        self.assertLessEqual(adjusted, 68)

    def test_brier_trend_factor_damps_when_recent_calibration_worsens(self):
        cal = {
            "slope": 0.08,
            "intercept": 0.08,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.50,
            "r2": 0.70,
            "lift": 0.12,
            "recentLift": 0.08,
            "brier": 0.19,
            "recentBrier": 0.20,
        }
        rows = []
        # Older window behaves as expected for high confidence.
        for i in range(90):
            rows.append({
                "confidence": 68,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        # Recent window degrades sharply.
        for i in range(70):
            rows.append({
                "confidence": 68,
                "trigger_count": 1 if i % 8 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows)
        self.assertIn("brierTrendFactor", meta)
        self.assertIn("brierTrendMeta", meta)
        self.assertLess(meta.get("brierTrendFactor", 1.0), 0.8)
        self.assertLessEqual(adjusted, 68)

    def test_recent_brier_stability_factor_damps_when_local_brier_is_choppy(self):
        rows = []
        # Older/medium confidence rows provide baseline support.
        for i in range(160):
            rows.append({
                "confidence": 58,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        # Local high-confidence band alternates between strong and weak chunks.
        for i in range(120):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i < 60 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        f, meta = hr.confidence_recent_brier_stability_factor(rows, raw_conf=67)
        self.assertLess(f, 0.9)
        self.assertEqual(meta.get("status"), "ok")

    def test_recent_quality_factor_damps_when_local_window_degrades(self):
        cal = {
            "slope": 0.09,
            "intercept": 0.06,
            "samples": 190,
            "effectiveSamples": 145.0,
            "observedRate": 0.52,
            "r2": 0.73,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.17,
            "recentBrier": 0.18,
        }
        rows = []
        for i in range(110):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        for i in range(55):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i % 7 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(67, cal, rows)
        self.assertIn("recentQualityFactor", meta)
        self.assertIn("recentQualityMeta", meta)
        self.assertLess(meta.get("recentQualityFactor", 1.0), 0.8)
        self.assertLessEqual(adjusted, 67)


    def test_high_bucket_precision_adjustment_penalizes_strict_underperformance(self):
        rows = []
        for i in range(180):
            rows.append({
                "confidence": 68 if i >= 70 else 56,
                "trigger_count": 0 if i >= 70 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 70 else 0,
            })
        adj, meta = hr.confidence_high_bucket_precision_adjustment(rows, raw_conf=68)
        self.assertLessEqual(adj, -1)
        self.assertEqual(meta.get("status"), "ok")

    def test_recent_regime_quality_factor_damps_when_recent_strict_quality_drops(self):
        rows = []
        # Older baseline: this confidence band performs reasonably.
        for i in range(180):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        # Recent regime: same confidence band weakens sharply.
        for i in range(70):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 9 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        factor, meta = hr.confidence_recent_regime_quality_factor(rows, raw_conf=66)
        self.assertLess(factor, 0.85)
        self.assertEqual(meta.get("status"), "ok")

    def test_strict_empirical_penalty_damps_when_nearby_strict_history_underperforms(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.04,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.51,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        rows = []
        for i in range(170):
            rows.append({
                "confidence": 68 if i >= 70 else 56,
                "trigger_count": 0 if i >= 70 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 70 else 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows)
        self.assertIn("strictEmpiricalPenalty", meta)
        self.assertIn("strictEmpiricalMeta", meta)
        self.assertLessEqual(meta.get("strictEmpiricalPenalty", 0), -1)
        self.assertLessEqual(adjusted, 68)

    def test_strict_quality_factor_damps_fit_when_strict_outcomes_underperform(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.04,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.51,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        rows = []
        for i in range(160):
            rows.append({
                "confidence": 68 if i >= 70 else 56,
                "trigger_count": 0 if i >= 70 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 70 else 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows)
        self.assertIn("strictQualityFactor", meta)
        self.assertIn("strictQualityMeta", meta)
        self.assertLess(meta.get("strictQualityFactor", 1.0), 0.8)
        self.assertLessEqual(adjusted, 68)

    def test_strict_empirical_factor_damps_when_strict_history_underperforms(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.04,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.51,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        rows = []
        for i in range(180):
            rows.append({
                "confidence": 68 if i >= 80 else 56,
                "trigger_count": 0 if i >= 80 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 80 else 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows)
        self.assertIn("strictEmpiricalFactor", meta)
        self.assertIn("strictEmpiricalFactorMeta", meta)
        self.assertLess(meta.get("strictEmpiricalFactor", 1.0), 0.8)
        self.assertLessEqual(adjusted, 68)


    def test_strict_signal_mix_factor_damps_alert_only_dominated_history(self):
        rows = []
        for i in range(170):
            rows.append({
                "confidence": 67 if i >= 70 else 56,
                "trigger_count": 0 if i >= 70 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 70 else 0,
            })
        factor, meta = hr.confidence_strict_signal_mix_factor(rows, raw_conf=67)
        self.assertLess(factor, 0.9)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLess(meta.get("strictSignalShare", 1.0), 0.7)

    def test_apply_calibration_reports_strict_signal_mix_metadata(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.04,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.51,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        rows = []
        for i in range(170):
            rows.append({
                "confidence": 67 if i >= 70 else 56,
                "trigger_count": 0 if i >= 70 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 70 else 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(67, cal, rows)
        self.assertIn("strictSignalMixFactor", meta)
        self.assertIn("strictSignalMixMeta", meta)
        self.assertLess(meta.get("strictSignalMixFactor", 1.0), 0.9)
        self.assertLessEqual(adjusted, 67)

    def test_loader_strict_evidence_metadata_damps_fit_when_rows_missing(self):
        base_cal = {
            "slope": 0.06,
            "intercept": 0.10,
            "samples": 180,
            "effectiveSamples": 130.0,
            "observedRate": 0.52,
            "r2": 0.72,
            "lift": 0.12,
            "recentLift": 0.09,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        lo_cal = dict(base_cal)
        lo_cal["recentStrictEvidenceFactor"] = 0.45
        lo_cal["globalStrictEvidenceFactor"] = 0.50

        adj_base, meta_base = hr.apply_confidence_calibration(66, base_cal, rows=[])
        adj_low, meta_low = hr.apply_confidence_calibration(66, lo_cal, rows=[])
        self.assertIn("calRecentStrictEvidenceFactor", meta_low)
        self.assertIn("calGlobalStrictEvidenceFactor", meta_low)
        self.assertLess(meta_low.get("fitFactor", 1.0), meta_base.get("fitFactor", 1.0))
        self.assertLessEqual(adj_low, adj_base)

    def test_loader_strict_recent_outcome_drift_metadata_damps_fit_when_rows_missing(self):
        base_cal = {
            "slope": 0.08,
            "intercept": 0.08,
            "samples": 180,
            "effectiveSamples": 130.0,
            "observedRate": 0.52,
            "r2": 0.72,
            "lift": 0.12,
            "recentLift": 0.09,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        drifted_cal = dict(base_cal)
        drifted_cal["strictRecentOutcomeDriftFactor"] = 0.74
        drifted_cal["strictRecentOutcomeDriftMeta"] = {"status": "ok", "strictRateDrift": -0.09}

        adj_base, meta_base = hr.apply_confidence_calibration(66, base_cal, rows=[])
        adj_low, meta_low = hr.apply_confidence_calibration(66, drifted_cal, rows=[])
        self.assertIn("calStrictRecentOutcomeDriftFactor", meta_low)
        self.assertIn("calStrictRecentOutcomeDriftMeta", meta_low)
        self.assertLess(meta_low.get("fitFactor", 1.0), meta_base.get("fitFactor", 1.0))
        self.assertLessEqual(adj_low, adj_base)

    def test_recent_strict_signal_share_metadata_damps_high_confidence_fit(self):
        base_cal = {
            "slope": 0.10,
            "intercept": 0.04,
            "samples": 190,
            "effectiveSamples": 145.0,
            "observedRate": 0.53,
            "r2": 0.74,
            "lift": 0.14,
            "recentLift": 0.11,
            "brier": 0.17,
            "recentBrier": 0.18,
            "recentStrictSignalShare": 0.34,
        }
        thin_strict_cal = dict(base_cal)
        thin_strict_cal["recentStrictSignalShare"] = 0.13

        adj_base, meta_base = hr.apply_confidence_calibration(67, base_cal, rows=[])
        adj_thin, meta_thin = hr.apply_confidence_calibration(67, thin_strict_cal, rows=[])

        self.assertIn("calRecentStrictSignalShare", meta_thin)
        self.assertIn("recentStrictShareFactor", meta_thin)
        self.assertLess(meta_thin.get("recentStrictShareFactor", 1.0), meta_base.get("recentStrictShareFactor", 1.0))
        self.assertLess(meta_thin.get("fitFactor", 1.0), meta_base.get("fitFactor", 1.0))
        self.assertLessEqual(adj_thin, adj_base)

    def test_strict_blend_gate_uses_most_conservative_source(self):
        cal = {
            "slope": 0.09,
            "intercept": 0.05,
            "samples": 180,
            "effectiveSamples": 135.0,
            "observedRate": 0.52,
            "r2": 0.72,
            "lift": 0.12,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
            "globalStrictEvidenceFactor": 0.92,
        }
        rows = []
        for i in range(170):
            rows.append({
                "confidence": 67,
                "trigger_count": 0 if i >= 70 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 70 else 0,
            })

        _, meta = hr.apply_confidence_calibration(67, cal, rows)
        self.assertIn("strictBlendGate", meta)
        self.assertLess(meta.get("strictBlendGate", 1.0), 0.92)


class RuntimeTuningTests(unittest.TestCase):
    def test_coverage_expansion_gate_blocks_when_soft_stop_or_recent_timeout_too_high(self):
        self.assertFalse(
            hr.coverage_expansion_allowed(
                timeout_rate=0.08,
                broad_coverage_rate=0.80,
                avg_elapsed_ratio=0.70,
                timeout_trend_stressed=False,
                soft_stop_rate=0.70,
                recent_timeout_rate=0.10,
            )
        )
        self.assertFalse(
            hr.coverage_expansion_allowed(
                timeout_rate=0.08,
                broad_coverage_rate=0.80,
                avg_elapsed_ratio=0.70,
                timeout_trend_stressed=False,
                soft_stop_rate=0.40,
                recent_timeout_rate=0.24,
            )
        )
        self.assertFalse(
            hr.coverage_expansion_allowed(
                timeout_rate=0.08,
                broad_coverage_rate=0.80,
                avg_elapsed_ratio=0.70,
                timeout_trend_stressed=False,
                soft_stop_rate=0.40,
                recent_timeout_rate=0.10,
                processed_ratio=0.55,
                recent_effective_breadth=0.70,
            )
        )
        self.assertFalse(
            hr.coverage_expansion_allowed(
                timeout_rate=0.08,
                broad_coverage_rate=0.80,
                avg_elapsed_ratio=0.70,
                timeout_trend_stressed=False,
                soft_stop_rate=0.40,
                recent_timeout_rate=0.10,
                processed_ratio=0.74,
                recent_effective_breadth=0.52,
            )
        )
        self.assertTrue(
            hr.coverage_expansion_allowed(
                timeout_rate=0.08,
                broad_coverage_rate=0.80,
                avg_elapsed_ratio=0.70,
                timeout_trend_stressed=False,
                soft_stop_rate=0.40,
                recent_timeout_rate=0.10,
                processed_ratio=0.74,
                recent_effective_breadth=0.70,
            )
        )

    def test_coverage_expansion_gate_blocks_when_bucket_share_is_concentrated(self):
        self.assertFalse(
            hr.coverage_expansion_allowed(
                timeout_rate=0.06,
                broad_coverage_rate=0.82,
                avg_elapsed_ratio=0.70,
                timeout_trend_stressed=False,
                soft_stop_rate=0.30,
                recent_timeout_rate=0.08,
                processed_ratio=0.78,
                recent_effective_breadth=0.72,
                recent_bucket_share=0.58,
                bucket_share_trend=0.01,
            )
        )
        self.assertFalse(
            hr.coverage_expansion_allowed(
                timeout_rate=0.06,
                broad_coverage_rate=0.82,
                avg_elapsed_ratio=0.70,
                timeout_trend_stressed=False,
                soft_stop_rate=0.30,
                recent_timeout_rate=0.08,
                processed_ratio=0.78,
                recent_effective_breadth=0.72,
                recent_bucket_share=0.50,
                bucket_share_trend=0.08,
            )
        )

    def test_strict_recent_brier_penalty_factor_damps_when_strict_share_thin_and_brier_high(self):
        f_ok = hr.strict_recent_brier_penalty_factor(0.30, 0.29)
        f_bad = hr.strict_recent_brier_penalty_factor(0.18, 0.29)
        self.assertEqual(f_ok, 1.0)
        self.assertLess(f_bad, 0.9)
        self.assertGreaterEqual(f_bad, 1.0 - hr.STRICT_RECENT_BRIER_PENALTY_MAX)

    def test_coverage_expansion_gate_blocks_when_recent_symbol_diversity_is_thin(self):
        self.assertFalse(
            hr.coverage_expansion_allowed(
                timeout_rate=0.06,
                broad_coverage_rate=0.82,
                avg_elapsed_ratio=0.68,
                timeout_trend_stressed=False,
                soft_stop_rate=0.38,
                recent_timeout_rate=0.08,
                processed_ratio=0.78,
                recent_effective_breadth=0.72,
                recent_symbol_diversity=0.68,
            )
        )
        self.assertTrue(
            hr.coverage_expansion_allowed(
                timeout_rate=0.06,
                broad_coverage_rate=0.82,
                avg_elapsed_ratio=0.68,
                timeout_trend_stressed=False,
                soft_stop_rate=0.38,
                recent_timeout_rate=0.08,
                processed_ratio=0.78,
                recent_effective_breadth=0.72,
                recent_symbol_diversity=0.81,
                symbol_diversity_trend=-0.04,
            )
        )

    def test_coverage_expansion_gate_allows_fast_diversity_recovery_when_timeout_pressure_is_low(self):
        self.assertTrue(
            hr.coverage_expansion_allowed(
                timeout_rate=0.05,
                broad_coverage_rate=0.83,
                avg_elapsed_ratio=0.67,
                timeout_trend_stressed=False,
                soft_stop_rate=0.32,
                recent_timeout_rate=0.05,
                processed_ratio=0.79,
                recent_effective_breadth=0.68,
                recent_symbol_diversity=0.67,
                symbol_diversity_trend=0.06,
                symbol_coverage_trend=0.01,
                recent_bucket_share=0.49,
                bucket_share_trend=0.01,
            )
        )

    def test_confidence_loader_widens_recent_window_when_strict_signal_thin(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        for i in range(220):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (58 + (i % 8), 1 if i < 20 else 0, 0, 1 if i >= 20 else 0),
            )
        conn.commit()

        cal, rows = hr.load_confidence_calibration(conn, lookback=220)
        self.assertEqual(len(rows), 220)
        self.assertIsNotNone(cal)
        self.assertGreaterEqual(cal.get("recentWindow", 0), 180)
        self.assertLess(cal.get("recentStrictSignalShare", 1.0), 0.22)
        self.assertLess(cal.get("recentStrictEvidenceFactor", 1.0), 0.8)
        self.assertIn("globalStrictEvidenceFactor", cal)
        self.assertIn("globalStrictEvidenceMeta", cal)

    def test_confidence_loader_recomputes_recent_strict_share_after_widening(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        # Older (outside 120) has stricter outcomes; most recent 120 is mostly alert-only.
        for i in range(70):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (56 + (i % 10), 1, 0, 0),
            )
        for i in range(120):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (58 + (i % 8), 0, 0, 1),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=220)
        self.assertIsNotNone(cal)
        self.assertGreaterEqual(cal.get("recentWindow", 0), 180)
        # Widened window should include older strict rows and raise share above pure-recent level.
        self.assertGreater(cal.get("recentStrictSignalShare", 0.0), 0.20)

    def test_confidence_loader_can_expand_recent_window_twice_when_strict_share_remains_thin(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        # Oldest strict rows are outside the first widened 180-run window.
        for i in range(40):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (55 + (i % 8), 1, 0, 0),
            )
        for i in range(220):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (58 + (i % 8), 0, 0, 1),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=260)
        self.assertIsNotNone(cal)
        self.assertGreaterEqual(cal.get("recentWindow", 0), 220)
        self.assertLess(cal.get("recentStrictSignalShare", 1.0), 0.18)

    def test_confidence_loader_adapts_base_window_when_recent_strict_quality_slumps(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        # Older rows carry strict outcomes; recent rows are mostly alert-only.
        for i in range(110):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (54 + (i % 10), 1 if i % 2 == 0 else 0, 0, 0),
            )
        for i in range(150):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (58 + (i % 8), 0, 0, 1),
            )
        conn.commit()

        cal, rows = hr.load_confidence_calibration(conn, lookback=260)
        self.assertEqual(len(rows), 260)
        self.assertIsNotNone(cal)
        self.assertLess(cal.get("baseWindow", 260), 260)
        self.assertLessEqual(cal.get("baseWindow", 260), 190)

    def test_confidence_loader_reports_strict_share_drift_factor_when_recent_quality_drops(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        # Older rows: stronger strict trigger/critical follow-through.
        for i in range(140):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (56 + (i % 10), 1 if i % 2 == 0 else 0, 0, 0),
            )
        # Recent rows: mostly alert-only -> strict share drift down.
        for i in range(120):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (60 + (i % 8), 0, 0, 1),
            )
        conn.commit()

        cal, rows = hr.load_confidence_calibration(conn, lookback=260)
        self.assertEqual(len(rows), 260)
        self.assertIsNotNone(cal)
        self.assertLess(cal.get("strictShareDrift", 0.0), -0.03)
        self.assertLess(cal.get("strictShareDriftFactor", 1.0), 0.99)

        adjusted, meta = hr.apply_confidence_calibration(67, cal, rows)
        self.assertIn("calStrictShareDriftFactor", meta)
        self.assertLess(meta.get("calStrictShareDriftFactor", 1.0), 1.0)
        self.assertLessEqual(adjusted, 67)

    def test_load_confidence_calibration_high_conf_strict_share_factor_damps_alert_only_pockets(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        # Build enough high-confidence support, but keep strict share weak.
        for i in range(180):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (66 + (i % 3), 1 if i % 6 == 0 else 0, 0, 1),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=180)
        self.assertIsNotNone(cal)
        self.assertLess(cal.get("recentHighConfidenceStrictShare", 1.0), 0.30)
        self.assertLess(cal.get("recentHighConfidenceStrictShareFactor", 1.0), 0.8)

    def test_load_confidence_calibration_recent_window_high_conf_strict_gates_damp_new_weak_regime(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        # Older history: decent strict follow-through at high confidence.
        for i in range(120):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (66 + (i % 3), 1 if i % 3 == 0 else 0, 0, 1),
            )

        # Newest window: mostly alert-only high-confidence rows.
        for i in range(70):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (67, 1 if i % 14 == 0 else 0, 0, 1),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=190)
        self.assertIsNotNone(cal)
        self.assertLess(cal.get("recentWindowHighConfidenceSupportFactor", 1.0), 0.95)
        self.assertLess(cal.get("recentWindowHighConfidenceStrictShareFactor", 1.0), 0.9)

    def test_load_confidence_calibration_strengthens_strict_horizon_gate_when_recent_hi_conf_support_is_thin(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        # Mostly low-confidence alert-only runs keep strict share and strict horizon support thin.
        for i in range(240):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (52 + (i % 8), 0, 0, 1),
            )

        # Add only a handful of high-confidence rows, with a single strict hit.
        for i in range(8):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (67, 1 if i == 0 else 0, 0, 1),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=248)
        self.assertIsNotNone(cal)
        self.assertLess(cal.get("recentStrictSignalShare", 1.0), 0.22)
        self.assertLess(cal.get("strictHorizonRecentSupportFactor", 1.0), 0.70)
        self.assertLess(cal.get("strictHorizonRecentHiConfGuard", 1.0), 1.0)

    def test_recent_universe_health_factor_damps_when_runtime_quality_is_weak(self):
        rows = []
        for i in range(24):
            rows.append(
                {
                    "universeScan": {
                        "timedOut": True if i % 3 == 0 else False,
                        "budgetHit": True if i % 4 == 0 else False,
                        "softBudgetStop": True if i % 2 == 0 else False,
                        "batchSize": 9,
                        "processed": 4,
                        "bucketAttempts": {"SPX": 5, "NDX": 1 if i % 5 == 0 else 0, "R3K": 0},
                    }
                }
            )

        factor, meta = hr.recent_universe_health_factor(rows, recent_window=24)
        self.assertLess(factor, 0.95)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreaterEqual(meta.get("support", 0), 20)
        self.assertGreater(meta.get("timeoutRate", 0.0), 0.15)

    def test_load_confidence_calibration_exposes_recent_universe_health_gate(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER,
                payload_json TEXT
            )
            """
        )

        for i in range(170):
            payload = {
                "universeScan": {
                    "timedOut": True if i % 4 == 0 else False,
                    "budgetHit": True if i % 5 == 0 else False,
                    "softBudgetStop": True if i % 2 == 0 else False,
                    "batchSize": 9,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 5, "NDX": 1 if i % 6 == 0 else 0, "R3K": 0},
                }
            }
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert, payload_json) VALUES (?, ?, ?, ?, ?)",
                (66 + (i % 3), 1 if i % 8 == 0 else 0, 0, 1, json.dumps(payload)),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=170)
        self.assertIsNotNone(cal)
        self.assertIn("recentUniverseHealthFactor", cal)
        self.assertLess(cal.get("recentUniverseHealthFactor", 1.0), 1.0)
        self.assertEqual((cal.get("recentUniverseHealthMeta") or {}).get("status"), "ok")

    def test_runtime_tuning_fallback_prefers_recent_runs_when_budget_match_thin(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")

        # Older stale regime: mostly clean runs.
        for i in range(20):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": 1.2,
                }
            }
            cur.execute(
                "INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)",
                (f"2026-02-01T00:{i:02d}:00Z", json.dumps(payload)),
            )

        # Most recent regime: timeout-heavy and should dominate fallback tuning.
        for i in range(12):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 5,
                    "processed": 4,
                    "bucketAttempts": {"SPX": 5, "NDX": 0, "R3K": 0},
                    "bucketHits": {"SPX": 1, "NDX": 0, "R3K": 0},
                    "timedOut": True,
                    "budgetHit": True,
                    "scanBudgetSec": 1.2,
                }
            }
            cur.execute(
                "INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)",
                (f"2026-02-15T00:{i:02d}:00Z", json.dumps(payload)),
            )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=32)
        self.assertGreaterEqual(tuning.get("sampleRuns", 0), 12)
        self.assertGreater(tuning.get("timeoutRate", 0.0), 0.45)
        self.assertEqual(tuning.get("budgetMatchMode"), "recent-fallback")

    def test_runtime_tuning_caps_coverage_expansion_when_budget_match_falls_back(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Sparse recent-fallback sample with decent but not perfect timeout headroom.
        for i in range(12):
            ts = f"2026-02-17T00:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 7,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 1, "R3K": 1},
                    "timedOut": True if i % 5 == 0 else False,
                    "budgetHit": False,
                    "elapsedSec": 2.95,
                    # Force budget mismatch so loader uses recent-fallback.
                    "scanBudgetSec": 1.0,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            # Low symbol rotation to trigger expansion logic path.
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.2, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.2, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.2, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertEqual(tuning.get("budgetMatchMode"), "recent-fallback")
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 9)

    def test_runtime_tuning_applies_recent_timeout_expansion_factor_on_rising_timeout_trend(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Older rows mostly healthy (keeps baseline timeout rate low).
        for i in range(16):
            ts = f"2026-02-10T00:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": False,
                    "elapsedSec": 2.1,
                    "scanBudgetSec": 3.6,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t, b in [("JPM", "sample:SPX"), ("AAPL", "sample:NDX"), ("URI", "sample:R3K")]:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, b))

        # Most recent slice has a visible timeout uptick.
        for i in range(8):
            ts = f"2026-02-18T00:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 7,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 4, "NDX": 2, "R3K": 1},
                    "bucketHits": {"SPX": 2, "NDX": 1, "R3K": 0},
                    "timedOut": True if i in (0, 2, 5) else False,
                    "budgetHit": False,
                    "softBudgetStop": True if i % 2 == 0 else False,
                    "elapsedSec": 2.95,
                    "scanBudgetSec": 3.6,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t, b in [("JPM", "sample:SPX"), ("AAPL", "sample:NDX"), ("URI", "sample:R3K")]:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, b))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=24)
        self.assertLess(tuning.get("recentTimeoutExpansionFactor", 1.0), 1.0)
        self.assertLess(tuning.get("expansionConfidence", 1.0), 0.9)

    def test_runtime_tuning_thin_recent_fallback_adds_timeout_safety_guard(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(12):
            ts = f"2026-02-17T01:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": True if i in (2, 7) else False,
                    "budgetHit": False,
                    "softBudgetStop": True if i in (1, 6, 10) else False,
                    "elapsedSec": 2.85,
                    # Force mismatch to trigger recent-fallback mode.
                    "scanBudgetSec": 1.0,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.1, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertEqual(tuning.get("budgetMatchMode"), "recent-fallback")
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 7)
        self.assertLessEqual(tuning.get("deepenCap", 99), hr.UNIVERSE_DAILY_DEEPEN_LIMIT - 1)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.45)

    def test_runtime_tuning_thin_recent_fallback_guards_on_rotation_risk_without_timeouts(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(12):
            ts = f"2026-02-17T02:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": False,
                    "elapsedSec": 2.4,
                    # Force mismatch to trigger recent-fallback mode.
                    "scanBudgetSec": 1.0,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            # Repeat the same symbols to make recent symbol diversity/coverage weak.
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.1, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertEqual(tuning.get("budgetMatchMode"), "recent-fallback")
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 7)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.45)

    def test_runtime_tuning_tracks_rotation_repeat_rate_and_applies_guardrails(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(12):
            ts = f"2026-02-18T04:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": False,
                    "elapsedSec": 2.5,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            # Deliberately repeat the same sampled symbols every run to simulate poor rotation.
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.1, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertGreater(tuning.get("recentRotationRepeatRate", 0.0), 0.74)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.44)

    def test_runtime_tuning_uses_widened_budget_window_before_recent_fallback(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")

        # scanBudgetSec within widened tolerance (~0.35), but outside strict 0.20.
        near_budget = round(hr.UNIVERSE_SCAN_TIME_BUDGET_SEC * 0.74, 3)
        for i in range(12):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 7,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": near_budget,
                }
            }
            cur.execute(
                "INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)",
                (f"2026-02-16T00:{i:02d}:00Z", json.dumps(payload)),
            )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=24)
        self.assertEqual(tuning.get("budgetMatchMode"), "widened")
        self.assertEqual(tuning.get("budgetMatchedRuns"), 0)

    def test_runtime_tuning_blocks_expansion_when_recent_soft_stops_are_high(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(12):
            ts = f"2026-02-16T01:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": True,
                    "elapsedSec": 2.95,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.1, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertGreaterEqual(tuning.get("recentSoftStopRate", 0.0), 0.9)
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 9)

    def test_runtime_tuning_avoids_healthy_expansion_when_recent_diversity_is_thin(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Runtime metrics look healthy enough for expansion, but sampled symbols repeat heavily.
        for i in range(12):
            ts = f"2026-02-16T03:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": False,
                    "elapsedSec": 2.0,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            # Only one symbol per bucket repeated each run -> low per-run diversity.
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.2, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.2, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.2, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertLessEqual(tuning.get("recentSymbolDiversityRatio", 1.0), 0.6)
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 9)

    def test_runtime_tuning_blocks_expansion_when_recent_starvation_and_breadth_stress(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Older runs are broad and stable.
        for i in range(8):
            ts = f"2026-02-16T04:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.0,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.2, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.2, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.2, 0, "sample:R3K"))

        # Recent runs: low hard timeout rate, but starvation + thin breadth should block expansion.
        for i in range(6):
            ts = f"2026-02-16T09:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 6,
                    "processed": 6,
                    "bucketAttempts": {"SPX": 6, "NDX": 0, "R3K": 0},
                    "bucketHits": {"SPX": 4, "NDX": 0, "R3K": 0},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.1,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.2, 0, "sample:SPX"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertGreaterEqual(tuning.get("recentStarvationRate", 0.0), 0.22)
        self.assertLessEqual(tuning.get("recentBreadthRatio", 1.0), 0.85)
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 9)

    def test_runtime_tuning_trims_batch_when_recent_bucket_coverage_is_imbalanced(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Build recent runs with low timeout pressure but severe bucket-level symbol imbalance.
        for i in range(12):
            ts = f"2026-02-16T00:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 10,
                    "attempted": 9,
                    "processed": 9,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 3},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 3},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.1,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            # SPX gets broad rotation, NDX is moderately narrow, R3K almost absent.
            spx_names = ["JPM", "XOM", "UNH", "JNJ", "LLY", "HD", "PG", "V", "MA"]
            ndx_names = ["AAPL", "MSFT", "NVDA", "AMZN"]
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, spx_names[i % len(spx_names)], 0.6, 1, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, ndx_names[i % len(ndx_names)], 0.4, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", -0.2, -1, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertLess(tuning.get("timeoutRate", 1.0), 0.15)
        self.assertGreaterEqual(tuning.get("recentBucketCoverageImbalance", 0.0), 0.34)
        self.assertLessEqual(tuning.get("recommendedBatchSize", 10), 9)

    def test_runtime_tuning_joint_timeout_and_bucket_imbalance_guardrail_tightens_share(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(12):
            ts = f"2026-02-16T11:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 10,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 6, "NDX": 1, "R3K": 1},
                    "bucketHits": {"SPX": 4, "NDX": 1, "R3K": 1},
                    "timedOut": True if i % 4 == 0 else False,
                    "budgetHit": False,
                    "elapsedSec": 2.7,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            spx_names = ["JPM", "XOM", "UNH", "JNJ", "LLY", "HD", "PG", "V"]
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, spx_names[i % len(spx_names)], 0.4, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.2, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.2, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertGreaterEqual(tuning.get("recentTimeoutRate", 0.0), 0.10)
        self.assertGreaterEqual(tuning.get("recentBucketCoverageImbalance", 0.0), 0.30)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.43)

    def test_runtime_tuning_boosts_undercovered_bucket_when_budget_is_healthy(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        spx_names = ["JPM", "XOM", "UNH", "JNJ", "LLY", "HD", "PG", "V"]
        r3k_names = ["URI", "FANG", "TT", "AXON", "DECK", "PWR", "EME", "JBL"]
        ndx_names = ["AAPL", "MSFT"]

        for i in range(12):
            ts = f"2026-02-15T00:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 3},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 3},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.1,
                    "scanBudgetSec": 3.6,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, spx_names[i % len(spx_names)], 0.8, 1, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, r3k_names[i % len(r3k_names)], 0.7, 1, "sample:R3K"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, ndx_names[i % len(ndx_names)], 0.6, 1, "sample:NDX"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        self.assertLess(tuning.get("timeoutRate", 1.0), 0.12)
        self.assertGreaterEqual((tuning.get("coverageBias") or {}).get("NDX", 0), 2)

    def test_build_rotating_batch_respects_runtime_batch_ceiling(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeBatchCeiling": 10,
            "universeBucketCursor": 0,
        }
        b = hr.build_rotating_batch(state)
        self.assertEqual(len(b), 10)

    def test_coverage_bias_nudges_alloc_toward_undercovered_bucket(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 9,
            "universeBucketCursor": 0,
            "universeCoverageBias": {"SPX": -1, "NDX": 1, "R3K": 0},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertGreater(counts["NDX"], counts["SPX"])

    def test_reliability_rebalances_away_from_chronic_low_hit_bucket(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 9,
            "universeBucketCursor": 0,
            "universeBucketReliability": {"SPX": 0.05, "NDX": 0.62, "R3K": 0.58},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertGreaterEqual(counts["SPX"], 1)
        self.assertLess(counts["SPX"], counts["NDX"])

    def test_bucket_share_cap_prevents_single_bucket_domination(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeBucketCursor": 0,
            "universeCoverageBias": {"SPX": -2, "NDX": 2, "R3K": 0},
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertLessEqual(counts["NDX"], 6)

    def test_runtime_bucket_max_share_can_tighten_dominant_bucket(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 11,
            "universeBucketCursor": 0,
            "universeCoverageBias": {"SPX": -2, "NDX": 2, "R3K": 0},
            "universeBucketMaxShare": 0.45,
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertLessEqual(counts["NDX"], 5)
        self.assertEqual(sum(counts.values()), 11)

    def test_runtime_min_attempt_floor_preserves_breadth_when_stable(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 9,
            "universeBucketCursor": 0,
            "universeCoverageBias": {"SPX": -2, "NDX": 2, "R3K": 0},
            "universeMinAttemptsPerBucket": 2,
            "universeTimeoutStreak": 0,
            "universeBudgetPressure": 0,
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertGreaterEqual(counts["SPX"], 2)
        self.assertGreaterEqual(counts["NDX"], 2)
        self.assertGreaterEqual(counts["R3K"], 2)

    def test_preemptive_batch_trim_on_concentration_warning_without_timeout_streak(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 12,
            "universeBucketCursor": 0,
            "universeTimeoutStreak": 0,
            "universeBudgetPressure": 0,
            "universeRuntimeSampleRuns": 18,
            "universeRecentTimeoutRate": 0.08,
            "universeRecentAttemptedCoverageRatio": 0.64,
            "universeRecentProcessedRatio": 0.61,
            "universeRecentMaxBucketShareAvg": 0.58,
            "universeRecentSymbolDiversityRatio": 0.71,
        }
        b = hr.build_rotating_batch(state)
        self.assertEqual(len(b), 11)

    def test_heavy_stress_share_cap_limits_bucket_dominance(self):
        state = {
            "universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0},
            "universeBatchSize": 11,
            "universeBucketCursor": 0,
            "universeCoverageBias": {"SPX": -3, "NDX": 3, "R3K": 0},
            "universeTimeoutStreak": 3,
            "universeBudgetPressure": 4,
        }
        b = hr.build_rotating_batch(state)
        counts = {"SPX": 0, "NDX": 0, "R3K": 0}
        for bucket, _, _ in b:
            counts[bucket] += 1
        self.assertLessEqual(counts["NDX"], 6)
        self.assertEqual(sum(counts.values()), len(b))
        self.assertGreaterEqual(len(b), 9)

    def test_runtime_tuning_tracks_breadth_ratio_and_trend(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        # Older runs touch all buckets.
        for _ in range(8):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))

        # Most recent runs (inserted last, read first) are breadth-thin.
        for _ in range(6):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 6,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 6, "NDX": 0, "R3K": 0},
                    "bucketHits": {"SPX": 4, "NDX": 0, "R3K": 0},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=30)
        conn.close()

        self.assertIn("avgBreadthRatio", tuning)
        self.assertIn("recentBreadthRatio", tuning)
        self.assertIn("breadthTrend", tuning)
        self.assertLess(tuning.get("recentBreadthRatio", 1.0), 0.8)
        self.assertLess(tuning.get("breadthTrend", 0.0), 0.0)

    def test_runtime_tuning_tracks_recent_bucket_share_trend(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        # Older runs are balanced.
        for _ in range(8):
            payload = {
                "universeScan": {
                    "batchSize": 10,
                    "attempted": 9,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 3},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))

        # Recent runs are more concentrated in SPX.
        for _ in range(6):
            payload = {
                "universeScan": {
                    "batchSize": 10,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 6, "NDX": 1, "R3K": 1},
                    "bucketHits": {"SPX": 4, "NDX": 1, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=30)
        conn.close()

        self.assertIn("recentMaxBucketShareAvg", tuning)
        self.assertIn("maxBucketShareTrend", tuning)
        self.assertGreater(tuning.get("recentMaxBucketShareAvg", 0), tuning.get("maxBucketShareAvg", 0))
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.45)

    def test_runtime_tuning_activates_combined_timeout_breadth_stress_guard(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        # Older baseline runs are healthy.
        for _ in range(8):
            payload = {
                "universeScan": {
                    "batchSize": 10,
                    "attempted": 9,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 3},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))

        # Recent runs hit both timeout and coverage stress.
        for _ in range(6):
            payload = {
                "universeScan": {
                    "batchSize": 11,
                    "attempted": 7,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 7, "NDX": 0, "R3K": 0},
                    "bucketHits": {"SPX": 4, "NDX": 0, "R3K": 0},
                    "timedOut": True,
                    "budgetHit": True,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=30)
        conn.close()

        self.assertTrue(tuning.get("coverageTimeoutStress"))
        self.assertGreaterEqual(tuning.get("stressScore", 0), 2)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.44)

    def test_runtime_tuning_reports_symbol_coverage_and_lightens_bucket_floor_when_low(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(14):
            ts = f"2026-02-16T13:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            # Deliberately low symbol-level rotation: only a small subset repeats.
            for t in ("JPM", "XOM", "AAPL", "MSFT", "URI"):
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.5, 0, "sample:SPX"),
                )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertIn("symbolCoverageRate", tuning)
        self.assertLess(tuning.get("symbolCoverageRate", 1.0), 0.82)
        self.assertEqual(tuning.get("minAttemptsPerBucket"), hr.UNIVERSE_TARGET_MIN_ATTEMPTS_STRESSED)

    def test_runtime_tuning_allows_recovery_override_when_recent_rotation_quality_is_strong(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Older window uses broad symbol set so global symbol coverage is high.
        all_tickers = list(hr.UNIVERSE_BUCKETS["SPX"].keys()) + list(hr.UNIVERSE_BUCKETS["NDX"].keys()) + list(hr.UNIVERSE_BUCKETS["R3K"].keys())
        for i in range(18):
            ts = f"2026-02-16T09:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t in all_tickers:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.5, 0, "sample:SPX"),
                )

        # Recent window rotates cleanly with low timeout pressure but over a smaller set,
        # which can make coverage trend look negative even while runtime quality is healthy.
        recent_tickers = [
            "JPM", "XOM", "UNH", "JNJ", "AAPL", "MSFT", "NVDA", "AMZN", "URI", "FANG", "TT", "AXON"
        ]
        for i in range(10):
            ts = f"2026-02-16T14:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t in recent_tickers:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.4, 0, "sample:SPX"),
                )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=40)
        conn.close()

        self.assertTrue(tuning.get("symbolRotationRecoveryOverride"))
        self.assertFalse(tuning.get("symbolRotationSoftStress"))

    def test_runtime_tuning_reports_symbol_diversity_and_tightens_share_when_recent_repeats(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Older runs have strong per-run diversity.
        for i in range(8):
            ts = f"2026-02-16T09:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t in ("JPM", "XOM", "AAPL", "MSFT", "URI", "PWR", "NVDA", "WMT"):
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.4, 0, "sample:SPX"),
                )

        # Recent runs repeat the same symbols despite full processed counts.
        for i in range(6):
            ts = f"2026-02-16T13:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 10,
                    "attempted": 9,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 4, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t in ("JPM", "XOM", "AAPL", "MSFT"):
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.4, 0, "sample:SPX"),
                )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=24)
        conn.close()

        self.assertIn("recentSymbolDiversityRatio", tuning)
        self.assertLessEqual(tuning.get("recentSymbolDiversityRatio", 1.0), 0.75)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.46)


class RuntimeConcentrationTests(unittest.TestCase):
    def test_runtime_tuning_reports_effective_breadth_metrics(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        # Older runs are balanced across buckets.
        for _ in range(8):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))

        # Recent runs are concentrated in one bucket.
        for _ in range(6):
            payload = {
                "universeScan": {
                    "batchSize": 10,
                    "attempted": 7,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 7, "NDX": 0, "R3K": 0},
                    "bucketHits": {"SPX": 4, "NDX": 0, "R3K": 0},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=30)
        conn.close()

        self.assertIn("avgEffectiveBreadth", tuning)
        self.assertIn("recentEffectiveBreadth", tuning)
        self.assertIn("effectiveBreadthTrend", tuning)
        self.assertLess(tuning.get("recentEffectiveBreadth", 1.0), 0.62)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.44)


class ConfidenceResidualDriftTests(unittest.TestCase):
    def test_residual_drift_factor_damps_when_recent_band_underperforms(self):
        rows = []
        # Baseline regime around confidence 66 has decent outcomes.
        for i in range(120):
            rows.append({
                "confidence": 66 if i % 2 == 0 else 58,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        # Recent regime at same band degrades.
        for i in range(70):
            rows.append({
                "confidence": 66,
                "trigger_count": 1 if i % 7 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })

        factor, meta = hr.confidence_residual_drift_factor(rows, raw_conf=66)
        self.assertIn("deltaResidual", meta)
        self.assertLess(factor, 0.9)

        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        adjusted, apply_meta = hr.apply_confidence_calibration(66, cal, rows)
        self.assertIn("residualDriftFactor", apply_meta)
        self.assertLess(apply_meta.get("residualDriftFactor", 1.0), 0.9)
        self.assertLessEqual(adjusted, 66)


class CalibrationRegimeTests(unittest.TestCase):
    def test_regime_adjustment_dampens_when_recent_rate_falls(self):
        rows = []
        for i in range(80):
            rows.append({
                "confidence": 66 if i % 2 == 0 else 62,
                "trigger_count": 1 if i < 50 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        adj, meta = hr.confidence_regime_adjustment(rows, raw_conf=66, window=30)
        self.assertLessEqual(adj, -1)
        self.assertEqual(meta.get("status"), "ok")

    def test_regime_adjustment_uses_residual_overconfidence_signal(self):
        rows = []
        for i in range(90):
            rows.append({
                "confidence": 70 if i >= 60 else 58,
                "trigger_count": 0 if i >= 60 else 1,
                "critical": 0,
                "should_alert": 0,
            })
        adj, meta = hr.confidence_regime_adjustment(rows, raw_conf=70, window=30)
        self.assertLessEqual(adj, -1)
        self.assertLess(meta.get("deltaResidual", 0), 0)

    def test_overconfidence_penalty_applies_for_weak_high_conf_bucket(self):
        rows = []
        for i in range(120):
            rows.append({
                "confidence": 70 if i >= 60 else 58,
                "trigger_count": 0 if i >= 60 else 1,
                "critical": 0,
                "should_alert": 0,
            })
        pen, meta = hr.confidence_overconfidence_penalty(rows, raw_conf=70)
        self.assertLessEqual(pen, -1)
        self.assertEqual(meta.get("status"), "ok")

    def test_apply_calibration_exposes_overconfidence_penalty_meta(self):
        rows = []
        for i in range(140):
            rows.append({
                "confidence": 69 if i >= 70 else 57,
                "trigger_count": 0 if i >= 70 else 1,
                "critical": 0,
                "should_alert": 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        adjusted, meta = hr.apply_confidence_calibration(69, cal, rows)
        self.assertIn("overconfidencePenalty", meta)
        self.assertIn("overconfidenceMeta", meta)
        self.assertLessEqual(adjusted, 69)

    def test_runtime_history_adjustment_penalizes_stressed_high_confidence_underperformance(self):
        rows = []
        for i in range(130):
            stressed = i >= 70
            rows.append({
                "confidence": 70 if stressed else 57,
                "trigger_count": 0 if stressed else 1,
                "critical": 0,
                "should_alert": 0,
                "universeScan": {
                    "timedOut": bool(stressed),
                    "budgetHit": False,
                    "softBudgetStop": bool(stressed),
                    "batchSize": 10,
                    "processed": 6 if stressed else 9,
                    "bucketAttempts": {"SPX": 3, "NDX": 2 if stressed else 3, "R3K": 0 if stressed else 3},
                },
            })

        adj, meta = hr.confidence_runtime_history_adjustment(rows, raw_conf=70)
        self.assertLessEqual(adj, -1)
        self.assertEqual(meta.get("status"), "ok")

    def test_runtime_history_adjustment_respects_recent_stress_decay(self):
        rows = []
        for i in range(150):
            stressed = i >= 90
            rows.append({
                "confidence": 68 if stressed else 56,
                "trigger_count": 0 if stressed else 1,
                "critical": 0,
                "should_alert": 0,
                "universeScan": {
                    "timedOut": bool(stressed),
                    "budgetHit": False,
                    "softBudgetStop": bool(stressed),
                    "batchSize": 10,
                    "processed": 5 if stressed else 9,
                    "bucketAttempts": {"SPX": 4, "NDX": 2 if stressed else 3, "R3K": 0 if stressed else 3},
                },
            })

        adj, meta = hr.confidence_runtime_history_adjustment(rows, raw_conf=68)
        self.assertLessEqual(adj, -1)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreaterEqual(meta.get("recentShare", 0), hr.RUNTIME_CONF_STRESS_RECENT_SHARE_MIN)
        self.assertLessEqual(meta.get("recentGap", 1), hr.RUNTIME_CONF_STRESS_RECENT_GAP_MAX)

    def test_runtime_history_adjustment_applies_stronger_penalty_on_severe_recent_decay(self):
        rows = []
        for i in range(140):
            stressed = i >= 55
            rows.append({
                "confidence": 72 if stressed else 56,
                "trigger_count": 0 if stressed else 1,
                "critical": 0,
                "should_alert": 0,
                "universeScan": {
                    "timedOut": bool(stressed),
                    "budgetHit": False,
                    "softBudgetStop": bool(stressed),
                    "batchSize": 10,
                    "processed": 5 if stressed else 9,
                    "bucketAttempts": {"SPX": 4, "NDX": 2 if stressed else 3, "R3K": 0 if stressed else 3},
                },
            })

        adj, meta = hr.confidence_runtime_history_adjustment(rows, raw_conf=72)
        self.assertLessEqual(adj, -2)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLessEqual(meta.get("recentGap", 1), hr.RUNTIME_CONF_STRESS_RECENT_SEVERE_GAP_MAX)

    def test_apply_calibration_exposes_runtime_history_meta(self):
        rows = []
        for i in range(130):
            stressed = i >= 75
            rows.append({
                "confidence": 69 if stressed else 56,
                "trigger_count": 0 if stressed else 1,
                "critical": 0,
                "should_alert": 0,
                "universeScan": {
                    "timedOut": bool(stressed),
                    "budgetHit": False,
                    "softBudgetStop": bool(stressed),
                    "batchSize": 9,
                    "processed": 5 if stressed else 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 2 if stressed else 3, "R3K": 0 if stressed else 2},
                },
            })

        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        adjusted, meta = hr.apply_confidence_calibration(69, cal, rows)
        self.assertIn("runtimeHistoryAdjustment", meta)
        self.assertIn("runtimeHistoryMeta", meta)
        self.assertLessEqual(adjusted, 69)

    def test_local_residual_adjustment_penalizes_local_overprediction(self):
        rows = []
        for i in range(120):
            rows.append({
                "confidence": 66 if i >= 40 else 56,
                "trigger_count": 0 if i >= 40 else 1,
                "critical": 0,
                "should_alert": 0,
            })
        adj, meta = hr.confidence_local_residual_adjustment(rows, raw_conf=66)
        self.assertLessEqual(adj, -1)
        self.assertEqual(meta.get("status"), "ok")

    def test_alert_precision_adjustment_penalizes_weak_fired_alerts(self):
        rows = []
        for i in range(160):
            is_alert = (i >= 40 and i % 3 == 0)
            rows.append({
                "confidence": 69 if i >= 40 else 56,
                "trigger_count": 0,
                "critical": 0,
                "should_alert": 1 if is_alert else 0,
            })
        adj, meta = hr.confidence_alert_precision_adjustment(rows, raw_conf=69)
        self.assertLessEqual(adj, -1)
        self.assertEqual(meta.get("status"), "ok")

    def test_apply_calibration_exposes_alert_precision_meta(self):
        rows = []
        for i in range(150):
            rows.append({
                "confidence": 68 if i >= 50 else 55,
                "trigger_count": 0 if i >= 50 else 1,
                "critical": 0,
                "should_alert": 1 if i >= 50 else 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows)
        self.assertIn("alertPrecisionAdjustment", meta)
        self.assertIn("alertPrecisionMeta", meta)
        self.assertLessEqual(adjusted, 68)

    def test_alert_precision_adjustment_focuses_on_local_confidence_band(self):
        rows = []
        # Older, lower-confidence alerts do fine.
        for i in range(120):
            rows.append({
                "confidence": 55,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i % 3 == 0 else 0,
            })
        # Recent high-confidence alerts underperform.
        for i in range(60):
            rows.append({
                "confidence": 68,
                "trigger_count": 0,
                "critical": 0,
                "should_alert": 1,
            })

        adj, meta = hr.confidence_alert_precision_adjustment(rows, raw_conf=68)
        self.assertLessEqual(adj, -1)
        self.assertIn("localGap", meta)
        self.assertIn("blendedGap", meta)
        self.assertLessEqual(meta.get("blendedGap", 0.0), -0.07)


class RuntimeTuningHistoryTests(unittest.TestCase):
    def test_runtime_tuning_downweights_low_hit_bucket_bias(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(8):
            payload = {
                "universeScan": {
                    "bucketAttempts": {"SPX": 2, "NDX": 1, "R3K": 1},
                    "bucketHits": {"SPX": 0, "NDX": 1, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertEqual(tuning["coverageHealth"]["SPX"], 0.0)
        self.assertEqual(tuning["coverageBias"]["SPX"], 0)

    def test_runtime_tuning_surfaces_recommended_batch_size(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(10):
            payload = {
                "universeScan": {
                    "batchSize": 12,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "timedOut": True,
                    "budgetHit": True,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertIn("recommendedBatchSize", tuning)
        self.assertLessEqual(tuning["recommendedBatchSize"], 8)
        self.assertLessEqual(tuning["recommendedBatchSize"], tuning["batchCeiling"])

    def test_runtime_tuning_reduces_deepen_cap_under_timeout_pressure(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(10):
            payload = {
                "universeScan": {
                    "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 1, "NDX": 1, "R3K": 1},
                    "timedOut": True,
                    "budgetHit": True,
                    "softBudgetStop": True,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertLess(tuning["deepenCap"], hr.UNIVERSE_DAILY_DEEPEN_LIMIT)
        self.assertGreaterEqual(tuning["softBudgetStopRate"], 0.9)

    def test_runtime_tuning_applies_anti_shrink_floor_when_stable(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(12):
            payload = {
                "universeScan": {
                    "batchSize": 5,
                    "attempted": 5,
                    "processed": 4,
                    "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertGreaterEqual(tuning["recommendedBatchSize"], hr.UNIVERSE_BATCH_ANTI_SHRINK_FLOOR)

    def test_runtime_tuning_trims_batch_when_soft_stops_high_and_processed_thin(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(12):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 6,
                    "processed": 3,
                    "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 1, "NDX": 1, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": True,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 6)

    def test_runtime_tuning_lowers_soft_budget_utilization_when_timeouts_high(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(9):
            payload = {
                "universeScan": {
                    "batchSize": 12,
                    "attempted": 7,
                    "processed": 6,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 1, "R3K": 1},
                    "timedOut": True,
                    "budgetHit": True,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertIn("softBudgetUtilization", tuning)
        self.assertIn("maxBucketShareAvg", tuning)
        self.assertIn("recommendedBucketMaxShare", tuning)
        self.assertLessEqual(tuning["softBudgetUtilization"], 0.82)

    def test_runtime_tuning_tightens_bucket_share_when_dominance_runs_hot(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(12):
            payload = {
                "universeScan": {
                    "batchSize": 10,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 5, "NDX": 2, "R3K": 1},
                    "bucketHits": {"SPX": 4, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.47)

    def test_runtime_tuning_detects_bucket_starvation_and_tightens_share_cap(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(12):
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 6,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 4, "NDX": 2, "R3K": 0},
                    "bucketHits": {"SPX": 3, "NDX": 1, "R3K": 0},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertGreaterEqual(tuning.get("avgStarvationRate", 0.0), 0.30)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.46)

    def test_runtime_tuning_prefers_budget_matched_history(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        original_budget = hr.UNIVERSE_SCAN_TIME_BUDGET_SEC
        try:
            hr.UNIVERSE_SCAN_TIME_BUDGET_SEC = 3.6
            # Old tight-budget regime with repeated timeouts.
            for _ in range(12):
                payload = {
                    "universeScan": {
                        "scanBudgetSec": 2.4,
                        "batchSize": 8,
                        "attempted": 5,
                        "processed": 3,
                        "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 1},
                        "bucketHits": {"SPX": 1, "NDX": 1, "R3K": 1},
                        "timedOut": True,
                        "budgetHit": True,
                    }
                }
                cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))

            # New matched-budget regime with stable runs.
            for _ in range(12):
                payload = {
                    "universeScan": {
                        "scanBudgetSec": 3.6,
                        "batchSize": 7,
                        "attempted": 6,
                        "processed": 6,
                        "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 2},
                        "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 2},
                        "timedOut": False,
                        "budgetHit": False,
                    }
                }
                cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
            conn.commit()

            tuning = hr.load_universe_runtime_tuning(conn, lookback=30)
        finally:
            hr.UNIVERSE_SCAN_TIME_BUDGET_SEC = original_budget
            conn.close()

        self.assertGreaterEqual(tuning.get("budgetMatchedRuns", 0), 10)
        self.assertLessEqual(tuning.get("timeoutRate", 1.0), 0.20)

    def test_runtime_tuning_trend_stress_tightens_recent_timeout_control(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        # Insert older stable runs first.
        for _ in range(14):
            payload = {
                "universeScan": {
                    "scanBudgetSec": 3.6,
                    "batchSize": 8,
                    "attempted": 7,
                    "processed": 6,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))

        # Most recent runs degraded into timeout pressure.
        for _ in range(8):
            payload = {
                "universeScan": {
                    "scanBudgetSec": 3.6,
                    "batchSize": 8,
                    "attempted": 6,
                    "processed": 4,
                    "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 1, "NDX": 1, "R3K": 1},
                    "timedOut": True,
                    "budgetHit": True,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=30)
        conn.close()

        self.assertGreaterEqual(tuning.get("recentTimeoutRate", 0.0), 0.70)
        self.assertGreater(tuning.get("timeoutTrend", 0.0), 0.08)
        self.assertLessEqual(tuning.get("softBudgetUtilization", 1.0), 0.80)

    def test_runtime_tuning_raises_min_attempts_when_stable(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(12):
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertEqual(tuning.get("minAttemptsPerBucket"), 2)

    def test_runtime_tuning_keeps_min_attempts_low_under_timeout_pressure(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(12):
            payload = {
                "universeScan": {
                    "batchSize": 12,
                    "attempted": 6,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 1, "NDX": 1, "R3K": 1},
                    "timedOut": True,
                    "budgetHit": True,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertEqual(tuning.get("minAttemptsPerBucket"), 1)

    def test_runtime_tuning_recovers_batch_and_deepen_after_budget_upgrade(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        original_budget = hr.UNIVERSE_SCAN_TIME_BUDGET_SEC
        try:
            hr.UNIVERSE_SCAN_TIME_BUDGET_SEC = 3.6
            for _ in range(14):
                payload = {
                    "universeScan": {
                        "scanBudgetSec": 3.6,
                        "batchSize": 7,
                        "attempted": 6,
                        "processed": 4,
                        "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 2},
                        "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 2},
                        "timedOut": False,
                        "budgetHit": False,
                    }
                }
                cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
            conn.commit()

            tuning = hr.load_universe_runtime_tuning(conn, lookback=24)
        finally:
            hr.UNIVERSE_SCAN_TIME_BUDGET_SEC = original_budget
            conn.close()

        self.assertGreaterEqual(tuning.get("recommendedBatchSize", 0), 7)
        self.assertGreaterEqual(tuning.get("deepenCap", 0), 3)

    def test_runtime_tuning_trims_when_elapsed_budget_ratio_runs_hot(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(12):
            payload = {
                "universeScan": {
                    "scanBudgetSec": 3.6,
                    "elapsedSec": 3.45,
                    "batchSize": 8,
                    "attempted": 6,
                    "processed": 6,
                    "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertIsNotNone(tuning.get("avgElapsedBudgetRatio"))
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 7)

    def test_runtime_tuning_can_expand_when_elapsed_budget_ratio_is_cool(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        for _ in range(12):
            payload = {
                "universeScan": {
                    "scanBudgetSec": 3.6,
                    "elapsedSec": 2.1,
                    "batchSize": 7,
                    "attempted": 7,
                    "processed": 6,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        conn.close()

        self.assertGreaterEqual(tuning.get("recommendedBatchSize", 0), 8)

    def test_runtime_tuning_trims_when_recent_processed_ratio_degrades(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        # Older stable throughput.
        for _ in range(12):
            payload = {
                "universeScan": {
                    "scanBudgetSec": 3.6,
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))

        # Recent runs lose processed breadth before hard timeout pressure spikes.
        for _ in range(8):
            payload = {
                "universeScan": {
                    "scanBudgetSec": 3.6,
                    "batchSize": 8,
                    "attempted": 7,
                    "processed": 4,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 1, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=30)
        conn.close()

        self.assertIsNotNone(tuning.get("recentProcessedRatio"))
        self.assertLess(tuning.get("processedRatioTrend", 0.0), -0.10)
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 7)

    def test_runtime_tuning_flags_symbol_rotation_soft_stress_from_recent_coverage_drop(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Older runs have broad symbol coverage.
        for i in range(12):
            ts = f"2026-02-16T09:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t in ("JPM", "XOM", "UNH", "AAPL", "MSFT", "NVDA", "URI", "PWR", "GDX"):
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.3, 0, "sample:SPX"),
                )

        # Recent runs collapse to a repetitive subset (coverage trend down).
        for i in range(8):
            ts = f"2026-02-16T13:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t in ("JPM", "XOM", "AAPL"):
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.3, 0, "sample:SPX"),
                )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=30)
        conn.close()

        self.assertTrue(tuning.get("symbolRotationSoftStress"))
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.44)

    def test_runtime_tuning_tracks_symbol_concentration_and_tightens_when_recently_concentrated(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Older runs are broad enough that single-name concentration stays low.
        for i in range(10):
            ts = f"2026-02-16T09:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t in ("JPM", "XOM", "AAPL", "MSFT", "URI", "PWR", "NVDA", "WMT"):
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.2, 0, "sample:SPX"),
                )

        # Recent runs heavily repeat one ticker.
        for i in range(8):
            ts = f"2026-02-16T13:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                    "batchSize": 10,
                    "attempted": 9,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 4, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for t in ("JPM", "JPM", "JPM", "AAPL", "MSFT", "URI"):
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.2, 0, "sample:SPX"),
                )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=28)
        conn.close()

        self.assertIn("recentSymbolConcentration", tuning)
        self.assertIsNotNone(tuning.get("recentSymbolConcentration"))
        self.assertGreaterEqual(tuning.get("recentSymbolConcentration", 0.0), 0.18)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.45)

    def test_runtime_tuning_bucket_symbol_coverage_biases_under_rotated_bucket(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Keep attempts balanced by bucket, but intentionally under-rotate SPX symbols.
        for i in range(18):
            ts = f"2026-02-16T10:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            # SPX repeats same two names; NDX/R3K rotate across wider symbol sets.
            spx = ("JPM", "XOM")
            ndx_pool = ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META")
            r3k_pool = ("URI", "PWR", "GDX", "GDXJ", "SIL", "NEM")
            ndx = (ndx_pool[i % len(ndx_pool)], ndx_pool[(i + 1) % len(ndx_pool)], ndx_pool[(i + 2) % len(ndx_pool)])
            r3k = (r3k_pool[i % len(r3k_pool)], r3k_pool[(i + 1) % len(r3k_pool)])
            for t in spx + ndx + r3k:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.2, 0, "sample:SPX"),
                )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=24)
        conn.close()

        self.assertIn("bucketSymbolCoverage", tuning)
        self.assertIn("recentBucketSymbolCoverage", tuning)
        self.assertGreater(tuning["recentBucketSymbolCoverage"]["NDX"], tuning["recentBucketSymbolCoverage"]["SPX"])
        self.assertGreaterEqual(tuning["coverageBias"].get("SPX"), 1)


    def test_runtime_tuning_uses_stronger_bias_for_severe_recent_bucket_underrotation(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(20):
            ts = f"2026-02-16T11:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            # Recent NDX history repeats very few names (severe under-rotation).
            if i >= 8:
                ndx = ("AAPL", "MSFT", "NVDA")
            else:
                ndx_pool = ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "AVGO")
                ndx = (ndx_pool[i % len(ndx_pool)], ndx_pool[(i + 1) % len(ndx_pool)], ndx_pool[(i + 2) % len(ndx_pool)])
            spx_pool = ("JPM", "XOM", "UNH", "JNJ", "LLY", "HD", "PG")
            r3k_pool = ("URI", "PWR", "GDX", "GDXJ", "SIL", "NEM")
            spx = (spx_pool[i % len(spx_pool)], spx_pool[(i + 1) % len(spx_pool)], spx_pool[(i + 2) % len(spx_pool)])
            r3k = (r3k_pool[i % len(r3k_pool)], r3k_pool[(i + 1) % len(r3k_pool)])
            for t in spx:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.2, 0, "sample:SPX"),
                )
            for t in ndx:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.2, 0, "sample:NDX"),
                )
            for t in r3k:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, t, 0.2, 0, "sample:R3K"),
                )
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=24)
        conn.close()

        self.assertIn("recentBucketSymbolCoverage", tuning)
        self.assertLess(tuning["recentBucketSymbolCoverage"].get("NDX", 1.0), 0.25)
        self.assertEqual(tuning["coverageBias"].get("NDX"), 2)

    def test_runtime_tuning_avoids_strong_underrotation_bias_when_recent_timeouts_hot(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(12):
            ts = f"2026-02-16T12:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                    "batchSize": 9,
                    "attempted": 7,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 1, "R3K": 1},
                    "timedOut": True if i < 8 else False,
                    "budgetHit": True if i < 8 else False,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            ndx = ("AAPL", "MSFT") if i < 8 else ("AAPL", "MSFT", "NVDA")
            spx_pool = ("JPM", "XOM", "UNH", "JNJ", "LLY", "HD", "PG")
            r3k_pool = ("URI", "PWR", "GDX", "GDXJ", "SIL", "NEM")
            spx = (spx_pool[i % len(spx_pool)], spx_pool[(i + 1) % len(spx_pool)], spx_pool[(i + 2) % len(spx_pool)])
            r3k = (r3k_pool[i % len(r3k_pool)], r3k_pool[(i + 1) % len(r3k_pool)])
            for t in spx:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.2, 0, "sample:SPX"))
            for t in ndx:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.2, 0, "sample:NDX"))
            for t in r3k:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.2, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        conn.close()

        self.assertGreater(tuning.get("recentTimeoutRate", 0.0), 0.5)
        self.assertLessEqual(tuning.get("coverageBias", {}).get("NDX", 0), 1)

    def test_bucket_coverage_imbalance_tightens_share_guardrail(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(12):
            ts = f"2026-02-15T12:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            # SPX/NDX rotate broadly; R3K remains narrow to force imbalance.
            for t in ("JPM", "XOM", "UNH"):
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:SPX"))
            for t in ("AAPL", "MSFT", "NVDA"):
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:NDX"))
            for t in ("GDX", "GDX"):
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:R3K"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        conn.close()

        self.assertIn("recentBucketCoverageImbalance", tuning)
        self.assertGreaterEqual(tuning.get("recentBucketCoverageImbalance") or 0, 0.12)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.46)


    def test_runtime_tuning_recent_fallback_sets_history_quality_factor_and_conservative_batch(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, payload_json TEXT)")

        original_budget = hr.UNIVERSE_SCAN_TIME_BUDGET_SEC
        try:
            hr.UNIVERSE_SCAN_TIME_BUDGET_SEC = 3.6
            for _ in range(12):
                payload = {
                    "universeScan": {
                        "scanBudgetSec": 2.2,
                        "batchSize": 8,
                        "attempted": 6,
                        "processed": 5,
                        "bucketAttempts": {"SPX": 2, "NDX": 2, "R3K": 2},
                        "bucketHits": {"SPX": 1, "NDX": 1, "R3K": 1},
                        "timedOut": False,
                        "budgetHit": False,
                    }
                }
                cur.execute("INSERT INTO heartbeat_runs (payload_json) VALUES (?)", (json.dumps(payload),))
            conn.commit()

            tuning = hr.load_universe_runtime_tuning(conn, lookback=20)
        finally:
            hr.UNIVERSE_SCAN_TIME_BUDGET_SEC = original_budget
            conn.close()

        self.assertEqual(tuning.get("budgetMatchMode"), "recent-fallback")
        self.assertLessEqual(tuning.get("runtimeHistoryQualityFactor", 1.0), 0.90)
        self.assertLessEqual(tuning.get("recommendedBatchSize", 99), 6)

    def test_apply_confidence_calibration_uses_runtime_history_quality_guard(self):
        rows = []
        for i in range(80):
            rows.append({
                "confidence": 64 if i % 3 else 68,
                "trigger_count": 2 if i % 4 else 0,
                "critical": 1 if i % 10 == 0 else 0,
                "should_alert": 1 if i % 3 == 0 else 0,
            })

        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        self.assertIsNotNone(cal)
        cal["recentRuntimeTuningMeta"] = {
            "runtimeHistoryQualityFactor": 0.84,
            "budgetMatchMode": "recent-fallback",
            "budgetMatchRatio": 0.22,
            "sampleRuns": 12,
        }

        _, meta = hr.apply_confidence_calibration(66, cal, rows=rows)
        self.assertLess(meta.get("runtimeHistoryQualityGuardFactor", 1.0), 1.0)
        self.assertEqual(meta.get("runtimeHistoryQualityGuardMeta", {}).get("status"), "ok")


class CalibrationDriftTests(unittest.TestCase):
    def test_strict_recent_trend_factor_damps_when_strict_share_drops(self):
        rows = []
        for i in range(220):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 0,
            })
        for i in range(80):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i % 10 == 0 else 0,
                "critical": 0,
                "should_alert": 1,
            })

        factor, meta = hr.confidence_strict_recent_trend_factor(rows, raw_conf=67)
        self.assertLess(factor, 0.9)
        self.assertEqual(meta.get("status"), "ok")

    def test_high_confidence_strict_horizon_drift_factor_damps_when_recent_follow_through_weakens(self):
        rows = []
        # Baseline regime with stronger strict horizon follow-through.
        for i in range(200):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i % 3 == 0 else 0,
                "critical": 0,
                "should_alert": 1,
            })
        # Recent regime weakens materially at the same confidence band.
        for i in range(100):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i % 12 == 0 else 0,
                "critical": 0,
                "should_alert": 1,
            })

        factor, meta = hr.high_confidence_strict_horizon_drift_factor(rows, recent_window=90)
        self.assertLess(factor, 0.95)
        self.assertEqual(meta.get("status"), "ok")

    def test_strict_evidence_factor_damps_alert_only_dominated_history(self):
        rows = []
        for i in range(200):
            rows.append({
                "confidence": 64,
                "trigger_count": 1 if i < 25 and i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i >= 25 else 0,
            })

        factor, meta = hr.strict_evidence_factor_from_rows(rows)
        self.assertLess(factor, 0.7)
        self.assertEqual(meta.get("status"), "ok")
        self.assertLess(meta.get("mixStrictSignalShare", 1.0), 0.30)

    def test_apply_calibration_reports_strict_evidence_metadata(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.04,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.51,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
        }
        rows = []
        for i in range(180):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i < 35 and i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i >= 35 else 0,
            })

        adjusted, meta = hr.apply_confidence_calibration(67, cal, rows)
        self.assertIn("strictEvidenceFactor", meta)
        self.assertIn("strictEvidenceMeta", meta)
        self.assertLess(meta.get("strictEvidenceFactor", 1.0), 0.8)
        self.assertLessEqual(adjusted, 67)

    def test_apply_calibration_damps_empirical_blend_when_strict_evidence_is_thin(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.04,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.51,
            "r2": 0.72,
            "lift": 0.14,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
            "globalStrictEvidenceFactor": 0.45,
        }
        rows = []
        for i in range(180):
            rows.append({
                "confidence": 67,
                "trigger_count": 1 if i < 20 and i % 2 == 0 else 0,
                "critical": 0,
                "should_alert": 1 if i >= 20 else 0,
            })

        adjusted_low, _ = hr.apply_confidence_calibration(67, cal, rows)
        cal_hi = dict(cal)
        cal_hi["globalStrictEvidenceFactor"] = 1.0
        adjusted_hi, _ = hr.apply_confidence_calibration(67, cal_hi, rows)
        self.assertLessEqual(adjusted_low, adjusted_hi)


class UniverseCoverageRecoveryTests(unittest.TestCase):
    def test_runtime_tuning_adds_extra_slot_when_rotation_stale_but_budget_healthy(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        spx = list(hr.UNIVERSE_BUCKETS["SPX"].keys())[:12]
        ndx = list(hr.UNIVERSE_BUCKETS["NDX"].keys())[:12]
        r3k = list(hr.UNIVERSE_BUCKETS["R3K"].keys())[:11]

        for i in range(14):
            ts = f"2026-02-16T14:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            # Healthy runtime with moderate (not severe) symbol coverage so recovery logic can add one slot.
            spx_run = (spx[i % len(spx)], spx[(i + 1) % len(spx)], spx[(i + 2) % len(spx)])
            ndx_run = (ndx[i % len(ndx)], ndx[(i + 1) % len(ndx)], ndx[(i + 2) % len(ndx)])
            r3k_run = (r3k[i % len(r3k)], r3k[(i + 1) % len(r3k)])
            for t in spx_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:SPX"))
            for t in ndx_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:NDX"))
            for t in r3k_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:R3K"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=14)
        conn.close()

        self.assertGreaterEqual(tuning.get("recommendedBatchSize", 0), 9)
        self.assertLessEqual(tuning.get("timeoutRate", 1.0), 0.12)

    def test_runtime_tuning_skips_coverage_expansion_when_elapsed_ratio_is_hot(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        spx = list(hr.UNIVERSE_BUCKETS["SPX"].keys())[:10]
        ndx = list(hr.UNIVERSE_BUCKETS["NDX"].keys())[:10]
        r3k = list(hr.UNIVERSE_BUCKETS["R3K"].keys())[:10]

        for i in range(12):
            ts = f"2026-02-16T15:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC * 0.93,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            spx_run = (spx[i % len(spx)], spx[(i + 1) % len(spx)], spx[(i + 2) % len(spx)])
            ndx_run = (ndx[i % len(ndx)], ndx[(i + 1) % len(ndx)], ndx[(i + 2) % len(ndx)])
            r3k_run = (r3k[i % len(r3k)], r3k[(i + 1) % len(r3k)])
            for t in spx_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:SPX"))
            for t in ndx_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:NDX"))
            for t in r3k_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:R3K"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        conn.close()

        self.assertLessEqual(tuning.get("recommendedBatchSize", 0), 8)
        self.assertGreaterEqual(tuning.get("avgElapsedBudgetRatio", 0.0), 0.90)

    def test_runtime_tuning_deprioritizes_overrotated_bucket_when_timeout_pressure_rises(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        spx = list(hr.UNIVERSE_BUCKETS["SPX"].keys())
        ndx = list(hr.UNIVERSE_BUCKETS["NDX"].keys())
        r3k = list(hr.UNIVERSE_BUCKETS["R3K"].keys())

        for i in range(12):
            ts = f"2026-02-16T16:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 6,
                    "processed": 5,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 1},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 1},
                    "timedOut": True,
                    "budgetHit": True,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            # SPX over-rotated by attempts and already broadly covered by symbols.
            for t in (spx[i % len(spx)], spx[(i + 1) % len(spx)], spx[(i + 2) % len(spx)]):
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, ndx[i % 3], 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, r3k[i % 3], 0.1, 0, "sample:R3K"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        conn.close()

        self.assertEqual(tuning.get("coverageBias", {}).get("SPX"), -1)

    def test_confidence_loader_scales_recent_fit_metrics_when_strict_signal_thin(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        # Predominantly alert-only history should reduce strict evidence factor.
        for i in range(160):
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (60 + (i % 6), 0, 0, 1 if i >= 20 else 0),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=160)
        conn.close()

        self.assertIsNotNone(cal)
        self.assertLess(cal.get("recentStrictEvidenceFactor", 1.0), 0.8)
        self.assertLess(cal.get("r2", 1.0), 0.4)

    def test_confidence_loader_reports_recent_bin_coverage_factor_for_narrow_window(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        for i in range(170):
            conf = 59 if i % 2 == 0 else 60
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (conf, 1 if i % 3 == 0 else 0, 0, 1 if i % 4 == 0 else 0),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=170)
        conn.close()

        self.assertIsNotNone(cal)
        self.assertIn("recentBinCoverageFactor", cal)
        self.assertIn("recentBinCoverageMeta", cal)
        self.assertLess(cal.get("recentBinCoverageFactor", 1.0), 0.8)

    def test_apply_calibration_uses_loader_recent_bin_coverage_when_rows_missing(self):
        base_cal = {
            "slope": 0.08,
            "intercept": 0.06,
            "samples": 170,
            "effectiveSamples": 135.0,
            "observedRate": 0.52,
            "r2": 0.74,
            "lift": 0.14,
            "recentLift": 0.11,
            "brier": 0.17,
            "recentBrier": 0.18,
            "recentStrictEvidenceFactor": 0.95,
            "globalStrictEvidenceFactor": 0.95,
        }
        narrow_cal = dict(base_cal)
        narrow_cal["recentBinCoverageFactor"] = 0.58

        adj_base, meta_base = hr.apply_confidence_calibration(67, base_cal, rows=[])
        adj_narrow, meta_narrow = hr.apply_confidence_calibration(67, narrow_cal, rows=[])

        self.assertIn("calRecentBinCoverageFactor", meta_narrow)
        self.assertLess(meta_narrow.get("fitFactor", 1.0), meta_base.get("fitFactor", 1.0))
        self.assertLessEqual(adj_narrow, adj_base)

    def test_coverage_expansion_blocked_when_recent_symbol_concentration_high(self):
        ok = hr.coverage_expansion_allowed(
            timeout_rate=0.06,
            broad_coverage_rate=0.82,
            avg_elapsed_ratio=0.70,
            timeout_trend_stressed=False,
            soft_stop_rate=0.40,
            recent_timeout_rate=0.08,
            processed_ratio=0.76,
            recent_effective_breadth=0.72,
            recent_symbol_concentration=0.21,
            symbol_concentration_trend=0.02,
        )
        self.assertFalse(ok)

    def test_apply_calibration_uses_loader_high_confidence_strict_evidence_when_rows_missing(self):
        base_cal = {
            "slope": 0.09,
            "intercept": 0.05,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.52,
            "r2": 0.72,
            "lift": 0.13,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
            "recentStrictEvidenceFactor": 0.95,
            "globalStrictEvidenceFactor": 0.95,
            "recentBinCoverageFactor": 0.95,
        }
        weak_hi_conf = dict(base_cal)
        weak_hi_conf["highConfidenceStrictEvidenceFactor"] = 0.56
        weak_hi_conf["highConfidenceStrictEvidenceMeta"] = {"status": "ok", "highConfidenceRows": 18}

        adj_base, meta_base = hr.apply_confidence_calibration(67, base_cal, rows=[])
        adj_weak, meta_weak = hr.apply_confidence_calibration(67, weak_hi_conf, rows=[])

        self.assertIn("calHighConfidenceStrictEvidenceFactor", meta_weak)
        self.assertEqual(meta_weak.get("status"), "weak-signal")
        self.assertLess(meta_weak.get("fitFactor", 1.0), meta_base.get("fitFactor", 1.0))
        self.assertLessEqual(adj_weak, adj_base)

    def test_apply_calibration_uses_loader_global_bin_coverage_when_rows_missing(self):
        base_cal = {
            "slope": 0.08,
            "intercept": 0.06,
            "samples": 170,
            "effectiveSamples": 135.0,
            "observedRate": 0.52,
            "r2": 0.74,
            "lift": 0.14,
            "recentLift": 0.11,
            "brier": 0.17,
            "recentBrier": 0.18,
            "recentStrictEvidenceFactor": 0.95,
            "globalStrictEvidenceFactor": 0.95,
            "recentBinCoverageFactor": 0.95,
        }
        weak_global_cov = dict(base_cal)
        weak_global_cov["globalBinCoverageFactor"] = 0.72

        adj_base, meta_base = hr.apply_confidence_calibration(67, base_cal, rows=[])
        adj_weak, meta_weak = hr.apply_confidence_calibration(67, weak_global_cov, rows=[])

        self.assertIn("calGlobalBinCoverageFactor", meta_weak)
        self.assertLess(meta_weak.get("fitFactor", 1.0), meta_base.get("fitFactor", 1.0))
        self.assertLessEqual(adj_weak, adj_base)

    def test_apply_calibration_uses_loader_recent_brier_drift_factor_when_rows_missing(self):
        base_cal = {
            "slope": 0.09,
            "intercept": 0.05,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.52,
            "r2": 0.73,
            "lift": 0.13,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.19,
            "recentStrictEvidenceFactor": 0.95,
            "globalStrictEvidenceFactor": 0.95,
            "highConfidenceStrictEvidenceFactor": 0.95,
            "recentBinCoverageFactor": 0.95,
            "globalBinCoverageFactor": 0.95,
        }
        drifted = dict(base_cal)
        drifted["recentBrierDriftFactor"] = 0.80

        adj_base, meta_base = hr.apply_confidence_calibration(67, base_cal, rows=[])
        adj_drifted, meta_drifted = hr.apply_confidence_calibration(67, drifted, rows=[])

        self.assertIn("calRecentBrierDriftFactor", meta_drifted)
        self.assertLess(meta_drifted.get("fitFactor", 1.0), meta_base.get("fitFactor", 1.0))
        self.assertLessEqual(adj_drifted, adj_base)

    def test_runtime_tuning_blocks_expansion_when_recent_bucket_share_concentrates(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        spx = list(hr.UNIVERSE_BUCKETS["SPX"].keys())[:12]
        ndx = list(hr.UNIVERSE_BUCKETS["NDX"].keys())[:12]
        r3k = list(hr.UNIVERSE_BUCKETS["R3K"].keys())[:12]

        for i in range(18):
            ts = f"2026-02-17T18:{i:02d}:00Z"
            # Keep runtime healthy but below the always-expand guardrails so
            # coverage expansion is the main path for a +1 slot.
            full_cov = (i % 4) != 0  # 13/18 runs keep all buckets active (~0.72+)
            bucket_attempts = {"SPX": 5, "NDX": 2, "R3K": 1} if full_cov else {"SPX": 6, "NDX": 2, "R3K": 0}
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 5,
                    "bucketAttempts": bucket_attempts,
                    "bucketHits": bucket_attempts,
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC * 0.76,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            # Maintain decent symbol coverage while keeping bucket concentration elevated.
            spx_run = (spx[i % len(spx)], spx[(i + 1) % len(spx)], spx[(i + 2) % len(spx)], spx[(i + 3) % len(spx)])
            ndx_run = (ndx[i % len(ndx)], ndx[(i + 2) % len(ndx)])
            r3k_run = (r3k[i % len(r3k)], r3k[(i + 2) % len(r3k)])
            for t in spx_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:SPX"))
            for t in ndx_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:NDX"))
            for t in r3k_run:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:R3K"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=18)
        conn.close()

        self.assertLessEqual(tuning.get("recommendedBatchSize", 0), 8)
        self.assertGreaterEqual(tuning.get("recentMaxBucketShareAvg", 0.0), 0.50)

    def test_runtime_tuning_healthy_window_allows_one_step_batch_expansion(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_utc TEXT,
                payload_json TEXT
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE universe_signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_ts_utc TEXT,
                ticker TEXT,
                r1 REAL,
                score REAL,
                bucket TEXT
            )
            """
        )

        for i in range(18):
            ts = f"2026-02-17T{i:02d}:00:00+00:00"
            payload = {
                "universeScan": {
                    "batchSize": 7,
                    "attempted": 7,
                    "processed": 6,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": False,
                    "elapsedSec": 2.3,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                    "sampled": [
                        f"SPX{i % 12}",
                        f"SPX{(i + 1) % 12}",
                        f"NDX{i % 10}",
                        f"NDX{(i + 2) % 10}",
                        f"R3K{i % 14}",
                        f"R3K{(i + 3) % 14}",
                    ],
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "RBLX", 0.1, 0, "sample:R3K"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=18)
        conn.close()

        self.assertGreaterEqual(tuning.get("recommendedBatchSize", 0), 7)

    def test_runtime_tuning_recovery_biases_bucket_with_zero_recent_coverage_when_reliable(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Healthy runtime and low timeout pressure; R3K receives no recent sampled symbols.
        for i in range(18):
            ts = f"2026-02-17T05:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.2,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"SPX{i%6}", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"NDX{i%5}", 0.1, 0, "sample:NDX"))
            # Intentionally omit recent R3K signals to simulate zero recent coverage.

        # Add older R3K sample history so global coverage is non-zero.
        for i in range(6):
            ts = f"2026-02-10T05:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.0,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"R3K{i}", 0.1, 0, "sample:R3K"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=18)
        conn.close()

        self.assertGreaterEqual(tuning.get("coverageBias", {}).get("R3K", 0), 1)

    def test_runtime_tuning_surfaces_expansion_confidence(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(6):
            ts = f"2026-02-18T02:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 7,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "bucketHits": {"SPX": 2, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.2,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=12)
        conn.close()

        self.assertIn("expansionConfidence", tuning)
        self.assertIn("budgetMatchRatio", tuning)
        self.assertLess(tuning.get("expansionConfidence", 1.0), 1.0)

    def test_confidence_loader_reports_recent_high_conf_support_factor(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        for i in range(170):
            conf = 59 if i % 10 else 66
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (conf, 1 if i % 7 == 0 else 0, 0, 1 if i % 5 == 0 else 0),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=170)
        conn.close()

        self.assertIsNotNone(cal)
        self.assertIn("recentHighConfidenceSupport", cal)
        self.assertIn("recentHighConfidenceSupportFactor", cal)
        self.assertLess(cal.get("recentHighConfidenceSupportFactor", 1.0), 1.0)

    def test_confidence_loader_reports_recent_high_conf_strict_support_factor(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE heartbeat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                confidence INTEGER,
                trigger_count INTEGER,
                critical INTEGER,
                should_alert INTEGER
            )
            """
        )

        for i in range(180):
            conf = 66 if i % 4 == 0 else 58
            # High-confidence rows are mostly alert-only, with sparse strict evidence.
            trig = 1 if (conf >= 64 and i % 24 == 0) else 0
            crit = 0
            should_alert = 1 if conf >= 64 else 0
            cur.execute(
                "INSERT INTO heartbeat_runs (confidence, trigger_count, critical, should_alert) VALUES (?, ?, ?, ?)",
                (conf, trig, crit, should_alert),
            )
        conn.commit()

        cal, _ = hr.load_confidence_calibration(conn, lookback=180)
        conn.close()

        self.assertIsNotNone(cal)
        self.assertIn("recentHighConfidenceStrictSupport", cal)
        self.assertIn("recentHighConfidenceStrictSupportFactor", cal)
        self.assertLess(cal.get("recentHighConfidenceStrictSupportFactor", 1.0), cal.get("recentHighConfidenceSupportFactor", 1.0))

    def test_runtime_tuning_surfaces_expansion_runtime_factor(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        for i in range(12):
            ts = f"2026-02-19T02:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 4, "NDX": 3, "R3K": 1},
                    "bucketHits": {"SPX": 4, "NDX": 2, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 3.2,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            # Concentrate repeated names to force runtime expansion damping.
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "JPM", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "AAPL", 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, "URI", 0.1, 0, "sample:R3K"))
        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=18)
        conn.close()

        self.assertIn("expansionRuntimeFactor", tuning)
        self.assertLess(tuning.get("expansionRuntimeFactor", 1.0), 1.0)

    def test_runtime_tuning_healthy_recent_headroom_boosts_expansion_confidence(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        # Baseline history has decent but not perfect coverage confidence.
        for i in range(18):
            ts = f"2026-02-20T01:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": False,
                    "elapsedSec": 2.7,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"SPX{i%6}", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"NDX{i%6}", 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"R3K{i%6}", 0.1, 0, "sample:R3K"))

        # Most recent window: calm runtime with solid throughput and breadth.
        for i in range(10):
            ts = f"2026-02-20T02:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 9,
                    "attempted": 9,
                    "processed": 8,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 3},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "softBudgetStop": False,
                    "elapsedSec": 2.4,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"SPXH{i}", 0.1, 0, "sample:SPX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"NDXH{i}", 0.1, 0, "sample:NDX"))
            cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, f"R3KH{i}", 0.1, 0, "sample:R3K"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=36)
        conn.close()

        self.assertLessEqual(tuning.get("recentTimeoutRate", 1.0), 0.04)
        self.assertGreaterEqual(tuning.get("expansionRuntimeFactor", 0), 0.70)


class IncrementalHeartbeatTuningTests(unittest.TestCase):
    def test_apply_confidence_calibration_uses_high_conf_strict_share_factor(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.05,
            "samples": 180,
            "effectiveSamples": 140.0,
            "observedRate": 0.52,
            "r2": 0.72,
            "lift": 0.12,
            "recentLift": 0.09,
            "brier": 0.18,
            "recentBrier": 0.19,
            "recentHighConfidenceStrictShareFactor": 0.57,
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertEqual(meta.get("calRecentHighConfidenceStrictShareFactor"), 0.57)
        self.assertLessEqual(adjusted, 68)

    def test_apply_confidence_calibration_uses_recent_window_high_conf_factors(self):
        cal = {
            "slope": 0.10,
            "intercept": 0.05,
            "samples": 190,
            "effectiveSamples": 150.0,
            "observedRate": 0.53,
            "r2": 0.74,
            "lift": 0.13,
            "recentLift": 0.10,
            "brier": 0.18,
            "recentBrier": 0.18,
            "recentWindowHighConfidenceSupportFactor": 0.62,
            "recentWindowHighConfidenceStrictShareFactor": 0.59,
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertEqual(meta.get("status"), "weak-signal")
        self.assertEqual(meta.get("calRecentWindowHighConfidenceSupportFactor"), 0.62)
        self.assertEqual(meta.get("calRecentWindowHighConfidenceStrictShareFactor"), 0.59)
        self.assertLessEqual(adjusted, 68)

    def test_runtime_tuning_coverage_recovery_uses_higher_floor_when_global_coverage_lags(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute(
            "CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)"
        )

        # Healthy runtime with low timeouts, but symbol rotation coverage remains low.
        # Use stable repeated sampled names to keep global coverage under the recovery threshold.
        repeated = [
            {"ticker": "JPM", "bucket": "SPX", "r1": 0.4, "score": 1},
            {"ticker": "XOM", "bucket": "SPX", "r1": 0.2, "score": 0},
            {"ticker": "AAPL", "bucket": "NDX", "r1": 0.3, "score": 1},
            {"ticker": "NVDA", "bucket": "NDX", "r1": 0.5, "score": 1},
            {"ticker": "URI", "bucket": "R3K", "r1": -0.1, "score": 0},
            {"ticker": "GDX", "bucket": "R3K", "r1": -0.2, "score": -1},
        ]
        for i in range(18):
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.1,
                    "scanBudgetSec": 3.6,
                },
                "universeSampled": repeated,
            }
            ts = f"2026-02-18T0{i//6}:{i%60:02d}:00Z"
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for row in repeated:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, row["ticker"], row["r1"], row["score"], f"sample:{row['bucket']}"),
                )

        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=18)
        self.assertLess(tuning.get("symbolCoverageRate", 1.0), 0.78)
        self.assertGreaterEqual(tuning.get("recommendedBatchSize", 0), 8)
        conn.close()

    def test_runtime_tuning_coverage_recovery_mode_limits_deepen_and_share(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute(
            "CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)"
        )

        # Healthy runtime, but symbol rotation stalls in recent slice (same few names repeated).
        for i in range(18):
            sampled = [
                {"ticker": "JPM", "bucket": "SPX", "r1": 0.4, "score": 1},
                {"ticker": "XOM", "bucket": "SPX", "r1": 0.2, "score": 0},
                {"ticker": "AAPL", "bucket": "NDX", "r1": 0.3, "score": 1},
                {"ticker": "NVDA", "bucket": "NDX", "r1": 0.5, "score": 1},
                {"ticker": "URI", "bucket": "R3K", "r1": -0.1, "score": 0},
                {"ticker": "GDX", "bucket": "R3K", "r1": -0.2, "score": -1},
            ]
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 1},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.2,
                    "scanBudgetSec": 3.6,
                },
                "universeSampled": sampled,
            }
            cur.execute(
                "INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)",
                (f"2026-02-18T0{i//6}:{i%60:02d}:00Z", json.dumps(payload)),
            )
            for row in sampled:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (f"2026-02-18T0{i//6}:{i%60:02d}:00Z", row["ticker"], row["r1"], row["score"], f"sample:{row['bucket']}"),
                )

        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=18)
        self.assertLessEqual(tuning.get("deepenCap", 99), hr.UNIVERSE_DAILY_DEEPEN_LIMIT - 1)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.45)
        self.assertGreaterEqual(tuning.get("recommendedBatchSize", 0), 7)
        conn.close()

    def test_runtime_tuning_healthy_low_timeout_recovery_can_open_nine_slot_floor(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute(
            "CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)"
        )

        # Very healthy runtime profile with low timeout pressure and improving diversity,
        # while total symbol coverage remains lagging.
        seq = [
            ["JPM", "XOM", "AAPL", "NVDA", "URI", "GDX"],
            ["BAC", "CVX", "MSFT", "AMD", "TT", "SIL"],
            ["UNH", "PG", "META", "ORCL", "PWR", "PAAS"],
            ["HD", "PEP", "AVGO", "CRM", "JBL", "WPM"],
        ]
        for i in range(18):
            tickers = seq[i % len(seq)]
            sampled = [
                {"ticker": tickers[0], "bucket": "SPX", "r1": 0.4, "score": 1},
                {"ticker": tickers[1], "bucket": "SPX", "r1": 0.2, "score": 0},
                {"ticker": tickers[2], "bucket": "NDX", "r1": 0.3, "score": 1},
                {"ticker": tickers[3], "bucket": "NDX", "r1": 0.5, "score": 1},
                {"ticker": tickers[4], "bucket": "R3K", "r1": -0.1, "score": 0},
                {"ticker": tickers[5], "bucket": "R3K", "r1": -0.2, "score": -1},
            ]
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "bucketHits": {"SPX": 3, "NDX": 3, "R3K": 2},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.0,
                    "scanBudgetSec": 3.6,
                },
                "universeSampled": sampled,
            }
            ts = f"2026-02-19T0{i//6}:{i%60:02d}:00Z"
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))
            for row in sampled:
                cur.execute(
                    "INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)",
                    (ts, row["ticker"], row["r1"], row["score"], f"sample:{row['bucket']}"),
                )

        conn.commit()

        tuning = hr.load_universe_runtime_tuning(conn, lookback=18)
        self.assertLess(tuning.get("timeoutRate", 1.0), 0.08)
        self.assertLess(tuning.get("symbolCoverageRate", 1.0), 0.72)
        self.assertGreaterEqual(tuning.get("recommendedBatchSize", 0), 9)
        self.assertLessEqual(tuning.get("recommendedBucketMaxShare", 1.0), 0.44)
        conn.close()

    def test_recent_runtime_tuning_quality_factor_surfaces_max_bucket_share_and_damps_under_recent_concentration(self):
        rows = []
        for _ in range(60):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.73,
                    "recentTimeoutRate": 0.08,
                    "broadCoverageRate": 0.78,
                    "recentSymbolCoverageRate": 0.76,
                    "recentSymbolDiversityRatio": 0.83,
                    "recentSymbolConcentration": 0.14,
                    "recentProcessedRatio": 0.76,
                    "recentBucketCoverageImbalance": 0.22,
                    "recentMaxBucketShareAvg": 0.48,
                },
            })
        for _ in range(18):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.63,
                    "recentTimeoutRate": 0.17,
                    "broadCoverageRate": 0.63,
                    "recentSymbolCoverageRate": 0.67,
                    "recentSymbolDiversityRatio": 0.72,
                    "recentSymbolConcentration": 0.24,
                    "recentProcessedRatio": 0.61,
                    "recentBucketCoverageImbalance": 0.31,
                    "recentMaxBucketShareAvg": 0.61,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.86)
        self.assertEqual(meta.get("status"), "ok")
        self.assertGreater(meta.get("recentSliceMaxBucketShare", 0.0), 0.55)

    def test_recent_runtime_tuning_quality_factor_exposes_concentration_pressure_meta(self):
        rows = []
        for _ in range(14):
            rows.append({
                "confidence": 64,
                "trigger_count": 1,
                "critical": 0,
                "should_alert": 0,
                "universeRuntimeTuning": {
                    "expansionConfidence": 0.66,
                    "recentTimeoutRate": 0.13,
                    "broadCoverageRate": 0.70,
                    "recentSymbolCoverageRate": 0.68,
                    "recentSymbolDiversityRatio": 0.72,
                    "recentSymbolConcentration": 0.22,
                    "recentProcessedRatio": 0.67,
                    "recentAttemptedCoverageRatio": 0.69,
                    "recentBucketCoverageImbalance": 0.28,
                    "recentMaxBucketShareAvg": 0.59,
                },
            })

        factor, meta = hr.recent_runtime_tuning_quality_factor(rows)
        self.assertLess(factor, 0.98)
        self.assertTrue(meta.get("concentrationPressureActive"))
        self.assertGreater(meta.get("concentrationPressure", 0.0), 0.0)

    def test_apply_calibration_surfaces_runtime_regime_drift_meta(self):
        cal = {
            "slope": 0.09,
            "intercept": 0.05,
            "samples": 170,
            "effectiveSamples": 130.0,
            "observedRate": 0.50,
            "r2": 0.70,
            "lift": 0.12,
            "recentLift": 0.08,
            "brier": 0.19,
            "recentBrier": 0.20,
            "runtimeRegimeDriftFactor": 0.86,
            "runtimeRegimeDriftMeta": {"status": "ok", "pressure": 0.19},
        }
        adjusted, meta = hr.apply_confidence_calibration(68, cal, rows=[])
        self.assertEqual(meta.get("calRuntimeRegimeDriftFactor"), 0.86)
        self.assertEqual(meta.get("calRuntimeRegimeDriftMeta", {}).get("status"), "ok")
        self.assertLessEqual(adjusted, 68)

    def test_runtime_tuning_low_timeout_can_boost_bias_for_underrotated_bucket(self):
        conn = hr.sqlite3.connect(":memory:")
        cur = conn.cursor()
        cur.execute("CREATE TABLE heartbeat_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, payload_json TEXT)")
        cur.execute("CREATE TABLE universe_signals (id INTEGER PRIMARY KEY AUTOINCREMENT, run_ts_utc TEXT, ticker TEXT, r1 REAL, score INTEGER, bucket TEXT)")

        ndx_cycle = ["AAPL", "MSFT", "NVDA", "AMZN"]
        # NDX should appear moderately under-rotated vs other buckets but runtime stays healthy.
        for i in range(18):
            ts = f"2026-02-19T02:{i:02d}:00Z"
            payload = {
                "universeScan": {
                    "batchSize": 8,
                    "attempted": 8,
                    "processed": 7,
                    "bucketAttempts": {"SPX": 3, "NDX": 2, "R3K": 3},
                    "bucketHits": {"SPX": 3, "NDX": 2, "R3K": 3},
                    "timedOut": False,
                    "budgetHit": False,
                    "elapsedSec": 2.2,
                    "scanBudgetSec": hr.UNIVERSE_SCAN_TIME_BUDGET_SEC,
                }
            }
            cur.execute("INSERT INTO heartbeat_runs (ts_utc, payload_json) VALUES (?, ?)", (ts, json.dumps(payload)))

            spx_tickers = ["JPM", "XOM", "UNH"]
            r3k_tickers = ["URI", "GDX", "PAAS"]
            for t in spx_tickers:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:SPX"))
            for t in r3k_tickers:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:R3K"))
            for t in [ndx_cycle[i % len(ndx_cycle)], ndx_cycle[(i + 1) % len(ndx_cycle)]]:
                cur.execute("INSERT INTO universe_signals (run_ts_utc, ticker, r1, score, bucket) VALUES (?, ?, ?, ?, ?)", (ts, t, 0.1, 0, "sample:NDX"))

        conn.commit()
        tuning = hr.load_universe_runtime_tuning(conn, lookback=18)
        conn.close()

        self.assertEqual(tuning.get("timeoutRate"), 0.0)
        self.assertLess(tuning.get("symbolCoverageRate", 1.0), 0.84)
        self.assertGreaterEqual((tuning.get("coverageBias") or {}).get("NDX", 0), 2)


class HeartbeatSignalGovernanceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._old_db_path = hr.DB_PATH
        self._old_backup_db_path = hr.BACKUP_DB_PATH
        self._old_alert_outcome_log_path = hr.ALERT_OUTCOME_LOG_PATH
        self._old_options_session_freeze_path = hr.OPTIONS_SESSION_FREEZE_PATH
        hr.DB_PATH = os.path.join(self._tmp.name, "heartbeat_test.sqlite")
        hr.BACKUP_DB_PATH = ""
        hr.ALERT_OUTCOME_LOG_PATH = os.path.join(self._tmp.name, "alert_outcome_log.csv")
        hr.OPTIONS_SESSION_FREEZE_PATH = os.path.join(self._tmp.name, "options_session_freeze.json")

    def tearDown(self):
        hr.DB_PATH = self._old_db_path
        hr.BACKUP_DB_PATH = self._old_backup_db_path
        hr.ALERT_OUTCOME_LOG_PATH = self._old_alert_outcome_log_path
        hr.OPTIONS_SESSION_FREEZE_PATH = self._old_options_session_freeze_path
        self._tmp.cleanup()

    def test_init_db_creates_signal_event_and_trade_outcome_tables(self):
        conn = hr.init_db()
        conn.close()

        conn = sqlite3.connect(hr.DB_PATH)
        cur = conn.cursor()
        cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
        table_names = {row[0] for row in cur.fetchall()}
        cur.execute("SELECT name FROM sqlite_master WHERE type='index'")
        index_names = {row[0] for row in cur.fetchall()}
        conn.close()

        self.assertIn("signal_events", table_names)
        self.assertIn("trade_outcomes", table_names)
        self.assertIn("idx_signal_events_ts", index_names)
        self.assertIn("idx_trade_outcomes_ts", index_names)

    def test_write_latest_snapshot_returns_error_details_when_path_is_invalid(self):
        old_snapshot_path = hr.LATEST_SNAPSHOT_PATH
        blocker = os.path.join(self._tmp.name, "snapshot-blocker")
        with open(blocker, "w", encoding="utf-8") as f:
            f.write("blocker")
        hr.LATEST_SNAPSHOT_PATH = os.path.join(blocker, "latest_heartbeat.json")
        try:
            ok, err = hr.write_latest_snapshot({"ok": True})
        finally:
            hr.LATEST_SNAPSHOT_PATH = old_snapshot_path
        self.assertFalse(ok)
        self.assertIsInstance(err, str)
        self.assertTrue(err)

    def test_backup_db_returns_error_details_when_backup_path_is_invalid(self):
        old_backup_path = hr.BACKUP_DB_PATH
        blocker = os.path.join(self._tmp.name, "backup-blocker")
        with open(blocker, "w", encoding="utf-8") as f:
            f.write("blocker")
        hr.BACKUP_DB_PATH = os.path.join(blocker, "market_heartbeat.sqlite")
        with open(hr.DB_PATH, "w", encoding="utf-8") as f:
            f.write("db")
        try:
            ok, err = hr.backup_db()
        finally:
            hr.BACKUP_DB_PATH = old_backup_path
        self.assertFalse(ok)
        self.assertIsInstance(err, str)
        self.assertTrue(err)

    def test_build_risk_guardrails_returns_no_trade_on_low_confidence(self):
        rg = hr.build_risk_guardrails(
            should_alert=True,
            critical=False,
            confidence=50,
            trigger_count=3,
            options_state="ON_FREE",
            trigger_family="fib+volume",
            data_error_count=0,
            risk_load={"lookbackHours": 24, "actionableSignals": 0, "symbolActionableSignals": 0},
        )
        self.assertEqual(rg.get("decision"), "NO_TRADE")
        self.assertEqual(rg.get("actionability"), "no_trade")
        self.assertIn("LOW_CONFIDENCE", rg.get("noTradeReasons", []))

    def test_build_risk_guardrails_allows_single_trigger_options_override(self):
        rg = hr.build_risk_guardrails(
            should_alert=True,
            critical=False,
            confidence=62,
            trigger_count=1,
            options_state="ON_FREE",
            trigger_family="options",
            data_error_count=0,
            risk_load={"lookbackHours": 24, "actionableSignals": 0, "symbolActionableSignals": 0},
            recommendation_ready=True,
            single_trigger_options_actionable=True,
        )
        self.assertEqual(rg.get("decision"), "WATCHLIST_ALERT")
        self.assertEqual(rg.get("actionability"), "actionable")
        self.assertEqual(rg.get("decisionReason"), "Single high-quality options trigger passed elevated actionability gate")

    def test_store_signal_event_and_outcome_stub_persists_rows(self):
        now = "2026-02-23T18:00:00+00:00"
        payload = {
            "eventId": "evt-test-001",
            "asOf": now,
            "trafficLight": "Bear",
            "directionBias": "bearish",
            "confidence": 64,
            "triggers": ["SLV below 50% fib (67.90 < 68.20)", "SLV unusual options activity: put volume jump +25000 vs prior scan"],
            "expectedHorizonSessions": 1,
            "invalidationLevel": {"symbol": "SLV", "rule": "close_above", "price": 68.2},
            "triggerFamily": "fib+options",
            "reasonCodes": ["FIB_BREAK_50_DOWN", "OPTIONS_FLOW_ANOMALY"],
            "optionsState": "ON_FREE",
            "optionsMode": "yahoo-chain",
            "optionsFreeScore": 71,
            "signalBucket": "options_enhanced",
            "shouldAlert": True,
            "critical": False,
            "playbookAction": "put_debit_spread",
            "riskGuardrails": {
                "actionability": "actionable",
                "decision": "WATCHLIST_ALERT",
                "decisionReason": "Meets confidence/trigger/risk constraints for human review",
                "constraints": {"humanExecutionOnly": True},
            },
        }

        ok = hr.store_signal_event_and_outcome_stub(payload)
        self.assertTrue(ok)

        conn = sqlite3.connect(hr.DB_PATH)
        cur = conn.cursor()
        cur.execute("SELECT actionability, trade_decision FROM signal_events WHERE event_id = ?", (payload["eventId"],))
        signal_row = cur.fetchone()
        cur.execute("SELECT trade_decision, trade_taken FROM trade_outcomes WHERE event_id = ?", (payload["eventId"],))
        outcome_row = cur.fetchone()
        conn.close()

        self.assertEqual(signal_row, ("actionable", "WATCHLIST_ALERT"))
        self.assertEqual(outcome_row, ("WATCHLIST_ALERT", 0))

    def test_store_signal_event_and_outcome_stub_uses_focus_symbol_when_present(self):
        payload = {
            "eventId": "evt-focus-001",
            "asOf": "2026-02-23T18:00:00+00:00",
            "focusSymbol": "SPY",
            "trafficLight": "Neutral",
            "directionBias": "neutral",
            "confidence": 60,
            "triggers": ["SPY unusual options activity (long-dated): put-side skew (put/call vol skew 1.80) with long-dated volume 70000"],
            "expectedHorizonSessions": 3,
            "invalidationLevel": None,
            "triggerFamily": "options",
            "reasonCodes": ["OPTIONS_FLOW_ANOMALY"],
            "optionsState": "ON_FREE",
            "optionsMode": "cboe-delayed",
            "optionsFreeScore": 88,
            "signalBucket": "options_enhanced",
            "shouldAlert": True,
            "critical": False,
            "playbookAction": "no_trade",
            "riskGuardrails": {
                "actionability": "actionable",
                "decision": "WATCHLIST_ALERT",
                "decisionReason": "Meets confidence/trigger/risk constraints for human review",
                "constraints": {"humanExecutionOnly": True},
            },
        }
        ok = hr.store_signal_event_and_outcome_stub(payload)
        self.assertTrue(ok)
        conn = sqlite3.connect(hr.DB_PATH)
        cur = conn.cursor()
        cur.execute("SELECT symbol FROM signal_events WHERE event_id = ?", (payload["eventId"],))
        signal_symbol = cur.fetchone()
        cur.execute("SELECT symbol FROM trade_outcomes WHERE event_id = ?", (payload["eventId"],))
        outcome_symbol = cur.fetchone()
        conn.close()
        self.assertEqual(signal_symbol, ("SPY",))
        self.assertEqual(outcome_symbol, ("SPY",))

    def test_run_trade_outcome_labeling_updates_metrics_grade_and_structure(self):
        payload = {
            "eventId": "evt-label-001",
            "asOf": "2026-03-03T21:15:00+00:00",
            "focusSymbol": "PFE",
            "trafficLight": "Bull",
            "directionBias": "bullish",
            "confidence": 68,
            "triggers": ["PFE unusual options activity (long-dated): call-side skew with long-dated premium 26000000"],
            "expectedHorizonSessions": 3,
            "invalidationLevel": None,
            "triggerFamily": "options",
            "reasonCodes": ["OPTIONS_FLOW_ANOMALY"],
            "optionsState": "ON_FREE",
            "optionsMode": "cboe-delayed",
            "optionsFreeScore": 89,
            "signalBucket": "options_enhanced",
            "shouldAlert": True,
            "critical": False,
            "playbookAction": "call_debit_spread",
            "riskGuardrails": {
                "actionability": "actionable",
                "decision": "WATCHLIST_ALERT",
                "decisionReason": "Meets confidence/trigger/risk constraints for human review",
                "constraints": {"humanExecutionOnly": True},
            },
        }
        ok = hr.store_signal_event_and_outcome_stub(payload)
        self.assertTrue(ok)

        old_parse_daily = hr.parse_daily
        hr.parse_daily = lambda sym, timeout=3.0: [
            {"date": "2026-03-03", "close": 100.0, "volume": 1.0},
            {"date": "2026-03-04", "close": 104.0, "volume": 1.0},
            {"date": "2026-03-05", "close": 106.0, "volume": 1.0},
            {"date": "2026-03-06", "close": 112.0, "volume": 1.0},
        ]
        try:
            result = hr.run_trade_outcome_labeling(max_rows=10, strict=False, now_utc=datetime(2026, 3, 6, tzinfo=timezone.utc))
        finally:
            hr.parse_daily = old_parse_daily

        self.assertEqual(result.get("status"), "ok")
        self.assertEqual(result.get("updatedRows"), 1)

        conn = sqlite3.connect(hr.DB_PATH)
        cur = conn.cursor()
        cur.execute(
            """
            SELECT horizon_1s_move_pct, horizon_3s_move_pct, directional_hit_1s, directional_hit_3s,
                   opportunity_1s, opportunity_3s, trade_structure, entry_quality, grade
            FROM trade_outcomes
            WHERE event_id = ?
            """,
            (payload["eventId"],),
        )
        row = cur.fetchone()
        conn.close()

        self.assertAlmostEqual(row[0], 4.0, places=4)
        self.assertAlmostEqual(row[1], 12.0, places=4)
        self.assertEqual(row[2], 1)
        self.assertEqual(row[3], 1)
        self.assertEqual(row[4], 1)
        self.assertEqual(row[5], 1)
        self.assertEqual(row[6], "call_debit_spread")
        self.assertEqual(row[7], "medium")
        self.assertEqual(row[8], "A")

    def test_run_trade_outcome_labeling_avoids_same_day_close_lookahead_for_intraday_signals(self):
        payload = {
            "eventId": "evt-label-002",
            "asOf": "2026-03-03T15:00:00+00:00",
            "focusSymbol": "SPY",
            "trafficLight": "Bull",
            "directionBias": "bullish",
            "confidence": 63,
            "triggers": ["SPY unusual options activity (long-dated): call-side skew with long-dated premium 25000000"],
            "expectedHorizonSessions": 3,
            "invalidationLevel": None,
            "triggerFamily": "options",
            "reasonCodes": ["OPTIONS_FLOW_ANOMALY"],
            "optionsState": "ON_FREE",
            "optionsMode": "cboe-delayed",
            "optionsFreeScore": 88,
            "signalBucket": "options_enhanced",
            "shouldAlert": True,
            "critical": False,
            "playbookAction": "call_debit_spread",
            "riskGuardrails": {
                "actionability": "actionable",
                "decision": "WATCHLIST_ALERT",
                "decisionReason": "Meets confidence/trigger/risk constraints for human review",
                "constraints": {"humanExecutionOnly": True},
            },
        }
        ok = hr.store_signal_event_and_outcome_stub(payload)
        self.assertTrue(ok)

        old_parse_daily = hr.parse_daily
        hr.parse_daily = lambda sym, timeout=3.0: [
            {"date": "2026-03-03", "close": 100.0, "volume": 1.0},
            {"date": "2026-03-04", "close": 102.0, "volume": 1.0},
            {"date": "2026-03-05", "close": 103.0, "volume": 1.0},
            {"date": "2026-03-06", "close": 105.0, "volume": 1.0},
            {"date": "2026-03-09", "close": 106.0, "volume": 1.0},
        ]
        try:
            result = hr.run_trade_outcome_labeling(max_rows=10, strict=False, now_utc=datetime(2026, 3, 9, tzinfo=timezone.utc))
        finally:
            hr.parse_daily = old_parse_daily

        self.assertEqual(result.get("status"), "ok")
        conn = sqlite3.connect(hr.DB_PATH)
        cur = conn.cursor()
        cur.execute("SELECT horizon_1s_move_pct, horizon_3s_move_pct FROM trade_outcomes WHERE event_id = ?", (payload["eventId"],))
        row = cur.fetchone()
        conn.close()

        self.assertAlmostEqual(row[0], ((103.0 / 102.0) - 1.0) * 100.0, places=4)
        self.assertAlmostEqual(row[1], ((106.0 / 102.0) - 1.0) * 100.0, places=4)

    def test_strict_calibration_outcome_treats_single_trigger_override_as_strict(self):
        self.assertEqual(
            hr.strict_calibration_outcome(
                {"trigger_count": 0, "critical": 0, "singleTriggerOptionsActionable": True}
            ),
            1.0,
        )

    def test_load_scorecard_summary_actionable_only_filters_non_actionable_rows(self):
        actionable = {
            "eventId": "evt-scorecard-001",
            "asOf": "2026-03-03T22:00:00+00:00",
            "focusSymbol": "IWM",
            "trafficLight": "Bear",
            "directionBias": "bearish",
            "confidence": 69,
            "triggers": ["IWM unusual options activity (long-dated): put-side skew"],
            "expectedHorizonSessions": 3,
            "invalidationLevel": None,
            "triggerFamily": "options",
            "reasonCodes": ["OPTIONS_FLOW_ANOMALY"],
            "optionsState": "ON_FREE",
            "optionsMode": "cboe-delayed",
            "optionsFreeScore": 91,
            "signalBucket": "options_enhanced",
            "shouldAlert": True,
            "critical": False,
            "playbookAction": "put_debit_spread",
            "riskGuardrails": {
                "actionability": "actionable",
                "decision": "WATCHLIST_ALERT",
                "decisionReason": "Meets confidence/trigger/risk constraints for human review",
                "constraints": {"humanExecutionOnly": True},
            },
        }
        watch_only = dict(actionable)
        watch_only["eventId"] = "evt-scorecard-002"
        watch_only["focusSymbol"] = "QQQ"
        watch_only["riskGuardrails"] = {
            "actionability": "no_trade",
            "decision": "NO_TRADE",
            "decisionReason": "RECOMMENDATION_BAR_NOT_CLEARED",
            "constraints": {"humanExecutionOnly": True},
        }
        self.assertTrue(hr.store_signal_event_and_outcome_stub(actionable))
        self.assertTrue(hr.store_signal_event_and_outcome_stub(watch_only))

        conn = sqlite3.connect(hr.DB_PATH)
        cur = conn.cursor()
        cur.execute(
            "UPDATE trade_outcomes SET directional_hit_1s = 1, directional_hit_3s = 0, grade = 'B' WHERE event_id = ?",
            ("evt-scorecard-001",),
        )
        cur.execute(
            "UPDATE trade_outcomes SET directional_hit_1s = 0, directional_hit_3s = 0, grade = 'D' WHERE event_id = ?",
            ("evt-scorecard-002",),
        )
        conn.commit()
        conn.close()

        actionable_only = hr.load_scorecard_summary(
            lookback_days=14,
            actionable_only=True,
            now_utc=datetime(2026, 3, 10, tzinfo=timezone.utc),
        )
        self.assertEqual(actionable_only.get("status"), "ok")
        self.assertTrue(bool(actionable_only.get("actionableOnly")))
        self.assertEqual(int(actionable_only.get("signals") or 0), 1)
        self.assertEqual(int(actionable_only.get("signalsInWindow") or 0), 2)
        self.assertEqual(int(actionable_only.get("actionable") or 0), 1)
        self.assertAlmostEqual(float(actionable_only.get("directionalHitRate1s") or 0.0), 1.0, places=4)
        self.assertEqual((actionable_only.get("gradeCounts") or {}).get("B"), 1)

    def test_derive_options_recommendation_thresholds_tightens_on_weak_actionable_history(self):
        out = hr.derive_options_recommendation_thresholds(
            {
                "status": "ok",
                "actionableOnly": True,
                "labeled1s": 12,
                "labeled3s": 9,
                "directionalHitRate1s": 0.33,
                "directionalHitRate3s": 0.22,
                "gradeCounts": {"A": 1, "B": 2, "C": 2, "D": 7},
            }
        )
        self.assertEqual(out.get("status"), "tightened-hard")
        self.assertGreater(float(out.get("scoreMin") or 0.0), hr.OPTIONS_SINGLE_ACTIONABLE_SCORE_MIN)
        self.assertEqual(out.get("requiredSignificanceTiers"), ["extreme"])

    def test_derive_invalidation_level_uses_generic_directional_reference(self):
        bearish = hr.derive_invalidation_level(
            ["IWM unusual options activity (long-dated): put-side skew"],
            "IWM",
            {"close": 205.0},
            {"symbol": "IWM", "bias": "bearish", "spot": 205.0},
        )
        bullish = hr.derive_invalidation_level(
            ["TSLA unusual options activity (long-dated): call-side skew"],
            "TSLA",
            {"close": 255.0},
            {"symbol": "TSLA", "bias": "bullish", "spot": 255.0},
        )
        self.assertEqual(bearish.get("rule"), "close_above")
        self.assertAlmostEqual(float(bearish.get("price") or 0.0), 208.07, places=2)
        self.assertEqual(bullish.get("rule"), "close_below")
        self.assertAlmostEqual(float(bullish.get("price") or 0.0), 251.17, places=2)

    def test_append_alert_outcome_stub_uses_focus_symbol(self):
        out = {
            "eventId": "evt-focus-002",
            "asOf": "2026-02-23T18:00:00+00:00",
            "focusSymbol": "QQQ",
            "trafficLight": "Neutral",
            "directionBias": "bullish",
            "confidence": 61,
            "triggers": ["QQQ unusual options activity (long-dated): call-side skew (put/call vol skew 0.55) with long-dated volume 80000"],
            "triggerFamily": "options",
            "playbookAction": "no_trade",
            "shouldAlert": True,
        }
        ok = hr.append_alert_outcome_stub(out)
        self.assertTrue(ok)
        with open(hr.ALERT_OUTCOME_LOG_PATH, "r", encoding="utf-8") as f:
            lines = f.read().strip().splitlines()
        self.assertGreaterEqual(len(lines), 2)
        self.assertIn(",QQQ,", lines[1])

    def test_summarize_expiry_flow_splits_long_and_near_dte(self):
        asof = datetime(2026, 2, 20, tzinfo=timezone.utc)
        flow = hr._summarize_expiry_flow(
            [
                {"expiry": "260228", "callVol": 1000, "putVol": 800, "callOI": 2000, "putOI": 1500, "callPremiumNotional": 850000.0, "putPremiumNotional": 920000.0},
                {"expiry": "260620", "callVol": 3000, "putVol": 6000, "callOI": 4000, "putOI": 5000, "callPremiumNotional": 4200000.0, "putPremiumNotional": 11400000.0},
            ],
            asof,
        )
        self.assertEqual((flow.get("nearDte") or {}).get("totalVol"), 1800)
        self.assertEqual((flow.get("longDte") or {}).get("totalVol"), 9000)
        self.assertAlmostEqual(float(flow.get("longPutCallVol")), 2.0, places=2)
        self.assertEqual((flow.get("longDte") or {}).get("totalPremiumNotional"), 15600000.0)
        self.assertAlmostEqual(float(flow.get("longPutCallPremium")), 2.714, places=2)

    def test_compute_options_watch_signal_flags_long_dated_bearish_skew(self):
        summary = {
            "sourceFreshness": "fresh",
            "putCallVol": 1.21,
            "oiSkew": 0.14,
            "expiryFlow": {
                "longDte": {
                    "totalVol": 50000,
                    "callVol": 15000,
                    "putVol": 35000,
                    "totalPremiumNotional": 28500000.0,
                    "callPremiumNotional": 8700000.0,
                    "putPremiumNotional": 19800000.0,
                },
                "longPutCallVol": 2.33,
                "longPutCallPremium": 2.27,
                "longShareVol": 0.42,
                "longSharePremium": 0.55,
            },
            "deltaVsPriorSession": {"longPutVol": 22000, "longCallVol": 7000},
        }
        out = hr._compute_options_watch_signal("IWM", "ON_FREE", summary)
        self.assertEqual(out.get("bias"), "bearish")
        self.assertGreater(float(out.get("score") or 0.0), 20.0)
        self.assertIn("IWM unusual options activity", str(out.get("trigger")))
        self.assertIn("est premium notional", str(out.get("trigger")))
        self.assertGreaterEqual(int(((out.get("directionalEvidence") or {}).get("confidencePct") or 0)), hr.OPTIONS_FLOW_DIRECTION_CONFIDENCE_MIN)
        self.assertIn(out.get("significanceTier"), {"high", "extreme"})

    def test_compute_options_watch_signal_blocks_trigger_when_directional_evidence_is_weak(self):
        summary = {
            "sourceFreshness": "fresh",
            "putCallVol": 0.60,
            "oiSkew": -0.22,
            "expiryFlow": {
                "longDte": {
                    "totalVol": 70000,
                    "callVol": 35000,
                    "putVol": 35000,
                    "totalPremiumNotional": 11200000.0,
                    "callPremiumNotional": 8600000.0,
                    "putPremiumNotional": 2600000.0,
                },
                "longPutCallVol": 1.00,
                "longPutCallPremium": 0.30,
                "longShareVol": 0.24,
                "longSharePremium": 0.10,
            },
            "deltaVsPriorSession": {"longPutVol": 30000, "longCallVol": 2000},
        }
        out = hr._compute_options_watch_signal("XYZ", "ON_FREE", summary)
        self.assertGreater(float(out.get("score") or 0.0), 24.0)
        self.assertIsNone(out.get("trigger"))
        self.assertLess(int(((out.get("directionalEvidence") or {}).get("confidencePct") or 100)), hr.OPTIONS_FLOW_DIRECTION_CONFIDENCE_MIN)

    def test_yahoo_chain_totals_includes_premium_notional(self):
        totals = hr._yahoo_chain_totals(
            [{"volume": 100, "openInterest": 200, "lastPrice": 2.5}],
            [{"volume": 120, "openInterest": 250, "bid": 3.0, "ask": 3.4}],
        )
        self.assertEqual(totals.get("callVol"), 100)
        self.assertEqual(totals.get("putVol"), 120)
        self.assertGreater(float(totals.get("totalPremiumNotional") or 0.0), 60000.0)
        self.assertIsInstance(totals.get("putCallPremium"), float)

    def test_compute_options_watch_signal_allows_offhours_prior_session_stale_data(self):
        summary = {
            "sourceFreshness": "stale",
            "sourceAgeMinutes": 2850,
            "capturedAtUtc": "2026-02-22T18:30:00+00:00",
            "expiryFlow": {
                "longDte": {"totalVol": 72000, "callVol": 19000, "putVol": 53000},
                "longPutCallVol": 2.79,
                "longShareVol": 0.57,
            },
            "deltaVsPriorSession": {"longPutVol": 26000, "longCallVol": 8000},
        }
        out = hr._compute_options_watch_signal("XYZ", "DEGRADED", summary)
        self.assertEqual(out.get("bias"), "bearish")
        self.assertIn("offhoursPriorSession", out.get("reasons") or [])
        self.assertIn("[off-hours prior-session]", str(out.get("trigger")))

    def test_compute_source_freshness_marks_monday_premarket_friday_as_prior_session_grace(self):
        run_ts = hr._parse_dt_utc("2026-02-23T05:01:16+00:00")  # Mon 00:01 ET
        source_asof = hr._parse_dt_utc("2026-02-20T21:00:00+00:00")  # Fri 16:00 ET
        out = hr._compute_source_freshness(source_asof, run_ts)
        self.assertEqual(out.get("status"), "delayed")
        self.assertTrue(out.get("priorSessionGrace"))

    def test_compute_options_watch_signal_uses_no_penalty_for_prior_session_grace(self):
        base = {
            "sourceFreshness": "stale",
            "sourceAgeMinutes": 3361,
            "capturedAtUtc": "2026-02-23T05:01:16+00:00",
            "expiryFlow": {
                "longDte": {
                    "totalVol": 31201,
                    "callVol": 10171,
                    "putVol": 21030,
                    "totalPremiumNotional": 291900889.0,
                    "callPremiumNotional": 95136772.0,
                    "putPremiumNotional": 196764117.0,
                },
                "longPutCallVol": 2.067944936086529,
                "longPutCallPremium": 2.0683232579091204,
                "longShareVol": 0.31,
                "longSharePremium": 0.34,
            },
            "deltaVsPriorSession": {"longPutVol": 18000, "longCallVol": 4000},
        }
        penalized = hr._compute_options_watch_signal("COIN", "DEGRADED", base)
        relaxed = hr._compute_options_watch_signal("COIN", "DEGRADED", {**base, "priorSessionGrace": True})
        self.assertIn("offhoursPriorSession", penalized.get("reasons") or [])
        self.assertIn("offhoursPriorSessionNoPenalty", relaxed.get("reasons") or [])
        self.assertGreater(float(relaxed.get("score") or 0.0), float(penalized.get("score") or 0.0))

    def test_compute_options_watch_signal_allows_premium_gate_when_volume_is_below_min(self):
        old_vol_min = hr.OPTIONS_FLOW_LONG_TOTAL_VOL_MIN
        old_prem_gate = hr.OPTIONS_FLOW_LONG_PREMIUM_TRIGGER_MIN
        old_score_min = hr.OPTIONS_FLOW_TRIGGER_SCORE_MIN
        old_dir_min = hr.OPTIONS_FLOW_DIRECTION_CONFIDENCE_MIN
        try:
            hr.OPTIONS_FLOW_LONG_TOTAL_VOL_MIN = 30000
            hr.OPTIONS_FLOW_LONG_PREMIUM_TRIGGER_MIN = 25_000_000
            hr.OPTIONS_FLOW_TRIGGER_SCORE_MIN = 24.0
            hr.OPTIONS_FLOW_DIRECTION_CONFIDENCE_MIN = 54
            out = hr._compute_options_watch_signal(
                "ADBE",
                "ON_FREE",
                {
                    "sourceFreshness": "fresh",
                    "capturedAtUtc": "2026-02-23T18:00:00+00:00",
                    "expiryFlow": {
                        "longDte": {
                            "totalVol": 10032,
                            "callVol": 6800,
                            "putVol": 3232,
                            "totalPremiumNotional": 47_370_000.0,
                            "callPremiumNotional": 38_500_000.0,
                            "putPremiumNotional": 8_870_000.0,
                        },
                        "longPutCallVol": 0.48,
                        "longPutCallPremium": 0.24,
                    },
                    "deltaVsPriorSession": {
                        "longCallVol": 20000,
                        "longPutVol": 1500,
                        "longCallPremiumNotional": 9_000_000.0,
                        "longPutPremiumNotional": 900_000.0,
                    },
                },
            )
        finally:
            hr.OPTIONS_FLOW_LONG_TOTAL_VOL_MIN = old_vol_min
            hr.OPTIONS_FLOW_LONG_PREMIUM_TRIGGER_MIN = old_prem_gate
            hr.OPTIONS_FLOW_TRIGGER_SCORE_MIN = old_score_min
            hr.OPTIONS_FLOW_DIRECTION_CONFIDENCE_MIN = old_dir_min

        self.assertTrue(bool(out.get("trigger")))
        self.assertTrue(bool(out.get("longFlowGatePass")))
        self.assertFalse(bool(out.get("longFlowGateVolumePass")))
        self.assertTrue(bool(out.get("longFlowGatePremiumPass")))

    def test_strict_data_issues_allows_offhours_prior_session_when_market_closed(self):
        old_symbols = hr.STRICT_REQUIRED_SYMBOLS
        old_required_bars = hr.STRICT_REQUIRED_HIST_BARS
        try:
            hr.STRICT_REQUIRED_SYMBOLS = ("SLV",)
            hr.STRICT_REQUIRED_HIST_BARS = 3
            issues = hr.strict_data_issues(
                quotes={"SLV": {"close": 75.0}},
                hist={"SLV": [{"date": "2026-02-19", "close": 74.9}, {"date": "2026-02-20", "close": 75.1}, {"date": "2026-02-21", "close": 75.0}]},
                data_errors=[],
                options_state="DEGRADED",
                options_mode="cboe-delayed",
                options_summary={
                    "sourceFreshness": "stale",
                    "sourceAgeMinutes": 2900,
                    "capturedAtUtc": "2026-02-22T18:30:00+00:00",
                    "totalVol": 225000,
                    "putCallVol": 1.32,
                },
            )
        finally:
            hr.STRICT_REQUIRED_SYMBOLS = old_symbols
            hr.STRICT_REQUIRED_HIST_BARS = old_required_bars
        self.assertNotIn("OPTIONS_STATE_NOT_ON_FREE:DEGRADED", issues)

    def test_collect_options_universe_caps_deep_fallback_tiers(self):
        old_cboe = hr.fetch_cboe_options_summary
        old_nasdaq = hr.fetch_nasdaq_options_summary
        old_yahoo = hr.fetch_yahoo_options_summary
        old_latest = hr.latest_options_flow_snapshot
        old_store = hr.store_options_flow_snapshot
        old_nasdaq_limit = hr.OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT
        old_yahoo_limit = hr.OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT
        old_rotation_mode = hr.OPTIONS_SOURCE_ROTATION_MODE
        old_progress_path = hr.HEARTBEAT_PROGRESS_PATH
        try:
            hr.fetch_cboe_options_summary = lambda _symbol: None
            hr.fetch_nasdaq_options_summary = lambda _symbol: {
                "source": "nasdaq-chain",
                "symbol": _symbol,
                "chainCompleteness": 1.0,
                "callVol": 28000,
                "putVol": 21000,
                "callOI": 82000,
                "putOI": 76000,
                "putCallVol": 0.75,
                "oiSkew": -0.04,
                "totalVol": 49000,
                "totalOI": 158000,
                "atmIvTermSlope": None,
                "expiriesRequested": 1,
                "expiriesAnalyzed": 1,
                "expiryRows": [{"expiry": "260620", "callVol": 28000, "putVol": 21000, "callOI": 82000, "putOI": 76000}],
                "cache": {"used": False, "stale": False, "ageSec": 0},
                "sourceAsOfRaw": "Fri 04:00PM EST",
                "sourceAsOfUtc": "2026-02-20T21:00:00+00:00",
            }
            hr.fetch_yahoo_options_summary = lambda _symbol, max_expiries=4: None
            hr.latest_options_flow_snapshot = lambda _symbol: None
            hr.store_options_flow_snapshot = lambda symbol, source, summary: True
            hr.OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT = 1
            hr.OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT = 0
            hr.OPTIONS_SOURCE_ROTATION_MODE = "cboe_first"
            with tempfile.TemporaryDirectory() as td:
                hr.HEARTBEAT_PROGRESS_PATH = os.path.join(td, "heartbeat_progress.json")
                out = hr.collect_options_universe(["AAA", "BBB"], datetime(2026, 2, 22, 18, 30, tzinfo=timezone.utc))
        finally:
            hr.fetch_cboe_options_summary = old_cboe
            hr.fetch_nasdaq_options_summary = old_nasdaq
            hr.fetch_yahoo_options_summary = old_yahoo
            hr.latest_options_flow_snapshot = old_latest
            hr.store_options_flow_snapshot = old_store
            hr.OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT = old_nasdaq_limit
            hr.OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT = old_yahoo_limit
            hr.OPTIONS_SOURCE_ROTATION_MODE = old_rotation_mode
            hr.HEARTBEAT_PROGRESS_PATH = old_progress_path

        stats = out.get("scanStats") or {}
        self.assertEqual(int(stats.get("symbolsScanned") or 0), 2)
        self.assertEqual(int(stats.get("nasdaqHits") or 0), 1)
        self.assertEqual(int(stats.get("nasdaqSkippedByLimit") or 0), 1)
        self.assertEqual(int(stats.get("yahooSkippedByLimit") or 0), 1)
        self.assertEqual(int(stats.get("noData") or 0), 1)
        by_symbol = out.get("bySymbol") or {}
        self.assertIn("BBB", by_symbol)
        skipped = (by_symbol.get("BBB") or {}).get("sourcesSkipped") or []
        self.assertIn("nasdaq-chain(limit)", skipped)

    def test_collect_options_universe_skips_yahoo_when_disabled(self):
        old_cboe = hr.fetch_cboe_options_summary
        old_nasdaq = hr.fetch_nasdaq_options_summary
        old_yahoo = hr.fetch_yahoo_options_summary
        old_latest = hr.latest_options_flow_snapshot
        old_store = hr.store_options_flow_snapshot
        old_nasdaq_limit = hr.OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT
        old_yahoo_limit = hr.OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT
        old_rotation_mode = hr.OPTIONS_SOURCE_ROTATION_MODE
        old_yahoo_enabled = hr.YAHOO_NETWORK_ENABLED
        old_progress_path = hr.HEARTBEAT_PROGRESS_PATH
        try:
            hr.fetch_cboe_options_summary = lambda _symbol: None
            hr.fetch_nasdaq_options_summary = lambda _symbol: None
            hr.fetch_yahoo_options_summary = lambda _symbol, max_expiries=4: (_ for _ in ()).throw(
                AssertionError("yahoo options should be disabled")
            )
            hr.latest_options_flow_snapshot = lambda _symbol: None
            hr.store_options_flow_snapshot = lambda symbol, source, summary: True
            hr.OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT = 0
            hr.OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT = 8
            hr.OPTIONS_SOURCE_ROTATION_MODE = "cboe_first"
            hr.YAHOO_NETWORK_ENABLED = False
            with tempfile.TemporaryDirectory() as td:
                hr.HEARTBEAT_PROGRESS_PATH = os.path.join(td, "heartbeat_progress.json")
                out = hr.collect_options_universe(["AAA"], datetime(2026, 2, 22, 18, 30, tzinfo=timezone.utc))
        finally:
            hr.fetch_cboe_options_summary = old_cboe
            hr.fetch_nasdaq_options_summary = old_nasdaq
            hr.fetch_yahoo_options_summary = old_yahoo
            hr.latest_options_flow_snapshot = old_latest
            hr.store_options_flow_snapshot = old_store
            hr.OPTIONS_SCAN_NASDAQ_FALLBACK_LIMIT = old_nasdaq_limit
            hr.OPTIONS_SCAN_YAHOO_FALLBACK_LIMIT = old_yahoo_limit
            hr.OPTIONS_SOURCE_ROTATION_MODE = old_rotation_mode
            hr.YAHOO_NETWORK_ENABLED = old_yahoo_enabled
            hr.HEARTBEAT_PROGRESS_PATH = old_progress_path

        stats = out.get("scanStats") or {}
        self.assertEqual(int(stats.get("yahooAttempts") or 0), 0)
        self.assertEqual(int(stats.get("yahooSkippedByLimit") or 0), 1)
        skipped = ((out.get("bySymbol") or {}).get("AAA") or {}).get("sourcesSkipped") or []
        self.assertIn("yahoo-chain(disabled)", skipped)

    def test_fetch_yahoo_fundamental_snapshot_uses_cache_when_disabled(self):
        old_cache_path = hr.YAHOO_FUNDAMENTAL_CACHE_PATH
        old_cache_ttl = hr.YAHOO_FUNDAMENTAL_CACHE_TTL_SEC
        old_cache_stale = hr.YAHOO_FUNDAMENTAL_CACHE_STALE_MAX_SEC
        old_yahoo_enabled = hr.YAHOO_NETWORK_ENABLED
        old_json_get = hr._json_get_with_backoff
        try:
            with tempfile.TemporaryDirectory() as td:
                cache_path = os.path.join(td, "yahoo_fundamental_cache.json")
                ts = datetime.now(timezone.utc).timestamp() - 7200
                with open(cache_path, "w", encoding="utf-8") as f:
                    json.dump({
                        "ABC": {
                            "ts": ts,
                            "data": {
                                "symbol": "ABC",
                                "source": "yahoo-fundamental",
                                "metrics": {"marketCap": 10_000_000},
                            },
                        }
                    }, f)
                hr.YAHOO_FUNDAMENTAL_CACHE_PATH = cache_path
                hr.YAHOO_FUNDAMENTAL_CACHE_TTL_SEC = 300
                hr.YAHOO_FUNDAMENTAL_CACHE_STALE_MAX_SEC = 86_400
                hr.YAHOO_NETWORK_ENABLED = False
                hr._json_get_with_backoff = lambda *args, **kwargs: (_ for _ in ()).throw(
                    AssertionError("yahoo fundamental should be disabled")
                )

                out = hr.fetch_yahoo_fundamental_snapshot("ABC")
        finally:
            hr.YAHOO_FUNDAMENTAL_CACHE_PATH = old_cache_path
            hr.YAHOO_FUNDAMENTAL_CACHE_TTL_SEC = old_cache_ttl
            hr.YAHOO_FUNDAMENTAL_CACHE_STALE_MAX_SEC = old_cache_stale
            hr.YAHOO_NETWORK_ENABLED = old_yahoo_enabled
            hr._json_get_with_backoff = old_json_get

        self.assertIsInstance(out, dict)
        cache_meta = (out or {}).get("cache") or {}
        self.assertTrue(bool(cache_meta.get("used")))
        self.assertTrue(bool(cache_meta.get("stale")))

    def test_collect_options_universe_full_scan_trigger_candidates_not_limited_by_watchlist(self):
        old_cboe = hr.fetch_cboe_options_summary
        old_nasdaq = hr.fetch_nasdaq_options_summary
        old_yahoo = hr.fetch_yahoo_options_summary
        old_latest = hr.latest_options_flow_snapshot
        old_store = hr.store_options_flow_snapshot
        old_watch_signal = hr._compute_options_watch_signal
        old_watchlist_max = hr.OPTIONS_FLOW_WATCHLIST_MAX
        old_trigger_candidates_max = hr.OPTIONS_TRIGGER_CANDIDATES_MAX
        old_progress_path = hr.HEARTBEAT_PROGRESS_PATH
        try:
            def _fake_cboe(symbol):
                source_asof = "2026-02-23T04:50:00+00:00" if symbol == "AAA" else "2026-02-20T21:00:00+00:00"
                return {
                    "source": "cboe-delayed",
                    "symbol": symbol,
                    "chainCompleteness": 1.0,
                    "callVol": 32000,
                    "putVol": 22000,
                    "callOI": 90000,
                    "putOI": 81000,
                    "putCallVol": 0.70,
                    "oiSkew": -0.05,
                    "totalVol": 54000,
                    "totalOI": 171000,
                    "atmIvTermSlope": None,
                    "expiriesRequested": 1,
                    "expiriesAnalyzed": 1,
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-06-20",
                        "strike": 50.0,
                        "volume": 3200,
                        "premiumNotional": 1280000.0,
                        "dte": 117,
                    },
                    "expiryRows": [{"expiry": "260620", "callVol": 32000, "putVol": 22000, "callOI": 90000, "putOI": 81000}],
                    "cache": {"used": False, "stale": False, "ageSec": 0},
                    "sourceAsOfRaw": "Fri 04:00PM EST",
                    "sourceAsOfUtc": source_asof,
                }

            def _fake_watch(symbol, state, summary):
                if symbol == "AAA":
                    return {"score": 4.0, "bias": "neutral", "trigger": None, "reasons": [], "directionalEvidence": {"confidencePct": 52}}
                if symbol == "BBB":
                    return {
                        "score": 88.0,
                        "bias": "bearish",
                        "trigger": "BBB unusual options activity (long-dated): put-side skew",
                        "reasons": ["offhoursPriorSessionNoPenalty"],
                        "directionalEvidence": {"confidencePct": 79},
                    }
                return {
                    "score": 71.0,
                    "bias": "bullish",
                    "trigger": "CCC unusual options activity (long-dated): call-side skew",
                    "reasons": ["offhoursPriorSessionNoPenalty"],
                    "directionalEvidence": {"confidencePct": 74},
                }

            hr.fetch_cboe_options_summary = _fake_cboe
            hr.fetch_nasdaq_options_summary = lambda _symbol: None
            hr.fetch_yahoo_options_summary = lambda _symbol, max_expiries=4: None
            hr.latest_options_flow_snapshot = lambda _symbol: None
            hr.store_options_flow_snapshot = lambda symbol, source, summary: True
            hr._compute_options_watch_signal = _fake_watch
            hr.OPTIONS_FLOW_WATCHLIST_MAX = 1
            hr.OPTIONS_TRIGGER_CANDIDATES_MAX = 8
            with tempfile.TemporaryDirectory() as td:
                hr.HEARTBEAT_PROGRESS_PATH = os.path.join(td, "heartbeat_progress.json")
                out = hr.collect_options_universe(["AAA", "BBB", "CCC"], datetime(2026, 2, 23, 5, 1, tzinfo=timezone.utc))
        finally:
            hr.fetch_cboe_options_summary = old_cboe
            hr.fetch_nasdaq_options_summary = old_nasdaq
            hr.fetch_yahoo_options_summary = old_yahoo
            hr.latest_options_flow_snapshot = old_latest
            hr.store_options_flow_snapshot = old_store
            hr._compute_options_watch_signal = old_watch_signal
            hr.OPTIONS_FLOW_WATCHLIST_MAX = old_watchlist_max
            hr.OPTIONS_TRIGGER_CANDIDATES_MAX = old_trigger_candidates_max
            hr.HEARTBEAT_PROGRESS_PATH = old_progress_path

        watchlist = out.get("watchlist") or []
        self.assertEqual(len(watchlist), 1)
        self.assertEqual(watchlist[0].get("symbol"), "BBB")
        self.assertEqual(((watchlist[0].get("largestLongDteTrade") or {}).get("side")), "CALL")
        trigger_candidates = out.get("triggerCandidates") or []
        self.assertEqual([row.get("symbol") for row in trigger_candidates[:2]], ["BBB", "CCC"])
        self.assertTrue(all(row.get("trigger") for row in trigger_candidates[:2]))
        watch_symbols = {row.get("symbol") for row in watchlist}
        self.assertIn("CCC", [row.get("symbol") for row in trigger_candidates])
        self.assertNotIn("CCC", watch_symbols)

    def test_build_options_scan_universe_rotates_bucket_offsets(self):
        state = {
            "optionsBucketOffsets": hr.options_scan_bucket_defaults(0),
            "optionsLastWatchSymbols": ["NVDA", "AAPL"],
        }
        symbols, meta = hr.build_options_scan_universe(("SLV", "SPY"), state)
        self.assertIn("NVDA", symbols)
        self.assertIn("SLV", symbols)
        self.assertLessEqual(len(symbols), hr.OPTIONS_SCAN_MAX_SYMBOLS)
        self.assertEqual(meta.get("perBucket"), hr.OPTIONS_SCAN_PER_BUCKET)
        self.assertIn("MEGA_TECH", state.get("optionsBucketOffsets", {}))
        self.assertGreaterEqual(state["optionsBucketOffsets"]["MEGA_TECH"], 0)

    def test_build_options_scan_universe_loads_symbols_file(self):
        path = os.path.join(self._tmp.name, "options_symbols.txt")
        with open(path, "w", encoding="utf-8") as f:
            f.write("ABCD, EFGH\n# comment\nIJKL\n")
        old_file = hr.OPTIONS_SCAN_SYMBOLS_FILE
        try:
            hr.OPTIONS_SCAN_SYMBOLS_FILE = path
            state = {
                "optionsBucketOffsets": hr.options_scan_bucket_defaults(0),
                "optionsLastWatchSymbols": [],
            }
            symbols, meta = hr.build_options_scan_universe(("SLV",), state)
        finally:
            hr.OPTIONS_SCAN_SYMBOLS_FILE = old_file
        self.assertIn("ABCD", symbols)
        self.assertIn("EFGH", symbols)
        self.assertIn("IJKL", symbols)
        self.assertEqual(meta.get("fileSymbolsCount"), 3)

    def test_score_fundamental_snapshot_handles_etf_and_equity(self):
        etf = hr.score_fundamental_snapshot({
            "symbol": "SPY",
            "quoteType": "ETF",
            "metrics": {},
        })
        self.assertEqual(etf.get("status"), "not-applicable-etf")
        self.assertEqual(etf.get("score"), 50.0)

        equity = hr.score_fundamental_snapshot({
            "symbol": "NVDA",
            "quoteType": "EQUITY",
            "metrics": {
                "profitMargins": 0.22,
                "returnOnEquity": 0.30,
                "debtToEquity": 35.0,
                "quickRatio": 1.6,
                "forwardPE": 28.0,
                "priceToBook": 9.0,
            },
        })
        self.assertEqual(equity.get("status"), "ok")
        self.assertGreater(float(equity.get("score") or 0.0), 60.0)
        self.assertGreater(float(equity.get("quality") or 0.0), 0.5)

    def test_compute_confidence_composite_aggregates_components(self):
        old_fetch_tech = hr.fetch_symbol_technical_snapshot
        old_collect_fund = hr.collect_fundamental_confirmations
        try:
            hr.fetch_symbol_technical_snapshot = lambda _sym: {
                "symbol": "NVDA",
                "close": 100.0,
                "sma20": 98.0,
                "sma50": 95.0,
                "r1Pct": 1.4,
                "volumeRatio20": 1.8,
            }
            hr.collect_fundamental_confirmations = lambda symbols, max_symbols=3: {
                "symbols": list(symbols)[:max_symbols],
                "rows": [{"symbol": "NVDA", "status": "ok", "score": 68.0, "quality": 0.85}],
                "aggregateScore": 68.0,
                "aggregateQuality": 0.85,
                "status": "ok",
            }
            hist = {
                "SPY": [{"close": 500.0 + i, "volume": 1_000_000 + (i * 1000)} for i in range(80)],
            }
            quotes = {
                "SPY": {"open": 510.0, "close": 513.0},
                "UUP": {"open": 28.0, "close": 27.7},
                "TLT": {"open": 91.0, "close": 90.5},
            }
            watch = [{
                "symbol": "NVDA",
                "anomalyScore": 31.0,
                "trigger": "NVDA unusual options activity (long-dated): call-side skew (put/call vol skew 0.66) with long-dated volume 90000",
                "sourceFreshness": "fresh",
            }]
            raw_conf, meta = hr.compute_confidence_composite(
                triggers=["NVDA unusual options activity (long-dated): call-side skew", "Vol regime shift proxy: SPY RV20 20.0% > 1.25x RV60 15.0%"],
                focus_symbol="NVDA",
                options_state="ON_FREE",
                options_summary={"freeScore": 83, "sourceFreshness": "fresh"},
                options_watchlist=watch,
                quotes=quotes,
                hist=hist,
                mp={"poc": 505.0, "val": 500.0, "vah": 510.0},
                data_errors=[],
            )
        finally:
            hr.fetch_symbol_technical_snapshot = old_fetch_tech
            hr.collect_fundamental_confirmations = old_collect_fund

        self.assertGreaterEqual(raw_conf, 40)
        self.assertLessEqual(raw_conf, 85)
        names = {row.get("name") for row in (meta.get("components") or [])}
        self.assertIn("optionsFlow", names)
        self.assertIn("technical", names)
        self.assertIn("macroProfile", names)
        self.assertIn("fundamental", names)
        self.assertIn("preCalibrationConfidence", meta)

    def test_build_human_readable_sections_uses_single_snapshot_model(self):
        out = {
            "asOf": "2026-03-06T21:00:00+00:00",
            "confidence": 62,
            "tradeDecision": "NO_TRADE",
            "actionability": "no_trade",
            "shouldAlert": True,
            "optionsState": "ON_FREE",
            "optionsMode": "cboe-delayed",
            "optionsSummary": {"sourceFreshness": "fresh", "sourceAgeMinutes": 9},
            "optionsWatchlist": [],
            "optionsTriggerCandidates": [
                {
                    "symbol": "NVDA",
                    "bias": "bullish",
                    "state": "ON_FREE",
                    "trigger": "NVDA unusual options activity",
                    "anomalyScore": 47.0,
                    "longDteTotalVol": 94000,
                    "longDteTotalPremiumNotional": 148_500_000.0,
                    "longDtePutCallVol": 0.66,
                    "directionalConfidencePct": 72,
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-06-19",
                        "strike": 140.0,
                        "volume": 12000,
                        "premiumNotional": 8_760_000.0,
                        "contractPrice": 6.4,
                        "dte": 105,
                    },
                }
            ],
            "recommendedOptionsSetups": [],
            "optionsRecommendationCriteria": {
                "status": "tightened-hard",
                "scoreMin": 52.0,
                "directionConfidenceMin": 76,
                "confidenceMin": 64,
                "requiredSignificanceTiers": ["extreme"],
            },
            "optionsTriggerCriteria": {
                "scoreMin": 24,
                "longDteMin": 60,
                "longDteTotalVolMin": 30000,
                "longDteTotalPremiumNotionalMin": 25_000_000,
                "longFlowGateMode": "volume_or_premium",
                "directionConfidenceMin": 54,
            },
        }

        section = hr.build_human_readable_sections(out)
        self.assertIn("plainEnglish", section)
        self.assertIn("actionCards", section)
        self.assertIn("technicalAppendix", section)
        self.assertNotIn("summaryLines", section)
        self.assertTrue(any("watchlist only" in line.lower() for line in (section.get("plainEnglish") or [])))
        self.assertTrue(any("No paper-trade card" in line for line in (section.get("actionCards") or [])))
        self.assertTrue(any("Watchlist anchor prints to inspect" in line for line in (section.get("actionCards") or [])))

    def test_pick_largest_long_dte_trade_prefers_higher_premium_notional(self):
        winner = hr._pick_largest_long_dte_trade(
            hr._build_long_dte_trade_candidate(
                source="cboe-delayed",
                expiry="260620",
                side="C",
                strike=150,
                volume=1000,
                contract_price=2.5,
                asof_utc=datetime(2026, 2, 23, 15, 0, tzinfo=timezone.utc),
            ),
            hr._build_long_dte_trade_candidate(
                source="cboe-delayed",
                expiry="260620",
                side="P",
                strike=130,
                volume=1500,
                contract_price=4.0,
                asof_utc=datetime(2026, 2, 23, 15, 0, tzinfo=timezone.utc),
            ),
        )
        self.assertEqual((winner or {}).get("side"), "PUT")
        self.assertEqual((winner or {}).get("expiryDate"), "2026-06-20")
        self.assertGreater(float((winner or {}).get("premiumNotional") or 0.0), 0.0)

    def test_reason_codes_drive_signal_bucket_selection(self):
        codes = hr.build_reason_codes(
            ["SLV unusual options activity: put volume jump +25000 vs prior scan"],
            options_state="ON_FREE",
            data_errors=[],
        )
        self.assertIn("OPTIONS_FLOW_ANOMALY", codes)
        self.assertEqual(hr.infer_signal_bucket("ON_FREE", codes), "options_enhanced")

        degraded_codes = hr.build_reason_codes(
            ["SLV below 50% fib (67.90 < 68.20)"],
            options_state="DEGRADED",
            data_errors=["quote:SPY"],
        )
        self.assertIn("OPTIONS_FLOW_DEGRADED", degraded_codes)
        self.assertIn("DATA_QUALITY_WARN", degraded_codes)
        self.assertEqual(hr.infer_signal_bucket("DEGRADED", degraded_codes), "price_volume_only")

    def test_strict_data_issues_flags_missing_quote_history_and_options(self):
        old_symbols = hr.STRICT_REQUIRED_SYMBOLS
        try:
            hr.STRICT_REQUIRED_SYMBOLS = ("SLV", "SPY")
            issues = hr.strict_data_issues(
                quotes={"SLV": {"close": 75.0}},
                hist={"SLV": [{"date": "2026-02-20", "close": 75.0}] * 10},
                data_errors=["quote:SPY"],
                options_state="DEGRADED",
                options_mode="fallback-proxy",
                options_summary={"source": "fallback-proxy"},
            )
        finally:
            hr.STRICT_REQUIRED_SYMBOLS = old_symbols

        self.assertTrue(any("MISSING_QUOTE:SPY" in i for i in issues))
        self.assertTrue(any(i.startswith("HISTORY_TOO_SHORT:SLV") for i in issues))
        self.assertTrue(any(i.startswith("DATA_ERROR:quote:SPY") for i in issues))
        self.assertIn("OPTIONS_STATE_NOT_ON_FREE:DEGRADED", issues)
        self.assertIn("OPTIONS_SOURCE_FALLBACK_PROXY", issues)

    def test_strict_data_issues_is_empty_for_healthy_live_data(self):
        old_symbols = hr.STRICT_REQUIRED_SYMBOLS
        old_required_bars = hr.STRICT_REQUIRED_HIST_BARS
        try:
            hr.STRICT_REQUIRED_SYMBOLS = ("SLV",)
            hr.STRICT_REQUIRED_HIST_BARS = 3
            issues = hr.strict_data_issues(
                quotes={"SLV": {"close": 75.0}},
                hist={"SLV": [{"date": "2026-02-19", "close": 74.9}, {"date": "2026-02-20", "close": 75.1}, {"date": "2026-02-21", "close": 75.0}]},
                data_errors=[],
                options_state="ON_FREE",
                options_mode="cboe-delayed",
                options_summary={"totalVol": 123456, "putCallVol": 0.91},
            )
        finally:
            hr.STRICT_REQUIRED_SYMBOLS = old_symbols
            hr.STRICT_REQUIRED_HIST_BARS = old_required_bars
        self.assertEqual(issues, [])

    def test_build_long_dte_trade_candidate_keeps_contract_open_interest(self):
        trade = hr._build_long_dte_trade_candidate(
            source="cboe-delayed",
            expiry="260515",
            side="C",
            strike=470,
            volume=4920,
            contract_price=36.27,
            contract_open_interest=10543,
            asof_utc=datetime(2026, 2, 23, 15, 0, tzinfo=timezone.utc),
            contract_symbol="GLD260515C00470000",
        )
        self.assertIsInstance(trade, dict)
        self.assertEqual(trade.get("contractOpenInterest"), 10543)
        self.assertEqual(trade.get("contractSymbol"), "GLD260515C00470000")

    def test_options_trigger_followup_register_and_evaluate_next_session_oi(self):
        with tempfile.TemporaryDirectory() as td:
            old_db_path = hr.DB_PATH
            hr.DB_PATH = os.path.join(td, "market_heartbeat.sqlite")
            try:
                run_ts = datetime(2026, 2, 24, 14, 0, tzinfo=timezone.utc)
                baseline_summary = {
                    "capturedAtUtc": run_ts.isoformat(),
                    "sourceSessionDate": "2026-02-24",
                    "sourceFreshness": "fresh",
                    "totalOI": 220000,
                    "callOI": 140000,
                    "putOI": 80000,
                    "expiryFlow": {"longDte": {"callOI": 90000, "putOI": 42000}},
                    "expiryRows": [
                        {"expiry": "2026-05-15", "callOI": 12000, "putOI": 4000},
                    ],
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-05-15",
                        "strike": 470.0,
                        "dte": 80,
                        "volume": 4920,
                        "premiumNotional": 17_850_000.0,
                        "contractOpenInterest": 5100,
                        "contractSymbol": "GLD260515C00470000",
                    },
                }
                trigger_candidates = [
                    {
                        "symbol": "GLD",
                        "trigger": "GLD unusual options activity",
                        "bias": "bullish",
                        "anomalyScore": 99.7,
                        "directionalConfidencePct": 95,
                        "sourceSessionDate": "2026-02-24",
                        "largestLongDteTrade": dict(baseline_summary["largestLongDteTrade"]),
                        "longDteTotalVol": 122423,
                        "longDteTotalPremiumNotional": 386_570_000.0,
                    }
                ]

                reg = hr.register_options_trigger_followups(run_ts, trigger_candidates, {"GLD": baseline_summary})
                self.assertEqual(reg.get("registered"), 1)

                same_session_eval = hr.evaluate_options_trigger_followups({"GLD": baseline_summary}, run_ts)
                self.assertEqual(same_session_eval.get("checked"), 0)
                self.assertGreaterEqual(same_session_eval.get("pending", 0), 1)

                next_summary = dict(baseline_summary)
                next_summary["sourceSessionDate"] = "2026-02-25"
                next_summary["totalOI"] = 228500
                next_summary["callOI"] = 146200
                next_summary["putOI"] = 82300
                next_summary["expiryRows"] = [
                    {"expiry": "2026-05-15", "callOI": 14600, "putOI": 3900},
                ]
                next_summary["largestLongDteTrade"] = {
                    "side": "CALL",
                    "expiryDate": "2026-05-15",
                    "strike": 470.0,
                    "dte": 79,
                    "volume": 5100,
                    "premiumNotional": 18_240_000.0,
                    "contractOpenInterest": 5600,
                    "contractSymbol": "GLD260515C00470000",
                }
                next_summary["expiryFlow"] = {"longDte": {"callOI": 93500, "putOI": 41800}}

                next_eval = hr.evaluate_options_trigger_followups(
                    {"GLD": next_summary},
                    datetime(2026, 2, 25, 14, 0, tzinfo=timezone.utc),
                )
                self.assertEqual(next_eval.get("checked"), 1)
                self.assertEqual(next_eval.get("confirmed"), 1)
                latest = (next_eval.get("latestEvaluations") or [{}])[0]
                self.assertEqual(latest.get("symbol"), "GLD")
                self.assertEqual(latest.get("status"), "confirmed")
                self.assertGreater(int(latest.get("oiDeltaAnchorSide") or 0), 0)
            finally:
                hr.DB_PATH = old_db_path

    def test_options_trigger_followup_evaluate_uses_stored_scan_history_when_symbol_not_in_current_batch(self):
        with tempfile.TemporaryDirectory() as td:
            old_db_path = hr.DB_PATH
            hr.DB_PATH = os.path.join(td, "market_heartbeat.sqlite")
            try:
                run_ts = datetime(2026, 2, 24, 14, 0, tzinfo=timezone.utc)
                baseline_summary = {
                    "capturedAtUtc": run_ts.isoformat(),
                    "sourceSessionDate": "2026-02-24",
                    "sourceFreshness": "fresh",
                    "totalOI": 220000,
                    "callOI": 140000,
                    "putOI": 80000,
                    "expiryFlow": {"longDte": {"callOI": 90000, "putOI": 42000}},
                    "expiryRows": [{"expiry": "2026-05-15", "callOI": 12000, "putOI": 4000}],
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-05-15",
                        "strike": 470.0,
                        "dte": 80,
                        "volume": 4920,
                        "premiumNotional": 17_850_000.0,
                        "contractOpenInterest": 5100,
                        "contractSymbol": "GLD260515C00470000",
                    },
                }
                trigger_candidates = [
                    {
                        "symbol": "GLD",
                        "trigger": "GLD unusual options activity",
                        "bias": "bullish",
                        "anomalyScore": 99.7,
                        "directionalConfidencePct": 95,
                        "sourceSessionDate": "2026-02-24",
                        "largestLongDteTrade": dict(baseline_summary["largestLongDteTrade"]),
                        "longDteTotalVol": 122423,
                        "longDteTotalPremiumNotional": 386_570_000.0,
                        "state": "ON_FREE",
                        "mode": "cboe-delayed",
                        "freeScore": 92,
                    }
                ]

                reg = hr.register_options_trigger_followups(run_ts, trigger_candidates, {"GLD": baseline_summary})
                self.assertEqual(reg.get("registered"), 1)

                next_summary = dict(baseline_summary)
                next_summary["sourceSessionDate"] = "2026-02-25"
                next_summary["totalOI"] = 228500
                next_summary["callOI"] = 146200
                next_summary["putOI"] = 82300
                next_summary["expiryRows"] = [{"expiry": "2026-05-15", "callOI": 14600, "putOI": 3900}]
                next_summary["expiryFlow"] = {"longDte": {"callOI": 93500, "putOI": 41800}}
                next_summary["largestLongDteTrade"] = {
                    "side": "CALL",
                    "expiryDate": "2026-05-15",
                    "strike": 470.0,
                    "dte": 79,
                    "volume": 5100,
                    "premiumNotional": 18_240_000.0,
                    "contractOpenInterest": 5600,
                    "contractSymbol": "GLD260515C00470000",
                }
                scan_row = {
                    "symbol": "GLD",
                    "state": "ON_FREE",
                    "mode": "cboe-delayed",
                    "freeScore": 93,
                    "sourceFreshness": "fresh",
                    "sourceAgeMinutes": 7,
                    "sourceSessionDate": "2026-02-25",
                    "longDteTotalVol": 126000,
                    "longDteTotalPremiumNotional": 389_000_000.0,
                    "longDtePutCallVol": 0.33,
                    "longDtePutCallPremium": 0.21,
                    "anomalyScore": 101.2,
                    "bias": "bullish",
                    "directionalConfidencePct": 95,
                    "trigger": "GLD unusual options activity",
                    "significanceTier": "extreme",
                    "largestLongDteTrade": dict(next_summary["largestLongDteTrade"]),
                }
                persisted = hr.store_options_universe_scan_rows(
                    datetime(2026, 2, 25, 14, 0, tzinfo=timezone.utc),
                    [scan_row],
                    {"GLD": next_summary},
                )
                self.assertEqual(int(persisted.get("stored") or 0), 1)

                eval_out = hr.evaluate_options_trigger_followups(
                    {},
                    datetime(2026, 2, 25, 14, 5, tzinfo=timezone.utc),
                )
                self.assertEqual(eval_out.get("checked"), 1)
                self.assertEqual(eval_out.get("confirmed"), 1)
                self.assertEqual(int(eval_out.get("historyFallbackUsed") or 0), 1)
                latest = (eval_out.get("latestEvaluations") or [{}])[0]
                self.assertEqual(latest.get("evaluationSource"), "historical-scan")
            finally:
                hr.DB_PATH = old_db_path

    def test_build_options_scan_universe_prioritizes_pending_followup_symbols(self):
        with tempfile.TemporaryDirectory() as td:
            old_db_path = hr.DB_PATH
            hr.DB_PATH = os.path.join(td, "market_heartbeat.sqlite")
            try:
                run_ts = datetime(2026, 2, 24, 14, 0, tzinfo=timezone.utc)
                baseline_summary = {
                    "capturedAtUtc": run_ts.isoformat(),
                    "sourceSessionDate": "2026-02-24",
                    "sourceFreshness": "fresh",
                    "totalOI": 200000,
                    "callOI": 130000,
                    "putOI": 70000,
                    "expiryFlow": {"longDte": {"callOI": 85000, "putOI": 39000}},
                    "expiryRows": [{"expiry": "2026-05-15", "callOI": 12000, "putOI": 4000}],
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-05-15",
                        "strike": 470.0,
                        "dte": 80,
                        "volume": 4000,
                        "premiumNotional": 15_000_000.0,
                        "contractOpenInterest": 5000,
                        "contractSymbol": "GLD260515C00470000",
                    },
                }
                trigger_candidates = [
                    {
                        "symbol": "GLD",
                        "trigger": "GLD unusual options activity",
                        "bias": "bullish",
                        "anomalyScore": 90.0,
                        "directionalConfidencePct": 95,
                        "sourceSessionDate": "2026-02-24",
                        "largestLongDteTrade": dict(baseline_summary["largestLongDteTrade"]),
                        "longDteTotalVol": 120000,
                        "longDteTotalPremiumNotional": 300_000_000.0,
                        "state": "ON_FREE",
                        "mode": "cboe-delayed",
                        "freeScore": 90,
                    }
                ]
                hr.register_options_trigger_followups(run_ts, trigger_candidates, {"GLD": baseline_summary})
                symbols, meta = hr.build_options_scan_universe(["SLV"], {})
                self.assertIn("GLD", symbols[:4])
                self.assertGreaterEqual(int(meta.get("pendingFollowupCount") or 0), 1)
            finally:
                hr.DB_PATH = old_db_path

    def test_options_trigger_followup_prefers_exact_contract_oi_over_expiry_side_oi(self):
        with tempfile.TemporaryDirectory() as td:
            old_db_path = hr.DB_PATH
            hr.DB_PATH = os.path.join(td, "market_heartbeat.sqlite")
            try:
                run_ts = datetime(2026, 2, 24, 14, 0, tzinfo=timezone.utc)
                baseline_summary = {
                    "capturedAtUtc": run_ts.isoformat(),
                    "sourceSessionDate": "2026-02-24",
                    "sourceFreshness": "fresh",
                    "totalOI": 220000,
                    "callOI": 140000,
                    "putOI": 80000,
                    "expiryFlow": {"longDte": {"callOI": 90000, "putOI": 42000}},
                    "expiryRows": [{"expiry": "2026-05-15", "callOI": 12000, "putOI": 4000}],
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-05-15",
                        "strike": 470.0,
                        "dte": 80,
                        "volume": 4920,
                        "premiumNotional": 17_850_000.0,
                        "contractOpenInterest": 5100,
                        "contractSymbol": "GLD260515C00470000",
                    },
                }
                trigger_candidates = [
                    {
                        "symbol": "GLD",
                        "trigger": "GLD unusual options activity",
                        "bias": "bullish",
                        "anomalyScore": 99.7,
                        "directionalConfidencePct": 95,
                        "sourceSessionDate": "2026-02-24",
                        "largestLongDteTrade": dict(baseline_summary["largestLongDteTrade"]),
                        "longDteTotalVol": 122423,
                        "longDteTotalPremiumNotional": 386_570_000.0,
                        "state": "ON_FREE",
                        "mode": "cboe-delayed",
                        "freeScore": 92,
                    }
                ]
                reg = hr.register_options_trigger_followups(run_ts, trigger_candidates, {"GLD": baseline_summary})
                self.assertEqual(reg.get("registered"), 1)

                next_summary = dict(baseline_summary)
                next_summary["sourceSessionDate"] = "2026-02-25"
                next_summary["expiryRows"] = [{"expiry": "2026-05-15", "callOI": 11960, "putOI": 4020}]
                next_summary["expiryFlow"] = {"longDte": {"callOI": 89950, "putOI": 42100}}
                next_contract = hr._build_long_dte_trade_candidate(
                    source="cboe-delayed",
                    symbol="GLD",
                    expiry="260515",
                    side="C",
                    strike=470.0,
                    volume=5100,
                    contract_price=39.2,
                    contract_open_interest=6400,
                    asof_utc=datetime(2026, 2, 25, 14, 5, tzinfo=timezone.utc),
                )

                eval_out = hr.evaluate_options_trigger_followups(
                    {"GLD": next_summary},
                    datetime(2026, 2, 25, 14, 5, tzinfo=timezone.utc),
                    contract_rows_by_symbol={"GLD": [next_contract]},
                )
                self.assertEqual(eval_out.get("checked"), 1)
                self.assertEqual(eval_out.get("confirmed"), 1)
                latest = (eval_out.get("latestEvaluations") or [{}])[0]
                self.assertEqual(latest.get("verificationModel"), "contract-oi")
                self.assertEqual(latest.get("contractEvaluationSource"), "current-run")
                self.assertGreater(int(latest.get("oiDeltaAnchorContract") or 0), 0)
                self.assertLess(int(latest.get("oiDeltaAnchorSide") or 0), 0)
            finally:
                hr.DB_PATH = old_db_path

    def test_render_human_readable_slack_message_frontloads_quick_action_and_contract_followup(self):
        out = {
            "asOf": "2026-03-06T14:20:00+00:00",
            "confidence": 68,
            "shouldAlert": True,
            "actionability": "watchlist_alert",
            "tradeDecision": "WATCHLIST_ALERT",
            "singleTriggerOptionsActionable": True,
            "optionsState": "ON_FREE",
            "optionsMode": "cboe-delayed",
            "optionsSummary": {
                "sourceFreshness": "fresh",
                "sourceAgeMinutes": 9,
                "sourceSessionDate": "2026-03-06",
            },
            "optionsScanMeta": {"selectedCount": 500, "candidateUniverseSize": 1241},
            "optionsScanStats": {"cboeHits": 380, "nasdaqHits": 95, "yahooHits": 0, "noData": 25},
            "optionsScanPersistence": {"stored": 500},
            "optionsContractPersistence": {"stored": 12400},
            "httpProviderStats": {
                "cboe": {"http429Count": 0, "retryCount": 1},
                "nasdaq": {"http429Count": 0, "retryCount": 0},
            },
            "optionsTriggerCandidates": [
                {
                    "symbol": "GLD",
                    "bias": "bullish",
                    "state": "ON_FREE",
                    "trigger": "GLD unusual options activity",
                    "anomalyScore": 99.76,
                    "longDteTotalVol": 122423,
                    "longDteTotalPremiumNotional": 386_570_000.0,
                    "directionalConfidencePct": 95,
                    "longDtePutCallVol": 0.33,
                    "longDtePutCallPremium": 0.20,
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-05-15",
                        "strike": 470.0,
                        "volume": 4920,
                        "premiumNotional": 17_850_000.0,
                        "contractPrice": 36.27,
                        "dte": 70,
                    },
                    "spot": 285.0,
                    "deltaLongDteTotalVol": 122423,
                    "deltaLongDteCallVol": 91717,
                    "deltaLongDtePutVol": 30706,
                    "deltaLongDteCallPremiumNotional": 323_100_000.0,
                    "deltaLongDtePutPremiumNotional": 63_470_000.0,
                    "supportingEvidenceCount": 6,
                    "contradictingEvidenceCount": 0,
                }
            ],
            "recommendedOptionsSetups": [
                {
                    "symbol": "GLD",
                    "bias": "bullish",
                    "state": "ON_FREE",
                    "trigger": "GLD unusual options activity",
                    "anomalyScore": 99.76,
                    "longDteTotalVol": 122423,
                    "longDteTotalPremiumNotional": 386_570_000.0,
                    "directionalConfidencePct": 95,
                    "longDtePutCallVol": 0.33,
                    "longDtePutCallPremium": 0.20,
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-05-15",
                        "strike": 470.0,
                        "volume": 4920,
                        "premiumNotional": 17_850_000.0,
                        "contractPrice": 36.27,
                        "dte": 70,
                    },
                    "spot": 285.0,
                    "deltaLongDteTotalVol": 122423,
                    "deltaLongDteCallVol": 91717,
                    "deltaLongDtePutVol": 30706,
                    "deltaLongDteCallPremiumNotional": 323_100_000.0,
                    "deltaLongDtePutPremiumNotional": 63_470_000.0,
                    "supportingEvidenceCount": 6,
                    "contradictingEvidenceCount": 0,
                }
            ],
            "optionsWatchlist": [],
            "optionsTriggerFollowups": {
                "checked": 1,
                "confirmed": 1,
                "rejected": 0,
                "unresolved": 0,
                "pending": 0,
                "registered": 1,
                "latestEvaluations": [
                    {
                        "symbol": "INTU",
                        "status": "confirmed",
                        "sourceSessionDate": "2026-03-05",
                        "checkSessionDate": "2026-03-06",
                        "contractEvaluationSource": "current-run",
                        "verificationModel": "contract-oi",
                        "anchor": {"side": "PUT", "expiryDate": "2026-06-18", "strike": 750.0},
                        "oiDeltaAnchorContract": 1799,
                        "oiDeltaAnchorSide": 2100,
                        "oiDeltaAnchorSidePct": 0.28,
                    }
                ],
            },
            "tradeOutcomeLabeling": {"status": "ok", "updatedRows": 3},
            "scorecardSummary": {
                "status": "ok",
                "lookbackDays": 14,
                "actionableOnly": True,
                "labeled1s": 8,
                "labeled3s": 5,
                "directionalHitRate1s": 0.625,
                "directionalHitRate3s": 0.6,
                "gradeCounts": {"A": 2, "B": 3, "C": 2, "D": 1},
            },
            "optionsRecommendationCriteria": {
                "status": "base",
                "scoreMin": 42.0,
                "directionConfidenceMin": 68,
                "confidenceMin": 58,
                "requiredSignificanceTiers": ["high", "extreme"],
            },
            "optionsTriggerCriteria": {
                "scoreMin": 24,
                "longDteMin": 60,
                "longDteTotalVolMin": 30000,
                "longDteTotalPremiumNotionalMin": 25_000_000,
                "longFlowGateMode": "volume_or_premium",
                "directionConfidenceMin": 54,
            },
            "confidenceComposite": {
                "components": [
                    {"name": "optionsFlow", "score": 92.0},
                    {"name": "technical", "score": 79.0},
                    {"name": "macroProfile", "score": 53.0},
                    {"name": "fundamental", "score": 50.0},
                ],
                "prePenaltyScore": 80.05,
                "preCalibrationConfidence": 80,
                "postCalibrationConfidence": 80,
                "smoothedConfidence": 68,
            },
        }

        msg = hr.render_human_readable_slack_message(out)

        self.assertIn("Plain-English Plan (non-technical)", msg)
        self.assertIn("Lead setup: GLD (BULLISH) | confidence 68% | posture paper-trade ready.", msg)
        self.assertIn("Trade Cards (paper trade ideas)", msg)
        self.assertIn("Verification Queue", msg)
        self.assertIn("Technical Appendix (advanced)", msg)
        self.assertIn("History capture: scans 500 | contracts 12,400", msg)
        self.assertIn("same contract OI +1,799", msg)
        self.assertIn("exact anchor-contract OI is preferred", msg)
        self.assertIn("Reality check: over the last 14 days, 5 of 8 paper-trade setups were right the next session and 3 of 5 still held up by day 3.", msg)
        self.assertIn("Scorecard refresh: labeled 3 older alert(s) this run.", msg)
        self.assertIn("anchor CALL 2026-05-15 $470", msg)
        self.assertIn("largest print CALL 2026-05-15 $470 x4,920 | est premium $17.85M | 70 DTE", msg)
        self.assertIn("Recommendation bar: base | score>=42.00 | direction>=68% | confidence>=58% | tiers HIGH/EXTREME", msg)
        self.assertIn("Scorecard actionable-only 14d: T+1 62%/8 | T+3 60%/5 | grades A:2 B:3 C:2 D:1", msg)
        self.assertNotIn("How To Read Fields", msg)

    def test_render_human_readable_slack_message_weekend_carry_calls_out_closed_market_and_anchor_prints(self):
        out = {
            "asOf": "2026-03-07T13:20:24.335364+00:00",
            "confidence": 59,
            "tradeDecision": "NO_TRADE",
            "actionability": "no_trade",
            "shouldAlert": True,
            "optionsState": "ON_FREE",
            "optionsMode": "cboe-delayed",
            "optionsSummary": {
                "sourceFreshness": "delayed",
                "sourceAgeMinutes": 980,
                "sourceSessionDate": "2026-03-06",
                "weekendPriorSession": True,
                "priorSessionGrace": True,
                "capturedAtUtc": "2026-03-07T13:20:24.335364+00:00",
            },
            "optionsTriggerCandidates": [
                {
                    "symbol": "OXY",
                    "bias": "bullish",
                    "state": "ON_FREE",
                    "trigger": "OXY unusual options activity",
                    "anomalyScore": 74.97,
                    "longDteTotalVol": 31126,
                    "longDteTotalPremiumNotional": 10_172_949.0,
                    "directionalConfidencePct": 95,
                    "significanceTier": "medium",
                    "largestLongDteTrade": {
                        "side": "CALL",
                        "expiryDate": "2026-06-18",
                        "strike": 60.0,
                        "volume": 8447,
                        "premiumNotional": 1_993_492.0,
                        "contractPrice": 2.36,
                        "dte": 104,
                    },
                }
            ],
            "recommendedOptionsSetups": [],
            "scorecardSummary": {
                "status": "ok",
                "lookbackDays": 14,
                "actionableOnly": True,
                "labeled1s": 16,
                "labeled3s": 12,
                "directionalHitRate1s": 0.375,
                "directionalHitRate3s": 0.167,
                "gradeCounts": {"A": 1, "B": 2, "C": 4, "D": 9},
            },
            "optionsRecommendationCriteria": {
                "status": "tightened-hard",
                "scoreMin": 52.0,
                "directionConfidenceMin": 76,
                "confidenceMin": 64,
                "requiredSignificanceTiers": ["extreme"],
            },
            "optionsTriggerCriteria": {
                "scoreMin": 24,
                "longDteMin": 60,
                "longDteTotalVolMin": 30000,
                "longDteTotalPremiumNotionalMin": 25_000_000,
                "longFlowGateMode": "volume_or_premium",
                "directionConfidenceMin": 54,
            },
            "optionsTriggerFollowups": {"pending": 5, "registered": 1},
            "tradeOutcomeLabeling": {"status": "ok", "updatedRows": 2},
        }

        msg = hr.render_human_readable_slack_message(out)

        self.assertIn("Market status: US market is closed. This is the most recent completed session (2026-03-06)", msg)
        self.assertIn("Reality check: over the last 14 days, 6 of 16 paper-trade setups were right the next session and 2 of 12 still held up by day 3. Until that improves, trade cards stay strict.", msg)
        self.assertIn("Watchlist anchor prints to inspect:", msg)
        self.assertIn("1. OXY | BULLISH | anchor print CALL 2026-06-18 $60 x8,447 | est premium $1.99M | 104 DTE", msg)

    def test_render_human_readable_slack_message_targets_bias_not_anchor_side(self):
        row = {
            "symbol": "GLD",
            "bias": "bullish",
            "spot": 285.0,
            "largestLongDteTrade": {
                "side": "PUT",
                "expiryDate": "2028-01-21",
                "strike": 420.0,
                "contractPrice": 32.9,
                "dte": 686,
            },
        }
        strike_lane, _duration_lane = hr._hr_retail_target_lane(row)
        note = hr._hr_anchor_side_note(row)
        self.assertTrue(strike_lane.startswith("calls:"))
        self.assertIn("aggregated flow still scores BULLISH", note)


if __name__ == "__main__":
    unittest.main()
