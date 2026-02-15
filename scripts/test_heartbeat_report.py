import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import heartbeat_report as hr


class HeartbeatCalibrationTests(unittest.TestCase):
    def test_calibration_insufficient_history(self):
        cal = hr.compute_calibration_from_rows([], min_samples=5)
        self.assertIsNone(cal)

    def test_calibration_positive_relation_nudges_up(self):
        rows = []
        # confidence rising with stronger persistent outcomes
        for i in range(40):
            conf = 45 + i
            rows.append({
                "confidence": conf,
                "trigger_count": 3 if i > 20 else 1,
                "critical": 1 if i > 30 else 0,
            })
        cal = hr.compute_calibration_from_rows(rows, min_samples=20)
        self.assertIsNotNone(cal)
        adjusted, meta = hr.apply_confidence_calibration(60, cal)
        self.assertGreaterEqual(adjusted, 60)
        self.assertEqual(meta.get("status"), "ok")


class RotatingBatchTests(unittest.TestCase):
    def test_rotating_batch_advances_offsets(self):
        state = {"universeOffsets": {"SPX": 0, "NDX": 0, "R3K": 0}}
        b1 = hr.build_rotating_batch(state)
        b2 = hr.build_rotating_batch(state)
        self.assertTrue(b1)
        self.assertTrue(b2)
        self.assertNotEqual(b1[0][1], b2[0][1])


if __name__ == "__main__":
    unittest.main()
