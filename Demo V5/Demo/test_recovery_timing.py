"""복구 시간의 단계별 합계와 성공·실패·정상 전송의 구분을 검사한다."""
from __future__ import annotations

import unittest

from recovery_timing import RecoveryTiming


class ManualClock:
    def __init__(self):
        self.seconds = 0

    def __call__(self):
        return self.seconds

    def advance(self, seconds):
        self.seconds += seconds


class RecoveryTimingTest(unittest.TestCase):
    def test_first_failure_starts_recovery_once_and_subsequent_attempts_accumulate(self):
        clock = ManualClock()
        timing = RecoveryTiming(clock)
        with timing.stage("connect"):
            clock.advance(2)
        with timing.stage("body"):
            clock.advance(3)

        timing.start()
        clock.advance(1)
        for phase, seconds in (("policy", 1), ("retry_delay", 1),
                               ("resume_validation", 1), ("connect", 2),
                               ("header", 3), ("body", 1)):
            with timing.stage(phase):
                clock.advance(seconds)

        timing.start()  # 두 번째 실패는 앞의 복구 구간을 덮어쓰지 않는다.
        for phase, seconds in (("retry_delay", 2), ("resume_validation", 1),
                               ("connect", 1), ("header", 1), ("body", 2),
                               ("verification", 1), ("finalize", 2)):
            with timing.stage(phase):
                clock.advance(seconds)
        clock.advance(1)

        result = timing.finish(True)
        expected_stages = {
            "policy": 1000, "retry_delay": 3000, "resume_validation": 2000,
            "connect": 3000, "header": 4000, "body": 3000,
            "verification": 1000, "finalize": 2000, "overhead": 2000,
        }
        self.assertTrue(result["success"])
        self.assertEqual(result["stages_ms"], expected_stages)
        self.assertEqual(result["recovery_total_ms"], 21000)
        self.assertEqual(result["recovery_elapsed_ms"], result["recovery_total_ms"])
        self.assertEqual(sum(result["stages_ms"].values()), result["recovery_total_ms"])
        self.assertEqual(result["transfer_total_ms"], 26000)

    def test_failed_recovery_keeps_elapsed_time_but_has_no_successful_total(self):
        clock = ManualClock()
        timing = RecoveryTiming(clock)
        clock.advance(1)
        timing.start()
        with self.assertRaises(ConnectionError), timing.stage("connect"):
            clock.advance(2)
            raise ConnectionError("test refused connection")
        clock.advance(1)

        result = timing.finish(False)
        self.assertFalse(result["success"])
        self.assertIsNone(result["recovery_total_ms"])
        self.assertEqual(result["recovery_elapsed_ms"], 3000)
        self.assertEqual(result["transfer_total_ms"], 4000)
        self.assertEqual(result["stages_ms"]["connect"], 2000)
        self.assertEqual(result["stages_ms"]["overhead"], 1000)

    def test_normal_transfer_records_total_without_a_recovery_time(self):
        clock = ManualClock()
        timing = RecoveryTiming(clock)
        with timing.stage("body"):
            clock.advance(2)
        with timing.stage("finalize"):
            clock.advance(1)

        result = timing.finish(True)
        self.assertTrue(result["success"])
        self.assertEqual(result["transfer_total_ms"], 3000)
        self.assertIsNone(result["recovery_total_ms"])
        self.assertIsNone(result["recovery_elapsed_ms"])
        self.assertIsNone(result["stages_ms"])


if __name__ == "__main__":
    unittest.main()
