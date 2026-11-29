"""Offline tests of the V5 comparison request and evidence checks."""
import csv
import json
import pathlib
import sys
import tempfile
import unittest
from unittest.mock import patch

import compare_v5_solar as compare


def evidence(seconds):
    return {
        "get_app_log_events": [
            {"event": "BODY_RECEIVE_STATS", "source": "client_app",
             "evidence_id": "E01", "max_stall_s": seconds},
            {"event": "FINAL_RESULT", "source": "transfer_runner", "evidence_id": "E02",
             "status": "success", "hash_match": True, "size_match": True},
        ],
        "get_packet_summary": {"available": False}, "delay_threshold_s": 0.5,
    }


class V5SolarComparisonTests(unittest.TestCase):
    def create_delayed_run(self, directory):
        root = pathlib.Path(directory)
        run_id = "run-reveals-case-in-name"
        run_dir = root / run_id
        run_dir.mkdir()
        compare.save_json(run_dir / "run_meta.json", {
            "case": "delayed", "scenario_reproduced": True, "private_test_note": "PRIVATE",
            "transfer_result": {"status": "success"},
            "diagnosis": {"classification": "delayed_completion", "delay_threshold_s": 0.5,
                          "evidence_ids": ["E01", "E02"]},
        })
        self.write_injected_stall(run_dir, 0.75)
        (run_dir / "evidence.jsonl").write_text(
            "\n".join(json.dumps(event) for event in evidence(0.75)["get_app_log_events"]),
            encoding="utf-8",
        )
        return root, run_id

    def test_default_prepares_without_sending_or_disclosing_expected_answer(self):
        with tempfile.TemporaryDirectory() as directory:
            root, run_id = self.create_delayed_run(directory)
            with patch.object(sys, "argv", ["compare_v5_solar.py", "--art-dir", directory]), \
                 patch.object(compare.legacy, "ART"), patch.object(compare.legacy, "force_utf8_stdout"), \
                 patch.dict(compare.os.environ, {compare.legacy.API_KEY_ENV: "unused-test-value"}), \
                 patch.object(compare.legacy, "call_solar") as call:
                self.assertEqual(compare.main(), 0)
                call.assert_not_called()
            report = next((root / "solar-v5").glob("*/comparison.csv"))
            request = json.loads((report.parent / run_id / "request.json").read_text(encoding="utf-8"))
            supplied = json.loads(request["messages"][1]["content"])
            self.assertEqual(set(supplied), {"get_app_log_events", "get_packet_summary", "delay_threshold_s"})
            self.assertEqual(supplied["get_app_log_events"][0]["max_stall_s"], 0.75)
            self.assertEqual(supplied["delay_threshold_s"], 0.5)
            with report.open(encoding="utf-8-sig", newline="") as fh:
                row = next(csv.DictReader(fh))
            self.assertEqual(row["solar_status"], "not_called")
            self.assertEqual(row["expected"], "delayed_completion")
            self.assertEqual(row["local_evidence_supports"], "True")

    def test_real_mode_parses_and_scores_a_mocked_api_reply(self):
        with tempfile.TemporaryDirectory() as directory:
            root, run_id = self.create_delayed_run(directory)
            answer = {"diagnosis": "delayed_completion", "evidence_ids": ["E01", "E02"],
                      "explanation": "파일은 완료됐고 0.75초 정체가 기준 0.5초를 넘었습니다."}
            argv = ["compare_v5_solar.py", "--art-dir", directory, "--run", run_id, "--real"]
            with patch.object(sys, "argv", argv), patch.object(compare.legacy, "ART"), \
                 patch.object(compare.legacy, "force_utf8_stdout"), \
                 patch.dict(compare.os.environ, {compare.legacy.API_KEY_ENV: "unused-test-value"}), \
                 patch.object(compare.legacy, "call_solar", return_value={
                     "content": json.dumps(answer), "model": "mock-model"}) as call, \
                 patch("builtins.print"):
                self.assertEqual(compare.main(), 0)
                call.assert_called_once()
            report = next((root / "solar-v5").glob("*/comparison.csv"))
            with report.open(encoding="utf-8-sig", newline="") as fh:
                row = next(csv.DictReader(fh))
            self.assertEqual(row["solar_status"], "evaluated")
            self.assertEqual(row["solar_correct"], "True")
            self.assertEqual(row["solar_evidence_supports"], "True")
            self.assertEqual(row["solar_explanation"], answer["explanation"])

    @staticmethod
    def write_injected_stall(run_dir, configured_seconds):
        logs = run_dir / "logs"
        logs.mkdir(exist_ok=True)
        (logs / "injection.jsonl").write_text(
            json.dumps({"event": "STALL", "stall_seconds": configured_seconds}) + "\n",
            encoding="utf-8",
        )

    def test_expected_label_uses_intended_pause_relative_to_threshold(self):
        with tempfile.TemporaryDirectory() as directory:
            run_dir = pathlib.Path(directory)
            self.assertIsNone(compare.expected_label(run_dir, "delayed", 0.5))
            self.write_injected_stall(run_dir, 0.35)
            self.assertEqual(compare.expected_label(run_dir, "delayed", 0.5), "normal_completion")
            self.write_injected_stall(run_dir, 0.60)
            self.assertEqual(compare.expected_label(run_dir, "delayed", 0.5), "delayed_completion")
            self.assertEqual(compare.expected_label(run_dir, "delayed", 0.8), "normal_completion")

    def test_checks_correctness_and_citations_independently(self):
        for seconds, expected in ((0.01, "normal_completion"), (0.5, "delayed_completion")):
            with self.subTest(seconds=seconds):
                answer = {"diagnosis": expected, "evidence_ids": ["E01", "E02"]}
                self.assertEqual(compare.assess(answer, evidence(seconds), expected), {
                    "diagnosis_correct": True, "ids_exist": True, "evidence_supports": True})
                answer["evidence_ids"] = ["E02"]
                self.assertEqual(compare.assess(answer, evidence(seconds), expected), {
                    "diagnosis_correct": True, "ids_exist": True, "evidence_supports": False})
                answer["evidence_ids"] = ["E01", "E02", "E99"]
                self.assertEqual(compare.assess(answer, evidence(seconds), expected), {
                    "diagnosis_correct": True, "ids_exist": False, "evidence_supports": False})
        false_normal = {"diagnosis": "normal_completion", "evidence_ids": ["E01", "E02"]}
        self.assertEqual(compare.assess(false_normal, evidence(0.75), "delayed_completion"), {
            "diagnosis_correct": False, "ids_exist": True, "evidence_supports": False})


if __name__ == "__main__":
    unittest.main()
