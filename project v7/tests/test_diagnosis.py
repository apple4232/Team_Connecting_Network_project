"""Regression tests; synthetic API responses are never Solar accuracy measurements."""
import json
import queue
import sys
import tempfile
import threading
import time
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "app"))
import solar_diag as diag
import solar_analysis as analysis
import desktop_demo
import diagnosis_replay as replay
import solar_recovery
from recovery_policy import RecoveryContext, choose_advised_mode


def event(eid, name, **fields):
    return {"evidence_id": eid, "event": name, **fields}


CLOSE = event("E001", "INTERRUPTED", reason="connection closed", saved_bytes=17, expected_size=99)
TIMEOUT = event("E002", "INTERRUPTED", reason="recv timeout", saved_bytes=25, expected_size=99)
DONE = [event("E003", "TRANSFER_COMPLETED", bytes=99), event("E004", "SHA256_OK", bytes=99),
        event("E005", "FINAL_RESULT", status="success", hash_match=True, size_match=True)]


def answer(label, ids):
    return {"diagnosis": label, "evidence_ids": ids, "withheld": label == "insufficient_evidence",
            "missing_evidence": ["중단 관측 부족 또는 충돌"] if label == "insufficient_evidence" else []}


def detailed(label, ids):
    return {"diagnosis": label, "diagnosis_evidence_ids": ids,
            "transfer_evidence_ids": ["E003", "E004"], "rule_review_ids": [],
            "missing_evidence": ["충돌하는 중단"] if label == "insufficient_evidence" else [],
            "symptoms": "관측된 중단", "possible_cause": "", "recovery": "파일 검증 완료",
            "rule_review": ""}


class DiagnosisTests(unittest.TestCase):
    def test_close_is_preserved_after_resume_and_success(self):
        for events in ([CLOSE], [CLOSE, event("E006", "RECONNECTED", attempt=1), *DONE]):
            with self.subTest(events=events):
                self.assertEqual(diag.rule_diagnosis(events)["diagnosis"], "early_connection_close")
                self.assertTrue(diag.validate_diagnosis(answer("early_connection_close", ["E001"]), events)["evidence_supports"])

    def test_success_and_failure_history_are_separate(self):
        decision = diag.accepted_decision([CLOSE, *DONE], answer("no_failure_observed", ["E003", "E004"]))
        self.assertEqual(decision["solar_raw_diagnosis"], "no_failure_observed")
        self.assertEqual(decision["accepted_diagnosis"], "early_connection_close")
        self.assertEqual(decision["validation_status"], "rejected")
        self.assertEqual(decision["final_transfer_result"]["status"], "success")
        self.assertTrue(decision["recovered_after_failure"])

    def test_supported_solar_answer_is_accepted_without_rewriting(self):
        parsed = answer("early_connection_close", ["E001"])
        decision = diag.accepted_decision([CLOSE, *DONE], parsed)
        self.assertEqual(decision["source"], "solar")
        self.assertEqual(decision["solar_raw_diagnosis"], decision["accepted_diagnosis"])
        self.assertEqual(parsed, answer("early_connection_close", ["E001"]))
        rule = diag.rule_diagnosis([CLOSE, *DONE])
        self.assertEqual(analysis.decide(rule, detailed("early_connection_close", ["E001"]), [CLOSE, *DONE], None)["status"], "supported")

    def test_normal_server_close_is_not_early_close(self):
        events = [*DONE, event("E006", "CONNECTION_CLOSED", file_pos=99, bytes_sent=99)]
        self.assertEqual(diag.rule_diagnosis(events)["diagnosis"], "no_failure_observed")
        self.assertTrue(diag.validate_diagnosis(answer("no_failure_observed", ["E003", "E004"]), events)["evidence_supports"])

    def test_timeout_is_preserved_after_success(self):
        self.assertEqual(diag.rule_diagnosis([TIMEOUT, *DONE])["diagnosis"], "timeout_or_stall")
        self.assertFalse(diag.validate_diagnosis(answer("early_connection_close", ["E002"]), [TIMEOUT, *DONE])["evidence_supports"])

    def test_mixed_failure_requires_withholding_in_both_paths(self):
        events = [CLOSE, TIMEOUT, *DONE]
        rule = diag.rule_diagnosis(events)
        self.assertTrue(rule["withheld"])
        self.assertFalse(diag.validate_diagnosis(answer("early_connection_close", ["E001"]), events)["evidence_supports"])
        self.assertTrue(diag.validate_diagnosis(answer("insufficient_evidence", []), events)["evidence_supports"])
        self.assertEqual(analysis.decide(rule, detailed("early_connection_close", ["E001"]), events, None)["status"], "rejected")
        self.assertEqual(analysis.decide(rule, detailed("insufficient_evidence", []), events, None)["status"], "withheld")

    def test_unknown_interruption_cannot_be_hidden_by_known_one(self):
        unknown = {**CLOSE, "evidence_id": "E010", "reason": "recv failed"}
        for events in ([unknown, *DONE], [CLOSE, unknown, *DONE]):
            with self.subTest(events=events):
                self.assertTrue(diag.rule_diagnosis(events)["withheld"])
                self.assertEqual(replay.rule_score(events)[0], "insufficient_evidence")

    def test_repeated_close_remains_close(self):
        second = {**CLOSE, "evidence_id": "E007", "saved_bytes": 50}
        self.assertEqual(diag.rule_diagnosis([CLOSE, second, *DONE])["evidence_ids"], ["E001", "E007"])

    def test_missing_or_invalid_size_withholds(self):
        for fields in ({"saved_bytes": None}, {"saved_bytes": -1}, {"saved_bytes": 99},
                       {"saved_bytes": True}, {"expected_size": "99"}, {"expected_size": None}):
            with self.subTest(fields=fields):
                self.assertTrue(diag.rule_diagnosis([{**CLOSE, **fields}, *DONE])["withheld"])

    def test_reset_is_close(self):
        self.assertEqual(diag.rule_diagnosis([{**CLOSE, "reason": "connection reset"}])["diagnosis"], "early_connection_close")

    def test_attempt_failure_cannot_be_normal(self):
        events = [event("E010", "ATTEMPT_FAILED", attempt=0, phase="connect"), *DONE]
        self.assertTrue(diag.rule_diagnosis(events)["withheld"])
        self.assertFalse(diag.validate_diagnosis(answer("no_failure_observed", ["E003", "E004"]), events)["evidence_supports"])

    def test_unknown_and_wrong_ids_are_rejected(self):
        for ids in (["E999"], ["E003"], ["E001", "E999"]):
            with self.subTest(ids=ids):
                self.assertFalse(diag.validate_diagnosis(answer("early_connection_close", ids), [CLOSE, *DONE])["evidence_supports"])

    def test_packet_id_alone_cannot_prove_app_interruption(self):
        result = diag.validate_diagnosis(answer("early_connection_close", ["P001"]), [CLOSE, *DONE],
                                         {"evidence": [{"evidence_id": "P001"}]})
        self.assertTrue(result["evidence_ids_exist"])
        self.assertFalse(result["evidence_supports"])

    def test_missing_verification_is_not_success(self):
        self.assertTrue(diag.rule_diagnosis(DONE[:1])["withheld"])
        self.assertEqual(diag.observation_summary(DONE[:1])["final_transfer_result"]["status"], "unknown")
        self.assertEqual(diag.observation_summary([DONE[-1]])["final_transfer_result"]["status"], "unknown")

    def test_partial_observation_withholds(self):
        events = [event("E001", "TRANSFER_START", expected_size=99)]
        self.assertTrue(diag.validate_diagnosis(answer("insufficient_evidence", []), events)["evidence_supports"])

    def test_parse_rejects_malformed_response(self):
        invalid = ["bad json", "[]", "null", json.dumps({**answer("no_failure_observed", ["E003"]), "extra": 1}),
                   json.dumps({**answer("no_failure_observed", ["E003"]), "withheld": True}),
                   json.dumps(answer("no_failure_observed", []))]
        for raw in invalid:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                diag.parse_diagnosis(raw)

    def test_diagnose_preserves_wrong_raw_answer_and_fallback(self):
        events = [CLOSE, *DONE]
        meta = {"case": "early_close", "client_exit": 0, "recovered": True, "final_hash_match": True}
        raw = {"content": json.dumps(answer("no_failure_observed", ["E003", "E004"])),
               "model": "injected-fixture", "finish": "stop"}
        with tempfile.TemporaryDirectory() as temp, patch.object(diag, "get_app_log_events", return_value=events), \
                patch.object(diag, "get_packet_summary", return_value={}), \
                patch.object(diag, "load_meta", return_value=meta), patch.object(diag, "call_solar", return_value=raw):
            out = Path(temp) / "result"
            result = diag.diagnose("blind-001", out, "test-only-key")
            self.assertFalse(result["solar"]["diagnosis_match"])
            self.assertEqual(json.loads((out / "response_raw.json").read_text())["content"], raw["content"])
            self.assertEqual(result["decision"]["accepted_diagnosis"], "early_connection_close")

    def test_diagnose_handles_api_timeout_and_invalid_json(self):
        events = [TIMEOUT, *DONE]
        meta = {"case": "stall", "client_exit": 0, "recovered": True, "final_hash_match": True}
        for failure, status in ((TimeoutError("injected timeout"), "api_error"), ({"content": "{"}, "invalid_response")):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as temp, \
                    patch.object(diag, "get_app_log_events", return_value=events), \
                    patch.object(diag, "get_packet_summary", return_value={}), patch.object(diag, "load_meta", return_value=meta):
                kwargs = {"side_effect": failure} if isinstance(failure, Exception) else {"return_value": failure}
                with patch.object(diag, "call_solar", **kwargs):
                    result = diag.diagnose("blind-002", Path(temp) / "result", "test-only-key")
                self.assertEqual(result["decision"]["validation_status"], status)
                self.assertEqual(result["decision"]["accepted_diagnosis"], "timeout_or_stall")
                self.assertNotIn("solar", result)

    def test_unresponsive_advisor_is_bounded_before_rule_fallback(self):
        release = threading.Event()
        finished = threading.Event()

        def slow_api(*args, **kwargs):
            release.wait(timeout=1)
            finished.set()
            return {"content": json.dumps({"strategy": "resume", "reason": "지연된 응답"})}

        context = RecoveryContext("connection closed", 17, 17, 99, 2)
        try:
            with patch.object(solar_recovery, "SOLAR_WAIT", 0.03), \
                    patch.object(solar_recovery, "call_solar", side_effect=slow_api):
                start = time.perf_counter()
                decision = choose_advised_mode(context, "resume", "solar",
                                               lambda ctx: solar_recovery.solar_proposal(ctx, key="test-only-key"))
                self.assertEqual(decision.source, "fallback")
                self.assertFalse(finished.is_set())
                self.assertLess(time.perf_counter() - start, 0.8)
        finally:
            release.set()
            finished.wait(timeout=1)

    def test_gui_saves_request_and_raw_response_before_parse(self):
        result = {"scenario_reproduced": True, "final_hash_match": True, "transfer_result": {"status": "success"}}
        raw = {"content": "{", "model": "injected-fixture", "finish": "stop", "usage": {"completion_tokens": 1}}
        with tempfile.TemporaryDirectory() as temp, patch.object(desktop_demo, "make_test_file"), \
                patch.object(desktop_demo, "run_experiment", return_value=result), \
                patch.object(desktop_demo, "build_evidence"), patch.object(desktop_demo, "load_jsonl", return_value=[CLOSE, *DONE]), \
                patch.object(desktop_demo, "summarize_transfer", return_value=({}, {})), \
                patch.object(diag, "call_solar", return_value=raw):
            out = Path(temp)
            desktop_demo.run_case("early_close", "solar", "test-only-key", out, queue.Queue())
            self.assertTrue((out / "request.json").is_file())
            self.assertEqual(json.loads((out / "response_raw.json").read_text()), raw)
            self.assertEqual(json.loads((out / "analysis.json").read_text())["status"], "error")


if __name__ == "__main__":
    unittest.main()
