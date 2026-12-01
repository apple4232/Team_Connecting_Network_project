"""Actual loopback transfers and mocked planning. No live API calls."""
import contextlib
import io
import json
import pathlib
import tempfile
import tkinter as tk
import unittest
from unittest.mock import patch

import agent_cycle as cycle
from scenario_server import CASES, ScenarioServer
from solar_app import App

DATA = bytes(range(256)) * 256


class CycleTests(unittest.TestCase):
    def run_case(self, case, planner=cycle.mock_plan, *, rounds=5):
        with tempfile.TemporaryDirectory() as directory, ScenarioServer(DATA, case) as server:
            def corrupt(attempt, path):
                if case == "corrupt_partial" and attempt == 0:
                    with path.open("r+b") as stream:
                        value = stream.read(1)[0]
                        stream.seek(0)
                        stream.write(bytes([value ^ 1]))

            with contextlib.redirect_stdout(io.StringIO()):
                result = cycle.run_cycle(directory, server.port, server.file_id, planner,
                                         source="mock", max_rounds=rounds, after_failure=corrupt,
                                         secret="test-secret")
            if result["status"] == "success":
                self.assertEqual((pathlib.Path(directory) / "received.bin").read_bytes(), DATA)
            for path in pathlib.Path(directory).iterdir():
                if path.is_file():
                    self.assertNotIn(b"test-secret", path.read_bytes())
            return result

    def test_all_fixtures_recover_and_verify_real_bytes(self):
        for case in CASES:
            with self.subTest(case=case):
                result = self.run_case(case)
                self.assertEqual(result["status"], "success")
                self.assertLessEqual(result["recovery_actions"], 5)
                self.assertLessEqual(result["planner_requests"], 6)
                detections = [event["detection"] for event in result["history"] if event["event"] == "FAILURE_CLASSIFIED"]
                if case == "early_close":
                    self.assertEqual(detections[0]["kind"], "early_connection_close")
                    self.assertGreater(detections[0]["remaining_bytes"], 0)
                if case == "stall":
                    self.assertEqual(detections[0]["kind"], "receive_timeout")
                    self.assertGreaterEqual(detections[0]["timing"]["max_stall_s"], .5)
                for detection in detections:
                    self.assertEqual(detection["root_cause"], "undetermined")
                if case == "corrupt_partial":
                    self.assertEqual(result["actions"][0]["action"], "restart")
                if case == "normal":
                    self.assertEqual(result["planner_requests"], 0)

    def test_previous_outcome_and_final_hash_are_fed_back(self):
        inputs = []

        def planner(context):
            inputs.append(context)
            return cycle.mock_plan(context)

        result = self.run_case("server_restart", planner)
        self.assertEqual(result["status"], "success")
        self.assertGreater(len(inputs), 2)
        self.assertTrue(any(e["event"] == "ACTION_OUTCOME" for e in inputs[1]["history"]))
        self.assertEqual(inputs[-1]["phase"], "final_feedback")
        self.assertEqual(inputs[-1]["transfer_status"], "success")
        self.assertEqual(inputs[0]["transfer_status"], "interrupted")
        self.assertTrue(inputs[0]["recovery_state"]["retryable"])
        self.assertTrue(any(e["event"] == "FINAL_VALIDATION" and e["hash_match"] for e in inputs[-1]["history"]))
        for context in inputs:
            self.assertNotIn("case", context)
            self.assertNotIn("server_restart", json.dumps(context))

    def test_valid_but_unsafe_resume_is_overridden(self):
        def planner(context):
            plan = cycle.mock_plan(context)
            if context["phase"] != "final_feedback":
                plan["action"] = "resume"
                plan["reason"] = "test-secret"
            return plan

        result = self.run_case("corrupt_partial", planner)
        self.assertEqual(result["status"], "success")
        self.assertTrue(any(e["event"] == "ACTION_OVERRIDE" for e in result["history"]))
        self.assertEqual(result["actions"][0]["action"], "restart")

    def test_api_failure_falls_back_without_breaking_transfer(self):
        def unavailable(context):
            raise OSError("test-secret")

        result = self.run_case("early_close", unavailable)
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["actions"][0]["source"], "fallback")
        self.assertTrue(any(e["event"] == "PLANNER_FAILURE" for e in result["history"]))

    def test_stop_and_round_budget(self):
        def stop(context):
            plan = cycle.fixed_plan(context)
            plan["action"] = "stop"
            return plan

        recovered = self.run_case("early_close", stop)
        self.assertEqual(recovered["status"], "success")
        self.assertTrue(any(e["event"] == "ACTION_OVERRIDE" and e.get("proposed") == "stop" for e in recovered["history"]))
        limited = self.run_case("server_restart", rounds=1)
        self.assertEqual(limited["status"], "retry_limit")
        self.assertEqual(limited["recovery_actions"], 1)

    def test_bad_actions_and_fabricated_evidence_are_rejected(self):
        context = {"phase": "recovery", "round": 1, "prefix_check": "ok", "history": [{"id": "E001"}]}
        for changes in ({"action": "shell"}, {"wait_s": 100}, {"timeout_s": float("nan")},
                        {"evidence_ids": ["E999"]}, {"wait_s": True}):
            with self.subTest(changes=changes):
                plan = {**cycle.fixed_plan(context), **changes}
                with self.assertRaises(ValueError):
                    cycle.validate_plan(plan, context)

    def test_desktop_session_only_key(self):
        root = tk.Tk()
        root.withdraw()
        screen = App(root)
        screen.entry.insert(0, "test-secret")
        screen.set_key()
        self.assertEqual(screen.entry.get(), "")
        self.assertEqual(screen.key, "test-secret")
        screen.close()
        self.assertEqual(screen.key, "")

    def test_desktop_runs_worker_and_displays_cycle(self):
        import time
        root = tk.Tk()
        root.withdraw()
        screen = App(root)
        try:
            # early_close uses a single recovery, and the default mode never calls an API.
            screen.case.current(1)
            screen.start()
            deadline = time.monotonic() + 20
            while screen.process is not None and time.monotonic() < deadline:
                root.update()
                time.sleep(.02)
            self.assertIsNone(screen.process)
            self.assertIn("success", screen.status.get())
            self.assertTrue(any(event["event"] == "ACTION_APPLIED" for event in screen.events.values()))
            self.assertTrue(any(event["event"] == "FINAL_FEEDBACK" for event in screen.events.values()))
        finally:
            screen.close()


if __name__ == "__main__":
    unittest.main()
