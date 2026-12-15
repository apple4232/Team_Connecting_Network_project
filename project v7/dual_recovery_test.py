"""Exercise the two model roles against deterministic, in-memory TCP streams."""

import io
import json
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import recovery_benchmark as benchmark
from solar_provider import SolarError
from zai_provider import ZaiError


class MemoryConnection:
    """Send the real client's framed request through the loopback fixture's responder."""

    def __init__(self, fixture, number):
        self.fixture = fixture
        self.number = number
        self.request = io.BytesIO()
        self.response = io.BytesIO()
        self.responding = False
        self.response_ready = False

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.request.close()
        self.response.close()

    def sendall(self, data):
        stream = self.response if self.responding else self.request
        stream.write(data)

    def recv(self, count):
        if self.responding:
            return self.request.read(count)
        if not self.response_ready:
            self.request.seek(0)
            self.responding = True
            try:
                self.fixture.respond(self, self.number)
            finally:
                self.responding = False
            self.response.seek(0)
            self.response_ready = True
        data = self.response.read(count)
        if not data and self.fixture.case == "stall" and self.number == 1:
            raise benchmark.socket.timeout
        return data


class MemoryFixture(benchmark.LocalFixture):
    def __enter__(self):
        self.attempts = 0
        self.port = 0
        self.socket_patch = patch.object(benchmark.socket, "create_connection", self.connect)
        self.socket_patch.start()
        return self

    def __exit__(self, *_):
        self.socket_patch.stop()

    def connect(self, address, timeout):
        if address != (benchmark.HOST, self.port):
            raise AssertionError(f"unexpected network destination {address!r}")
        self.attempts += 1
        return MemoryConnection(self, self.attempts)

    def respond(self, connection, attempt):
        if self.case != "stall" or attempt != 1:
            return super().respond(connection, attempt)
        # Emit the same partial body without waiting on a real socket.
        self.case = "early_close"
        try:
            return super().respond(connection, attempt)
        finally:
            self.case = "stall"


class FakeProvider:
    def __init__(self, role, calls, answer):
        self.role = role
        self.calls = 0
        self.history = calls
        self.answer = answer

    def complete(self, system, payload, schema):
        self.calls += 1
        self.history.append((self.role, deepcopy(payload), deepcopy(schema)))
        return self.answer(payload)


def diagnosis_answer(payload):
    failure = next(row for row in reversed(payload["history"]) if row["event"] == "FAILURE_DETECTED")
    evidence = failure
    if failure["symptom"] == "source_changed":
        diagnosis = "source_changed"
    elif payload.get("prefix_check") == "modified":
        diagnosis = "corrupt_partial"
        evidence = next(row for row in reversed(payload["history"]) if row["event"] == "PREFIX_CHECK")
    elif failure["attempt"] > 1 and failure["phase"] in ("response_header", "connect"):
        diagnosis = "reconnect_failure"
    elif failure["symptom"] == "recv timeout":
        diagnosis = "receive_timeout"
    else:
        diagnosis = "connection_closed"
    return {"diagnosis": diagnosis, "reason": "실패 단계와 저장된 부분을 확인했습니다.",
            "evidence_ids": [evidence["id"]]}


def recovery_answer(payload):
    observed = diagnosis_answer(payload)
    return {"action": payload["allowed_actions"][0], "wait_s": 0,
            "timeout_s": 1.0 if observed["diagnosis"] == "reconnect_failure" else 0.5,
            "reason": "관측한 장애를 근거로 조치합니다.", "evidence_ids": observed["evidence_ids"]}


def zai_only_answer(payload):
    return {**recovery_answer(payload), "diagnosis": diagnosis_answer(payload)["diagnosis"]}


def explanation_answer(payload):
    history = payload["history"]
    result = next(event for event in reversed(history) if event["event"] == "TRANSFER_RESULT")
    fault = next(event for event in reversed(history) if event["event"] in {"FAILURE_DETECTED", "PREFIX_CHECK"})
    action = next((event for event in reversed(history) if event["event"] in {"ACTION_APPLIED", "STOPPED"}), None)
    evidence = [fault["id"], result["id"]]
    if action:
        evidence.append(action["id"])
    observed = {event["diagnosis"] for event in payload["observed_errors"]}
    if "source_changed" in observed:
        message = "원본 파일이 바뀌어 전송을 중단했습니다."
    elif result["status"] == "stopped":
        message = "연결에 문제가 생겨 전송을 중단했습니다."
    elif result["status"] == "failed":
        message = "연결에 문제가 생겨 전송을 완료하지 못했습니다."
    elif "corrupt_partial" in observed:
        message = "저장된 일부가 손상되어 처음부터 다시 받아 전송을 마쳤습니다."
    elif "reconnect_failure" in observed:
        message = "다시 연결하는 데 실패했지만 다시 시도해 파일을 끝까지 받았습니다."
    elif "receive_timeout" in observed:
        message = "데이터가 제때 오지 않아 남은 부분을 이어받아 전송을 마쳤습니다."
    else:
        message = "전송 중 연결이 끊겨 남은 부분을 이어받아 전송을 마쳤습니다."
    return {"status": result["status"], "message": message, "evidence_ids": evidence}


EXAMPLE_DETAILS = {
    "problem": "파일을 받는 도중에 서버와의 연결이 끊겼습니다.",
    "recovery": "이미 받은 부분을 확인하고 다시 연결해 남은 부분만 받았습니다.",
    "outcome": "받은 파일이 원본과 같은지 확인하고 전송을 마쳤습니다.",
}


def explanation_with_details(payload):
    return {**explanation_answer(payload), "details": EXAMPLE_DETAILS.copy()}


class DualRecoveryTests(unittest.TestCase):
    def run_cases(self, *cases, diagnose=diagnosis_answer, choose=None, explain=explanation_answer,
                  mode="dual", fixture=MemoryFixture, on_progress=None, on_run=None):
        calls = []
        choose = choose or (recovery_answer if mode == "dual" else zai_only_answer)

        def answer_zai(payload):
            return (explain if payload["phase"] == "explanation" else choose)(payload)

        recovery = FakeProvider("zai", calls, answer_zai)
        diagnosis = FakeProvider("solar", calls, diagnose)
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        callbacks = {key: callback for key, callback in (("on_progress", on_progress), ("on_run", on_run))
                     if callback is not None}
        with patch.object(benchmark, "LocalFixture", fixture), patch.object(benchmark.time, "sleep"):
            folder = benchmark.run_suite(
                Path(workspace.name), cases, modes=(mode,), repeat=1,
                zai_provider=recovery, diagnosis_provider=diagnosis if mode == "dual" else None,
                **callbacks,
            )
        rows = {}
        for case in cases:
            run_dir = folder / f"{case}-01-{mode}"
            row = json.loads((run_dir / "summary.json").read_text(encoding="utf-8"))
            events = [json.loads(line) for line in (run_dir / "cycle.jsonl").read_text(encoding="utf-8").splitlines()]
            rows[case] = (row, events, run_dir)
        return rows, calls

    def test_normal_progress_moves_from_unknown_total_to_verified_completion(self):
        progress = []
        rows, calls = self.run_cases("normal", on_progress=progress.append)
        row, _, _ = rows["normal"]
        self.assertEqual(calls, [])
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(progress[0]["stage"], "connecting")
        self.assertIsNone(progress[0]["total_bytes"])
        self.assertEqual(progress[0]["received_bytes"], 0)
        self.assertEqual(progress[-1]["stage"], "completed")
        for update in progress:
            self.assertEqual((update["case"], update["mode"], update["run_id"], update["attempt"]),
                             ("normal", "dual", row["run_id"], 1))
        receiving = [update for update in progress if update["stage"] == "receiving"]
        self.assertTrue(receiving)
        self.assertTrue(all(update["total_bytes"] == benchmark.FILE_SIZE for update in receiving))
        verifying = next(update for update in progress if update["stage"] == "verifying")
        self.assertEqual(verifying["received_bytes"], benchmark.FILE_SIZE)
        self.assertEqual(progress[-1]["received_bytes"], benchmark.FILE_SIZE)

    def test_resume_progress_preserves_prefix_and_reports_api_stages_without_extra_calls(self):
        progress, completed = [], []
        prefix = benchmark.FILE_SIZE // 3

        def diagnose(payload):
            self.assertEqual(progress[-1]["stage"], "diagnosing")
            self.assertEqual(progress[-1]["received_bytes"], prefix)
            return diagnosis_answer(payload)

        def choose(payload):
            self.assertEqual(progress[-1]["stage"], "choosing_recovery")
            self.assertEqual(progress[-1]["received_bytes"], prefix)
            return {**recovery_answer(payload), "wait_s": 0.25}

        def explain(payload):
            self.assertEqual(progress[-1]["stage"], "explaining")
            self.assertEqual(progress[-1]["received_bytes"], benchmark.FILE_SIZE)
            return explanation_answer(payload)

        rows, calls = self.run_cases("early_close", diagnose=diagnose, choose=choose, explain=explain,
                                     on_progress=progress.append, on_run=completed.append)
        row, events, run_dir = rows["early_close"]
        self.assertEqual([item["run_id"] for item in completed], [row["run_id"]])
        self.assertEqual([(role, payload["phase"]) for role, payload, _ in calls],
                         [("solar", "diagnosis"), ("zai", "recovery"), ("zai", "explanation")])
        stages = [item["stage"] for item in progress]
        expected = ["checking_partial", "diagnosing", "choosing_recovery", "waiting_to_retry",
                    "reconnecting", "resuming", "verifying", "explaining", "completed"]
        self.assertEqual([stage for stage in dict.fromkeys(stages) if stage in expected], expected)
        resume = next(item for item in progress if item["stage"] == "resuming")
        self.assertEqual((resume["attempt"], resume["received_bytes"], resume["total_bytes"]),
                         (2, prefix, benchmark.FILE_SIZE))
        self.assertEqual(progress[-1]["received_bytes"], benchmark.FILE_SIZE)
        self.assertLessEqual(max(item["received_bytes"] for item in progress), benchmark.FILE_SIZE)
        self.assertTrue(row["transfer_verified"])
        baseline, _ = self.run_cases("early_close", choose=lambda payload: {**recovery_answer(payload), "wait_s": 0.25})
        _, baseline_trace, baseline_dir = baseline["early_close"]
        self.assertEqual([item["event"] for item in events], [item["event"] for item in baseline_trace])
        self.assertEqual({path.name for path in run_dir.iterdir()}, {path.name for path in baseline_dir.iterdir()})

    def test_restart_progress_resets_position_only_after_second_header(self):
        progress, before_header = [], []
        prefix = benchmark.FILE_SIZE // 3

        class ObserveSecondHeader(MemoryFixture):
            def respond(self, connection, attempt):
                if attempt == 2:
                    before_header.append(deepcopy(progress[-1]))
                return super().respond(connection, attempt)

        rows, _ = self.run_cases("corrupt_partial", fixture=ObserveSecondHeader, on_progress=progress.append)
        row, _, _ = rows["corrupt_partial"]
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["received_bytes"], benchmark.FILE_SIZE + prefix)
        self.assertEqual(len(before_header), 1)
        self.assertEqual(before_header[0]["received_bytes"], prefix)
        restart = next(item for item in progress if item["stage"] == "restarting")
        self.assertEqual((restart["attempt"], restart["received_bytes"], restart["total_bytes"]),
                         (2, 0, benchmark.FILE_SIZE))
        self.assertEqual(progress[-1]["received_bytes"], benchmark.FILE_SIZE)
        self.assertLessEqual(max(item["received_bytes"] for item in progress), benchmark.FILE_SIZE)

    def test_restart_write_failure_keeps_existing_file_position_in_progress(self):
        progress = []
        original_open = Path.open

        def deny_overwrite(path, mode="r", *args, **kwargs):
            if path.name == "received.bin.part" and mode == "wb" and path.exists():
                raise PermissionError("cannot overwrite partial transfer")
            return original_open(path, mode, *args, **kwargs)

        with patch.object(Path, "open", deny_overwrite):
            rows, _ = self.run_cases("corrupt_partial", mode="fixed", on_progress=progress.append)
        row, _, run_dir = rows["corrupt_partial"]
        saved = (run_dir / "received.bin.part").stat().st_size
        self.assertEqual(row["status"], "failed")
        self.assertEqual(saved, benchmark.FILE_SIZE // 3)
        self.assertNotIn("restarting", {update["stage"] for update in progress})
        self.assertEqual((progress[-1]["stage"], progress[-1]["received_bytes"]), ("failed", saved))

    def test_source_changed_progress_stops_at_intact_partial_file(self):
        progress, expected_prefix = [], []

        class RememberOriginal(MemoryFixture):
            def __enter__(self):
                with self.open_data() as source:
                    expected_prefix.append(source.read(self.cut))
                return super().__enter__()

        rows, _ = self.run_cases("changed_source", fixture=RememberOriginal, on_progress=progress.append)
        row, _, run_dir = rows["changed_source"]
        self.assertFalse(row["transfer_verified"])
        self.assertEqual(progress[-1]["stage"], "stopped")
        self.assertEqual(progress[-1]["total_bytes"], benchmark.FILE_SIZE)
        self.assertEqual(progress[-1]["received_bytes"], len(expected_prefix[0]))
        self.assertLessEqual(max(item["received_bytes"] for item in progress), len(expected_prefix[0]))
        self.assertNotIn("verifying", [item["stage"] for item in progress])
        self.assertFalse((run_dir / "received.bin").exists())
        self.assertEqual((run_dir / "received.bin.part").read_bytes(), expected_prefix[0])

    def assert_plain_result_message(self, row, *, source):
        self.assertEqual(row["result_message_source"], source)
        message = row["result_message"]
        self.assertRegex(message, r"[가-힣]")
        self.assertLessEqual(len(message), 90)
        self.assertTrue(message.endswith("."))
        self.assertNotRegex(message[:-1], r"[.!?\r\n]|\bE[0-9]{3}\b|SHA-256|timeout_s|PREFIX_CHECK")
        return message

    def assert_plain_result_details(self, row, *, source):
        self.assertEqual(row["result_details_source"], source)
        details = row["result_details"]
        self.assertEqual(set(details), {"problem", "recovery", "outcome"})
        for sentence in details.values():
            self.assertRegex(sentence, r"[가-힣]")
            self.assertLessEqual(len(sentence), 600)
            self.assertNotRegex(sentence, r"\bE[0-9]{3}\b|SHA-256|timeout_s|PREFIX_CHECK")
        return details

    def test_normal_transfer_makes_no_model_calls(self):
        for mode in ("dual", "zai"):
            with self.subTest(mode=mode):
                results, calls = self.run_cases("normal", mode=mode)
                row, _, _ = results["normal"]
                self.assertTrue(row["transfer_verified"])
                self.assertEqual(calls, [])
                self.assertEqual(row["zai_api_calls"], 0)
                self.assertEqual(row.get("solar_diagnosis_calls", 0), 0)
                self.assertEqual(row["zai_explanation_calls"], 0)
                self.assertIsNone(row["zai_explanation"])
                self.assert_plain_result_message(row, source="local")
                self.assert_plain_result_details(row, source="local")

    def test_disconnect_and_timeout_pass_solar_diagnosis_to_zai_before_recovery(self):
        for case, expected in (("early_close", "connection_closed"), ("stall", "receive_timeout")):
            with self.subTest(case=case):
                results, calls = self.run_cases(case)
                row, events, folder = results[case]
                self.assertEqual([(role, payload["phase"]) for role, payload, _ in calls],
                                 [("solar", "diagnosis"), ("zai", "recovery"), ("zai", "explanation")])
                _, diagnosis_request, diagnosis_schema = calls[0]
                _, recovery_request, recovery_schema = calls[1]
                self.assertEqual(diagnosis_request["phase"], "diagnosis")
                self.assertNotIn("allowed_actions", diagnosis_request)
                self.assertNotIn("case", diagnosis_request)
                self.assertNotIn("case", recovery_request)
                self.assertEqual(set(diagnosis_schema["required"]), {"diagnosis", "reason", "evidence_ids"})
                self.assertEqual(set(recovery_schema["required"]),
                                 {"action", "wait_s", "timeout_s", "reason", "evidence_ids"})
                diagnosis = recovery_request["solar_diagnosis"]
                self.assertEqual(diagnosis, diagnosis_answer(diagnosis_request))
                self.assertEqual(diagnosis["diagnosis"], expected)
                raw = [event for event in recovery_request["history"] if event["event"] == "FAILURE_DETECTED"]
                self.assertEqual([event["id"] for event in raw], diagnosis["evidence_ids"])
                applied = next(event for event in events if event["event"] == "ACTION_APPLIED")
                self.assertEqual((applied["source"], applied["plan"]["action"]), ("zai", "resume"))
                self.assertEqual(row["solar_last_diagnosis"], expected)
                self.assertEqual(row["solar_diagnoses"], [{"attempt": 1, **diagnosis}])
                self.assertEqual(row["solar_diagnosis_calls"], 1)
                self.assertEqual(row["zai_recovery_actions"], 1)
                self.assertEqual(row["zai_api_calls"], 1)
                self.assertEqual(row["summary_source"], "local")
                self.assertTrue(row["final_feedback_summary"])
                self.assertTrue(row["transfer_verified"])
                self.assertEqual((folder / "received.bin").stat().st_size, benchmark.FILE_SIZE)

    def test_failed_reconnect_supplies_new_evidence_to_zai(self):
        def wait_on_next_reconnect(payload):
            plan = recovery_answer(payload)
            if payload["attempt"] == 2:
                plan["wait_s"] = 1.25
            return plan

        results, calls = self.run_cases("reconnect_failure", choose=wait_on_next_reconnect)
        row, events, _ = results["reconnect_failure"]
        self.assertEqual([role for role, _, _ in calls], ["solar", "zai", "solar", "zai", "zai"])
        first_choice, second_choice = calls[1][1], calls[3][1]
        self.assertEqual(second_choice["failure_phase"], "response_header")
        self.assertIn("stop", first_choice["allowed_actions"])
        self.assertEqual(second_choice["allowed_actions"], ["resume"])
        first_diagnosis = first_choice["solar_diagnosis"]
        second_diagnosis = second_choice["solar_diagnosis"]
        self.assertEqual(first_diagnosis["diagnosis"], "connection_closed")
        self.assertEqual(second_diagnosis["diagnosis"], "reconnect_failure")
        self.assertNotEqual(first_diagnosis["evidence_ids"], second_diagnosis["evidence_ids"])
        applied = [event for event in events if event["event"] == "ACTION_APPLIED"]
        self.assertEqual([event["plan"]["timeout_s"] for event in applied], [0.5, 1.0])
        self.assertEqual(row["solar_diagnoses"], [{"attempt": 1, **first_diagnosis},
                                                 {"attempt": 2, **second_diagnosis}])
        self.assertEqual(row["solar_last_diagnosis"], "reconnect_failure")
        self.assertTrue(row["required_reconnect_retry"])
        self.assertTrue(row["transfer_verified"])
        facts = calls[-1][1]["completion_facts"]
        self.assertEqual(facts["expected_size"], benchmark.FILE_SIZE)
        self.assertEqual(facts["saved_bytes"], benchmark.FILE_SIZE)
        self.assertEqual(facts["received_bytes"], row["received_bytes"])
        self.assertEqual(facts["file_verified_s"], row["file_verified_s"])
        attempts = facts["attempts"]
        self.assertEqual([attempt["attempt"] for attempt in attempts], [1, 2, 3])
        self.assertEqual([attempt["offset"] for attempt in attempts], [0, benchmark.FILE_SIZE // 3, benchmark.FILE_SIZE // 3])
        self.assertTrue(attempts[0]["fault"])
        self.assertTrue(attempts[1]["fault"])
        self.assertFalse(attempts[2].get("fault"))
        self.assertEqual([attempt["saved_bytes"] for attempt in attempts[:2]], [benchmark.FILE_SIZE // 3] * 2)
        self.assertEqual([attempt["recovery"]["action"] for attempt in attempts[:2]], ["resume", "resume"])
        self.assertEqual([attempt["recovery"]["source"] for attempt in attempts[:2]], ["zai", "zai"])
        self.assertEqual([attempt["recovery"]["wait_s"] for attempt in attempts[:2]], [0, 1.25])
        self.assertEqual([attempt["recovery"]["timeout_s"] for attempt in attempts[:2]], [0.5, 1.0])
        detail = self.assert_plain_result_details(row, source="local")
        self.assertIn("이어받", detail["recovery"])
        self.assertRegex(detail["recovery"], r"1\.25\s*초")
        self.assertRegex(detail["outcome"], r"1,?048,?576\s*바이트")
        self.assertRegex(detail["outcome"], r"\d+\.\d+\s*초")

    def test_stop_after_first_failed_reconnect_is_rejected_in_dual_mode(self):
        def stop_after_first_reconnect(payload):
            plan = recovery_answer(payload)
            if payload["attempt"] == 2:
                self.assertEqual(payload["allowed_actions"], ["resume"])
                plan["action"] = "stop"
            return plan

        results, _ = self.run_cases("reconnect_failure", choose=stop_after_first_reconnect)
        row, events, _ = results["reconnect_failure"]
        failure = next(event for event in events
                       if event["event"] == "FAILURE_DETECTED" and event["attempt"] == 2)
        constraints = [event for event in events if event["event"] == "RECOVERY_CONSTRAINT"]
        self.assertEqual([event["evidence_id"] for event in constraints], [failure["id"]])
        applied = [event for event in events if event["event"] == "ACTION_APPLIED"]
        self.assertEqual([(event["source"], event["plan"]["action"]) for event in applied],
                         [("zai", "resume"), ("fallback", "resume")])
        self.assertEqual(row["zai_rejected_responses"], 1)
        self.assertEqual(row["zai_stop_decisions"], 0)
        self.assertEqual(row["fallbacks"], 1)
        self.assertTrue(row["required_reconnect_retry"])
        self.assertTrue(row["transfer_verified"])

    def test_standalone_zai_can_still_stop_after_first_failed_reconnect(self):
        def stop_after_first_reconnect(payload):
            plan = zai_only_answer(payload)
            if payload["attempt"] == 2:
                self.assertIn("stop", payload["allowed_actions"])
                plan["action"] = "stop"
            return plan

        results, _ = self.run_cases("reconnect_failure", choose=stop_after_first_reconnect, mode="zai")
        row, events, folder = results["reconnect_failure"]
        self.assertEqual(row["status"], "stopped")
        self.assertEqual(row["zai_stop_decisions"], 1)
        self.assertFalse(row["transfer_verified"])
        self.assertFalse(row.get("required_reconnect_retry", False))
        self.assertNotIn("RECOVERY_CONSTRAINT", [event["event"] for event in events])
        self.assertEqual((folder / "received.bin.part").stat().st_size, benchmark.FILE_SIZE // 3)

    def test_dual_zai_can_stop_after_later_reconnect_failure(self):
        class SecondReconnectFails(MemoryFixture):
            def respond(self, connection, attempt):
                if attempt == 3:
                    benchmark.recv_frame(connection)
                    return
                return super().respond(connection, attempt)

        def stop_after_next_reconnect(payload):
            plan = recovery_answer(payload)
            if payload["attempt"] == 3:
                self.assertIn("stop", payload["allowed_actions"])
                plan["action"] = "stop"
            return plan

        results, _ = self.run_cases("reconnect_failure", choose=stop_after_next_reconnect,
                                    fixture=SecondReconnectFails)
        row, events, _ = results["reconnect_failure"]
        self.assertEqual(row["status"], "stopped")
        self.assertEqual(row["zai_stop_decisions"], 1)
        self.assertEqual(row["retries"], 2)
        self.assertTrue(row["required_reconnect_retry"])
        self.assertEqual(sum(event["event"] == "RECOVERY_CONSTRAINT" for event in events), 1)

    def test_resume_after_body_disconnect_accepts_current_prefix_check_alone(self):
        def cite_only_prefix(payload):
            check = next(event for event in reversed(payload["history"]) if event["event"] == "PREFIX_CHECK")
            self.assertEqual(check["result"], "ok")
            return {**recovery_answer(payload), "evidence_ids": [check["id"]]}

        results, _ = self.run_cases("early_close", choose=cite_only_prefix)
        row, events, _ = results["early_close"]
        check = next(event for event in events if event["event"] == "PREFIX_CHECK")
        applied = next(event for event in events if event["event"] == "ACTION_APPLIED")
        self.assertEqual((applied["source"], applied["plan"]["action"]), ("zai", "resume"))
        self.assertEqual(applied["plan"]["evidence_ids"], [check["id"]])
        self.assertEqual(row["zai_recovery_actions"], 1)
        self.assertEqual(row["zai_rejected_responses"], 0)
        self.assertTrue(row["transfer_verified"])

    def test_failed_reconnect_rejects_prefix_check_alone(self):
        for position in (0, -1):
            with self.subTest(position=position):
                def cite_prefix_after_reconnect(payload):
                    answer = recovery_answer(payload)
                    if payload["attempt"] > 1:
                        checks = [event for event in payload["history"] if event["event"] == "PREFIX_CHECK"]
                        self.assertEqual(len(checks), 2)
                        answer["evidence_ids"] = [checks[position]["id"]]
                    return answer

                results, _ = self.run_cases("reconnect_failure", choose=cite_prefix_after_reconnect)
                row, events, _ = results["reconnect_failure"]
                applied = [event for event in events if event["event"] == "ACTION_APPLIED"]
                self.assertEqual([event["source"] for event in applied], ["zai", "fallback"])
                self.assertEqual(row["zai_rejected_responses"], 1)
                self.assertTrue(row["transfer_verified"])

    def test_corrupt_partial_disallows_resume_and_restarts(self):
        def unsafe_resume(payload):
            self.assertNotIn("resume", payload["allowed_actions"])
            return {**recovery_answer(payload), "action": "resume"}

        results, calls = self.run_cases("corrupt_partial", choose=unsafe_resume)
        row, events, _ = results["corrupt_partial"]
        self.assertEqual([role for role, _, _ in calls], ["solar", "zai", "zai"])
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["solar_last_diagnosis"], "corrupt_partial")
        self.assertEqual(row["zai_recovery_actions"], 0)
        self.assertEqual(row["fallbacks"], 1)
        applied = next(event for event in events if event["event"] == "ACTION_APPLIED")
        self.assertEqual((applied["source"], applied["plan"]["action"]), ("fallback", "restart"))
        self.assertEqual(row["received_bytes"], benchmark.FILE_SIZE + benchmark.FILE_SIZE // 3)

    def test_zai_can_propose_legal_restart_using_solar_corruption_diagnosis(self):
        results, calls = self.run_cases("corrupt_partial")
        row, events, _ = results["corrupt_partial"]
        self.assertEqual(row["solar_last_diagnosis"], "corrupt_partial")
        self.assertEqual(calls[1][1]["solar_diagnosis"]["diagnosis"], "corrupt_partial")
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["zai_recovery_actions"], 1)
        applied = next(event for event in events if event["event"] == "ACTION_APPLIED")
        self.assertEqual((applied["source"], applied["plan"]["action"]), ("zai", "restart"))

    def test_verified_prefix_blocks_an_unnecessary_restart(self):
        def unnecessary_restart(payload):
            self.assertNotIn("restart", payload["allowed_actions"])
            return {**recovery_answer(payload), "action": "restart"}

        results, _ = self.run_cases("early_close", choose=unnecessary_restart)
        row, events, _ = results["early_close"]
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["zai_rejected_responses"], 1)
        self.assertEqual(row["zai_api_errors"], 0)
        self.assertEqual(row["received_bytes"], benchmark.FILE_SIZE)
        applied = next(event for event in events if event["event"] == "ACTION_APPLIED")
        self.assertEqual((applied["source"], applied["plan"]["action"]), ("fallback", "resume"))

    def test_zai_only_mode_publishes_accepted_result_sentence(self):
        results, calls = self.run_cases("early_close", mode="zai")
        row, _, _ = results["early_close"]
        self.assertEqual([(role, payload["phase"]) for role, payload, _ in calls],
                         [("zai", "recovery"), ("zai", "explanation")])
        self.assertIn("diagnosis", calls[0][2]["required"])
        self.assertEqual(row["zai_last_diagnosis"], "connection_closed")
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["summary_source"], "local")
        self.assertIn("이어받기", row["final_feedback_summary"])
        self.assertEqual(row["zai_api_calls"], 1)
        self.assertEqual(row["zai_explanation_calls"], 1)
        self.assertEqual(row["zai_explanation"], explanation_answer(calls[-1][1]))
        self.assertEqual(self.assert_plain_result_message(row, source="zai"), row["zai_explanation"]["message"])
        self.assert_plain_result_details(row, source="local")

    def test_changed_source_guard_preserves_verified_prefix(self):
        results, calls = self.run_cases("changed_source")
        row, events, folder = results["changed_source"]
        self.assertEqual(row["status"], "stopped")
        self.assertFalse(row["transfer_verified"])
        self.assertEqual(row["retries"], 1)
        self.assertFalse((folder / "received.bin").exists())
        self.assertEqual((folder / "received.bin.part").stat().st_size, benchmark.FILE_SIZE // 3)
        self.assertTrue(any(event.get("symptom") == "source_changed" for event in events))
        self.assertEqual([role for role, _, _ in calls], ["solar", "zai", "solar", "zai", "zai"])
        self.assertEqual(calls[2][1]["symptom"], "source_changed")
        self.assertEqual(calls[3][1]["allowed_actions"], ["stop"])
        self.assertEqual(calls[3][1]["solar_diagnosis"]["diagnosis"], "source_changed")
        self.assertEqual(row["solar_last_diagnosis"], "source_changed")
        self.assertEqual(row["summary_source"], "local")
        self.assertEqual(row["zai_explanation"]["status"], "stopped")
        self.assertEqual(calls[-1][1]["transfer_status"], "stopped")
        self.assertIn("원본 파일이 바뀌어", self.assert_plain_result_message(row, source="zai"))
        details = self.assert_plain_result_details(row, source="local")
        self.assertIn("원본", details["problem"])
        self.assertRegex(details["outcome"], "중단|멈췄")
        self.assertRegex(details["outcome"], r"349,?525\s*바이트")
        facts = calls[-1][1]["completion_facts"]
        self.assertEqual(facts["saved_bytes"], benchmark.FILE_SIZE // 3)
        self.assertEqual(facts["received_bytes"], benchmark.FILE_SIZE // 3)
        self.assertTrue(facts["partial_file_present"])
        self.assertIsNone(facts["file_verified_s"])

    def test_zai_failure_uses_verified_fallback_and_retains_solar_diagnosis(self):
        def unavailable(_):
            raise ZaiError(429, "too_many_requests", "Z.ai HTTP 429 (too_many_requests)")

        results, calls = self.run_cases("early_close", choose=unavailable)
        row, events, _ = results["early_close"]
        self.assertEqual([role for role, _, _ in calls], ["solar", "zai"])
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["zai_recovery_actions"], 0)
        self.assertEqual(row["fallbacks"], 1)
        self.assertEqual(row["zai_api_errors"], 1)
        self.assertEqual(row["solar_diagnosis_errors"], 0)
        self.assertEqual(row["solar_last_diagnosis"], "connection_closed")
        self.assertEqual(row["summary_source"], "local")
        self.assertEqual(row["zai_explanation_calls"], 0)
        self.assertIsNone(row["zai_explanation"])
        self.assert_plain_result_message(row, source="local")
        applied = next(event for event in events if event["event"] == "ACTION_APPLIED")
        self.assertEqual((applied["source"], applied["plan"]["action"]), ("fallback", "resume"))

    def test_solar_failure_sends_raw_observation_to_zai(self):
        def unavailable(_):
            raise SolarError(429, "too_many_requests", "Solar HTTP 429 (too_many_requests)")

        results, calls = self.run_cases("early_close", diagnose=unavailable)
        row, _, _ = results["early_close"]
        self.assertEqual([role for role, _, _ in calls], ["solar", "zai", "zai"])
        self.assertIsNone(calls[1][1]["solar_diagnosis"])
        self.assertEqual(calls[1][1]["symptom"], "connection closed")
        self.assertTrue(any(event["event"] == "FAILURE_DETECTED" for event in calls[1][1]["history"]))
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["zai_recovery_actions"], 1)
        self.assertEqual(row["zai_api_errors"], 0)
        self.assertEqual(row["solar_diagnosis_calls"], 1)
        self.assertEqual(row["solar_diagnosis_errors"], 1)
        self.assertIn("too_many_requests", row["solar_diagnosis_error_code"])
        self.assertEqual(row["solar_diagnoses"], [])
        self.assertEqual(row["summary_source"], "local")

    def test_invalid_solar_diagnosis_or_unsupported_citation_is_not_forwarded(self):
        def wrong_diagnosis(payload):
            return {**diagnosis_answer(payload), "diagnosis": "source_changed"}

        def wrong_citation(payload):
            started = next(event for event in payload["history"] if event["event"] == "ATTEMPT_STARTED")
            return {**diagnosis_answer(payload), "evidence_ids": [started["id"]]}

        for answer in (wrong_diagnosis, wrong_citation):
            with self.subTest(answer=answer.__name__):
                results, calls = self.run_cases("early_close", diagnose=answer)
                row, _, _ = results["early_close"]
                self.assertIsNone(calls[1][1]["solar_diagnosis"])
                self.assertEqual(calls[1][1]["symptom"], "connection closed")
                self.assertTrue(row["transfer_verified"])
                self.assertEqual(row["zai_recovery_actions"], 1)
                self.assertEqual(row["solar_diagnosis_rejections"], 1)
                self.assertEqual(row["solar_diagnosis_errors"], 0)
                self.assertEqual(row["solar_diagnoses"], [])

    def test_second_solar_failure_does_not_forward_the_previous_diagnosis(self):
        def fail_second_attempt(payload):
            if payload["attempt"] == 2:
                raise SolarError(503, "unavailable", "Solar HTTP 503 (unavailable)")
            return diagnosis_answer(payload)

        results, calls = self.run_cases("reconnect_failure", diagnose=fail_second_attempt)
        row, _, _ = results["reconnect_failure"]
        self.assertEqual(calls[1][1]["solar_diagnosis"]["diagnosis"], "connection_closed")
        self.assertIsNone(calls[3][1]["solar_diagnosis"])
        self.assertEqual(calls[3][1]["failure_phase"], "response_header")
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["zai_recovery_actions"], 2)
        self.assertEqual(row["solar_diagnosis_errors"], 1)

    def test_final_explanation_receives_actual_actions_and_verified_result(self):
        results, calls = self.run_cases("early_close")
        row, events, folder = results["early_close"]
        role, payload, schema = calls[-1]
        self.assertEqual((role, payload["phase"]), ("zai", "explanation"))
        self.assertEqual(set(schema["required"]), {"status", "message", "evidence_ids", "details"})
        details_schema = schema["properties"]["details"]
        self.assertEqual(set(details_schema["required"]), {"problem", "recovery", "outcome"})
        self.assertEqual(payload["transfer_status"], "success")
        self.assertTrue(payload["transfer_verified"])
        self.assertEqual(payload["retries"], 1)
        self.assertEqual(payload["fallbacks"], 0)
        self.assertEqual(payload["observed_errors"], row["observed_errors"])
        history = {event["event"]: event for event in payload["history"]}
        self.assertEqual(history["ACTION_APPLIED"]["action"], "resume")
        self.assertTrue(history["FINAL_VALIDATION"]["hash_match"])
        result = next(event for event in events if event["event"] == "TRANSFER_RESULT")
        local_summary = next(event for event in events if event["event"] == "FINAL_FEEDBACK")
        explanation_input = next(event for event in events
                                 if event["event"] == "PLANNER_INPUT" and event["phase"] == "explanation")
        explanation_event = next(event for event in events if event["event"] == "ZAI_EXPLANATION")
        self.assertEqual(history["TRANSFER_RESULT"]["id"], result["id"])
        self.assertLess(events.index(result), events.index(local_summary))
        self.assertLess(events.index(local_summary), events.index(explanation_input))
        self.assertEqual(explanation_event["input_id"], explanation_input["id"])
        self.assertTrue(explanation_event["accepted"])
        self.assertEqual(row["zai_explanation"], explanation_answer(payload))
        self.assertEqual(self.assert_plain_result_message(row, source="zai"), row["zai_explanation"]["message"])
        self.assert_plain_result_details(row, source="local")
        self.assertEqual(row["zai_api_calls"], 1)
        self.assertEqual(row["zai_explanation_calls"], 1)
        self.assertEqual(row["zai_explanation_errors"], 0)
        self.assertEqual((folder / "received.bin").stat().st_size, benchmark.FILE_SIZE)

    def test_same_final_explanation_publishes_three_model_details_in_both_modes(self):
        for mode in ("dual", "zai"):
            with self.subTest(mode=mode):
                results, calls = self.run_cases("early_close", mode=mode, explain=explanation_with_details)
                row, _, _ = results["early_close"]
                self.assertEqual(self.assert_plain_result_details(row, source="zai"), EXAMPLE_DETAILS)
                self.assertEqual(self.assert_plain_result_message(row, source="zai"), row["zai_explanation"]["message"])
                zai_phases = [payload["phase"] for role, payload, _ in calls if role == "zai"]
                self.assertEqual(zai_phases, ["recovery", "explanation"])
                self.assertEqual(row["zai_api_calls"], 1)
                self.assertEqual(row["zai_explanation_calls"], 1)

    def test_expanded_reconnect_explanation_keeps_grounded_steps_and_decimal_time(self):
        details = {
            "problem": ("첫 연결은 파일 전체를 받기 전에 끊겼습니다. 저장해 둔 일부는 그대로 남아 있었습니다. "
                        "다시 연결하려 했을 때 서버 응답을 받지 못했습니다."),
            "recovery": ("받아 둔 부분이 손상되지 않았는지 먼저 확인했습니다. "
                         "이미 받은 부분은 그대로 두고 남은 부분부터 받도록 다시 연결했습니다. "
                         "첫 재접속에서는 응답을 받지 못해 한 번 더 연결을 시도했습니다. "
                         "다음에는 응답을 기다리는 시간을 1.0초로 늘렸습니다. "
                         "연결이 복구되자 앞에서 받은 부분에 남은 데이터를 이어 붙였습니다."),
            "outcome": "마지막에 받은 파일이 서버 원본과 일치하는지 확인했습니다. 파일을 모두 받았습니다.",
        }

        def expanded_explanation(payload):
            return {**explanation_answer(payload), "details": details}

        results, _ = self.run_cases("reconnect_failure", explain=expanded_explanation)
        row, _, _ = results["reconnect_failure"]
        self.assertGreater(len(details["recovery"]), 150)
        self.assertEqual(self.assert_plain_result_details(row, source="zai"), details)
        self.assertEqual(row["zai_explanation_calls"], 1)

    def test_invalid_details_fall_back_without_discarding_the_accepted_sentence(self):
        invalid_details = {
            "missing_key": {key: value for key, value in EXAMPLE_DETAILS.items() if key != "recovery"},
            "extra_key": {**EXAMPLE_DETAILS, "additional": "추가 항목입니다."},
            "too_long": {**EXAMPLE_DETAILS, "problem": "전송 과정에서 나타난 일을 확인하고 " * 40 + "대응했습니다."},
            "too_many_sentences": {**EXAMPLE_DETAILS, "problem": " ".join(["연결에 문제가 생겼습니다."] * 6)},
            "technical_word": {**EXAMPLE_DETAILS, "problem": "타임아웃이 여러 번 발생했습니다."},
            "log_id": {**EXAMPLE_DETAILS, "recovery": "근거 E003을 보고 파일을 이어받았습니다."},
            "wrong_outcome": {**EXAMPLE_DETAILS, "outcome": "전송을 중단했습니다."},
        }
        for label, details in invalid_details.items():
            with self.subTest(error=label):
                def with_invalid_details(payload):
                    return {**explanation_answer(payload), "details": details}

                results, calls = self.run_cases("early_close", explain=with_invalid_details)
                row, _, _ = results["early_close"]
                expected_message = explanation_answer(calls[-1][1])["message"]
                self.assertEqual(self.assert_plain_result_message(row, source="zai"), expected_message)
                self.assertNotEqual(self.assert_plain_result_details(row, source="local"), details)
                self.assertEqual(row["zai_explanation_calls"], 1)
                self.assertTrue(row["transfer_verified"])

    def test_invalid_explanation_keeps_verified_result_and_local_message(self):
        invalid_answers = {
            "wrong_status": lambda answer, history: {**answer, "status": "stopped"},
            "wrong_message_outcome": lambda answer, history: {
                **answer, "message": "전송 중 연결이 끊겨 전송을 중단했습니다.",
            },
            "no_transfer_result": lambda answer, history: {**answer, "evidence_ids": [
                event_id for event_id in answer["evidence_ids"] if history[event_id] != "TRANSFER_RESULT"
            ]},
            "no_fault": lambda answer, history: {**answer, "evidence_ids": [
                event_id for event_id in answer["evidence_ids"]
                if history[event_id] not in {"FAILURE_DETECTED", "PREFIX_CHECK"}
            ]},
            "no_actual_action": lambda answer, history: {**answer, "evidence_ids": [
                event_id for event_id in answer["evidence_ids"] if history[event_id] != "ACTION_APPLIED"
            ]},
            "nonexistent_evidence": lambda answer, history: {**answer, "evidence_ids": [*answer["evidence_ids"], "E999"]},
        }
        for label, invalidate in invalid_answers.items():
            with self.subTest(error=label):
                def invalid_explanation(payload):
                    history = {event["id"]: event["event"] for event in payload["history"]}
                    return invalidate(explanation_with_details(payload), history)

                results, _ = self.run_cases("early_close", explain=invalid_explanation)
                row, _, folder = results["early_close"]
                self.assertEqual(row["status"], "success")
                self.assertTrue(row["transfer_verified"])
                self.assertEqual(row["summary_source"], "local")
                self.assertIn("이어받", self.assert_plain_result_message(row, source="local"))
                self.assert_plain_result_details(row, source="local")
                self.assertEqual(row["zai_explanation_calls"], 1)
                self.assertIsNone(row["zai_explanation"])
                self.assertTrue(row["zai_explanation_error"])
                self.assertEqual((folder / "received.bin").stat().st_size, benchmark.FILE_SIZE)

    def test_explanation_with_extra_text_or_log_fields_uses_local_sentence(self):
        invalid_messages = {
            "too_long": "전송 중 연결이 끊겼지만 " * 10 + "전송을 마쳤습니다.",
            "line_break": "전송 중 연결이 끊겼지만\n이어받아 전송을 마쳤습니다.",
            "second_sentence": "전송 중 연결이 끊겼습니다. 이어받아 전송을 마쳤습니다.",
            "event_id": "전송 중 연결이 끊긴 E003 기록을 확인하고 이어받아 전송을 마쳤습니다.",
            "log_field": "전송 중 연결이 끊겨 timeout_s 값을 바꿔 전송을 마쳤습니다.",
            "technical_term": "전송 중 타임아웃이 발생해 다시 받아 전송을 마쳤습니다.",
            "missing_period": "전송 중 연결이 끊겼지만 이어받아 전송을 마쳤습니다",
        }
        for label, message in invalid_messages.items():
            with self.subTest(error=label):
                def invalid_explanation(payload):
                    return {**explanation_answer(payload), "message": message}

                results, _ = self.run_cases("early_close", explain=invalid_explanation)
                row, _, _ = results["early_close"]
                self.assertTrue(row["transfer_verified"])
                self.assertEqual(row["zai_explanation_calls"], 1)
                self.assertIsNone(row["zai_explanation"])
                self.assertTrue(row["zai_explanation_error"])
                fallback = self.assert_plain_result_message(row, source="local")
                self.assertNotEqual(fallback, message)
                self.assertIn("이어받", fallback)

    def test_explanation_api_failure_preserves_verified_file(self):
        def unavailable(_):
            raise ZaiError(503, "service_unavailable", "Z.ai HTTP 503 (service_unavailable)")

        results, _ = self.run_cases("early_close", explain=unavailable)
        row, _, folder = results["early_close"]
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["zai_api_calls"], 1)
        self.assertEqual(row["zai_api_errors"], 0)
        self.assertEqual(row["zai_explanation_calls"], 1)
        self.assertEqual(row["zai_explanation_errors"], 1)
        self.assertIn("service_unavailable", row["zai_explanation_error"])
        self.assertIsNone(row["zai_explanation"])
        self.assertIn("이어받", self.assert_plain_result_message(row, source="local"))
        self.assert_plain_result_details(row, source="local")
        self.assertEqual((folder / "received.bin").stat().st_size, benchmark.FILE_SIZE)

    def test_temporary_selection_failure_still_explains_successful_fallback(self):
        def temporarily_unavailable(_):
            raise ZaiError(429, "1305", "Z.ai HTTP 429 (1305)")

        results, calls = self.run_cases("early_close", choose=temporarily_unavailable)
        row, _, _ = results["early_close"]
        self.assertTrue(row["transfer_verified"])
        self.assertEqual(row["zai_api_errors"], 1)
        self.assertEqual(row["zai_explanation_calls"], 1)
        self.assertEqual(row["zai_explanation_errors"], 0)
        self.assertEqual(row["zai_explanation"]["status"], "success")
        self.assertEqual(calls[-1][1]["fallbacks"], 1)
        action = next(event for event in calls[-1][1]["history"] if event["event"] == "ACTION_APPLIED")
        self.assertEqual(action["source"], "fallback")


if __name__ == "__main__":
    unittest.main()
