"""V5 파일 전송 결과, 진단, 재접속 전 검증의 회귀 테스트."""
from __future__ import annotations

import hashlib
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import compare_recovery
import ftclient
from demo import load_jsonl
from packet_capture import summarize_packets
from test_recovery_strategy import MemoryConnection
from transfer_observation import summarize_transfer


BASE = pathlib.Path(__file__).resolve().parent
DATA = b"V5 transfer recovery checkpoint"
CUT = 7


class ObservationTest(unittest.TestCase):
    def test_loopback_normal_delayed_interrupted_and_timeout(self):
        # The runner uses one consecutive port per case. Find a free block.
        cases = ("normal", "delayed", "early_close", "stall", "insufficient")
        for _ in range(20):
            with socket.socket() as first:
                first.bind(("127.0.0.1", 0))
                port = first.getsockname()[1]
                if port + len(cases) > 65536:
                    continue
                checks = []
                try:
                    for offset in range(1, len(cases)):
                        candidate = socket.socket()
                        checks.append(candidate)
                        candidate.bind(("127.0.0.1", port + offset))
                    break
                except OSError:
                    continue
                finally:
                    for candidate in checks:
                        candidate.close()
        else:
            self.fail("No free consecutive loopback test ports")

        with tempfile.TemporaryDirectory() as directory:
            run = subprocess.run(
                [sys.executable, str(BASE / "observe_run.py"), "--case", *cases,
                 "--size", "262144", "--port", str(port), "--art-dir", directory],
                capture_output=True, encoding="utf-8", timeout=30,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertIn("[client] 재시도 대기: 256 KiB 중 33.3% 저장 · 0.5초 뒤 2/10 시도", run.stdout)
            runs = [json.loads(path.read_text(encoding="utf-8"))
                    for path in pathlib.Path(directory).glob("*/run_meta.json")]
            by_case = {run_meta["case"]: run_meta for run_meta in runs}

        self.assertEqual(set(by_case), set(cases))
        expected = {
            "normal": "normal_completion", "delayed": "delayed_completion",
            "early_close": "application_recovery", "stall": "application_recovery",
            "insufficient": "insufficient_evidence",
        }
        for case, classification in expected.items():
            with self.subTest(case=case):
                row = by_case[case]
                result = row["transfer_result"]
                self.assertEqual(result["status"], "success")
                self.assertTrue(result["size_match"] and result["hash_match"])
                self.assertEqual(row["diagnosis"]["classification"], classification)

        normal = by_case["normal"]["observation"]
        delayed = by_case["delayed"]["observation"]
        self.assertGreater(normal["elapsed_s"], 0)
        self.assertGreater(delayed["elapsed_s"], normal["elapsed_s"])
        self.assertGreaterEqual(delayed["max_recv_interval_s"], 0.5)
        self.assertGreaterEqual(delayed["max_stall_s"], 0.5)
        self.assertEqual(delayed["bytes_received"], 262144)
        for observation in (normal, delayed):
            self.assertEqual(observation["connection_count"], 1)
            self.assertEqual(observation["reconnect_count"], 0)
            self.assertEqual(observation["retransmission"]["status"], "not_requested")
            self.assertIsNone(observation["retransmission"]["server_payload_count"])
        for case in ("early_close", "stall"):
            self.assertEqual(by_case[case]["observation"]["reconnect_count"], 1)
            self.assertEqual(by_case[case]["resume_offset"], 262144 // 3)
            timing = by_case[case]["recovery_timing"]
            self.assertTrue(timing["success"])
            self.assertGreater(timing["stages_ms"]["retry_delay"], 0)
            self.assertEqual(timing["recovery_elapsed_ms"], timing["recovery_total_ms"])
            self.assertGreaterEqual(timing["transfer_total_ms"], timing["recovery_total_ms"])
            self.assertAlmostEqual(sum(timing["stages_ms"].values()),
                                   timing["recovery_total_ms"], delta=0.001)
        for case in ("normal", "delayed"):
            timing = by_case[case]["recovery_timing"]
            self.assertTrue(timing["success"])
            self.assertGreater(timing["transfer_total_ms"], 0)
            self.assertIsNone(timing["recovery_total_ms"])
        self.assertIsNone(by_case["insufficient"].get("recovery_timing"))

    def test_tcp_recovery_requires_matching_server_payload_and_success(self):
        def packet(frame, stream, source, target, flags, size, retrans="", spurious=""):
            return "\t".join(map(str, (frame, 1700000000, stream, source, flags,
                                       retrans, "", spurious, target, size)))

        port, client = 9280, 50001
        base_packets = [
            packet(1, 0, client, port, "0x02", 0),
            packet(2, 0, port, client, "0x12", 0),
            packet(3, 0, port, client, "0x18", 100),
            packet(4, 0, port, client, "0x18", 100, spurious="1"),
            packet(5, 0, client, port, "0x18", 20, retrans="1"),
            packet(6, 1, 50002, port, "0x02", 0),
            packet(7, 1, port, 50002, "0x12", 0),
            packet(8, 1, port, 50002, "0x18", 100, retrans="1"),
        ]
        retransmission = packet(9, 0, port, client, "0x18", 100, retrans="1")
        rows = [
            {"source": "client_app", "event": "CONNECT_ATTEMPT", "attempt": 0},
            {"source": "client_app", "event": "CONNECTED", "attempt": 0, "local_port": client,
             "evidence_id": "E002"},
            {"source": "client_app", "event": "BODY_RECEIVE_STATS", "attempt": 0,
             "bytes_received": 100, "recv_count": 1, "recv_interval_count": 0,
             "max_stall_s": 0.01},
            {"source": "transfer_runner", "event": "FINAL_RESULT", "status": "success",
             "evidence_id": "E004"},
        ]
        for records, expected, count in (
            (base_packets, "normal_completion", 1),
            ([*base_packets, retransmission], "tcp_recovery_observed", 2),
        ):
            with self.subTest(expected=expected):
                summary = summarize_packets("\n".join(records), port)
                observation, diagnosis = summarize_transfer(rows, summary, capture_status="ready")
                self.assertEqual(observation["retransmission"]["tcp_streams"], [0])
                self.assertEqual(observation["retransmission"]["server_payload_count"], count)
                self.assertEqual(diagnosis["classification"], expected)
                self.assertIn("P4", diagnosis["evidence_ids"])
                if expected == "tcp_recovery_observed":
                    self.assertIn("P9", diagnosis["evidence_ids"])
                    self.assertIn("E002", diagnosis["evidence_ids"])

        rows[-1]["status"] = "failed"
        _, diagnosis = summarize_transfer(rows, summary, capture_status="ready")
        self.assertEqual(diagnosis["classification"], "failure")


class RecoveryVerificationTest(unittest.TestCase):
    def run_client(self, *, mutate=False, connect_errors=0, retries=3, digest=None,
                   retry_delay=1, activity=None):
        offsets = []
        connections = 0
        if activity is None:
            activity = Mock()
        digest = digest or hashlib.sha256(DATA).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            folder = pathlib.Path(directory)
            out = folder / "received.bin"
            part = out.with_suffix(".bin.part")

            def connect(address, timeout):
                nonlocal connections
                self.assertEqual(address[0], "127.0.0.1")
                connections += 1
                if connections <= connect_errors:
                    raise ConnectionRefusedError("test server temporarily down")
                first = not offsets

                def respond(offset):
                    offsets.append(offset)
                    body = DATA[:CUT] if first else DATA[offset:]
                    header = json.dumps({"status": "ok", "file_id": "test.bin",
                                         "offset": offset, "size": len(DATA),
                                         "sha256": digest}).encode()
                    return len(header).to_bytes(4, "big") + header + body

                def after_close():
                    if first and mutate:
                        part.write_bytes(b"!" + DATA[1:CUT])  # Length stays the same.

                return MemoryConnection(respond, after_close)

            argv = ["ftclient.py", "--port", "9240", "--file-id", "test.bin",
                    "--output", str(out), "--log-dir", str(folder), "--retries", str(retries),
                    "--retry-delay", str(retry_delay)]
            with patch.object(sys, "argv", argv), patch.object(
                    ftclient.socket, "create_connection", side_effect=connect), patch(
                    "recovery.time.sleep", activity.sleep), patch("builtins.print", activity.print):
                rc = ftclient.main()
            events = load_jsonl(folder / "client.jsonl")
            delays = [call.args[0] for call in activity.sleep.call_args_list]
            final = out.read_bytes() if out.is_file() else None
            partial = part.read_bytes() if part.is_file() else None
        return rc, offsets, delays, events, final, partial

    def test_same_size_corruption_forces_clean_restart(self):
        rc, offsets, _, events, final, part = self.run_client(mutate=True)
        self.assertEqual((rc, offsets, final, part), (0, [0, 0], DATA, None))
        overrides = [row for row in events if row["event"] == "RECOVERY_OVERRIDE"]
        self.assertEqual([row["validation"] for row in overrides], ["sha256_mismatch"])
        self.assertEqual([row["discarded_bytes"] for row in events
                          if row["event"] == "RESTART_RESET"], [CUT])

    def test_transport_retry_limit_and_delay_cap(self):
        activity = Mock()
        rc, offsets, delays, events, final, part = self.run_client(connect_errors=10, retries=4,
                                                                  activity=activity)
        self.assertEqual((rc, offsets, delays, final, part), (1, [], [1, 2, 4, 4], None, None))
        self.assertEqual([row["attempt"] for row in events if row["event"] == "CONNECT_ATTEMPT"],
                         list(range(5)))
        self.assertEqual(sum(row["event"] == "GAVE_UP" for row in events), 1)
        messages = [call.args[0] for call in activity.print.call_args_list]
        waits = [msg for msg in messages if msg.startswith("[client] 재시도 대기:")]
        self.assertEqual(waits, [f"[client] 재시도 대기: 받은 데이터 없음 · {delay}초 뒤 {number}/5 시도"
                                 for number, delay in enumerate([1, 2, 4, 4], 2)])
        self.assertIn("이어받을 데이터가 없습니다.", messages[-1])

    def test_wait_notice_precedes_sleep_and_next_attempt(self):
        activity = Mock()
        rc, offsets, _, _, final, _ = self.run_client(retries=1, retry_delay=0.5, activity=activity)
        self.assertEqual((rc, offsets, final), (0, [0, CUT], DATA))
        timeline = [(call[0], call.args[0]) for call in activity.mock_calls
                    if call[0] == "sleep" or call.args[0].startswith(
                        ("[client] 접속 시도 ", "[client] 재시도 대기:", "[client] 전송 종료:"))]
        self.assertEqual(timeline, [
            ("print", "[client] 접속 시도 1/2"),
            ("print", "[client] 재시도 대기: 31바이트 중 22.6% 저장 · 0.5초 뒤 2/2 시도"),
            ("sleep", 0.5),
            ("print", "[client] 접속 시도 2/2"),
        ])

    def test_completed_transfer_stops_before_custom_attempt_limit(self):
        rc, offsets, _, events, final, _ = self.run_client(retries=5)
        self.assertEqual((rc, offsets, final), (0, [0, CUT], DATA))
        self.assertEqual([(row["attempt"], row["attempt_number"], row["max_attempts"])
                          for row in events if row["event"] == "CONNECT_ATTEMPT"],
                         [(0, 1, 6), (1, 2, 6)])
        names = [row["event"] for row in events]
        self.assertEqual(names.count("RECOVERY_TIMING"), 1)
        timing_index = names.index("RECOVERY_TIMING")
        self.assertLess(names.index("CLIENT_DONE"), timing_index)
        self.assertTrue(events[timing_index]["success"])
        self.assertGreater(events[timing_index]["recovery_total_ms"], 0)

    def test_final_hash_is_required_even_with_a_valid_checkpoint(self):
        rc, offsets, _, events, final, part = self.run_client(digest="0" * 64)
        self.assertEqual((rc, offsets, final, part), (1, [0, CUT], None, DATA))
        self.assertTrue(any(row["event"] == "RESUME_PREFIX_VERIFIED" for row in events))
        self.assertTrue(any(row["event"] == "SHA256_MISMATCH" for row in events))
        timing = next(row for row in events if row["event"] == "RECOVERY_TIMING")
        self.assertFalse(timing["success"])
        self.assertIsNone(timing["recovery_total_ms"])
        self.assertGreater(timing["recovery_elapsed_ms"], 0)

    def test_comparison_keeps_legacy_interval_and_full_recovery_time_separate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            source, out = root / "source.bin", root / "received.bin"
            source.write_bytes(DATA)
            out.write_bytes(DATA)
            records = (
                {"event": "INTERRUPTED", "mono": 5.0, "saved_bytes": CUT},
                {"event": "RECONNECTED", "mono": 5.5},
                {"event": "REQUEST", "mono": 5.5, "offset": CUT},
                {"event": "TRANSFER_COMPLETED", "mono": 5.54},
                {"event": "RECOVERY_TIMING", "success": True,
                 "recovery_total_ms": 620.0, "recovery_elapsed_ms": 620.0,
                 "transfer_total_ms": 750.0, "stages_ms": {"retry_delay": 500.0,
                                                          "overhead": 120.0}},
            )
            (root / "client.jsonl").write_text(
                "".join(json.dumps(row) + "\n" for row in records), encoding="utf-8")
            metrics = compare_recovery.collect_metrics("resume", source, out, [], root, 0)

        self.assertEqual(metrics["recovery_ms"], 40.0)
        self.assertEqual(metrics["recovery_total_ms"], 620.0)
        self.assertEqual(metrics["stages_ms"]["retry_delay"], 500.0)


if __name__ == "__main__":
    unittest.main()
