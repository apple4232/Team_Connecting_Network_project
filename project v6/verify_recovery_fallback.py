"""Real loopback TCP with injected API failures; never calls an external model."""
from __future__ import annotations

import argparse
from contextlib import redirect_stdout
import json
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "app"))
import ftclient
import solar_recovery
from demo import load_jsonl, make_test_file, wait_server_ready
from ftprotocol import JsonlLog, sha256_file
from recovery_timing import timing_from_events


def verify(out):
    out.mkdir(parents=True, exist_ok=False)
    source = out / "sample.bin"
    size = 1 << 20
    make_test_file(source, size, 20261210)
    rows = []
    for case in ("early_close", "stall"):
        for fault in ("api_timeout", "invalid_json", "missing_key"):
            run = out / f"{case}-{fault}"
            logs = run / "logs"
            logs.mkdir(parents=True)
            command = [sys.executable, str(ROOT / "app" / "ftserver.py"), "--port", "0", "--file", str(source),
                       "--inject-at", str(size // 3), "--log-dir", str(logs)]
            if case == "stall":
                command += ["--stall-seconds", "1.1"]
            flags = subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
            with (run / "server_stdout.txt").open("w", encoding="utf-8") as stream:
                proc = subprocess.Popen(command, stdout=stream, stderr=subprocess.STDOUT, creationflags=flags)
            try:
                port = wait_server_ready(proc, run / "server_stdout.txt", timeout=5)
                args = argparse.Namespace(host="127.0.0.1", port=port, file_id=source.name, retries=3,
                                          timeout=0.5 if case == "stall" else 5.0, retry_delay=0.1,
                                          recovery_mode="resume", strategy_source="solar",
                                          solar_key="" if fault == "missing_key" else "injected-test-key")
                kwargs = {"side_effect": TimeoutError("injected API timeout")} if fault == "api_timeout" else {
                    "return_value": {"content": "{"}}
                received = run / "received.bin"
                with patch.object(solar_recovery, "call_solar", **kwargs) as api, \
                        (run / "client_stdout.txt").open("w", encoding="utf-8") as stream, redirect_stdout(stream):
                    code = ftclient.transfer(received, run / "received.bin.part",
                                             JsonlLog(logs / "client.jsonl", "client", "observation"), args)
                events = load_jsonl(logs / "client.jsonl")
                decisions = [e for e in events if e["event"] == "RECOVERY_DECISION"]
                interruptions = [e for e in events if e["event"] == "INTERRUPTED"]
                actual = received.is_file() and received.stat().st_size == size and sha256_file(received) == sha256_file(source)
                row = {"case": case, "injected_api_fault": fault, "client_exit": code,
                       "file_size": size, "hash_and_size_match": actual,
                       "api_fixture_calls": api.call_count, "real_api_calls": 0,
                       "fallback_applied": bool(decisions) and all(e["source"] == "fallback" for e in decisions),
                       "interruptions": interruptions, "decisions": decisions,
                       "resume_offsets": [e["offset"] for e in events if e["event"] == "RESUME_REQUEST"],
                       "recovery_timing": timing_from_events(events)}
                (run / "verification.json").write_text(json.dumps(row, ensure_ascii=False, indent=2), encoding="utf-8")
                assert code == 0 and actual and row["fallback_applied"], row
                assert row["resume_offsets"] == [size // 3], row
                assert [e["reason"] for e in interruptions] == ["recv timeout" if case == "stall" else "connection closed"]
                assert api.call_count == (0 if fault == "missing_key" else 1)
                rows.append(row)
            finally:
                if proc.poll() is None:
                    proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
    (out / "summary.json").write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Actual loopback fallback transfers passed: {len(rows)}/{len(rows)}; real API calls: 0")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    verify(args.out.resolve())
