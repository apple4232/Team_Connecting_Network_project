#!/usr/bin/env python3
"""Demo V5 관측 실행: 실험 재현, 전송 결과 및 진단 근거 기록.

기존 ftserver/ftclient 를 subprocess 로 실행해 사례를 재현하고(복구 로직은
기존 Python 구현을 그대로 사용 — Solar 와 무관), 서버·클라이언트 관측
로그에서 진단에 필요한 항목만 골라 evidence.jsonl 로 남긴다.

사례 종류 (--case):
  normal       장애 없는 전송            → 기대: no_failure_observed
  delayed      연결 유지 중 일시 송신 지연 → 기대: delayed_completion (V5 관측)
  early_close  서버가 전송 중 연결 차단  → 기대: early_connection_close
  stall        서버가 본문 송신을 지연   → 기대: timeout_or_stall
  repeated_close      두 위치에서 연결 종료 → 기대: early_connection_close
  close_then_timeout  조기 종료 뒤 수신 시간 초과 → 단일 유형 판단 보류
  insufficient early_close 재현 후 증거를 일부만 노출 (전송 시작·수락만)
                                          → 기대: insufficient_evidence + 보류

--capture-interface 로 캡처를 요청하면 로컬 TCP 패킷을 저장하고 요약한다.
도구 발견, 캡처 결과, 패킷 요약 상태를 run_meta 에 각각 기록한다.

출력: diag_artifacts/run-<ts>-<id>/{run_meta.json, evidence.jsonl, logs/}

정답 노출 방지: evidence 는 아래 화이트리스트 이벤트의 승인 필드만 담는다.
파일 경로, 파일 식별자, SHA-256 값, 장애 주입 설정/기록(injection.jsonl),
케이스 이름은 증거에 포함되지 않는다.
"""
from __future__ import annotations

import argparse
import datetime
import json
import math
import pathlib
import subprocess
import sys
import time

from body_faults import MULTIPLE_FAILURE_CASES, multiple_body_faults
from demo import force_utf8_stdout, load_jsonl, make_test_file, wait_server_ready
from ftprotocol import now_iso, sha256_file
from packet_capture import capture_packets, find_capture_tools
from recovery_policy import (ATTEMPT_PROGRESS_PREFIX, RETRY_LIMIT_PREFIX, RETRY_WAIT_PREFIX,
                             STRATEGY_SOURCES, TRANSFER_END_PREFIX)
from recovery_timing import timing_from_events
from transfer_observation import DEFAULT_DELAY_THRESHOLD_S, summarize_transfer

BASE = pathlib.Path(__file__).resolve().parent
ART = BASE / "diag_artifacts"
LOOPBACK = "127.0.0.1"
DEFAULT_CASES = ("normal", "early_close", "stall", "insufficient")
CASES = (*DEFAULT_CASES, "delayed", *MULTIPLE_FAILURE_CASES)
DELAY_SECONDS = 0.75
STALL_SECONDS = 2.5
STALL_CLIENT_TIMEOUT = 1.0

# evidence 로 노출 허용된 이벤트와 필드 (화이트리스트)
SERVER_FIELDS = {
    "ACCEPTED": ("conn_id",),
    "REQUEST": ("conn_id", "offset"),
    "SEND_START": ("conn_id", "offset", "remaining"),
    "SEND_PROGRESS": ("conn_id", "file_pos", "bytes_sent"),
    "CONNECTION_CLOSED": ("conn_id", "by", "file_pos", "bytes_sent"),
    "REQUEST_FAILED": ("conn_id",),
}
CLIENT_FIELDS = {
    "CLIENT_START": (),
    "CONNECT_ATTEMPT": ("attempt", "offset", "attempt_number", "max_attempts"),
    "CONNECTED": ("attempt", "local_port"),
    "BODY_RECEIVE_STATS": (
        "attempt", "offset", "bytes_received", "recv_count", "recv_interval_count",
        "recv_interval_total_s", "max_recv_interval_s", "first_receive_wait_s",
        "max_stall_s", "body_elapsed_s",
    ),
    "TRANSFER_START": ("expected_size",),
    "INTERRUPTED": ("attempt", "reason", "saved_bytes", "expected_size"),
    "ATTEMPT_FAILED": ("attempt", "phase", "saved_bytes"),
    "RECONNECTED": ("attempt",),
    "REQUEST": ("offset",),
    "TRANSFER_COMPLETED": ("bytes",),
    # SHA256_OK → 해시 값 자체는 노출하지 않고 '검증 통과' 사실만
    "SHA256_OK": ("bytes",),
    "SHA256_MISMATCH": (),
    "CLIENT_DONE": ("bytes",),
    "GAVE_UP": ("phase", "saved_bytes"),
    "CLIENT_STOPPED": ("saved_bytes",),
    "ERROR": ("code",),
}
# insufficient 사례에서만 남길 이벤트 (나머지는 관측되지 않은 것으로)
INSUFFICIENT_KEEP = {"ACCEPTED", "TRANSFER_START", "SEND_START"}


def transfer_command(role: str) -> list[str]:
    if getattr(sys, "frozen", False):
        return [sys.executable, f"--internal-{role}"]
    return [sys.executable, str(BASE / f"ft{role}.py")]


def capture_interface(value: str) -> str:
    if value in ("lo", "lo0", r"\Device\NPF_Loopback"):
        return value
    if value.isascii() and value.isdecimal() and int(value) > 0:
        return value
    raise argparse.ArgumentTypeError("로컬 루프백 이름(lo, lo0, NPF_Loopback)이나 인터페이스 번호를 입력하세요")


def run_experiment(case: str, port: int, test_file: pathlib.Path,
                   out_dir: pathlib.Path, size: int, *,
                   strategy_source: str = "fixed", retries: int | None = None,
                   solar_key: str | None = None) -> dict:
    """케이스 1회 재현: 서버(+주입) → 클라이언트(resume). 로그 원본 보관."""
    logs = out_dir / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    server_stdout = out_dir / "server_stdout.txt"

    cmd = [*transfer_command("server"),
           "--port", str(port), "--file", str(test_file),
           "--log-dir", str(logs)]
    fault_sequence = multiple_body_faults(case, size)
    if fault_sequence:
        for offset, fault in fault_sequence:
            if fault == "stall":
                cmd += ["--stall-at", f"{offset}:{STALL_SECONDS}"]
            else:
                cmd += ["--close-at", str(offset)]
    elif case != "normal":
        cmd += ["--inject-at", str(size // 3)]
    if case in ("stall", "delayed"):
        cmd += ["--stall-seconds", str(STALL_SECONDS if case == "stall" else DELAY_SECONDS)]
    flags = subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
    frozen = getattr(sys, "frozen", False)
    with server_stdout.open("w", encoding="utf-8") as sfh:
        proc = subprocess.Popen(cmd, stdout=sfh, stderr=subprocess.STDOUT,
                                stdin=subprocess.PIPE if frozen else None, creationflags=flags)
    try:
        port = wait_server_ready(proc, server_stdout, timeout=10.0 if frozen else 5.0)
        client_cmd = [*transfer_command("client"),
                      "--port", str(port), "--file-id", test_file.name,
                      "--output", str(out_dir / "received.bin"),
                      "--log-dir", str(logs), "--recovery-mode", "resume",
                      "--strategy-source", strategy_source]
        if case in ("stall", "close_then_timeout"):
            client_cmd += ["--timeout", str(STALL_CLIENT_TIMEOUT)]
        if retries is not None:
            client_cmd += ["--retries", str(retries)]
        if solar_key is not None:
            client_cmd += ["--solar-key-stdin"]
        with subprocess.Popen(
            client_cmd, stdin=subprocess.PIPE if solar_key is not None else None,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            encoding="utf-8", errors="replace", creationflags=flags,
        ) as client:
            if client.stdin is not None:
                client.stdin.write(solar_key + "\n")
                client.stdin.close()
            assert client.stdout is not None
            for line in client.stdout:
                if line.startswith((ATTEMPT_PROGRESS_PREFIX, RETRY_WAIT_PREFIX,
                                    RETRY_LIMIT_PREFIX, TRANSFER_END_PREFIX)):
                    print(line.rstrip("\n"))
            client_exit = client.wait()
        # 서버 종료 전 전송량 집계에 필요한 CONNECTION_CLOSED 로그 대기
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and proc.poll() is None:
            recs = load_jsonl(logs / "server.jsonl")
            requested = {r.get("conn_id") for r in recs
                         if r.get("event") == "REQUEST"}
            closed = {r.get("conn_id") for r in recs
                      if r.get("event") == "CONNECTION_CLOSED"}
            if requested and requested <= closed:
                break
            time.sleep(0.02)
    finally:
        if proc.stdin is not None:
            proc.stdin.close()
            try:
                proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                pass
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    received = out_dir / "received.bin"
    recovered = client_exit == 0 and received.exists()
    events = load_jsonl(logs / "client.jsonl")
    interruptions = [e["reason"] for e in events if e["event"] == "INTERRUPTED"]
    resume_offsets = [e["offset"] for e in events if e["event"] == "RESUME_REQUEST"]
    resume_offset = resume_offsets[-1] if resume_offsets else 0
    expected_reason = "recv timeout" if case == "stall" else "connection closed"
    if case in ("normal", "delayed"):
        reproduced = not any(e["event"] in ("INTERRUPTED", "ATTEMPT_FAILED", "RECONNECTED")
                             for e in events)
        if case == "delayed":
            reproduced = reproduced and any(
                e["event"] == "BODY_RECEIVE_STATS"
                and (e.get("max_stall_s") or 0) >= DELAY_SECONDS * 2 / 3
                for e in events
            )
    elif fault_sequence:
        expected_interruptions = ["recv timeout" if kind == "stall" else "connection closed"
                                  for _, kind in fault_sequence]
        reproduced = (interruptions == expected_interruptions
                      and resume_offsets == [offset for offset, _ in fault_sequence])
    else:
        reproduced = interruptions == [expected_reason] and resume_offset == size // 3
    hash_match = bool(recovered and sha256_file(received) == sha256_file(test_file))
    size_match = bool(recovered and received.stat().st_size == size)
    return {
        "client_exit": client_exit,
        "recovered": bool(recovered),
        "final_hash_match": hash_match,
        "final_size_match": size_match,
        "transfer_result": {"status": "success" if hash_match and size_match else "failed",
                            "hash_match": hash_match, "size_match": size_match},
        "scenario_reproduced": reproduced,
        "resume_offset": resume_offset,
        "resume_offsets": resume_offsets,
        "interruptions": interruptions,
        "recovery_timing": timing_from_events(events) if case != "insufficient" else None,
        "recovery_decisions": [event for event in events
                               if event["event"] in ("RECOVERY_DECISION", "RECOVERY_OVERRIDE")],
    }


def build_evidence(out_dir: pathlib.Path, case: str, transfer_result: dict | None = None) -> int:
    """양쪽 관측 로그를 공통 벽시계(ts) 타임라인의 evidence.jsonl 로 정리."""
    rows = []
    for rec in load_jsonl(out_dir / "logs" / "server.jsonl"):
        ev = rec.get("event")
        if ev in SERVER_FIELDS:
            row = {"source": "server_app", "ts": rec.get("ts"),
                   "event": ev}
            row.update({k: rec[k] for k in SERVER_FIELDS[ev] if k in rec})
            rows.append(row)
    for rec in load_jsonl(out_dir / "logs" / "client.jsonl"):
        ev = rec.get("event")
        fields = CLIENT_FIELDS.get(ev)
        if case == "direct_transfer" and ev == "RESUME_REQUEST":
            fields = ("offset", "remaining", "recovery_mode")
        elif case == "direct_transfer" and ev == "RECEIPT_RESULT":
            fields = ("status", "attempts")
        if fields is not None:
            row = {"source": "client_app", "ts": rec.get("ts"),
                   "event": ev}
            if "mono" in rec:
                row["mono"] = rec["mono"]
            row.update({k: rec[k] for k in fields if k in rec})
            rows.append(row)
    if transfer_result is not None:
        rows.append({"source": "transfer_runner", "ts": now_iso(), "event": "FINAL_RESULT",
                     **transfer_result})
    if case == "direct_transfer":
        # This path has one client clock. A wall-clock adjustment must not reorder its failures.
        rows.sort(key=lambda r: r.get("mono", math.inf))
    else:
        rows.sort(key=lambda r: (r["ts"] or "", r["source"]))
    kept = 0
    with (out_dir / "evidence.jsonl").open("w", encoding="utf-8") as fh:
        for i, row in enumerate(rows, 1):
            if case == "insufficient" \
                    and row["event"] not in INSUFFICIENT_KEEP:
                continue  # 이 사례는 관측이 부족한 상황을 재현한다
            rec = {"evidence_id": f"E{i:03d}", **row}
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
            kept += 1
    return kept


def main() -> int:
    force_utf8_stdout()
    ap = argparse.ArgumentParser(
        description="Demo V5: 사례 재현, 전송 상태 진단 및 선택적 패킷 캡처")
    ap.add_argument("--case", nargs="+", choices=(*CASES, "all"), default=["all"],
                    help="실행할 조건을 하나 이상 선택 (기본 all: 기존 네 조건)")
    ap.add_argument("--repeat", type=int, default=1, help="조건별 반복 횟수")
    ap.add_argument("--art-dir", type=pathlib.Path, default=ART,
                    help="실행 결과를 저장할 폴더")
    ap.add_argument("--size", type=int, default=4 << 20)
    ap.add_argument("--seed", type=int, default=20261109)
    ap.add_argument("--port", type=int, default=9280,
                    help="기본 포트 (실행마다 +1)")
    ap.add_argument("--strategy-source", choices=STRATEGY_SOURCES, default="fixed",
                    help="클라이언트의 복구 전략 제안 방식 (기본값: fixed)")
    ap.add_argument("--capture-interface", type=capture_interface,
                    help="Dumpcap 루프백 인터페이스 (지정할 때만 캡처)")
    ap.add_argument("--capture-seconds", type=int, default=5,
                    help="케이스별 최대 캡처 시간(초, 기본 5)")
    ap.add_argument("--delay-threshold", type=float, default=DEFAULT_DELAY_THRESHOLD_S,
                    help="지연 판정에 사용하는 본문 수신 정체 시간(초, 기본 0.5)")
    args = ap.parse_args()

    if args.repeat < 1:
        ap.error("--repeat 는 1 이상이어야 합니다")
    if "all" in args.case and args.case != ["all"]:
        ap.error("all 은 단독으로 지정하세요")
    if len(set(args.case)) != len(args.case):
        ap.error("같은 조건을 반복하려면 --repeat 를 사용하세요")
    selected_cases = DEFAULT_CASES if args.case == ["all"] else args.case
    total = len(selected_cases) * args.repeat
    if args.size < 3:
        ap.error("--size 는 3바이트 이상이어야 합니다")
    if not 1 <= args.port <= 65536 - total:
        ap.error("--port 와 케이스별 후속 포트는 1~65535 범위여야 합니다")
    if not 1 <= args.capture_seconds <= 60:
        ap.error("--capture-seconds 는 1~60 사이여야 합니다")
    if not math.isfinite(args.delay_threshold) or args.delay_threshold <= 0:
        ap.error("--delay-threshold 는 0보다 큰 유한한 값이어야 합니다")
    art = args.art_dir.resolve()
    art.mkdir(parents=True, exist_ok=True)
    batch_stamp = datetime.datetime.now().strftime("%Y%m%dT%H%M%S%f")
    test_file = art / f"testfile-{batch_stamp}.bin"
    print(f"[observe] creating test file: {test_file} ({args.size} bytes)")
    make_test_file(test_file, args.size, args.seed)

    tools = find_capture_tools()

    all_ok = True
    for i, case in enumerate(selected_cases * args.repeat):
        ts = datetime.datetime.now().strftime("%Y%m%dT%H%M%S%f")
        run_id = f"run-{ts}-{i + 1:02d}"  # 케이스명 미포함(정답 노출 방지)
        out_dir = art / run_id
        out_dir.mkdir(parents=True)
        print(f"[observe] case={case} → {run_id} (port {args.port + i})")
        port = args.port + i
        with capture_packets(out_dir, args.capture_interface, port,
                             args.capture_seconds, tools,
                             withheld=case == "insufficient") as capture:
            result = run_experiment(case, port, test_file, out_dir, args.size,
                                    strategy_source=args.strategy_source)
        n_ev = build_evidence(out_dir, case, result["transfer_result"])
        evidence = load_jsonl(out_dir / "evidence.jsonl")
        packet_summary = None
        if capture["available"]:
            packet_summary = json.loads((out_dir / capture["summary_file"]).read_text(
                encoding="utf-8"))
        capture_status = (capture["summary_status"] if capture["capture_status"] == "captured"
                          else capture["capture_status"])
        observation, diagnosis = summarize_transfer(
            evidence, packet_summary, capture_status=capture_status,
            delay_threshold_s=args.delay_threshold,
        )
        meta = {
            "run_id": run_id, "created": ts, "case": case,
            "capture": capture, "evidence_count": n_ev, **result,
            "observation": observation, "diagnosis": diagnosis,
            "recovery_strategy_source": args.strategy_source,
            "time_basis": ("서버·클라이언트 타임라인은 벽시계 ISO-8601(ts), "
                           "관측 로그의 시간은 클라이언트 단조 시계(mono), "
                           "recovery_timing은 클라이언트 perf_counter"),
            "observation_points": ["server_app", "client_app", "transfer_runner"],
        }
        (out_dir / "run_meta.json").write_text(
            json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[observe]   client_exit={result['client_exit']} "
              f"recovered={result['recovered']} "
              f"hash_match={result['final_hash_match']} "
              f"scenario_reproduced={result['scenario_reproduced']} "
              f"resume_offset={result['resume_offset']} "
              f"evidence={n_ev}건")
        for decision in result["recovery_decisions"]:
            print(f"[observe]   strategy={decision['strategy']} "
                  f"source={decision.get('source', 'validation')} · {decision['reason']}")
        print(f"[observe]   transfer={result['transfer_result']['status']} "
              f"diagnosis={diagnosis['classification']} "
              f"max_stall_s={observation['max_stall_s']} "
              f"reconnects={observation['reconnect_count']}")
        timing = result["recovery_timing"]
        if timing is not None:
            elapsed_label = ("recovery_total_ms" if timing["success"] else "recovery_elapsed_ms")
            timing_parts = [f"{key}={timing[key]:.3f}" for key in ("transfer_total_ms", elapsed_label)
                            if timing[key] is not None]
            if timing_parts:
                print(f"[observe]   {' '.join(timing_parts)}")
        print(f"[observe]   capture={capture['capture_status']} "
              f"summary={capture['summary_status']} available={capture['available']}"
              + (f" ({capture['reason']})" if capture["reason"] else ""))
        all_ok = (all_ok and result["scenario_reproduced"]
                  and result["final_size_match"] and result["final_hash_match"])
        if args.capture_interface and case != "insufficient":
            all_ok = all_ok and capture["available"]

    print(f"[observe] {'완료' if all_ok else '실패한 사례가 있습니다'}: {art}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
