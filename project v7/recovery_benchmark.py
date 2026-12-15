"""Run file-transfer recovery policies against the same loopback cases."""
from __future__ import annotations

import argparse
import getpass
import hashlib
import io
import json
import os
import random
import re
import select
import socket
import threading
import time
from datetime import datetime
from pathlib import Path

from app.body_faults import MULTIPLE_FAILURE_CASES, multiple_body_faults
from app.ftprotocol import CHUNK_SIZE, ConnectionClosed, ProtocolError, recv_frame, send_frame, sha256_file
from benchmark_report import write_results
from solar_provider import SolarError, SolarProvider
from zai_provider import ZaiProvider


SCENARIOS = {
    "normal": "정상 전송",
    "early_close": "전송 중 연결 종료",
    "stall": "수신 타임아웃",
    "reconnect_failure": "첫 재접속 응답 실패",
    "corrupt_partial": "저장한 부분 파일 손상",
    "changed_source": "재접속 후 원본 변경",
    **MULTIPLE_FAILURE_CASES,
}
MODES = ("fixed", "solar", "delay_matched", "mock", "zai", "dual")
ZAI_MODES = ("zai", "dual")
FILE_SIZE = 1 << 20
FILE_SIZE_OPTIONS_MIB = (1, 16, 64, 256)
MAX_RETRIES = 3
HOST = "127.0.0.1"
FILE_ID = "sample.bin"
PROGRESS_INTERVAL_S = 0.1
PLAN_PROMPT = """TCP 파일 전송 복구의 다음 조치 한 가지를 제안한다.
history는 애플리케이션에서 관측한 사실이다. 실험 조건이나 물리적 원인은 추측하지 않는다.
allowed_actions만 고른다. resume은 검증한 부분부터 이어받고, restart는 이전 부분을 쓰지
않고 처음부터 받는다. 재접속 응답에서 Python이 원본의 크기와 SHA-256을 대조하고,
같지 않으면 쓰기 전에 중단한다. 로컬 부분 파일의 손상과 서버 원본의 변경을 구분한다.
초기 중단과 이후 재시도 실패를 구분하여 이전 대기·타임아웃·성공 여부를 검토한다.
헤더를 받지 못한 재접속 실패가 반복되면 대기나 타임아웃을 조정할 수 있다.
wait_s는 0~4초, timeout_s는 0.25~5초로 정한다. 선택의 근거가 되는 기존 이벤트 ID를
evidence_ids에 인용하고 한국어 reason 한 문장으로 설명한다."""
FEEDBACK_PROMPT = """파일 전송의 실제 종료 상태와 중간 장애를 한두 문장으로 설명한다.
검증 성공, 의도적 중단, 시도 한도 소진을 구분한다. 검증하지 않은 성공을 주장하지 않는다.
한국어 summary와 관측 근거 evidence_ids를 반환한다. 새로운 조치를 지시하지 않는다."""
DIAGNOSIS_PROMPT = """현재 파일 전송 장애를 관측 기록에 근거해 diagnosis로 분류한다.
부분 파일 검사에서 modified가 확인되면 corrupt_partial,
원본 동일성이 바뀌면 source_changed, 원본 헤더를 검증할 수 없으면 invalid_source다.
이미 시도한 복구의 접속 또는 응답 헤더 단계가 실패하면 reconnect_failure다.
그 외 본문에서 연결이 닫히면 connection_closed, 수신 타임아웃은 receive_timeout이다.
connection_error는 접속 오류, local_file_error는 쓰기 오류, final_verification_failed는 최종 검증 실패다.
분류를 지지하는 현재 FAILURE_DETECTED를 인용하고, corrupt_partial은 현재 PREFIX_CHECK를 인용한다.
reason에는 진단 근거를 한국어 한 문장으로 설명한다."""
ZAI_PROMPT = PLAN_PROMPT + "\n\n" + DIAGNOSIS_PROMPT
DUAL_PLAN_PROMPT = PLAN_PROMPT + """
solar_diagnosis는 Solar가 제공한 장애 해석이다. 이 해석과 원래 history를 함께 검토한다.
solar_diagnosis가 비어 있으면 history에서 확인 가능한 사실을 근거로 복구 조치를 선택한다.
현재 장애를 보여주는 FAILURE_DETECTED를 인용한다. 본문 전송이 끊기고 부분 파일이 정상이라면
이어받기의 근거로 현재 PREFIX_CHECK를 사용할 수 있다. 부분 파일 손상에는 현재 PREFIX_CHECK를 인용한다.
재접속 자체가 실패하면 그 재접속의 FAILURE_DETECTED를 인용한다.
stop만 허용하면 stop을 반환한다. resume만 허용하면 이어받기의 대기와 타임아웃을 정한다.
부분 파일이 정상이고 이어받기가 가능하면 재사용한다."""
ZAI_EXPLANATION_PROMPT = """파일을 받은 사용자에게 무슨 문제가 있었고 어떻게 처리했는지 알려 준다.
message에는 확인된 문제, 실제 조치, 최종 결과가 자연스럽게 이어지는 쉬운 한국어 한 문장을 쓴다.
공백을 포함해 90자 이내로 작성하고 마침표 한 개로 끝낸다. 제목, 줄바꿈, 영문 이름, 로그 번호,
해시나 오프셋 같은 기술 용어는 문장에 넣지 않는다. 예시는 다음과 같다.
연결이 끊겨 남은 부분을 이어받아 전송을 마쳤습니다.
서버에서 원본 파일이 바뀌어 전송을 중단했습니다.
details에는 problem(발생한 문제), recovery(실제로 사용한 복구 방식), outcome(최종 처리 결과)을 쓴다.
completion_facts와 history의 사실을 바탕으로 항목마다 쉬운 한국어로 필요한 정보를 설명한다.
problem에는 실패한 시점과 원인, 그때까지 받은 분량을 설명한다. recovery에는 시도 순서대로 어느 부분부터
다시 받으려 했는지, 각 재시도가 성공했는지, 사용한 대기나 기본 복구가 있다면 함께 설명한다.
outcome에는 확인된 최종 파일 분량, 원본과의 비교, 또는 중단 후 기존 부분이 보존됐는지 설명한다.
저장된 분량(saved_bytes)과 다시 받은 부분까지 포함한 전송량(received_bytes)을 구분한다.
응답을 기다리는 동안 시간이 초과된 경우에는 응답이 늦었다고 표현한다. 시도한 일을 완료한 일로 표현하지 않는다.
항목마다 최대 다섯 문장과 600자를 사용한다. 로그 이름, 로그 번호, API 수치, 영문 필드 이름은 넣지 않는다.
status에는 transfer_status를 그대로 적는다. 성공은 '전송을 마쳤습니다.', 중단은 '전송을 중단했습니다.',
실패는 '전송을 완료하지 못했습니다.'로 message와 outcome을 마무리한다.
실행되거나 검증된 사실을 사용하고 원인을 추측하지 않는다.
evidence_ids에는 TRANSFER_RESULT와 장애 관측, 실행한 조치 또는 중단이 있다면 그 근거도 인용한다."""
DIAGNOSIS_NAMES = {
    "connection_closed": "전송 중 연결 종료",
    "receive_timeout": "수신 타임아웃",
    "reconnect_failure": "재접속 응답 실패",
    "corrupt_partial": "부분 파일 손상",
    "source_changed": "서버 원본 변경",
    "invalid_source": "서버 원본 정보 확인 실패",
    "local_file_error": "부분 파일 기록 실패",
    "final_verification_failed": "최종 파일 검증 실패",
    "connection_error": "연결 오류",
    "unknown": "원인을 확인하지 못한 연결 오류",
}


def object_schema(properties):
    return {
        "type": "object", "properties": properties,
        "required": list(properties), "additionalProperties": False,
    }


EVIDENCE_SCHEMA = {"type": "array", "items": {"type": "string"}}
FEEDBACK_SCHEMA = object_schema({"summary": {"type": "string"}, "evidence_ids": EVIDENCE_SCHEMA})
DIAGNOSIS_TYPE = {"type": "string", "enum": list(DIAGNOSIS_NAMES)}
DIAGNOSIS_SCHEMA = object_schema({
    "diagnosis": DIAGNOSIS_TYPE, "reason": {"type": "string"}, "evidence_ids": EVIDENCE_SCHEMA,
})
RESULT_DETAIL_FIELDS = ("problem", "recovery", "outcome")
ZAI_EXPLANATION_SCHEMA = object_schema({
    "status": {"type": "string", "enum": ["success", "stopped", "failed"]},
    "message": {"type": "string"},
    "details": object_schema({field: {"type": "string"} for field in RESULT_DETAIL_FIELDS}),
    "evidence_ids": EVIDENCE_SCHEMA,
})
TECHNICAL_RESULT_TERMS = ("타임아웃", "해시", "체크섬", "오프셋", "접두부", "접두사", "패킷", "헤더", "폴백")
RESULT_MESSAGE_ENDINGS = {
    "success": ("전송을 마쳤습니다.", "전송을 완료했습니다.", "파일을 모두 받았습니다.", "파일을 끝까지 받았습니다."),
    "stopped": ("전송을 중단했습니다.", "전송을 멈췄습니다."),
    "failed": ("전송을 완료하지 못했습니다.", "파일을 다 받지 못했습니다."),
}
RESULT_PROBLEMS = {
    "connection_closed": "파일을 받는 중 연결이 끊겼습니다.",
    "receive_timeout": "파일을 받는 중 응답이 늦어 다운로드가 멈췄습니다.",
    "reconnect_failure": "서버에 다시 연결하려 했지만 응답을 받지 못했습니다.",
    "corrupt_partial": "이미 받아 둔 파일의 일부가 손상됐습니다.",
    "source_changed": "다시 연결하는 사이 서버의 원본 파일이 바뀌었습니다.",
    "invalid_source": "서버에서 원본 파일 정보를 확인할 수 없었습니다.",
    "local_file_error": "받은 내용을 파일에 저장하는 중 문제가 생겼습니다.",
    "final_verification_failed": "받은 파일이 서버 원본과 일치하지 않았습니다.",
}


def dump_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


class LocalFixture:
    """Inject faults into test data and the loopback listener for one run."""

    def __init__(self, data, case):
        self.data = data
        self.size = data.stat().st_size if isinstance(data, Path) else len(data)
        self.hash = sha256_file(data) if isinstance(data, Path) else hashlib.sha256(data).hexdigest()
        self.case = case
        self.cut = self.size // 3
        self.faults = multiple_body_faults(case, self.size)
        if case == "changed_source":
            digest = hashlib.sha256()
            with self.open_data() as stream:
                digest.update(self.change_first_byte(stream.read(CHUNK_SIZE)))
                for chunk in iter(lambda: stream.read(CHUNK_SIZE), b""):
                    digest.update(chunk)
            self.changed_hash = digest.hexdigest()
        self.listener = None
        self.done = threading.Event()
        self.error = None

    def __enter__(self):
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            self.listener.bind((HOST, 0))
            self.listener.listen(4)
            self.listener.settimeout(0.1)
            self.port = self.listener.getsockname()[1]
            self.thread = threading.Thread(target=self.serve, daemon=True)
            self.thread.start()
        except BaseException:
            self.listener.close()
            raise
        return self

    def __exit__(self, kind, value, trace):
        self.done.set()
        self.thread.join(6)
        self.listener.close()
        if kind is None:
            if self.thread.is_alive():
                raise RuntimeError("로컬 실험 서버가 종료되지 않았습니다.")
            if self.error:
                raise RuntimeError("로컬 실험 서버 오류") from self.error

    def serve(self):
        attempt = 0
        try:
            while not self.done.is_set():
                try:
                    conn, _ = self.listener.accept()
                except socket.timeout:
                    continue
                attempt += 1
                with conn:
                    conn.settimeout(5)
                    try:
                        self.respond(conn, attempt)
                    except (OSError, ConnectionClosed):
                        # A timed-out or deliberately abandoned client may close the socket.
                        pass
        except Exception as exc:
            self.error = exc

    def open_data(self):
        return self.data.open("rb") if isinstance(self.data, Path) else io.BytesIO(self.data)

    @staticmethod
    def change_first_byte(chunk):
        return bytes((chunk[0] ^ 1,)) + chunk[1:] if chunk else chunk

    def send_body(self, conn, offset, end, changed):
        with self.open_data() as stream:
            stream.seek(offset)
            while offset < end:
                chunk = stream.read(min(CHUNK_SIZE, end - offset))
                if not chunk:
                    raise OSError("실험 원본 파일이 예상보다 짧습니다.")
                conn.sendall(self.change_first_byte(chunk) if changed and offset == 0 else chunk)
                offset += len(chunk)

    def respond(self, conn, attempt):
        request = recv_frame(conn)
        offset = request.get("offset")
        if request.get("file_id") != FILE_ID or type(offset) is not int or not 0 <= offset <= self.size:
            raise ProtocolError("잘못된 로컬 요청")
        if self.case == "reconnect_failure" and attempt == 2:
            # The restarted service drops the first retry before headers, regardless of model latency.
            return
        changed = self.case == "changed_source" and attempt > 1
        digest = self.changed_hash if changed else self.hash
        send_frame(conn, {
            "status": "ok", "file_id": FILE_ID, "size": self.size, "sha256": digest, "offset": offset,
        })
        fault = None
        if self.faults and attempt <= len(self.faults):
            fault = self.faults[attempt - 1]
        elif attempt == 1 and self.case != "normal":
            fault = (self.cut, "stall" if self.case == "stall" else "close")
        if fault is not None:
            cut, kind = fault
            self.send_body(conn, offset, cut, changed)
            if kind == "close":
                return
            # The mixed case must outlast the maximum timeout a planner may select.
            delay = 5.5 if self.faults else 1.5
            if select.select([conn], [], [], delay)[0]:
                return
            offset = cut
        self.send_body(conn, offset, self.size, changed)


class Trace:
    def __init__(self, run_dir, *, on_progress=None, case=None, mode=None):
        self.path = run_dir / "cycle.jsonl"
        self.start = time.monotonic()
        self.rows = []
        self.on_progress = on_progress
        self.progress_position = {"case": case, "mode": mode, "run_id": run_dir.name,
                                  "attempt": 0, "received_bytes": 0, "total_bytes": None}
        self.progress_time = 0.0

    def elapsed(self):
        return round(time.monotonic() - self.start, 6)

    def add(self, event, **details):
        row = {"id": f"E{len(self.rows) + 1:03}", "event": event, "elapsed_s": self.elapsed(), **details}
        self.rows.append(row)
        with self.path.open("a", encoding="utf-8") as log:
            log.write(json.dumps(row, ensure_ascii=False) + "\n")
        return row

    def payload(self, **fields):
        return {**fields, "history": self.rows[-36:]}

    def report_progress(self, stage, *, throttle=False, **position):
        if self.on_progress is None:
            return
        self.progress_position.update(position)
        now = time.monotonic()
        if throttle and now - self.progress_time < PROGRESS_INTERVAL_S:
            return
        self.progress_time = now
        self.on_progress({**self.progress_position, "stage": stage})


class Transfer:
    def __init__(self, run_dir, fixture, trace):
        self.fixture = fixture
        self.trace = trace
        self.part = run_dir / "received.bin.part"
        self.output = run_dir / "received.bin"
        self.identity = None
        self.prefix = hashlib.sha256()
        self.saved = 0
        self.received = 0

    def inspect_prefix(self):
        self.trace.report_progress("checking_partial", received_bytes=self.saved)
        if not self.part.exists():
            state = "empty" if self.saved == 0 else "modified"
        elif self.part.stat().st_size != self.saved or sha256_file(self.part) != self.prefix.hexdigest():
            state = "modified"
        else:
            state = "ok" if self.saved else "empty"
        self.trace.add("PREFIX_CHECK", result=state, saved_bytes=self.saved)
        return state

    def attempt(self, number, offset, timeout):
        self.trace.report_progress("connecting" if number == 1 else "reconnecting",
                                   attempt=number, received_bytes=self.saved)
        self.trace.add("ATTEMPT_STARTED", attempt=number, offset=offset, timeout_s=timeout)
        phase = "connect"
        try:
            with socket.create_connection((HOST, self.fixture.port), timeout=timeout) as conn:
                phase = "response_header"
                send_frame(conn, {"file_id": FILE_ID, "offset": offset})
                header = recv_frame(conn)
                size, digest = header.get("size"), header.get("sha256")
                try:
                    digest_valid = isinstance(digest, str) and len(bytes.fromhex(digest)) == 32 and len(digest) == 64
                except ValueError:
                    digest_valid = False
                if (header.get("status") != "ok" or header.get("file_id") != FILE_ID
                        or header.get("offset") != offset or type(size) is not int
                        or size != self.fixture.size or not 0 <= offset <= size or not digest_valid):
                    return "invalid_source", phase
                identity = (size, digest)
                if self.identity is not None and identity != self.identity:
                    return "source_changed", phase
                restarting = not offset and self.saved > 0
                self.identity = identity
                self.trace.add("SOURCE_IDENTITY_CONFIRMED", attempt=number, expected_size=size)
                phase = "body"
                with self.part.open("ab" if offset else "wb") as output:
                    if not offset:
                        self.saved = 0
                        self.prefix = hashlib.sha256()
                    stage = "resuming" if offset else "restarting" if restarting else "receiving"
                    self.trace.report_progress(stage, received_bytes=self.saved, total_bytes=size)
                    while self.saved < size:
                        chunk = conn.recv(min(size - self.saved, CHUNK_SIZE))
                        if not chunk:
                            return "connection closed", phase
                        output.write(chunk)
                        self.prefix.update(chunk)
                        self.saved += len(chunk)
                        self.received += len(chunk)
                        self.trace.report_progress(stage, received_bytes=self.saved, throttle=True)
        except socket.timeout:
            return "recv timeout" if phase == "body" else "connection timed out", phase
        except ConnectionClosed:
            return "connection closed", phase
        except ProtocolError:
            return "invalid_source", phase
        except OSError as exc:
            # Socket operations use errno/winerror; a storage failure should not be called an API failure.
            if phase == "body" and isinstance(exc, (PermissionError, FileNotFoundError)):
                return "local_file_error", phase
            return "connection error", phase

        self.trace.report_progress("verifying", received_bytes=self.saved)
        size_match = self.part.stat().st_size == self.identity[0]
        hash_match = sha256_file(self.part) == self.identity[1]
        self.trace.add("FINAL_VALIDATION", size_match=size_match, hash_match=hash_match)
        if not (size_match and hash_match):
            return "final_verification_failed", "verify"
        self.part.replace(self.output)
        return "verified", "verify"


def valid_citations(values, history):
    return (isinstance(values, list) and 0 < len(values) <= 8
            and all(isinstance(value, str) for value in values)
            and set(values) <= {item["id"] for item in history})


def valid_plan(plan, allowed, history):
    if not isinstance(plan, dict) or set(plan) != {"action", "wait_s", "timeout_s", "reason", "evidence_ids"}:
        return False
    wait, timeout, reason = plan["wait_s"], plan["timeout_s"], plan["reason"]
    return (plan["action"] in allowed and type(wait) in (int, float) and type(timeout) in (int, float)
            and 0 <= wait <= 4 and 0.25 <= timeout <= 5
            and isinstance(reason, str) and 0 < len(reason.strip()) <= 650
            and valid_citations(plan["evidence_ids"], history))


def plan_schema(allowed, include_diagnosis=False):
    fields = {
        "action": {"type": "string", "enum": allowed}, "wait_s": {"type": "number"},
        "timeout_s": {"type": "number"}, "reason": {"type": "string"}, "evidence_ids": EVIDENCE_SCHEMA,
    }
    if include_diagnosis:
        fields["diagnosis"] = DIAGNOSIS_TYPE
    return object_schema(fields)


def fixed_plan(allowed, attempt, evidence):
    action = "resume" if "resume" in allowed else "restart"
    return {"action": action, "wait_s": min(0.5 * 2 ** (attempt - 1), 4), "timeout_s": 0.5,
            "reason": "검증한 부분에서 이어받습니다." if action == "resume" else "원본을 대조한 뒤 처음부터 받습니다.",
            "evidence_ids": [evidence]}


class Planner:
    def __init__(self, provider):
        self.provider = provider
        self.block = None

    def request(self, prompt, payload, schema, *, block_on_error=True):
        if self.block is not None:
            return None, "이전 API 제한으로 호출 생략 · " + self.block, 0, 0.0
        start = time.monotonic()
        before = self.provider.calls
        try:
            response = self.provider.complete(prompt, payload, schema)
        except SolarError as exc:
            detail = str(exc)
            if block_on_error and exc.status in (401, 403, 429) and (exc.status, exc.code) != (429, "1305"):
                self.block = detail
            return None, detail, self.provider.calls - before, time.monotonic() - start
        return response, "", self.provider.calls - before, time.monotonic() - start


def observed_diagnosis(failure, prefix):
    symptom, phase = failure["symptom"], failure["phase"]
    if symptom in ("source_changed", "invalid_source", "local_file_error", "final_verification_failed"):
        return symptom
    if prefix == "modified":
        return "corrupt_partial"
    if failure["attempt"] > 1 and phase in ("connect", "response_header"):
        return "reconnect_failure"
    return {
        "connection closed": "connection_closed", "recv timeout": "receive_timeout",
        "connection timed out": "connection_error", "connection error": "connection_error",
    }.get(symptom, "unknown")


def model_history(trace):
    """Provide observations and applied parameters without model-written explanations."""
    history = []
    for event in trace.rows:
        name = event["event"]
        if name in ("ATTEMPT_STARTED", "SOURCE_IDENTITY_CONFIRMED", "FAILURE_DETECTED",
                    "PREFIX_CHECK", "FINAL_VALIDATION"):
            history.append(event)
        elif name == "ACTION_APPLIED":
            plan = event["plan"]
            history.append({"id": event["id"], "event": name, "source": event["source"],
                            **{key: plan[key] for key in ("action", "wait_s", "timeout_s")}})
        elif name == "STOPPED":
            history.append({"id": event["id"], "event": name, "source": event["source"]})
        elif name == "TRANSFER_RESULT":
            history.append({"id": event["id"], "event": name, "status": event["status"],
                            "transfer_verified": event["transfer_verified"]})
    return history


def diagnose_with_solar(run_dir, trace, row, planner, observations, expected_diagnosis, evidence_id):
    attempt = observations["attempt"]
    payload = {**observations, "phase": "diagnosis"}
    trace.report_progress("diagnosing")
    start = trace.add("PLANNER_INPUT", source="solar", phase="diagnosis", attempt=attempt)
    dump_json(run_dir / f"request-diagnosis-{attempt:02}.json", payload)
    diagnosis, error, calls, elapsed = planner.request(DIAGNOSIS_PROMPT, payload, DIAGNOSIS_SCHEMA)
    row["solar_diagnosis_calls"] += calls
    row["solar_diagnosis_errors"] += int(bool(error and calls))
    if calls:
        row["solar_diagnosis_s"] = (row["solar_diagnosis_s"] or 0.0) + elapsed
    accepted = (not error and isinstance(diagnosis, dict) and set(diagnosis) == set(DIAGNOSIS_SCHEMA["properties"])
                and diagnosis["diagnosis"] == expected_diagnosis and isinstance(diagnosis["reason"], str)
                and 0 < len(diagnosis["reason"].strip()) <= 650
                and valid_citations(diagnosis["evidence_ids"], payload["history"])
                and evidence_id in diagnosis["evidence_ids"])
    trace.add("SOLAR_DIAGNOSIS", source="solar", input_id=start["id"], accepted=accepted,
              attempt=attempt, observed_diagnosis=expected_diagnosis, response=diagnosis)
    if accepted:
        row["solar_last_diagnosis"] = expected_diagnosis
        row["solar_diagnoses"].append({"attempt": attempt, **diagnosis})
        return diagnosis
    if error:
        row["solar_diagnosis_error_code"] = error
    else:
        row["solar_diagnosis_rejections"] += 1
    trace.add("DIAGNOSIS_FAILED", source="solar", input_id=start["id"],
              reason=error or "장애 진단·근거 검증 실패")
    return None


def zai_decision(run_dir, trace, row, planner, failure, check, prefix, allowed, diagnosis_planner):
    diagnosis = observed_diagnosis(failure, prefix)
    evidence = check if diagnosis == "corrupt_partial" else failure
    row["observed_errors"].append({"diagnosis": diagnosis, "evidence_id": evidence["id"]})
    attempt = failure["attempt"]
    observations = {
        "attempt": attempt, "failure_phase": failure["phase"],
        "retries_left": max(0, MAX_RETRIES + 1 - attempt), "symptom": failure["symptom"],
        "prefix_check": prefix, "saved_bytes": failure["saved_bytes"],
        "expected_size": failure["expected_size"], "history": model_history(trace),
    }
    payload = {**observations, "phase": "recovery", "allowed_actions": allowed}
    standalone = diagnosis_planner is None
    if not standalone:
        payload["solar_diagnosis"] = diagnose_with_solar(
            run_dir, trace, row, diagnosis_planner, observations, diagnosis, evidence["id"],
        )
    trace.report_progress("choosing_recovery")
    start = trace.add("PLANNER_INPUT", source="zai", model=row["zai_model"], phase="recovery", attempt=attempt)
    dump_json(run_dir / f"request-zai-{attempt:02}.json", payload)
    prompt = ZAI_PROMPT if standalone else DUAL_PLAN_PROMPT
    decision, error, calls, elapsed = planner.request(prompt, payload, plan_schema(allowed, standalone))
    row["zai_api_calls"] += calls
    row["zai_api_errors"] += int(bool(error and calls))
    row["planner_s"] = (row["planner_s"] or 0.0) + elapsed
    accepted = False
    if not error and isinstance(decision, dict):
        recommendation = decision.copy()
        diagnosis_valid = not standalone or recommendation.pop("diagnosis", None) == diagnosis
        if diagnosis_valid and valid_plan(recommendation, allowed, payload["history"]):
            cited = recommendation["evidence_ids"]
            valid_prefix_citation = (not standalone and recommendation["action"] == "resume"
                                     and failure["phase"] == "body" and prefix == "ok" and check["id"] in cited)
            accepted = evidence["id"] in cited or valid_prefix_citation
    event = "ZAI_DIAGNOSIS" if standalone else "ZAI_DECISION"
    trace.add(event, source="zai", input_id=start["id"], accepted=accepted,
              attempt=attempt, observed_diagnosis=diagnosis, response=decision)
    if accepted:
        if standalone:
            row["zai_last_diagnosis"] = diagnosis
        return decision
    if error:
        row["zai_api_error_code"] = error
    else:
        row["zai_rejected_responses"] += 1
    trace.add("PLANNER_FAILED", source="zai", input_id=start["id"],
              reason=error or ("진단·복구 선택·근거 검증 실패" if standalone else "복구 선택·근거 검증 실패"))
    return None


def summarize_recovery(trace, row, result):
    statuses = {"success": "파일 크기와 SHA-256 검증을 통과했습니다.",
                "stopped": "파일 전송을 중단했습니다.", "failed": "파일 전송을 완료하지 못했습니다."}
    errors = dict.fromkeys(item["diagnosis"] for item in row["observed_errors"])
    observed = ", ".join(DIAGNOSIS_NAMES[code] for code in errors)
    recovery_names = {"resume": "이어받기", "restart": "처음부터 받기"}
    applied = [recovery_names[step["action"]] for step in row["actions"] if step["action"] in recovery_names]
    local_lines = [f"관측된 장애 · {observed}"]
    if applied:
        local_lines.append(f"실행한 조치 · {', '.join(applied)}")
    local_lines.append(statuses[row["status"]])
    row["final_feedback_summary"] = "\n".join(local_lines)
    row["summary_source"] = "local"
    trace.add("FINAL_FEEDBACK", source="local", status=row["status"],
              summary=row["final_feedback_summary"], evidence_ids=[result["id"]])


def default_result_message(row):
    if not row["observed_errors"]:
        return "파일을 모두 받아 전송을 마쳤습니다."

    diagnosis = row["observed_errors"][-1]["diagnosis"]
    cause = {
        "connection_closed": "파일을 받는 중 연결이 끊겨",
        "receive_timeout": "파일을 받는 중 응답이 늦어져",
        "reconnect_failure": "다시 연결하는 데 문제가 생겨",
        "corrupt_partial": "받아 둔 파일 일부가 손상돼",
        "source_changed": "서버의 원본 파일이 바뀌어",
        "invalid_source": "서버에서 파일 정보를 확인할 수 없어",
        "local_file_error": "파일을 저장하는 중 문제가 생겨",
        "final_verification_failed": "받은 파일이 원본과 일치하지 않아",
    }.get(diagnosis, "연결에 문제가 생겨")
    if row["status"] == "stopped":
        return f"{cause} 전송을 중단했습니다."
    if row["status"] == "failed":
        return f"{cause} 전송을 완료하지 못했습니다."
    if row["actions"][-1]["action"] == "resume":
        return f"{cause} 남은 부분을 이어받아 전송을 마쳤습니다."
    return f"{cause} 처음부터 다시 받아 전송을 마쳤습니다."


def transfer_completion_facts(transfer, trace, row):
    attempts = []
    faults = iter(row["observed_errors"])
    for event in trace.rows:
        if event["event"] == "ATTEMPT_STARTED":
            attempts.append({key: event[key] for key in ("attempt", "offset")})
        elif event["event"] == "FAILURE_DETECTED":
            attempts[-1].update(fault=next(faults)["diagnosis"], saved_bytes=event["saved_bytes"])
        elif event["event"] == "ACTION_APPLIED":
            attempts[-1]["recovery"] = {"source": event["source"], **{
                key: event["plan"][key] for key in ("action", "wait_s", "timeout_s")
            }}
    return {
        "expected_size": transfer.identity[0] if transfer.identity else None,
        "saved_bytes": transfer.saved, "received_bytes": transfer.received,
        "partial_file_present": transfer.part.is_file(), "file_verified_s": row["file_verified_s"],
        "attempts": attempts,
    }


def default_result_details(row, facts):
    problems, recovery = [], []
    status = row["status"]
    expected, saved = facts["expected_size"], facts["saved_bytes"]
    for attempt in facts["attempts"]:
        number = attempt["attempt"]
        if "fault" in attempt:
            cause = RESULT_PROBLEMS.get(attempt["fault"], "연결에 문제가 생겼습니다.")
            problems.append(f"{number}번째 시도에서 {cause}")
            if number == 1 and attempt["saved_bytes"]:
                progress = f'그때까지 {attempt["saved_bytes"]:,}바이트를 받아 둔 상태였습니다.'
                if expected:
                    progress = f'그때까지 전체 {expected:,}바이트 중 {attempt["saved_bytes"]:,}바이트를 받았습니다.'
                problems.append(progress)
        if "recovery" in attempt:
            plan = attempt["recovery"]
            step = (f'받아 둔 {attempt["saved_bytes"]:,}바이트 다음부터 이어받기를' if plan["action"] == "resume"
                    else "저장된 부분을 사용하지 않고 처음부터 다시 받기를")
            wait = f'{plan["wait_s"]:g}초 기다린 뒤 ' if plan["wait_s"] else ""
            method = "기본 복구 방식으로 " if plan["source"] == "fallback" else ""
            response_wait = f'응답을 최대 {plan["timeout_s"]:g}초 기다리도록 설정하고 '
            recovery.append(f"{number + 1}번째 시도에서는 {wait}{response_wait}{method}{step} 시도했습니다.")
    if status == "success":
        outcome = (f'검증까지 {facts["file_verified_s"]:.2f}초가 걸렸습니다. '
                   f"받은 파일 {saved:,}바이트가 서버 원본과 일치해 전송을 마쳤습니다.")
    else:
        retained = (f"기존에 받아 둔 {saved:,}바이트는 부분 파일로 보존했습니다. "
                    if facts["partial_file_present"] else "")
        if status == "stopped":
            changed = any(attempt.get("fault") == "source_changed" for attempt in facts["attempts"])
            ending = ("바뀐 데이터를 저장하기 전에 전송을 중단했습니다." if changed
                      else "완성된 파일로 처리하지 않고 전송을 중단했습니다.")
        else:
            ending = "전송을 완료하지 못했습니다."
        outcome = retained + ending
    return {
        "problem": " ".join(problems) or "전송 중 별다른 문제가 없었습니다.",
        "recovery": " ".join(recovery) or ("파일을 한 번에 받았습니다." if status == "success"
                                             else "추가 전송을 시작하지 않았습니다."),
        "outcome": outcome,
    }


def readable_result_text(message, max_length, *, max_sentences=1):
    if not isinstance(message, str) or len(message) > max_length or message != message.strip():
        return False
    text = re.sub(r"(?<=\d)\.(?=\d)", ",", message) if max_sentences > 1 else message
    sentence = r"[^.!?…\r\n\t]+\."
    pattern = rf"{sentence}(?: +{sentence}){{0,{max_sentences - 1}}}"
    return (re.fullmatch(pattern, text) is not None and re.search(r"[가-힣]", message) is not None
            and re.search(r"[A-Za-z_`]", message) is None
            and not any(term in message for term in TECHNICAL_RESULT_TERMS))


def valid_result_details(details, status):
    return (isinstance(details, dict) and set(details) == set(RESULT_DETAIL_FIELDS)
            and all(readable_result_text(details[field], 600, max_sentences=5) for field in RESULT_DETAIL_FIELDS)
            and details["outcome"].endswith(RESULT_MESSAGE_ENDINGS[status]))


def valid_explanation(explanation, history, result):
    if (not isinstance(explanation, dict) or set(explanation) - {"details"} != {"status", "message", "evidence_ids"}
            or explanation["status"] != result["status"]):
        return False
    message = explanation["message"]
    if not readable_result_text(message, 90) or not message.endswith(RESULT_MESSAGE_ENDINGS[result["status"]]):
        return False
    values = explanation["evidence_ids"]
    if not valid_citations(values, history) or result["id"] not in values:
        return False
    cited = set(values)
    fault_ids = {event["id"] for event in history if event["event"] in ("FAILURE_DETECTED", "PREFIX_CHECK")}
    action_ids = {event["id"] for event in history if event["event"] in ("ACTION_APPLIED", "STOPPED")}
    return bool(cited & fault_ids) and (not action_ids or bool(cited & action_ids))


def explain_recovery_with_zai(run_dir, trace, row, result, planner, facts):
    payload = {
        "phase": "explanation", "transfer_status": result["status"],
        "transfer_verified": result["transfer_verified"], "retries": row["retries"],
        "fallbacks": row["fallbacks"], "observed_errors": row["observed_errors"],
        "history": model_history(trace), "completion_facts": facts,
    }
    trace.report_progress("explaining")
    start = trace.add("PLANNER_INPUT", source="zai", model=row["zai_model"], phase="explanation")
    dump_json(run_dir / "request-explanation.json", payload)
    explanation, error, calls, elapsed = planner.request(
        ZAI_EXPLANATION_PROMPT, payload, ZAI_EXPLANATION_SCHEMA, block_on_error=False,
    )
    row["zai_explanation_calls"] = calls
    row["zai_explanation_errors"] = int(bool(error and calls))
    if calls:
        row["zai_explanation_s"] = round(elapsed, 6)
    accepted = not error and valid_explanation(explanation, payload["history"], result)
    details_accepted = accepted and valid_result_details(explanation.get("details"), result["status"])
    if accepted:
        row["zai_explanation"] = explanation
        row.update(result_message=explanation["message"], result_message_source="zai")
    else:
        row["zai_explanation_error"] = error or "결과 문장의 종료 상태·형식·근거 검증 실패"
    if details_accepted:
        row.update(result_details=explanation["details"], result_details_source="zai")
    trace.add("ZAI_EXPLANATION", source="zai", input_id=start["id"], accepted=accepted,
              details_accepted=details_accepted,
              response=explanation, reason=row["zai_explanation_error"])


def run_transfer(run_dir, fixture, case, mode, planner, matched_delays=(), *,
                 zai_planner=None, diagnosis_planner=None, on_progress=None):
    trace = Trace(run_dir, on_progress=on_progress, case=case, mode=mode)
    transfer = Transfer(run_dir, fixture, trace)
    row = {
        "case": case, "mode": mode, "status": "failed", "transfer_verified": False,
        "file_size_bytes": fixture.size, "failure_history": [],
        "solar_recovery_actions": 0, "solar_stop_decisions": 0, "fallbacks": 0,
        "api_calls": 0, "api_errors": 0, "file_verified_s": None,
        "planner_s": None, "feedback_s": None, "retries": 0, "received_bytes": 0, "reason": "",
        "control_valid": True, "control_delay_s": None,
        "actions": [], "evidence_ids": [], "adapted_after_failed_retry": False, "api_error_code": "",
        "final_feedback_summary": "",
    }
    uses_zai = mode in ZAI_MODES
    if uses_zai:
        row.update(zai_model=getattr(zai_planner.provider, "model", ""),
                   zai_api_calls=0, zai_api_errors=0, zai_api_error_code="",
                   zai_recovery_actions=0, zai_stop_decisions=0, zai_last_diagnosis="", zai_rejected_responses=0,
                   zai_explanation=None, zai_explanation_calls=0, zai_explanation_errors=0,
                   zai_explanation_error="", zai_explanation_s=None,
                   summary_source="", observed_errors=[])
    if diagnosis_planner is not None:
        row.update(solar_diagnosis_calls=0, solar_diagnosis_errors=0, solar_diagnosis_error_code="",
                   solar_diagnosis_s=None, solar_diagnosis_rejections=0, solar_last_diagnosis="",
                   solar_diagnoses=[], required_reconnect_retry=False)
    offset, timeout = 0, 0.5
    planner_delays = []
    applied = None
    previous_source = None
    controlled_delay = 0.0
    for attempt in range(1, MAX_RETRIES + 2):
        row["retries"] = attempt - 1
        symptom, phase = transfer.attempt(attempt, offset, timeout)
        if symptom == "verified":
            row.update(status="success", transfer_verified=True, file_verified_s=trace.elapsed(), reason="")
            break
        failure = trace.add("FAILURE_DETECTED", attempt=attempt, phase=phase, symptom=symptom,
                            saved_bytes=transfer.saved, expected_size=transfer.identity[0] if transfer.identity else None)
        row["failure_history"].append(failure)
        if symptom in ("source_changed", "invalid_source"):
            row.update(status="stopped", reason="서버 원본 동일성을 확인하지 못해 저장을 중단했습니다.")
            trace.add("STOPPED", source="guard", reason=row["reason"], evidence_id=failure["id"])
            if uses_zai:
                zai_decision(run_dir, trace, row, zai_planner, failure, None, None, ["stop"], diagnosis_planner)
            break
        if symptom in ("final_verification_failed", "local_file_error") or attempt > MAX_RETRIES:
            row["reason"] = "최종 파일 검증 실패" if symptom == "final_verification_failed" else (
                "부분 파일 기록 실패" if symptom == "local_file_error" else "재시도 한도 도달")
            if uses_zai:
                zai_decision(run_dir, trace, row, zai_planner, failure, None, None, ["stop"], diagnosis_planner)
            break

        if case == "corrupt_partial" and attempt == 1 and transfer.saved:
            with transfer.part.open("r+b") as part:
                first = part.read(1)
                part.seek(0)
                part.write(bytes((first[0] ^ 1,)))

        prefix = transfer.inspect_prefix()
        check = trace.rows[-1]
        allowed = ["restart"] if prefix == "modified" else ["restart", "stop"]
        if prefix == "ok" and transfer.identity is not None:
            allowed.insert(0, "resume")
        if uses_zai:
            allowed = ["resume", "stop"] if "resume" in allowed else ["restart", "stop"]
        if (mode == "dual" and attempt == 2 and phase in ("connect", "response_header")
                and "resume" in allowed):
            allowed = ["resume"]
            row["required_reconnect_retry"] = True
            trace.add("RECOVERY_CONSTRAINT", attempt=attempt, evidence_id=failure["id"],
                      allowed_actions=allowed,
                      reason="첫 재접속이 실패했고 부분 파일이 정상이라 한 번 더 이어받습니다.")
        plan = fixed_plan(allowed, attempt, check["id"])
        source = "fixed"

        if mode == "delay_matched":
            if attempt <= len(matched_delays):
                delay = matched_delays[attempt - 1]
                trace.report_progress("waiting_to_retry")
                time.sleep(delay)
                controlled_delay += delay
                trace.add("CONTROL_WAIT", duration_s=round(delay, 6))
            else:
                row["control_valid"] = False
        elif mode == "solar":
            trace.report_progress("choosing_recovery")
            event = trace.add("PLANNER_INPUT", attempt=attempt, round=attempt, phase="recovery",
                              prior_action=applied, prior_failure=phase)
            payload = trace.payload(phase="recovery", attempt=attempt, retries_left=MAX_RETRIES + 1 - attempt,
                                    symptom=symptom, prefix_check=prefix, allowed_actions=allowed,
                                    saved_bytes=transfer.saved, expected_size=transfer.identity[0] if transfer.identity else None)
            schema = plan_schema(allowed)
            dump_json(run_dir / f"request-{attempt:02}.json", payload)
            decision, error, calls, elapsed = planner.request(PLAN_PROMPT, payload, schema)
            row["api_calls"] += calls
            row["api_errors"] += int(bool(error and calls))
            row["planner_s"] = (row["planner_s"] or 0.0) + elapsed
            planner_delays.append(elapsed)
            cited_latest = valid_plan(decision, allowed, payload["history"]) and (
                failure["id"] in decision["evidence_ids"] or check["id"] in decision["evidence_ids"]
            )
            if not error and cited_latest:
                plan, source = decision, "solar"
            else:
                source = "fallback"
                row["fallbacks"] += 1
                detail = error or "응답의 조치·시간·근거 검증 실패"
                if calls or not row["api_error_code"]:
                    row["api_error_code"] = detail
                trace.add("PLANNER_FAILED", reason=detail, input_id=event["id"])
        elif uses_zai:
            decision = zai_decision(run_dir, trace, row, zai_planner, failure, check, prefix, allowed, diagnosis_planner)
            if decision is not None:
                plan, source = decision, "zai"
            else:
                source = "fallback"
                row["fallbacks"] += 1
        elif mode == "mock":
            source = "mock"
            if phase == "response_header" and applied:
                plan.update(wait_s=1.5, timeout_s=1.0, reason="이전 재접속에서 응답 헤더를 받지 못해 대기와 타임아웃을 늘립니다.",
                            evidence_ids=[failure["id"], check["id"]])

        trace.add("PLAN_PROPOSED", source=source, plan=plan)
        current = {name: plan[name] for name in ("action", "wait_s", "timeout_s")}
        if source == previous_source and source in ("solar", "zai") and current != applied:
            row["adapted_after_failed_retry"] = True
        row["actions"].append({"source": source, **plan})
        row["evidence_ids"] = plan["evidence_ids"]
        if plan["action"] == "stop":
            row.update(status="stopped", reason=plan["reason"])
            row["solar_stop_decisions"] += int(source == "solar")
            if source == "zai":
                row["zai_stop_decisions"] += 1
            trace.add("STOPPED", source=source, reason=plan["reason"])
            break
        trace.add("ACTION_APPLIED", source=source, plan=plan)
        row["solar_recovery_actions"] += int(source == "solar")
        if source == "zai":
            row["zai_recovery_actions"] += 1
        applied = current
        previous_source = source
        offset = transfer.saved if plan["action"] == "resume" else 0
        timeout = plan["timeout_s"]
        if plan["wait_s"]:
            trace.report_progress("waiting_to_retry")
        time.sleep(plan["wait_s"])

    row["failure_count"] = len(row["failure_history"])
    row["recovered_after_failure"] = bool(row["failure_count"] and row["transfer_verified"])
    result = trace.add("TRANSFER_RESULT", status=row["status"], reason=row["reason"],
                       transfer_verified=row["transfer_verified"],
                       failure_count=row["failure_count"], recovered_after_failure=row["recovered_after_failure"])
    if uses_zai:
        facts = transfer_completion_facts(transfer, trace, row)
        row.update(result_message=default_result_message(row), result_message_source="local",
                   result_details=default_result_details(row, facts), result_details_source="local")
        if row["observed_errors"]:
            summarize_recovery(trace, row, result)
            explain_recovery_with_zai(run_dir, trace, row, result, zai_planner, facts)
            row["api_calls"] = row["zai_api_calls"] + row.get("solar_diagnosis_calls", 0) + row["zai_explanation_calls"]
            row["api_errors"] = row["zai_api_errors"] + row.get("solar_diagnosis_errors", 0) + row["zai_explanation_errors"]
    if mode == "solar" and planner_delays and planner.block is None:
        trace.report_progress("explaining")
        trace.add("PLANNER_INPUT", phase="final_feedback")
        payload = trace.payload(phase="final_feedback", transfer_status=row["status"])
        dump_json(run_dir / "request-feedback.json", payload)
        review, error, calls, elapsed = planner.request(FEEDBACK_PROMPT, payload, FEEDBACK_SCHEMA)
        row["api_calls"] += calls
        row["api_errors"] += int(bool(error and calls))
        if calls:
            row["feedback_s"] = round(elapsed, 6)
        if (isinstance(review, dict) and set(review) == {"summary", "evidence_ids"}
                and isinstance(review["summary"], str) and 0 < len(review["summary"].strip()) <= 850
                and valid_citations(review["evidence_ids"], payload["history"])):
            row["final_feedback_summary"] = review["summary"]
            trace.add("FINAL_FEEDBACK", source="solar", **review)
        else:
            if error:
                row["api_error_code"] = error
            trace.add("FINAL_FEEDBACK_UNAVAILABLE", reason=error or "피드백 형식·근거 검증 실패")

    if mode == "delay_matched":
        row["control_delay_s"] = round(controlled_delay, 6)
        row["control_valid"] = row["control_valid"] and row["retries"] == len(matched_delays)
    if row["planner_s"] is not None:
        row["planner_s"] = round(row["planner_s"], 6)
    if row.get("solar_diagnosis_s") is not None:
        row["solar_diagnosis_s"] = round(row["solar_diagnosis_s"], 6)
    row["received_bytes"] = transfer.received
    row["elapsed_s"] = trace.elapsed()
    stage = "completed" if row["status"] == "success" else row["status"]
    trace.report_progress(stage, received_bytes=transfer.saved)
    return row, planner_delays


def run_suite(output_root, scenarios, modes, repeat, provider=None, on_run=None, *,
              zai_provider=None, diagnosis_provider=None, on_progress=None, file_size=FILE_SIZE):
    scenarios, modes = tuple(scenarios), tuple(modes)
    if not scenarios or len(scenarios) != len(set(scenarios)) or not set(scenarios) <= SCENARIOS.keys():
        raise ValueError("서로 다른 실험 조건을 한 개 이상 지정하세요.")
    if not modes or len(modes) != len(set(modes)) or not set(modes) <= set(MODES) or not 1 <= repeat <= 10:
        raise ValueError("실행 모드와 반복 수(1~10)를 확인하세요.")
    if type(file_size) is not int or not 3 <= file_size <= (max(FILE_SIZE_OPTIONS_MIB) << 20):
        raise ValueError("파일 크기는 3바이트~256 MiB 범위여야 합니다.")
    if "solar" in modes and provider is None:
        raise ValueError("실제 Solar 실행에 API 키가 필요합니다.")
    if any(mode in ZAI_MODES for mode in modes) and zai_provider is None:
        raise ValueError("Z.ai 실행에 API 키가 필요합니다.")
    if "dual" in modes and diagnosis_provider is None:
        raise ValueError("Solar 장애 진단에 API 키가 필요합니다.")
    if "delay_matched" in modes and ("solar" not in modes or modes.index("solar") > modes.index("delay_matched")):
        raise ValueError("API 대기 시간 대조를 사용하려면 Solar를 먼저 실행하세요.")
    folder = Path(output_root) / datetime.now().strftime("recovery-%Y%m%dT%H%M%S%f")
    folder.mkdir(parents=True)
    rows = []
    data = folder / FILE_ID
    rng = random.Random(20261202)
    with data.open("xb") as stream:
        remaining = file_size
        while remaining:
            chunk_size = min(FILE_SIZE, remaining)
            stream.write(rng.randbytes(chunk_size))
            remaining -= chunk_size
    planner = Planner(provider)
    zai_planner = Planner(zai_provider) if zai_provider is not None else None
    diagnosis_planner = Planner(diagnosis_provider) if diagnosis_provider is not None else None
    for trial in range(1, repeat + 1):
        for case in scenarios:
            matched_delays = ()
            valid_solar = False
            for mode in modes:
                if mode == "delay_matched" and not valid_solar:
                    continue
                run_id = f"{case}-{trial:02}-{mode}"
                run_dir = folder / run_id
                run_dir.mkdir()
                with LocalFixture(data, case) as fixture:
                    row, delays = run_transfer(run_dir, fixture, case, mode, planner, matched_delays,
                                               zai_planner=zai_planner,
                                               diagnosis_planner=diagnosis_planner if mode == "dual" else None,
                                               on_progress=on_progress)
                    if row["transfer_verified"] and sha256_file(run_dir / "received.bin") != fixture.hash:
                        raise RuntimeError("실험 원본의 해시와 검증된 결과가 불일치합니다.")
                if mode == "solar":
                    matched_delays = delays
                    valid_solar = bool(delays) and row["api_calls"] > 0 and row["fallbacks"] == 0
                row.update(run_id=run_id, repeat=trial)
                dump_json(run_dir / "summary.json", row)
                rows.append(row)
                write_results(folder, rows)
                if on_run is not None:
                    on_run(row)
    return folder


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", nargs="+", default=["early_close", "reconnect_failure", "corrupt_partial"],
                        choices=(*SCENARIOS, "all"))
    parser.add_argument("--mode", nargs="+", default=["fixed"], choices=MODES)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--size-mib", type=int, choices=FILE_SIZE_OPTIONS_MIB, default=1,
                        help="전송 파일 크기 (MiB)")
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent / "results")
    args = parser.parse_args()
    if "all" in args.case and args.case != ["all"]:
        parser.error("all은 단독으로 선택하세요.")
    provider = zai = diagnosis = None
    if "solar" in args.mode or "dual" in args.mode:
        key = os.environ.get("UPSTAGE_API_KEY", "").strip() or getpass.getpass("Upstage API key: ").strip()
        if not key:
            parser.error("Upstage API 키가 비어 있습니다.")
        if "solar" in args.mode:
            provider = SolarProvider(key)
        if "dual" in args.mode:
            diagnosis = SolarProvider(key)
    if any(mode in ZAI_MODES for mode in args.mode):
        key = os.environ.get("ZAI_API_KEY", "").strip() or getpass.getpass("Z.ai API key: ").strip()
        if not key:
            parser.error("Z.ai API 키가 비어 있습니다.")
        zai = ZaiProvider(key)

    def display(row):
        action_count = (f"Z.ai 복구 {row['zai_recovery_actions']}회" if row["mode"] in ZAI_MODES
                        else f"Solar 복구 {row['solar_recovery_actions']}회")
        print(f"{row['run_id']} | {row['status']} | {action_count}"
              f" | API {row['api_calls']}회 | 파일 검증 {row['file_verified_s']}초", flush=True)

    folder = run_suite(args.output, SCENARIOS if args.case == ["all"] else args.case,
                       args.mode, args.repeat, provider=provider, on_run=display,
                       zai_provider=zai, diagnosis_provider=diagnosis, file_size=args.size_mib << 20)
    print(f"결과 폴더: {folder}")


if __name__ == "__main__":
    main()
