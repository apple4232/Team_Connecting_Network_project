"""Diagnose real transfers from their saved, redacted client observations."""
from __future__ import annotations

import json
from pathlib import Path
from urllib.error import HTTPError

from demo import load_jsonl
from solar_diag import SOLAR_MODEL, call_solar, interruption_label, observation_summary
from transfer_receipt import receipt_status


FAILURE_LABELS = {
    "early_connection_close": "전송 중 연결 종료",
    "timeout_or_stall": "수신 타임아웃",
    "attempt_failed": "서버 연결 또는 응답 실패",
    "unclassified_interruption": "전송 중단 · 원인 확인 불가",
    "verification_failed": "파일 무결성 검사 실패",
    "transfer_error": "전송 또는 파일 처리 오류",
}
STATES = ("failures_observed", "no_failure_observed", "insufficient_evidence")
SOLAR_TIMEOUT = 12
PROMPT = """한 파일 전송에서 접속부터 종료까지 실제로 관측한 장애를 시간순으로 나열하라.
관측된 각 장애를 반복 횟수까지 보존하고, 각 항목에 고유한 실제 evidence_id를 인용하라.
INTERRUPTED의 saved_bytes가 0 이상이고 expected_size보다 작을 때, 사유가 connection closed 또는
connection reset이면 early_connection_close, recv timeout이면 timeout_or_stall이다.
그 외 INTERRUPTED는 unclassified_interruption, ATTEMPT_FAILED는 attempt_failed다.
SHA256_MISMATCH 또는 ERROR(code=SIZE_MISMATCH)는 verification_failed, 나머지 ERROR는 transfer_error다.
이 이벤트가 하나라도 있으면 state=failures_observed로 보고하고, 다른 유형이 섞여도 각각 기록한다.
CLIENT_STOPPED는 사용자 중지다. 이후 재접속, 파일 완료, SHA256_OK 또는 최종 성공은 앞선 장애를 지우지 않는다.
장애 이벤트가 없고 FINAL_RESULT의 status=success와 SHA256_OK가 있으면 no_failure_observed다.
그 외는 insufficient_evidence다. 두 경우 네트워크 장애를 만들어 내지 말고 빈 failures 배열을 반환한다.
물리 장비나 네트워크의 원인은 추측하지 않는다. 정해진 JSON으로만 답한다."""

# Use this subset even when reading previously saved evidence. Never transmit file names,
# hashes, local addresses, raw socket errors, paths, or the output contents.
FIELDS = {
    "CONNECT_ATTEMPT": ("attempt", "offset"),
    "TRANSFER_START": ("expected_size",),
    "INTERRUPTED": ("attempt", "reason", "saved_bytes", "expected_size"),
    "ATTEMPT_FAILED": ("attempt", "phase", "saved_bytes"),
    "RECONNECTED": ("attempt",),
    "REQUEST": ("offset",),
    "TRANSFER_COMPLETED": ("bytes",),
    "SHA256_OK": ("bytes",),
    "SHA256_MISMATCH": (),
    "ERROR": ("code",),
    "CLIENT_STOPPED": ("saved_bytes",),
    "FINAL_RESULT": ("status", "hash_match", "size_match"),
}
TOKENS = {
    "reason": {"connection closed", "connection reset", "recv timeout", "recv failed"},
    "phase": {"connect", "request", "response_header", "body"},
    "code": {"SIZE_MISMATCH", "OUTPUT_EXISTS", "PROTOCOL", "NETWORK"},
    "status": {"success", "failed", "stopped"},
}


def solar_events(events):
    public = []
    for event in events:
        name = event["event"]
        if name not in FIELDS:
            continue
        row = {"event": name, "evidence_id": event["evidence_id"]}
        for key in FIELDS[name]:
            value = event.get(key)
            if key in TOKENS:
                if isinstance(value, str) and value in TOKENS[key]:
                    row[key] = value
            elif type(value) in (int, bool):
                row[key] = value
        public.append(row)
    return public


def classify_failure(event):
    name = event["event"]
    if name == "INTERRUPTED":
        return interruption_label(event) or "unclassified_interruption"
    if name == "ATTEMPT_FAILED":
        return "attempt_failed"
    if name == "SHA256_MISMATCH" or (name == "ERROR" and event.get("code") == "SIZE_MISMATCH"):
        return "verification_failed"
    if name == "ERROR":
        return "transfer_error"
    return None


def rule_history(events, outcome):
    failures = []
    current_attempt = None
    for event in events:
        if event["event"] == "CONNECT_ATTEMPT":
            current_attempt = event.get("attempt")
        kind = classify_failure(event)
        if kind is not None:
            attempt = event.get("attempt", current_attempt)
            failures.append({"evidence_id": event["evidence_id"], "kind": kind,
                             "attempt": attempt + 1 if type(attempt) is int else None,
                             "saved_bytes": event.get("saved_bytes")})
    state = "insufficient_evidence"
    if failures:
        state = "failures_observed"
    elif outcome["verified"]:
        state = "no_failure_observed"
    return {"state": state, "failures": failures}


def build_request(events):
    failure = {"type": "object", "additionalProperties": False,
               "properties": {"evidence_id": {"type": "string"},
                              "kind": {"type": "string", "enum": list(FAILURE_LABELS)}},
               "required": ["evidence_id", "kind"]}
    schema = {"type": "object", "additionalProperties": False,
              "properties": {"state": {"type": "string", "enum": list(STATES)},
                             "failures": {"type": "array", "items": failure}},
              "required": ["state", "failures"]}
    return {"model": SOLAR_MODEL, "temperature": 0, "max_tokens": 1000,
            "response_format": {"type": "json_schema", "json_schema": {
                "name": "lan_transfer_history", "strict": True, "schema": schema}},
            "messages": [{"role": "system", "content": PROMPT},
                         {"role": "user", "content": json.dumps({"events": solar_events(events)},
                                                                  ensure_ascii=False)}]}


def validate_solar(answer, rule):
    if (not isinstance(answer, dict) or set(answer) != {"state", "failures"}
            or answer["state"] not in STATES or not isinstance(answer["failures"], list)):
        raise ValueError("진단 응답 형식이 올바르지 않습니다.")
    for row in answer["failures"]:
        if (not isinstance(row, dict) or set(row) != {"evidence_id", "kind"}
                or not isinstance(row["evidence_id"], str) or not isinstance(row["kind"], str)
                or row["kind"] not in FAILURE_LABELS):
            raise ValueError("장애 항목 형식이 올바르지 않습니다.")
    expected = [{"evidence_id": item["evidence_id"], "kind": item["kind"]} for item in rule["failures"]]
    return answer["state"] == rule["state"] and answer["failures"] == expected


def save_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def diagnose_transfer(folder: Path, *, use_solar: bool, api_key: str | None):
    events = load_jsonl(folder / "evidence.jsonl")
    outcome = observation_summary(events)["final_transfer_result"]
    rule = rule_history(events, outcome)
    result = {"source": "rule", "solar_status": "disabled", "solar_response": None,
              "diagnosis": rule, "final_transfer_result": outcome,
              "receipt": receipt_status(events),
              "resume_offsets": [event["offset"] for event in events if event["event"] == "RESUME_REQUEST"
                                 and type(event.get("offset")) is int and event["offset"] > 0],
              "recovered_after_failure": bool(rule["failures"] and outcome["verified"])}
    if use_solar:
        if not api_key:
            result["solar_status"] = "missing_key"
        elif not events:
            result["solar_status"] = "no_observations"
        else:
            request = build_request(events)
            save_json(folder / "solar-request.json", request)
            try:
                raw = call_solar(request, api_key, timeout=SOLAR_TIMEOUT)
            except HTTPError as exc:
                result.update(solar_status="api_error", http_status=exc.code)
                exc.close()
            except OSError:
                result["solar_status"] = "api_error"
            except (ValueError, KeyError, IndexError, TypeError):
                result["solar_status"] = "invalid_response"
            else:
                content = raw.get("content")
                if isinstance(content, str):
                    raw["content"] = content.replace(api_key, "[가림]")
                save_json(folder / "solar-response.json", raw)
                try:
                    answer = json.loads(raw["content"])
                    accepted = validate_solar(answer, rule)
                except (ValueError, TypeError, KeyError):
                    result["solar_status"] = "invalid_response"
                else:
                    result["solar_response"] = answer
                    result["solar_status"] = "accepted" if accepted else "rejected"
                    if accepted:
                        result["source"] = "solar"
    save_json(folder / "diagnosis.json", result)
    return result
