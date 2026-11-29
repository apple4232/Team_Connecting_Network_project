"""Compare the V5 normal/delayed rule and Solar on the same transfer evidence."""
from __future__ import annotations

import argparse
import csv
import datetime
import json
import math
import os
import pathlib
import sys

import solar_diag as legacy


LABELS = ("normal_completion", "delayed_completion", "insufficient_evidence")
PROMPT = """파일 전송 기록으로 정상 완료와 지연 후 완료를 비교한다.
FINAL_RESULT가 성공이고, 재접속 또는 전송 중단 없이 본문을 완료했는지 먼저 확인한다.
그 조건을 만족하면 client_app의 BODY_RECEIVE_STATS에서 가장 긴 max_stall_s를 읽는다.
값이 delay_threshold_s 미만이면 normal_completion, 이상이면 delayed_completion이다.
필요한 기록이 없거나 이 비교의 두 상황에 해당하지 않으면 insufficient_evidence다.
판정이 가능하면 해당 BODY_RECEIVE_STATS와 성공 FINAL_RESULT의 근거 ID를 모두 인용한다.
explanation에 관측값과 판정 기준을 짧은 한국어 문장으로 설명한다. 증거에 없는 원인을 단정하지 않는다."""


def build_request(run_id: str, threshold: float) -> dict:
    request = legacy.build_request(run_id)
    data = json.loads(request["messages"][1]["content"])
    # Keep the case, expected label, and local verdict out of the request.
    del data["run_ref"]
    data["delay_threshold_s"] = threshold
    request["messages"] = [{"role": "system", "content": PROMPT},
                           {"role": "user", "content": json.dumps(data, ensure_ascii=False)}]
    schema = request["response_format"]["json_schema"]
    schema.update(name="v5_transfer_comparison", schema={
        "type": "object", "additionalProperties": False,
        "properties": {"diagnosis": {"type": "string", "enum": list(LABELS)},
                       "evidence_ids": {"type": "array", "items": {"type": "string"}},
                       "explanation": {"type": "string"}},
        "required": ["diagnosis", "evidence_ids", "explanation"],
    })
    return request


def parse_response(content: str) -> dict:
    value = json.loads(content)
    if not isinstance(value, dict) or set(value) != {"diagnosis", "evidence_ids", "explanation"}:
        raise ValueError("응답에 진단, 근거 ID, 설명이 필요합니다")
    ids, explanation = value["evidence_ids"], value["explanation"]
    if (value["diagnosis"] not in LABELS or not isinstance(ids, list)
            or not all(isinstance(eid, str) and eid for eid in ids)
            or not isinstance(explanation, str) or not explanation.strip()):
        raise ValueError("응답의 진단, 근거 ID 또는 설명 형식이 올바르지 않습니다")
    return value


def assess(answer: dict, data: dict, expected: str) -> dict:
    events = data["get_app_log_events"]
    packets = data["get_packet_summary"].get("evidence", [])
    ids = set(answer["evidence_ids"])
    existing_ids = {event["evidence_id"] for event in (*events, *packets)}
    ids_exist = ids <= existing_ids
    completed = [event for event in events if event["event"] == "FINAL_RESULT"
                 and event.get("status") == "success" and event.get("size_match") is True
                 and event.get("hash_match") is True]
    received = [event for event in events if event.get("source") == "client_app"
                and event["event"] == "BODY_RECEIVE_STATS" and event.get("max_stall_s") is not None]
    retried = any(event["event"] in {"RECONNECTED", "INTERRUPTED", "ATTEMPT_FAILED"}
                  or (event["event"] == "CONNECT_ATTEMPT" and event.get("attempt", 0) > 0)
                  for event in events)
    measured = "insufficient_evidence"
    supported = bool(ids)
    if completed and received and not retried:
        threshold = data["delay_threshold_s"]
        peak = max(event["max_stall_s"] for event in received)
        measured = "delayed_completion" if peak >= threshold else "normal_completion"
        supported = (any(event["evidence_id"] in ids for event in completed)
                     and any(event["evidence_id"] in ids and event["max_stall_s"] == peak
                             for event in received))
    elif not ids:
        supported = True  # A missing evidence claim can be made with no available IDs.
    return {"diagnosis_correct": answer["diagnosis"] == expected,
            "ids_exist": ids_exist,
            "evidence_supports": ids_exist and supported and answer["diagnosis"] == measured}


def save_json(path: pathlib.Path, value: dict) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def expected_label(run_dir: pathlib.Path, case: str, threshold: float) -> str | None:
    if case == "normal":
        return "normal_completion"
    if case != "delayed":
        return None
    # Use the experiment setting to score the verdict. Never send this log to Solar.
    stalls = [row.get("stall_seconds") for row in legacy.load_jsonl(run_dir / "logs" / "injection.jsonl")
              if row.get("event") == "STALL"]
    if len(stalls) != 1 or type(stalls[0]) not in (int, float) or not 0 < stalls[0] <= 60:
        return None
    return "delayed_completion" if stalls[0] >= threshold else "normal_completion"


def compare_run(run_id: str, meta: dict, expected: str,
                out: pathlib.Path, api_key: str | None) -> dict:
    local = meta["diagnosis"]
    request = build_request(run_id, local["delay_threshold_s"])
    data = json.loads(request["messages"][1]["content"])
    out.mkdir()
    save_json(out / "request.json", request)
    local_ids = local.get("evidence_ids", [])
    local_grade = assess({"diagnosis": local["classification"], "evidence_ids": local_ids}, data,
                         expected)
    stall = meta.get("observation", {}).get("max_stall_s")
    threshold = local["delay_threshold_s"]
    local_explanation = ""
    if stall is not None and local_grade["evidence_supports"]:
        relation = "이상입니다" if stall >= threshold else "미만입니다"
        local_explanation = (f"최종 파일 검증을 통과했고, 최대 수신 정체 {stall:.6g}초는 "
                             f"지연 기준 {threshold:.6g}초 {relation}.")
    row = {"run_id": run_id, "case": meta["case"], "expected": expected,
           "delay_threshold_s": threshold, "observed_stall_s": stall,
           "local_diagnosis": local["classification"],
           "local_correct": local_grade["diagnosis_correct"],
           "local_evidence_ids": " ".join(local_ids),
           "local_evidence_supports": local_grade["evidence_supports"],
           "local_explanation": local_explanation,
           "solar_status": "not_called", "solar_model": "", "solar_diagnosis": "",
           "solar_correct": None, "solar_ids_exist": None, "solar_evidence_supports": None,
           "solar_evidence_ids": "", "solar_explanation": "", "solar_error": ""}
    if api_key is None:
        return row
    try:
        response = legacy.call_solar(request, api_key)
    except (OSError, KeyError, IndexError, TypeError, ValueError) as exc:
        row.update(solar_status="api_error", solar_error=str(exc).replace(api_key, "[REDACTED]"))
        return row
    row["solar_model"] = response.get("model") or request["model"]
    try:
        answer = parse_response(response["content"])
    except (KeyError, TypeError, ValueError) as exc:
        row.update(solar_status="invalid_response", solar_error=str(exc).replace(api_key, "[REDACTED]"))
        return row
    grade = assess(answer, data, expected)
    row.update(solar_status="evaluated", solar_diagnosis=answer["diagnosis"],
               solar_correct=grade["diagnosis_correct"], solar_ids_exist=grade["ids_exist"],
               solar_evidence_supports=grade["evidence_supports"],
               solar_evidence_ids=" ".join(answer["evidence_ids"]),
               solar_explanation=answer["explanation"])
    return row


def main() -> int:
    legacy.force_utf8_stdout()
    parser = argparse.ArgumentParser(description="V5 정상/지연 비교 준비. --real을 지정해야 Solar 호출.")
    parser.add_argument("--art-dir", type=pathlib.Path, required=True, help="observe_run.py 결과 폴더")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--run", nargs="+", help="비교할 정상/지연 실행 ID 목록")
    selection.add_argument("--all", action="store_true", help="폴더의 모든 정상/지연 실행 비교")
    parser.add_argument("--real", action="store_true", help="실제 Solar API 호출")
    args = parser.parse_args()
    if args.real and not (args.run or args.all):
        parser.error("--real에는 호출할 실행을 --run 또는 --all로 명시하세요")
    api_key = os.environ.get(legacy.API_KEY_ENV, "").strip() if args.real else None
    if args.real and not api_key:
        parser.error(f"{legacy.API_KEY_ENV} 환경변수가 필요합니다")
    legacy.ART = args.art_dir.resolve()
    eligible = {}
    for run_id in legacy.list_runs():
        meta = legacy.load_meta(run_id)
        threshold = meta.get("diagnosis", {}).get("delay_threshold_s")
        if (meta["case"] in {"normal", "delayed"} and meta.get("scenario_reproduced") is True
                and meta.get("transfer_result", {}).get("status") == "success"
                and type(threshold) in (int, float) and math.isfinite(threshold) and threshold > 0):
            expected = expected_label(legacy.ART / run_id, meta["case"], threshold)
            if expected is not None:
                eligible[run_id] = (meta, expected)
    selected = list(dict.fromkeys(args.run)) if args.run else list(eligible)
    if not selected or any(run_id not in eligible for run_id in selected):
        parser.error("비교할 V5 정상/지연 실행이 없습니다. 지연 실행에는 logs/injection.jsonl도 필요합니다")
    stamp = datetime.datetime.now().strftime("%Y%m%dT%H%M%S%f")
    out = legacy.ART / "solar-v5" / f"{stamp}-{'REAL' if args.real else 'PREPARED'}"
    out.mkdir(parents=True)
    rows = [compare_run(run_id, *eligible[run_id], out / run_id, api_key) for run_id in selected]
    report = out / "comparison.csv"
    with report.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows({key: legacy.csv_value(value) for key, value in row.items()} for row in rows)
    print(f"[v5 compare] {'실제 호출' if args.real else '호출 없이 준비'} · {len(rows)}개 · {report}")
    if args.real and not all(row["solar_correct"] and row["solar_evidence_supports"] for row in rows):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
