"""V5.1 analysis of previously collected V5 observations."""
import argparse
import datetime
import json
import os
from pathlib import Path

import solar_diag as v5


PROMPT = """파일 전송 전체의 장애와 최종 결과를 독립적으로 분석하라.
규칙 판정은 검토할 1차 판단이다. INTERRUPTED와 그 사유를 먼저 검토하라.
완료와 SHA256_OK는 복구 성공의 근거다. 앞선 중단이 있었다면
no_failure_observed를 사용하지 마라. 알려진 유형은 V5 코드명을 그대로 사용하라.
규칙이 보류했고 관측이 충분하면 새 장애 유형 이름을 사용해도 된다.
서로 다른 알려진 중단 유형이 함께 있거나 중단 사유·크기가 부족한 경우에는
알려진 단일 유형으로 축약하지 말고 insufficient_evidence로 보류하라.
관측된 증상과 추정 원인을 구분하고, 근거가 부족하면 insufficient_evidence를
반환하고 필요한 추가 관측을 설명하라. 패킷 손실이나 혼잡은 관측 없이 단정하지 마라.
증거가 부족해도 symptoms에는 실제로 관측된 단계를, recovery에는 복구 여부를 확인할 수 없는 이유를
빈 문자열 없이 적어라. 관측되지 않은 장애나 복구는 단정하지 마라.
규칙을 뒤집으려면 rule_review에 이유를 쓰고, 규칙의 핵심 ID 전체와
반대 근거 ID를 rule_review_ids에 포함하라. 그 외에는 빈 문자열과 빈 배열을 사용하라.
diagnosis_evidence_ids는 장애 판정 근거, transfer_evidence_ids는
완료·검증 근거다. symptoms, possible_cause, recovery는 한국어로 작성하라.
추정 원인이 없으면 possible_cause는 빈 문자열로 두어라.
JSON으로만 답하고 실제 입력에 존재하는 ID만 인용하라."""

TEXT_FIELDS = ("diagnosis", "symptoms", "possible_cause", "recovery", "rule_review")
LIST_FIELDS = ("diagnosis_evidence_ids", "transfer_evidence_ids", "rule_review_ids",
               "missing_evidence")
DEFERRED = "insufficient_evidence"


def build_request(run_id, rule, events, packet, meta):
    # Withheld experiments expose only the same events as the V5 diagnosis.
    measured = {}
    if any(event["event"] == "FINAL_RESULT" for event in events):
        observation = meta.get("observation") or {}
        measured = {key: observation.get(key) for key in
                    ("max_stall_s", "reconnect_count", "bytes_received")}
        measured["resume_offset"] = meta.get("resume_offset")
        measured.update(meta.get("recovery_timing") or {})
    properties = {key: {"type": "string"} for key in TEXT_FIELDS}
    properties.update({key: {"type": "array", "items": {"type": "string"}}
                       for key in LIST_FIELDS})
    return {
        "model": v5.SOLAR_MODEL, "temperature": 0, "max_tokens": 1200,
        "response_format": {"type": "json_schema", "json_schema": {
            "name": "network_analysis", "strict": True,
            "schema": {"type": "object", "additionalProperties": False,
                       "properties": properties, "required": list(properties)},
        }},
        "messages": [
            {"role": "system", "content": PROMPT},
            {"role": "user", "content": json.dumps({
                "run_ref": run_id, "rule": rule, "measurements": measured,
                "app_events": events, "packet_summary": packet,
            }, ensure_ascii=False)},
        ],
    }


def parse_analysis(content):
    analysis = json.loads(content)
    if not isinstance(analysis, dict) or set(analysis) != set(TEXT_FIELDS + LIST_FIELDS):
        raise ValueError("V5.1 응답 필드가 스키마와 일치해야 합니다")
    for key in TEXT_FIELDS:
        if not isinstance(analysis[key], str):
            raise ValueError(f"{key}: 문자열이 필요합니다")
        analysis[key] = analysis[key].strip()
    for key in LIST_FIELDS:
        if not isinstance(analysis[key], list) or not all(
                isinstance(item, str) and item.strip() for item in analysis[key]):
            raise ValueError(f"{key}: 문자열 배열이 필요합니다")
    if not analysis["diagnosis"] or not analysis["symptoms"] or not analysis["recovery"]:
        raise ValueError("진단, 증상, 복구 설명이 필요합니다")
    return analysis


def decide(rule, analysis, events, packet):
    baseline = rule["diagnosis"]
    fallback = {"diagnosis": baseline, "source": "rule" if not rule["withheld"] else "withheld"}
    by_id = {event["evidence_id"]: event for event in events}
    packet_events = {event["evidence_id"]: event for event in (packet or {}).get("evidence", [])}
    cited = set(analysis["diagnosis_evidence_ids"])
    transfer = set(analysis["transfer_evidence_ids"])
    review = set(analysis["rule_review_ids"])
    proposed = analysis["diagnosis"]
    problems = []
    if proposed in v5.STATUSES:
        validation = v5.validate_diagnosis({
            "diagnosis": proposed, "evidence_ids": analysis["diagnosis_evidence_ids"],
            "missing_evidence": analysis["missing_evidence"],
        }, events, packet)
        problems.extend(validation["issues"])
    if (cited | transfer | review) - (by_id.keys() | packet_events.keys()):
        problems.append("unknown_evidence_id")
    interrupted = {"INTERRUPTED", "ATTEMPT_FAILED"}
    completion = {"TRANSFER_COMPLETED", "SHA256_OK"}
    transfer_types = {by_id[i]["event"] for i in transfer & by_id.keys()}
    if completion <= {event["event"] for event in events} and not completion <= transfer_types:
        problems.append("completion_evidence_missing")
    if proposed == DEFERRED:
        if not analysis["missing_evidence"]:
            problems.append("missing_observations_required")
    elif not cited or analysis["missing_evidence"]:
        problems.append("invalid_diagnosis_evidence")
    if proposed == "no_failure_observed":
        cited_types = {by_id[i]["event"] for i in cited & by_id.keys()}
        if not completion <= cited_types or any(event["event"] in interrupted for event in events):
            problems.append("normal_diagnosis_conflicts_with_observations")
    elif proposed in v5.INTERRUPTION_LABELS.values():
        if not any(v5.interruption_label(by_id[i]) == proposed for i in cited & by_id.keys()):
            problems.append("matching_interruption_required")
    elif proposed != DEFERRED:
        # A new type needs a signal beyond the transfer outcome.
        app_signal = any(by_id[i]["event"] in interrupted for i in cited & by_id.keys())
        packet_signal = any(
            packet_events[i].get("suspected_retransmission")
            or "RST" in packet_events[i].get("tcp_flags", [])
            for i in cited & packet_events.keys())
        if not (app_signal or packet_signal):
            problems.append("new_diagnosis_requires_observed_signal")

    disagreement = not rule["withheld"] and proposed != baseline
    if disagreement:
        rule_ids = set(rule["evidence_ids"])
        if not analysis["rule_review"] or not rule_ids <= review or not ((review & cited) - rule_ids):
            problems.append("disagreement_requires_rule_and_counterevidence")
    if problems:
        return {**fallback, "status": "rejected", "issues": problems}
    if disagreement:
        return {**fallback, "status": "review_required", "issues": []}
    if proposed == DEFERRED:
        return {**fallback, "status": "withheld", "issues": []}
    if rule["withheld"]:
        return {"diagnosis": proposed, "source": "solar", "status": "solar_judgment", "issues": []}
    return {**fallback, "status": "supported", "issues": []}


def save_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main():
    v5.force_utf8_stdout()
    parser = argparse.ArgumentParser(description="V5.1 규칙 판정 및 Solar 상세 분석")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--all", action="store_true")
    group.add_argument("--run")
    parser.add_argument("--art-dir", type=Path, default=v5.ART)
    parser.add_argument("--prepare-only", action="store_true", help="요청 생성만 수행")
    args = parser.parse_args()
    v5.ART = args.art_dir.resolve()
    api_key = "" if args.prepare_only else os.environ.get(v5.API_KEY_ENV, "").strip()
    if not args.prepare_only and not api_key:
        parser.error(f"{v5.API_KEY_ENV} 환경변수가 필요합니다")
    recorded = v5.list_runs()
    runs = recorded if args.all else [args.run]
    if not runs or any(run not in recorded for run in runs):
        parser.error("해당 관측 결과가 없습니다")
    if any(v5.load_meta(run).get("scenario_reproduced") is False for run in runs):
        parser.error("재현에 실패한 사례의 관측 로그를 확인하세요")
    stamp = datetime.datetime.now().strftime("%Y%m%dT%H%M%S%f")
    batch = v5.ART / "solar-analysis" / stamp
    summary = []
    for run_id in runs:
        meta = v5.load_meta(run_id)
        events = v5.get_app_log_events(run_id)
        packet = v5.get_packet_summary(run_id)
        rule = v5.rule_diagnosis(events)
        request = build_request(run_id, rule, events, packet, meta)
        out = batch / run_id
        out.mkdir(parents=True)
        save_json(out / "request.json", request)
        row = {"run_id": run_id, "case": meta.get("case"), "rule": rule,
               "measurements": json.loads(request["messages"][1]["content"])["measurements"],
               "decision": {"diagnosis": rule["diagnosis"],
                            "source": "withheld" if rule["withheld"] else "rule",
                            "status": "prepared", "issues": []}}
        if api_key:
            try:
                response = v5.call_solar(request, api_key)
                save_json(out / "response_raw.json", response)
                analysis = parse_analysis(response["content"])
                row["solar_model"] = response.get("model") or v5.SOLAR_MODEL
                row["solar"] = analysis
                row["decision"] = decide(rule, analysis, events, packet)
            except (OSError, KeyError, IndexError, TypeError, ValueError) as exc:
                row["decision"]["status"] = "error"
                row["decision"]["issues"] = [str(exc).replace(api_key, "[REDACTED]")]
        save_json(out / "analysis.json", row)
        summary.append(row)
        print(f"[v5.1] {row['case']} · {row['decision']['diagnosis']} · {row['decision']['status']}")
    save_json(batch / "summary.json", summary)
    print(f"[v5.1] {batch / 'summary.json'}")
    return int(any(row["decision"]["status"] in {"error", "rejected", "review_required"}
                   for row in summary))


if __name__ == "__main__":
    raise SystemExit(main())
