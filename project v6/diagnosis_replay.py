"""Score saved Solar diagnostics or evaluate a blinded application-log replay."""

import argparse
import csv
from getpass import getpass
import json
import os
from pathlib import Path
import sys
from time import perf_counter

from solar_provider import SolarError, SolarProvider


EXPECTED = {
    "normal": "no_failure_observed",
    "delayed": "no_failure_observed",
    "early_close": "early_connection_close",
    "repeated_close": "early_connection_close",
    "close_then_timeout": "insufficient_evidence",
    "stall": "timeout_or_stall",
    "insufficient": "insufficient_evidence",
}
REASONS = {
    "connection closed": "early_connection_close",
    "connection reset": "early_connection_close",
    "recv timeout": "timeout_or_stall",
}
INSUFFICIENT = "insufficient_evidence"
NORMAL = "no_failure_observed"
ARRAY_OF_IDS = {"type": "array", "items": {"type": "string"}}
SCHEMA = {
    "type": "object", "additionalProperties": False,
    "properties": {
        "diagnosis": {"type": "string", "enum": sorted(set(EXPECTED.values()))},
        "evidence_ids": ARRAY_OF_IDS,
        "withheld": {"type": "boolean"},
        "missing_evidence": ARRAY_OF_IDS,
    },
    "required": ["diagnosis", "evidence_ids", "withheld", "missing_evidence"],
}
SYSTEM = """한 번의 파일 전송에서 최초 접속부터 재시도 종료까지 발생한 중단을 판정한다.
관측 기록을 처음부터 읽고, 나중의 파일 검증 성공과 앞서 발생한 중단을 별도로 해석한다.
1. 먼저 모든 INTERRUPTED 이벤트에서 reason, saved_bytes, expected_size를 확인한다.
   0 <= saved_bytes < expected_size이고 reason이 connection closed 또는 connection reset이면
   early_connection_close, recv timeout이면 timeout_or_stall이다. 해당 INTERRUPTED ID를 인용한다.
2. 이후 재접속, 이어받기, TRANSFER_COMPLETED, SHA256_OK가 있어도 앞선 중단 판정은 유지한다.
3. INTERRUPTED와 ATTEMPT_FAILED가 모두 없고 TRANSFER_COMPLETED 및 SHA256_OK가 있으면
   no_failure_observed다. 두 이벤트 ID를 모두 인용한다.
4. 단정할 기록이 부족하거나 위 규칙에 서로 다른 중단 분류가 동시에 해당하면
   insufficient_evidence로 보류하고 어떤 기록이 부족하거나 충돌하는지 적는다.
관측 기록과 근거 ID만 사용한다. 보류할 때만 withheld=true 및 비어 있지 않은 missing_evidence를 쓴다.
다른 진단에서는 withheld=false, missing_evidence=[]이고 evidence_ids에 최소 한 항목이 필요하다."""

# Keep only the observation fields used to assess transfer interruption.
APP_FIELDS = {
    "ACCEPTED": ("conn_id",),
    "REQUEST": ("conn_id", "offset"),
    "SEND_START": ("conn_id", "offset", "remaining"),
    "CONNECTION_CLOSED": ("conn_id", "file_pos", "bytes_sent", "by"),
    "TRANSFER_START": ("expected_size",),
    "INTERRUPTED": ("attempt", "reason", "saved_bytes", "expected_size"),
    "ATTEMPT_FAILED": ("attempt", "phase", "saved_bytes"),
    "RECONNECTED": ("attempt",),
    "TRANSFER_COMPLETED": ("bytes",),
    "SHA256_OK": ("bytes",),
}
SAFE_STRINGS = set(REASONS) | {
    "recv failed", "connect", "request", "response_header", "body", "client", "server",
}
CSV_FIELDS = (
    "replay_id", "run_id", "case", "expected", "input", "response_source", "rule_diagnosis", "rule_correct",
    "rule_evidence_ids", "model", "response_status", "model_diagnosis", "model_correct",
    "model_evidence_ids", "ids_exist", "evidence_supports", "api_error", "api_s", "response",
)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def allowed_events(path):
    events = []
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        if not line.strip():
            continue
        record = json.loads(line)
        event = record.get("event")
        eid = record.get("evidence_id")
        if event not in APP_FIELDS or not isinstance(eid, str) or not eid.isascii() or not (
            eid.startswith("E") and eid[1:].isdigit()
        ):
            continue
        filtered = {"evidence_id": eid, "event": event}
        for key in APP_FIELDS[event]:
            value = record.get(key)
            if type(value) is int or (isinstance(value, str) and value in SAFE_STRINGS):
                filtered[key] = value
        events.append(filtered)
    return events


def event_label(event):
    saved, expected = event.get("saved_bytes"), event.get("expected_size")
    if (event.get("event") == "INTERRUPTED" and type(saved) is int
            and type(expected) is int and 0 <= saved < expected):
        return REASONS.get(event.get("reason"))
    return None


def rule_score(events):
    labels = {label for event in events if (label := event_label(event)) is not None}
    unclassified = any(event.get("event") == "INTERRUPTED" and event_label(event) is None
                       for event in events)
    if len(labels) == 1 and not unclassified:
        label = next(iter(labels))
        return label, [event["evidence_id"] for event in events if event_label(event) == label]
    if not any(e.get("event") in {"INTERRUPTED", "ATTEMPT_FAILED"} for e in events):
        completed = [e["evidence_id"] for e in events if e.get("event") == "TRANSFER_COMPLETED"]
        verified = [e["evidence_id"] for e in events if e.get("event") == "SHA256_OK"]
        if completed and verified:
            return NORMAL, [completed[-1], verified[-1]]
    return INSUFFICIENT, []


def load_answer(content):
    if isinstance(content, str):
        text = content.strip()
        if text.startswith("```") and text.endswith("```"):
            text = text.partition("\n")[2][:-3].strip()
        content = json.loads(text)
    if not isinstance(content, dict) or set(content) != set(SCHEMA["required"]):
        raise ValueError("Invalid diagnosis response fields")
    if content["diagnosis"] not in EXPECTED.values() or type(content["withheld"]) is not bool:
        raise ValueError("Invalid diagnosis response type")
    for field in ("evidence_ids", "missing_evidence"):
        if not isinstance(content[field], list) or not all(isinstance(x, str) and x.strip() for x in content[field]):
            raise ValueError(f"Invalid {field}")
    withheld = content["diagnosis"] == INSUFFICIENT
    if content["withheld"] != withheld or bool(content["missing_evidence"]) != withheld:
        raise ValueError("Invalid withholding decision")
    if not withheld and not content["evidence_ids"]:
        raise ValueError("Diagnosis has no evidence IDs")
    return content


def score_answer(content, events, packet, expected):
    answer = load_answer(content)
    cited = set(answer["evidence_ids"])
    event_by_id = {event["evidence_id"]: event for event in events}
    packet_ids = {event["evidence_id"] for event in packet.get("evidence", []) if "evidence_id" in event}
    existing = cited <= (set(event_by_id) | packet_ids)
    observations = [event_by_id[eid] for eid in cited if eid in event_by_id]
    actual = answer["diagnosis"]
    rule, _ = rule_score(events)
    if actual == INSUFFICIENT:
        supports = rule == INSUFFICIENT
    elif actual == NORMAL:
        types = {e.get("event") for e in observations}
        supports = rule == NORMAL and {"TRANSFER_COMPLETED", "SHA256_OK"} <= types
    else:
        supports = rule == actual and any(event_label(e) == actual for e in observations)
    return {
        "response_status": "evaluated", "model_diagnosis": actual, "model_correct": actual == expected,
        "model_evidence_ids": " ".join(answer["evidence_ids"]),
        "ids_exist": existing, "evidence_supports": existing and supports,
    }


def base_row(run_dir, events, input_path, response_source):
    meta = read_json(run_dir / "run_meta.json")
    case = meta.get("case")
    if case not in EXPECTED:
        raise ValueError(f"Unsupported diagnosis case: {run_dir}")
    if meta.get("scenario_reproduced") is False:
        raise ValueError(f"Scenario did not reproduce: {run_dir}")
    label, ids = rule_score(events)
    return {
        "run_id": run_dir.name, "case": case, "expected": EXPECTED[case],
        "input": str(input_path), "response_source": response_source,
        "rule_diagnosis": label, "rule_correct": label == EXPECTED[case],
        "rule_evidence_ids": " ".join(ids), "response_status": "not_requested",
    }


def score_content(row, content, events, packet):
    try:
        row.update(score_answer(content, events, packet, row["expected"]))
    except ValueError:
        row["response_status"] = "invalid_response"


def replay_saved(batch):
    artifact_root = batch.parent.parent
    for saved_run in sorted(batch.iterdir()):
        request_path = saved_run / "request.json"
        if not request_path.is_file():
            continue
        request = read_json(request_path)
        user = next(message["content"] for message in request["messages"] if message["role"] == "user")
        exact = json.loads(user)
        events = exact["get_app_log_events"]
        packet = exact.get("get_packet_summary") or {}
        row = base_row(artifact_root / saved_run.name, events, request_path, "saved_exact")
        response_path = saved_run / "response_raw.json"
        error_path = saved_run / "error.txt"
        row["model"] = request.get("model")
        if response_path.is_file():
            response = read_json(response_path)
            row["model"] = response.get("model") or row["model"]
            row["response"] = str(response_path)
            score_content(row, response.get("content"), events, packet)
        elif error_path.is_file():
            row.update(response_status="api_error", api_error="saved_failure", response=str(error_path))
        yield row


def find_runs(input_dirs):
    runs = set()
    for root in input_dirs:
        root = root.resolve(strict=True)
        candidates = [root] if (root / "run_meta.json").is_file() else root.iterdir()
        matching = [d for d in candidates if (d / "run_meta.json").is_file() and (d / "evidence.jsonl").is_file()]
        if not matching:
            raise ValueError(f"No runs with diagnosis evidence in {root}")
        runs.update(matching)
    return sorted(runs)


def replay_fresh(run_dir, replay_id, provider, requests_dir, answers_dir):
    evidence_path = run_dir / "evidence.jsonl"
    events = allowed_events(evidence_path)
    source = "live" if provider is not None else "offline_answers" if answers_dir else "rule_only"
    row = base_row(run_dir, events, evidence_path, source)
    row["replay_id"] = replay_id
    payload = {"get_app_log_events": events}
    if requests_dir is not None:
        request = {"system": SYSTEM, "payload": payload, "schema": SCHEMA}
        with (requests_dir / f"{replay_id}.json").open("x", encoding="utf-8") as out:
            json.dump(request, out, ensure_ascii=False, indent=2)
    if answers_dir is not None:
        path = answers_dir / f"{replay_id}.json"
        if path.is_file():
            row["response"] = str(path)
            score_content(row, read_json(path), events, {})
        else:
            row["response_status"] = "missing_answer"
    if provider is not None:
        row["model"] = provider.model
        start = perf_counter()
        try:
            answer = provider.complete(SYSTEM, payload, SCHEMA)
        except SolarError as exc:
            status = "invalid_response" if exc.code == "invalid_response" else "api_error"
            row.update(response_status=status, api_error=f"HTTP {exc.status} {exc.code}" if exc.status else exc.code)
        else:
            score_content(row, answer, events, {})
        row["api_s"] = round(perf_counter() - start, 3)
    return row


def write_rows(output, rows):
    writer = csv.DictWriter(output, fieldnames=CSV_FIELDS)
    writer.writeheader()
    for row in rows:
        writer.writerow({key: "'" + value if isinstance(value, str) and value.lstrip()[:1] in ("=", "+", "-", "@")
                         else value for key, value in row.items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sources = parser.add_mutually_exclusive_group(required=True)
    sources.add_argument("--input-dir", type=Path, action="append", help="Run or suite directory; repeatable")
    sources.add_argument("--saved-batch", type=Path, action="append", help="Existing solar/<stamp>-REAL directory; repeatable")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--solar", action="store_true", help="Make one real request per input run")
    modes.add_argument("--answers-dir", type=Path, help="Score offline JSON answers named by blinded replay_id")
    parser.add_argument("--requests-dir", type=Path, help="Export blinded requests to a new or empty directory")
    parser.add_argument("--model", help="Override the shared Solar provider's default model")
    parser.add_argument("--out", type=Path, help="Write CSV to a new file (default: stdout)")
    args = parser.parse_args()
    if args.saved_batch and (args.solar or args.answers_dir or args.requests_dir):
        parser.error("--solar, --answers-dir and --requests-dir require --input-dir")
    if args.model and not args.solar:
        parser.error("--model requires --solar")
    if args.out and args.out.exists():
        parser.error(f"Output already exists: {args.out}")
    if args.out and not args.out.parent.is_dir():
        parser.error(f"Output directory does not exist: {args.out.parent}")
    if args.answers_dir and not args.answers_dir.is_dir():
        parser.error(f"Answer directory does not exist: {args.answers_dir}")

    try:
        if args.saved_batch:
            rows = [row for batch in args.saved_batch for row in replay_saved(batch.resolve(strict=True))]
        else:
            runs = find_runs(args.input_dir)
            if args.requests_dir:
                args.requests_dir.mkdir(parents=True, exist_ok=True)
                if any(args.requests_dir.iterdir()):
                    parser.error(f"Request directory is not empty: {args.requests_dir}")
            provider = None
            if args.solar:
                key = os.environ.get("UPSTAGE_API_KEY") or (getpass("Solar API key: ") if sys.stdin.isatty() else "")
                if not key.strip():
                    parser.error("Set UPSTAGE_API_KEY or run in an interactive terminal")
                provider = SolarProvider(key, **({"model": args.model} if args.model else {}))
            rows = [replay_fresh(run, f"case-{index:03d}", provider, args.requests_dir, args.answers_dir)
                    for index, run in enumerate(runs, 1)]
        if not rows:
            parser.error("No request/response runs found")
        if args.out:
            with args.out.open("x", encoding="utf-8-sig", newline="") as output:
                write_rows(output, rows)
        else:
            if hasattr(sys.stdout, "reconfigure"):
                sys.stdout.reconfigure(encoding="utf-8", newline="")
            write_rows(sys.stdout, rows)
    except (OSError, ValueError, KeyError, SolarError, StopIteration) as exc:
        parser.error(str(exc))

    evaluated = sum(row["response_status"] == "evaluated" for row in rows)
    correct = sum(row.get("model_correct") is True for row in rows)
    rule_correct = sum(row["rule_correct"] for row in rows)
    errors = sum(row["response_status"] == "api_error" for row in rows)
    invalid = sum(row["response_status"] == "invalid_response" for row in rows)
    print(f"Cases={len(rows)}. Rule correct={rule_correct}. Solar correct={correct}/{evaluated} evaluated. "
          f"API errors={errors}. Invalid responses={invalid}.", file=sys.stderr)


if __name__ == "__main__":
    main()
