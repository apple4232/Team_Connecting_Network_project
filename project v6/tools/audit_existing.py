"""Summarize saved GUI and diagnostic evidence without running an experiment."""

import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def read_cycle(path):
    with path.open(encoding="utf-8-sig") as source:
        return [json.loads(line) for line in source if line.strip()]


def duration(started, ended):
    if isinstance(started, (int, float)) and isinstance(ended, (int, float)) and ended >= started:
        return round(ended - started, 3)
    return None


def audit_gui_run(folder):
    summary_path = folder / "summary.json"
    cycle_path = folder / "cycle.jsonl"
    scenario_path = folder / "injection.json"
    summary = read_json(summary_path)
    cycle = read_cycle(cycle_path)
    scenario = read_json(scenario_path).get("case") if scenario_path.is_file() else None
    query, verification, transfer, stopped = None, {}, {}, False
    decisions, failures = [], []
    for entry in cycle:
        event = entry.get("event")
        if event == "PLANNER_INPUT":
            query = entry
        elif event in {"PLAN_PROPOSED", "FINAL_FEEDBACK", "PLANNER_FAILURE"}:
            request = query or {}
            details = entry.get("plan") or entry.get("review") or {}
            call = {
                "phase": entry.get("phase") or request.get("phase"),
                "round": request.get("round"),
                "source": entry.get("source"),
                "elapsed_s": duration(request.get("elapsed_s"), entry.get("elapsed_s")),
            }
            if event == "PLANNER_FAILURE":
                call["error_type"] = entry.get("error_type")
                failures.append(call)
            else:
                call.update({key: details.get(key) for key in ("action", "wait_s", "timeout_s", "evidence_ids")})
                decisions.append(call)
            query = None
        elif event == "FINAL_VALIDATION":
            verification = entry
        elif event == "TRANSFER_RESULT":
            transfer = entry
        elif event == "STOPPED":
            stopped = True

    recovery_plans = [d for d in decisions if d["phase"] == "recovery"]
    # A stop counts as a model decision even when no transfer action follows.
    solar_stop = stopped and bool(recovery_plans) and (
        recovery_plans[-1]["source"], recovery_plans[-1]["action"]
    ) == ("solar", "stop")
    actual = [d for d in decisions if d["source"] == "solar"]
    applied = [
        {"source": e.get("source"), "action": (e.get("plan") or {}).get("action")}
        for e in cycle if e.get("event") == "ACTION_APPLIED"
    ]
    verified = verification.get("size_match") is True and verification.get("hash_match") is True
    return {
        "run": folder.name,
        "scenario": scenario,
        "mode": summary.get("mode"),
        "status": transfer.get("status") or summary.get("status"),
        "verified": verified,
        "interruption_count": transfer.get("interruptions"),
        "solar_stop": solar_stop,
        "real_api_requests": summary.get("real_api_requests", summary.get("api_requests")),
        "actual_solar_responses": actual,
        "planner_failures": failures,
        "applied_actions": applied,
        "bytes_received": summary.get("received_bytes_including_restarts"),
        "recovery_s": summary.get("recovery_s"),
        "verified_file_s": verification.get("elapsed_s") if verified else None,
        "transfer_result_s": transfer.get("elapsed_s"),
        "run_elapsed_s": summary.get("elapsed_s"),
        "sources": {"summary": str(summary_path), "cycle": str(cycle_path),
                    "scenario": str(scenario_path) if scenario_path.is_file() else None},
    }


def audit_comparison(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        fields = reader.fieldnames or []
        if not {"case", "solar_diagnosis", "solar_error"} <= set(fields):
            raise ValueError(f"Not a Solar comparison CSV: {path}")
        rule_correct = "local_correct" if "local_correct" in fields else "rule_correct"
        rows = []
        for row in reader:
            error = (row.get("solar_error") or "").strip()
            diagnosis = (row.get("solar_diagnosis") or "").strip()
            rows.append({
                "run": row.get("run_id"), "scenario": row.get("case"),
                "expected": row.get("expected"), "solar_diagnosis": diagnosis or None,
                "response_status": "error" if error else "answered" if diagnosis else "unavailable",
                "rule_correct": parse_flag(row.get(rule_correct)),
                "solar_correct": parse_flag(row.get("solar_correct")),
                "solar_evidence_supports": parse_flag(row.get("solar_evidence_supports")),
            })
    return {
        "source": str(path), "rows": rows,
        "answered": sum(r["response_status"] == "answered" for r in rows),
        "errors": sum(r["response_status"] == "error" for r in rows),
        "solar_correct": sum(r["solar_correct"] is True for r in rows),
        "rule_correct": sum(r["rule_correct"] is True for r in rows),
    }


def parse_flag(value):
    normalized = (value or "").strip().lower()
    if normalized in {"true", "false"}:
        return normalized == "true"
    return None


def summarize_gui(runs):
    response_times = {"recovery": [], "final_feedback": []}
    for run in runs:
        for response in run["actual_solar_responses"]:
            if response["phase"] in response_times and response["elapsed_s"] is not None:
                response_times[response["phase"]].append(response["elapsed_s"])
    return {
        "outcomes": dict(Counter(run["status"] for run in runs)),
        "verified_files": sum(run["verified"] for run in runs),
        "runs_with_verified_solar_recovery": sum(
            run["verified"] and any(action["source"] == "solar" for action in run["applied_actions"])
            for run in runs
        ),
        "solar_stops": sum(run["solar_stop"] for run in runs),
        "actual_solar_responses": sum(len(run["actual_solar_responses"]) for run in runs),
        "real_api_requests": sum(run["real_api_requests"] or 0 for run in runs),
        "planner_failures": dict(Counter(
            failure["error_type"] or "unknown" for run in runs for failure in run["planner_failures"]
        )),
        "fallback_actions": sum(
            action["source"] == "fallback" for run in runs for action in run["applied_actions"]
        ),
        "solar_response_time_s": {
            phase: {"count": len(samples), "min": min(samples), "max": max(samples)} if samples else None
            for phase, samples in response_times.items()
        },
    }


def format_value(value):
    return "—" if value is None else str(value).replace("|", r"\|").replace("\n", " ")


def markdown(report):
    blocks = ["# Solar 기존 실행 기록", ""]
    total = report["gui_summary"]
    if report["gui_runs"]:
        blocks += [
            f"- GUI {len(report['gui_runs'])}건 중 파일 검증 {total['verified_files']}건, "
            f"Solar 조치가 적용된 파일 검증 성공 {total['runs_with_verified_solar_recovery']}건.",
            f"- 실제 API 요청 {total['real_api_requests']}회, 기록으로 확인된 Solar 응답 "
            f"{total['actual_solar_responses']}회, Solar 중단 결정 {total['solar_stops']}건, "
            f"기본 대체 조치 {total['fallback_actions']}회.",
        ]
        if total["planner_failures"]:
            errors = ", ".join(f"{name} {count}회" for name, count in sorted(total["planner_failures"].items()))
            blocks.append(f"- 조치 제안·피드백 오류 {errors}.")
        for phase, value in total["solar_response_time_s"].items():
            if value is not None:
                label = "조치 제안" if phase == "recovery" else "최종 피드백"
                blocks.append(f"- {label} 응답 시간 {value['min']:.3f}–{value['max']:.3f}초 ({value['count']}회).")
        blocks += ["", "| 사례 | 전송 | 조치 출처·동작 | 요청/응답 | 복구 초 | 파일 검증 초 | 전체 초 | 근거 |",
                   "|---|---|---|---:|---:|---:|---:|---|"]
        for run in report["gui_runs"]:
            actions = [f"{a['source']} {a['action']}" for a in run["applied_actions"]]
            if run["solar_stop"]:
                actions.append("Solar stop")
            values = [run["scenario"], run["status"], ", ".join(actions) or None,
                      f"{format_value(run['real_api_requests'])}/{len(run['actual_solar_responses'])}",
                      run["recovery_s"], run["verified_file_s"], run["run_elapsed_s"]]
            cycle = Path(run["sources"]["cycle"]).as_posix()
            summary = Path(run["sources"]["summary"]).as_posix()
            links = f"{run['run']} [이벤트](<{cycle}>) · [요약](<{summary}>)"
            blocks.append("| " + " | ".join([*(format_value(v) for v in values), links]) + " |")

    for comparison in report["comparisons"]:
        path = Path(comparison["source"])
        blocks.extend([
            "", f"[{path.name}](<{path.as_posix()}>) 결과 {len(comparison['rows'])}건. "
            f"규칙 정답 {comparison['rule_correct']}건, Solar 정답 {comparison['solar_correct']}건, "
            f"Solar 진단 응답 {comparison['answered']}건, 오류 {comparison['errors']}건.",
        ])
        for row in comparison["rows"]:
            if row["solar_correct"] is False and row["response_status"] == "answered":
                blocks.append(f"- {row['scenario']}에서 `{row['expected']}` 기대, `{row['solar_diagnosis']}` 응답.")
    blocks.extend(["", *[f"- {gap}" for gap in report["controls_gaps"]]])
    return "\n".join(blocks)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gui-artifacts", type=Path, action="append", default=[],
                        help="GUI run folder or parent folder containing GUI runs (repeatable)")
    parser.add_argument("--comparison", type=Path, action="append", default=[],
                        help="Saved Solar diagnostic comparison CSV (repeatable)")
    parser.add_argument("--format", choices=("markdown", "json"), default="markdown")
    args = parser.parse_args()
    if not args.gui_artifacts and not args.comparison:
        parser.error("provide --gui-artifacts or --comparison")

    folders = set()
    try:
        for root in args.gui_artifacts:
            root = root.resolve(strict=True)
            candidates = [root] if (root / "summary.json").is_file() else sorted(root.iterdir())
            matches = [d for d in candidates if (d / "summary.json").is_file() and (d / "cycle.jsonl").is_file()]
            if not matches:
                raise ValueError(f"No GUI runs with summary.json and cycle.jsonl: {root}")
            folders.update(matches)
        runs = [audit_gui_run(folder) for folder in sorted(folders)]
        comparisons = [audit_comparison(path.resolve(strict=True)) for path in args.comparison]
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    report = {"gui_runs": runs, "gui_summary": summarize_gui(runs), "comparisons": comparisons,
              "controls_gaps": []}
    if runs:
        report["controls_gaps"].append(
            "저장 기록은 실제 조치와 결과를 보여줍니다. 정책 간 성능 비교에는 같은 장애 조건의 반복 실험과 "
            "모델 응답 시간에 해당하는 대기를 적용한 규칙 기반 대조군이 필요합니다."
        )
    if comparisons:
        report["controls_gaps"].append(
            "진단 비교 CSV는 분류와 근거 선택을 평가합니다. GUI의 실제 복구 성공률과 별도로 해석합니다."
        )
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2) if args.format == "json" else markdown(report))


if __name__ == "__main__":
    main()
