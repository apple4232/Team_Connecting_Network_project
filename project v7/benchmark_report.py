"""Write the run-by-run CSV and the Korean benchmark summary."""

import csv
import io
import math
import os
import tempfile
from collections import defaultdict
from pathlib import Path
from statistics import median
from typing import Optional


_COLUMNS = (
    "case", "mode", "repeat", "run_id", "status", "transfer_verified",
    "solar_recovery_actions", "solar_stop_decisions", "fallbacks", "api_calls",
    "api_errors", "file_verified_s", "planner_s", "feedback_s", "retries",
    "received_bytes", "reason", "control_valid", "control_delay_s",
    "adapted_after_failed_retry", "api_error_code",
)
_TRANSFER_COLUMNS = ("file_size_bytes", "failure_count", "recovered_after_failure")
_ROLE_COLUMNS = (
    "zai_api_calls", "zai_api_errors", "zai_api_error_code", "zai_recovery_actions",
    "zai_stop_decisions", "zai_last_diagnosis", "zai_rejected_responses", "summary_api_calls", "summary_api_errors",
    "summary_api_error_code", "summary_source", "final_feedback_summary", "zai_model",
)
_DIAGNOSIS_COLUMNS = (
    "solar_diagnosis_calls", "solar_diagnosis_errors", "solar_diagnosis_error_code",
    "solar_diagnosis_s", "solar_last_diagnosis", "solar_diagnosis_rejections",
)
_EXPLANATION_METRICS = (
    "zai_explanation_calls", "zai_explanation_errors", "zai_explanation_error", "zai_explanation_s",
)
_EXPLANATION_FIELDS = ("problem", "recovery", "outcome", "status", "evidence_ids")
_EXPLANATION_COLUMNS = _EXPLANATION_METRICS + tuple(f"zai_explanation_{name}" for name in _EXPLANATION_FIELDS)
_MESSAGE_EXPLANATION_COLUMNS = _EXPLANATION_METRICS + ("zai_explanation_status", "zai_explanation_evidence_ids")
_MESSAGE_COLUMNS = ("result_message", "result_message_source")
_RESULT_DETAIL_FIELDS = ("problem", "recovery", "outcome")
_RESULT_DETAIL_COLUMNS = tuple(f"result_detail_{field}" for field in _RESULT_DETAIL_FIELDS) + ("result_details_source",)
_ROLE_MODES = {"dual", "zai"}
_MODE_NAMES = {
    "fixed": "기본 규칙 (fixed)",
    "solar": "실제 Solar (solar)",
    "delay_matched": "Solar 대기 시간 대조군 (delay_matched)",
    "mock": "모의 실행 (mock)",
    "dual": "Solar 진단 + Z.ai 복구 (dual)",
    "dual_summary": "이전 Z.AI 복구 · Solar 요약 (dual)",
    "zai": "Z.AI 복구 · 프로그램 요약 (zai)",
}


def _is_serial_mode(row: dict) -> bool:
    return row.get("mode") == "dual" and any(row.get(field) not in (None, "") for field in _DIAGNOSIS_COLUMNS)


def _has_explanation_fields(row: dict) -> bool:
    return "zai_explanation" in row or any(field in row for field in _EXPLANATION_METRICS)


def _has_message_fields(row: dict) -> bool:
    return any(field in row for field in _MESSAGE_COLUMNS)


def _csv_cell(value):
    if value is None:
        return ""
    if isinstance(value, str):
        stripped = value.lstrip()
        if value.startswith(("\t", "\r", "\n")) or stripped.startswith(("=", "+", "-", "@")):
            return "'" + value
    return value


def _csv_text(rows: list[dict]) -> str:
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    columns = _COLUMNS
    if any("failure_count" in row for row in rows):
        columns += _TRANSFER_COLUMNS
    if any(row.get("mode") in _ROLE_MODES for row in rows):
        columns += _ROLE_COLUMNS
    if any(_is_serial_mode(row) for row in rows):
        columns += _DIAGNOSIS_COLUMNS
    if any(_has_explanation_fields(row) for row in rows):
        archived_explanation = any(_has_explanation_fields(row) and not _has_message_fields(row) for row in rows)
        columns += _EXPLANATION_COLUMNS if archived_explanation else _MESSAGE_EXPLANATION_COLUMNS
    if any(_has_message_fields(row) for row in rows):
        columns += _MESSAGE_COLUMNS
    if any("result_details" in row or "result_details_source" in row for row in rows):
        columns += _RESULT_DETAIL_COLUMNS
    writer.writerow(columns)
    for row in rows:
        explanation = row.get("zai_explanation")
        values = row
        if isinstance(explanation, dict):
            details = {f"zai_explanation_{field}": explanation.get(field) for field in _EXPLANATION_FIELDS}
            ids = explanation.get("evidence_ids")
            details["zai_explanation_evidence_ids"] = (
                " ".join(ids) if isinstance(ids, list) and all(isinstance(eid, str) for eid in ids) else ""
            )
            values = {**row, **details}
        result_details = row.get("result_details")
        if isinstance(result_details, dict):
            values = {**values, **{f"result_detail_{field}": result_details.get(field) for field in _RESULT_DETAIL_FIELDS}}
        writer.writerow(_csv_cell(values.get(name)) for name in columns)
    return stream.getvalue()


def _known_values(rows: list[dict], field: str) -> list:
    return [value for row in rows if (value := row.get(field)) is not None]


def _numbers(rows: list[dict], field: str) -> list:
    return [value for value in _known_values(rows, field)
            if type(value) in (int, float) and math.isfinite(value)]


def _total(rows: list[dict], field: str) -> str:
    values = _numbers(rows, field)
    return f"{sum(values):,}" if values else ""


def _count_boolean(rows: list[dict], field: str, expected: bool) -> str:
    values = [value for value in _known_values(rows, field) if isinstance(value, bool)]
    return str(values.count(expected)) if values else ""


def _median_seconds(rows: list[dict], field: str) -> str:
    values = _numbers(rows, field)
    return f"{median(values):.3f}" if values else ""


def _table(headers: tuple, rows: list) -> str:
    def line(cells):
        escaped = [str(cell).replace("|", r"\|").replace("\r", " ").replace("\n", " ")
                   for cell in cells]
        return "| " + " | ".join(escaped) + " |"

    return "\n".join([line(headers), line(["---"] * len(headers)), *(line(row) for row in rows)])


def _markdown_text(rows: list[dict]) -> str:
    by_case_and_mode = defaultdict(list)
    for row in rows:
        mode = row.get("mode") or ""
        if mode == "dual" and not _is_serial_mode(row):
            mode = "dual_summary"
        by_case_and_mode[(row.get("case") or "", mode)].append(row)

    outcomes = []
    timings = []
    model_roles = []
    serial_roles = []
    explanations = []
    mode_order = {mode: index for index, mode in enumerate(_MODE_NAMES)}
    for case, mode in sorted(by_case_and_mode,
                             key=lambda item: (item[0], mode_order.get(item[1], len(mode_order)), item[1])):
        group = by_case_and_mode[(case, mode)]
        label = _MODE_NAMES.get(mode, mode)
        explanation_rows = [row for row in group if _has_explanation_fields(row)]
        if mode == "zai" and explanation_rows:
            label = "Z.ai 단독 (zai)"
        valid = [row for row in group if row.get("control_valid") is not False]
        verified = [row for row in valid if row.get("transfer_verified") is True]
        statuses = _known_values(group, "status")
        outcomes.append((
            case, label, len(group), _count_boolean(group, "transfer_verified", True),
            str(statuses.count("stopped")) if statuses else "",
            _total(group, "solar_recovery_actions"), _total(group, "solar_stop_decisions"),
            _total(group, "api_calls"), _total(group, "api_errors"),
            _total(group, "fallbacks"), _count_boolean(group, "control_valid", False),
        ))
        timings.append((
            case, label, _median_seconds(verified, "file_verified_s"),
            _median_seconds(valid, "planner_s"), _median_seconds(valid, "feedback_s"),
            _total(valid, "retries"), _total(valid, "received_bytes"),
        ))
        if mode == "dual":
            serial_roles.append((
                case, len(group), len(verified),
                _total(group, "solar_diagnosis_calls"), _total(group, "solar_diagnosis_errors"),
                _total(group, "solar_diagnosis_rejections"), _median_seconds(valid, "solar_diagnosis_s"),
                _total(group, "zai_api_calls"), _total(group, "zai_api_errors"),
                _total(group, "zai_rejected_responses"), _median_seconds(valid, "planner_s"),
                _total(group, "zai_recovery_actions"), _total(group, "zai_stop_decisions"),
            ))
        elif mode in {"zai", "dual_summary"}:
            sources = _known_values(group, "summary_source")
            model_roles.append((
                case, label, len(group), len(verified),
                _total(group, "zai_recovery_actions"), _total(group, "zai_stop_decisions"),
                _total(group, "zai_api_calls"), _total(group, "zai_api_errors"),
                _total(group, "zai_rejected_responses"),
                _total(group, "summary_api_calls"), _total(group, "summary_api_errors"),
                sources.count("solar"), sources.count("local"),
            ))
        if explanation_rows:
            requested = [row for row in explanation_rows if (row.get("zai_explanation_calls") or 0) > 0]
            explanations.append((
                case, label, _total(explanation_rows, "zai_explanation_calls"),
                _total(explanation_rows, "zai_explanation_errors"),
                sum(isinstance(row.get("zai_explanation"), dict) for row in explanation_rows),
                _median_seconds(requested, "zai_explanation_s"),
            ))

    sections = [
        "# 파일 전송 복구 비교",
        "",
        f"기록된 전송 실험은 총 {len(rows)}회입니다.",
        "",
        _table(("장애 조건", "실행 방식", "실험 수", "파일 검증 성공", "중단",
                "Solar 복구 적용", "Solar 중단 선택", "API 요청", "API 오류",
                "기본 조치 대체", "유효하지 않은 대조군"), outcomes),
        "",
        _table(("장애 조건", "실행 방식", "파일 검증까지 중앙값(초)",
                "조치 선택 시간 중앙값(초)", "전송 종료 후 피드백 중앙값(초)",
                "재시도 합계", "수신 바이트 합계"), timings),
        "",
        "- 파일 검증 성공은 파일 크기와 SHA-256 검사를 통과한 실행입니다. 기본 조치로 복구한 성공도 포함합니다.",
        "- 기본 규칙은 코드에서 조치를 선택합니다. 모의 실행은 모델 응답을 흉내 냅니다. 대기 시간 대조군은 기본 규칙에 같은 실험의 Solar 응답 대기 시간을 더합니다.",
        "- `control_valid=False`인 실행은 첫 표에 기록하고 두 번째 표의 집계에서 제외합니다. 파일 검증까지 걸린 시간은 검증에 성공한 실행에서만 계산하며, 이후 피드백 시간은 별도입니다.",
        "- 수신 바이트와 재시도 합계는 유효한 실행 수가 같은 조건끼리 비교하세요. 빈칸은 기록된 값이 없음을 뜻합니다.",
        "",
    ]
    if serial_roles:
        sections.extend([
            "## Solar 진단과 Z.ai 복구",
            "",
            _table(("장애 조건", "실험 수", "파일 검증 성공",
                    "Solar 진단 요청", "Solar API 오류", "Solar 검증 탈락", "Solar 진단 중앙값(초)",
                    "Z.ai 조치 요청", "Z.ai API 오류", "Z.ai 검증 탈락", "Z.ai 조치 선택 중앙값(초)",
                    "Z.ai 복구 적용", "Z.ai 중단 선택"), serial_roles),
            "",
            "- 모델 시간은 실행별 Solar 진단 대기와 Z.ai 조치 대기의 중앙값을 따로 집계합니다. 프로그램이 최종 전송 결과를 작성합니다.",
            "- 마지막 Solar 진단과 모델별 오류 코드는 `comparison.csv`에서 확인할 수 있습니다.",
            "",
        ])
    if model_roles:
        sections.extend([
            "## Z.AI 복구와 최종 요약",
            "",
            _table(("장애 조건", "실행 방식", "실험 수", "파일 검증 성공",
                    "Z.AI 복구 적용", "Z.AI 중단 선택", "Z.AI 요청", "Z.AI API 오류", "Z.AI 검증 탈락 응답",
                    "Solar 요약 요청", "Solar 요약 오류", "Solar 요약", "프로그램 요약"), model_roles),
            "",
            "- Z.AI 단독 모드에서 결과는 프로그램이 작성합니다. 이전 복합 모드의 Solar 요약은 전송 종료 후 작성되므로 파일 검증 시간에 포함되지 않습니다.",
            "- 실행별 진단, 오류 코드, 최종 요약 문구와 작성 출처는 `comparison.csv`에서 확인할 수 있습니다.",
            "",
        ])
    if explanations:
        if any(_has_message_fields(row) for row in rows):
            details = "- 화면에 표시한 결과 문장, 작성 출처와 인용 근거 ID는 `comparison.csv`에서 확인할 수 있습니다."
        else:
            details = "- 실행별 설명의 문제·복구·결과와 인용한 근거 ID는 `comparison.csv`에서 확인할 수 있습니다."
        sections.extend([
            "## Z.ai 최종 설명",
            "",
            _table(("장애 조건", "실행 방식", "설명 요청", "설명 오류", "채택된 설명", "설명 대기 중앙값(초)"), explanations),
            "",
            "- 최종 설명은 전송이 끝난 뒤 요청합니다. API 총 요청은 설명을 포함하며, 조치 선택 횟수와 파일 검증 시간은 별도로 집계합니다.",
            details,
            "",
        ])
    return "\n".join(sections)


def _atomic_write(path: Path, content: str, encoding: str) -> None:
    temporary_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding=encoding, newline="", delete=False,
                                         dir=path.parent, prefix=f".{path.name}.") as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(content)
        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def write_results(folder: Path, rows: list[dict]) -> None:
    """Replace the benchmark reports with all rows accumulated so far."""
    csv_content = _csv_text(rows)
    markdown = _markdown_text(rows)
    folder.mkdir(parents=True, exist_ok=True)
    _atomic_write(folder / "comparison.csv", csv_content, "utf-8-sig")
    _atomic_write(folder / "comparison.md", markdown, "utf-8")
