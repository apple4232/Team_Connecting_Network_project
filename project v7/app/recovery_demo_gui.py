"""Windows UI for the controlled file transfer recovery comparison."""
from __future__ import annotations

import os
import queue
import subprocess
import sys
import threading
import tkinter as tk
from collections import Counter
from pathlib import Path
from tkinter import messagebox, ttk
from tkinter.scrolledtext import ScrolledText


if getattr(sys, "frozen", False):
    APP_ROOT = Path(sys.executable).resolve().parent
else:
    APP_ROOT = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(APP_ROOT))

from recovery_benchmark import DIAGNOSIS_NAMES, FILE_SIZE_OPTIONS_MIB, SCENARIOS, observed_diagnosis, run_suite
from solar_provider import SolarProvider
from zai_provider import ZaiProvider


MODE_OPTIONS = {
    "Solar 진단 + Z.ai 복구": ("dual",),
    "Z.ai 단독": ("zai",),
    "기본 복구 · API 미호출": ("fixed",),
    "실제 Solar": ("solar",),
    "기본 복구와 Solar 비교": ("fixed", "solar"),
    "기본·Solar·API 대기 대조 비교": ("fixed", "solar", "delay_matched"),
}
MODE_NAMES = {
    "dual": "Solar + Z.ai", "zai": "Z.ai", "fixed": "기본 복구", "solar": "Solar",
    "delay_matched": "대기 시간 맞춘 기본 복구",
}
STATUS_NAMES = {"success": "완료", "stopped": "중단", "failed": "실패"}
ACTION_NAMES = {"resume": "이어받기", "restart": "처음부터 받기", "stop": "복구 중단"}
RESULT_SOURCES = {"zai": "Z.ai 안내", "local": "기본 안내"}
RESULT_DETAIL_SECTIONS = (("problem", "발생한 문제"), ("recovery", "복구 방식"), ("outcome", "최종 결과"))
PROGRESS_STAGES = {
    "idle": "실험 시작 대기",
    "connecting": "서버에 접속 중",
    "receiving": "파일 받는 중",
    "checking_partial": "받아 둔 파일 확인 중",
    "diagnosing": "전송 문제 확인 중",
    "choosing_recovery": "복구 방식 선택 중",
    "waiting_to_retry": "재연결 대기 중",
    "reconnecting": "서버에 다시 접속 중",
    "resuming": "남은 부분을 이어받는 중",
    "restarting": "처음부터 다시 받는 중",
    "verifying": "받은 파일 검증 중",
    "explaining": "결과 안내 작성 중",
    "completed": "전송·검증 완료",
    "stopped": "전송 중단",
    "failed": "전송 실패",
}
FINAL_PROGRESS_STAGES = {"completed", "stopped", "failed"}
ZAI_MODES = {"dual", "zai"}
COLUMNS = (
    ("case", "실험", 285),
    ("failures", "장애 횟수", 76),
    ("actions", "적용 조치", 168),
    ("status", "결과", 90),
    ("verification_time", "파일 검증까지", 108),
)


def seconds(value):
    return f"{value:.2f}초" if isinstance(value, (int, float)) else "—"


def transfer_status(row):
    status = row.get("status", "")
    if row.get("transfer_verified") is True:
        return "검증 완료"
    return STATUS_NAMES.get(status, str(status) or "미완료")


def diagnosis_name(label):
    return DIAGNOSIS_NAMES.get(label, label or "—")


def applied_actions(row):
    actions = Counter(step["action"] for step in row.get("actions", []))
    labels = [f"{ACTION_NAMES[action]} {total}회" if action != "stop" else ACTION_NAMES[action]
              for action, total in actions.items()]
    if row.get("status") == "stopped" and "stop" not in actions:
        labels.append("안전 중단")
    return " · ".join(labels) if labels else "—"


def counts(row, calls_field, errors_field):
    return f'{row.get(calls_field, 0)} / {row.get(errors_field, 0)}'


def result_message_api_status(row):
    calls = row.get("zai_explanation_calls", 0)
    errors = row.get("zai_explanation_errors", 0)
    error = row.get("zai_explanation_error")
    if not (calls or errors or error):
        return None
    stats = f"요청 {calls}회 · 오류 {errors}회"
    if row.get("zai_explanation_s") is not None:
        stats += f' · 대기 {seconds(row["zai_explanation_s"])}'
    suffix = f"\n{error}" if error else ""
    return f"Z.ai 결과 안내 API · {stats}{suffix}"


class RecoveryComparisonWindow:
    def __init__(self, root):
        self.root = root
        self.updates = queue.Queue()
        self.last_folder = None
        self.rows = {}
        self.running = False
        self.completed = 0
        self.total = 0
        self.show_mode_in_case = False
        self.progress_snapshot = {}
        self.result_details_window = None
        self.result_text = tk.StringVar(master=root)
        self.result_source = tk.StringVar(master=root)

        root.title("Team Connecting · V7 · 파일 전송 복구 비교")
        root.geometry("1120x730")
        root.minsize(800, 560)
        root.protocol("WM_DELETE_WINDOW", self.close)

        view = ttk.Frame(root, padding=18)
        view.pack(fill="both", expand=True)
        view.columnconfigure(0, weight=1)
        view.rowconfigure(5, weight=1)
        header = ttk.Frame(view)
        header.grid(row=0, column=0, sticky="ew")
        header.columnconfigure(0, weight=1)
        heading = ttk.Frame(header)
        heading.grid(row=0, column=0, sticky="nw")
        ttk.Label(heading, text="파일 전송 복구 비교", font=("Malgun Gothic", 19, "bold")).grid(
            row=0, column=0, sticky="w", pady=(0, 5)
        )
        self.mode_description = tk.StringVar()
        ttk.Label(heading, textvariable=self.mode_description, wraplength=450).grid(
            row=1, column=0, sticky="w", pady=(0, 12)
        )
        self.progress_panel = ttk.LabelFrame(header, text="실시간 전송 상태", padding=(10, 4))
        self.progress_panel.grid(row=0, column=1, sticky="ne", padx=(14, 0), pady=(0, 8))
        self.progress_panel.columnconfigure(0, weight=1)
        self.progress_stage = tk.StringVar(master=root)
        self.progress_attempt = tk.StringVar(master=root)
        self.progress_amount = tk.StringVar(master=root)
        ttk.Label(self.progress_panel, textvariable=self.progress_stage, font=("Malgun Gothic", 10, "bold")).grid(
            row=0, column=0, sticky="w"
        )
        ttk.Label(self.progress_panel, textvariable=self.progress_attempt).grid(row=0, column=1, sticky="e", padx=(8, 0))
        self.progress_bar = ttk.Progressbar(self.progress_panel, length=244, mode="determinate")
        self.progress_bar.grid(row=1, column=0, columnspan=2, sticky="ew", pady=(4, 2))
        ttk.Label(self.progress_panel, textvariable=self.progress_amount).grid(row=2, column=0, columnspan=2, sticky="w")
        self.show_transfer_progress({"stage": "idle"})

        self.case_options = {"모든 조건": tuple(SCENARIOS)}
        self.case_options.update((label, (case,)) for case, label in SCENARIOS.items())
        options = ttk.Frame(view)
        options.grid(row=2, column=0, sticky="ew", pady=(0, 8))
        ttk.Label(options, text="조건").grid(row=0, column=0, sticky="w")
        self.case_box = ttk.Combobox(options, width=30, state="readonly", values=tuple(self.case_options))
        self.case_box.current(0)
        if "early_close" in SCENARIOS:
            self.case_box.set(SCENARIOS["early_close"])
        self.case_box.grid(row=0, column=1, sticky="w", padx=(6, 15))
        ttk.Label(options, text="방식").grid(row=0, column=2, sticky="w")
        self.mode_box = ttk.Combobox(options, width=26, state="readonly", values=tuple(MODE_OPTIONS))
        self.mode_box.current(0)
        self.mode_box.grid(row=0, column=3, sticky="w", padx=(6, 15))
        self.mode_box.bind("<<ComboboxSelected>>", self.mode_changed)
        ttk.Label(options, text="반복").grid(row=0, column=4, sticky="w")
        self.repeat = ttk.Spinbox(options, from_=1, to=10, width=4)
        self.repeat.set("1")
        self.repeat.grid(row=0, column=5, sticky="w", padx=(6, 15))
        ttk.Label(options, text="파일 크기 (MiB)").grid(row=1, column=0, sticky="w", pady=(6, 0))
        self.file_size_box = ttk.Combobox(options, width=8, state="readonly", values=FILE_SIZE_OPTIONS_MIB)
        self.file_size_box.current(0)
        self.file_size_box.grid(row=1, column=1, sticky="w", padx=(6, 15), pady=(6, 0))
        self.start_button = ttk.Button(options, text="실험 시작", command=self.start)
        self.start_button.grid(row=0, column=6, sticky="w")

        self.key_row = ttk.Frame(view)
        self.key_row.grid(row=3, column=0, sticky="ew", pady=(0, 10))
        self.key_sections = {}
        for row, provider_name in enumerate(("Z.ai", "Solar")):
            section = ttk.Frame(self.key_row)
            section.grid(row=row, column=0, sticky="w", pady=(0, 5))
            ttk.Label(section, text=f"{provider_name} API 키").pack(side="left")
            entry = ttk.Entry(section, width=22, show="●")
            entry.pack(side="left", padx=(6, 5))
            paste = ttk.Button(section, text="붙여넣기", command=lambda name=provider_name: self.paste_key(name))
            paste.pack(side="left")
            self.key_sections[provider_name] = section, entry, paste
        ttk.Label(self.key_row, text="키는 이 창에서만 유지합니다. 실제 모드는 해당 API에 실험 관측값을 보냅니다.").grid(
            row=2, column=0, sticky="w"
        )

        status_row = ttk.Frame(view)
        status_row.grid(row=4, column=0, sticky="ew", pady=(0, 8))
        self.status = tk.StringVar(value="조건과 비교 방식을 선택하세요.")
        ttk.Label(status_row, textvariable=self.status).pack(side="left", fill="x", expand=True)
        self.folder_button = ttk.Button(status_row, text="결과 폴더 열기", state="disabled", command=self.open_results)
        self.folder_button.pack(side="right")
        ttk.Button(status_row, text="실제 파일 전송", command=self.open_transfer).pack(side="right", padx=(0, 8))

        pane = ttk.Frame(view)
        pane.grid(row=5, column=0, sticky="nsew")
        pane.rowconfigure(0, weight=1)
        pane.columnconfigure(0, weight=1)
        self.table = ttk.Treeview(pane, columns=[column[0] for column in COLUMNS], show="headings", selectmode="browse")
        self.table.grid(row=0, column=0, sticky="nsew")
        for column, title, width in COLUMNS:
            self.table.heading(column, text=title)
            wide = column in {"case", "actions"}
            self.table.column(column, width=width, minwidth=width, anchor="w" if wide else "center", stretch=wide)
        self.table.bind("<<TreeviewSelect>>", self.show_detail)
        self.table.tag_configure("stopped", foreground="#805b16")
        self.table.tag_configure("failed", foreground="#9b2d25")
        vertical = ttk.Scrollbar(pane, orient="vertical", command=self.table.yview)
        self.table.configure(yscrollcommand=vertical.set)
        vertical.grid(row=0, column=1, sticky="ns")

        self.result_panel = ttk.LabelFrame(view, text="전송 결과 안내", padding=(12, 8))
        self.result_panel.grid(row=6, column=0, sticky="ew", pady=(10, 0))
        self.result_panel.columnconfigure(0, weight=1)
        self.result_panel.grid_remove()
        ttk.Style(root).map("Result.TLabel", background=[("focus", "#e9f2ff")], foreground=[("focus", "#17283d")])
        self.result_label = ttk.Label(self.result_panel, textvariable=self.result_text, style="Result.TLabel",
                                      font=("Malgun Gothic", 12), wraplength=650, takefocus=True)
        self.result_label.grid(row=0, column=0, sticky="ew")
        self.result_label.bind("<Configure>", lambda event: self.result_label.configure(wraplength=event.width))
        ttk.Label(self.result_panel, textvariable=self.result_source, foreground="#555555").grid(
            row=0, column=1, sticky="ne", padx=(12, 0)
        )

        detail_title = ttk.Frame(view)
        detail_title.grid(row=7, column=0, sticky="ew", pady=(10, 4))
        ttk.Label(detail_title, text="선택한 실험의 결과와 근거").pack(side="left")
        self.trace_button = ttk.Button(detail_title, text="이벤트 기록 보기", state="disabled", command=self.open_trace)
        self.trace_button.pack(side="right")
        self.result_details_button = ttk.Button(detail_title, text="세부 내역", state="disabled", command=self.open_result_details)
        self.result_details_button.pack(side="right", padx=(0, 6))
        self.result_button = ttk.Button(detail_title, text="결과 문장 보기", state="disabled", command=self.focus_result_message)
        self.result_button.pack(side="right", padx=(0, 6))
        detail_panel = ttk.Frame(view)
        detail_panel.grid(row=8, column=0, sticky="ew")
        detail_panel.columnconfigure(0, weight=1)
        self.detail = tk.Text(detail_panel, height=6, wrap="word", state="disabled", padx=8, pady=6)
        self.detail.grid(row=0, column=0, sticky="ew")
        detail_bar = ttk.Scrollbar(detail_panel, orient="vertical", command=self.detail.yview)
        detail_bar.grid(row=0, column=1, sticky="ns")
        self.detail.configure(yscrollcommand=detail_bar.set)
        self.mode_changed()
        self.root.after(100, self.poll)

    def mode_changed(self, _event=None):
        modes = MODE_OPTIONS[self.mode_box.get()]
        if "dual" in modes:
            self.mode_description.set("Solar 진단 → Z.ai 조치 제안 → Python 실행·검증 → 결과 안내")
        elif "zai" in modes:
            self.mode_description.set("Z.ai 진단·조치 제안 → Python 실행·검증 → 결과 안내")
        else:
            self.mode_description.set("로컬 TCP 전송에서 같은 장애 조건으로 복구와 파일 검증을 비교합니다.")
        self.set_key_state()

    def set_key_state(self):
        modes = MODE_OPTIONS[self.mode_box.get()]
        visible = {"Z.ai": bool(ZAI_MODES.intersection(modes)), "Solar": "solar" in modes or "dual" in modes}
        if any(visible.values()):
            self.key_row.grid()
        else:
            self.key_row.grid_remove()
        for name, (section, entry, paste) in self.key_sections.items():
            if visible[name]:
                section.grid()
            else:
                section.grid_remove()
            state = "normal" if visible[name] and not self.running else "disabled"
            entry.configure(state=state)
            paste.configure(state=state)

    def paste_key(self, provider_name):
        if self.running:
            return
        entry = self.key_sections[provider_name][1]
        if str(entry.cget("state")) != "normal":
            return
        try:
            key = self.root.clipboard_get().strip()
        except tk.TclError:
            key = ""
        if not key or any(character.isspace() for character in key):
            messagebox.showinfo("API 키 붙여넣기", "클립보드에 API 키 한 줄을 복사해 주세요.", parent=self.root)
            return
        entry.delete(0, "end")
        entry.insert(0, key)
        entry.focus_set()

    def start(self):
        if self.running:
            return
        try:
            repeat = int(self.repeat.get())
            if not 1 <= repeat <= 10:
                raise ValueError
        except ValueError:
            messagebox.showinfo("반복 횟수", "1부터 10까지의 정수를 입력하세요.", parent=self.root)
            return

        modes = MODE_OPTIONS[self.mode_box.get()]
        scenarios = self.case_options[self.case_box.get()]
        file_size = int(self.file_size_box.get()) << 20
        provider_names = []
        if ZAI_MODES.intersection(modes):
            provider_names.append("Z.ai")
        if "solar" in modes or "dual" in modes:
            provider_names.append("Solar")
        keys = {}
        for name in provider_names:
            entry = self.key_sections[name][1]
            key = entry.get().strip()
            if not key:
                messagebox.showinfo(f"{name} API 키", f"이 방식에는 {name} API 키가 필요합니다.", parent=self.root)
                entry.focus_set()
                return
            keys[name] = key
        self.rows.clear()
        self.table.delete(*self.table.get_children())
        self.show_mode_in_case = len(modes) > 1
        self.set_detail("")
        self.last_folder = None
        self.folder_button.configure(state="disabled")
        self.trace_button.configure(state="disabled")
        self.completed = 0
        self.total = repeat * len(modes) * len(scenarios)
        self.running = True
        self.show_transfer_progress({"stage": "connecting"})
        self.refresh_results()
        self.set_control_state()
        self.status.set(f"실험 중 · 0/{self.total}건 완료")
        threading.Thread(target=self.run, args=(scenarios, modes, repeat, keys, file_size), daemon=True).start()

    def set_control_state(self):
        self.start_button.configure(state="disabled" if self.running else "normal")
        self.case_box.configure(state="disabled" if self.running else "readonly")
        self.mode_box.configure(state="disabled" if self.running else "readonly")
        self.repeat.configure(state="disabled" if self.running else "normal")
        self.file_size_box.configure(state="disabled" if self.running else "readonly")
        self.set_key_state()

    def run(self, scenarios, modes, repeat, keys, file_size):
        try:
            providers = {}
            if ZAI_MODES.intersection(modes):
                providers["zai_provider"] = ZaiProvider(keys["Z.ai"])
            if "dual" in modes:
                providers["diagnosis_provider"] = SolarProvider(keys["Solar"])
            elif "solar" in modes:
                providers["provider"] = SolarProvider(keys["Solar"])
            folder = run_suite(
                APP_ROOT / "results", scenarios, modes, repeat,
                file_size=file_size,
                on_run=lambda row: self.updates.put(("row", dict(row))),
                on_progress=lambda progress: self.updates.put(("progress", dict(progress))), **providers,
            )
            self.updates.put(("done", Path(folder)))
        except Exception as exc:
            error = str(exc)
            for key in keys.values():
                error = error.replace(key, "[가림]")
            self.updates.put(("error", error))

    def poll(self):
        latest_progress = None
        for _ in range(50):
            try:
                kind, value = self.updates.get_nowait()
            except queue.Empty:
                break
            if kind == "progress":
                latest_progress = value
                continue
            if kind == "row":
                self.add_row(value)
                continue
            if latest_progress is not None:
                self.show_transfer_progress(latest_progress)
                latest_progress = None
            self.running = False
            self.set_control_state()
            if kind == "done":
                self.last_folder = value
                self.folder_button.configure(state="normal")
                self.status.set(f"실험 종료 · {self.completed}건 기록")
                self.show_detail()
            elif kind == "error":
                self.show_transfer_progress({**self.progress_snapshot, "stage": "failed"})
                self.status.set(f"실험 실행 오류 · {self.completed}/{self.total}건까지 완료")
                self.refresh_results()
                self.set_detail(value or "오류 설명을 받지 못했습니다.")
        if latest_progress is not None:
            self.show_transfer_progress(latest_progress)
        self.root.after(100, self.poll)

    def show_transfer_progress(self, progress):
        self.progress_snapshot = progress
        stage = progress["stage"]
        received = progress.get("received_bytes", 0)
        total = progress.get("total_bytes")
        attempt = progress.get("attempt")
        self.progress_stage.set(PROGRESS_STAGES.get(stage, "전송 처리 중"))
        self.progress_attempt.set(f"{attempt}차 시도" if attempt else "")

        if total is not None:
            percent = received * 100 // total if total else (100 if stage == "completed" else 0)
            self.progress_amount.set(f"수신 {received:,} / {total:,} B · {percent}%")
        elif stage == "idle":
            self.progress_amount.set("수신 0 B")
        else:
            note = "전체 크기 미확인" if stage in FINAL_PROGRESS_STAGES else "전체 크기 확인 중"
            self.progress_amount.set(f"수신 {received:,} B · {note}")

        indeterminate = total is None and stage != "idle" and stage not in FINAL_PROGRESS_STAGES
        is_indeterminate = str(self.progress_bar.cget("mode")) == "indeterminate"
        if indeterminate:
            if not is_indeterminate:
                self.progress_bar.configure(mode="indeterminate", maximum=100, value=0)
                self.progress_bar.start(60)
        else:
            if is_indeterminate:
                self.progress_bar.stop()
            maximum = max(1, total or 0)
            value = min(received, total) if total is not None else 0
            if total == 0 and stage == "completed":
                value = maximum
            self.progress_bar.configure(mode="determinate", maximum=maximum, value=value)

    def add_row(self, row):
        case = row.get("case", "")
        mode = row.get("mode", "")
        status = row.get("status", "")
        case_name = SCENARIOS.get(case, case)
        if self.show_mode_in_case:
            case_name = f"{case_name} · {MODE_NAMES.get(mode, mode)}"
        row_id = self.table.insert(
            "", "end", tags=(status,), values=(
                case_name, row.get("failure_count", "—"), applied_actions(row),
                transfer_status(row), seconds(row.get("file_verified_s")),
            ),
        )
        self.rows[row_id] = row
        self.table.see(row_id)
        self.completed += 1
        self.status.set(f"실험 중 · {self.completed}/{self.total}건 완료")
        if not self.table.selection():
            self.table.selection_set(row_id)

    def show_detail(self, _event=None):
        self.refresh_results()
        selected = self.table.selection()
        if not selected:
            self.trace_button.configure(state="disabled")
            self.set_detail("")
            return
        row = self.rows.get(selected[0], {})
        case = row.get("case", "")
        mode = row.get("mode", "")
        lines = [f"{SCENARIOS.get(case, case)} · {MODE_NAMES.get(mode, mode)} · {transfer_status(row)}"]
        if "file_size_bytes" in row:
            lines.append(f'원본 크기 · {row["file_size_bytes"]:,}바이트')
        for failure in row.get("failure_history", []):
            label = diagnosis_name(observed_diagnosis(failure, None))
            lines.append(f'{failure["attempt"]}차 장애 · {label} · {failure["saved_bytes"]:,}바이트 저장 '
                         f'({failure["id"]})')
        if row.get("recovered_after_failure"):
            lines.append("최종 결과 · 장애 후 파일 검증 완료")
        if mode in ZAI_MODES:
            api_status = result_message_api_status(row)
            if api_status:
                lines.append(api_status)
            if row.get("zai_model"):
                lines.append(f'Z.ai 모델 · {row["zai_model"]}')
            observed = [f'{diagnosis_name(event["diagnosis"])} ({event["evidence_id"]})'
                        for event in row.get("observed_errors", [])]
            if observed:
                lines.append(f"관측된 장애 · {', '.join(observed)}")
            if mode == "dual" and row.get("required_reconnect_retry"):
                lines.append("첫 재접속은 실패했지만 부분 파일은 검증을 통과해, Python이 두 번째 복구를 이어받기로 제한했습니다.")
            provider, field = ("Solar", "solar_last_diagnosis") if mode == "dual" else ("Z.ai", "zai_last_diagnosis")
            if row.get(field):
                lines.append(f"{provider} 장애 진단 · {diagnosis_name(row[field])}")
            lines.append(f"Python 전송·파일 검증 · {transfer_status(row)}")
        if row.get("reason"):
            lines.append(str(row["reason"]))
        if mode in ZAI_MODES:
            error_fields = [("Z.ai 조치", "zai_api_error_code", "zai_api_errors")]
            if mode == "dual":
                error_fields.insert(0, ("Solar 진단", "solar_diagnosis_error_code", "solar_diagnosis_errors"))
            for name, error_field, count_field in error_fields:
                error = row.get(error_field)
                if error or row.get(count_field):
                    lines.append(f'{name} API 오류 · {error or f"{row[count_field]}회 발생"}')
            if row.get("final_feedback_summary"):
                lines.append(f'Python 결과 요약\n{row["final_feedback_summary"]}')
        if mode == "dual":
            for diagnosis in row.get("solar_diagnoses", []):
                name = diagnosis_name(diagnosis["diagnosis"])
                heading = f'Solar 장애 진단 · {diagnosis["attempt"]}차 전송 시도 · {name}'
                evidence_ids = ", ".join(diagnosis["evidence_ids"])
                lines.append(f'{heading}\n{diagnosis["reason"]}\nSolar 진단 근거 ID · {evidence_ids}')
            rejected = row.get("solar_diagnosis_rejections", 0)
            if rejected:
                lines.append(f"Solar 진단·근거 검증에서 제외된 응답 · {rejected}회")
        stats = [f'재시도 {row.get("retries", 0)}회 · 기본 대체 {row.get("fallbacks", 0)}회',
                 f'파일 검증까지 {seconds(row.get("file_verified_s"))}',
                 f'API 요청/오류 {counts(row, "api_calls", "api_errors")}']
        if mode in ZAI_MODES:
            stats.append(f'Z.ai 조치 요청/오류 {counts(row, "zai_api_calls", "zai_api_errors")} · '
                         f'복구/중단 {counts(row, "zai_recovery_actions", "zai_stop_decisions")} · '
                         f'제안 대기 {seconds(row.get("planner_s"))}')
        if mode == "dual":
            stats.append(f'Solar 진단 요청/오류 {counts(row, "solar_diagnosis_calls", "solar_diagnosis_errors")} · '
                         f'진단 대기 {seconds(row.get("solar_diagnosis_s"))}')
        if mode == "solar":
            stats.append(f'Solar 복구/중단 {counts(row, "solar_recovery_actions", "solar_stop_decisions")} · '
                         f'제안 대기 {seconds(row.get("planner_s"))} · 최종 피드백 {seconds(row.get("feedback_s"))}')
        if mode == "delay_matched":
            stats.append(f'대조 대기 {seconds(row.get("control_delay_s"))}')
        lines.append("\n".join(stats))
        sources = {**MODE_NAMES, "zai": "Z.ai", "fallback": "기본 대체", "mock": "모의 조치", "guard": "Python 검증"}
        for index, action in enumerate(row.get("actions", []), 1):
            label = ACTION_NAMES.get(action["action"], action["action"])
            source = sources.get(action["source"], action["source"])
            heading = f'{index}회차 · {source} · {label} · 대기 {action["wait_s"]:g}초 · 타임아웃 {action["timeout_s"]:g}초'
            description = [heading, action["reason"]]
            diagnosis = action.get("diagnosis") or action.get("zai_diagnosis")
            if mode != "dual" and diagnosis:
                description.append(f"진단 · {diagnosis_name(diagnosis)}")
            if mode in ZAI_MODES and action.get("evidence_ids"):
                description.append(f'{source} 조치 근거 ID · {", ".join(action["evidence_ids"])}')
            lines.append("\n".join(description))
        if row.get("adapted_after_failed_retry"):
            agent = "Z.ai" if mode in ZAI_MODES else "Solar"
            lines.append(f"{agent}가 이전 복구 실패 이후 다음 조치 또는 대기 설정을 변경했습니다.")
        if mode != "dual" and row.get("evidence_ids"):
            lines.append(f'근거 ID  {", ".join(row["evidence_ids"])}')
        if mode in ZAI_MODES:
            rejected = row.get("zai_rejected_responses", 0)
            if rejected:
                checks = "복구 선택·근거" if mode == "dual" else "진단·복구 선택·근거"
                lines.append(f"Z.ai {checks} 검증에서 제외된 응답 · {rejected}회")
        elif row.get("api_error_code"):
            lines.append(f'API 오류  {row["api_error_code"]}')
        if mode not in ZAI_MODES and row.get("final_feedback_summary"):
            lines.append(f'Solar 최종 피드백\n{row["final_feedback_summary"]}')
        self.set_detail("\n\n".join(lines))
        self.trace_button.configure(state="normal" if self.trace_path() is not None else "disabled")

    def selected_result_row(self):
        selection = self.table.selection()
        return self.rows.get(selection[0], {}) if selection and not self.running else {}

    def selected_result_message(self):
        row = self.selected_result_row()
        message = row.get("result_message")
        source = RESULT_SOURCES.get(row.get("result_message_source"))
        if isinstance(message, str) and message.strip() and source:
            return message.strip(), source
        return None

    def selected_result_details(self):
        row = self.selected_result_row()
        details = row.get("result_details")
        source = RESULT_SOURCES.get(row.get("result_details_source"))
        if source and isinstance(details, dict) and all(
            isinstance(details.get(key), str) and details[key].strip() for key, _ in RESULT_DETAIL_SECTIONS
        ):
            return details, source
        return None

    def refresh_results(self):
        result = self.selected_result_message()
        self.result_button.configure(state="normal" if result else "disabled")
        if result:
            self.result_text.set(result[0])
            self.result_source.set(result[1])
            self.result_panel.grid()
        else:
            self.result_text.set("")
            self.result_source.set("")
            self.result_panel.grid_remove()
        self.refresh_result_details()

    def focus_result_message(self):
        if self.selected_result_message() is not None:
            self.result_label.focus_set()

    def refresh_result_details(self):
        result = self.selected_result_details()
        self.result_details_button.configure(state="normal" if result else "disabled")
        if result is None:
            self.close_result_details()
        elif self.result_details_window is not None:
            details, source = result
            self.result_details_text.configure(state="normal")
            self.result_details_text.delete("1.0", "end")
            for key, title in RESULT_DETAIL_SECTIONS:
                self.result_details_text.insert("end", f"{title}\n", "heading")
                self.result_details_text.insert("end", f"{details[key].strip()}\n\n")
            self.result_details_text.yview_moveto(0)
            self.result_details_text.configure(state="disabled")
            self.result_details_source.configure(text=source)

    def open_result_details(self):
        if self.selected_result_details() is None:
            return
        if self.result_details_window is None:
            window = tk.Toplevel(self.root)
            self.result_details_window = window
            window.title("전송 결과 세부 내역")
            window.transient(self.root)
            window.geometry("680x460")
            window.minsize(460, 320)
            window.protocol("WM_DELETE_WINDOW", self.close_result_details)
            panel = ttk.Frame(window, padding=18)
            panel.pack(fill="both", expand=True)
            body = ScrolledText(panel, wrap="word", height=1, padx=14, pady=12,
                                font=("Malgun Gothic", 11), spacing2=4)
            body.tag_configure("heading", font=("Malgun Gothic", 11, "bold"), spacing3=4)
            body.pack(fill="both", expand=True)
            self.result_details_text = body
            self.result_details_source = ttk.Label(panel, foreground="#555555")
            self.result_details_source.pack(anchor="w", pady=(8, 0))
        self.refresh_result_details()
        self.result_details_window.deiconify()
        self.result_details_window.lift()

    def close_result_details(self):
        if self.result_details_window is not None:
            self.result_details_window.destroy()
            self.result_details_window = None

    def set_detail(self, text):
        self.detail.configure(state="normal")
        self.detail.delete("1.0", "end")
        self.detail.insert("1.0", text)
        self.detail.yview_moveto(0)
        self.detail.configure(state="disabled")

    def open_results(self):
        if self.last_folder is not None:
            try:
                os.startfile(self.last_folder)
            except OSError:
                self.set_detail(str(self.last_folder))

    def open_transfer(self):
        try:
            flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            subprocess.Popen([sys.executable, "-B", str(APP_ROOT / "app" / "lan_transfer_gui.py")],
                             creationflags=flags)
        except OSError as exc:
            messagebox.showerror("실제 파일 전송", str(exc), parent=self.root)

    def trace_path(self):
        selected = self.table.selection()
        if self.last_folder is None or not selected:
            return None
        run_id = self.rows.get(selected[0], {}).get("run_id")
        if not run_id or run_id in {".", ".."} or Path(run_id).name != run_id:
            return None
        path = self.last_folder / run_id / "cycle.jsonl"
        return path if path.is_file() else None

    def open_trace(self):
        path = self.trace_path()
        if path is None:
            return
        try:
            contents = path.read_text(encoding="utf-8")
        except OSError:
            messagebox.showerror("이벤트 기록", "저장된 실험 기록을 읽을 수 없습니다.", parent=self.root)
            return
        trace = tk.Toplevel(self.root)
        trace.title(f"이벤트 기록 · {path.parent.name}")
        trace.geometry("920x550")
        body = ScrolledText(trace, wrap="word", padx=8, pady=8)
        body.pack(fill="both", expand=True, padx=12, pady=12)
        body.insert("1.0", contents)
        body.configure(state="disabled")

    def close(self):
        if self.running:
            self.status.set("현재 실험이 종료되면 창을 닫을 수 있습니다.")
        else:
            self.root.destroy()


if __name__ == "__main__":
    root = tk.Tk()
    RecoveryComparisonWindow(root)
    root.mainloop()
