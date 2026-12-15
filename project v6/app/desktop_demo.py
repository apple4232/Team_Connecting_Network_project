"""Windows desktop launcher for the Demo V5.1 loopback experiments."""
from __future__ import annotations

import datetime
import json
import queue
import sys
import tempfile
import threading
import tkinter as tk
from pathlib import Path
from tkinter import messagebox, ttk

import ftclient
import ftserver
import solar_analysis
import solar_diag
from body_faults import MULTIPLE_FAILURE_CASES
from demo import load_jsonl, make_test_file
from observe_run import build_evidence, run_experiment
from transfer_observation import summarize_transfer

CASES = {
    "서버가 전송 중 연결 종료 → 재접속": "early_close",
    "본문 수신 시간 초과 → 재접속": "stall",
    "연결 유지 중 송신 지연": "delayed",
    "정상 전송": "normal",
    "증거 부족 → 판단 보류": "insufficient",
    **{label: case for case, label in MULTIPLE_FAILURE_CASES.items()},
}
MODES = {"모의 에이전트 · API 미호출": "mock", "실제 Solar · API 호출": "solar"}
STAGES = {
    "CONNECT_ATTEMPT": "접속 시도",
    "TRANSFER_START": "전송 시작",
    "INTERRUPTED": "장애 감지",
    "ATTEMPT_FAILED": "접속 또는 전송 실패",
    "RECOVERY_DECISION": "조치 제안",
    "RECOVERY_OVERRIDE": "조치 변경",
    "RETRY_SCHEDULED": "재접속 대기",
    "RECONNECTED": "재접속",
    "RESUME_REQUEST": "이어받기",
    "TRANSFER_COMPLETED": "전송 완료",
    "SHA256_OK": "SHA-256 검증 성공",
    "SHA256_MISMATCH": "SHA-256 불일치",
    "GAVE_UP": "재시도 한도 도달",
    "ERROR": "오류",
}
RETRIES = 5


def create_attempt_folder():
    entry_point = sys.executable if getattr(sys, "frozen", False) else __file__
    diagnosis = Path(entry_point).resolve().parent / "diagnosis"
    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    diagnosis.mkdir(exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f"run-{stamp}-", dir=diagnosis))


def run_case(case, mode, key, out, updates):
    def emit(stage, summary, detail, when=""):
        updates.put(("row", (when, stage, summary, detail)))

    try:
        data = out / "sample.bin"
        size = 4 << 20
        make_test_file(data, size, 20261109)
        result = run_experiment(case, 0, data, out, size, strategy_source=mode,
                                retries=RETRIES, solar_key=key if mode == "solar" else None)
        build_evidence(out, case, result["transfer_result"])
        evidence = load_jsonl(out / "evidence.jsonl")
        raw_events = load_jsonl(out / "logs" / "client.jsonl")
        for event in evidence if case == "insufficient" else raw_events:
            name = event["event"]
            stage = STAGES.get(name)
            if stage:
                summary = event.get("reason", name)
                if name == "RECOVERY_DECISION":
                    summary = f'{event["strategy"]} ({event["source"]}) · {summary}'
                if name == "RESUME_REQUEST":
                    summary = f'{event["offset"]:,} 바이트부터 이어받기'
                emit(stage, summary, event, event.get("evidence_id", event.get("ts", "")))

        observation, diagnosis = summarize_transfer(evidence, None, capture_status="not_requested")
        rule = solar_diag.rule_diagnosis(evidence)
        meta = {"case": case, "observation": observation, "diagnosis": diagnosis, **result}
        solar_analysis.save_json(out / "run_meta.json", meta)
        emit("규칙 진단", rule["diagnosis"], rule)

        if mode == "solar" and result["scenario_reproduced"]:
            updates.put(("status", "전송 종료 · Solar 결과 분석 중…"))
            request = solar_analysis.build_request(out.name, rule, evidence, None, meta)
            solar_analysis.save_json(out / "request.json", request)
            try:
                response = solar_diag.call_solar(request, key, timeout=30)
                solar_analysis.save_json(out / "response_raw.json", response)
                analysis = solar_analysis.parse_analysis(response["content"])
                decision = solar_analysis.decide(rule, analysis, evidence, None)
                feedback = {"solar": analysis, "decision": decision,
                            "model": response.get("model"), "usage": response.get("usage"),
                            "finish": response.get("finish"),
                            **solar_diag.observation_summary(evidence)}
                solar_analysis.save_json(out / "analysis.json", feedback)
                emit("Solar 피드백", f'{decision["diagnosis"]} · {decision["status"]}', feedback)
            except (OSError, KeyError, IndexError, TypeError, ValueError) as exc:
                detail = str(exc).replace(key, "[REDACTED]")
                emit("Solar 분석 오류", "규칙 진단 유지", detail)
                solar_analysis.save_json(out / "analysis.json", {"status": "error", "detail": detail})

        passed = result["scenario_reproduced"] and result["final_hash_match"]
        summary = "실험 완료 · SHA-256 일치" if passed else "실험 결과를 확인하세요"
        emit("실험 결과", summary, {**meta, "결과 폴더": str(out)})
        updates.put(("status", summary))
    except Exception as exc:
        detail = str(exc)
        detail = detail.replace(key, "[REDACTED]") if key else detail
        emit("실행 오류", "실험을 완료하지 못했습니다", detail)
        updates.put(("status", "실행 오류 · 상세 내용을 확인하세요."))
        try:
            solar_analysis.save_json(out / "error.json", {"detail": detail})
        except OSError as log_error:
            emit("기록 오류", "오류 파일을 저장하지 못했습니다", str(log_error))
    finally:
        updates.put(("done", None))


class DemoWindow:
    def __init__(self, root):
        self.root = root
        self.updates = queue.Queue()
        self.details = {}
        self.key = ""
        self.busy = False

        root.title("Team Connecting · V6 · Solar 진단 데모")
        root.geometry("1080x770")
        root.minsize(760, 560)
        root.protocol("WM_DELETE_WINDOW", self.close)
        root.option_add("*Font", ("맑은 고딕", 10))
        content = ttk.Frame(root, padding=16)
        content.pack(fill="both", expand=True)

        ttk.Label(content, text="장애 감지 → 조치 제안 → 실행·검증 → 결과 피드백",
                  font=("맑은 고딕", 17, "bold")).pack(anchor="w")
        ttk.Label(content, text="Python이 파일을 전송하고, Solar가 복구 조치와 최종 관측 결과를 분석합니다."
                  ).pack(anchor="w", pady=(6, 10))
        keys = ttk.Frame(content)
        keys.pack(fill="x")
        ttk.Label(keys, text="Solar API 키").pack(side="left", padx=(0, 10))
        self.key_entry = ttk.Entry(keys, show="●", width=45)
        self.key_entry.pack(side="left")
        self.reveal_key = ttk.Button(keys, text="눌러서 보기")
        self.reveal_key.pack(side="left", padx=(8, 0))
        self.reveal_key.bind("<ButtonPress-1>", self.show_key)
        self.reveal_key.bind("<ButtonRelease-1>", self.hide_key)
        self.reveal_key.bind("<Leave>", self.hide_key)
        self.reveal_key.bind("<KeyPress-space>", self.show_key)
        self.reveal_key.bind("<KeyRelease-space>", self.hide_key)
        self.reveal_key.bind("<FocusOut>", self.hide_key)
        root.bind("<FocusOut>", self.hide_key_if_inactive, add="+")
        root.bind("<Unmap>", self.hide_key, add="+")
        self.apply = ttk.Button(keys, text="이번 실행에만 적용", command=self.apply_key)
        self.apply.pack(side="left", padx=10)
        ttk.Label(content, text="키는 메모리에만 유지합니다. 실제 Solar 실험을 다시 하려면 키를 다시 입력하세요."
                  ).pack(anchor="w", pady=(5, 15))

        controls = ttk.Frame(content)
        controls.pack(fill="x")
        self.case = ttk.Combobox(controls, values=tuple(CASES), state="readonly", width=33)
        self.mode = ttk.Combobox(controls, values=tuple(MODES), state="readonly", width=26)
        for selector in (self.case, self.mode):
            selector.current(0)
            selector.pack(side="left", padx=(0, 10))
        self.start_button = ttk.Button(controls, text="선택한 실험 시작", command=self.start)
        self.start_button.pack(side="left")

        ttk.Label(content, text="실험 1회 · 최초 접속 1회 + 복구 최대 5회 · 실제 Solar API 최대 2회"
                  ).pack(anchor="w", pady=(9, 0))
        ttk.Label(content, text="실제 Solar 모드는 관측·복구 데이터를 Upstage에 전송하며 API 사용량이 발생합니다."
                  ).pack(anchor="w", pady=(3, 10))
        self.status = tk.StringVar(value="조건과 모드를 선택해 주세요. 기본값은 모의 실행입니다.")
        ttk.Label(content, textvariable=self.status).pack(anchor="w", pady=(0, 7))

        pane = ttk.Panedwindow(content, orient="vertical")
        pane.pack(fill="both", expand=True)
        timeline = ttk.Frame(pane)
        detail = ttk.Frame(pane)
        pane.add(timeline, weight=3)
        pane.add(detail, weight=1)
        self.tree = ttk.Treeview(timeline, columns=("time", "stage", "summary"), show="headings")
        for column, title, width in (
            ("time", "시간 / 근거", 190), ("stage", "단계", 175), ("summary", "관측·조치·결과", 610)
        ):
            self.tree.heading(column, text=title)
            self.tree.column(column, width=width, stretch=column == "summary")
        self.tree.grid(row=0, column=0, sticky="nsew")
        vertical = ttk.Scrollbar(timeline, command=self.tree.yview)
        horizontal = ttk.Scrollbar(timeline, orient="horizontal", command=self.tree.xview)
        self.tree.configure(yscrollcommand=vertical.set, xscrollcommand=horizontal.set)
        vertical.grid(row=0, column=1, sticky="ns")
        horizontal.grid(row=1, column=0, sticky="ew")
        timeline.rowconfigure(0, weight=1)
        timeline.columnconfigure(0, weight=1)
        ttk.Label(detail, text="경계선을 드래그해 높이를 조절할 수 있습니다. 행을 선택하면 상세 내용을 표시합니다."
                  ).pack(anchor="w", pady=5)
        self.detail = tk.Text(detail, wrap="word", height=8, state="disabled")
        scrollbar = ttk.Scrollbar(detail, command=self.detail.yview)
        self.detail.configure(yscrollcommand=scrollbar.set)
        scrollbar.pack(side="right", fill="y")
        self.detail.pack(fill="both", expand=True)
        self.tree.bind("<<TreeviewSelect>>", self.show_detail)
        root.after(75, self.poll)

    def show_key(self, _event):
        self.key_entry.configure(show="")

    def hide_key(self, _event=None):
        self.key_entry.configure(show="●")

    def hide_key_if_inactive(self, _event):
        if self.root.focus_displayof() is None:
            self.hide_key()

    def apply_key(self):
        self.hide_key()
        self.key = self.key_entry.get().strip()
        self.key_entry.delete(0, "end")
        self.status.set("다음 실제 Solar 실험에 키를 적용했습니다." if self.key else "적용할 API 키를 입력하세요.")

    def start(self):
        mode = MODES[self.mode.get()]
        case = CASES[self.case.get()]
        try:
            out = create_attempt_folder()
            solar_analysis.save_json(out / "attempt.json", {
                "started_at": datetime.datetime.now().astimezone().isoformat(),
                "case": case,
                "mode": mode,
                "accepted": mode != "solar" or bool(self.key),
            })
        except OSError as exc:
            self.status.set(f"진단 폴더에 기록할 수 없습니다 · {exc}")
            return
        if mode == "solar" and not self.key:
            self.status.set("API 키를 입력하고 ‘이번 실행에만 적용’을 눌러 주세요.")
            self.key_entry.focus_set()
            return
        key = ""
        if mode == "solar":
            key, self.key = self.key, ""
        self.tree.delete(*self.tree.get_children())
        self.details.clear()
        self.show_detail()
        self.busy = True
        self.start_button.state(["disabled"])
        self.apply.state(["disabled"])
        self.status.set("로컬 전송 실험 중…")
        threading.Thread(target=run_case, args=(case, mode, key, out, self.updates),
                         daemon=True).start()

    def poll(self):
        while not self.updates.empty():
            kind, data = self.updates.get_nowait()
            if kind == "row":
                item = self.tree.insert("", "end", values=data[:3])
                self.details[item] = data[3]
                self.tree.see(item)
            elif kind == "status":
                self.status.set(data)
            else:
                self.busy = False
                self.start_button.state(["!disabled"])
                self.apply.state(["!disabled"])
        self.root.after(75, self.poll)

    def show_detail(self, _event=None):
        chosen = self.tree.selection()
        data = self.details.get(chosen[0], "") if chosen else ""
        self.detail.configure(state="normal")
        self.detail.delete("1.0", "end")
        self.detail.insert("1.0", data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, indent=2))
        self.detail.configure(state="disabled")

    def close(self):
        if self.busy:
            messagebox.showinfo("실험 진행 중", "실험이 끝나면 창을 닫을 수 있습니다.", parent=self.root)
            return
        self.root.destroy()


if __name__ == "__main__":
    roles = {"--internal-server": lambda: ftserver.main(stop_on_stdin_eof=True),
             "--internal-client": ftclient.main}
    if getattr(sys, "frozen", False) and len(sys.argv) > 1 and sys.argv[1] in roles:
        raise SystemExit(roles[sys.argv.pop(1)]())
    root = tk.Tk()
    DemoWindow(root)
    root.mainloop()
