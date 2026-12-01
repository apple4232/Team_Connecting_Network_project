"""Desktop view of the Solar recovery action/feedback cycle."""
import datetime
import json
import os
import pathlib
import queue
import subprocess
import sys
import threading
import tkinter as tk
from tkinter import ttk, messagebox

BASE = pathlib.Path(__file__).resolve().parent
CASES = {"서버 일시 중단 → 재접속": "server_restart", "전송 중 연결 종료": "early_close",
         "수신 타임아웃": "stall", "저장된 부분 파일 손상": "corrupt_partial", "정상 전송": "normal"}
MODES = {"모의 에이전트 · API 미호출": "mock", "실제 Solar 에이전트": "solar", "고정 규칙 기준선 · API 미호출": "fixed"}
EVENTS = {"FAILURE_DETECTED": "이상 신호 감지", "FAILURE_CLASSIFIED": "장애 증상 분류·측정", "PREFIX_CHECK": "부분 데이터 검사",
          "PLANNER_INPUT": "관측·이전 결과 전달", "PLAN_PROPOSED": "조치 제안",
          "PLANNER_FAILURE": "제안 실패 → 기본 조치", "ACTION_OVERRIDE": "실행 조건 보정",
          "ACTION_APPLIED": "조치 실행", "ACTION_OUTCOME": "실행 결과 → 다음 판단",
          "FINAL_VALIDATION": "최종 파일 검증", "TRANSFER_RESULT": "전송 결과",
          "FINAL_FEEDBACK": "최종 피드백", "ATTEMPT_STARTED": "접속·수신 시도",
          "STOPPED": "중단", "TERMINAL_ERROR": "복구 불가 오류"}


class App:
    def __init__(self, root):
        self.root, self.key, self.process = root, "", None
        self.queue, self.events = queue.Queue(), {}
        root.title("Team Connecting · Solar")
        root.geometry("1080x770")
        root.protocol("WM_DELETE_WINDOW", self.close)
        frame = ttk.Frame(root, padding=16)
        frame.pack(fill="both", expand=True)
        ttk.Label(frame, text="장애 감지 → 조치 제안 → 실행·검증 → 결과 피드백", font=("맑은 고딕", 17, "bold")).pack(anchor="w")
        ttk.Label(frame, text="전송은 Python이 실행합니다. Solar는 허용된 조치를 선택하고, 이전 실행 결과로 다음 판단을 수정합니다.").pack(anchor="w", pady=8)
        keys = ttk.Frame(frame)
        keys.pack(fill="x")
        ttk.Label(keys, text="Solar API 키").pack(side="left")
        self.entry = ttk.Entry(keys, show="*", width=48)
        self.entry.pack(side="left", padx=10)
        self.apply = ttk.Button(keys, text="이번 실행에만 적용", command=self.set_key)
        self.apply.pack(side="left")
        ttk.Label(frame, text="키는 메모리에만 유지하며 파일·환경변수에 저장하지 않습니다. 앱 종료 후 다시 입력합니다.").pack(anchor="w", pady=6)
        controls = ttk.Frame(frame)
        controls.pack(fill="x", pady=10)
        self.case = ttk.Combobox(controls, state="readonly", values=list(CASES), width=30)
        self.case.current(0)
        self.case.pack(side="left")
        self.mode = ttk.Combobox(controls, state="readonly", values=list(MODES), width=32)
        self.mode.current(0)
        self.mode.pack(side="left", padx=10)
        self.start_button = ttk.Button(controls, text="선택한 실험 시작", command=self.start)
        self.start_button.pack(side="left")
        ttk.Label(frame, text="실험 1회 · 최초 접속 + 복구 최대 5회 · 실제 모드는 조치 제안 최대 5회와 최종 피드백 1회 호출 (최대 6회)").pack(anchor="w")
        ttk.Label(frame, text="실제 Solar 모드에서 관측·조치 이력을 Upstage에 전송하며 API 이용량이 발생합니다. 모의 모드는 실제 AI 판단이 아닙니다.").pack(anchor="w", pady=4)
        self.status = tk.StringVar(value="조건과 모드를 선택해 주세요. 기본은 API 없는 모의 실행입니다.")
        ttk.Label(frame, textvariable=self.status, wraplength=1030).pack(anchor="w", pady=8)
        self.panes = tk.PanedWindow(frame, orient="vertical", sashwidth=9,
                                    sashrelief="raised", showhandle=True,
                                    handlesize=10, opaqueresize=True, bd=0)
        self.panes.pack(fill="both", expand=True)
        table_frame = ttk.Frame(self.panes)
        detail_frame = ttk.Frame(self.panes)
        self.panes.add(table_frame, minsize=100, stretch="always")
        self.panes.add(detail_frame, minsize=100, stretch="always")
        table_frame.rowconfigure(0, weight=1)
        table_frame.columnconfigure(0, weight=1)
        self.table = ttk.Treeview(table_frame, columns=("time", "stage", "details"), show="headings", height=13)
        for column, label, width in (("time", "시간 / 근거", 140), ("stage", "단계", 210), ("details", "관측·조치·결과", 660)):
            self.table.heading(column, text=label)
            self.table.column(column, width=width)
        self.table.grid(row=0, column=0, sticky="nsew")
        table_y = ttk.Scrollbar(table_frame, orient="vertical", command=self.table.yview)
        table_y.grid(row=0, column=1, sticky="ns")
        table_x = ttk.Scrollbar(table_frame, orient="horizontal", command=self.table.xview)
        table_x.grid(row=1, column=0, sticky="ew")
        self.table.configure(yscrollcommand=table_y.set, xscrollcommand=table_x.set)
        self.table.bind("<<TreeviewSelect>>", self.select_event)
        ttk.Label(detail_frame, text="위 경계선을 위아래로 드래그하면 두 영역의 높이를 조절할 수 있습니다. 행을 선택하면 상세 내용을 표시합니다.").grid(row=0, column=0, sticky="w", pady=5)
        detail_frame.rowconfigure(1, weight=1)
        detail_frame.columnconfigure(0, weight=1)
        self.detail = tk.Text(detail_frame, height=10, wrap="word", state="disabled")
        self.detail.grid(row=1, column=0, sticky="nsew")
        detail_y = ttk.Scrollbar(detail_frame, orient="vertical", command=self.detail.yview)
        detail_y.grid(row=1, column=1, sticky="ns")
        self.detail.configure(yscrollcommand=detail_y.set)
        self.poll_id = root.after(100, self.poll)

    def set_key(self):
        key = self.entry.get().strip()
        if not key or "\n" in key or "\r" in key:
            messagebox.showerror("API 키", "한 줄의 API 키를 입력해 주세요.")
            return
        self.key = key
        self.entry.delete(0, "end")
        self.entry.configure(state="disabled")
        self.apply.configure(state="disabled")
        self.status.set("키 적용 완료 · 앱을 닫기 전까지 다시 입력하지 않습니다.")

    def start(self):
        if self.process:
            return
        mode = MODES[self.mode.get()]
        if mode == "solar" and not self.key:
            messagebox.showerror("API 키", "먼저 이번 실행에 사용할 키를 입력해 주세요.")
            return
        env = dict(os.environ)
        env.pop("UPSTAGE_API_KEY", None)
        env["PYTHONIOENCODING"] = "utf-8"
        command = [sys.executable, str(BASE / "solar_runner.py"), "--case", CASES[self.case.get()], "--mode", mode]
        if mode == "solar":
            command.append("--session-key-stdin")
        try:
            process = subprocess.Popen(command, cwd=BASE, env=env, stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
            self.process = process
            if mode == "solar":
                process.stdin.write(self.key + "\n")
                process.stdin.flush()
            process.stdin.close()
        except OSError:
            if self.process:
                self.process.terminate()
            self.process = None
            messagebox.showerror("실행 오류", "데모 작업을 시작하지 못했습니다.")
            return
        self.events.clear()
        for item in self.table.get_children():
            self.table.delete(item)
        self.start_button.configure(state="disabled")
        self.case.configure(state="disabled")
        self.mode.configure(state="disabled")
        self.status.set(f"실험 진행 중 · {mode} · 앱을 닫으면 진행 중인 작업도 종료합니다.")

        def read():
            for line in process.stdout:
                self.queue.put(line)
            self.queue.put(("done", process.wait()))

        threading.Thread(target=read, daemon=True).start()

    def show_detail(self, text):
        if self.key:
            text = text.replace(self.key, "[REDACTED]")
        self.detail.configure(state="normal")
        self.detail.delete("1.0", "end")
        self.detail.insert("end", text)
        self.detail.configure(state="disabled")

    def select_event(self, _=None):
        selected = self.table.selection()
        if selected:
            self.show_detail(json.dumps(self.events[selected[0]], ensure_ascii=False, indent=2))

    def poll(self):
        try:
            while True:
                line = self.queue.get_nowait()
                if isinstance(line, tuple):
                    self.process.stdout.close()
                    self.process = None
                    self.start_button.configure(state="normal")
                    self.case.configure(state="readonly")
                    self.mode.configure(state="readonly")
                    if line[1] != 0:
                        self.status.set(f"실험 종료 · 코드 {line[1]} · 오류 또는 중단 기록을 확인해 주세요.")
                    continue
                if self.key:
                    line = line.replace(self.key, "[REDACTED]")
                if line.startswith("SOLAR_EVENT "):
                    event = json.loads(line[len("SOLAR_EVENT "):])
                    detail = json.dumps({k: v for k, v in event.items() if k not in ("id", "elapsed_s", "event")}, ensure_ascii=False)
                    item = self.table.insert("", "end", values=(f"{event['elapsed_s']:.2f}s / {event['id']}", EVENTS.get(event["event"], event["event"]), detail))
                    self.events[item] = event
                    self.table.see(item)
                elif line.startswith("SOLAR_RESULT "):
                    result = json.loads(line[len("SOLAR_RESULT "):])
                    self.status.set(f"{result['status']} · {result['mode']} · 조치 {result['actions']}회 (Solar {result['solar_actions']}, 기본 대체 {result['fallback_actions']}) / 실제 API {result['api_requests']}회 · {result['folder']}")
                    self.show_detail(json.dumps(result, ensure_ascii=False, indent=2))
        except queue.Empty:
            pass
        self.poll_id = self.root.after(100, self.poll)

    def close(self):
        self.root.after_cancel(self.poll_id)
        self.key = ""
        self.entry.configure(state="normal")
        self.entry.delete(0, "end")
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.process.kill()
        self.root.destroy()


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    root.mainloop()
