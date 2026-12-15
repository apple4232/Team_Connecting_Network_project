"""Run the recovery comparison and blinded diagnosis with one in-memory key."""

import getpass
import sys
from pathlib import Path

from diagnosis_replay import find_runs, replay_fresh, write_rows
from recovery_benchmark import run_suite
from solar_provider import SolarError, SolarProvider


ROOT = Path(__file__).resolve().parent
CASE_SET = ("early_close", "reconnect_failure", "corrupt_partial")


def prompt_for_key(request_limit):
    if sys.platform != "win32":
        return getpass.getpass("Upstage API key: ")

    try:
        import tkinter as tk
        from tkinter import simpledialog, ttk
    except ImportError:
        return getpass.getpass("Upstage API key: ")
    try:
        root = tk.Tk()
    except tk.TclError:
        return getpass.getpass("Upstage API key: ")
    root.withdraw()

    class KeyDialog(simpledialog.Dialog):
        def body(self, frame):
            ttk.Label(frame, text="Upstage API 키를 입력하세요.").grid(row=0, column=0, columnspan=2, sticky="w")
            self.key = ttk.Entry(frame, width=42, show="*")
            self.key.grid(row=1, column=0, padx=(0, 8), pady=8)
            ttk.Button(frame, text="붙여넣기", command=self.paste).grid(row=1, column=1)
            ttk.Label(frame, text=f"비교 실행에는 최대 {request_limit}회 API 요청이 사용됩니다.").grid(
                row=2, column=0, columnspan=2, sticky="w"
            )
            self.status = ttk.Label(frame)
            self.status.grid(row=3, column=0, columnspan=2, sticky="w")
            return self.key

        def buttonbox(self):
            buttons = ttk.Frame(self, padding=(8, 2, 8, 8))
            ttk.Button(buttons, text="비교 시작", command=self.ok).pack(side="left", padx=4)
            ttk.Button(buttons, text="취소", command=self.cancel).pack(side="left", padx=4)
            buttons.pack()
            self.bind("<Return>", self.ok)
            self.bind("<Escape>", self.cancel)

        def paste(self):
            self.key.focus_set()
            self.key.event_generate("<<Paste>>")

        def validate(self):
            if self.key.get().strip():
                return True
            self.status.configure(text="키를 붙여넣은 뒤 비교를 시작하세요.")
            return False

        def apply(self):
            self.result = self.key.get().strip()

    try:
        return KeyDialog(root, title="Solar 비교 · API 키 입력").result
    finally:
        root.destroy()


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    runs = find_runs((ROOT / "evidence" / "diagnosis-input",))
    print(f"Solar 복구 비교 3조건 × 3회와 이전 진단 로그 {len(runs)}건을 실행합니다.", flush=True)
    request_limit = 36 + len(runs)
    print(f"Upstage에 실험 관측값을 전송합니다. API 요청은 최대 {request_limit}회입니다.", flush=True)
    key = prompt_for_key(request_limit)
    if key is None:
        print("키 입력을 취소했습니다.", flush=True)
        return 0
    try:
        provider = SolarProvider(key)
    except SolarError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    finally:
        del key

    block = ""

    def show(row):
        nonlocal block
        reason = row["api_error_code"]
        if reason.startswith(("Solar HTTP 401", "Solar HTTP 403", "Solar HTTP 429")):
            block = reason
        print(f'{row["run_id"]} · {row["status"]} · Solar 복구 {row["solar_recovery_actions"]}회'
              f' · 기본 대체 {row["fallbacks"]}회 · API {row["api_calls"]}회', flush=True)

    folder = run_suite(ROOT / "results", CASE_SET, ("fixed", "solar", "delay_matched"), 3,
                       provider=provider, on_run=show)
    diagnosis = []
    for index, run in enumerate(runs, 1):
        row = replay_fresh(run, f"case-{index:03d}", None if block else provider, None, None)
        if block:
            row.update(response_status="skipped_after_api_limit", api_error=block)
        else:
            error = row.get("api_error", "")
            if error.startswith(("HTTP 401 ", "HTTP 403 ", "HTTP 429 ")):
                block = error
        diagnosis.append(row)
        print(f'{row["replay_id"]} · 진단 {row["response_status"]}', flush=True)
    with (folder / "diagnosis.csv").open("x", encoding="utf-8-sig", newline="") as output:
        write_rows(output, diagnosis)
    print(f"저장 위치 {folder}", flush=True)
    if block:
        print(f"일부 Solar 요청은 다음 이유로 생략했습니다. {block}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
