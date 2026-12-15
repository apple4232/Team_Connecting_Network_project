"""Send and receive a selected file between two computers on the same LAN."""
from __future__ import annotations

from collections import deque
from datetime import datetime
import json
import os
from pathlib import Path
from queue import Empty, Queue
import subprocess
import sys
from threading import Event, Thread
import tkinter as tk
from tkinter import filedialog, messagebox, ttk

from ftprotocol import is_lan_ipv4
from lan_diagnosis import FAILURE_LABELS, diagnose_transfer
from run_control import MESSAGE_PREFIX
from saved_transfer import SavedTransfer


APP = Path(__file__).resolve().parent
RECORDS = APP.parent / "transfers"
STAGES = {
    "preparing_file": "보낼 파일 확인 중",
    "listening": "받는 PC의 연결을 기다리는 중",
    "sending": "파일 보내는 중",
    "sent": "송신 완료 · 받는 PC에서 파일 검증 결과를 확인하세요",
    "awaiting_receipt": "송신 완료 · 수신 확인 대기",
    "receipt_confirmed": "상대 PC 검증 및 저장 완료",
    "connecting": "서버 연결 중",
    "checking_partial": "이전에 받은 파일 확인 중",
    "receiving": "파일 받는 중",
    "reconnecting": "연결이 끊겨 재접속을 기다리는 중",
    "verifying": "받은 파일의 크기와 SHA-256 확인 중",
    "notifying_sender": "파일 저장 완료 · 보낸 PC에 수신 결과 전달 중",
    "diagnosing": "전송 기록 분석 중",
}
SOLAR_STATUS = {
    "disabled": "규칙 진단",
    "missing_key": "규칙 진단 · Solar 키 없음",
    "no_observations": "규칙 진단 · 분석할 관측 기록 없음",
    "api_error": "규칙 진단 · Solar 응답 오류",
    "invalid_response": "규칙 진단 · Solar 응답 형식 오류",
    "rejected": "규칙 진단 · Solar 응답의 근거 불일치",
    "accepted": "Solar 진단 · 관측 근거 확인 완료",
}
OUTCOMES = {"success": "파일 저장 완료 · 크기와 SHA-256 일치",
            "failed": "파일 전송 실패", "stopped": "받기 중지", "unknown": "파일 전송 결과 확인 불가"}
RECEIPT_NOTES = {"confirmed": "보낸 PC에 수신 완료를 알렸습니다.",
                 "unconfirmed": "보낸 PC가 수신 완료 알림을 받았는지 확인할 수 없습니다.",
                 "unsupported": "보낸 PC의 버전은 수신 완료 알림을 지원하지 않습니다."}


class TransferWindow:
    def __init__(self, root):
        self.root = root
        self.events = Queue()
        self.controls = []
        self.stop_signal = None
        self.closing = False
        self.output_folder = None
        self.total_bytes = None
        self.root.title("Team Connecting · V7 · 실제 파일 전송")
        self.root.geometry("770x690")
        self.root.minsize(660, 550)
        self.root.protocol("WM_DELETE_WINDOW", self.close)

        view = ttk.Frame(root, padding=18)
        view.pack(fill="both", expand=True)
        view.columnconfigure(0, weight=1)
        view.rowconfigure(6, weight=1)
        ttk.Label(view, text="실제 파일 전송", font=("Malgun Gothic", 19, "bold")).grid(row=0, sticky="w")
        ttk.Label(view, text="같은 사설 네트워크에 연결된 두 PC에서 각각 보내기와 받기를 선택하세요.").grid(
            row=1, sticky="w", pady=(4, 12))
        self.tabs = ttk.Notebook(view)
        self.tabs.grid(row=2, sticky="ew")
        send = ttk.Frame(self.tabs, padding=12)
        receive = ttk.Frame(self.tabs, padding=12)
        self.tabs.add(send, text="보내기")
        self.tabs.add(receive, text="받기")
        send.columnconfigure(1, weight=1)
        receive.columnconfigure(1, weight=1)

        self.source = self.field(send, 0, "보낼 파일", choose=self.choose_source)
        self.local_ip = self.field(send, 1, "이 PC의 IPv4 주소")
        self.peer = self.field(send, 2, "받는 PC의 IPv4 주소")
        self.send_port = self.field(send, 3, "포트", initial="9280")
        self.button(send, 4, 1, "보내기 시작", self.send)

        self.server = self.field(receive, 0, "보내는 PC의 IPv4 주소")
        self.port = self.field(receive, 1, "포트", initial="9280")
        self.name = self.field(receive, 2, "보내는 파일 이름")
        self.destination = self.field(receive, 3, "저장할 위치", choose=self.choose_destination)
        self.use_solar = tk.BooleanVar(master=root, value=False)
        solar = ttk.Checkbutton(receive, text="전송이 끝나면 Solar로 진단", variable=self.use_solar,
                                command=self.update_key_state)
        solar.grid(row=4, column=1, sticky="w", pady=2)
        self.controls.append(solar)
        self.key = self.field(receive, 5, "Solar API 키 (선택)", secret=True)
        ttk.Label(receive, text="Solar 진단을 켜면 관측 기록을 API로 보냅니다.", wraplength=435).grid(
            row=6, column=1, sticky="w", pady=(0, 5))
        buttons = ttk.Frame(receive)
        buttons.grid(row=7, column=1, sticky="w")
        self.button(buttons, 0, 0, "받기 시작", self.receive)
        self.button(buttons, 0, 1, "이전 받기 불러오기", self.load_saved)

        self.status = tk.StringVar(master=root, value="파일과 상대 PC 정보를 입력하세요.")
        self.amount = tk.StringVar(master=root, value="")
        line = ttk.Frame(view)
        line.grid(row=3, sticky="ew", pady=(12, 3))
        ttk.Label(line, textvariable=self.status, wraplength=480).pack(side="left", fill="x", expand=True)
        self.stop_button = ttk.Button(line, text="중지", command=self.stop, state="disabled")
        self.stop_button.pack(side="right")
        self.bar = ttk.Progressbar(view, maximum=100, mode="determinate")
        self.bar.grid(row=4, sticky="ew")
        ttk.Label(view, textvariable=self.amount).grid(row=5, sticky="w", pady=(3, 6))

        results = ttk.LabelFrame(view, text="장애 이력과 전송 결과", padding=8)
        results.grid(row=6, sticky="nsew")
        results.columnconfigure(0, weight=1)
        results.rowconfigure(0, weight=1)
        self.summary = tk.Text(results, height=6, wrap="word", padx=6, pady=5, state="disabled")
        self.summary.grid(row=0, column=0, sticky="nsew")
        scroll = ttk.Scrollbar(results, orient="vertical", command=self.summary.yview)
        scroll.grid(row=0, column=1, sticky="ns")
        self.summary.configure(yscrollcommand=scroll.set)
        self.log_button = ttk.Button(view, text="기록 폴더 열기", command=self.open_records, state="disabled")
        self.log_button.grid(row=7, sticky="e", pady=(8, 0))
        self.update_key_state()
        self.root.after(80, self.poll)

    def field(self, form, row, label, *, initial="", choose=None, secret=False):
        ttk.Label(form, text=label).grid(row=row, column=0, sticky="w", padx=(0, 12), pady=3)
        value = tk.StringVar(master=self.root, value=initial)
        entry = ttk.Entry(form, textvariable=value, show="●" if secret else "")
        entry.grid(row=row, column=1, sticky="ew", pady=3)
        self.controls.append(entry)
        if secret:
            self.key_entry = entry
        if choose:
            self.button(form, row, 2, "선택…", choose)
        return value

    def button(self, form, row, column, label, command):
        button = ttk.Button(form, text=label, command=command)
        button.grid(row=row, column=column, sticky="w", padx=(5, 0), pady=3)
        self.controls.append(button)

    def update_key_state(self):
        self.key_entry.configure(state="normal" if self.use_solar.get() and self.stop_signal is None else "disabled")

    def choose_source(self):
        path = filedialog.askopenfilename(parent=self.root, title="보낼 파일 선택")
        if path:
            self.source.set(path)

    def choose_destination(self):
        path = filedialog.asksaveasfilename(parent=self.root, title="받을 파일의 저장 위치",
                                            initialfile=self.name.get().strip())
        if path:
            self.destination.set(path)

    def load_saved(self):
        path = filedialog.askopenfilename(parent=self.root, title="이전 전송 기록 선택",
                                          filetypes=[("전송 기록", "*.part.json")])
        if not path:
            return
        checkpoint = Path(path)
        suffix = ".part.json"
        try:
            if not checkpoint.name.endswith(suffix) or len(checkpoint.name) <= len(suffix):
                raise ValueError
            with checkpoint.open(encoding="utf-8") as stream:
                saved = json.loads(stream.read(16385))
            target = saved["target"]
            host, port, name = target["host"], target["port"], target["file_id"]
            if (saved["version"] != 1 or not isinstance(host, str) or not is_lan_ipv4(host)
                    or type(port) is not int or not 1 <= port <= 65535 or not isinstance(name, str) or not name):
                raise ValueError
        except (OSError, ValueError, KeyError, TypeError):
            messagebox.showerror("이전 전송 기록", "유효한 .part.json 기록을 선택하세요.", parent=self.root)
            return
        self.server.set(host)
        self.port.set(str(port))
        self.name.set(name)
        self.destination.set(str(checkpoint.with_name(checkpoint.name[:-len(suffix)])))
        self.status.set("이전 전송을 불러왔습니다. 받기 시작을 누르면 이어받을 수 있습니다.")

    @staticmethod
    def checked_port(value):
        try:
            port = int(value)
        except ValueError:
            port = 0
        if not 1 <= port <= 65535:
            raise ValueError("포트는 1부터 65535까지의 숫자여야 합니다.")
        return port

    def send(self):
        try:
            raw_path = self.source.get().strip()
            path = Path(raw_path).expanduser().resolve()
            if not raw_path or not path.is_file():
                raise ValueError("보낼 파일을 선택하세요.")
            host, peer = self.local_ip.get().strip(), self.peer.get().strip()
            if not is_lan_ipv4(host) or not is_lan_ipv4(peer) or host == peer:
                raise ValueError("두 PC의 서로 다른 사설 IPv4 주소를 입력하세요.")
            port = self.checked_port(self.send_port.get())
        except (OSError, ValueError) as exc:
            messagebox.showerror("보내기", str(exc), parent=self.root)
            return
        self.write_summary(f"받는 PC에 입력할 정보\n서버 {host} · 포트 {port}\n파일 이름 {path.name}")
        self.start("send", ["--host", host, "--lan-peer", peer, "--port", str(port), "--file", str(path)])

    def receive(self):
        try:
            host = self.server.get().strip()
            if not is_lan_ipv4(host):
                raise ValueError("보내는 PC의 사설 IPv4 주소를 입력하세요.")
            port = self.checked_port(self.port.get())
            file_name = self.name.get()
            if not file_name.strip() or any(ch in file_name for ch in ("/", "\\", "\0", "\r", "\n")):
                raise ValueError("보내는 PC 화면에 적힌 파일 이름을 입력하세요.")
            raw_path = self.destination.get().strip()
            if not raw_path:
                raise ValueError("파일을 저장할 위치를 선택하세요.")
            output = Path(raw_path).expanduser().resolve()
            if output.exists():
                raise ValueError("이미 같은 이름의 파일이나 폴더가 있습니다. 다른 저장 위치를 선택하세요.")
            saved = SavedTransfer(output.with_name(output.name + ".part"), host, port, file_name)
            options = ["--lan", "--confirm-receipt", "--host", host, "--port", str(port),
                       f"--file-id={file_name}", "--output", str(output)]
            if saved.exists():
                if not messagebox.askyesno("이어받기", "이 위치에 이전 전송 기록이 있습니다. 이어받을까요?", parent=self.root):
                    return
                options.append("--resume-saved")
        except (OSError, ValueError) as exc:
            messagebox.showerror("받기", str(exc), parent=self.root)
            return
        use_solar = self.use_solar.get()
        key = (self.key.get().strip() or os.environ.get("UPSTAGE_API_KEY", "").strip()) if use_solar else None
        self.write_summary("")
        self.start("receive", options, use_solar=use_solar, key=key)

    def start(self, role, options, *, use_solar=False, key=None):
        self.stop_signal = Event()
        self.total_bytes = None
        self.output_folder = RECORDS / f"{role}-{datetime.now():%Y%m%d-%H%M%S-%f}"
        self.bar.configure(value=0)
        self.amount.set("")
        self.status.set("전송 준비 중")
        self.log_button.configure(state="disabled")
        for control in self.controls:
            control.configure(state="disabled")
        self.stop_button.configure(state="normal")
        Thread(target=self.work, args=(role, options, self.output_folder, self.stop_signal, use_solar, key),
               daemon=True).start()

    def work(self, role, options, folder, stop, use_solar, key):
        tool = APP / ("ftserver.py" if role == "send" else "ftclient.py")
        log_args = ["--log-dir", str(folder / "logs")] if role == "send" else ["--run-dir", str(folder)]
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        tail = deque(maxlen=100)
        try:
            with subprocess.Popen([sys.executable, "-B", "-u", str(tool), "--gui-control", *options, *log_args],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  text=True, encoding="utf-8", errors="replace", creationflags=flags) as proc:
                def watch_stop():
                    while proc.poll() is None:
                        if stop.wait(0.1):
                            try:
                                proc.stdin.close()
                            except (OSError, ValueError):
                                pass
                            return

                Thread(target=watch_stop, daemon=True).start()
                for line in proc.stdout:
                    if line.startswith(MESSAGE_PREFIX):
                        self.events.put(("progress", json.loads(line[len(MESSAGE_PREFIX):])))
                    else:
                        tail.append(line.rstrip())
                code = proc.wait()
            folder.mkdir(parents=True, exist_ok=True)
            (folder / "process.log").write_text("\n".join(tail) + "\n", encoding="utf-8")
            diagnosis = None
            if role == "receive" and (folder / "evidence.jsonl").is_file():
                self.events.put(("progress", {"stage": "diagnosing"}))
                diagnosis = diagnose_transfer(folder, use_solar=use_solar and not stop.is_set(), api_key=key)
            self.events.put(("done", (role, code, diagnosis, list(tail)[-5:])))
        except (OSError, ValueError) as exc:
            message = str(exc)
            self.events.put(("error", message.replace(key, "[가림]") if key else message))

    def poll(self):
        try:
            while True:
                tag, value = self.events.get_nowait()
                if tag == "progress":
                    self.progress(value)
                elif tag == "done":
                    self.finish(*value)
                else:
                    self.finish("error", 1, None, [value])
                if self.closing and self.stop_signal is None:
                    self.root.destroy()
                    return
        except Empty:
            pass
        self.root.after(80, self.poll)

    def progress(self, event):
        stage = event["stage"]
        if not self.stop_signal.is_set():
            text = STAGES.get(stage, stage)
            if event.get("attempt") is not None:
                text += f" · {event['attempt']}차 연결"
            if event.get("delay") is not None:
                text += f" · {event['delay']:g}초 후"
            self.status.set(text)
        if event.get("total") is not None:
            self.total_bytes = event["total"]
        if event.get("saved") is not None:
            saved = event["saved"]
            if self.total_bytes is None:
                self.amount.set(f"{saved:,}바이트")
            else:
                percent = min(100, 100 * saved / self.total_bytes) if self.total_bytes else 100
                self.bar.configure(value=percent)
                self.amount.set(f"{saved:,} / {self.total_bytes:,}바이트 · {percent:.0f}%")

    def finish(self, role, code, report, tail):
        self.stop_signal = None
        self.stop_button.configure(state="disabled")
        for control in self.controls:
            control.configure(state="normal")
        self.update_key_state()
        if self.output_folder and self.output_folder.is_dir():
            self.log_button.configure(state="normal")

        if report is not None:
            outcome = report["final_transfer_result"]["status"]
            status = OUTCOMES[outcome]
            resumed = report["resume_offsets"]
            if outcome == "success" and resumed:
                status = "이어받기 완료 · 크기와 SHA-256 일치"
            elif report["recovered_after_failure"]:
                status = "장애 후 파일 저장 완료 · 크기와 SHA-256 일치"
            self.status.set(status)
            diagnosis = report["diagnosis"]
            lines = [f"최종 결과  {status}", SOLAR_STATUS[report["solar_status"]]]
            note = RECEIPT_NOTES.get(report["receipt"]["status"])
            if note:
                lines.append(note)
            for index, failure in enumerate(diagnosis["failures"], 1):
                line = f"{index}. {FAILURE_LABELS[failure['kind']]}"
                if failure["attempt"] is not None:
                    line += f" · {failure['attempt']}차 연결"
                if failure["saved_bytes"] is not None:
                    line += f" · {failure['saved_bytes']:,}바이트 저장"
                lines.append(f"{line}  ({failure['evidence_id']})")
            if not diagnosis["failures"]:
                lines.append("중간 장애 관측 없음" if diagnosis["state"] == "no_failure_observed"
                             else "장애를 분류할 관측 기록이 부족합니다.")
            if resumed:
                lines.append("이어받기 위치  " + " → ".join(f"{offset:,}바이트" for offset in resumed))
            self.write_summary("\n".join(lines))
        elif role == "send" and code in (0, 130):
            self.status.set("보내기 종료")
        else:
            self.status.set("전송 기록을 확인하세요" if code == 0 else "전송을 마치지 못했습니다")
            self.write_summary("\n".join(tail))

    def write_summary(self, value):
        self.summary.configure(state="normal")
        self.summary.delete("1.0", "end")
        self.summary.insert("1.0", value)
        self.summary.configure(state="disabled")

    def open_records(self):
        if self.output_folder is None:
            return
        try:
            if os.name == "nt":
                os.startfile(self.output_folder)
            else:
                subprocess.Popen(["xdg-open", str(self.output_folder)])
        except OSError:
            messagebox.showinfo("기록 폴더", str(self.output_folder), parent=self.root)

    def stop(self):
        if self.stop_signal is not None:
            self.stop_signal.set()
            self.stop_button.configure(state="disabled")
            self.status.set("중지 중 · 저장된 데이터를 정리하는 중")

    def close(self):
        if self.stop_signal is None:
            self.root.destroy()
        elif messagebox.askyesno("전송 화면 닫기", "현재 작업을 중지하고 창을 닫을까요?", parent=self.root):
            self.closing = True
            self.stop()


if __name__ == "__main__":
    window = tk.Tk()
    TransferWindow(window)
    window.mainloop()
