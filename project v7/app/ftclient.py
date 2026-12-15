#!/usr/bin/env python3
"""로컬 및 사설 LAN에서 파일을 받는 클라이언트.

- 파일을 <output>.part 임시 파일로 받고, 완료 검증(크기 + SHA-256)을
  통과해야 임시 파일을 최종 출력 파일로 바꾼다.
- 장애 감지: 예상 크기 전에 연결이 닫히거나 리셋되거나 수신이
  타임아웃되면 전송 중단으로 기록한다.
- 자동 복구: 제한된 횟수 안에서 대기 시간을 늘리며 재접속한다.
  이어받기 전에 이번 실행에서 저장한 데이터의 크기와 SHA-256을 확인한다.
  재접속 때 서버의 전체 파일 크기나 SHA-256이 달라지면 종료한다.
- 이전 실행에서 받은 파일이 있으면 이어받기·삭제·취소 중 선택한다.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import pathlib
import socket
import sys
import time
from contextlib import nullcontext
from functools import partial

from ftprotocol import (
    CHUNK_SIZE,
    ConnectionClosed,
    JsonlLog,
    ProtocolError,
    is_lan_ipv4,
    recv_frame,
    send_frame,
    sha256_file,
)
from monitor import TransferFailure, receive_chunk
from recovery import (SAVED_RESUME, ReceiveCheckpoint, format_byte_count,
                      receive_with_recovery, reset_for_restart, saved_size)
from recovery_policy import (ATTEMPT_PROGRESS_PREFIX, DEFAULT_RETRIES, RECOVERY_MODES,
                             STRATEGY_SOURCES, TRANSFER_END_PREFIX, mock_proposal)
from recovery_timing import RecoveryTiming
from run_control import RunControl, TransferStopped, publish
from saved_transfer import SavedTransfer, SavedTransferError, output_lock
from solar_diag import observation_summary, rule_diagnosis
from solar_recovery import solar_proposal
from transfer_receipt import RECEIPT_TOKEN, REQUEST_RECEIPT, confirm_delivery, receipt_status

LOOPBACK = "127.0.0.1"
CHECKPOINT_INTERVAL = 1 << 20
SAVED_ACTION_REQUIRED = 4


def force_utf8_stdout() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace",
                               line_buffering=True)
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")


def receive_attempt(temp: pathlib.Path, log: JsonlLog, args: argparse.Namespace,
                    checkpoint: ReceiveCheckpoint, saved: SavedTransfer | None,
                    meta: dict | None, offset: int, attempt: int, mode: str | None, *,
                    timing: RecoveryTiming,
                    ) -> tuple[dict | None, TransferFailure | None]:
    attempt_number, max_attempts = attempt + 1, args.retries + 1
    control = getattr(args, "control", None)
    if control is not None:
        control.check()
        publish("connecting", attempt=attempt_number, saved=offset)
    log.write("CONNECT_ATTEMPT", attempt=attempt, offset=offset,
              attempt_number=attempt_number, max_attempts=max_attempts)
    print(f"{ATTEMPT_PROGRESS_PREFIX}{attempt_number}/{max_attempts}", flush=True)
    with timing.stage("connect"):
        try:
            sock = socket.create_connection((args.host, args.port), timeout=args.timeout)
        except OSError as exc:
            return meta, TransferFailure("connect", str(exc))

    with sock, (control.connection(sock) if control else nullcontext()):
        try:
            local_port = sock.getsockname()[1]
        except (AttributeError, OSError):
            local_port = None
        log.write("CONNECTED", attempt=attempt, local_port=local_port)
        if attempt and mode != SAVED_RESUME:
            print("Reconnected")
            log.write("RECONNECTED", attempt=attempt)
        with timing.stage("header"):
            request = {"file_id": args.file_id, "offset": offset}
            if getattr(args, "confirm_receipt", False):
                request[REQUEST_RECEIPT] = True
            try:
                send_frame(sock, request)
            except OSError as exc:
                return meta, TransferFailure("request", str(exc))
            log.write("REQUEST", file_id=args.file_id, offset=offset)
            try:
                resp = recv_frame(sock)
            except (ConnectionClosed, OSError) as exc:
                return meta, TransferFailure("response_header", str(exc))
            if resp.get("status") != "ok":
                raise ProtocolError(
                    f"server error {resp.get('code')}: {resp.get('message')}")
            if resp.get("file_id") != args.file_id:
                raise ProtocolError("response file_id does not match the requested file")
            confirmed_offset = resp.get("offset")
            if type(confirmed_offset) is not int or confirmed_offset != offset:
                raise ProtocolError(
                    f"resume offset mismatch: requested {offset}, "
                    f"server confirmed {confirmed_offset!r}")
            size, digest = resp.get("size"), resp.get("sha256")
            if type(size) is not int or size < offset:
                raise ProtocolError(f"invalid response size: {size!r}")
            if not isinstance(digest, str) or len(digest) != 64 or any(
                    c not in "0123456789abcdef" for c in digest):
                raise ProtocolError("invalid response SHA-256")
            if meta is None:
                meta = resp
                print("Transfer started")
                log.write("TRANSFER_START", offset=0,
                          expected_size=meta["size"], sha256=meta["sha256"])
            else:
                if resp["sha256"] != meta["sha256"]:
                    raise ProtocolError(
                        "file identity changed between connections: "
                        f"{meta['sha256']} -> {resp['sha256']}")
                if resp["size"] != meta["size"]:
                    raise ProtocolError(
                        f"file size changed: {meta['size']} -> {resp['size']}")
                if mode == SAVED_RESUME:
                    log.write("TRANSFER_START", offset=offset, expected_size=size, sha256=digest)
                    log.write("SAVED_TRANSFER_RESUMED", offset=offset, expected_size=size)
                print(f"Resuming from byte {offset}")
                log.write("RESUME_REQUEST", offset=offset,
                          remaining=resp["size"] - offset,
                          recovery_mode="resume" if mode == SAVED_RESUME else mode)
                if request.get(REQUEST_RECEIPT):
                    # Confirmation belongs to the connection that delivered the last bytes.
                    meta = {**meta, RECEIPT_TOKEN: resp.get(RECEIPT_TOKEN)}
            # 파일 식별값을 확인한 뒤에만 restart 모드의 .part를 비운다.
            reset_for_restart(temp, log, mode)
        with timing.stage("body"):
            return meta, receive_body(sock, temp, log, checkpoint, meta, offset, attempt,
                                      saved=saved, trim_unverified=mode == SAVED_RESUME, control=control)


def receive_body(sock: socket.socket, temp: pathlib.Path, log: JsonlLog,
                 checkpoint: ReceiveCheckpoint, meta: dict, offset: int,
                 attempt: int, *, saved: SavedTransfer | None,
                 trim_unverified: bool = False, control: RunControl | None = None) -> TransferFailure | None:
    remaining = meta["size"] - offset
    received = 0
    recv_count = 0
    interval_total = 0.0
    max_interval = None
    first_wait = None
    max_stall = 0.0
    failure = None
    last_saved_size = offset
    next_checkpoint = offset + 1
    with temp.open("r+b" if offset or trim_unverified else "wb", buffering=0) as fh:
        if offset or trim_unverified:
            actual_size = fh.seek(0, os.SEEK_END)
            if actual_size < offset or (not trim_unverified and actual_size != offset):
                raise ProtocolError("partial file size changed before appending")
            if actual_size != offset:
                fh.truncate(offset)
                fh.seek(offset)
                log.write("UNVERIFIED_TAIL_DISCARDED", offset=offset,
                          discarded_bytes=actual_size - offset)
        else:
            checkpoint.reset()
            if saved is not None:
                saved.save(meta, checkpoint)
        started = last_receive = time.monotonic()
        last_progress = started
        if control is not None:
            publish("receiving", saved=offset, total=meta["size"], attempt=attempt + 1)
        try:
            while remaining > 0:
                if control is not None:
                    control.check()
                chunk, failure = receive_chunk(sock, min(CHUNK_SIZE, remaining))
                if control is not None:
                    control.check()
                now = time.monotonic()
                gap = now - last_receive
                max_stall = max(gap, max_stall)
                if failure is not None:
                    failure = TransferFailure(failure.phase, failure.reason,
                                              expected_saved_bytes=checkpoint.size)
                    break
                if recv_count:
                    interval_total += gap
                    max_interval = max(max_interval or 0.0, gap)
                else:
                    first_wait = gap
                recv_count += 1
                received += len(chunk)
                last_receive = now
                if fh.write(chunk) != len(chunk):
                    raise OSError("임시 파일에 받은 데이터를 모두 기록하지 못했습니다")
                checkpoint.record(chunk)
                remaining -= len(chunk)
                if control is not None and (not remaining or now - last_progress >= 0.15):
                    publish("receiving", saved=checkpoint.size, total=meta["size"], attempt=attempt + 1)
                    last_progress = now
                if saved is not None and checkpoint.size >= next_checkpoint:
                    saved.save(meta, checkpoint)
                    last_saved_size = checkpoint.size
                    next_checkpoint = checkpoint.size + CHECKPOINT_INTERVAL
        except TransferStopped:
            if saved is not None and checkpoint.size != last_saved_size:
                saved.save(meta, checkpoint)
            raise
        finally:
            log.write("BODY_RECEIVE_STATS", attempt=attempt, offset=offset,
                      bytes_received=received, recv_count=recv_count,
                      recv_interval_count=max(0, recv_count - 1),
                      recv_interval_total_s=interval_total, max_recv_interval_s=max_interval,
                      first_receive_wait_s=first_wait, max_stall_s=max_stall,
                      body_elapsed_s=time.monotonic() - started)
        if saved is not None and checkpoint.size != last_saved_size:
            saved.save(meta, checkpoint)
    return failure


def _transfer(out: pathlib.Path, temp: pathlib.Path, log: JsonlLog,
              args: argparse.Namespace, *, saved: SavedTransfer | None,
              prior: tuple[dict, ReceiveCheckpoint] | None, timing: RecoveryTiming,
              on_verified=None) -> int:
    strategy_source = getattr(args, "strategy_source", "fixed")
    control = getattr(args, "control", None)
    advisor = {"mock": mock_proposal, "solar": solar_proposal}.get(strategy_source)
    solar_key = getattr(args, "solar_key", None)
    if strategy_source == "solar" and solar_key is not None:
        advisor = partial(solar_proposal, key=solar_key)
    initial_meta, checkpoint = prior if prior is not None else (None, ReceiveCheckpoint())
    meta = receive_with_recovery(
        temp, log, partial(receive_attempt, temp, log, args, checkpoint, saved, timing=timing),
        recovery_mode=args.recovery_mode, retries=args.retries, retry_delay=args.retry_delay,
        checkpoint=checkpoint, initial_meta=initial_meta,
        strategy_source=strategy_source, advisor=advisor, timing=timing, control=control,
    )
    if meta is None:
        if saved is not None:
            on_disk = saved_size(temp)
            if not on_disk:
                message = "이어받을 데이터가 없습니다."
            else:
                message = f"{format_byte_count(on_disk)}를 보존했습니다."
                if 0 < checkpoint.size <= on_disk and saved.path.is_file():
                    message += " 다음 실행에서 이어받기를 선택하면 저장된 부분을 확인합니다."
            print(f"{TRANSFER_END_PREFIX}{message}", flush=True)
        return 1

    with timing.stage("verification"):
        expected = meta["size"]
        final_size = temp.stat().st_size
        # 본문 완료는 기존 복구 시간 비교를 위해 검증 전에 기록한다.
        log.write("TRANSFER_COMPLETED", bytes=final_size)
        if final_size != expected:
            print(f"[client] 크기 불일치: 기대 {expected}, 실제 {final_size}")
            log.write("ERROR", code="SIZE_MISMATCH",
                      expected=expected, actual=final_size)
            return 1
        print("Transfer completed")

        if control is not None:
            publish("verifying", saved=final_size, total=expected)
        actual_digest = sha256_file(temp, check_stop=control.check if control else None)
        if actual_digest != meta["sha256"]:
            print(f"[client] SHA-256 불일치: 기대 {meta['sha256']}, "
                  f"실제 {actual_digest}")
            log.write("SHA256_MISMATCH", expected=meta["sha256"],
                      actual=actual_digest)
            return 1
        print("SHA-256 verified")
        print(f"  sha256: {actual_digest}")
        log.write("SHA256_OK", sha256=actual_digest, bytes=final_size)

    with timing.stage("finalize"):
        if control is not None:
            control.check()
        if out.exists():
            print(f"[client] 출력 파일이 이미 있습니다: {out} — 덮어쓰지 않고 종료합니다")
            log.write("ERROR", code="OUTPUT_EXISTS")
            return 3
        os.replace(temp, out)
        if saved is not None:
            try:
                saved.clear()
            except OSError:
                print("[client] 파일은 완료됐지만 이전 진행 기록을 지우지 못했습니다")
        print(f"[client] saved to {out}")
        log.write("CLIENT_DONE", output=str(out), bytes=final_size)
    if on_verified is not None:
        on_verified(meta)
    return 0


def transfer(out: pathlib.Path, temp: pathlib.Path, log: JsonlLog,
             args: argparse.Namespace, *, saved: SavedTransfer | None = None,
             prior: tuple[dict, ReceiveCheckpoint] | None = None, on_verified=None) -> int:
    timing = RecoveryTiming()
    success = False
    try:
        result = _transfer(out, temp, log, args, saved=saved, prior=prior, timing=timing, on_verified=on_verified)
        success = result == 0
        return result
    finally:
        summary = timing.finish(success)
        try:
            log.write("RECOVERY_TIMING", **summary)
        except OSError as exc:
            print(f"[timing] 복구 시간 기록에 실패했습니다: {exc}", file=sys.stderr)


def saved_choice(args: argparse.Namespace) -> str:
    if args.resume_saved:
        return "resume"
    if args.discard_saved:
        return "discard"
    if not sys.stdin.isatty():
        print("[client] 이전에 받던 파일이 있습니다. 이어받기는 --resume-saved, "
              "삭제는 --discard-saved를 지정하세요.")
        return "cancel"
    print("[client] 이전에 받던 파일이 있습니다.")
    try:
        answer = input("1. 이어받기  2. 받은 부분 삭제 후 종료  3. 취소 [기본값]: ").strip()
    except (EOFError, KeyboardInterrupt):
        return "cancel"
    return {"1": "resume", "2": "discard"}.get(answer, "cancel")


def run_client(out: pathlib.Path, temp: pathlib.Path, saved: SavedTransfer,
               args: argparse.Namespace) -> int:
    if out.exists():
        print(f"[client] 출력 파일이 이미 있습니다: {out} — 덮어쓰지 않고 종료합니다")
        return 3

    prior = None
    control = getattr(args, "control", None)
    if saved.exists():
        choice = saved_choice(args)
        if choice == "discard":
            saved.discard()
            print("[client] 이전에 받은 부분을 삭제했습니다. 새 전송은 시작하지 않았습니다.")
            return 0
        if choice == "cancel":
            print("[client] 받은 부분을 보존하고 종료합니다.")
            return SAVED_ACTION_REQUIRED
        if control is not None:
            publish("checking_partial")
        prior = saved.load(check_stop=control.check if control else None)
    elif args.resume_saved:
        print("[client] 이어받을 이전 파일이 없습니다.")
        return SAVED_ACTION_REQUIRED
    elif args.discard_saved:
        print("[client] 삭제할 이전 파일이 없습니다.")
        return 0

    args.log_dir.mkdir(parents=True, exist_ok=True)
    log = JsonlLog(args.log_dir / "client.jsonl", "client", "observation")
    log.write("CLIENT_START", file_id=args.file_id, output=str(out),
              retries=args.retries, timeout=args.timeout, recovery_mode=args.recovery_mode)
    verified_header = {}
    on_verified = verified_header.update if getattr(args, "confirm_receipt", False) else None
    try:
        status = transfer(out, temp, log, args, saved=saved, prior=prior, on_verified=on_verified)
    except TransferStopped:
        log.write("CLIENT_STOPPED", saved_bytes=saved_size(temp))
        raise
    except ProtocolError as exc:
        print(f"[client] 프로토콜 오류로 종료: {exc}")
        log.write("ERROR", code="PROTOCOL", message=str(exc))
        return 2
    except OSError as exc:
        print(f"[client] 전송 또는 파일 처리 오류로 종료: {exc}")
        log.write("ERROR", code="NETWORK", message=repr(exc))
        return 1
    if status == 0 and verified_header:
        if control is not None:
            publish("notifying_sender")
        delivery, attempts = confirm_delivery(args.host, args.port, args.file_id, verified_header, control=control)
        try:
            log.write("RECEIPT_RESULT", status=delivery, attempts=attempts)
        except OSError as exc:
            print(f"[client] 수신 확인 기록을 저장하지 못했습니다: {exc}", file=sys.stderr)
    return status


def record_run_result(folder: pathlib.Path, status: int) -> None:
    from demo import load_jsonl
    from observe_run import build_evidence

    client_events = load_jsonl(folder / "logs" / "client.jsonl")
    result = None
    if client_events or status == 130:
        names = {event["event"] for event in client_events}
        verified = status == 0 and "CLIENT_DONE" in names
        hash_match = True if "SHA256_OK" in names else False if "SHA256_MISMATCH" in names else None
        size_failed = any(event["event"] == "ERROR" and event.get("code") == "SIZE_MISMATCH"
                          for event in client_events)
        size_match = False if size_failed else True if hash_match is not None else None
        outcome = "success" if verified else "stopped" if status == 130 else "failed"
        result = {"status": outcome, "hash_match": hash_match,
                  "size_match": size_match}
    build_evidence(folder, "direct_transfer", result)
    evidence = load_jsonl(folder / "evidence.jsonl")
    summary = {"client_exit": status, "rule_diagnosis": rule_diagnosis(evidence),
               "receipt": receipt_status(evidence),
               **observation_summary(evidence)}
    (folder / "transfer-result.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main() -> int:
    force_utf8_stdout()
    ap = argparse.ArgumentParser(
        description="파일 수신 클라이언트 (연결이 끊기면 이어받기)")
    ap.add_argument("--host", default=LOOPBACK,
                    help=f"서버 IPv4 주소 (기본 {LOOPBACK}, 사설 주소에는 --lan 필요)")
    ap.add_argument("--lan", action="store_true", help="사설 LAN의 지정 서버에 연결")
    ap.add_argument("--confirm-receipt", action="store_true",
                    help="파일 검증과 저장을 마치면 보낸 PC에 수신 완료를 알림")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--file-id", required=True, help="요청할 파일 식별자(이름)")
    ap.add_argument("--output", type=pathlib.Path, required=True,
                    help="완료 시 저장할 출력 파일 경로")
    logs = ap.add_mutually_exclusive_group()
    logs.add_argument("--log-dir", type=pathlib.Path, default=pathlib.Path("logs"))
    logs.add_argument("--run-dir", type=pathlib.Path,
                      help="새 폴더에 클라이언트 로그, 관측 근거, 최종 결과를 함께 저장")
    ap.add_argument("--recovery-mode", choices=RECOVERY_MODES,
                    default="resume",
                    help="기본 복구 방식: resume=저장된 위치부터 이어받기"
                         "(기본), restart=처음부터 다시 받기")
    ap.add_argument("--strategy-source", choices=STRATEGY_SOURCES, default="fixed",
                    help="복구 전략 제안 방식: fixed=기본 복구 설정, mock=모의 응답, solar=실제 Solar")
    ap.add_argument("--retries", type=int, default=DEFAULT_RETRIES,
                    help=f"최초 접속 이후 재시도 횟수 (기본 {DEFAULT_RETRIES}, 총 {DEFAULT_RETRIES + 1}회)")
    ap.add_argument("--timeout", type=float, default=5.0,
                    help="수신 대기 시간 제한(초)")
    ap.add_argument("--retry-delay", type=float, default=0.5,
                    help="첫 재접속 전 대기(초). 이후 두 배씩 증가하며 기본 상한 4초.")
    saved_action = ap.add_mutually_exclusive_group()
    saved_action.add_argument("--resume-saved", action="store_true",
                              help="이전 실행에서 받은 파일을 검증한 뒤 이어받기")
    saved_action.add_argument("--discard-saved", action="store_true",
                              help="이전 실행에서 받은 부분만 삭제하고 종료")
    ap.add_argument("--solar-key-stdin", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--gui-control", action="store_true", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if args.gui_control and args.solar_key_stdin:
        ap.error("GUI 제어와 표준 입력 키는 동시에 사용할 수 없습니다")
    args.solar_key = sys.stdin.readline().strip() if args.solar_key_stdin else None

    if args.lan:
        if not is_lan_ipv4(args.host):
            ap.error("--lan에는 서버의 사설 IPv4 주소를 지정하세요")
    elif args.host != LOOPBACK:
        ap.error(f"기본 주소는 {LOOPBACK}입니다. 사설 LAN에서는 --lan을 지정하세요")
    if not 1 <= args.port <= 65535:
        ap.error("서버 포트는 1~65535여야 합니다")
    if args.retries < 0:
        ap.error("--retries 는 0 이상이어야 합니다")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        ap.error("--timeout 은 0보다 큰 유한한 값이어야 합니다")
    if not math.isfinite(args.retry_delay) or args.retry_delay < 0:
        ap.error("--retry-delay 는 0 이상인 유한한 값이어야 합니다")
    if args.run_dir is not None:
        args.run_dir = args.run_dir.resolve()
        try:
            args.run_dir.mkdir(parents=True, exist_ok=False)
        except OSError as exc:
            ap.error(f"새 기록 폴더를 만들 수 없습니다: {exc}")
        args.log_dir = args.run_dir / "logs"

    out = args.output.resolve()
    temp = out.with_name(out.name + ".part")
    saved = SavedTransfer(temp, args.host, args.port, args.file_id)
    args.control = RunControl() if args.gui_control else None
    try:
        if not out.parent.is_dir():
            if args.resume_saved or args.discard_saved:
                print("[client] 이전에 받은 파일이 없습니다.")
                return SAVED_ACTION_REQUIRED if args.resume_saved else 0
            out.parent.mkdir(parents=True, exist_ok=True)
        with output_lock(out):
            status = run_client(out, temp, saved, args)
    except SavedTransferError as exc:
        print(f"[client] {exc}")
        status = SAVED_ACTION_REQUIRED
    except OSError as exc:
        print(f"[client] 로컬 파일 처리 오류로 종료: {exc}")
        status = 1
    except (KeyboardInterrupt, TransferStopped):
        print("[client] 전송을 중지했습니다. 저장된 부분은 다음 실행에서 선택할 수 있습니다.")
        status = 130
    if args.run_dir is not None:
        try:
            record_run_result(args.run_dir, status)
        except OSError as exc:
            print(f"[client] 결과 기록을 저장하지 못했습니다: {exc}", file=sys.stderr)
    return status


if __name__ == "__main__":
    sys.exit(main())
