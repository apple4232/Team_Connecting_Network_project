#!/usr/bin/env python3
"""로컬 또는 지정한 사설 LAN 피어에 파일 하나를 전송하는 서버.

- 하나의 파일을 서빙하며 요청의 offset 위치부터 데이터를 스트리밍한다.
- 데모 옵션 --inject-at N: 첫 연결에서 파일 위치 N 바이트에 도달하면
  해당 연결을 한 번 끊거나 --stall-seconds 동안 본문 전송을 멈춘다.
- --close-at 또는 --stall-at을 반복하면 파일 위치별로 다른 장애를 지정한다.
- 관측 로그(server.jsonl)와 장애 주입 기록(injection.jsonl)을 분리해
  남긴다. 관측 로그에는 주입 의도를 남기지 않는다(injection.jsonl 은
  Solar 진단 채점용으로 팀이 별도 보관).
"""
from __future__ import annotations

import argparse
import math
import os
import pathlib
import select
import socket
import sys
import time
from contextlib import nullcontext

from ftprotocol import (
    CHUNK_SIZE,
    ConnectionClosed,
    JsonlLog,
    ProtocolError,
    is_lan_ipv4,
    now_iso,
    recv_frame,
    send_frame,
    sha256_stream,
)
from run_control import RunControl, TransferStopped, publish
from transfer_receipt import (RECEIPT_OPERATION, RECEIPT_TOKEN, REQUEST_RECEIPT,
                              ReceiptLedger, new_token, receipt_reply)

LOOPBACK = "127.0.0.1"
PROGRESS_INTERVAL = 1 << 20  # SEND_PROGRESS 로그 간격 (바이트)


def force_utf8_stdout() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace",
                               line_buffering=True)
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")


def send_error(conn: socket.socket, obs: JsonlLog, conn_id: int,
               code: str, message: str) -> None:
    obs.write("RESPONSE_ERROR", conn_id=conn_id, code=code, message=message)
    try:
        send_frame(conn, {"status": "error", "code": code, "message": message})
    except OSError:
        pass  # 오류 응답 전달 실패는 연결 종료로 처리된다


def file_stamp(stat: os.stat_result) -> tuple[int, int, int, int, int]:
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def handle_connection(conn: socket.socket, conn_id: int,
                      file_path: pathlib.Path, file_id: str,
                      size: int, digest: str, original_stamp: tuple,
                      faults: dict[int, float | None], used_faults: set[int],
                      obs: JsonlLog, inj: JsonlLog, request_timeout: float,
                      *, receipts: ReceiptLedger, control: RunControl | None = None,
                      show_progress: bool = False) -> None:
    conn.settimeout(request_timeout)
    try:
        req = recv_frame(conn)
    except (ConnectionClosed, ProtocolError, socket.timeout, OSError) as exc:
        obs.write("REQUEST_FAILED", conn_id=conn_id, error=repr(exc))
        return

    if req.get("operation") == RECEIPT_OPERATION:
        receipt, first = receipts.confirm(req)
        if receipt is None:
            send_error(conn, obs, conn_id, "RECEIPT_REJECTED", "no matching completed transfer")
            return
        if first:
            obs.write("RECEIPT_CONFIRMED", conn_id=conn_id, transfer_conn_id=receipt.connection,
                      size=receipt.size)
            if show_progress and receipts.latest_transfer == receipt.connection:
                publish("receipt_confirmed", saved=receipt.size, total=receipt.size)
        try:
            send_frame(conn, receipt_reply(req[RECEIPT_TOKEN]))
        except OSError:
            # The receiver already verified the data. It may retry this acknowledgement.
            obs.write("RECEIPT_REPLY_LOST", conn_id=conn_id, transfer_conn_id=receipt.connection)
        return
    if "operation" in req:
        send_error(conn, obs, conn_id, "UNKNOWN_OPERATION", "unknown transfer operation")
        return

    req_id = req.get("file_id")
    offset = req.get("offset")
    if req_id != file_id:
        send_error(conn, obs, conn_id, "FILE_NOT_FOUND",
                   f"unknown file_id: {req_id!r} (serving {file_id!r})")
        return
    if not isinstance(offset, int) or isinstance(offset, bool) \
            or offset < 0 or offset > size:
        send_error(conn, obs, conn_id, "INVALID_OFFSET",
                   f"offset {offset!r} not in [0, {size}]")
        return

    obs.write("REQUEST", conn_id=conn_id, file_id=file_id, offset=offset)
    try:
        fh = file_path.open("rb", buffering=0)
    except OSError:
        send_error(conn, obs, conn_id, "SOURCE_UNAVAILABLE", "server source is unavailable")
        return

    pos = offset
    sent_conn = 0
    last_progress = pos
    token = new_token() if req.get(REQUEST_RECEIPT) is True else None
    pending = iter(at for at in faults if at > offset and at not in used_faults)
    inject_at = next(pending, None)
    try:
        with fh:
            if file_stamp(os.fstat(fh.fileno())) != original_stamp:
                send_error(conn, obs, conn_id, "SOURCE_CHANGED", "server source has changed")
                return
            header = {"status": "ok", "file_id": file_id, "offset": offset,
                      "size": size, "sha256": digest}
            if token is not None:
                header[RECEIPT_TOKEN] = token
            send_frame(conn, header)
            receipts.latest_transfer = conn_id
            obs.write("SEND_START", conn_id=conn_id, offset=offset, remaining=size - offset)
            last_update = time.monotonic()
            if show_progress:
                publish("sending", saved=pos, total=size, attempt=conn_id)
            fh.seek(offset)
            while pos < size:
                if control is not None:
                    control.check()
                boundary = inject_at if inject_at is not None else size
                read_limit = min(CHUNK_SIZE, boundary - pos)
                chunk = fh.read(read_limit)
                if not chunk:  # 서빙 중 파일이 줄어든 경우
                    obs.write("FILE_TRUNCATED", conn_id=conn_id, file_pos=pos)
                    break
                conn.sendall(chunk)
                pos += len(chunk)
                sent_conn += len(chunk)
                if show_progress:
                    now = time.monotonic()
                    if pos == size or now - last_update >= 0.15:
                        publish("sending", saved=pos, total=size, attempt=conn_id)
                        last_update = now
                if pos - last_progress >= PROGRESS_INTERVAL or pos == size:
                    obs.write("SEND_PROGRESS", conn_id=conn_id,
                              file_pos=pos, bytes_sent=sent_conn)
                    last_progress = pos
                if inject_at is not None and pos == inject_at:
                    stall_seconds = faults[inject_at]
                    used_faults.add(inject_at)
                    if stall_seconds is not None:
                        inj.write("STALL", conn_id=conn_id, file_pos=pos,
                                  stall_seconds=stall_seconds)
                        if last_progress != pos:
                            obs.write("SEND_PROGRESS", conn_id=conn_id,
                                      file_pos=pos, bytes_sent=sent_conn)
                        # 요청이 끝난 연결에서 읽을 이벤트는 클라이언트 종료다.
                        if select.select([conn], [], [], stall_seconds)[0]:
                            obs.write("CONNECTION_CLOSED", conn_id=conn_id,
                                      by="client", file_pos=pos, bytes_sent=sent_conn)
                            return
                        inject_at = next(pending, None)
                        continue
                    inj.write("INJECT", conn_id=conn_id, inject_at=inject_at,
                              file_pos=pos, file_id=file_id, file_size=size,
                              note="cut this connection once at inject_at")
                    obs.write("CONNECTION_CLOSED", conn_id=conn_id,
                              by="server", file_pos=pos, bytes_sent=sent_conn)
                    return  # finally 에서 close
    except OSError as exc:  # 클라이언트가 먼저 연결을 끊은 경우
        obs.write("CONNECTION_CLOSED", conn_id=conn_id, by="client",
                  file_pos=pos, bytes_sent=sent_conn, error=repr(exc))
        return
    obs.write("CONNECTION_CLOSED", conn_id=conn_id, by="server",
              file_pos=pos, bytes_sent=sent_conn)
    if pos == size:
        if token is not None:
            receipts.expect(token, connection=conn_id, file_id=file_id, size=size, sha256=digest)
            obs.write("RECEIPT_PENDING", conn_id=conn_id, size=size)
        if show_progress:
            publish("awaiting_receipt" if token is not None else "sent", saved=pos, total=size)


def main(*, stop_on_stdin_eof: bool = False) -> int:
    force_utf8_stdout()
    ap = argparse.ArgumentParser(description="파일 한 개를 제공하는 TCP 서버")
    ap.add_argument("--host", default=LOOPBACK,
                    help=f"이 PC의 IPv4 주소 (기본 {LOOPBACK})")
    ap.add_argument("--lan-peer", help="LAN 모드에서 수신을 허용할 상대 PC의 사설 IPv4 주소")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--file", type=pathlib.Path, required=True,
                    help="서빙할 파일 경로")
    ap.add_argument("--inject-at", type=int, default=None, metavar="N",
                    help="첫 연결에서 한 번 장애를 주입할 파일 바이트 위치")
    ap.add_argument("--stall-seconds", type=float,
                    help="연결을 열어 둔 채 본문 송신을 멈출 시간(초), --inject-at 필요")
    ap.add_argument("--close-at", action="append", type=int, default=[], metavar="BYTE",
                    help="지정한 위치에서 연결 종료 (여러 번 지정 가능)")
    ap.add_argument("--stall-at", action="append", default=[], metavar="BYTE:SECONDS",
                    help="지정한 위치와 시간만큼 송신 중단 (여러 번 지정 가능)")
    ap.add_argument("--log-dir", type=pathlib.Path, default=pathlib.Path("logs"))
    ap.add_argument("--request-timeout", type=float, default=10.0,
                    help="요청 헤더 수신 대기 시간(초)")
    ap.add_argument("--gui-control", action="store_true", help=argparse.SUPPRESS)
    args = ap.parse_args()

    if args.lan_peer is not None:
        if not is_lan_ipv4(args.host) or not is_lan_ipv4(args.lan_peer) or args.host == args.lan_peer:
            ap.error("서버와 수신 PC의 서로 다른 사설 IPv4 주소를 지정하세요")
    elif args.host != LOOPBACK:
        ap.error(f"기본 주소는 {LOOPBACK}입니다. LAN에서는 --lan-peer를 지정하세요")
    if not 0 <= args.port <= 65535:
        ap.error("포트는 0~65535여야 합니다")
    if not math.isfinite(args.request_timeout) or args.request_timeout <= 0:
        ap.error("--request-timeout은 양수여야 합니다")
    if args.stall_seconds is not None and (
            args.inject_at is None or not 0 < args.stall_seconds <= 60):
        ap.error("--stall-seconds 는 0초 초과 60초 이하이며 --inject-at 이 필요합니다")

    file_path = args.file.resolve()
    if not file_path.is_file():
        print(f"[server] file not found: {file_path}", file=sys.stderr)
        return 2
    control = RunControl() if stop_on_stdin_eof or args.gui_control else None
    try:
        with file_path.open("rb") as source:
            # Windows may report different timestamps for a path and an open handle.
            original_stamp = file_stamp(os.fstat(source.fileno()))
            size = original_stamp[2]
            if args.gui_control:
                publish("preparing_file", total=size)
            digest = sha256_stream(source, check_stop=control.check if control else None)
            if file_stamp(os.fstat(source.fileno())) != original_stamp:
                ap.error("해시를 계산하는 동안 원본이 변경됐습니다")
    except TransferStopped:
        return 130
    file_id = file_path.name

    plan = [(offset, None) for offset in args.close_at]
    if args.inject_at is not None:
        plan.append((args.inject_at, args.stall_seconds))
    for spec in args.stall_at:
        try:
            offset, seconds = spec.split(":", 1)
            delay = float(seconds)
            if not 0 < delay <= 60:
                raise ValueError
            plan.append((int(offset), delay))
        except ValueError:
            ap.error("--stall-at은 바이트:초 형식이며 0초 초과 60초 이하여야 합니다")
    if any(not 0 < offset < size for offset, _ in plan):
        ap.error(f"장애 위치는 0보다 크고 파일 크기({size}바이트)보다 작아야 합니다")
    if len({offset for offset, _ in plan}) != len(plan):
        ap.error("각 장애에 서로 다른 바이트 위치를 지정하세요")
    faults = dict(sorted(plan, key=lambda item: item[0]))

    log_dir = args.log_dir
    log_dir.mkdir(parents=True, exist_ok=True)
    obs = JsonlLog(log_dir / "server.jsonl", "server", "observation")
    inj = JsonlLog(log_dir / "injection.jsonl", "server", "injection")

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if args.lan_peer is not None and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    else:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((args.host, args.port))
    srv.listen(8)
    port = srv.getsockname()[1]
    if control is not None:
        srv.settimeout(0.25)

    used_faults = set()
    receipts = ReceiptLedger()
    conn_id = 0
    obs.write("SERVER_START", file=str(file_path), file_id=file_id,
              size=size, sha256=digest, port=port, pid=os.getpid())
    print(f"[server] listening on {args.host}:{port} "
          f"file_id={file_id} size={size} sha256={digest}", flush=True)
    if args.gui_control:
        publish("listening", total=size)
    if faults:
        # 주입 설정·기록은 관측 로그가 아닌 injection.jsonl 에만 남긴다.
        inj.path.touch()
        for offset, delay in faults.items():
            action = "cut" if delay is None else f"stall for {delay}s"
            print(f"[server] fault injection armed: {action} at byte {offset} (once)", flush=True)

    try:
        while control is None or not control.stopping.is_set():
            try:
                conn, addr = srv.accept()
            except socket.timeout:
                continue
            if args.lan_peer is not None and addr[0] != args.lan_peer:
                conn.close()
                continue
            conn_id += 1
            obs.write("ACCEPTED", conn_id=conn_id, peer=f"{addr[0]}:{addr[1]}")
            try:
                with (control.connection(conn) if control else nullcontext()):
                    handle_connection(conn, conn_id, file_path, file_id, size,
                                      digest, original_stamp, faults, used_faults,
                                      obs, inj, args.request_timeout,
                                      receipts=receipts, control=control, show_progress=args.gui_control)
            except TransferStopped:
                break
            except Exception as exc:  # 연결 단위 오류는 서버 전체를 죽이지 않는다
                obs.write("HANDLER_ERROR", conn_id=conn_id, error=repr(exc))
            finally:
                try:
                    conn.close()
                except OSError:
                    pass
    except KeyboardInterrupt:
        pass
    finally:
        srv.close()
        obs.write("SERVER_STOP")
        print("[server] stopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
