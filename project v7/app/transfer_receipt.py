"""Confirm that the other end verified and saved a completed file."""
from __future__ import annotations

from collections import OrderedDict
from contextlib import nullcontext
from dataclasses import dataclass
import re
import secrets
import socket
import time

from ftprotocol import ConnectionClosed, ProtocolError, recv_frame, send_frame
from run_control import TransferStopped


REQUEST_RECEIPT = "request_receipt"
RECEIPT_TOKEN = "receipt_token"
RECEIPT_OPERATION = "verified_receipt"
TOKEN_FORMAT = re.compile(r"[a-zA-Z0-9_-]{32}")
MAX_RECEIPTS = 64
RECEIPT_ATTEMPTS = 3
RECEIPT_TIMEOUT = 1.5
RECEIPT_RETRY_DELAY = 0.4


@dataclass
class PendingReceipt:
    connection: int
    file_id: str
    size: int
    sha256: str
    confirmed: bool = False


def new_token():
    return secrets.token_urlsafe(24)


def valid_token(token):
    return isinstance(token, str) and TOKEN_FORMAT.fullmatch(token) is not None


def receipt_reply(token):
    return {"status": "ok", "operation": RECEIPT_OPERATION, RECEIPT_TOKEN: token}


def receipt_status(events):
    for event in reversed(events):
        if event["event"] == "RECEIPT_RESULT":
            return {"status": event["status"], "attempts": event["attempts"]}
    return {"status": "not_attempted", "attempts": 0}


class ReceiptLedger:
    """Keep recently completed sends so a lost reply can be retried idempotently."""

    def __init__(self):
        self.latest_transfer = None
        self.pending = OrderedDict()

    def expect(self, token, *, connection, file_id, size, sha256):
        self.pending[token] = PendingReceipt(connection, file_id, size, sha256)
        if len(self.pending) > MAX_RECEIPTS:
            self.pending.popitem(last=False)

    def confirm(self, request):
        token = request.get(RECEIPT_TOKEN)
        pending = self.pending.get(token) if valid_token(token) else None
        if (pending is None or request.get("file_id") != pending.file_id
                or type(request.get("size")) is not int or request["size"] != pending.size
                or request.get("sha256") != pending.sha256):
            return None, False
        first = not pending.confirmed
        pending.confirmed = True
        return pending, first


def confirm_delivery(host, port, file_id, header, *, control=None):
    """Notify the sender after local publication. Failure leaves the local outcome intact."""
    token = header.get(RECEIPT_TOKEN)
    if token is None:
        return "unsupported", 0
    if not valid_token(token):
        return "unconfirmed", 0

    request = {"operation": RECEIPT_OPERATION, RECEIPT_TOKEN: token,
               "file_id": file_id, "size": header["size"], "sha256": header["sha256"]}
    tries = 0
    try:
        for attempt in range(1, RECEIPT_ATTEMPTS + 1):
            if control is not None:
                control.check()
            tries = attempt
            try:
                with socket.create_connection((host, port), timeout=RECEIPT_TIMEOUT) as conn:
                    with (control.connection(conn) if control else nullcontext()):
                        send_frame(conn, request)
                        reply = recv_frame(conn)
            except (OSError, ConnectionClosed, ProtocolError):
                if attempt < RECEIPT_ATTEMPTS:
                    if control is None:
                        time.sleep(RECEIPT_RETRY_DELAY)
                    else:
                        control.wait(RECEIPT_RETRY_DELAY)
                continue
            return ("confirmed" if reply == receipt_reply(token) else "unconfirmed"), tries
    except (KeyboardInterrupt, TransferStopped):
        pass
    return "unconfirmed", tries
