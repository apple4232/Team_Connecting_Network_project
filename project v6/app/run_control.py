"""Cancellation and progress messages for transfers launched by the desktop app."""
from __future__ import annotations

from contextlib import contextmanager
import json
import os
import socket
import sys
from threading import Event, Lock, Thread


MESSAGE_PREFIX = "@transfer "


class TransferStopped(Exception):
    """An explicit stop request from the person running the transfer."""


class RunControl:
    def __init__(self):
        self.stopping = Event()
        self._lock = Lock()
        self._connection = None
        Thread(target=self._watch, daemon=True).start()

    def _watch(self):
        try:
            # Read the pipe directly so interpreter shutdown does not wait for a
            # daemon holding Python's buffered stdin lock after a normal finish.
            while os.read(sys.stdin.fileno(), 4096):
                pass
        except (OSError, ValueError):
            pass
        self.stopping.set()
        with self._lock:
            if self._connection is not None:
                try:
                    self._connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def check(self):
        if self.stopping.is_set():
            raise TransferStopped

    def wait(self, seconds):
        if self.stopping.wait(seconds):
            raise TransferStopped

    @contextmanager
    def connection(self, conn):
        with self._lock:
            self.check()
            self._connection = conn
        try:
            yield
        finally:
            with self._lock:
                self._connection = None


def publish(stage, **fields):
    print(MESSAGE_PREFIX + json.dumps({"stage": stage, **fields}, ensure_ascii=False), flush=True)
