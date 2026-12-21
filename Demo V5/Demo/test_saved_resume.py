"""Restarting an interrupted client requires consent and verified saved bytes."""
from __future__ import annotations

import hashlib
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import ftclient
from demo import load_jsonl, wait_server_ready
from saved_transfer import SavedTransfer, SavedTransferError
from test_recovery_strategy import MemoryConnection


BASE = pathlib.Path(__file__).resolve().parent
HOST = "127.0.0.1"
FILE_ID = "payload.bin"
PORT = 9240
DATA = b"A saved file prefix must match the original before the transfer resumes."
CUT = 13


def paths(folder):
    out = folder / "received.bin"
    return out, out.with_suffix(".bin.part"), out.with_suffix(".bin.part.json")


def client_args(folder, port=PORT, *options):
    out, _, _ = paths(folder)
    return [str(BASE / "ftclient.py"), "--port", str(port), "--file-id", FILE_ID,
            "--output", str(out), "--log-dir", str(folder / "client-logs"),
            "--retries", "0", "--timeout", "15", *options]


def fake_connect(offsets, *, data=DATA, partial=False):
    def connect(_address, _timeout=None, **_kwargs):
        def respond(offset):
            offsets.append(offset)
            header = json.dumps({"status": "ok", "file_id": FILE_ID, "offset": offset,
                                 "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}).encode()
            body = data[:CUT] if partial else data[offset:]
            return len(header).to_bytes(4, "big") + header + body

        return MemoryConnection(respond, lambda: None)

    return Mock(side_effect=connect)


class SavedResumeCliTest(unittest.TestCase):
    def run_local(self, folder, *flags, connect=None, interactive_choice=None):
        if connect is None:
            connect = Mock(side_effect=AssertionError("unexpected connection attempt"))
        interactive = interactive_choice is not None
        with patch.object(sys, "argv", client_args(folder, PORT, *flags)), \
                patch.object(sys.stdin, "isatty", return_value=interactive), \
                patch("builtins.input", return_value=interactive_choice) as prompt, \
                patch("builtins.print"), patch.object(ftclient, "force_utf8_stdout"), \
                patch.object(ftclient.socket, "create_connection", connect):
            status = ftclient.main()
        if interactive:
            prompt.assert_called()
        return status

    def make_partial(self, folder):
        offsets = []
        status = self.run_local(folder, connect=fake_connect(offsets, partial=True))
        out, part, manifest = paths(folder)
        self.assertEqual((status, offsets, part.read_bytes()), (1, [0], DATA[:CUT]))
        self.assertFalse(out.exists())
        self.assertTrue(manifest.is_file())
        return out, part, manifest

    def test_interactive_cancel_preserves_partial_then_option_one_resumes(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = pathlib.Path(directory)
            out, part, manifest = self.make_partial(folder)
            existing = (part.read_bytes(), manifest.read_bytes())
            self.assertEqual(self.run_local(folder, interactive_choice=""), 4)
            self.assertEqual((part.read_bytes(), manifest.read_bytes()), existing)
            self.assertFalse(out.exists())

            offsets = []
            status = self.run_local(folder, interactive_choice="1", connect=fake_connect(offsets))
            self.assertEqual((status, offsets, out.read_bytes()), (0, [CUT], DATA))
            self.assertFalse(part.exists())
            self.assertFalse(manifest.exists())

    def test_discard_ends_without_starting_a_transfer(self):
        for interactive in (False, True):
            with self.subTest(interactive=interactive), tempfile.TemporaryDirectory() as directory:
                folder = pathlib.Path(directory)
                out, part, manifest = self.make_partial(folder)
                if interactive:
                    status = self.run_local(folder, interactive_choice="2")
                else:
                    status = self.run_local(folder, "--discard-saved")
                self.assertEqual(status, 0)
                self.assertFalse(any(path.exists() for path in (out, part, manifest)))

    def test_corrupt_prefix_and_legacy_partial_fail_before_connection(self):
        for legacy in (False, True):
            with self.subTest(legacy=legacy), tempfile.TemporaryDirectory() as directory:
                folder = pathlib.Path(directory)
                if legacy:
                    out, part, manifest = paths(folder)
                    part.write_bytes(DATA[:CUT])
                else:
                    out, part, manifest = self.make_partial(folder)
                    part.write_bytes(b"!" + DATA[1:CUT])  # Same length, damaged content.
                saved_bytes = part.read_bytes()
                saved_metadata = manifest.read_bytes() if manifest.exists() else None
                self.assertEqual(self.run_local(folder, "--resume-saved"), 4)
                self.assertFalse(out.exists())
                self.assertEqual(part.read_bytes(), saved_bytes)
                self.assertEqual(manifest.read_bytes() if manifest.exists() else None, saved_metadata)

    def test_changed_server_file_does_not_replace_or_truncate_saved_data(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = pathlib.Path(directory)
            out, part, manifest = self.make_partial(folder)
            # An abrupt exit may leave bytes beyond the verified checkpoint.
            with part.open("ab") as stream:
                stream.write(b"unverified tail")
            original = (part.read_bytes(), manifest.read_bytes())
            different_data = b"!" + DATA[1:]
            offsets = []
            status = self.run_local(folder, "--resume-saved",
                                    connect=fake_connect(offsets, data=different_data))
            self.assertEqual((status, offsets), (2, [CUT]))
            self.assertFalse(out.exists())
            self.assertEqual((part.read_bytes(), manifest.read_bytes()), original)


class SavedResumeLoopbackTest(unittest.TestCase):
    def test_force_kill_waits_for_permission_before_resuming(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = pathlib.Path(directory)
            input_file = folder / FILE_ID
            data = bytes(range(256)) * 2048
            input_file.write_bytes(data)
            out, part, manifest = paths(folder)
            server_logs = folder / "server-logs"
            server_stdout = folder / "server-stdout.txt"
            server_events = server_logs / "server.jsonl"
            with socket.socket() as reservation:
                reservation.bind((HOST, 0))
                port = reservation.getsockname()[1]
            cut = 96 * 1024
            server_cmd = [sys.executable, str(BASE / "ftserver.py"), "--port", str(port),
                          "--file", str(input_file), "--inject-at", str(cut),
                          "--stall-seconds", "12", "--log-dir", str(server_logs)]
            with server_stdout.open("wb") as output:
                server = subprocess.Popen(server_cmd, stdout=output, stderr=subprocess.STDOUT)
            try:
                wait_server_ready(server, server_stdout, timeout=5)
                command = [sys.executable, *client_args(folder, port)]
                client = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                try:
                    saved = SavedTransfer(part, HOST, port, FILE_ID)
                    deadline = time.monotonic() + 8
                    while time.monotonic() < deadline and client.poll() is None:
                        if (manifest.is_file() and part.is_file() and part.stat().st_size == cut
                                and load_jsonl(server_logs / "injection.jsonl")):
                            try:
                                _, checkpoint = saved.load()
                            except SavedTransferError:
                                pass  # The client may still be committing its first checkpoint.
                            else:
                                if checkpoint.size > 0:
                                    break
                        time.sleep(0.02)
                    else:
                        self.fail("client did not save a checkpoint before the test pause")
                    active = (part.read_bytes(), manifest.read_bytes())
                    busy = subprocess.run([*command, "--discard-saved"], stdin=subprocess.DEVNULL,
                                          capture_output=True, encoding="utf-8", timeout=5)
                    self.assertEqual(busy.returncode, 4, busy.stdout + busy.stderr)
                    self.assertEqual((part.read_bytes(), manifest.read_bytes()), active)
                    self.assertIsNone(client.poll())
                finally:
                    if client.poll() is None:
                        client.kill()
                    client.wait(timeout=5)

                original = (part.read_bytes(), manifest.read_bytes())
                self.assertFalse(out.exists())
                undecided = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True,
                                           encoding="utf-8", timeout=10)
                self.assertEqual(undecided.returncode, 4, undecided.stdout + undecided.stderr)
                self.assertFalse(out.exists())
                self.assertEqual((part.read_bytes(), manifest.read_bytes()), original)

                resumed = subprocess.run([*command, "--resume-saved"], stdin=subprocess.DEVNULL,
                                         capture_output=True, encoding="utf-8", timeout=10)
                self.assertEqual(resumed.returncode, 0, resumed.stdout + resumed.stderr)
                self.assertEqual(out.read_bytes(), data)
                self.assertFalse(part.exists())
                self.assertFalse(manifest.exists())
                events = load_jsonl(server_events)
                offsets = [e["offset"] for e in events if e["event"] == "REQUEST"]
                self.assertEqual(len([e for e in events if e["event"] == "ACCEPTED"]), 2)
                self.assertEqual(len(offsets), 2)
                self.assertEqual(offsets, [0, checkpoint.size])
            finally:
                if server.poll() is None:
                    server.terminate()
                server.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
