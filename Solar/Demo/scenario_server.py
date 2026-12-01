"""Owned loopback fixture. Injection settings are kept out of planner input."""
import hashlib
import socket
import threading

from ftprotocol import recv_frame, send_frame

CASES = ("early_close", "server_restart", "stall", "corrupt_partial", "normal")


class ScenarioServer:
    def __init__(self, data, case):
        self.data, self.case = data, case
        self.file_id = "test.bin"
        self.digest = hashlib.sha256(data).hexdigest()
        self.stop = threading.Event()
        self.listener = self.bind(0)
        self.port = self.listener.getsockname()[1]
        self.connections = 0

    def bind(self, port):
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))
        listener.listen(4)
        listener.settimeout(.1)
        return listener

    def __enter__(self):
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()
        return self

    def run(self):
        while not self.stop.is_set():
            try:
                conn, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                with conn:
                    conn.settimeout(2)
                    request = recv_frame(conn)
                    offset = request["offset"]
                    if request.get("file_id") != self.file_id or type(offset) is not int or not 0 <= offset <= len(self.data):
                        continue
                    self.connections += 1
                    send_frame(conn, {"status": "ok", "file_id": self.file_id, "offset": offset,
                                      "size": len(self.data), "sha256": self.digest})
                    if self.connections == 1 and self.case != "normal":
                        end = max(offset, len(self.data) // 3)
                        conn.sendall(self.data[offset:end])
                        if self.case == "stall":
                            if not self.stop.wait(1.1):
                                conn.sendall(self.data[end:])
                        # Other fixtures close this connection after the prefix.
                    else:
                        conn.sendall(self.data[offset:])
            except (OSError, ValueError):
                pass
            if self.connections == 1 and self.case == "server_restart":
                self.listener.close()
                if self.stop.wait(2.2):
                    return
                self.listener = self.bind(self.port)

    def __exit__(self, *exc):
        self.stop.set()
        self.listener.close()
        self.thread.join(timeout=3)
