"""Keep a verified prefix available for an explicitly approved later run."""
from __future__ import annotations

import errno
import json
import os
import pathlib
from contextlib import contextmanager

from ftprotocol import CHUNK_SIZE
from recovery import ReceiveCheckpoint


class SavedTransferError(Exception):
    """Stored transfer data cannot be used safely."""


def is_sha256(value: object) -> bool:
    return (isinstance(value, str) and len(value) == 64
            and all(char in "0123456789abcdef" for char in value))


class SavedTransfer:
    def __init__(self, temp: pathlib.Path, host: str, port: int, file_id: str):
        self.temp = temp
        self.path = temp.with_name(temp.name + ".json")
        self.staging = self.path.with_name(self.path.name + ".tmp")
        self.target = {"host": host, "port": port, "file_id": file_id}

    def exists(self) -> bool:
        return any(os.path.lexists(path) for path in (self.temp, self.path, self.staging))

    def load(self, *, check_stop=None) -> tuple[dict, ReceiveCheckpoint]:
        if any(path.is_symlink() or not path.is_file() for path in (self.path, self.temp)):
            raise SavedTransferError("받은 파일 조각과 이어받기 기록이 모두 필요합니다.")
        try:
            stored = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError, RecursionError) as exc:
            raise SavedTransferError("이어받기 기록을 읽을 수 없습니다.") from exc
        if not isinstance(stored, dict) or type(stored.get("version")) is not int or stored["version"] != 1:
            raise SavedTransferError("이어받기 기록의 형식이 올바르지 않습니다.")
        if stored.get("target") != self.target:
            raise SavedTransferError("저장된 서버 주소, 포트 또는 파일 이름이 요청과 다릅니다.")

        size, prefix_size = stored.get("size"), stored.get("prefix_size")
        digest, prefix_digest = stored.get("sha256"), stored.get("prefix_sha256")
        if (type(size) is not int or type(prefix_size) is not int or not 0 <= prefix_size <= size
                or not is_sha256(digest) or not is_sha256(prefix_digest)):
            raise SavedTransferError("이어받기 기록에 저장된 크기 또는 SHA-256이 올바르지 않습니다.")
        if prefix_size == size and prefix_digest != digest:
            raise SavedTransferError("저장된 파일 전체의 SHA-256이 원본 기록과 다릅니다.")

        checkpoint = ReceiveCheckpoint()
        try:
            with self.temp.open("rb") as partial_file:
                while checkpoint.size < prefix_size:
                    if check_stop is not None:
                        check_stop()
                    chunk = partial_file.read(min(CHUNK_SIZE, prefix_size - checkpoint.size))
                    if not chunk:
                        raise SavedTransferError("파일 조각이 저장된 길이보다 짧습니다.")
                    checkpoint.record(chunk)
        except OSError as exc:
            raise SavedTransferError("파일 조각을 읽을 수 없습니다.") from exc
        if checkpoint.digest.hexdigest() != prefix_digest:
            raise SavedTransferError("파일 조각의 SHA-256이 저장된 기록과 다릅니다.")

        return {"size": size, "sha256": digest}, checkpoint

    def save(self, meta: dict, checkpoint: ReceiveCheckpoint) -> None:
        stored = {"version": 1, "target": self.target,
                  "size": meta["size"], "sha256": meta["sha256"],
                  "prefix_size": checkpoint.size, "prefix_sha256": checkpoint.digest.hexdigest()}
        self.staging.unlink(missing_ok=True)
        try:
            with self.staging.open("x", encoding="utf-8") as stream:
                json.dump(stored, stream, ensure_ascii=False)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(self.staging, self.path)
        finally:
            self.staging.unlink(missing_ok=True)

    def clear(self) -> None:
        self.path.unlink(missing_ok=True)
        self.staging.unlink(missing_ok=True)

    def discard(self) -> None:
        self.temp.unlink(missing_ok=True)
        self.clear()


@contextmanager
def output_lock(out: pathlib.Path):
    """Serialize read, resume, discard and publication for this output path."""
    lock_path = out.with_name(out.name + ".part.lock")
    # The empty lock file stays at the same path. Its OS lock is released on close or exit.
    if lock_path.is_symlink():
        raise SavedTransferError("파일 전송 잠금 경로를 사용할 수 없습니다.")
    with lock_path.open("a+b") as lock_file:
        try:
            if os.name == "nt":
                import msvcrt

                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                raise SavedTransferError("다른 전송에서 같은 출력 파일을 사용 중입니다.") from exc
            raise
        yield
