"""다운로드 재시도와 임시 파일의 재개 위치를 관리한다."""
from __future__ import annotations

import hashlib
import pathlib
import time
from collections.abc import Callable

from ftprotocol import JsonlLog, sha256_file
from monitor import TransferFailure, record_failure
from recovery_policy import (
    RETRY_LIMIT_PREFIX,
    RETRY_WAIT_PREFIX,
    RecoveryContext,
    StrategyAdvisor,
    choose_advised_mode,
    choose_retry_mode,
)
from recovery_timing import RecoveryTiming
from run_control import RunControl, publish


ReceiveAttempt = Callable[
    [dict | None, int, int, str | None], tuple[dict | None, TransferFailure | None]
]
MAX_BACKOFF_S = 4.0
SAVED_RESUME = "saved_resume"


class ReceiveCheckpoint:
    """실제로 받은 데이터와 재검증한 이전 저장 부분의 크기·해시를 추적한다."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.size = 0
        self.digest = hashlib.sha256()

    def record(self, chunk: bytes) -> None:
        self.digest.update(chunk)
        self.size += len(chunk)

    def mismatch(self, temp: pathlib.Path, size: int, *, check_stop=None) -> str | None:
        if size != self.size:
            return "size_mismatch"
        if size:
            try:
                digest = sha256_file(temp, check_stop=check_stop)
            except FileNotFoundError:
                return "size_mismatch"
            if digest != self.digest.hexdigest():
                return "sha256_mismatch"
        return None


def saved_size(temp: pathlib.Path) -> int:
    try:
        return temp.stat().st_size
    except FileNotFoundError:
        return 0


def format_byte_count(size: int) -> str:
    for unit, scale in (("TiB", 1 << 40), ("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)):
        if size >= scale:
            whole, tenths = divmod((size * 10 + scale // 2) // scale, 10)
            amount = f"{whole:,}.{tenths}" if tenths else f"{whole:,}"
            return f"{amount} {unit}"
    return f"{size:,}바이트"


def reset_for_restart(temp: pathlib.Path, log: JsonlLog, mode: str | None) -> None:
    """클라이언트가 서버의 파일 식별값을 확인한 뒤 호출한다."""
    if mode == "restart" and temp.exists():
        discarded = temp.stat().st_size
        temp.unlink()
        log.write("RESTART_RESET", discarded_bytes=discarded, recovery_mode=mode)


def receive_with_recovery(temp: pathlib.Path, log: JsonlLog, receive_attempt: ReceiveAttempt,
                          *, recovery_mode: str, retries: int, retry_delay: float,
                          checkpoint: ReceiveCheckpoint,
                          initial_meta: dict | None = None,
                          strategy_source: str = "fixed",
                          advisor: StrategyAdvisor | None = None,
                          timing: RecoveryTiming | None = None,
                          control: RunControl | None = None) -> dict | None:
    """한 번의 수신을 반복해 완료 헤더를 돌려준다. 재시도 소진 시 None을 반환한다."""
    if timing is None:
        timing = RecoveryTiming()
    meta = initial_meta
    saved_resume_pending = initial_meta is not None
    mode = None
    attempt = 0
    expected_saved = None
    advisor_used = False
    delay = retry_delay
    delay_limit = max(retry_delay, MAX_BACKOFF_S)
    max_attempts = retries + 1
    while True:
        if control is not None:
            control.check()
        offset = 0
        if saved_resume_pending:
            offset = checkpoint.size
        elif mode == "resume":
            with timing.stage("resume_validation"):
                saved = saved_size(temp)
                mismatch = checkpoint.mismatch(temp, saved, check_stop=control.check if control else None)
            if mismatch:
                reason = ("임시 파일 길이 변경" if mismatch == "size_mismatch"
                          else "임시 파일 SHA-256 불일치")
                log.write("RECOVERY_OVERRIDE", attempt=attempt, strategy="restart",
                          reason=reason, validation=mismatch, saved_bytes=saved,
                          expected_saved_bytes=checkpoint.size)
                mode = "restart"
            elif saved:
                offset = saved
                log.write("RESUME_PREFIX_VERIFIED", attempt=attempt, saved_bytes=offset)
        meta, failure = receive_attempt(meta, offset, attempt,
                                        SAVED_RESUME if saved_resume_pending else mode)
        if control is not None:
            control.check()
        if failure is None:
            return meta
        timing.start()
        if failure.phase == "body":
            saved_resume_pending = False

        saved = saved_size(temp)
        expected_size = meta["size"] if meta is not None else None
        record_failure(log, failure, attempt=attempt, saved_bytes=saved,
                       expected_size=expected_size)
        with timing.stage("policy"):
            # 접속·요청·헤더 단계의 실패는 이미 정한 복구 방식을 바꾸지 않는다.
            if saved_resume_pending:
                fallback = "resume"
            else:
                fallback = mode if failure.phase != "body" and mode is not None else recovery_mode
            mode = choose_retry_mode(fallback, retries_left=retries - attempt)
            if mode is None:
                print(f"{RETRY_LIMIT_PREFIX} (총 {max_attempts}회 시도): {failure.reason}", flush=True)
                log.write("GAVE_UP", phase=failure.phase, reason=failure.reason, saved_bytes=saved)
                return None
            if advisor is not None:
                if failure.expected_saved_bytes is not None:
                    expected_saved = failure.expected_saved_bytes
                context = RecoveryContext(
                    symptom=failure.reason if failure.phase == "body" else failure.phase,
                    saved_bytes=saved, expected_saved_bytes=expected_saved,
                    expected_size=expected_size,
                    retries_left=retries - attempt,
                )
                # 저장본 재사용을 판단할 근거가 생겼을 때 한 번 제안받는다.
                ask = (not advisor_used and failure.phase == "body"
                       and (saved > 0 or context.partial_size_changed))
                advisor_used = advisor_used or ask
                decision = choose_advised_mode(context, mode, strategy_source, advisor if ask else None)
                mode = decision.strategy
                log.write("RECOVERY_DECISION", attempt=attempt + 1, strategy=mode,
                          source=decision.source, reason=decision.reason, saved_bytes=saved,
                          expected_saved_bytes=expected_saved, retries_left=context.retries_left)
        saved_display = f"{format_byte_count(saved)} 저장" if saved else "받은 데이터 없음"
        if expected_size and saved <= expected_size:
            rounded = (saved * 1000 + expected_size // 2) // expected_size
            percent, tenth = divmod(rounded, 10)
            saved_display = f"{format_byte_count(expected_size)} 중 {percent}.{tenth}% 저장"
        wait_display = f"{delay:g}초 뒤" if delay else "즉시"
        attempt_number = attempt + 2
        log.write("RETRY_SCHEDULED", attempt=attempt + 1, delay_s=delay,
                  phase=failure.phase, strategy=mode, attempt_number=attempt_number,
                  max_attempts=max_attempts, saved_bytes=saved, expected_size=expected_size)
        print(f"{RETRY_WAIT_PREFIX}{saved_display} · {wait_display} {attempt_number}/{max_attempts} 시도",
              flush=True)
        with timing.stage("retry_delay"):
            if control is None:
                time.sleep(delay)
            else:
                publish("reconnecting", attempt=attempt_number, saved=saved,
                        total=expected_size, delay=delay)
                control.wait(delay)
        delay = min(delay * 2, delay_limit)
        attempt += 1
