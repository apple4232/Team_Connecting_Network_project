"""Fault offsets shared by the comparison and observation tools."""

MULTIPLE_FAILURE_CASES = {
    "repeated_close": "전송 중 연결 종료 2회",
    "close_then_timeout": "연결 종료 후 수신 타임아웃",
}


def multiple_body_faults(case: str, size: int) -> tuple[tuple[int, str], ...]:
    if case not in MULTIPLE_FAILURE_CASES:
        return ()
    second = "close" if case == "repeated_close" else "stall"
    return ((size // 3, "close"), (2 * size // 3, second))
