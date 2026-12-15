"""Measure the time from an observed failure until a transfer ends."""
from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager


STAGES = ("policy", "retry_delay", "resume_validation", "connect", "header", "body",
          "verification", "finalize", "overhead")
TIMING_FIELDS = ("success", "recovery_total_ms", "recovery_elapsed_ms", "transfer_total_ms", "stages_ms")


def timing_from_events(events: list[dict]) -> dict | None:
    for event in reversed(events):
        if event.get("event") == "RECOVERY_TIMING":
            return {key: event.get(key) for key in TIMING_FIELDS}
    return None


class RecoveryTiming:
    def __init__(self, clock: Callable[[], float] | None = None):
        self._clock = clock if clock is not None else time.perf_counter
        self._transfer_start = self._clock()
        self._recovery_start = None
        self._last = None
        self._stage = "overhead"
        self._seconds = dict.fromkeys(STAGES, 0.0)

    def start(self) -> None:
        if self._recovery_start is None:
            self._recovery_start = self._last = self._clock()

    def _record_until(self, now: float) -> None:
        if self._last is not None:
            self._seconds[self._stage] += now - self._last
            self._last = now

    def _switch(self, stage: str) -> None:
        if self._last is not None:
            self._record_until(self._clock())
        self._stage = stage

    @contextmanager
    def stage(self, name: str) -> Iterator[None]:
        if name not in self._seconds:
            raise ValueError(f"Unknown recovery timing stage: {name}")
        previous = self._stage
        self._switch(name)
        try:
            yield
        finally:
            self._switch(previous)

    def finish(self, success: bool) -> dict:
        end = self._clock()
        elapsed = stages = None
        if self._recovery_start is not None:
            self._record_until(end)
            elapsed = round((end - self._recovery_start) * 1000, 6)
            stages = {name: round(seconds * 1000, 6) for name, seconds in self._seconds.items()}
        return {"success": success,
                "recovery_total_ms": elapsed if success else None,
                "recovery_elapsed_ms": elapsed,
                "transfer_total_ms": round((end - self._transfer_start) * 1000, 6),
                "stages_ms": stages}
