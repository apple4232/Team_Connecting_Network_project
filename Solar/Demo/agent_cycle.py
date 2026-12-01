"""Bounded observe/plan/execute/verify/feedback recovery loop."""
from __future__ import annotations

import argparse
import json
import math
import pathlib
import time

from ftclient import receive_attempt
from ftprotocol import JsonlLog, ProtocolError, sha256_file
from recovery import ReceiveCheckpoint, saved_size
from recovery_timing import RecoveryTiming
from solar_diag import call_solar, SOLAR_MODEL

ACTIONS = ("resume", "restart", "stop")
PROMPT = """You control a local TCP file recovery demo using only supplied observations.
Choose resume (reconnect at verified saved offset), restart (reconnect at zero), or stop.
Return action, wait_s (0..4), timeout_s (0.25..5), reason, evidence_ids.
If prefix_check is not ok/empty, do not resume. Stop if file identity changed or final validation failed.
On connection refusal you may increase waiting. On receive timeout you may adjust timeout.
Do not infer a network root cause from timeout alone. Read previous action outcomes before choosing.
When phase=final_feedback, choose stop and explain observed outcome and remaining uncertainty.
Final file success does not mean no earlier interruption occurred. Never claim your action caused success.
Read detection: it describes an observed symptom, not a proven root cause.
early_connection_close means EOF/reset before all expected bytes arrived; it is not final transfer failure.
If recovery_state.retryable is true, choose resume/restart instead of stop. A verified prefix permits resume.
Read transfer_status separately: success after an interruption is recovered success.
In final_feedback, stop only ends the control loop; it does not label the transfer as failed.
Cite existing event IDs for your decision. No commands or other actions are allowed."""
SCHEMA = {"type": "object", "additionalProperties": False, "properties": {
    "action": {"type": "string", "enum": list(ACTIONS)},
    "wait_s": {"type": "number"}, "timeout_s": {"type": "number"},
    "reason": {"type": "string"},
    "evidence_ids": {"type": "array", "items": {"type": "string"}}},
    "required": ["action", "wait_s", "timeout_s", "reason", "evidence_ids"]}


def validate_plan(plan, context):
    if not isinstance(plan, dict) or set(plan) != set(SCHEMA["required"]):
        raise ValueError("Invalid action fields")
    if plan["action"] not in ACTIONS:
        raise ValueError("Unknown action")
    for field, low, high in (("wait_s", 0, 4), ("timeout_s", .25, 5)):
        value = plan[field]
        if type(value) not in (int, float) or not math.isfinite(value) or not low <= value <= high:
            raise ValueError("Action setting outside allowed range")
    ids = plan["evidence_ids"]
    existing = {event["id"] for event in context["history"]}
    if (not isinstance(ids, list) or not ids or
            not all(isinstance(eid, str) and eid in existing for eid in ids)):
        raise ValueError("Missing or invented evidence IDs")
    if not isinstance(plan["reason"], str) or not 0 < len(plan["reason"]) <= 1000:
        raise ValueError("Invalid reason")
    if context["phase"] == "final_feedback" and plan["action"] != "stop":
        raise ValueError("Final feedback cannot execute another action")
    return dict(plan)


def fixed_plan(context):
    action = "resume" if context["prefix_check"] in ("ok", "empty") else "restart"
    wait = min(.5 * 2 ** max(0, context["round"] - 1), 4)
    if context["phase"] == "final_feedback":
        action, wait = "stop", 0
    return {"action": action, "wait_s": wait, "timeout_s": .5,
            "reason": "Verified observations determine the bounded recovery action.",
            "evidence_ids": [context["history"][-1]["id"]]}


def mock_plan(context):
    plan = fixed_plan(context)
    if context["phase"] != "final_feedback" and context.get("symptom") == "recv timeout":
        plan.update(timeout_s=2, reason="Mock: increase receive timeout; cause remains unconfirmed.")
    return plan


class SolarPlanner:
    def __init__(self, key):
        self.key = key

    def __call__(self, context):
        request = {"model": SOLAR_MODEL, "temperature": 0, "max_tokens": 600,
                   "messages": [{"role": "system", "content": PROMPT},
                                {"role": "user", "content": json.dumps(context, ensure_ascii=False)}],
                   "response_format": {"type": "json_schema", "json_schema": {
                       "name": "recovery_action", "strict": True, "schema": SCHEMA}}}
        return json.loads(call_solar(request, self.key, timeout=8)["content"])


def describe_failure(failure, meta, saved, timeout_s, attempt, log_path):
    expected = meta["size"] if meta else None
    incomplete = expected is not None and saved < expected
    if failure.phase == "connect":
        kind = "connection_attempt_failed"
    elif failure.phase == "body" and failure.reason in ("connection closed", "connection reset") and incomplete:
        kind = "early_connection_close"
    elif failure.phase == "body" and failure.reason == "recv timeout":
        kind = "receive_timeout"
    elif failure.phase == "body":
        kind = "receive_error"
    else:
        kind = "request_or_header_failure"
    stats = {}
    for line in log_path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row.get("event") == "BODY_RECEIVE_STATS" and row.get("attempt") == attempt:
            stats = {key: row.get(key) for key in ("max_stall_s", "body_elapsed_s", "bytes_received", "recv_count")}
    return {"kind": kind, "phase": failure.phase, "observed_error": failure.reason,
            "expected_bytes": expected, "saved_bytes": saved,
            "remaining_bytes": max(0, expected - saved) if expected is not None else None,
            "receive_timeout_s": timeout_s, "measurement_point": "client_application_socket",
            "timing": stats, "root_cause": "undetermined",
            "scope": "current_attempt", "final_transfer_failure": False}


def run_cycle(folder, port, file_id, planner, *, source, max_rounds=5, secret="",
              after_failure=None, on_event=None):
    folder = pathlib.Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    history = []

    def clean(value):
        if isinstance(value, dict):
            return {key: clean(item) for key, item in value.items()}
        if isinstance(value, list):
            return [clean(item) for item in value]
        if isinstance(value, str) and secret:
            return value.replace(secret, "[REDACTED]")
        return value

    def emit(kind, **fields):
        event = clean({"id": f"E{len(history) + 1:03}", "event": kind,
                       "elapsed_s": round(time.monotonic() - start, 4), **fields})
        history.append(event)
        with (folder / "cycle.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(event, ensure_ascii=False) + "\n")
        if on_event:
            on_event(event)
        return event

    start = time.monotonic()
    first_failure = None
    temp, output = folder / "received.bin.part", folder / "received.bin"
    log = JsonlLog(folder / "client.jsonl", "client", "observation")
    checkpoint, timing = ReceiveCheckpoint(), RecoveryTiming()
    meta, failure, status = None, None, "not_started"
    prefix_check, symptom = "empty", ""
    calls, applied, bytes_received = 0, 0, 0
    history_actions = []
    detection = None

    def request(phase, round_number):
        nonlocal calls
        context = {"phase": phase, "round": round_number,
                   "rounds_left": max_rounds - applied, "prefix_check": prefix_check,
                   "saved_bytes": saved_size(temp) if temp.exists() else checkpoint.size,
                   "expected_size": meta["size"] if meta else None,
                   "symptom": symptom, "history": list(history),
                   "detection": detection,
                   "transfer_status": status,
                   "recovery_state": {"retryable": phase == "recovery" and applied < max_rounds,
                                      "prefix_verified": prefix_check in ("ok", "empty"),
                                      "final_size_and_hash_verified": status == "success"},
                   "limits": {"wait_s": [0, 4], "timeout_s": [.25, 5], "max_rounds": max_rounds}}
        # Case names, fault-injection records and server internals are never supplied.
        emit("PLANNER_INPUT", phase=phase, round=round_number)
        (folder / f"request-{calls + 1:02}.json").write_text(
            json.dumps(clean(context), ensure_ascii=False, indent=2), encoding="utf-8")
        calls += 1
        try:
            proposed = planner(context)
            if phase != "final_feedback":
                emit("PLAN_PROPOSED", phase=phase, source=source, plan=proposed)
            plan = validate_plan(proposed, context)
            return plan, source
        except Exception as exc:
            # Persist a category only: HTTP error bodies may contain reflected secrets.
            emit("PLANNER_FAILURE", phase=phase, error_type=type(exc).__name__)
            return fixed_plan(context), "fallback"

    for attempt in range(max_rounds + 1):
        mode, offset, timeout_s = None, 0, .5
        if attempt:
            prefix_check = checkpoint.mismatch(temp, saved_size(temp)) or (
                "ok" if checkpoint.size else "empty")
            emit("PREFIX_CHECK", result=prefix_check, saved_bytes=saved_size(temp))
            plan, used_source = request("recovery", attempt)
            if plan["action"] == "stop":
                emit("ACTION_OVERRIDE", proposed="stop", applied="restart" if prefix_check not in ("ok", "empty") else "resume",
                     reason="Observed attempt failure is retryable; recovery budget remains")
                plan = fixed_plan({"phase": "recovery", "round": attempt,
                                   "prefix_check": prefix_check, "history": history})
                used_source = "fallback"
            if plan["action"] == "resume" and prefix_check not in ("ok", "empty"):
                emit("ACTION_OVERRIDE", proposed="resume", applied="restart",
                     reason="partial SHA-256/length validation failed")
                plan["action"] = "restart"
            applied += 1
            history_actions.append({"round": attempt, "source": used_source, **plan})
            emit("ACTION_APPLIED", round=attempt, source=used_source, plan=plan)
            time.sleep(plan["wait_s"])
            mode = plan["action"]
            if mode == "resume":
                mismatch = checkpoint.mismatch(temp, saved_size(temp))
                if mismatch:
                    emit("ACTION_OVERRIDE", proposed="resume", applied="restart",
                         reason="partial file changed after planning", validation=mismatch)
                    mode = "restart"
            offset = checkpoint.size if mode == "resume" else 0
            timeout_s = plan["timeout_s"]
        emit("ATTEMPT_STARTED", attempt=attempt + 1, offset=offset, timeout_s=timeout_s)
        args = argparse.Namespace(host="127.0.0.1", port=port, file_id=file_id,
                                  retries=max_rounds, timeout=timeout_s)
        before = checkpoint.size if mode != "restart" else 0
        try:
            meta, failure = receive_attempt(temp, log, args, checkpoint, None, meta,
                                            offset, attempt, mode, timing=timing)
        except (ProtocolError, OSError) as exc:
            emit("TERMINAL_ERROR", error_type=type(exc).__name__, detail=str(exc))
            status = "protocol_or_file_error"
            break
        delta = max(0, checkpoint.size - before)
        bytes_received += delta
        if failure is None:
            size_ok = saved_size(temp) == meta["size"]
            hash_ok = size_ok and sha256_file(temp) == meta["sha256"]
            emit("FINAL_VALIDATION", size_match=size_ok, hash_match=hash_ok,
                 bytes_received_this_attempt=delta)
            if size_ok and hash_ok:
                temp.replace(output)
                status = "success"
            else:
                status = "integrity_failure"
            break
        symptom = failure.reason if failure.phase == "body" else failure.phase
        detection = describe_failure(failure, meta, checkpoint.size, timeout_s, attempt, log.path)
        if first_failure is None:
            first_failure = time.monotonic()
        emit("ACTION_OUTCOME" if attempt else "FAILURE_DETECTED", attempt=attempt + 1,
             phase=failure.phase, symptom=symptom, bytes_received_this_attempt=delta,
             saved_bytes=checkpoint.size, completed=False, observed_error=failure.reason)
        emit("FAILURE_CLASSIFIED", detection=detection)
        if after_failure:
            after_failure(attempt, temp)
        status = "retry_limit" if attempt == max_rounds else "interrupted"
    emit("TRANSFER_RESULT", status=status, interruptions=sum(
        event["event"] in ("FAILURE_DETECTED", "ACTION_OUTCOME") for event in history))
    transfer_end = time.monotonic()
    final_review = None
    if first_failure is not None and source != "fixed":
        prefix_check = "ok" if status == "success" else prefix_check
        final_review, review_source = request("final_feedback", applied + 1)
        emit("FINAL_FEEDBACK", source=review_source, review=final_review)
    summary = {"status": status, "mode": source, "recovery_actions": applied,
               "fallback_actions": sum(action["source"] == "fallback" for action in history_actions),
               "solar_actions": sum(action["source"] == "solar" for action in history_actions),
               "planner_requests": calls, "real_api_requests": calls if source == "solar" else 0,
               "received_bytes_including_restarts": bytes_received,
               "elapsed_s": round(time.monotonic() - start, 4),
               "recovery_s": round(transfer_end - first_failure, 4) if first_failure else None,
               "actions": history_actions, "final_feedback": final_review,
               "history": history}
    (folder / "summary.json").write_text(json.dumps(clean(summary), ensure_ascii=False, indent=2), encoding="utf-8")
    return summary
