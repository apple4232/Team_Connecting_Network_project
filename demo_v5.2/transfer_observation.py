"""Evidence-based transfer observations, independent of the experiment case."""
from __future__ import annotations

DEFAULT_DELAY_THRESHOLD_S = 0.5


def _events(rows: list[dict], event: str) -> list[dict]:
    return [row for row in rows if row.get("event") == event]


def _max_field(rows: list[dict], field: str) -> float | None:
    return max((row[field] for row in rows if row.get(field) is not None), default=None)


def _elapsed(start: list[dict], end: list[dict]) -> float | None:
    if start and end and "mono" in start[0] and "mono" in end[-1]:
        return round(max(0.0, end[-1]["mono"] - start[0]["mono"]), 6)
    return None


def _retransmissions(packet_summary: dict | None, capture_status: str,
                     connections: list[dict], body: list[dict]) -> tuple[dict, list[dict]]:
    observation = {
        "status": capture_status, "server_payload_count": None,
        "recovery_indication_count": None, "tcp_streams": [],
    }
    if not packet_summary or not packet_summary.get("available"):
        return observation, []

    body_attempts = {row["attempt"] for row in body}
    body_connections = [row for row in connections if row["attempt"] in body_attempts]
    streams = []
    for connection in body_connections:
        matches = [stream for stream in packet_summary["streams"]
                   if connection.get("local_port") in stream.get("client_ports", ())
                   and stream.get("syn") and stream.get("syn_ack")
                   and stream.get("server_payload_packets", 0) > 0]
        if len(matches) == 1 and matches[0] not in streams:
            streams.append(matches[0])
    if not streams:
        observation["status"] = "unmatched"
        return observation, []

    stream_ids = [stream["tcp_stream"] for stream in streams]
    observation.update(
        status="observed" if len(streams) == len(body_attempts) else "partial",
        server_payload_count=sum(stream["server_payload_retransmissions"] for stream in streams),
        recovery_indication_count=sum(stream["server_payload_recovery_indications"]
                                      for stream in streams),
        tcp_streams=stream_ids,
    )
    evidence = [row for row in packet_summary.get("evidence", ())
                if row.get("tcp_stream") in stream_ids
                and (row.get("server_payload_retransmission")
                     or row.get("server_payload_recovery_indication"))]
    return observation, evidence


def summarize_transfer(evidence: list[dict], packet_summary: dict | None, *,
                       capture_status: str,
                       delay_threshold_s: float = DEFAULT_DELAY_THRESHOLD_S) -> tuple[dict, dict]:
    """Report client monotonic timings and classify the path to the final outcome."""
    client = [row for row in evidence if row.get("source") == "client_app"]
    if all("mono" in row for row in client):
        client.sort(key=lambda row: row["mono"])
    body = _events(client, "BODY_RECEIVE_STATS")
    attempts = _events(client, "CONNECT_ATTEMPT")
    connections = _events(client, "CONNECTED")
    retries = [row for row in attempts if row["attempt"] > 0]
    finished = [row for row in client if row.get("event") in
                {"CLIENT_DONE", "GAVE_UP", "ERROR", "SHA256_MISMATCH"}]
    interruptions = [row for row in client if row.get("event") in
                     {"INTERRUPTED", "ATTEMPT_FAILED"}]
    results = _events(evidence, "FINAL_RESULT")
    legacy_reconnections = _events(client, "RECONNECTED")
    done = _events(client, "CLIENT_DONE")
    if results:
        status = results[-1]["status"]
    elif done and _events(client, "SHA256_OK"):
        status = "success"
    elif finished and not done:
        status = "failed"
    else:
        status = "unknown"

    elapsed = _elapsed(_events(client, "CLIENT_START"), finished)
    received = _events(client, "TRANSFER_COMPLETED")
    receive_elapsed = _elapsed(_events(client, "TRANSFER_START"), received or finished)
    recv_count = sum(row["recv_count"] for row in body) if body else None
    intervals = sum(row["recv_interval_count"] for row in body) if body else None
    body_bytes = sum(row["bytes_received"] for row in body) if body else None
    retransmission, packet_evidence = _retransmissions(packet_summary, capture_status,
                                                      connections, body)
    connection_count = len(connections) if attempts or connections else None
    observation = {
        "elapsed_s": elapsed,
        "receive_elapsed_s": receive_elapsed,
        "bytes_received": body_bytes,
        "average_receive_bytes_per_s": round(body_bytes / receive_elapsed, 2)
        if body_bytes is not None and receive_elapsed else None,
        "recv_count": recv_count,
        "recv_interval_count": intervals,
        "average_recv_interval_s": round(sum(row["recv_interval_total_s"] for row in body)
                                         / intervals, 6) if intervals else None,
        "max_recv_interval_s": _max_field(body, "max_recv_interval_s"),
        "first_receive_wait_s": body[0].get("first_receive_wait_s") if body else None,
        "max_stall_s": _max_field(body, "max_stall_s"),
        "connection_count": connection_count,
        "reconnect_count": max(0, connection_count - 1) if connection_count is not None else None,
        "retry_attempt_count": len(retries) if attempts else None,
        "retransmission": retransmission,
    }

    slow_attempts = [row for row in body if row.get("max_stall_s") is not None
                     and row["max_stall_s"] >= delay_threshold_s]
    signals = []
    support = results or done or finished
    if slow_attempts:
        signals.append("delay_observed")
        support = [*support, *slow_attempts]
    if retransmission["server_payload_count"]:
        signals.append("tcp_retransmission_observed")
        support = [*support, *packet_evidence]
    if retries or legacy_reconnections:
        signals.append("application_retry_attempted")
        support = [*support, *interruptions, *retries, *legacy_reconnections]

    if status == "failed":
        classification = "failure"
        support = [*support, *interruptions, *finished]
    elif status != "success":
        classification = "insufficient_evidence"
    elif retries or legacy_reconnections:
        classification = "application_recovery"
    elif connection_count == 1 and retransmission["status"] == "observed" and \
            retransmission["recovery_indication_count"]:
        classification = "tcp_recovery_observed"
        support = [*support, *connections, *body]
    elif slow_attempts:
        classification = "delayed_completion"
    elif body and observation["max_stall_s"] is not None:
        classification = "normal_completion"
        support = [*support, *body]
    else:
        classification = "insufficient_evidence"

    diagnosis = {
        "classification": classification,
        "engine": "local_rules",
        "signals": signals,
        "evidence_ids": list(dict.fromkeys(row["evidence_id"] for row in support
                                           if "evidence_id" in row)),
        "delay_threshold_s": delay_threshold_s,
    }
    return observation, diagnosis
