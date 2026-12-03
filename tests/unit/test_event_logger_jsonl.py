
import json

import pytest

from p2p.monitoring.event_logger import DiagnosticEventLogger


def test_diagnostic_event_is_written_as_jsonl(tmp_path):
    path = tmp_path / "events.jsonl"
    logger = DiagnosticEventLogger(path)

    logger.log_event(
        "lookup_completed",
        {
            "node_id": "node-a",
            "rpc_count": 3,
            "iterations": 2,
            "duration_ms": 12.5,
        },
    )

    lines = path.read_text(
        encoding="utf-8"
    ).splitlines()

    assert len(lines) == 1

    event = json.loads(lines[0])

    assert event["schema_version"] == 1
    assert event["event_type"] == "lookup_completed"
    assert event["data"]["rpc_count"] == 3
    assert "timestamp_utc" in event


def test_logger_rejects_unapproved_fields(tmp_path):
    logger = DiagnosticEventLogger(
        tmp_path / "events.jsonl"
    )

    with pytest.raises(ValueError, match="Unsupported"):
        logger.log_event(
            "test",
            {"private_key": "must-not-be-logged"},
        )


def test_logger_appends_multiple_events(tmp_path):
    path = tmp_path / "events.jsonl"
    logger = DiagnosticEventLogger(path)

    logger.log_event("started", {"status": "active"})
    logger.log_event("stopped", {"status": "closed"})

    lines = path.read_text(
        encoding="utf-8"
    ).splitlines()

    assert len(lines) == 2

    events = [json.loads(line) for line in lines]

    assert [item["event_type"] for item in events] == [
        "started",
        "stopped",
    ]
