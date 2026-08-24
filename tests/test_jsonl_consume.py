"""JSONL consume path used after Kinesis → Lambda → S3."""

from __future__ import annotations

import json

import pytest

from specimenflow.replay.consumer import ingest_jsonl_object

pytestmark = pytest.mark.integration


def test_jsonl_ingest_is_idempotent_and_quarantines(loaded_raw, conn):
    good = {
        "labevent_id": 1,
        "subject_id": 10000032,
        "hadm_id": 20000001,
        "specimen_id": 3001,
        "itemid": 50868,
        "charttime": "2180-01-01T08:00:00",
        "storetime": "2180-01-01T08:09:00",
        "source_event_time": "2180-01-01T08:00:00",
        "replay_event_time": "2026-08-24T08:00:00+00:00",
        "priority": "STAT",
    }
    bad = {
        "labevent_id": None,
        "specimen_id": 1,
        "itemid": 50868,
        "charttime": "not-a-timestamp",
        "source_event_time": "not-a-timestamp",
        "replay_event_time": "2026-08-24T08:00:00+00:00",
        "quarantine_reason": "missing_labevent_id",
    }
    body = (json.dumps(good) + "\n" + json.dumps(bad) + "\n").encode()
    first = ingest_jsonl_object(conn, loaded_raw, "stream/lab-events/test.jsonl", body)
    conn.commit()
    second = ingest_jsonl_object(conn, loaded_raw, "stream/lab-events/test.jsonl", body)
    conn.commit()
    assert first["upserted"] == 1
    assert first["quarantined"] == 1
    assert second["skipped"] == 1
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.stream_lab_events WHERE labevent_id = 1")
        assert cur.fetchone()[0] == 1
        cur.execute(
            "SELECT count(*) FROM ops.quarantine_lab_event WHERE reason_code = 'missing_labevent_id'"
        )
        assert cur.fetchone()[0] >= 1


def test_lambda_jsonl_roundtrip_preserves_clocks(loaded_raw, conn, monkeypatch):
    """Kinesis payload → Lambda handler JSONL → warehouse; clinical clocks stay intact."""
    import base64
    import importlib.util
    from pathlib import Path
    from unittest.mock import MagicMock, patch

    handler_path = Path(__file__).resolve().parents[1] / "infra" / "lambda" / "kinesis_to_s3" / "handler.py"
    payload = {
        "labevent_id": 3,
        "subject_id": 10000032,
        "hadm_id": 20000001,
        "specimen_id": 3003,
        "itemid": 50868,
        "charttime": "2180-03-01T07:15:00",
        "storetime": "2180-03-01T07:22:00",
        "source_event_time": "2180-03-01T07:15:00",
        "replay_event_time": "2026-08-24T10:00:00+00:00",
        "priority": "STAT",
    }
    monkeypatch.setenv("S3_BUCKET", "specimenflow-test")
    mock_s3 = MagicMock()
    mock_cw = MagicMock()

    def fake_client(service, *args, **kwargs):
        return mock_s3 if service == "s3" else mock_cw

    with patch("boto3.client", side_effect=fake_client):
        spec = importlib.util.spec_from_file_location("kinesis_to_s3_handler", handler_path)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        event = {
            "Records": [
                {
                    "kinesis": {
                        "data": base64.b64encode(json.dumps(payload).encode()).decode(),
                        "partitionKey": "3003",
                        "sequenceNumber": "9",
                    }
                }
            ]
        }
        result = mod.handler(event, type("C", (), {"aws_request_id": "req-roundtrip"})())
    assert result["written"] == 1
    body = mock_s3.put_object.call_args.kwargs["Body"]
    key = mock_s3.put_object.call_args.kwargs["Key"]
    assert key.startswith("stream/lab-events/")
    stats = ingest_jsonl_object(conn, loaded_raw, key, body)
    conn.commit()
    assert stats["upserted"] == 1
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_event_time, replay_event_time
            FROM raw.stream_lab_events
            WHERE labevent_id = 3
            """
        )
        source_event_time, replay_event_time = cur.fetchone()
    assert str(source_event_time).startswith("2180-03-01")
    assert str(replay_event_time).startswith("2026-08-24")


def test_jsonl_does_not_rewrite_source_event_time(loaded_raw, conn):
    payload = {
        "labevent_id": 2,
        "subject_id": 10000032,
        "hadm_id": 20000001,
        "specimen_id": 3002,
        "itemid": 50868,
        "charttime": "2180-06-15T11:22:00",
        "storetime": "2180-06-15T11:40:00",
        "source_event_time": "2180-06-15T11:22:00",
        "replay_event_time": "2026-08-24T09:00:00+00:00",
        "priority": "ROUTINE",
    }
    ingest_jsonl_object(
        conn,
        loaded_raw,
        "stream/lab-events/clocks.jsonl",
        (json.dumps(payload) + "\n").encode(),
    )
    conn.commit()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_event_time, replay_event_time
            FROM raw.stream_lab_events
            WHERE labevent_id = 2
            """
        )
        source_event_time, replay_event_time = cur.fetchone()
    assert str(source_event_time).startswith("2180-06-15")
    assert str(replay_event_time).startswith("2026-08-24")
