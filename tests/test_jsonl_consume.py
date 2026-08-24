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
