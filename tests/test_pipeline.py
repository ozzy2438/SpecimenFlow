"""Integration tests against a live PostgreSQL warehouse."""

from __future__ import annotations

from pathlib import Path

import pytest

from specimenflow.etl.load_raw import load_raw_dir
from specimenflow.etl.reconcile import reconcile_labevents
from specimenflow.replay.consumer import consume_inbox, process_payload
from specimenflow.replay.producer import replay_labevents

pytestmark = pytest.mark.integration
FIXTURE_DIR = Path(__file__).parent / "fixtures" / "mimic" / "hosp"


def test_raw_load_is_idempotent(loaded_raw, conn):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.mimic_labevents")
        first = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM raw.mimic_labevents WHERE labevent_id = 1")
        ones = cur.fetchone()[0]
    assert first == 7  # 8 file rows, 1 duplicate dropped
    assert ones == 1

    load_raw_dir(conn, Path(FIXTURE_DIR), loaded_raw)
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.mimic_labevents")
        second = cur.fetchone()[0]
    assert second == first


def test_replay_duplicate_and_malformed(loaded_raw, conn, settings):
    settings.replay_mode = "local"
    settings.replay_limit = None
    replay_labevents(conn, loaded_raw, settings)
    replay_labevents(conn, loaded_raw, settings)  # duplicate input
    malformed = {
        "labevent_id": None,
        "specimen_id": 1,
        "itemid": 50868,
        "charttime": "2180-01-01T00:00:00",
        "source_event_time": "2180-01-01T00:00:00",
        "replay_event_time": "2026-08-24T07:00:00+00:00",
    }
    replay_labevents(conn, loaded_raw, settings, extra_payloads=[malformed])
    conn.commit()
    stats = consume_inbox(conn, loaded_raw)
    conn.commit()
    assert stats["upserted"] >= 7
    assert stats["quarantined"] >= 1
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.stream_lab_events")
        facts = cur.fetchone()[0]
        cur.execute(
            "SELECT count(*) FROM ops.quarantine_lab_event WHERE severity = 'critical'"
        )
        quarantined = cur.fetchone()[0]
        cur.execute(
            "SELECT count(*) FROM (SELECT labevent_id FROM raw.stream_lab_events GROUP BY 1 HAVING count(*) > 1) d"
        )
        dupes = cur.fetchone()[0]
    assert facts == 7
    assert quarantined >= 1
    assert dupes == 0


def test_late_event_upsert(loaded_raw, conn):
    payload = {
        "labevent_id": 6,
        "subject_id": 10000032,
        "hadm_id": 20000001,
        "specimen_id": 3005,
        "itemid": 50868,
        "charttime": "2180-01-02T08:00:00",
        "storetime": "2180-01-02T08:12:00",
        "source_event_time": "2180-01-02T08:00:00",
        "replay_event_time": "2026-08-24T08:00:00+00:00",
        "priority": "ROUTINE",
        "value": "15",
        "valuenum": 15,
    }
    process_payload(conn, payload, loaded_raw)
    process_payload(conn, payload, loaded_raw)
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.stream_lab_events WHERE labevent_id = 6")
        assert cur.fetchone()[0] == 1


def test_late_duplicate_preserves_source_and_warehouse_clocks(loaded_raw, conn):
    payload = {
        "labevent_id": 6,
        "subject_id": 10000032,
        "hadm_id": 20000001,
        "specimen_id": 3005,
        "itemid": 50868,
        "charttime": "2180-01-02T08:00:00",
        "storetime": "2180-01-02T08:12:00",
        "source_event_time": "2180-01-02T08:00:00",
        "replay_event_time": "2026-08-24T08:00:00+00:00",
        "priority": "ROUTINE",
        "value": "15",
        "valuenum": 15,
    }
    assert process_payload(conn, payload, loaded_raw) == "upserted"
    conn.commit()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_event_time, warehouse_available_at
            FROM raw.stream_lab_events
            WHERE labevent_id = 6
            """
        )
        source_event_time, warehouse_available_at = cur.fetchone()
    late = dict(payload)
    late["replay_event_time"] = "2026-08-24T12:00:00+00:00"
    late["value"] = "99"
    assert process_payload(conn, late, loaded_raw) == "skipped"
    conn.commit()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_event_time, warehouse_available_at, value, count(*) OVER ()
            FROM raw.stream_lab_events
            WHERE labevent_id = 6
            """
        )
        source2, warehouse2, value, n = cur.fetchone()
    assert n == 1
    assert source2 == source_event_time
    assert warehouse2 == warehouse_available_at
    assert str(source2).startswith("2180-01-02")
    assert value == "15"


def test_consumer_restart_has_empty_backlog_and_no_loss(loaded_raw, conn, settings):
    settings.replay_mode = "local"
    settings.replay_limit = None
    replay_labevents(conn, loaded_raw, settings)
    conn.commit()
    first = consume_inbox(conn, loaded_raw)
    conn.commit()
    second = consume_inbox(conn, loaded_raw)
    conn.commit()
    assert first["upserted"] == 7
    assert second["upserted"] == 0
    assert second["errors"] == 0
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.stream_lab_events")
        stream = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM raw.mimic_labevents")
        source = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM raw.stream_inbox WHERE processed_at IS NULL")
        backlog = cur.fetchone()[0]
    assert stream == source == 7
    assert backlog == 0


def test_reconciliation_explainable_after_full_replay(loaded_raw, conn, settings):
    settings.replay_mode = "local"
    replay_labevents(conn, loaded_raw, settings)
    consume_inbox(conn, loaded_raw)
    conn.commit()
    result = reconcile_labevents(conn, loaded_raw)
    conn.commit()
    assert result["explainable"] is True
    assert result["duplicate_fact_ids"] == 0
    assert result["not_replayed"] == 0
