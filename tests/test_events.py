"""Pure unit tests — no warehouse required."""

from specimenflow.replay.consumer import parse_jsonl, validate_payload
from specimenflow.replay.events import build_event, payload_hash


def test_source_event_time_is_not_rewritten():
    row = {
        "labevent_id": 1,
        "specimen_id": 9,
        "itemid": 50868,
        "charttime": __import__("datetime").datetime(2180, 1, 1, 9, 0, 0),
        "priority": "STAT",
    }
    from datetime import UTC, datetime

    replay_at = datetime(2026, 8, 24, 7, 0, tzinfo=UTC)
    event = build_event(row, replay_event_time=replay_at)
    assert event["source_event_time"].startswith("2180-01-01T09:00:00")
    assert event["replay_event_time"].startswith("2026-08-24T07:00:00")
    assert event["source_event_time"] != event["replay_event_time"]


def test_payload_hash_stable():
    a = {"labevent_id": 1, "value": "14"}
    b = {"value": "14", "labevent_id": 1}
    assert payload_hash(a) == payload_hash(b)


def test_missing_business_key_is_critical():
    issues = validate_payload({"itemid": 1, "specimen_id": 2, "charttime": "2180-01-01T00:00:00"})
    codes = {code for _, code, _ in issues}
    assert "missing_labevent_id" in codes
    assert any(sev == "critical" for sev, _, _ in issues)


def test_malformed_timestamp_is_critical():
    issues = validate_payload(
        {
            "labevent_id": 9,
            "specimen_id": 1,
            "itemid": 2,
            "charttime": "not-a-date",
            "source_event_time": "not-a-date",
        }
    )
    assert any(code == "malformed_timestamp" for _, code, _ in issues)


def test_parse_jsonl_skips_blank_lines():
    rows = parse_jsonl('{"labevent_id": 1}\n\n{"labevent_id": 2}\n')
    assert [r["labevent_id"] for r in rows] == [1, 2]
