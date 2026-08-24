from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

REQUIRED_FIELDS = ("labevent_id", "subject_id", "specimen_id", "itemid")
INTEGER_FIELDS = ("labevent_id", "subject_id", "hadm_id", "specimen_id", "itemid")
FLOAT_FIELDS = ("valuenum", "ref_range_lower", "ref_range_upper")
TIMESTAMP_FIELDS = ("charttime", "storetime")

ALLOWED_PRIORITY = frozenset({"STAT", "ROUTINE", "", None})


class ValidationError(ValueError):
    def __init__(self, reason: str, field: str | None = None):
        super().__init__(reason)
        self.reason = reason
        self.field = field


def _empty(value: Any) -> bool:
    return value is None or value == ""


def parse_int(value: Any, field: str, required: bool = False) -> int | None:
    if _empty(value):
        if required:
            raise ValidationError(f"{field} is required", field)
        return None
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field} is not an integer", field) from exc


def parse_float(value: Any, field: str) -> float | None:
    if _empty(value):
        return None
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field} is not a number", field) from exc


def parse_timestamp(value: Any, field: str) -> str | None:
    """Preserve the source clock literal. Do not convert timezones."""
    if _empty(value):
        return None
    text = str(value).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f"):
        try:
            datetime.strptime(text.replace("Z", ""), fmt.replace("%Y-%m-%dT", "%Y-%m-%dT"))
            return text.replace("T", " ").replace("Z", "")
        except ValueError:
            continue
    # Accept already-normalized "YYYY-MM-DD HH:MM:SS"
    try:
        datetime.fromisoformat(text.replace("Z", ""))
        return text.replace("T", " ").replace("Z", "")
    except ValueError as exc:
        raise ValidationError(f"{field} is not a timestamp", field) from exc


def normalize_priority(value: Any) -> str | None:
    if _empty(value):
        return None
    text = str(value).strip().upper()
    if text in {"STAT", "ROUTINE"}:
        return text
    if text in {"STAT.", "S"}:
        return "STAT"
    if text in {"R", "ROUTINE."}:
        return "ROUTINE"
    raise ValidationError("priority is not recognised", "priority")


def payload_hash(record: dict[str, Any]) -> str:
    canonical = json.dumps(record, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_lab_event(raw: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ValidationError("record is not an object")

    event = {
        "labevent_id": parse_int(raw.get("labevent_id"), "labevent_id", required=True),
        "subject_id": parse_int(raw.get("subject_id"), "subject_id", required=True),
        "hadm_id": parse_int(raw.get("hadm_id"), "hadm_id"),
        "specimen_id": parse_int(raw.get("specimen_id"), "specimen_id", required=True),
        "itemid": parse_int(raw.get("itemid"), "itemid", required=True),
        "order_provider_id": (str(raw["order_provider_id"]).strip() if not _empty(raw.get("order_provider_id")) else None),
        "charttime": parse_timestamp(raw.get("charttime"), "charttime"),
        "storetime": parse_timestamp(raw.get("storetime"), "storetime"),
        "value": None if _empty(raw.get("value")) else str(raw.get("value"))[:200],
        "valuenum": parse_float(raw.get("valuenum"), "valuenum"),
        "valueuom": None if _empty(raw.get("valueuom")) else str(raw.get("valueuom"))[:20],
        "ref_range_lower": parse_float(raw.get("ref_range_lower"), "ref_range_lower"),
        "ref_range_upper": parse_float(raw.get("ref_range_upper"), "ref_range_upper"),
        "flag": None if _empty(raw.get("flag")) else str(raw.get("flag"))[:10],
        "priority": normalize_priority(raw.get("priority")),
        "comments": None if _empty(raw.get("comments")) else str(raw.get("comments")),
    }

    source_event_time = raw.get("source_event_time") or event["charttime"]
    if source_event_time:
        event["source_event_time"] = parse_timestamp(source_event_time, "source_event_time")
    else:
        event["source_event_time"] = None

    replay_event_time = raw.get("replay_event_time")
    event["replay_event_time"] = None if _empty(replay_event_time) else str(replay_event_time)
    ingested_at = raw.get("ingested_at")
    event["ingested_at"] = ingested_at or datetime.now(UTC).isoformat()
    event["payload_hash"] = payload_hash(
        {k: event[k] for k in (
            "labevent_id", "subject_id", "hadm_id", "specimen_id", "itemid",
            "charttime", "storetime", "value", "valuenum", "priority",
        )}
    )
    return event
