"""Laboratory event payload used for Kinesis and the local inbox."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any


def json_dumps(payload: dict[str, Any]) -> str:
    return json.dumps(payload, default=str, separators=(",", ":"), sort_keys=True)


def payload_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(json_dumps(payload).encode("utf-8")).hexdigest()


def iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.isoformat()


def build_event(
    row: dict[str, Any],
    *,
    replay_event_time: datetime,
) -> dict[str, Any]:
    """Preserve clinical source_event_time. Replay clock is a separate field."""
    charttime = row.get("charttime")
    source_event_time = charttime
    return {
        "labevent_id": row.get("labevent_id"),
        "subject_id": row.get("subject_id"),
        "hadm_id": row.get("hadm_id"),
        "specimen_id": row.get("specimen_id"),
        "itemid": row.get("itemid"),
        "order_provider_id": row.get("order_provider_id"),
        "charttime": iso(charttime) if isinstance(charttime, datetime) else charttime,
        "storetime": iso(row.get("storetime"))
        if isinstance(row.get("storetime"), datetime)
        else row.get("storetime"),
        "value": row.get("value"),
        "valuenum": row.get("valuenum"),
        "valueuom": row.get("valueuom"),
        "ref_range_lower": row.get("ref_range_lower"),
        "ref_range_upper": row.get("ref_range_upper"),
        "flag": row.get("flag"),
        "priority": row.get("priority"),
        "comments": row.get("comments"),
        "source_event_time": iso(source_event_time)
        if isinstance(source_event_time, datetime)
        else source_event_time,
        "replay_event_time": replay_event_time.isoformat(),
    }
