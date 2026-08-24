"""Validate stream payloads, quarantine bad records, upsert good ones idempotently."""

from __future__ import annotations

import json
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import psycopg
from psycopg.types.json import Json

from specimenflow.config import Settings, get_settings
from specimenflow.logging import get_logger
from specimenflow.replay.events import payload_hash

log = get_logger(__name__)

UPSERT_SQL = """
INSERT INTO raw.stream_lab_events (
    labevent_id, subject_id, hadm_id, specimen_id, itemid, order_provider_id,
    charttime, storetime, value, valuenum, valueuom, ref_range_lower, ref_range_upper,
    flag, priority, comments, source_event_time, replay_event_time, ingested_at,
    warehouse_available_at, payload_hash, _load_run_id
) VALUES (
    %(labevent_id)s, %(subject_id)s, %(hadm_id)s, %(specimen_id)s, %(itemid)s,
    %(order_provider_id)s, %(charttime)s, %(storetime)s, %(value)s, %(valuenum)s,
    %(valueuom)s, %(ref_range_lower)s, %(ref_range_upper)s, %(flag)s, %(priority)s,
    %(comments)s, %(source_event_time)s, %(replay_event_time)s, %(ingested_at)s,
    %(warehouse_available_at)s, %(payload_hash)s, %(run_id)s
)
ON CONFLICT (labevent_id) DO UPDATE SET
    replay_event_time = EXCLUDED.replay_event_time,
    ingested_at = EXCLUDED.ingested_at,
    warehouse_available_at = EXCLUDED.warehouse_available_at,
    payload_hash = EXCLUDED.payload_hash
WHERE raw.stream_lab_events.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash
   OR raw.stream_lab_events.warehouse_available_at IS DISTINCT FROM EXCLUDED.warehouse_available_at
"""


def _parse_ts(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return False  # type: ignore[return-value]


def validate_payload(payload: dict[str, Any]) -> list[tuple[str, str, str]]:
    """Return list of (severity, reason_code, detail). Critical blocks warehouse load."""
    issues: list[tuple[str, str, str]] = []
    if payload.get("labevent_id") in (None, "", 0):
        issues.append(("critical", "missing_labevent_id", "labevent_id is required"))
    if payload.get("specimen_id") in (None, ""):
        issues.append(("critical", "missing_specimen_id", "specimen_id is required"))
    if payload.get("itemid") in (None, ""):
        issues.append(("critical", "missing_itemid", "itemid is required"))

    charttime = _parse_ts(payload.get("charttime") or payload.get("source_event_time"))
    storetime = _parse_ts(payload.get("storetime"))
    source_event_time = _parse_ts(payload.get("source_event_time") or payload.get("charttime"))
    if charttime is False or source_event_time is False:
        issues.append(("critical", "malformed_timestamp", "charttime/source_event_time is not parseable"))
    if storetime is False:
        issues.append(("critical", "malformed_timestamp", "storetime is not parseable"))
    if source_event_time in (None, False):
        issues.append(("critical", "missing_source_event_time", "source_event_time/charttime is required"))
    if (
        isinstance(charttime, datetime)
        and isinstance(storetime, datetime)
        and storetime < charttime
    ):
        issues.append(("warning", "storetime_before_charttime", "storetime precedes charttime"))
    return issues


def _typed_row(payload: dict[str, Any], run_id: uuid.UUID, ingested_at: datetime) -> dict[str, Any]:
    charttime = _parse_ts(payload.get("charttime") or payload.get("source_event_time"))
    storetime = _parse_ts(payload.get("storetime"))
    source_event_time = _parse_ts(payload.get("source_event_time") or payload.get("charttime"))
    replay_event_time = _parse_ts(payload.get("replay_event_time")) or ingested_at
    return {
        "labevent_id": int(payload["labevent_id"]),
        "subject_id": _maybe_int(payload.get("subject_id")),
        "hadm_id": _maybe_int(payload.get("hadm_id")),
        "specimen_id": int(payload["specimen_id"]),
        "itemid": int(payload["itemid"]),
        "order_provider_id": payload.get("order_provider_id"),
        "charttime": charttime.replace(tzinfo=None) if isinstance(charttime, datetime) else None,
        "storetime": storetime.replace(tzinfo=None) if isinstance(storetime, datetime) else None,
        "value": payload.get("value"),
        "valuenum": payload.get("valuenum"),
        "valueuom": payload.get("valueuom"),
        "ref_range_lower": payload.get("ref_range_lower"),
        "ref_range_upper": payload.get("ref_range_upper"),
        "flag": payload.get("flag"),
        "priority": payload.get("priority"),
        "comments": payload.get("comments"),
        "source_event_time": source_event_time,
        "replay_event_time": replay_event_time,
        "ingested_at": ingested_at,
        "warehouse_available_at": datetime.now(UTC),
        "payload_hash": payload_hash(payload),
        "run_id": str(run_id),
    }


def _maybe_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    return int(value)


def quarantine(
    conn: psycopg.Connection,
    run_id: uuid.UUID,
    payload: dict[str, Any],
    severity: str,
    reason_code: str,
    detail: str,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.quarantine_lab_event (
                run_id, labevent_id, severity, reason_code, reason_detail, payload
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                str(run_id),
                _maybe_int(payload.get("labevent_id")),
                severity,
                reason_code,
                detail,
                Json(payload),
            ),
        )


def process_payload(
    conn: psycopg.Connection,
    payload: dict[str, Any],
    run_id: uuid.UUID,
) -> str:
    ingested_at = datetime.now(UTC)
    issues = validate_payload(payload)
    critical = [i for i in issues if i[0] == "critical"]
    for severity, code, detail in issues:
        quarantine(conn, run_id, payload, severity, code, detail)
    if critical:
        return "quarantined"
    row = _typed_row(payload, run_id, ingested_at)
    with conn.cursor() as cur:
        cur.execute(UPSERT_SQL, row)
        cur.execute(
            """
            INSERT INTO ops.event_latency (
                labevent_id, source_event_time, replay_event_time,
                ingested_at, warehouse_available_at
            )
            VALUES (%(labevent_id)s, %(source_event_time)s, %(replay_event_time)s,
                    %(ingested_at)s, %(warehouse_available_at)s)
            ON CONFLICT (labevent_id) DO UPDATE SET
                replay_event_time = EXCLUDED.replay_event_time,
                ingested_at = EXCLUDED.ingested_at,
                warehouse_available_at = EXCLUDED.warehouse_available_at
            """,
            row,
        )
    return "upserted"


def parse_jsonl(body: bytes | str) -> list[dict[str, Any]]:
    text = body.decode("utf-8") if isinstance(body, (bytes, bytearray)) else body
    rows: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        rows.append(json.loads(line))
    return rows


def ingest_jsonl_object(
    conn: psycopg.Connection,
    run_id: uuid.UUID,
    object_key: str,
    body: bytes | str,
    *,
    quarantine_only: bool = False,
) -> dict[str, int]:
    """Load one Lambda JSONL object. Re-processing the same s3_key is a no-op."""
    stats = {"upserted": 0, "quarantined": 0, "errors": 0, "skipped": 0, "rows": 0}
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM ops.s3_object_ingest WHERE s3_key = %s", (object_key,))
        if cur.fetchone():
            stats["skipped"] = 1
            return stats
    payloads = parse_jsonl(body)
    stats["rows"] = len(payloads)
    for payload in payloads:
        if not isinstance(payload, dict):
            quarantine(conn, run_id, {"raw": payload}, "critical", "malformed_json", "jsonl row is not an object")
            stats["quarantined"] += 1
            continue
        if quarantine_only or payload.get("quarantine_reason"):
            reason = str(payload.get("quarantine_reason") or "s3_quarantine")
            quarantine(conn, run_id, payload, "critical", reason, f"s3://{object_key}")
            stats["quarantined"] += 1
            continue
        try:
            result = process_payload(conn, payload, run_id)
            stats[result] = stats.get(result, 0) + 1
        except Exception as exc:  # noqa: BLE001
            stats["errors"] += 1
            quarantine(conn, run_id, payload, "critical", "consumer_exception", str(exc))
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.s3_object_ingest (
                s3_key, source, row_count, upserted, quarantined, run_id
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (s3_key) DO NOTHING
            """,
            (
                object_key,
                "quarantine" if quarantine_only else "stream",
                stats["rows"],
                stats["upserted"],
                stats["quarantined"],
                str(run_id),
            ),
        )
    return stats


def consume_s3(
    conn: psycopg.Connection,
    run_id: uuid.UUID,
    settings: Settings | None = None,
) -> dict[str, int]:
    """Pull Lambda-written JSONL from S3 into the warehouse. Requires S3_BUCKET."""
    from specimenflow.load.s3_processed import get_object_bytes, list_keys, session

    cfg = settings or get_settings()
    totals = {"objects": 0, "upserted": 0, "quarantined": 0, "skipped": 0, "errors": 0, "rows": 0}
    if not cfg.s3_bucket:
        return totals
    try:
        s3 = session(cfg).client("s3")
        prefixes = (
            (cfg.s3_stream_prefix, False),
            (cfg.s3_quarantine_prefix, True),
        )
        for prefix, quarantine_only in prefixes:
            for key in list_keys(s3, cfg.s3_bucket, prefix):
                if not (key.endswith(".jsonl") or key.endswith(".json")):
                    continue
                body = get_object_bytes(s3, cfg.s3_bucket, key)
                part = ingest_jsonl_object(
                    conn, run_id, key, body, quarantine_only=quarantine_only
                )
                totals["objects"] += 1
                for field in ("upserted", "quarantined", "skipped", "errors", "rows"):
                    totals[field] += part.get(field, 0)
                conn.commit()
    except Exception as exc:  # noqa: BLE001
        log.error("consume_s3_failed", extra={"error": str(exc)})
        if cfg.replay_mode == "kinesis":
            raise
        totals["errors"] += 1
        return totals
    log.info("consume_s3_done", extra=totals)
    return totals


def consume_stream(
    conn: psycopg.Connection,
    run_id: uuid.UUID,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Local inbox plus optional S3 stream prefix (Kinesis → Lambda → S3)."""
    inbox = consume_inbox(conn, run_id)
    s3_stats = consume_s3(conn, run_id, settings)
    combined = {
        "upserted": inbox.get("upserted", 0) + s3_stats.get("upserted", 0),
        "quarantined": inbox.get("quarantined", 0) + s3_stats.get("quarantined", 0),
        "errors": inbox.get("errors", 0) + s3_stats.get("errors", 0),
        "inbox": inbox,
        "s3": s3_stats,
    }
    log.info("consume_stream_done", extra={"upserted": combined["upserted"], "s3_objects": s3_stats.get("objects")})
    return combined


def consume_inbox(conn: psycopg.Connection, run_id: uuid.UUID, batch_size: int = 500) -> dict[str, int]:
    stats = {"upserted": 0, "quarantined": 0, "errors": 0}
    while True:
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT inbox_id, payload
                    FROM raw.stream_inbox
                    WHERE processed_at IS NULL
                    ORDER BY inbox_id
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (batch_size,),
                )
                batch = cur.fetchall()
            if not batch:
                break
            for inbox_id, payload in batch:
                if isinstance(payload, str):
                    payload = json.loads(payload)
                try:
                    result = process_payload(conn, payload, run_id)
                    stats[result] = stats.get(result, 0) + 1
                    with conn.cursor() as cur:
                        cur.execute(
                            "UPDATE raw.stream_inbox SET processed_at = now(), process_error = NULL WHERE inbox_id = %s",
                            (inbox_id,),
                        )
                except psycopg.errors.DeadlockDetected as exc:
                    conn.rollback()
                    stats["errors"] += 1
                    log.warning("consume_deadlock", extra={"inbox_id": inbox_id, "error": str(exc)})
                    time.sleep(0.25)
                    break
                except Exception as exc:  # noqa: BLE001 - record and continue
                    stats["errors"] += 1
                    log.error("consume_error", extra={"inbox_id": inbox_id, "error": str(exc)})
                    try:
                        with conn.cursor() as cur:
                            cur.execute(
                                """
                                UPDATE raw.stream_inbox
                                SET process_error = %s
                                WHERE inbox_id = %s
                                """,
                                (str(exc)[:500], inbox_id),
                            )
                    except Exception:
                        conn.rollback()
                    quarantine(
                        conn,
                        run_id,
                        payload if isinstance(payload, dict) else {"raw": str(payload)},
                        "critical",
                        "consumer_exception",
                        str(exc),
                    )
            conn.commit()
        except psycopg.errors.DeadlockDetected as exc:
            conn.rollback()
            log.warning("consume_batch_deadlock", extra={"error": str(exc)})
            time.sleep(0.25)
    log.info("consume_done", extra=stats)
    return stats


def mark_marts_available(conn: psycopg.Connection) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ops.event_latency
            SET mart_available_at = now()
            WHERE mart_available_at IS NULL
            """
        )
        updated = cur.rowcount
        cur.execute(
            """
            INSERT INTO ops.pipeline_watermark (watermark_name, watermark_ts, value_json)
            VALUES ('marts_built_at', now(), '{}'::jsonb)
            ON CONFLICT (watermark_name) DO UPDATE
            SET watermark_ts = now(), updated_at = now()
            """
        )
    return updated
