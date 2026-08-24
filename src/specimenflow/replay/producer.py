"""Replay historical lab events onto Kinesis or the local inbox. Does not rewrite clinical times."""

from __future__ import annotations

import json
import time
import uuid
from datetime import UTC, datetime

import boto3
import psycopg
from psycopg.types.json import Json
from tenacity import retry, stop_after_attempt, wait_exponential_jitter

from specimenflow.config import Settings, get_settings
from specimenflow.logging import get_logger
from specimenflow.replay.events import build_event

log = get_logger(__name__)

SELECT_SQL = """
SELECT
    labevent_id, subject_id, hadm_id, specimen_id, itemid, order_provider_id,
    charttime, storetime, value, valuenum, valueuom, ref_range_lower, ref_range_upper,
    flag, priority, comments
FROM raw.mimic_labevents
ORDER BY charttime NULLS LAST, labevent_id
"""


@retry(stop=stop_after_attempt(5), wait=wait_exponential_jitter(initial=0.4, max=6))
def _put_records(client, stream: str, records: list[dict]) -> None:
    resp = client.put_records(StreamName=stream, Records=records)
    failed = resp.get("FailedRecordCount", 0)
    if failed:
        raise RuntimeError(f"Kinesis put_records failed_count={failed}")


def replay_labevents(
    conn: psycopg.Connection,
    run_id: uuid.UUID,
    settings: Settings | None = None,
    extra_payloads: list[dict] | None = None,
) -> int:
    cfg = settings or get_settings()
    limit = cfg.replay_limit
    sql = SELECT_SQL + (" LIMIT %s" if limit else "")
    params = (limit,) if limit else None

    with conn.cursor() as cur:
        cur.execute(sql, params)
        columns = [d.name for d in cur.description]
        rows = [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]

    payloads = [
        build_event(row, replay_event_time=datetime.now(UTC)) for row in rows
    ]
    if extra_payloads:
        payloads.extend(extra_payloads)

    if cfg.replay_mode == "kinesis":
        emitted = _replay_kinesis(cfg, payloads)
    else:
        emitted = _replay_local(conn, payloads)

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.load_audit (run_id, table_name, action, row_count, details)
            VALUES (%s, 'raw.stream_inbox', 'replay', %s, %s::jsonb)
            """,
            (
                str(run_id),
                emitted,
                Json({"mode": cfg.replay_mode, "source_rows": len(rows)}),
            ),
        )
    log.info("replay_done", extra={"emitted": emitted, "mode": cfg.replay_mode})
    return emitted


def _replay_local(conn: psycopg.Connection, payloads: list[dict]) -> int:
    if not payloads:
        return 0
    attempts = 0
    while True:
        try:
            with conn.cursor() as cur:
                for offset in range(0, len(payloads), 1000):
                    chunk = payloads[offset : offset + 1000]
                    cur.executemany(
                        """
                        INSERT INTO raw.stream_inbox (payload, replay_event_time)
                        VALUES (%s, %s::timestamptz)
                        """,
                        [(Json(payload), payload.get("replay_event_time")) for payload in chunk],
                    )
            return len(payloads)
        except psycopg.errors.DeadlockDetected:
            conn.rollback()
            attempts += 1
            if attempts >= 6:
                raise
            time.sleep(0.4 * attempts)


def _replay_kinesis(settings: Settings, payloads: list[dict]) -> int:
    session = boto3.Session(
        profile_name=settings.aws_profile or None, region_name=settings.aws_region
    )
    client = session.client("kinesis", region_name=settings.aws_region)
    batch: list[dict] = []
    sent = 0
    delay = 1.0 / max(settings.replay_events_per_second, 1)
    for payload in payloads:
        partition = str(payload.get("specimen_id") or payload.get("labevent_id") or "unknown")
        batch.append(
            {
                "Data": json.dumps(payload, default=str).encode("utf-8"),
                "PartitionKey": partition[:256],
            }
        )
        if len(batch) == 500:
            _put_records(client, settings.kinesis_stream, batch)
            sent += len(batch)
            batch = []
            time.sleep(delay * 500)
    if batch:
        _put_records(client, settings.kinesis_stream, batch)
        sent += len(batch)
    return sent
