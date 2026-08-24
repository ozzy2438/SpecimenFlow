from __future__ import annotations

import csv
import gzip
import json
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import ClientError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from specimenflow.config import Settings, get_settings
from specimenflow.ingest.validate import ValidationError, validate_lab_event
from specimenflow.logging import get_logger

log = get_logger("specimenflow.replay")

PUT_BATCH = 500


def _kinesis(settings: Settings):
    session = boto3.Session(profile_name=settings.aws_profile, region_name=settings.aws_region)
    return session.client("kinesis")


def iter_labevents(path: Path, max_records: int | None = None) -> Iterator[dict[str, Any]]:
    opener = gzip.open if path.suffix == ".gz" or path.name.endswith(".csv.gz") else open
    with opener(path, "rt", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for i, row in enumerate(reader, start=1):
            yield row
            if max_records is not None and i >= max_records:
                return


@retry(
    retry=retry_if_exception_type(ClientError),
    wait=wait_exponential(multiplier=0.5, min=1, max=20),
    stop=stop_after_attempt(6),
    reraise=True,
)
def _put_records(client, stream: str, records: list[dict[str, Any]]) -> dict[str, Any]:
    return client.put_records(StreamName=stream, Records=records)


def replay_labevents(
    settings: Settings | None = None,
    source_path: Path | None = None,
    max_records: int | None = None,
    rate_per_sec: float | None = None,
) -> dict[str, int]:
    """
    Replay historical laboratory events onto Kinesis.

    source_event_time stays the original charttime. replay_event_time is wall-clock now.
    """
    settings = settings or get_settings()
    path = source_path or (Path(settings.mimic_demo_dir) / "hosp" / "labevents.csv.gz")
    limit = max_records if max_records is not None else settings.replay_max_records
    rate = rate_per_sec if rate_per_sec is not None else settings.replay_rate_per_sec
    client = _kinesis(settings)

    sent = 0
    quarantined = 0
    failed = 0
    batch: list[dict[str, Any]] = []
    started = time.monotonic()

    def flush() -> None:
        nonlocal sent, failed, batch
        if not batch:
            return
        response = _put_records(client, settings.kinesis_stream, batch)
        failed += int(response.get("FailedRecordCount") or 0)
        sent += len(batch) - int(response.get("FailedRecordCount") or 0)
        retries = [
            rec for rec, orig in zip(response.get("Records", []), batch, strict=False)
            if rec.get("ErrorCode")
        ]
        if retries:
            log.warning("kinesis_partial_failure", extra={"failed": len(retries)})
            # simple bounded retry of failed payload indexes
            time.sleep(0.5)
            retry_batch = [batch[i] for i, rec in enumerate(response.get("Records", [])) if rec.get("ErrorCode")]
            if retry_batch:
                response2 = _put_records(client, settings.kinesis_stream, retry_batch)
                recovered = len(retry_batch) - int(response2.get("FailedRecordCount") or 0)
                failed -= recovered
                sent += recovered
        batch = []

    min_interval = 1.0 / rate if rate and rate > 0 else 0.0
    last = time.monotonic()

    for row in iter_labevents(path, max_records=limit):
        replay_now = datetime.now(UTC).isoformat()
        row = dict(row)
        row["source_event_time"] = row.get("charttime")
        row["replay_event_time"] = replay_now
        try:
            event = validate_lab_event(row)
        except ValidationError as exc:
            quarantined += 1
            log.info("replay_skip_invalid", extra={"reason": exc.reason, "field": exc.field})
            continue
        payload = {**event, "replay_event_time": replay_now}
        partition_key = str(event["specimen_id"])
        batch.append({"Data": json.dumps(payload, default=str).encode("utf-8"), "PartitionKey": partition_key})
        if min_interval:
            wait = min_interval - (time.monotonic() - last)
            if wait > 0:
                time.sleep(wait)
            last = time.monotonic()
        if len(batch) >= PUT_BATCH:
            flush()
            if sent and sent % 5000 == 0:
                log.info("replay_progress", extra={"sent": sent, "elapsed_s": round(time.monotonic() - started, 2)})

    flush()
    result = {
        "sent": sent,
        "quarantined_at_source": quarantined,
        "kinesis_failed": failed,
        "elapsed_s": round(time.monotonic() - started, 2),
    }
    log.info("replay_complete", extra=result)
    return result
