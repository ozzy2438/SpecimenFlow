from __future__ import annotations

import base64
import json
import os
from datetime import datetime, timezone
from typing import Any

import boto3

from specimenflow.ingest.validate import ValidationError, validate_lab_event

s3 = boto3.client("s3")
cloudwatch = boto3.client("cloudwatch")

BUCKET = os.environ.get("S3_BUCKET", "")
PROCESSED_PREFIX = os.environ.get("PROCESSED_PREFIX", "stream/lab_events/")
QUARANTINE_PREFIX = os.environ.get("QUARANTINE_PREFIX", "quarantine/lab_events/")


def _put_jsonl(prefix: str, name: str, rows: list[dict[str, Any]]) -> str | None:
    if not rows:
        return None
    key = f"{prefix}{name}.jsonl"
    body = "\n".join(json.dumps(row, default=str) for row in rows).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/x-ndjson")
    return key


def _emit(accepted: int, rejected: int) -> None:
    cloudwatch.put_metric_data(
        Namespace="SpecimenFlow",
        MetricData=[
            {"MetricName": "LabEventsAccepted", "Value": accepted, "Unit": "Count"},
            {"MetricName": "LabEventsRejected", "Value": rejected, "Unit": "Count"},
        ],
    )


def handler(event, _context):
    ingested_at = datetime.now(timezone.utc).isoformat()
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    shard = "unknown"
    seq = "batch"

    for record in event.get("Records", []):
        kinesis = record.get("kinesis") or {}
        shard = kinesis.get("partitionKey") or shard
        seq = kinesis.get("sequenceNumber") or seq
        try:
            payload = json.loads(base64.b64decode(kinesis["data"]))
        except Exception as exc:  # noqa: BLE001
            rejected.append({"reason": "malformed_json", "error": str(exc), "ingested_at": ingested_at})
            continue
        try:
            event_row = validate_lab_event(payload)
            event_row["ingested_at"] = ingested_at
            event_row["replay_event_time"] = payload.get("replay_event_time") or event_row.get("replay_event_time")
            accepted.append(event_row)
        except ValidationError as exc:
            rejected.append(
                {
                    "reason": exc.reason,
                    "field": exc.field,
                    "payload": payload,
                    "ingested_at": ingested_at,
                }
            )

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    _put_jsonl(PROCESSED_PREFIX, f"dt={stamp[:8]}/accepted-{stamp}-{seq[-8:]}", accepted)
    _put_jsonl(QUARANTINE_PREFIX, f"dt={stamp[:8]}/rejected-{stamp}-{seq[-8:]}", rejected)
    _emit(len(accepted), len(rejected))
    return {"accepted": len(accepted), "rejected": len(rejected)}
