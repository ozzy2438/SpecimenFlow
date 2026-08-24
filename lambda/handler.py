"""Kinesis → S3 stream landing. Validates payloads; quarantines malformed records.

Canonical copy lives at infra/lambda/kinesis_to_s3/handler.py (Terraform zip source).
Keep this file identical so lambda/Dockerfile and scripts/package_lambda.sh stay in sync.
"""

from __future__ import annotations

import base64
import json
import os
from datetime import UTC, datetime

import boto3

s3 = boto3.client("s3")
cw = boto3.client("cloudwatch")

BUCKET = os.environ["S3_BUCKET"]
PREFIX = os.environ.get("S3_PREFIX", "stream/lab-events/")
QUARANTINE = os.environ.get("QUARANTINE_PREFIX", "quarantine/lab-events/")


def _valid(payload: dict) -> str | None:
    if payload.get("labevent_id") in (None, "", 0):
        return "missing_labevent_id"
    if payload.get("specimen_id") in (None, ""):
        return "missing_specimen_id"
    if payload.get("itemid") in (None, ""):
        return "missing_itemid"
    source = payload.get("source_event_time") or payload.get("charttime")
    if not source:
        return "missing_source_event_time"
    return None


def handler(event, context):
    accepted: list[str] = []
    rejected: list[str] = []
    ingested = datetime.now(UTC).isoformat()
    for record in event.get("Records", []):
        try:
            payload = json.loads(base64.b64decode(record["kinesis"]["data"]))
        except (KeyError, ValueError, json.JSONDecodeError) as exc:
            rejected.append(json.dumps({"reason": "malformed_json", "error": str(exc), "ingested_at": ingested}))
            continue
        payload["lambda_ingested_at"] = ingested
        reason = _valid(payload)
        if reason:
            payload["quarantine_reason"] = reason
            rejected.append(json.dumps(payload, default=str, separators=(",", ":")))
        else:
            accepted.append(json.dumps(payload, default=str, separators=(",", ":")))

    stamp = datetime.now(UTC).strftime("%Y/%m/%d/")
    req = getattr(context, "aws_request_id", "local")
    if accepted:
        s3.put_object(
            Bucket=BUCKET,
            Key=f"{PREFIX}{stamp}{req}.jsonl",
            Body=("\n".join(accepted) + "\n").encode("utf-8"),
            ServerSideEncryption="AES256",
        )
    if rejected:
        s3.put_object(
            Bucket=BUCKET,
            Key=f"{QUARANTINE}{stamp}{req}.jsonl",
            Body=("\n".join(rejected) + "\n").encode("utf-8"),
            ServerSideEncryption="AES256",
        )
    cw.put_metric_data(
        Namespace="SpecimenFlow",
        MetricData=[
            {"MetricName": "LabEventsAccepted", "Value": len(accepted), "Unit": "Count"},
            {"MetricName": "LabEventsRejected", "Value": len(rejected), "Unit": "Count"},
        ],
    )
    return {"written": len(accepted), "rejected": len(rejected)}
