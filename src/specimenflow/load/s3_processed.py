from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

import boto3
from botocore.exceptions import ClientError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from specimenflow.config import Settings, get_settings
from specimenflow.logging import get_logger

log = get_logger("specimenflow.s3")


def session(settings: Settings):
    return boto3.Session(profile_name=settings.aws_profile, region_name=settings.aws_region)


@retry(
    retry=retry_if_exception_type(ClientError),
    wait=wait_exponential(multiplier=0.5, min=1, max=20),
    stop=stop_after_attempt(5),
    reraise=True,
)
def get_object_bytes(s3, bucket: str, key: str) -> bytes:
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def list_keys(s3, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    token = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kwargs)
        for obj in resp.get("Contents") or []:
            keys.append(obj["Key"])
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return keys


def iter_processed_lab_events(settings: Settings | None = None) -> Iterable[dict[str, Any]]:
    settings = settings or get_settings()
    s3 = session(settings).client("s3")
    keys = list_keys(s3, settings.s3_bucket, settings.processed_prefix)
    log.info("listing_processed", extra={"count": len(keys)})
    for key in keys:
        if not (key.endswith(".jsonl") or key.endswith(".json")):
            continue
        body = get_object_bytes(s3, settings.s3_bucket, key)
        text = body.decode("utf-8")
        if key.endswith(".json") and not key.endswith(".jsonl"):
            payload = json.loads(text)
            if isinstance(payload, list):
                yield from payload
            else:
                yield payload
            continue
        for line in text.splitlines():
            if line.strip():
                yield json.loads(line)
