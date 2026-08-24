"""Read Lambda-written stream/quarantine JSONL from S3. Retry on transient errors."""

from __future__ import annotations

from typing import Any

import boto3
from botocore.exceptions import ClientError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from specimenflow.config import Settings, get_settings
from specimenflow.logging import get_logger

log = get_logger("specimenflow.s3")


def session(settings: Settings | None = None):
    cfg = settings or get_settings()
    return boto3.Session(profile_name=cfg.aws_profile or None, region_name=cfg.aws_region)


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
    log.info("listed_s3_prefix", extra={"bucket": bucket, "prefix": prefix, "count": len(keys)})
    return keys
