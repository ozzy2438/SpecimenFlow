"""Immutable raw landing to local disk and optional S3."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from pathlib import Path

import boto3
from tenacity import retry, stop_after_attempt, wait_exponential_jitter

from specimenflow.config import Settings, get_settings
from specimenflow.logging import get_logger

log = get_logger(__name__)


def _s3_client(settings: Settings):
    session = boto3.Session(profile_name=settings.aws_profile or None, region_name=settings.aws_region)
    return session.client("s3", region_name=settings.aws_region)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


@retry(stop=stop_after_attempt(5), wait=wait_exponential_jitter(initial=0.5, max=8))
def _put_object(client, bucket: str, key: str, path: Path) -> None:
    extra = {"ServerSideEncryption": "AES256"}
    client.upload_file(str(path), bucket, key, ExtraArgs=extra)


def land_files(
    source_dir: Path,
    settings: Settings | None = None,
) -> list[dict]:
    """Copy gzip extracts to data/raw/landed and optionally to s3://bucket/raw/..."""
    cfg = settings or get_settings()
    files = sorted(source_dir.glob("*.csv.gz")) or sorted(source_dir.glob("*.csv"))
    if not files:
        raise FileNotFoundError(f"No csv.gz files in {source_dir}")

    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    local_root = cfg.data_dir / "landed" / stamp
    local_root.mkdir(parents=True, exist_ok=True)

    client = None
    if cfg.s3_bucket:
        client = _s3_client(cfg)

    results: list[dict] = []
    for path in files:
        checksum = sha256_file(path)
        dest = local_root / path.name
        dest.write_bytes(path.read_bytes())
        key = f"raw/mimic-iv-demo/{cfg.mimic_version}/{stamp}/{path.name}"
        landed = {
            "file": path.name,
            "bytes": path.stat().st_size,
            "sha256": checksum,
            "local_path": str(dest),
            "s3_key": None,
        }
        if client is not None:
            try:
                _put_object(client, cfg.s3_bucket, key, path)
                landed["s3_key"] = key
            except Exception as exc:  # noqa: BLE001 — local mode continues; kinesis mode fails
                log.error("s3_land_failed", extra={"file": path.name, "error": str(exc)})
                if cfg.replay_mode == "kinesis":
                    raise
                landed["s3_error"] = str(exc)[:300]

        results.append(landed)
        log.info("landed_file", extra=landed)
    return results
