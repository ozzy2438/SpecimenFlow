"""AWS session helper. Env credentials win so Compose/CI/exported SSO work."""

from __future__ import annotations

import os

import boto3

from specimenflow.config import Settings, get_settings


def boto3_session(settings: Settings | None = None) -> boto3.Session:
    cfg = settings or get_settings()
    if os.environ.get("AWS_ACCESS_KEY_ID"):
        return boto3.Session(region_name=cfg.aws_region)
    profile = cfg.aws_profile or None
    return boto3.Session(profile_name=profile, region_name=cfg.aws_region)
