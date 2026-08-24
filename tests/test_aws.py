"""AWS session helper unit tests — no live AWS required."""

from unittest.mock import patch

from specimenflow.aws import boto3_session
from specimenflow.config import Settings


def test_env_access_key_skips_named_profile(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    settings = Settings(aws_profile="default", aws_region="ap-southeast-2")
    with patch("specimenflow.aws.boto3.Session") as session:
        boto3_session(settings)
        session.assert_called_once_with(region_name="ap-southeast-2")


def test_profile_used_when_no_env_keys(monkeypatch):
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    settings = Settings(aws_profile="default", aws_region="ap-southeast-2")
    with patch("specimenflow.aws.boto3.Session") as session:
        boto3_session(settings)
        session.assert_called_once_with(profile_name="default", region_name="ap-southeast-2")
