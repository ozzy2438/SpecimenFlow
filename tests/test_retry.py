"""Retry/backoff behaviour for transient database and S3 failures."""

from __future__ import annotations

from unittest.mock import MagicMock

import psycopg
import pytest
from botocore.exceptions import ClientError
from tenacity import nap

from specimenflow.config import Settings
from specimenflow.db import connect
from specimenflow.load.s3_processed import get_object_bytes


@pytest.fixture(autouse=True)
def _no_retry_sleep(monkeypatch):
    monkeypatch.setattr(nap, "sleep", lambda _seconds: None)
    monkeypatch.setattr("time.sleep", lambda _seconds: None)


def test_connect_retries_then_succeeds(monkeypatch):
    attempts = {"n": 0}
    mock_conn = MagicMock()

    def flaky(*_args, **_kwargs):
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise psycopg.OperationalError("connection refused")
        return mock_conn

    monkeypatch.setattr("specimenflow.db.psycopg.connect", flaky)
    settings = Settings(postgres_host="localhost", postgres_port=55470)
    conn = connect(settings)
    assert conn is mock_conn
    assert attempts["n"] == 3
    mock_conn.execute.assert_called_with("SET TIME ZONE 'UTC'")


def test_connect_gives_up_after_retries(monkeypatch):
    def always_fail(*_args, **_kwargs):
        raise psycopg.OperationalError("timed out")

    monkeypatch.setattr("specimenflow.db.psycopg.connect", always_fail)
    settings = Settings(postgres_host="localhost", postgres_port=1)
    with pytest.raises(psycopg.OperationalError, match="timed out"):
        connect(settings)


def test_s3_get_object_retries_on_client_error():
    s3 = MagicMock()
    err = ClientError(
        {"Error": {"Code": "SlowDown", "Message": "slow"}},
        "GetObject",
    )
    s3.get_object.side_effect = [
        err,
        err,
        {"Body": MagicMock(read=lambda: b'{"ok":true}\n')},
    ]
    body = get_object_bytes(s3, "bucket", "stream/lab-events/a.jsonl")
    assert body == b'{"ok":true}\n'
    assert s3.get_object.call_count == 3
