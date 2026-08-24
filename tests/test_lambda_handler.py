"""Lambda handler unit tests — no AWS account required."""

from __future__ import annotations

import base64
import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

HANDLER = Path(__file__).resolve().parents[1] / "infra" / "lambda" / "kinesis_to_s3" / "handler.py"


def _load_handler(monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "specimenflow-test")
    mock_s3 = MagicMock()
    mock_cw = MagicMock()

    def fake_client(service, *args, **kwargs):
        if service == "s3":
            return mock_s3
        return mock_cw

    with patch("boto3.client", side_effect=fake_client):
        spec = importlib.util.spec_from_file_location("kinesis_to_s3_handler", HANDLER)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    return mod, mock_s3, mock_cw


def _kinesis_event(payloads: list[dict]) -> dict:
    records = []
    for payload in payloads:
        records.append(
            {
                "kinesis": {
                    "data": base64.b64encode(json.dumps(payload).encode()).decode(),
                    "partitionKey": str(payload.get("specimen_id") or "x"),
                    "sequenceNumber": "1",
                }
            }
        )
    return {"Records": records}


def test_lambda_writes_accepted_and_quarantine(monkeypatch):
    mod, mock_s3, mock_cw = _load_handler(monkeypatch)
    event = _kinesis_event(
        [
            {
                "labevent_id": 1,
                "specimen_id": 9,
                "itemid": 50868,
                "charttime": "2180-01-01 08:00:00",
                "source_event_time": "2180-01-01 08:00:00",
                "replay_event_time": "2026-08-24T08:00:00+00:00",
            },
            {
                "labevent_id": None,
                "specimen_id": 9,
                "itemid": 50868,
            },
        ]
    )
    result = mod.handler(event, type("C", (), {"aws_request_id": "req-1"})())
    assert result["written"] == 1
    assert result["rejected"] == 1
    keys = [call.kwargs["Key"] for call in mock_s3.put_object.call_args_list]
    assert any(k.startswith("stream/lab-events/") for k in keys)
    assert any(k.startswith("quarantine/lab-events/") for k in keys)
    mock_cw.put_metric_data.assert_called()
    namespace = mock_cw.put_metric_data.call_args.kwargs["Namespace"]
    assert namespace == "SpecimenFlow"


def test_lambda_rejects_malformed_json(monkeypatch):
    mod, mock_s3, _mock_cw = _load_handler(monkeypatch)
    event = {
        "Records": [
            {
                "kinesis": {
                    "data": base64.b64encode(b"not-json").decode(),
                    "partitionKey": "x",
                    "sequenceNumber": "2",
                }
            }
        ]
    }
    result = mod.handler(event, type("C", (), {"aws_request_id": "req-2"})())
    assert result["written"] == 0
    assert result["rejected"] == 1
    keys = [call.kwargs["Key"] for call in mock_s3.put_object.call_args_list]
    assert any("quarantine/lab-events/" in k for k in keys)


@pytest.mark.parametrize("missing", ["labevent_id", "specimen_id", "itemid"])
def test_lambda_requires_business_keys(monkeypatch, missing):
    mod, _s3, _cw = _load_handler(monkeypatch)
    payload = {
        "labevent_id": 1,
        "specimen_id": 2,
        "itemid": 3,
        "source_event_time": "2180-01-01 00:00:00",
    }
    payload[missing] = None
    result = mod.handler(_kinesis_event([payload]), type("C", (), {"aws_request_id": "req-3"})())
    assert result["rejected"] == 1
    assert result["written"] == 0


def test_lambda_package_matches_terraform_source():
    root = Path(__file__).resolve().parents[1]
    packaged = (root / "lambda" / "handler.py").read_text()
    terraform = (root / "infra" / "lambda" / "kinesis_to_s3" / "handler.py").read_text()
    assert packaged == terraform
