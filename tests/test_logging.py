import json
import logging

from specimenflow.logging import JsonFormatter, configure_logging, get_logger


def test_passwords_are_redacted_from_structured_logs(capsys):
    configure_logging("INFO")
    log = get_logger("specimenflow.test")
    log.info("connecting", extra={"postgres_password": "super-secret", "s3_bucket": "ok-bucket"})
    captured = capsys.readouterr().out.strip().splitlines()[-1]
    payload = json.loads(captured)
    assert payload["postgres_password"] == "[redacted]"
    assert payload["s3_bucket"] == "ok-bucket"
    assert "super-secret" not in captured


def test_formatter_redacts_authorization_header():
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="t",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="auth",
        args=(),
        exc_info=None,
    )
    record.authorization = "Bearer abc"
    rendered = json.loads(formatter.format(record))
    assert rendered["authorization"] == "[redacted]"
