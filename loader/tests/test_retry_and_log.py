import json
import logging

import pytest

from datalab_loader.log import JsonFormatter
from datalab_loader.retry import retry


def test_retry_backs_off_exponentially_then_succeeds() -> None:
    delays: list[float] = []
    calls = iter([ConnectionError(), ConnectionError(), "ok"])

    def flaky() -> str:
        value = next(calls)
        if isinstance(value, Exception):
            raise value
        return str(value)

    result = retry(
        flaky,
        attempts=3,
        base_delay=0.5,
        retry_on=(ConnectionError,),
        what="t",
        sleep=delays.append,
    )
    assert result == "ok"
    assert delays == [0.5, 1.0]


def test_retry_gives_up_and_never_retries_other_errors() -> None:
    def boom() -> None:
        raise ValueError("bad")

    with pytest.raises(ValueError):
        retry(boom, attempts=5, base_delay=0, retry_on=(ConnectionError,), what="t", sleep=print)


def test_json_logs_carry_fields_and_redact_secrets() -> None:
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "hello", None, None)
    record.fields = {"table": "accounts", "postgres_password": "s3cr3t"}
    payload = json.loads(JsonFormatter().format(record))
    assert payload["msg"] == "hello"
    assert payload["table"] == "accounts"
    assert payload["postgres_password"] == "***"  # noqa: S105 - the redaction marker
