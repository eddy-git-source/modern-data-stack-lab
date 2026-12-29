"""Structured JSON logs: one JSON object per line, extra fields under `extra={"fields": {...}}`."""

import json
import logging
from datetime import UTC, datetime

_SECRET_HINTS = ("password", "passphrase", "secret", "token", "private_key")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            payload.update({k: _redact(k, v) for k, v in fields.items()})
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def _redact(key: str, value: object) -> object:
    """Defence in depth: never print a value whose key looks like a secret."""
    return "***" if any(hint in key.lower() for hint in _SECRET_HINTS) else value


def configure(level: int = logging.INFO) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
