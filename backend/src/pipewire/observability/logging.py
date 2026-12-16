"""Structured JSON logging and token redaction."""

from __future__ import annotations

import json
import logging
import re
import sys
import time
from typing import Any

_QUERY_TOKEN_RE = re.compile(r"([?&]token=)[^&\s\"']+", re.IGNORECASE)
_BEARER_TOKEN_RE = re.compile(r"(Bearer\s+)[^\s\"',]+", re.IGNORECASE)


def redact_tokens(text: str) -> str:
    """Redact query-string tokens and Authorization Bearer values from log text."""
    text = _QUERY_TOKEN_RE.sub(r"\1[REDACTED]", text)
    text = _BEARER_TOKEN_RE.sub(r"\1[REDACTED]", text)
    return text


class TokenRedactionFilter(logging.Filter):
    """Logging filter that strips secrets from log messages and arguments."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:
            rendered = str(record.msg)
        record.msg = redact_tokens(rendered)
        record.args = None
        return True


class JsonFormatter(logging.Formatter):
    """Formats log records as single-line JSON with redacted messages."""

    def format(self, record: logging.LogRecord) -> str:
        message = redact_tokens(record.getMessage())
        payload: dict[str, Any] = {
            "ts": round(record.created if record.created else time.time(), 6),
            "level": record.levelname,
            "logger": record.name,
            "message": message,
        }
        stream_id = getattr(record, "stream_id", None)
        if stream_id is not None:
            payload["stream_id"] = stream_id
        error_code = getattr(record, "error_code", None)
        if error_code is not None:
            payload["error_code"] = error_code
        if record.exc_info:
            payload["exc_info"] = redact_tokens(self.formatException(record.exc_info))
        return json.dumps(payload, separators=(",", ":"))


def configure_logging(level: str = "INFO") -> None:
    """Configure root logging with JSON formatting and token redaction."""
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    handler.addFilter(TokenRedactionFilter())
    root.handlers.clear()
    root.addHandler(handler)
