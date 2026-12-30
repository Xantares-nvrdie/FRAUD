"""Application logs use an allowlist of context keys and redact database connection URLs."""

import json
import logging
import re
from datetime import UTC, datetime

from fraud_detection.common.config import Settings

_DATABASE_URL = re.compile(r"postgres(?:ql)?(?:\+psycopg)?://\S+", re.IGNORECASE)
_CONTEXT = ("transaction_id", "batch_id", "request_id", "partition", "offset", "model_version")


class _Formatter(logging.Formatter):
    def __init__(self, as_json: bool) -> None:
        super().__init__()
        self.as_json = as_json

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds")
        context = {key: getattr(record, key) for key in _CONTEXT if hasattr(record, key)}
        message = _DATABASE_URL.sub("[REDACTED]", record.getMessage())
        if record.exc_info and record.exc_info[0]:
            # Driver exceptions can include connection parameters and query values.
            context["error_type"] = record.exc_info[0].__name__
        if self.as_json:
            return json.dumps(
                dict(
                    timestamp=timestamp,
                    level=record.levelname,
                    logger=record.name,
                    message=message,
                    **context,
                ),
                default=str,
            )
        suffix = " ".join(f"{key}={value}" for key, value in context.items())
        return f"{timestamp} | {record.levelname} | {record.name} | {message} {suffix}".rstrip()


def configure_logging(settings: Settings) -> None:
    """Configure application logs without altering Spark or library loggers."""
    logger = logging.getLogger("fraud_detection")
    logger.setLevel(settings.log_level)
    logger.propagate = False
    handler = logging.StreamHandler()
    handler.setFormatter(_Formatter(settings.log_format == "json"))
    for existing in logger.handlers[:]:
        if isinstance(existing.formatter, _Formatter):
            logger.removeHandler(existing)
            existing.close()
    logger.addHandler(handler)
