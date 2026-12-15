"""Log lines with a real severity and the fields an operator filters on.

In a serverless container plain stdout lands in Cloud Logging as DEFAULT, so an
alert sink filtering on `severity>=ERROR` never fires. A JSON line with a
`severity` field is parsed into a proper log entry; locally the same setup can
print plain text instead.

`run_id` and `collector` go into `logging.googleapis.com/labels`, which Cloud
Logging indexes, so one run's lines are one filter away. Per-line facts
(`account_id`, `failure_class`, `event`, `attempt`) come from `extra=` and stay
top-level fields of the JSON payload, where log-based metrics can count them.
"""

from __future__ import annotations

import contextvars
import json
import logging
import sys
from collections.abc import Iterator
from contextlib import contextmanager

_context: contextvars.ContextVar[dict[str, str] | None] = contextvars.ContextVar("log_context", default=None)
LABELS = ("run_id", "collector")
FIELDS = ("account_id", "failure_class", "event", "attempt", "model")


@contextmanager
def bound(**fields: str) -> Iterator[None]:
    """Attach fields to every log line written inside the block."""
    token = _context.set({**(_context.get() or {}), **fields})
    try:
        yield
    finally:
        _context.reset(token)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "severity": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        context = _context.get() or {}
        labels = {k: context[k] for k in LABELS if k in context}
        if labels:
            payload["logging.googleapis.com/labels"] = labels
        for key in FIELDS:
            value = getattr(record, key, None)
            if value is not None:
                payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


def setup_logging(level: int = logging.INFO, *, json_lines: bool = True) -> None:
    handler = logging.StreamHandler(sys.stdout)
    if json_lines:
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter("%(levelname)-7s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
