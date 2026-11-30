"""Write one JSON record per coordinator action and carry poll or job IDs through nested calls."""

import json
import logging
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime

_context = ContextVar("coordinator_log_context", default={})


@contextmanager
def activity_context(**fields):
    token = _context.set({**_context.get(), **fields})
    try:
        yield
    finally:
        _context.reset(token)


class ActivityLog(logging.LoggerAdapter):
    """Accept explicit operational fields; keep provider messages and credentials out of logs."""

    def __init__(self, component: str):
        super().__init__(logging.getLogger(component), {})

    def process(self, msg, kwargs):
        return msg, {"extra": {"activity": {**_context.get(), **kwargs}}}


class ActivityFormatter(logging.Formatter):
    def format(self, record):
        entry = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "component": record.name,
            "event": record.getMessage(),
            **getattr(record, "activity", {}),
        }
        return json.dumps(entry, ensure_ascii=True)


def configure_logging(level: str):
    """Configure the application's stdout stream independently of Uvicorn and SDK loggers."""
    logger = logging.getLogger("coordinator")
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(ActivityFormatter())
    logger.handlers[:] = [handler]
    logger.setLevel(level)
    logger.propagate = False
