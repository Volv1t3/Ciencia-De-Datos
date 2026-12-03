"""Structured JSON logs with context-local MDC, persisted separately from transaction data."""
import contextvars
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import logging
from logging.handlers import TimedRotatingFileHandler
import os
from pathlib import Path
import sys

_CONTEXT = contextvars.ContextVar("operational_mdc", default={})

def current_context():
    return dict(_CONTEXT.get())

@contextmanager
def bind_context(**fields):
    token = _CONTEXT.set({**_CONTEXT.get(), **{k:v for k,v in fields.items() if v is not None}})
    try:
        yield
    finally:
        _CONTEXT.reset(token)

class JsonFormatter(logging.Formatter):
    def __init__(self, service):
        super().__init__()
        self.service = service

    def format(self, entry):
        value = {"timestamp": datetime.fromtimestamp(entry.created, timezone.utc).isoformat(),
                 "level": entry.levelname, "service": self.service,
                 "logger": entry.name, "event": entry.getMessage(), "mdc": current_context()}
        for name in ("status", "method", "route", "latency_ms", "input_sha256", "rows", "error_type", "alert", "scenario", "batch_id"):
            if hasattr(entry, name):
                value[name] = getattr(entry, name)
        if entry.exc_info:
            value["error_type"] = entry.exc_info[0].__name__
        return json.dumps(value, ensure_ascii=False, allow_nan=False)

class DurableHandler(TimedRotatingFileHandler):
    def emit(self, entry):
        super().emit(entry)
        if self.stream:
            self.flush()
            os.fsync(self.stream.fileno())

def configure_logging(service, directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("pset4." + service)
    # Application lifespan/tests can configure repeatedly; never duplicate handlers.
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    formatter = JsonFormatter(service)
    file = DurableHandler(directory / (service + ".jsonl"), when="midnight", utc=True, backupCount=30)
    console = logging.StreamHandler(sys.stdout)
    for handler in (file, console):
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if service == "api":
        for name in ("uvicorn.error", "uvicorn.access"):
            server_logger = logging.getLogger(name)
            server_logger.handlers = list(logger.handlers)
            server_logger.setLevel(logging.INFO)
            server_logger.propagate = False
    return logger
