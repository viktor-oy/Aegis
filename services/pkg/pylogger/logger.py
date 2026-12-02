import json
import logging
import os
import sys
from typing import Any

# LogRecord's own attributes, anything else came in via extra=
_STANDARD_ATTRS = {
    "name",
    "msg",
    "args",
    "levelname",
    "levelno",
    "pathname",
    "filename",
    "module",
    "exc_info",
    "exc_text",
    "stack_info",
    "lineno",
    "funcName",
    "created",
    "msecs",
    "relativeCreated",
    "thread",
    "threadName",
    "processName",
    "process",
    "message",
    "taskName",
    "component",
    "event",
    # uvicorn's colored copy of msg
    "color_message",
}


def _component_and_event(record: logging.LogRecord) -> tuple[str, str]:
    # library records (aiokafka, uvicorn, httpx) carry neither; name them after their package
    component = getattr(record, "component", None) or record.name.split(".")[0]
    event = getattr(record, "event", None) or "LIBRARY_LOG"
    return component.upper(), event.upper()


class AegisDevFormatter(logging.Formatter):
    def __init__(self, instance_id: str | None = None, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.instance_id = instance_id

    def format(self, record: logging.LogRecord) -> str:
        component, event = _component_and_event(record)

        # formatTime has no milliseconds
        time_str = self.formatTime(record, "%Y-%m-%d %H:%M:%S") + f".{int(record.msecs):03d}"
        levelname = "WARN" if record.levelname == "WARNING" else record.levelname
        level_str = f"[{levelname:<5}]"

        prefix = f"{time_str} {level_str}"
        if self.instance_id:
            prefix += f" [{self.instance_id}]"

        prefix += f" [{component:<15}] [{event:<15}]"

        msg = f'msg="{record.getMessage()}"'

        extras = []
        for key, value in record.__dict__.items():
            if key not in _STANDARD_ATTRS and not key.startswith("_"):
                extras.append(f'{key}="{value}"')

        if extras:
            msg += " " + " ".join(extras)

        return f"{prefix} | {msg}"


class AegisJsonFormatter(logging.Formatter):
    def __init__(self, instance_id: str | None = None, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.instance_id = instance_id

    def format(self, record: logging.LogRecord) -> str:
        log_record: dict[str, Any] = {
            "time": self.formatTime(record, "%Y-%m-%dT%H:%M:%S") + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "msg": record.getMessage(),
        }

        log_record["component"], log_record["event"] = _component_and_event(record)

        if self.instance_id:
            log_record["instance_id"] = self.instance_id

        for key, value in record.__dict__.items():
            if key not in _STANDARD_ATTRS and not key.startswith("_"):
                log_record[key] = value

        if record.exc_info:
            log_record["exc_info"] = self.formatException(record.exc_info)

        return json.dumps(log_record)


def setup_logger(debug: bool = False) -> logging.Logger:
    instance_id = os.environ.get("AEGIS_CP_ID") or os.environ.get("AEGIS_WORKER_ID")
    if not instance_id:
        import socket

        instance_id = socket.gethostname()

    level = logging.DEBUG if debug else logging.INFO
    root_logger = logging.getLogger()

    # Remove any existing handlers
    if root_logger.hasHandlers():
        root_logger.handlers.clear()

    root_logger.setLevel(level)
    handler = logging.StreamHandler(sys.stdout)

    fmt = os.environ.get("LOG_FORMAT", "text")
    if fmt.lower() == "json":
        handler.setFormatter(AegisJsonFormatter(instance_id=instance_id))
    else:
        handler.setFormatter(AegisDevFormatter(instance_id=instance_id))

    root_logger.addHandler(handler)
    return root_logger


logger = setup_logger(os.environ.get("AEGIS_DEBUG", "false").lower() == "true")
