"""Structured KAIROS operational log (Morning Setup upload, WS arm) — never logs secrets.

Lines propagate to the root app log and, once ``configure_ops_log_file`` is called at
app startup, also to a rotating ``kairos_ops.log`` in the app log directory (the
``/app/logs`` named volume in the twcto_docker stack, which survives image rebuilds).
"""

from __future__ import annotations

import logging
import os
import re
from logging.handlers import RotatingFileHandler
from typing import Any, Optional

OPS_LOGGER_NAME = "kairos.ops"
_ops_logger = logging.getLogger(OPS_LOGGER_NAME)
_file_handler: Optional[logging.Handler] = None

_SECRET_PATTERNS = (
    re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._\-]+"),
    re.compile(r"(?i)((?:access_?token|api_?key|api_?secret|password|secret|token)\s*[=:]\s*)[^\s&,;'\"]+"),
    re.compile(r"eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]+"),
)


def redact(value: Any, limit: int = 300) -> Optional[str]:
    if value is None:
        return None
    s = str(value)
    for pat in _SECRET_PATTERNS:
        if pat.groups:
            s = pat.sub(lambda m: m.group(1) + "***", s)
        else:
            s = pat.sub("***", s)
    return s[:limit]


def configure_ops_log_file(log_dir: str) -> Optional[str]:
    """Attach a rotating file handler once (idempotent). Returns the file path."""
    global _file_handler
    if _file_handler is not None:
        return getattr(_file_handler, "baseFilename", None)
    os.makedirs(log_dir, exist_ok=True)
    path = os.path.join(log_dir, "kairos_ops.log")
    handler = RotatingFileHandler(path, maxBytes=10 * 1024 * 1024, backupCount=14, encoding="utf-8")
    handler.setLevel(logging.INFO)
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(message)s", datefmt="%Y-%m-%d %H:%M:%S%z")
    )
    _ops_logger.addHandler(handler)
    _ops_logger.setLevel(logging.INFO)
    _file_handler = handler
    return path


def _fmt(v: Any) -> str:
    if v is None:
        return "-"
    s = redact(v, limit=200) or "-"
    return f'"{s}"' if (" " in s or "=" in s) else s


def ops_event(event: str, level: int = logging.INFO, **fields: Any) -> None:
    """Emit ``kairos_ops event=<event> k=v ...`` (values redacted / truncated)."""
    parts = [f"event={event}"] + [f"{k}={_fmt(v)}" for k, v in fields.items()]
    _ops_logger.log(level, "kairos_ops " + " ".join(parts))
