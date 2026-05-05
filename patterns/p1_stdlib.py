"""
Pattern 1: Python stdlib logging
=================================
The most basic pattern. Every Python app has it.

HOW IT WORKS:
  App → logging.getLogger() → Handler → File/Stdout
  Agent (Fluent Bit, Filebeat) tails the file and ships it.

WHEN TO USE:
  - Simple apps, small teams
  - When you already have a log shipping agent on the host
  - When you don't need structured fields beyond message + level

TRADEOFF:
  + Zero dependencies — stdlib only
  + Every Python dev knows it
  - Unstructured by default (regex parsing needed downstream)
  - Adding context (request_id, user_id) requires LoggerAdapter or filters
"""

import logging
import os
from logging.handlers import RotatingFileHandler
from pathlib import Path

LOG_DIR = Path(__file__).parent.parent / "logs"
LOG_DIR.mkdir(exist_ok=True)


def setup_stdlib_logging() -> logging.Logger:
    """Configure stdlib logging with both file and console handlers."""
    logger = logging.getLogger("logplatform")
    logger.setLevel(logging.DEBUG)

    # Avoid adding handlers multiple times on reload
    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        # This format is parseable by most agents (Fluent Bit, Filebeat)
        # Pattern: timestamp level logger message
        fmt="%(asctime)s %(levelname)-8s [%(name)s] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    # --- Handler 1: Console (stdout) ---
    # In containers, stdout is the standard. Docker/K8s capture it automatically.
    console = logging.StreamHandler()
    console.setLevel(logging.INFO)
    console.setFormatter(formatter)
    logger.addHandler(console)

    # --- Handler 2: Rotating file ---
    # Classic pattern for VMs. Agent (Filebeat/Fluent Bit) tails this file.
    # maxBytes=10MB, backupCount=5 → keeps last 50MB
    file_handler = RotatingFileHandler(
        LOG_DIR / "app.log",
        maxBytes=10 * 1024 * 1024,
        backupCount=5,
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger


# --- Usage example ---
stdlib_logger = setup_stdlib_logging()


def log_with_stdlib(method: str, path: str, status: int, duration_ms: float):
    """Log an HTTP request using stdlib logging."""

    # The limitation: context is jammed into the message string.
    # Downstream agents must regex-parse "method=GET path=/api/orders" etc.
    stdlib_logger.info(
        "method=%s path=%s status=%d duration_ms=%.1f",
        method, path, status, duration_ms,
    )

    if status >= 500:
        stdlib_logger.error(
            "Server error: method=%s path=%s status=%d", method, path, status
        )
