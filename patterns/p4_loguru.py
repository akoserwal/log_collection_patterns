"""
Pattern 4: Loguru — batteries-included logging
================================================
A popular alternative to stdlib logging. Zero config, sane defaults.

HOW IT WORKS:
  from loguru import logger  ← that's it, no setup needed
  logger.info("hello {name}", name="world")

  Loguru replaces the entire stdlib logging dance:
    - No getLogger / Handler / Formatter / setLevel boilerplate
    - Structured logging with .bind() and .opt(serialize=True)
    - Built-in rotation, retention, compression
    - Colorized console output by default
    - Exception catching with full traceback context

FILE ROTATION (built-in):
  logger.add("app.log", rotation="100 MB")   # rotate at 100MB
  logger.add("app.log", rotation="00:00")     # rotate at midnight
  logger.add("app.log", retention="7 days")   # delete old logs
  logger.add("app.log", compression="gz")     # compress rotated files

WHEN TO USE:
  - Rapid prototyping — zero config to start
  - Apps that need file rotation without logrotate
  - When you want structured + human-readable output with no setup

TRADEOFF:
  + Zero boilerplate — import and go
  + Built-in rotation, retention, compression
  + Beautiful console output
  + .bind() for structured context
  - Not stdlib-compatible (can't use stdlib handlers/filters)
  - Singleton logger (no per-module loggers by default)
  - Less ecosystem integration than stdlib (OTel, structlog bridge to stdlib)
"""

from loguru import logger as loguru_logger
from pathlib import Path

LOG_DIR = Path(__file__).parent.parent / "logs"
LOG_DIR.mkdir(exist_ok=True)

# Remove default stderr handler to avoid duplicates with our setup
loguru_logger.remove()


def setup_loguru():
    """Configure Loguru with console + rotating file output."""

    # --- Sink 1: Console with colors ---
    loguru_logger.add(
        sink=lambda msg: print(msg, end=""),  # custom sink function
        format="<green>{time:HH:mm:ss}</green> | "
               "<level>{level: <8}</level> | "
               "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> | "
               "{message}",
        level="INFO",
        colorize=True,
    )

    # --- Sink 2: Rotating JSON file ---
    # This is the file an agent (Fluent Bit, Filebeat) would tail.
    loguru_logger.add(
        LOG_DIR / "loguru_app.log",
        format="{message}",
        serialize=True,       # Output as JSON
        rotation="10 MB",     # Rotate when file reaches 10MB
        retention="7 days",   # Keep rotated files for 7 days
        compression="gz",     # Compress rotated files
        level="DEBUG",
    )


# Initialize
setup_loguru()


def log_with_loguru(
    method: str, path: str, status: int, duration_ms: float,
    request_id: str | None = None,
):
    """Log an HTTP request using Loguru.

    .bind() attaches structured fields to the log record.
    With serialize=True, the file output is JSON — perfect for agents.
    """

    log = loguru_logger.bind(
        method=method,
        path=path,
        status=status,
        duration_ms=duration_ms,
    )

    if request_id:
        log = log.bind(request_id=request_id)

    # Loguru uses {} format (not % format like stdlib)
    if status >= 500:
        log.error("HTTP {method} {path} → {status} ({duration_ms:.1f}ms)")
    elif status >= 400:
        log.warning("HTTP {method} {path} → {status} ({duration_ms:.1f}ms)")
    else:
        log.info("HTTP {method} {path} → {status} ({duration_ms:.1f}ms)")
