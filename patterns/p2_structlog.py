"""
Pattern 2: Structured logging with structlog
=============================================
The modern Python standard for production logging.

HOW IT WORKS:
  App → structlog.get_logger() → processor chain → JSON to stdout
  Agent tails stdout (or file) and ships pre-structured JSON — no regex needed.

WHY STRUCTLOG OVER STDLIB:
  - Logs are key-value pairs, not format strings
  - Every field is machine-parseable (no regex downstream)
  - Processor chain lets you enrich logs (add request_id, tenant_id)
  - Context binding: logger = logger.bind(user_id=42) carries through

PROCESSOR CHAIN (the core concept):
  event_dict → add_timestamp → add_log_level → add_caller_info → JSONRenderer
  Each processor is a function: f(logger, method_name, event_dict) → event_dict

WHEN TO USE:
  - Any production service (this is the default choice)
  - Microservices where you need correlation IDs across services
  - When your log platform expects JSON (Elasticsearch, Datadog, etc.)

TRADEOFF:
  + Machine-parseable from the start — no regex parsing downstream
  + Context binding eliminates repetitive fields
  + Composable processor chain
  - Extra dependency (structlog)
  - Team must learn key=value style instead of format strings
"""

import structlog


def setup_structlog():
    """Configure structlog with a production-ready processor chain."""
    structlog.configure(
        processors=[
            # --- Processor chain explained ---

            # 1. Add context from contextvars (set per-request)
            structlog.contextvars.merge_contextvars,

            # 2. Filter by log level (like stdlib)
            structlog.stdlib.filter_by_level,

            # 3. Add logger name
            structlog.stdlib.add_logger_name,

            # 4. Add log level as a field
            structlog.stdlib.add_log_level,

            # 5. Add timestamp in ISO format
            structlog.processors.TimeStamper(fmt="iso"),

            # 6. Add caller info (file, line, function)
            structlog.processors.CallsiteParameterAdder(
                [
                    structlog.processors.CallsiteParameter.FILENAME,
                    structlog.processors.CallsiteParameter.FUNC_NAME,
                    structlog.processors.CallsiteParameter.LINENO,
                ],
            ),

            # 7. If there's an exception, format it
            structlog.processors.format_exc_info,

            # 8. Final step: render to JSON
            # In dev, you can swap this with ConsoleRenderer for colors
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


# Initialize on import
setup_structlog()

# --- Usage example ---
struct_logger = structlog.get_logger("logplatform")


def log_with_structlog(
    method: str, path: str, status: int, duration_ms: float,
    request_id: str | None = None, tenant_id: str | None = None,
):
    """Log an HTTP request using structlog.

    Notice: every field is a named key — no format strings, no regex needed.
    """
    log = struct_logger.bind(
        method=method,
        path=path,
        status=status,
        duration_ms=duration_ms,
    )

    # Optional context fields
    if request_id:
        log = log.bind(request_id=request_id)
    if tenant_id:
        log = log.bind(tenant_id=tenant_id)

    # Output example:
    # {"method":"GET","path":"/api/orders/42","status":200,"duration_ms":12.3,
    #  "request_id":"req-abc","timestamp":"2024-01-15T10:30:00Z","level":"info",
    #  "event":"http_request"}

    if status >= 500:
        log.error("http_request", error="server_error")
    elif status >= 400:
        log.warning("http_request", error="client_error")
    else:
        log.info("http_request")
