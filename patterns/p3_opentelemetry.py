"""
Pattern 3: OpenTelemetry SDK
=============================
The vendor-neutral observability standard. Logs + Traces + Metrics in one SDK.

HOW IT WORKS:
  App → OTel LoggerProvider → LogRecordProcessor → OTLP Exporter → Collector
                                                                      │
                                        ┌─────────────────────────────┘
                                        ▼
                              Elasticsearch / Jaeger / Datadog / Loki

THE KEY INSIGHT:
  OpenTelemetry doesn't replace your logging library — it bridges it.
  You still use stdlib logging (or structlog). OTel hooks into Python's
  logging module via LoggingHandler and exports log records over OTLP.

  stdlib logging.info("hello")
         │
         ▼
  OTel LoggingHandler (captures LogRecord)
         │
         ▼
  BatchLogRecordProcessor (batches for efficiency)
         │
         ▼
  OTLPLogExporter → gRPC/HTTP → Collector → backends

WHY OPENTELEMETRY:
  - Correlate logs with traces: same trace_id in both
  - Vendor-neutral: switch backends without code changes
  - Standard protocol (OTLP): every major vendor supports it
  - Resource attributes: service.name, k8s.pod.name attached automatically

WHEN TO USE:
  - Distributed systems where you need log-trace correlation
  - Multi-backend setups (send logs to ES, traces to Jaeger, metrics to Prometheus)
  - When you want vendor portability

TRADEOFF:
  + Vendor-neutral, massive ecosystem
  + Log-trace correlation out of the box
  + Works with existing logging libraries
  - Heavier SDK (more memory, more config)
  - Collector is another piece of infrastructure to run
  - Still maturing for logs (traces/metrics are more stable)
"""

import logging
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor

# Try OTLP exporters — fall back gracefully if collector isn't running
try:
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
    OTLP_AVAILABLE = True
except ImportError:
    OTLP_AVAILABLE = False


def setup_opentelemetry() -> tuple[logging.Logger, trace.Tracer]:
    """Set up OpenTelemetry with log-trace correlation."""

    # Resource identifies this service across all telemetry signals
    resource = Resource.create({
        "service.name": "log-collection-demo",
        "service.version": "1.0.0",
        "deployment.environment": "development",
    })

    # --- Traces ---
    tracer_provider = TracerProvider(resource=resource)
    if OTLP_AVAILABLE:
        try:
            tracer_provider.add_span_processor(
                SimpleSpanProcessor(OTLPSpanExporter(
                    endpoint="localhost:4317",
                    insecure=True,
                ))
            )
        except Exception:
            pass  # Collector not running — that's fine for demo
    trace.set_tracer_provider(tracer_provider)
    tracer = trace.get_tracer("log-collection-demo")

    # --- Logs ---
    logger_provider = LoggerProvider(resource=resource)
    if OTLP_AVAILABLE:
        try:
            logger_provider.add_log_record_processor(
                BatchLogRecordProcessor(OTLPLogExporter(
                    endpoint="localhost:4317",
                    insecure=True,
                ))
            )
        except Exception:
            pass

    # Bridge: OTel captures Python stdlib log records
    otel_handler = LoggingHandler(
        level=logging.INFO,
        logger_provider=logger_provider,
    )

    otel_logger = logging.getLogger("otel.logplatform")
    otel_logger.setLevel(logging.INFO)
    if not otel_logger.handlers:
        otel_logger.addHandler(otel_handler)
        # Also log to console so we can see it
        console = logging.StreamHandler()
        console.setFormatter(logging.Formatter(
            "[OTEL] %(asctime)s %(levelname)s %(message)s"
        ))
        otel_logger.addHandler(console)

    return otel_logger, tracer


otel_logger, tracer = setup_opentelemetry()


def log_with_opentelemetry(
    method: str, path: str, status: int, duration_ms: float,
    request_id: str | None = None,
):
    """Log using OpenTelemetry with trace correlation.

    The magic: when you log inside a span, OTel automatically
    attaches the trace_id and span_id to the log record.
    Downstream, you can click a log line and jump to its trace.
    """

    # Create a span for this request
    with tracer.start_as_current_span(
        "http_request",
        attributes={
            "http.method": method,
            "http.target": path,
            "http.status_code": status,
        },
    ) as span:
        # This log record will carry span's trace_id + span_id
        otel_logger.info(
            "http_request method=%s path=%s status=%d duration_ms=%.1f",
            method, path, status, duration_ms,
            extra={
                "request_id": request_id or "",
                "http.method": method,
                "http.path": path,
                "http.status_code": status,
                "duration_ms": duration_ms,
            },
        )

        if status >= 500:
            span.set_status(trace.Status(trace.StatusCode.ERROR))
            otel_logger.error("Server error on %s %s", method, path)
