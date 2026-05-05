"""
Pattern 5: Fluent Bit / Fluentd agent forwarding
==================================================
App pushes logs directly to a Fluent Bit agent over TCP.

HOW IT WORKS (two modes):

  MODE A — Agent tails files (most common in production):
    App → writes to /var/log/app.log
    Fluent Bit → tails the file → ships to Elasticsearch/Kafka/S3

  MODE B — App forwards directly (this pattern):
    App → fluent-logger SDK → TCP/msgpack → Fluent Bit → backends
    No file on disk. Lower latency but tighter coupling.

FLUENT BIT vs FLUENTD:
  ┌──────────────┬──────────────────┬──────────────────┐
  │              │ Fluent Bit       │ Fluentd          │
  ├──────────────┼──────────────────┼──────────────────┤
  │ Language     │ C                │ Ruby + C         │
  │ Memory       │ ~1 MB            │ ~40 MB           │
  │ Plugins      │ ~100 built-in    │ ~1000 (gems)     │
  │ Use case     │ Edge / sidecar   │ Aggregator       │
  │ Performance  │ ~200K events/s   │ ~20K events/s    │
  └──────────────┴──────────────────┴──────────────────┘

  Common pattern: Fluent Bit on every node → Fluentd aggregator → backends

THE FORWARD PROTOCOL (fluent-logger SDK):
  1. App serializes log as MessagePack (binary JSON, ~30% smaller)
  2. Sends over persistent TCP connection to Fluent Bit port 24224
  3. Fluent Bit routes, filters, enriches, and ships to backends

WHEN TO USE:
  - When Fluent Bit is your standard log shipper
  - Kubernetes (Fluent Bit DaemonSet is the most common pattern)
  - When you want app → agent with minimal latency

TRADEOFF:
  + Low latency (no file I/O in the path)
  + MessagePack is efficient on the wire
  + Fluent Bit handles buffering, retry, routing
  - Coupling: app must know where Fluent Bit is
  - If Fluent Bit is down, logs are lost (unless app buffers locally)
  - Less portable than writing to stdout
"""

from fluent import sender, event

# Global sender — reused across requests
_fluent_sender = None


def setup_fluent(host: str = "localhost", port: int = 24224, tag: str = "logplatform"):
    """Initialize the fluent-logger sender.

    The sender maintains a persistent TCP connection to Fluent Bit.
    If Fluent Bit is not running, logs are silently dropped (no crash).
    """
    global _fluent_sender

    _fluent_sender = sender.FluentSender(
        tag,
        host=host,
        port=port,
        timeout=3.0,
        # Buffer up to 8MB if Fluent Bit is temporarily unreachable
        buffer_overflow_handler=lambda pendings: None,
    )
    return _fluent_sender


def log_with_fluent(
    method: str, path: str, status: int, duration_ms: float,
    request_id: str | None = None, tenant_id: str | None = None,
):
    """Forward a structured log event to Fluent Bit.

    The SDK serializes this dict as MessagePack and sends over TCP.
    Fluent Bit receives it, applies filters, and routes to backends.
    """
    if _fluent_sender is None:
        setup_fluent()

    record = {
        "method": method,
        "path": path,
        "status": status,
        "duration_ms": duration_ms,
        "event": "http_request",
    }

    if request_id:
        record["request_id"] = request_id
    if tenant_id:
        record["tenant_id"] = tenant_id

    # label="request" → full tag becomes "logplatform.request"
    # Fluent Bit matches on tag patterns for routing:
    #   [OUTPUT]
    #       Match logplatform.*
    #       Name  es
    if not _fluent_sender.emit("request", record):
        # Fluent Bit unreachable — in production, you'd buffer or fall back
        print(f"[FLUENT] Failed to send: {_fluent_sender.last_error}")
    else:
        print(f"[FLUENT] Forwarded: {record}")
