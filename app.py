"""
Log Collection Patterns — FastAPI Demo
========================================
A single FastAPI app demonstrating 6 log collection patterns side by side.

Run:  uvicorn app:app --reload --port 8000
Docs: http://localhost:8000/docs

Every API call logs through ALL 6 patterns simultaneously so you can
compare their output format, latency, and operational characteristics.
"""

import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response

# --- Import all 6 patterns ---
from patterns.p1_stdlib import log_with_stdlib
from patterns.p2_structlog import log_with_structlog
from patterns.p3_opentelemetry import log_with_opentelemetry
from patterns.p4_loguru import log_with_loguru
from patterns.p5_fluent import log_with_fluent
from patterns.p6_direct_api import log_with_direct_api, direct_client


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start/stop background tasks (direct API flush loop)."""
    await direct_client.start()
    yield
    await direct_client.stop()


app = FastAPI(
    title="Log Collection Patterns Demo",
    description=(
        "Demonstrates 6 real-world log collection patterns:\n"
        "1. Python stdlib logging\n"
        "2. structlog (structured JSON)\n"
        "3. OpenTelemetry SDK\n"
        "4. Loguru (file rotation)\n"
        "5. Fluent Bit forwarding\n"
        "6. Direct API ingestion"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


# ─────────────────────────────────────────────────────────────
# Middleware: logs every request through all 6 patterns
# ─────────────────────────────────────────────────────────────

@app.middleware("http")
async def log_all_patterns(request: Request, call_next):
    """Middleware that demonstrates all 6 logging patterns on every request."""
    request_id = request.headers.get("X-Request-ID", str(uuid.uuid4())[:8])
    start = time.perf_counter()

    response: Response = await call_next(request)

    duration_ms = (time.perf_counter() - start) * 1000
    method = request.method
    path = request.url.path
    status = response.status_code

    # --- Pattern 1: stdlib ---
    log_with_stdlib(method, path, status, duration_ms)

    # --- Pattern 2: structlog ---
    log_with_structlog(method, path, status, duration_ms, request_id=request_id)

    # --- Pattern 3: OpenTelemetry ---
    log_with_opentelemetry(method, path, status, duration_ms, request_id=request_id)

    # --- Pattern 4: Loguru ---
    log_with_loguru(method, path, status, duration_ms, request_id=request_id)

    # --- Pattern 5: Fluent Bit ---
    log_with_fluent(method, path, status, duration_ms, request_id=request_id)

    # --- Pattern 6: Direct API ---
    log_with_direct_api(method, path, status, duration_ms, request_id=request_id)

    # Add request ID to response for tracing
    response.headers["X-Request-ID"] = request_id
    return response


# ─────────────────────────────────────────────────────────────
# Sample API endpoints (hit these to generate logs)
# ─────────────────────────────────────────────────────────────

@app.get("/")
async def root():
    return {"message": "Log Collection Patterns Demo", "docs": "/docs"}


@app.get("/api/orders/{order_id}")
async def get_order(order_id: int):
    """Simulate fetching an order — generates logs via all 6 patterns."""
    # Simulate some work
    import asyncio
    await asyncio.sleep(0.01)

    return {
        "order_id": order_id,
        "status": "shipped",
        "items": [
            {"sku": "WIDGET-001", "qty": 3},
            {"sku": "GADGET-042", "qty": 1},
        ],
    }


@app.post("/api/orders")
async def create_order(request: Request):
    """Simulate creating an order."""
    body = await request.json()
    return {"order_id": 9999, "status": "created", "items": body.get("items", [])}


@app.get("/api/health")
async def health():
    return {"status": "ok"}


@app.get("/api/error")
async def trigger_error():
    """Deliberately returns 500 to see error-level logging across all patterns."""
    return Response(content='{"error": "simulated failure"}', status_code=500)


# ─────────────────────────────────────────────────────────────
# Log ingestion endpoint (used by Pattern 6's direct client)
# ─────────────────────────────────────────────────────────────

@app.post("/v1/logs")
async def ingest_logs(request: Request):
    """A mock log ingestion API — receives logs from Pattern 6 (direct API).

    In production, this would be your log platform's ingest endpoint
    (e.g., Datadog, Loki, Elasticsearch bulk API).
    """
    body = await request.json()
    count = len(body.get("logs", []))
    print(f"[INGEST] Received {count} log records via direct API")
    return {"accepted": count}


# ─────────────────────────────────────────────────────────────
# Pattern comparison endpoint
# ─────────────────────────────────────────────────────────────

@app.get("/api/patterns")
async def list_patterns():
    """Compare all 6 patterns at a glance."""
    return {
        "patterns": [
            {
                "id": 1,
                "name": "stdlib logging",
                "tool": "Python logging module",
                "output": "file + stdout",
                "format": "text (regex-parseable)",
                "collection": "Agent tails file",
                "deps": "none (stdlib)",
                "best_for": "Simple apps, getting started",
            },
            {
                "id": 2,
                "name": "structlog",
                "tool": "structlog",
                "output": "stdout (JSON)",
                "format": "JSON",
                "collection": "Agent captures stdout or tails file",
                "deps": "structlog",
                "best_for": "Production services, microservices",
            },
            {
                "id": 3,
                "name": "OpenTelemetry",
                "tool": "opentelemetry-sdk",
                "output": "OTLP to collector",
                "format": "OTLP protobuf",
                "collection": "Push to OTel Collector",
                "deps": "opentelemetry-sdk + exporter",
                "best_for": "Distributed systems, log-trace correlation",
            },
            {
                "id": 4,
                "name": "Loguru",
                "tool": "loguru",
                "output": "file (rotated, compressed)",
                "format": "JSON or text",
                "collection": "Agent tails file",
                "deps": "loguru",
                "best_for": "Rapid prototyping, apps needing file rotation",
            },
            {
                "id": 5,
                "name": "Fluent Bit forwarding",
                "tool": "fluent-logger",
                "output": "TCP to Fluent Bit",
                "format": "MessagePack",
                "collection": "App pushes to agent",
                "deps": "fluent-logger + Fluent Bit",
                "best_for": "Kubernetes, when Fluent Bit is standard",
            },
            {
                "id": 6,
                "name": "Direct API",
                "tool": "httpx",
                "output": "HTTP POST to platform",
                "format": "JSON",
                "collection": "App pushes directly",
                "deps": "httpx",
                "best_for": "Serverless, no-agent environments",
            },
        ],
        "recommendation": (
            "Start with structlog (Pattern 2) for most services. "
            "Add OpenTelemetry (Pattern 3) when you need trace correlation. "
            "Use Fluent Bit (Pattern 5) as the standard agent in Kubernetes."
        ),
    }
