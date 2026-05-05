"""
Pattern 6: Direct API ingestion
=================================
App POSTs logs directly to a log platform's HTTP API.

HOW IT WORKS:
  App → httpx.AsyncClient → POST JSON → Log Platform API
                                              │
                                    Elasticsearch / Loki / Datadog

EXAMPLES IN THE WILD:
  - Datadog:     POST https://http-intake.logs.datadoghq.com/api/v2/logs
  - Logtail:     POST https://in.logtail.com/
  - Axiom:       POST https://api.axiom.co/v1/datasets/{dataset}/ingest
  - Loki:        POST http://loki:3100/loki/api/v1/push
  - Our platform: POST http://localhost:8080/v1/logs

WHY DIRECT API:
  - No agent to install or manage
  - Works from serverless (Lambda, Cloud Functions) where no agent runs
  - Full control over batching, retry, backpressure

THE CRITICAL DETAILS:
  1. Batch logs (don't POST per log line — that's 100x more overhead)
  2. Async + background thread (don't block request handling)
  3. Retry with backoff (network is unreliable)
  4. Circuit breaker (don't pile up requests if the platform is down)

WHEN TO USE:
  - Serverless functions (no agent available)
  - Browser/mobile apps (client-side logging)
  - When you control both ends of the pipe

TRADEOFF:
  + No agent dependency
  + Works everywhere (serverless, edge, browsers)
  + Full control over the pipeline
  - Tight coupling: app knows the API endpoint
  - You implement batching, retry, backpressure yourself
  - HTTP overhead per batch (vs MessagePack/gRPC)
  - If the platform is down, you must buffer locally or lose logs
"""

import asyncio
import time
from collections import deque

import httpx


class DirectLogClient:
    """A batching, async log client that POSTs to a log platform.

    Demonstrates production patterns:
    - Batch accumulation (don't send one log at a time)
    - Periodic flush (don't wait for a full batch)
    - Async HTTP (don't block the app)
    - Graceful degradation (log locally if API is unreachable)
    """

    def __init__(
        self,
        endpoint: str = "http://localhost:8080/v1/logs",
        api_key: str = "demo-key",
        batch_size: int = 100,
        flush_interval_sec: float = 5.0,
    ):
        self.endpoint = endpoint
        self.api_key = api_key
        self.batch_size = batch_size
        self.flush_interval_sec = flush_interval_sec

        self._buffer: deque[dict] = deque(maxlen=10_000)  # bounded buffer
        self._client = httpx.AsyncClient(timeout=10.0)
        self._flush_task: asyncio.Task | None = None

    async def start(self):
        """Start the background flush loop."""
        self._flush_task = asyncio.create_task(self._flush_loop())

    async def stop(self):
        """Flush remaining logs and close."""
        if self._flush_task:
            self._flush_task.cancel()
        await self._flush()
        await self._client.aclose()

    def emit(self, record: dict):
        """Add a log record to the buffer. Non-blocking."""
        record["_timestamp"] = time.time()
        self._buffer.append(record)

        # Flush immediately if batch is full
        if len(self._buffer) >= self.batch_size:
            asyncio.create_task(self._flush())

    async def _flush_loop(self):
        """Periodic flush — don't wait for a full batch."""
        while True:
            await asyncio.sleep(self.flush_interval_sec)
            await self._flush()

    async def _flush(self):
        """Send accumulated logs to the platform."""
        if not self._buffer:
            return

        # Drain the buffer
        batch = []
        while self._buffer and len(batch) < self.batch_size:
            batch.append(self._buffer.popleft())

        try:
            response = await self._client.post(
                self.endpoint,
                json={"logs": batch},
                headers={
                    "Authorization": f"Bearer {self.api_key}",
                    "Content-Type": "application/json",
                },
            )

            if response.status_code == 200:
                print(f"[DIRECT-API] Flushed {len(batch)} logs")
            else:
                # Re-queue on failure (at-least-once delivery)
                print(f"[DIRECT-API] Failed ({response.status_code}), re-queuing")
                for record in reversed(batch):
                    self._buffer.appendleft(record)

        except httpx.ConnectError:
            # Platform unreachable — re-queue and hope next flush works
            print(f"[DIRECT-API] Unreachable, buffered {len(batch)} logs locally")
            for record in reversed(batch):
                self._buffer.appendleft(record)


# Singleton client
direct_client = DirectLogClient()


def log_with_direct_api(
    method: str, path: str, status: int, duration_ms: float,
    request_id: str | None = None,
):
    """Queue a log for direct API delivery."""
    record = {
        "event": "http_request",
        "method": method,
        "path": path,
        "status": status,
        "duration_ms": duration_ms,
    }
    if request_id:
        record["request_id"] = request_id

    direct_client.emit(record)
    print(f"[DIRECT-API] Queued: {method} {path} → {status}")
