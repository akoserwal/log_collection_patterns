# Log Collection Patterns — Practical Demo

A FastAPI application demonstrating **6 real-world log collection patterns** with
production-grade open-source tools.

```
┌─────────────────────────────────────────────────────────────┐
│                    FastAPI Application                       │
│                                                             │
│  Pattern 1: stdlib logging  ──→  stdout / file              │
│  Pattern 2: structlog       ──→  structured JSON            │
│  Pattern 3: OpenTelemetry   ──→  OTLP collector             │
│  Pattern 4: Loguru          ──→  file + rotation            │
│  Pattern 5: Fluent (agent)  ──→  Fluent Bit / Fluentd       │
│  Pattern 6: Direct API      ──→  POST to log platform       │
└─────────────────────────────────────────────────────────────┘
         │           │           │           │
         ▼           ▼           ▼           ▼
      Console     Log Files   OTLP       Fluent Bit
                  (rotated)  Collector    (agent)
```

## Patterns Covered

| # | Pattern | Tool | Collection Method |
|---|---------|------|-------------------|
| 1 | **Stdlib Logging** | Python `logging` | File/stdout → agent picks up |
| 2 | **Structured Logging** | `structlog` | JSON to stdout → agent picks up |
| 3 | **OpenTelemetry** | `opentelemetry-sdk` | Push via OTLP protocol to collector |
| 4 | **Rich File Logging** | `loguru` | File with rotation → agent picks up |
| 5 | **Agent Forwarding** | `fluent-logger` | App pushes to Fluent Bit over TCP |
| 6 | **Direct API** | `httpx` | App POSTs directly to log platform |

## Quick Start

```bash
# Install dependencies
pip install -r requirements.txt

# Run the demo app
uvicorn app:app --reload --port 8000

# Open docs
open http://localhost:8000/docs
```

## Trying Each Pattern

```bash
# Hit an endpoint — all 6 patterns log simultaneously
curl http://localhost:8000/api/orders/42

# Check stdlib log file
cat logs/app.log

# Check loguru rotated file
cat logs/loguru_app.log

# Check structured JSON output (in terminal stdout)

# View OpenTelemetry (needs collector running, see below)
```

## Running with Agents (Optional)

### Fluent Bit (Pattern 5)
```bash
# Start Fluent Bit to receive forwarded logs
docker run -p 24224:24224 fluent/fluent-bit:latest \
  -i forward -o stdout -p format=json_lines
```

### OpenTelemetry Collector (Pattern 3)
```bash
# Start OTEL collector
docker run -p 4317:4317 -p 4318:4318 \
  otel/opentelemetry-collector-contrib:latest
```

## File Structure

```
log_collection_patterns/
├── README.md
├── requirements.txt
├── app.py                  # FastAPI app with all 6 patterns
├── patterns/
│   ├── __init__.py
│   ├── p1_stdlib.py        # Python stdlib logging
│   ├── p2_structlog.py     # structlog (structured JSON)
│   ├── p3_opentelemetry.py # OpenTelemetry SDK
│   ├── p4_loguru.py        # Loguru with rotation
│   ├── p5_fluent.py        # Fluent Bit forwarding
│   └── p6_direct_api.py    # Direct HTTP POST
├── config/
│   ├── fluent-bit.conf     # Fluent Bit agent config
│   └── otel-collector.yaml # OpenTelemetry Collector config
└── docker-compose.yaml     # Run all agents locally
```
