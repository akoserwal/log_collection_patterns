# System Design Concerns & Architecture Best Practices for Log Collection

> What separates a toy logging setup from a production-grade observability pipeline
> is not the happy path — it's how you handle the 47 things that go wrong.

---

## Table of Contents

1. [Data Loss Prevention](#1-data-loss-prevention)
2. [Backpressure & Flow Control](#2-backpressure--flow-control)
3. [Batching Strategy](#3-batching-strategy)
4. [Structured vs Unstructured Logging](#4-structured-vs-unstructured-logging)
5. [Schema Evolution & Compatibility](#5-schema-evolution--compatibility)
6. [Ordering Guarantees](#6-ordering-guarantees)
7. [Sampling & Filtering at Source](#7-sampling--filtering-at-source)
8. [Security & Compliance](#8-security--compliance)
9. [Multi-Tenancy](#9-multi-tenancy)
10. [Agent vs SDK — The Collection Dilemma](#10-agent-vs-sdk--the-collection-dilemma)
11. [Performance Impact on the Application](#11-performance-impact-on-the-application)
12. [Network Topology & Aggregation Tiers](#12-network-topology--aggregation-tiers)
13. [High Availability & Failover](#13-high-availability--failover)
14. [Observability of the Observability Pipeline](#14-observability-of-the-observability-pipeline)
15. [Cost Management](#15-cost-management)
16. [Retention, Tiering & Lifecycle](#16-retention-tiering--lifecycle)
17. [Clock Skew & Timestamp Strategy](#17-clock-skew--timestamp-strategy)
18. [Correlation & Context Propagation](#18-correlation--context-propagation)
19. [Graceful Degradation Hierarchy](#19-graceful-degradation-hierarchy)
20. [Decision Matrix](#20-decision-matrix)

---

## 1. Data Loss Prevention

**The core question:** When something in the pipeline breaks, do you lose logs?

### Where logs get lost

```
App ──→ SDK buffer ──→ Network ──→ Agent ──→ Network ──→ Platform
  │         │              │          │           │           │
  ▼         ▼              ▼          ▼           ▼           ▼
 OOM    buffer full     timeout   agent crash   partition   ingest
crash    or evicted    or reset     or OOM      or timeout  overload
```

Every arrow is a potential loss point. Production systems must address each one.

### Defense layers

| Layer | Risk | Mitigation |
|-------|------|------------|
| App buffer | Process crash loses in-memory buffer | Write-ahead log (WAL) to local disk before buffering |
| SDK → Agent | Agent unreachable | Local disk spill with bounded size + replay on reconnect |
| Agent buffer | Agent crash | Agent checkpoint (Fluent Bit DB file, Filebeat registry) |
| Agent → Platform | Network partition | Persistent queue with retry (Fluent Bit filesystem buffer) |
| Platform ingest | Overloaded | Kafka as durable buffer (acks=all, RF=3) |

### The WAL pattern (critical)

```
App generates log
    │
    ├──→ Write to local WAL file (fsync)     ← durable immediately
    │
    └──→ Buffer in memory for batching
              │
              └──→ Send batch to agent/platform
                        │
                        └──→ On ACK: truncate WAL
                             On failure: replay WAL on next startup
```

**Best practice:** If losing a single log during a crash is unacceptable (audit logs,
financial transactions), use a WAL. If losing the last few seconds of logs is acceptable
(debug logs, metrics), in-memory buffer is fine.

### At-least-once vs at-most-once vs exactly-once

| Guarantee | How | Cost |
|-----------|-----|------|
| **At-most-once** | Fire and forget, no retry | Zero overhead, but gaps in logs |
| **At-least-once** | Retry on failure, deduplicate downstream | Duplicates possible, needs idempotent ingest |
| **Exactly-once** | Transactional produces + idempotent consumers | Highest overhead, rarely needed for logs |

**Best practice:** At-least-once delivery with idempotent ingest (UUIDv7 per event,
deduplicate on ID). Exactly-once is overkill for most logging use cases.

---

## 2. Backpressure & Flow Control

**The core question:** When the downstream is slower than the upstream, what happens?

### The backpressure chain

```
App log rate: 50K/s
Agent throughput: 40K/s    ← bottleneck
Platform ingest: 100K/s

Without backpressure:
  Agent buffer fills → OOM → agent crashes → logs lost

With backpressure:
  Agent buffer fills → agent stops reading → TCP backpressure →
  SDK buffer fills → SDK drops or blocks → app slows down
```

### Strategy matrix

| Strategy | Behavior | When to use |
|----------|----------|-------------|
| **Block** | App thread blocks until buffer drains | Audit logs — never lose, accept latency |
| **Drop newest** | Discard new logs when buffer full | Debug logs — old context matters more |
| **Drop oldest** | Evict oldest logs to make room | Live tail — recent logs matter more |
| **Sample** | Keep 1-in-N when overloaded | High-volume services under load |
| **Spill to disk** | Overflow from memory to local disk | Balance between loss and latency |

### Bounded buffers everywhere

```python
# WRONG — unbounded queue grows until OOM
buffer = queue.Queue()  # maxsize=0 means infinite

# RIGHT — bounded queue with overflow policy
buffer = queue.Queue(maxsize=10_000)
try:
    buffer.put_nowait(log_record)
except queue.Full:
    metrics.increment("logs.dropped")
    # Policy choice: drop, sample, or spill to disk
```

**Best practice:** Every buffer in the pipeline must be bounded. Unbounded queues are
OOM crashes waiting to happen. Set explicit maxsize and choose a drop/spill policy.

---

## 3. Batching Strategy

**The core question:** When do you flush — by count, by size, or by time?

### The three flush triggers

```
Batch ready to send when ANY condition is met:

  batch.count >= 1000        # Count trigger
  OR batch.bytes >= 1 MB     # Size trigger
  OR time_since_last >= 5s   # Time trigger (linger)
```

### Why all three matter

| Trigger | Without it |
|---------|------------|
| Count | Tiny batches during low traffic → overhead |
| Size | A few huge log lines fill memory before count is reached |
| Time | Low-traffic services never flush (logs sit for minutes) |

### Batching math

```
Scenario: 10K logs/sec, 500 bytes avg per log

Per-event POST:
  10,000 HTTP requests/sec × 1ms RTT = 10 seconds of HTTP overhead/sec → impossible

Batched (1000 per batch):
  10 HTTP requests/sec × 500KB payload = fast and efficient

Overhead reduction: 1000x fewer syscalls, connections, and headers
```

**Best practice:** Batch by count AND size AND time. Typical defaults:
count=1000, size=1MB, linger=5s. Tune based on latency requirements.

---

## 4. Structured vs Unstructured Logging

**The core question:** Do you parse logs at write time (structured) or read time (unstructured)?

### The cost equation

```
Unstructured:
  Write: cheap (just a string)
  Read:  expensive (regex parse on every query)
  
  logger.info(f"User {user_id} placed order {order_id} for ${amount}")
  → "User 42 placed order 9001 for $29.99"
  → To query: regex r"User (\d+) placed order (\d+) for \$(\d+\.\d+)"

Structured:
  Write: slightly more work (key=value pairs)
  Read:  cheap (direct field access)
  
  logger.info("order_placed", user_id=42, order_id=9001, amount=29.99)
  → {"event":"order_placed","user_id":42,"order_id":9001,"amount":29.99}
  → To query: WHERE user_id = 42 AND amount > 20
```

### Impact on the pipeline

| Concern | Unstructured | Structured |
|---------|--------------|------------|
| Index size | Larger (full-text on everything) | Smaller (typed fields) |
| Query speed | Slow (regex/full-text) | Fast (field lookups) |
| Schema changes | Invisible (regex just breaks) | Explicit (field added/removed) |
| Agent parsing | Needs grok/regex patterns | Pass-through JSON |
| Storage cost | Higher (everything is a string) | Lower (typed compression) |

**Best practice:** Always structured. The tiny write-time cost pays for itself
thousands of times at read time. Use structlog, OpenTelemetry, or at minimum
JSON logging.

---

## 5. Schema Evolution & Compatibility

**The core question:** What happens when you add, rename, or remove a log field?

### The schema evolution problem

```
v1: {"event":"login", "user_id":42}
v2: {"event":"login", "user_id":42, "ip":"1.2.3.4"}        # field added
v3: {"event":"login", "user_id":42, "source_ip":"1.2.3.4"} # field renamed

Dashboard query: SELECT count(*) WHERE ip IS NOT NULL
→ Breaks silently on v3 logs (field is now source_ip)
```

### Rules for safe evolution

| Change | Safe? | Why |
|--------|-------|-----|
| Add a new field | Yes | Old consumers ignore unknown fields |
| Remove a field | Careful | Dashboards/alerts querying it will break |
| Rename a field | No | Same as remove + add — breaks queries |
| Change field type | No | `"status": 200` → `"status": "ok"` breaks aggregations |
| Change field meaning | No | `"duration"` was ms, now it's seconds — silent corruption |

### Mitigation strategies

1. **Field registry:** Maintain a shared document of canonical field names and types.
   New fields require review. Renaming is a deprecation cycle, not a rename.

2. **Index templates:** In Elasticsearch, define explicit mappings. Don't rely on
   dynamic mapping (where ES guesses the type from the first document).

3. **Version field:** Include `schema_version: 2` in every log. Consumers can
   handle multiple versions during migration.

4. **Alias, don't rename:** Add the new name, keep the old name as an alias,
   migrate consumers, then remove the old name after a full retention cycle.

**Best practice:** Treat log schema changes like API changes. Additive changes
are safe. Anything else needs a migration plan.

---

## 6. Ordering Guarantees

**The core question:** Do logs arrive at the backend in the order they were emitted?

### Where ordering breaks

```
App Thread 1: log A at T=1.000
App Thread 2: log B at T=1.001
App Thread 1: log C at T=1.002

With batching:
  Batch 1 (Thread 1): [A, C]  → sent first
  Batch 2 (Thread 2): [B]     → sent second

At backend: A, C, B  (out of order)

With multiple agents:
  Agent 1: [A, B]  → slow network
  Agent 2: [C, D]  → fast network

At backend: C, D, A, B  (even more out of order)
```

### Ordering levels

| Level | Guarantee | Cost |
|-------|-----------|------|
| **No ordering** | Logs arrive in any order | Cheapest, highest throughput |
| **Per-source ordering** | Logs from same host/pod are ordered | Partition by source (Kafka key) |
| **Per-request ordering** | Logs within one request are ordered | Sequence number per request_id |
| **Global ordering** | All logs globally ordered | Single partition → no parallelism → don't do this |

**Best practice:** Per-source ordering via Kafka partition key (host_id or pod_id).
Always include a high-resolution timestamp (nanoseconds or UUIDv7) so consumers
can re-sort. Never require global ordering — it kills throughput.

---

## 7. Sampling & Filtering at Source

**The core question:** Should you ship all logs, or filter before they leave the app?

### The cost of shipping everything

```
50K events/sec × 500 bytes/event = 25 MB/sec
  × 86,400 sec/day = 2.16 TB/day raw
  × 30 days retention = 64.8 TB stored
  × $0.023/GB (S3) = ~$1,500/month storage alone

If 80% are DEBUG logs nobody reads:
  Filtering at source saves $1,200/month and 80% pipeline bandwidth
```

### Filtering strategies

| Strategy | Where | What it does |
|----------|-------|-------------|
| **Level filtering** | App/SDK | Drop DEBUG/TRACE in production |
| **Rate limiting** | App/SDK | Max 100 logs/sec per logger |
| **Sampling** | Agent | Keep 1-in-10 for high-volume paths |
| **Content filtering** | Agent | Drop health check logs, drop PII fields |
| **Dynamic sampling** | Agent/Platform | Sample more during incidents, less during calm |

### Head sampling vs tail sampling

```
Head sampling (at the app):
  Decision made BEFORE processing → simple, but you might drop interesting events

Tail sampling (at the collector/agent):
  Decision made AFTER seeing the full trace/request
  → Keep all logs for requests with errors, sample normal requests
  → Requires buffering the full request before deciding

OpenTelemetry Collector supports tail sampling natively:
  processors:
    tail_sampling:
      policies:
        - name: errors
          type: status_code
          status_code: {status_codes: [ERROR]}  # Keep 100% of errors
        - name: normal
          type: probabilistic
          probabilistic: {sampling_percentage: 10}  # Sample 10% of normal
```

**Best practice:** Filter DEBUG/TRACE at the app. Use tail sampling at the collector
to keep 100% of errors and sample normal traffic. Never drop ERROR or WARN at source.

---

## 8. Security & Compliance

### 8.1 PII in logs (the silent compliance bomb)

```python
# WRONG — PII leaks into logs, violates GDPR
logger.info("User signed up", email=user.email, ssn=user.ssn)

# RIGHT — mask or hash PII
logger.info("User signed up",
    email_hash=sha256(user.email),
    user_id=user.id,  # reference, not PII
)
```

### PII scrubbing approaches

| Approach | Where | Pros | Cons |
|----------|-------|------|------|
| **Don't log it** | App code | Simplest, safest | Requires developer discipline |
| **Mask at SDK** | structlog processor | Automatic, consistent | May miss new fields |
| **Scrub at agent** | Fluent Bit filter | Catches everything | Regex-based, fragile |
| **Scrub at ingest** | Platform pipeline | Centralized | PII already transited the wire |
| **Field-level encryption** | SDK or agent | PII stored but protected | Key management complexity |

```python
# structlog processor to auto-scrub PII fields
import re

PII_FIELDS = {"email", "ssn", "phone", "credit_card", "password"}
PII_PATTERNS = {
    "email": re.compile(r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z]{2,}"),
}

def scrub_pii(logger, method_name, event_dict):
    for key in list(event_dict.keys()):
        if key in PII_FIELDS:
            event_dict[key] = "***REDACTED***"
    # Also scan string values for email patterns
    for key, value in event_dict.items():
        if isinstance(value, str):
            for pattern_name, pattern in PII_PATTERNS.items():
                value = pattern.sub(f"[REDACTED_{pattern_name.upper()}]", value)
            event_dict[key] = value
    return event_dict
```

### 8.2 Transport encryption

| Leg | Protocol | Minimum |
|-----|----------|---------|
| App → Agent (local) | TCP/Unix socket | mTLS if cross-host, plaintext OK if localhost/same pod |
| Agent → Platform (network) | gRPC/HTTPS | TLS 1.2+ mandatory |
| Platform internal | gRPC/HTTPS | mTLS between services |

### 8.3 Access control

```
Principle: developers see their service's logs, not everyone's.

Implementation:
  - tenant_id on every log record (injected at ingest, not by the app)
  - Query layer enforces: WHERE tenant_id = {caller's tenant}
  - RBAC: read-only for most devs, admin for SRE
  - Audit log of who queried what (yes, log the log queries)
```

### 8.4 Retention compliance

| Regulation | Requirement |
|------------|-------------|
| GDPR | Right to erasure — must be able to delete a user's logs |
| SOC 2 | Audit logs retained for 1 year minimum |
| PCI DSS | Logs containing cardholder data: 1 year, 3 months immediately accessible |
| HIPAA | 6 years for audit logs |

**Best practice:** Separate audit logs (long retention, immutable) from operational logs
(short retention, deletable). Use ILM policies and separate indices/topics.

---

## 9. Multi-Tenancy

**The core question:** How do you isolate logs between teams/services/customers?

### Isolation models

```
Model 1: Shared index, field-based isolation
  Index: logs-2024.01.15
  Docs: all tenants mixed, filtered by tenant_id at query time
  ✓ Simple, cost-effective
  ✗ Noisy neighbor (one tenant's heavy queries slow everyone)
  ✗ Query filter bypass = data leak

Model 2: Index-per-tenant
  Index: logs-tenant-A-2024.01.15, logs-tenant-B-2024.01.15
  ✓ Full isolation, per-tenant ILM
  ✗ Shard explosion (1000 tenants × 365 days = 365K indices)

Model 3: Namespace-per-tenant (Kafka topic per tenant)
  Topic: logs.tenant-A, logs.tenant-B
  ✓ Kafka-level isolation
  ✗ Topic explosion, partition overhead
```

### Recommended approach

```
Ingestion:  tenant_id injected at the ingest gateway (never trust the client)
Kafka:      Shared topic, partition by tenant_id (co-locates tenant's logs)
ES:         Shared daily index with tenant_id field
Query:      Mandatory tenant_id filter injected server-side (not optional)
Quotas:     Per-tenant rate limit at ingest (token bucket per tenant_id)
```

**Best practice:** Shared infrastructure with field-based isolation for cost efficiency.
Inject tenant_id at the gateway (never trust client-supplied values). Enforce query
filters server-side — a missing WHERE tenant_id = X is a data breach.

---

## 10. Agent vs SDK — The Collection Dilemma

### Architecture comparison

```
SDK-based (push from app):
  App ──SDK──→ Platform
  The app knows where the platform is and pushes directly.

Agent-based (pull from infrastructure):
  App ──→ stdout/file ──→ Agent ──→ Platform
  The app is unaware of the platform. The agent handles shipping.
```

### Decision matrix

| Concern | SDK (push) | Agent (pull) |
|---------|-----------|--------------|
| **Coupling** | App depends on platform SDK | App writes to stdout, decoupled |
| **Failure blast radius** | SDK bug affects the app | Agent crash doesn't affect the app |
| **Language support** | One SDK per language | Agent is language-agnostic |
| **Enrichment** | App context available (user_id, request_id) | Only OS-level context (hostname, file) |
| **Deployment** | Embedded in app, ships with app release | Separate deploy (DaemonSet, sidecar) |
| **Overhead** | In-process memory and CPU | Separate process, separate resource budget |
| **Serverless** | Only option (no persistent agent) | Not available |
| **Kubernetes** | Optional | DaemonSet or sidecar (standard pattern) |

### The hybrid pattern (most common in production)

```
App ──structlog──→ JSON to stdout
                       │
                       ▼
              Container runtime captures stdout
                       │
                       ▼
              Fluent Bit DaemonSet ──→ Kafka ──→ Elasticsearch
              (one per K8s node)

Why this wins:
  - App is decoupled (just writes to stdout)
  - structlog gives you structured JSON (no parsing needed)
  - Fluent Bit handles buffering, retry, routing
  - Works with any language (stdout is universal)
```

**Best practice:** Use structured logging SDK (structlog/serilog/zap) to write JSON
to stdout. Use an agent (Fluent Bit DaemonSet) to ship. Use direct SDK push only
for serverless or when you need trace-log correlation (OpenTelemetry).

---

## 11. Performance Impact on the Application

**The core question:** How much does logging cost your request latency and throughput?

### Overhead sources

| Source | Typical cost | Mitigation |
|--------|-------------|------------|
| Serialization (JSON/protobuf) | 1-5 μs/event | Pre-allocate buffers, avoid reflection |
| String formatting | 0.5-2 μs/event | Lazy formatting: `log.info("msg %s", val)` not `f"msg {val}"` |
| Syscall (write to file) | 5-20 μs/event | Batch writes, async I/O |
| Network send | 50-500 μs/batch | Batch + async, never sync per-event |
| Lock contention | 0-100 μs | Lock-free ring buffer or per-thread buffer |
| Memory allocation | 0.5-2 μs/event | Object pooling, pre-allocated buffers |

### Async vs sync logging

```python
# WRONG — sync write blocks the request handler
def handle_request():
    result = do_work()
    logger.info("done", result=result)  # blocks on file write or network send
    return result  # latency includes log write time

# RIGHT — async handoff to background thread
def handle_request():
    result = do_work()
    log_queue.put_nowait({"event": "done", "result": result})  # ~1μs
    return result  # latency excludes log write time

# Background thread drains log_queue and writes in batches
```

### The hot-path rule

```
Critical path (< 1ms budget):
  - Use async logging only
  - Never serialize or format on the hot path
  - Pre-compute log fields where possible

Background path (latency doesn't matter):
  - Sync logging is fine
  - Full serialization acceptable
```

**Best practice:** Always log asynchronously on the request path. The logging
framework should hand off to a background thread/queue immediately. The caller
should never wait for serialization or I/O.

---

## 12. Network Topology & Aggregation Tiers

### Single tier (simple, fragile)

```
App ──→ Platform

Problem: 1000 apps × 10K logs/sec = 10M connections to platform
         Platform becomes the bottleneck
```

### Two tier (standard for production)

```
App ──→ Local Agent ──→ Platform
        (per-host)

Fluent Bit on each host:
  - Buffers locally
  - Batches and compresses
  - 1 connection per host to platform (not per-app)
```

### Three tier (large scale)

```
App ──→ Local Agent ──→ Aggregator ──→ Platform
        (per-host)      (per-AZ/region)

        Fluent Bit       Fluentd / Vector
        ~1MB memory      ~40MB memory
        Simple routing   Complex routing, enrichment, fan-out
```

### When to use each tier

| Scale | Topology | Why |
|-------|----------|-----|
| < 100 hosts | Single tier (SDK → Platform) | Simple, sufficient |
| 100-1000 hosts | Two tier (Agent → Platform) | Agent handles buffering, retry |
| 1000+ hosts | Three tier (Agent → Aggregator → Platform) | Aggregator reduces connections, does enrichment |

**Best practice:** Start with two tiers (Fluent Bit per host). Add an aggregation
tier (Fluentd or Vector) when you exceed 500 hosts or need complex routing.

---

## 13. High Availability & Failover

### Agent HA

```
Agent fails → logs accumulate on disk → agent restarts → replays from checkpoint

Critical: the checkpoint file (Fluent Bit DB, Filebeat registry) must survive restarts.
  - On VMs: stored on local disk (survives process restart)
  - On K8s: hostPath volume or PVC (survives pod restart)
```

### Platform HA

```
Ingest layer:
  Multiple ingest nodes behind load balancer
  Any node can accept any log (stateless)
  If one dies → LB routes to others

Kafka:
  RF=3, min.insync.replicas=2
  Tolerates 1 broker failure with zero data loss

Elasticsearch:
  1 primary + 1 replica per shard
  Tolerates 1 data node failure per shard
  Master election via voting configuration (3+ master-eligible nodes)
```

### Failure modes and recovery

| Failure | Impact | Recovery |
|---------|--------|----------|
| Single agent crash | Logs buffer on host disk | Agent restarts, replays from checkpoint |
| All agents in AZ down | Logs buffer on app hosts | Agents restart, replay |
| Ingest node crash | No impact (LB reroutes) | Auto-heal or replace |
| Kafka broker crash | ISR shrinks, no data loss (RF=3) | New broker replicates from ISR |
| ES data node crash | Replica shard promoted | New node joins, rebalances |
| Network partition | Split-brain risk | Kafka: KRaft majority. ES: master quorum |
| Platform fully down | Agents buffer to disk | Agents replay entire buffer on recovery |

---

## 14. Observability of the Observability Pipeline

**The meta-problem:** Who monitors the monitoring system?

### Key metrics to track

```
Agent metrics (expose via /metrics endpoint):
  - fluentbit_input_records_total         # logs received
  - fluentbit_output_records_total        # logs sent
  - fluentbit_output_retries_total        # send failures
  - fluentbit_output_errors_total         # permanent failures
  - fluentbit_buffer_current_bytes        # buffer utilization

Pipeline health:
  - end_to_end_latency_seconds            # time from log creation to searchable
  - logs_dropped_total                    # per stage: SDK, agent, ingest, store
  - consumer_lag                          # Kafka consumer group lag
  - ingest_rate_per_second                # throughput at each stage

Alert on:
  - consumer_lag > 100K                   # falling behind
  - logs_dropped_total increasing         # losing data
  - end_to_end_latency > 30s             # pipeline backing up
  - agent_buffer_utilization > 80%        # about to hit backpressure
```

### The separate channel rule

```
WRONG:
  Log pipeline metrics → same log pipeline
  If the pipeline is down, you can't see that the pipeline is down.

RIGHT:
  Log pipeline metrics → separate monitoring system (Prometheus + Grafana)
  Pipeline is down → Prometheus alerts → PagerDuty → on-call SRE
```

**Best practice:** Monitor the log pipeline through a completely separate system.
Never use the log pipeline to monitor itself. Prometheus + Alertmanager is the
standard choice for pipeline health metrics.

---

## 15. Cost Management

### Where the money goes

```
Log cost breakdown (typical):
  ┌─────────────────────┬──────────┐
  │ Component           │ % of cost│
  ├─────────────────────┼──────────┤
  │ Storage (hot)       │ 40%      │
  │ Compute (indexing)  │ 25%      │
  │ Storage (warm/cold) │ 15%      │
  │ Network transfer    │ 10%      │
  │ Agents/collectors   │  5%      │
  │ Query compute       │  5%      │
  └─────────────────────┴──────────┘
```

### Cost levers

| Lever | Savings | Risk |
|-------|---------|------|
| Drop DEBUG in production | 50-80% volume | Harder to debug rare issues |
| Compress in transit (LZ4/zstd) | 60-80% network | Minimal CPU overhead |
| Shorter hot retention (3d → 1d) | 60% hot storage | Slower recent queries |
| Move to warm/cold after 24h | 70% storage cost | Slower old queries |
| Sample high-volume logs | 50-90% volume | Statistical accuracy loss |
| Use keyword instead of text fields | 30-50% index size | No full-text search |

### The cost formula

```
Monthly cost = (ingest_GB/day × 30 × $/GB_ingest)
             + (stored_GB × $/GB_hot × hot_days/retention_days)
             + (stored_GB × $/GB_warm × warm_days/retention_days)
             + (stored_GB × $/GB_cold × cold_days/retention_days)
             + (queries/day × avg_scanned_GB × $/GB_scanned)

Example: 1 TB/day, 30 days retention (3d hot, 7d warm, 20d cold)
  Ingest:  1 TB × 30 × $0.10 = $3,000
  Hot:     3 TB × $0.10/GB   = $300
  Warm:    7 TB × $0.025/GB  = $175
  Cold:    20 TB × $0.004/GB = $80
  Query:   ~$200
  Total:   ~$3,755/month self-hosted
  
  vs. Datadog at $0.10/GB ingest + $1.70/M indexed events ≈ $30K+/month
```

**Best practice:** Set per-team log budgets (GB/day). Alert when a team exceeds
their budget. Make log volume a shared responsibility, not just the platform team's.

---

## 16. Retention, Tiering & Lifecycle

### The tiering model

```
Hot   (0-3 days):    NVMe SSD, full indexing, fast queries
Warm  (3-30 days):   HDD, full indexing, slower queries
Cold  (30-90 days):  Object storage (S3), no indexing, slow queries
Delete (90+ days):   Gone. Or archive to S3 Glacier for compliance.

     Query latency          Storage cost
Hot:    <100ms                $$$
Warm:   <2s                   $$
Cold:   <30s                  $
Archive: minutes-hours        ¢
```

### Elasticsearch ILM (Index Lifecycle Management)

```json
{
  "policy": {
    "phases": {
      "hot":    { "min_age": "0d",  "actions": { "rollover": { "max_size": "50GB" }}},
      "warm":   { "min_age": "3d",  "actions": { "shrink": { "number_of_shards": 1 },
                                                  "forcemerge": { "max_num_segments": 1 }}},
      "cold":   { "min_age": "30d", "actions": { "searchable_snapshot": {
                                                    "snapshot_repository": "s3-repo" }}},
      "delete": { "min_age": "90d", "actions": { "delete": {} }}
    }
  }
}
```

**Best practice:** Define ILM from day one, not after you run out of disk.
Hot tier should only hold what people actively query (usually 1-3 days).

---

## 17. Clock Skew & Timestamp Strategy

### The problem

```
Server A clock: 10:00:00.000  → log: "request received"
Server B clock: 10:00:00.300  → log: "request sent"     (300ms fast)

Timeline appears as:  B sent request → A received it (300ms later)
Reality:              A received it → B sent it (happened simultaneously)
```

### Timestamp types

| Timestamp | Set by | Use for |
|-----------|--------|---------|
| `@timestamp` (event time) | App at log creation | Ordering, display |
| `_ingest_timestamp` | Platform at ingest | Pipeline latency tracking |
| `_index_timestamp` | Storage at write | Debugging ingest delays |

### Mitigations

1. **NTP everywhere:** All servers sync to the same NTP source. Typical skew: <10ms.
2. **UUIDv7:** Time-sortable IDs with 1ms precision. Even if clocks differ, IDs from
   the same host are monotonically increasing.
3. **Logical clocks:** For causal ordering across services, propagate a vector clock
   or use trace context (trace_id + span sequence).
4. **Ingest-time as fallback:** If event time is missing or suspicious, use ingest time.

**Best practice:** Use UUIDv7 as event ID (gives you time-sortable, globally unique
IDs). Sync clocks with NTP. Never sort solely by wall clock across hosts — use
trace context for causal ordering.

---

## 18. Correlation & Context Propagation

### The correlation problem

```
Without correlation:
  Service A: "processing order 42"
  Service B: "calling payment API"
  Service C: "payment succeeded"
  
  Are these about the same request? Who knows.

With correlation (trace_id propagated via headers):
  Service A: "processing order 42"     trace_id=abc123
  Service B: "calling payment API"     trace_id=abc123
  Service C: "payment succeeded"       trace_id=abc123
  
  Click trace_id → see full request flow across services.
```

### Context propagation layers

```
HTTP/gRPC headers (W3C Trace Context standard):
  traceparent: 00-abc123-def456-01
                   │        │     │
                trace_id  span_id flags

App middleware extracts → stores in context → logging SDK attaches to every log

  Request in → extract trace_id from header
                    │
                    ├──→ structlog.contextvars.bind_contextvars(trace_id=...)
                    │
                    └──→ All logs in this request now carry trace_id
```

### Fields to propagate

| Field | Scope | Purpose |
|-------|-------|---------|
| `trace_id` | Cross-service | Links all logs for one user request |
| `span_id` | Single operation | Links logs within one function/step |
| `request_id` | Single service | Correlates logs within one service |
| `session_id` | User session | Groups all requests from one session |
| `tenant_id` | Isolation | Access control and per-tenant queries |

**Best practice:** Use W3C Trace Context (OpenTelemetry) for cross-service correlation.
Bind trace_id to the logging context at request entry so every log line carries it
automatically — developers shouldn't have to pass it manually.

---

## 19. Graceful Degradation Hierarchy

When the pipeline is under stress, degrade in order (sacrifice least important first):

```
Level 0 — Normal:     All logs, all fields, full indexing
    │
    ▼ (pipeline at 70% capacity)
Level 1 — Reduce:     Drop DEBUG level, keep INFO+
    │
    ▼ (pipeline at 85% capacity)
Level 2 — Sample:     Sample INFO at 10%, keep WARN+ERROR at 100%
    │
    ▼ (pipeline at 95% capacity)
Level 3 — Essential:  Only WARN + ERROR, drop all INFO
    │
    ▼ (pipeline at 100% — backpressure)
Level 4 — Critical:   Only ERROR, local disk spill for everything else
    │
    ▼ (pipeline down)
Level 5 — Survive:    Local disk only, replay when pipeline recovers
```

**Best practice:** Implement degradation levels as configurable thresholds.
Use agent buffer utilization as the trigger. Automate level transitions —
don't wait for a human to respond at 3am.

---

## 20. Decision Matrix

Quick reference for choosing patterns based on your constraints:

| Constraint | Recommended Pattern | Avoid |
|------------|-------------------|-------|
| Serverless (Lambda, Cloud Functions) | Direct API (P6) or OTel SDK (P3) | Agent-based (no persistent process) |
| Kubernetes | Fluent Bit DaemonSet (P5) + structlog (P2) | Direct API (unnecessary coupling) |
| VMs | Filebeat/Fluent Bit tailing files (P1/P4) | Agent forwarding (over-engineered) |
| Distributed tracing needed | OpenTelemetry (P3) | Anything without trace context |
| Minimal dependencies | stdlib logging (P1) | Heavy SDKs |
| Compliance/audit | structlog (P2) + WAL | Unstructured, at-most-once |
| High throughput (>100K/s) | Agent-based with local buffering | Direct API per-event |
| Multi-language | Agent tailing stdout | Language-specific SDKs |
| Cost-sensitive | Agent + sampling + ILM tiering | Full indexing, long hot retention |

### The golden path (for most production services)

```
1. App:       structlog → JSON to stdout
2. Collection: Fluent Bit DaemonSet (K8s) or sidecar
3. Buffer:    Kafka (decouples ingest from storage)
4. Storage:   Elasticsearch with ILM (hot/warm/cold)
5. Correlation: OpenTelemetry for trace-log linking
6. Security:  PII scrubbing at SDK + agent, mTLS in transit
7. Cost:      Drop DEBUG, sample INFO, keep 100% of ERROR
```
