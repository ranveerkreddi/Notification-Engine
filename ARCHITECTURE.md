# System Architecture — WealthBridge Notification Engine

## 1. C4 System Context

```mermaid
graph LR
    TE[Trading & Margin Engine] -->|Events| NE[Notification Engine]
    MDF[Market Data Feed] -->|Price Alerts| NE
    CS[Compliance / SIP Systems] -->|Regulatory & SIP Events| NE
    NE -->|SMS| MSG91[MSG91 / Twilio]
    NE -->|Email| SMTP[SMTP / SES]
    NE -->|Push| FCM[FCM / APNS]
    NE -->|WhatsApp| WA[WhatsApp Cloud API]
    NE -->|In-App| WS[WebSocket Clients]
    NE -->|Metrics| PROM[Prometheus / Grafana]
```

## 2. Container Architecture

- **API Gateway (Express + TypeScript)**: JWT RBAC, Zod validation, sliding-window rate limiting, Swagger UI, health & metrics endpoints.
- **Apache Kafka**: Primary event bus (`notification-critical`, `notification-events`, `notification-dlq`) partitioned by `user_id` hash.
- **Notification Workers**: Dedicated Critical Consumer Group (isolated resources, zero head-of-line blocking) and Standard Consumer Group.
- **Redis 7**: User profile/preference cache, SHA-256 event deduplication keys, atomic Lua frequency-cap counters, retry sorted sets (`ZADD`), and real-time analytics counters.
- **RabbitMQ 3.12**: Priority queues (`x-max-priority: 10`) per delivery channel with dead-letter exchanges.
- **PostgreSQL 15+**: Monthly range-partitioned `notifications` table, immutable `notification_state_log` (Event Sourcing), `user_preferences`, `consent_records`, and `dead_letter_queue`.

## 3. Architecture Challenge Board Solutions (Part B, Section B2)

### Challenge 1: Market Crash (450K Price Alerts + 28K Margin Calls in 30 min)
- **Isolation**: `RISK-001/002/003` flow through `notification-critical` with dedicated consumers; `MKTX-001` flows through `notification-events`.
- **Backpressure**: Under >80% queue saturation, `LOW` priority (`MKTX-003`, `SIPX-004/005`) events are shed to digest queues first.
- **Throughput**: 450K / 1800s = 250/s sustained (peaks ~2,500/s) handled effortlessly across 12 Kafka partitions and horizontal stateless workers.

### Challenge 2: Provider Outage (MSG91 Down, 35K Queued SMS)
- **Detection**: Custom 3-state Circuit Breaker opens after 5 failures in 60s (<30s detection).
- **Failover**: Critical SMS immediately routes to Twilio; non-critical SMS reroutes to WhatsApp; operations alert fires (`ProviderCircuitOpen`).
- **Zero Duplication**: Redis idempotency key `delivered:{notification_id}` (TTL 24h) prevents double-sending when MSG91 transitions `HALF_OPEN -> CLOSED`.

### Challenge 3: TRAI Compliance Audit (90-Day Proof)
- Last-millisecond DND lookup logged in `notification_state_log` (`dnd_check_timestamp`, `dnd_result`, `classification`).
- Immutable `consent_records` table stores timestamp, IP address, and exact consent text.

### Challenge 4: Notification Storm (500 Duplicate Events in 10s -> 75M Potential)
- **Redis Data Structure**: `SET dedup:{sha256(event_type + source_entity_id + floor(ts/60s))} 1 NX EX 60`.
- Only the first event acquires the key (`OK`); the remaining 499 duplicates are dropped at ingestion, logged with `events_deduplicated` metrics, and trigger an automated incident alert when duplicate ratio > 10x.

### Challenge 5: Multi-Language Emergency (4.2M Users, 5 Languages, 4 Hours)
- **Throughput**: 292 notifications/sec sustained (burst capacity 1,500+/sec with pre-compiled Handlebars templates cached in memory per locale).
- **Prioritisation**: Active margin-position holders are enqueued first (`priority=2`), followed by general cohorts, with per-language delivery rate telemetry (`notification_delivery_total{locale=...}`).
