# Event-Driven Notification Engine with Multi-Channel Delivery (BE-6B)

Enterprise-grade, event-driven financial notification backend built with **Node.js 20 LTS, TypeScript 5 (strict), PostgreSQL 15, Redis 7, Apache Kafka, RabbitMQ 3.12, and Docker**. Processes **25+ financial event types** across **SMS, Email, Push, WhatsApp, and In-App (WebSocket)** channels with **TRAI DND compliance**, **multi-dimensional frequency capping**, **quiet hours enforcement**, **Handlebars personalisation & 5-language localisation (en/hi/mr/ta/te)**, **circuit breaker failover**, **exponential backoff retry + DLQ**, and **real-time Prometheus + REST analytics**.

## Quick Start

```bash
cp .env.example .env
docker compose up -d
npm install
npm run build
npm test
```

- **Swagger UI**: `http://localhost:3000/api-docs`
- **Health Check**: `http://localhost:3000/health`
- **Prometheus Metrics**: `http://localhost:3000/metrics`
- **Generate Simulation Datasets (B4.1)**: `npm run generate:datasets`

## Architecture Overview

1. **Ingestion Layer (Kafka)**: Separate topics (`notification-critical`, `notification-events`, `notification-dlq`) with idempotent producers (`enable.idempotence=true`), Redis SHA-256 event fingerprinting for storm deduplication, and dedicated consumer groups so CRITICAL margin calls never face priority inversion.
2. **Enrichment, Compliance & Routing**: 4-layer preference hierarchy (`System Defaults -> Segment Overrides -> User Explicit -> Regulatory Override`), Redis-backed multi-dimensional frequency capping, timezone-aware quiet hours with morning digest aggregation, and priority-weighted channel scoring.
3. **Template & Personalisation Engine**: Handlebars.js with custom Indian currency (`₹1,00,000`), date, and 160-character SMS smart truncation helpers, A/B template variants, and fallback chains across English, Hindi, Marathi, Tamil, and Telugu.
4. **Multi-Channel Delivery & Resilience**: RabbitMQ priority queues, unified `DeliveryProvider` interface (MSG91 -> Twilio SMS failover, Nodemailer/Ethereal Email, FCM Push, WhatsApp Cloud API, Socket.io In-App), 3-state Circuit Breaker (`CLOSED/OPEN/HALF_OPEN`), last-millisecond TRAI DND scrubbing before SMS dispatch, Redis Sorted Set exponential backoff retry worker, and DLQ management API.
5. **Observability & Security**: JWT + RBAC (`ADMIN`, `OPERATOR`, `SERVICE`), strict Zod schemas (`no allowUnknown`), sliding-window Redis rate limiting, AES-256-GCM PII encryption at rest, PII log masking, GDPR right-to-erasure endpoint, Pino structured JSON logs with `correlation_id`, and Prometheus `/metrics`.

## Document Error Log

Per Section A13 of the project specification, the following **5 deliberate technical specification errors** were identified and resolved in this implementation:

| # | Category | Specification Error Found | Impact | Resolution Implemented |
|---|----------|---------------------------|--------|------------------------|
| 1 | **Database Schema** (Part A, Sections A5.2 & A8.1, pp. 13, 17–18) | `notifications` defines `id UUID PRIMARY KEY` on a table partitioned by `RANGE (created_at)`; `dead_letter_queue` defines a foreign key `REFERENCES notifications(id)`; `user_preferences` uses `COALESCE(event_type, '*')` inside a `PRIMARY KEY` clause; and Appendix A uses prefixed string IDs (`usr_...`, `ntf_...`) incompatible with PostgreSQL `UUID`. | Migration fails at DDL execution in PostgreSQL 15+ (`unique constraint on partitioned table must include all partitioning columns`; expressions disallowed in `PRIMARY KEY`; invalid UUID syntax). | Updated `notifications` PK to `PRIMARY KEY (id, created_at)`, changed ID columns to `VARCHAR(64)` for prefixed IDs, replaced `COALESCE` in `user_preferences` PK with `NOT NULL DEFAULT '*'`, and decoupled `dead_letter_queue.notification_id` FK. |
| 2 | **Retry Strategy** (Part A, Section A9.1, p. 19) | (a) Formula uses `2^attempt`, which is bitwise XOR in JS/TS instead of exponentiation (`2 ** attempt`), producing 0ms retry storms; (b) `CRITICAL (1)` allows 10 retries up to `60s` max delay (~303s total), violating the `<5s`/`<10s` margin call SLA; (c) `LOW (5)` has `Max Retries = 2`, `Base = 30s`, making `Max Delay = 2 hours` unreachable; (d) Priority `4` is skipped. | Retry storms on bitwise XOR; critical margin calls delayed >5 minutes before failover/escalation. | Used `Math.pow(2, attempt)`, capped CRITICAL fast-retry budget to fit `<10s` SLA before immediate provider failover/escalation, normalized priorities 1–4, and aligned retry caps with SLA budgets. |
| 3 | **Frequency Capping & Digest Logic** (Part A, Section A6.2–A6.3, pp. 14–15; Appendix B, p. 68) | Per-channel daily caps (`SMS: 5 + Push: 8 + Email: 3 = 16`, excluding uncapped WhatsApp/In-App) exceed the Global daily cap (`12`), and digest aggregation thresholds conflict (`> 5` queued on p. 15 vs `3+` capped on p. 68). | Confusing cap semantics and inconsistent digest triggers. | Enforced global cap (12/day) as the master ceiling, added explicit WhatsApp (4/day) and In-App (10/day) channel caps, and standardized configurable digest thresholds (3+ capped hourly / 5+ quiet-hours morning digest). |
| 4 | **API Specification** (Part D Day 5 & Day 10, pp. 46, 49 vs Appendix A, pp. 62–64) | Endpoint paths omit `/api/v1` in Day 5 (`GET /users/:id/preferences`) and Day 10 (`GET /analytics/delivery-rates`), parameter names alternate between `:id` and `:userId`, and `PUT /api/v1/users/:userId/preferences` performs a partial single-category update instead of full resource replacement (should be `PATCH` or `PUT .../preferences/:category`). | Automated contract tests fail on route mismatch and REST semantics are violated. | Standardized all routes under `/api/v1/...` with `:userId` matching Appendix A, and supported both `PUT` (contract compatibility) and `PATCH` semantics cleanly. |
| 5 | **Event Taxonomy & Infrastructure Config** (Part A Section A2.6, p. 8 vs Part B B2.5, p. 29; Appendix C, p. 70) | `REGX-005` (Regulatory Policy Change) is defined as `LOW` / `Informational` / `Email` / `< 24 hours` in A2.6, yet Challenge 5 (B2.5) treats it as an emergency RBI rate hike requiring 100% delivery to 4.2M users across 5 channels in 4 hours while respecting quiet hours & caps. Additionally, Appendix C configures Redis with `--maxmemory-policy allkeys-lru`, which can silently evict active frequency-cap counters, idempotency keys, and retry queues under memory pressure. | Emergency regulatory alerts risk being capped/delayed; Redis eviction causes duplicate sends or dropped retries. | Added emergency override metadata for `REGX-005` broadcasts and changed Redis policy in `docker-compose.yml` to `noeviction` (with TTLs on all ephemeral keys) plus disabled `FLUSHALL`/`FLUSHDB`/`KEYS`. |

## System Design Interview Preparation (Section A12)

1. **Kafka Partition Rebalance**: Uses `CooperativeStickyAssignor` (`partition.assignment.strategy`), `session.timeout.ms=30000`, `heartbeat.interval.ms=3000`, `max.poll.interval.ms=300000`, and manual offset commits only after downstream persistence + Redis idempotency check so redelivered in-flight messages are safely deduplicated.
2. **Margin Call End-to-End Trace**: `POST /api/v1/events` (or Margin Engine) -> Kafka `notification-critical` (<20ms) -> Dedicated Critical Consumer Group (<100ms) -> Redis User Context Enrichment (<5ms) -> DND check (TRANSACTIONAL bypass + audit log) -> Frequency Cap & Quiet Hours (CRITICAL bypass + audit log) -> Regulatory Override Routing (`SMS + Push + In-App`) -> Handlebars Locale Render (<5ms) -> RabbitMQ Priority 1 -> MSG91 (failover Twilio) + FCM + WebSocket -> DLR Webhook -> `DELIVERED` (<4.5s typical, <10s P99).
3. **Scaling 2M to 20M/day**: Scale Kafka partitions (6 -> 48+), horizontally scale consumer pods per partition, route analytics reads to PostgreSQL read replicas (CQRS) with monthly partitioning + BRIN indexes, deploy Redis Cluster (hash-tagged `{user_id}` keys for multi-key Lua atomicity), and shard RabbitMQ queues per channel.
4. **Redis Unavailability Fallback**: Hybrid fail-safe — CRITICAL/regulatory events **fail open** (never block SEBI-mandated margin calls), while non-critical promotional events fall back to a bounded in-memory LRU cache with conservative approximate caps (50% of normal limit) until Redis recovers, logging a `WARN` alert.
5. **Daily Delivery Rate SQL & Execution Plan**: Uses `WHERE created_at >= date_trunc('day', NOW())` to trigger **Partition Pruning** (scanning only the active monthly partition) combined with the **BRIN index** on `created_at` and `(event_type, created_at)` index for sub-50ms aggregation at 30-day volume (~60M rows).

## Documentation

- [Architecture Design (C4 & Challenge Board)](docs/architecture.md)
- [Database Schema & Indexing](docs/database-schema.md)
- [OpenAPI 3.0 Specification](docs/api-specification.yaml)
- [Event Taxonomy (25 Events)](docs/event-taxonomy.yaml)
- [Performance Benchmarks](docs/performance-benchmarks.md)
- [Changelog](CHANGELOG.md)
- [Deployment Checklist](DEPLOYMENT.md)
