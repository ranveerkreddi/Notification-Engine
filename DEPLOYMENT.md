# Production Deployment Checklist

- [ ] Provision managed PostgreSQL 15+ with SSL enabled (`DB_SSL=true`) and automated monthly partition creation (pg_partman or cron).
- [ ] Provision Redis 7 Cluster with `requirepass`, TLS, `noeviction` policy, and dangerous commands (`FLUSHALL`, `FLUSHDB`, `KEYS`) disabled.
- [ ] Provision multi-broker Apache Kafka (`replication.factor=3`, `min.insync.replicas=2`) and create `notification-critical`, `notification-events`, `notification-dlq` topics.
- [ ] Provision clustered RabbitMQ 3.12+ with quorum queues and dead-letter exchanges.
- [ ] Store all secrets (`JWT_SECRET`, `PII_ENCRYPTION_KEY`, provider keys) in AWS Secrets Manager / HashiCorp Vault (never commit `.env`).
- [ ] Configure Prometheus scraping on `/metrics` and import alerting rules (`HighDLQDepth`, `ProviderCircuitOpen`, `DeliveryLatencySpike`, `HighFailureRate`, `KafkaConsumerLag`, `DNDViolationDetected`).
- [ ] Configure Kubernetes liveness (`/health/live`) and readiness (`/health/ready`) probes with graceful shutdown `terminationGracePeriodSeconds: 60`.
- [ ] Verify daily TRAI DND scrubbing database sync job and 90-day PII retention scrubbing job.
