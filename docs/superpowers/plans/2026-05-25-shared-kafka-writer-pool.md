# Shared Kafka Writer Pool Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a node-local Go Kafka bus that lets high-concurrency Ray Python workers write to Kafka through a small shared producer pool with NVMe WAL durability.

**Architecture:** Ray workers send pre-serialized records over a local gRPC stream to one Go bus process per node. The bus fsyncs records to an NVMe WAL before acknowledgement, then drains WAL-backed queues to Kafka through a bounded producer pool.

**Tech Stack:** Go, gRPC, protobuf, franz-go or pluggable Kafka writer, Python gRPC client, Ray integration, Prometheus metrics, local NVMe WAL.

---

## Reference Documents

- `docs/architecture/shared-kafka-writer-architecture.md`
- `docs/architecture/transport-decision-grpc-vs-bindings.md`
- `docs/architecture/wal-durability-design.md`
- `docs/architecture/kafka-connection-count-comparison.md`

## Target File Structure

Create these files during implementation:

| Path | Responsibility |
|---|---|
| `proto/kafka_bus/v1/kafka_bus.proto` | Public wire contract for Python and Go. |
| `go.mod` | Go module definition. |
| `cmd/kafka-bus/main.go` | Process entrypoint and config loading. |
| `internal/config/config.go` | Runtime config, defaults, validation. |
| `internal/server/grpc_server.go` | gRPC service implementation. |
| `internal/server/admission.go` | Request validation, quotas, and backpressure decisions. |
| `internal/wal/record.go` | WAL frame and record types. |
| `internal/wal/segment.go` | Segment append, fsync, rotation, scan. |
| `internal/wal/wal.go` | WAL manager, recovery, checkpoint coordination. |
| `internal/drain/drainer.go` | WAL-backed drain queues and retry loop. |
| `internal/kafka/writer.go` | Kafka writer interface. |
| `internal/kafka/franz_writer.go` | franz-go producer implementation. |
| `internal/metrics/metrics.go` | Prometheus metrics registration. |
| `internal/health/health.go` | Readiness and liveness state. |
| `python/kafka_bus_client/__init__.py` | Python package export. |
| `python/kafka_bus_client/client.py` | Python batching client. |
| `python/kafka_bus_client/ray_sink.py` | Ray Data datasink adapter. |
| `python/tests/test_client.py` | Python client unit tests. |
| `deploy/systemd/kafka-bus.service` | VM or bare-metal service unit. |
| `deploy/kubernetes/daemonset.yaml` | Kubernetes DaemonSet deployment. |

## Task 1: Define The Protobuf API

**Files:**

- Create: `proto/kafka_bus/v1/kafka_bus.proto`

- [ ] **Step 1: Write the protocol contract**

Define `KafkaBus`, `Produce`, `GetStatus`, `Drain`, `ProduceRequest`, `ProduceResponse`, `KafkaRecord`, `Header`, `AckMode`, and status enums.

- [ ] **Step 2: Add generated-code workflow**

Add generation commands to project docs or a future `Makefile`.

Expected commands:

```bash
buf generate
python -m grpc_tools.protoc -I proto --python_out=python --grpc_python_out=python proto/kafka_bus/v1/kafka_bus.proto
```

- [ ] **Step 3: Validate API semantics**

Ensure the proto supports batched bidirectional streaming, per-batch sequence numbers, per-record `message_id`, and `ACK_MODE_WAL` plus `ACK_MODE_KAFKA`.

## Task 2: Create Go Service Skeleton

**Files:**

- Create: `go.mod`
- Create: `cmd/kafka-bus/main.go`
- Create: `internal/config/config.go`
- Test: `internal/config/config_test.go`

- [ ] **Step 1: Write config tests**

Test defaults for UDS path, WAL path, producer count, queue limits, and ack timeout.

- [ ] **Step 2: Implement config validation**

Reject empty WAL path, producer count less than 1, hard limits below soft limits, and unsafe disk thresholds.

- [ ] **Step 3: Add process entrypoint**

Load config from environment and flags, initialize logger, metrics, WAL, Kafka writer pool, and gRPC server.

- [ ] **Step 4: Run tests**

```bash
go test ./internal/config
```

Expected: PASS.

## Task 3: Implement WAL Frame And Segment Layer

**Files:**

- Create: `internal/wal/record.go`
- Create: `internal/wal/segment.go`
- Test: `internal/wal/segment_test.go`

- [ ] **Step 1: Write failing append and replay test**

Test that appending records, fsyncing, closing, and scanning returns records in order.

- [ ] **Step 2: Write torn-write recovery test**

Append a partial frame manually and verify scan stops at the last valid CRC frame.

- [ ] **Step 3: Implement frame encode and decode**

Use binary framing with magic, version, length, sequence, and CRC32C.

- [ ] **Step 4: Implement segment append and fsync**

Append batches and support group fsync.

- [ ] **Step 5: Run tests**

```bash
go test ./internal/wal -run Segment
```

Expected: PASS.

## Task 4: Implement WAL Manager And Recovery

**Files:**

- Create: `internal/wal/wal.go`
- Test: `internal/wal/wal_test.go`

- [ ] **Step 1: Write segment rotation test**

Append enough records to rotate segments and verify sequence continuity.

- [ ] **Step 2: Write checkpoint test**

Mark sequences delivered, write checkpoint atomically, restart WAL manager, and verify only undelivered records replay.

- [ ] **Step 3: Implement directory lock**

Prevent two bus processes from owning the same WAL directory.

- [ ] **Step 4: Implement recovery scan**

Scan active and sealed segments, rebuild indexes, truncate torn active segment, and return replay iterators.

- [ ] **Step 5: Run tests**

```bash
go test ./internal/wal
```

Expected: PASS.

## Task 5: Implement Admission Control

**Files:**

- Create: `internal/server/admission.go`
- Test: `internal/server/admission_test.go`

- [ ] **Step 1: Write quota tests**

Test max batch bytes, max record bytes, max records per batch, per-client in-flight bytes, memory queue thresholds, and WAL disk thresholds.

- [ ] **Step 2: Implement validation**

Validate topic, value, headers, partition, message id, batch size, and ack mode.

- [ ] **Step 3: Implement soft and hard threshold decisions**

Soft threshold slows or partially accepts. Hard threshold rejects with retryable `RESOURCE_EXHAUSTED`.

- [ ] **Step 4: Run tests**

```bash
go test ./internal/server -run Admission
```

Expected: PASS.

## Task 6: Implement gRPC Produce Server

**Files:**

- Create: `internal/server/grpc_server.go`
- Test: `internal/server/grpc_server_test.go`

- [ ] **Step 1: Write stream acceptance test**

Send multiple `ProduceRequest` batches on one stream and verify ordered `ProduceResponse` values.

- [ ] **Step 2: Write WAL ack test**

Verify `ACK_MODE_WAL` response is returned only after WAL append and fsync complete.

- [ ] **Step 3: Write backpressure response test**

Force admission hard limit and verify retryable error response.

- [ ] **Step 4: Implement streaming handler**

For each request, validate, append to WAL, enqueue WAL pointers, and respond according to ack mode.

- [ ] **Step 5: Run tests**

```bash
go test ./internal/server
```

Expected: PASS.

## Task 7: Implement Kafka Writer Interface And franz-go Writer

**Files:**

- Create: `internal/kafka/writer.go`
- Create: `internal/kafka/franz_writer.go`
- Test: `internal/kafka/writer_test.go`

- [ ] **Step 1: Define writer interface**

Interface should support async produce, delivery callback, flush, close, and status.

- [ ] **Step 2: Implement fake writer for tests**

Use fake writer in server and drainer tests before requiring a real Kafka broker.

- [ ] **Step 3: Implement franz-go writer**

Configure idempotence, acks all, compression, linger, retry backoff, TLS/SASL, and client id.

- [ ] **Step 4: Run unit tests**

```bash
go test ./internal/kafka
```

Expected: PASS without Kafka broker.

## Task 8: Implement WAL Drainer

**Files:**

- Create: `internal/drain/drainer.go`
- Test: `internal/drain/drainer_test.go`

- [ ] **Step 1: Write drain success test**

Append records, drain through fake writer, mark delivered, and verify checkpoint advances.

- [ ] **Step 2: Write transient failure test**

Fake retriable errors and verify retry without data loss.

- [ ] **Step 3: Write permanent failure test**

Fake permanent error and verify dead-letter behavior.

- [ ] **Step 4: Implement drainer loop**

Read WAL pointers, produce to Kafka, handle callbacks, update checkpoints, and delete delivered segments.

- [ ] **Step 5: Run tests**

```bash
go test ./internal/drain
```

Expected: PASS.

## Task 9: Implement Metrics And Health

**Files:**

- Create: `internal/metrics/metrics.go`
- Create: `internal/health/health.go`
- Test: `internal/health/health_test.go`

- [ ] **Step 1: Add required metrics**

Implement counters, gauges, and histograms listed in `docs/architecture/shared-kafka-writer-architecture.md`.

- [ ] **Step 2: Add health state machine**

Health should distinguish starting, recovering, ready, draining, degraded, and not ready.

- [ ] **Step 3: Run tests**

```bash
go test ./internal/metrics ./internal/health
```

Expected: PASS.

## Task 10: Implement Python Client

**Files:**

- Create: `python/kafka_bus_client/__init__.py`
- Create: `python/kafka_bus_client/client.py`
- Test: `python/tests/test_client.py`

- [ ] **Step 1: Write batching tests**

Test max records, max bytes, linger flush, explicit flush, and retryable failure handling.

- [ ] **Step 2: Implement client API**

Expose `produce()`, `produce_batch()`, `flush()`, and `close()`.

- [ ] **Step 3: Implement environment discovery**

Read `KAFKA_BUS_SOCKET`, `KAFKA_BUS_TARGET`, default ack mode, max batch records, max batch bytes, and linger.

- [ ] **Step 4: Implement bounded local queue**

Prevent Python memory growth when the bus applies backpressure.

- [ ] **Step 5: Run tests**

```bash
python -m pytest python/tests/test_client.py -v
```

Expected: PASS.

## Task 11: Implement Ray Data Sink Adapter

**Files:**

- Create: `python/kafka_bus_client/ray_sink.py`
- Test: `python/tests/test_ray_sink.py`

- [ ] **Step 1: Write sink test with fake client**

Verify rows are serialized, keys are extracted, batches are sent, and flush is called.

- [ ] **Step 2: Implement `KafkaBusDatasink`**

Implement a Ray Data `Datasink` that sends records to the local bus, not to Kafka directly.

- [ ] **Step 3: Add key and value serializers**

Support bytes, string, JSON, and caller-provided serialization functions.

- [ ] **Step 4: Run tests**

```bash
python -m pytest python/tests/test_ray_sink.py -v
```

Expected: PASS.

## Task 12: Add Deployment Manifests

**Files:**

- Create: `deploy/systemd/kafka-bus.service`
- Create: `deploy/kubernetes/daemonset.yaml`
- Create: `deploy/kubernetes/configmap.yaml`

- [ ] **Step 1: Add systemd unit**

Configure user, restart policy, WAL path, UDS directory, metrics port, and graceful stop timeout.

- [ ] **Step 2: Add Kubernetes DaemonSet**

Mount NVMe WAL path, expose UDS via hostPath or shared pod volume, configure resources, probes, and metrics.

- [ ] **Step 3: Add config examples**

Document Kafka bootstrap servers, TLS/SASL, producer count, WAL thresholds, and ack defaults.

## Task 13: Integration And Load Tests

**Files:**

- Create: `tests/integration/docker-compose.kafka.yaml`
- Create: `tests/integration/test_end_to_end.py`
- Create: `tests/load/ray_kafka_bus_load.py`

- [ ] **Step 1: Add local Kafka integration test**

Start Kafka, start bus, send records through Python client, consume from Kafka, verify count and payloads.

- [ ] **Step 2: Add crash recovery test**

Send records with `ACK_MODE_WAL`, kill bus before Kafka drain completes, restart bus, verify records appear in Kafka.

- [ ] **Step 3: Add Kafka outage test**

Stop Kafka, send until WAL soft threshold, verify backpressure, restart Kafka, verify drain resumes.

- [ ] **Step 4: Add connection-count load test**

Compare broker connection counts with Ray `write_kafka()` vs the bus.

- [ ] **Step 5: Run integration tests**

```bash
python -m pytest tests/integration -v
```

Expected: PASS.

## Task 14: Production Readiness Gates

**Files:**

- Create: `docs/runbooks/kafka-bus.md`
- Create: `docs/runbooks/kafka-bus-alerts.md`

- [ ] **Step 1: Add runbook**

Document status, drain, pause ingress, inspect WAL, inspect dead letters, requeue dead letters, and emergency shutdown.

- [ ] **Step 2: Add alerts**

Alert on WAL lag age, WAL disk percent, Kafka delivery failures, backpressure events, recovery loops, and dead-letter growth.

- [ ] **Step 3: Define rollout plan**

Start with shadow writes, then canary Ray jobs, then controlled migration by topic.

## Acceptance Criteria

- Kafka producer count is bounded by `nodes * producers_per_node`.
- Python workers do not create Kafka producers.
- `ACK_MODE_WAL` never returns before fsync succeeds.
- Bus restart replays undelivered WAL records.
- Kafka outage causes bounded WAL growth and then backpressure.
- No unbounded Python or Go memory queues exist.
- Metrics prove broker connection count reduction versus Ray `write_kafka()`.
- Load test demonstrates target records/sec and bytes/sec with acceptable p99 latency.

## Initial Configuration Recommendation

```text
producers_per_node = 2
ack_mode_default = ACK_MODE_WAL
python_batch_records = 1000
python_batch_bytes = 4 MiB
python_linger_ms = 2
wal_fsync_linger_ms = 2
wal_segment_bytes = 256 MiB
wal_soft_limit_percent = 50
wal_hard_limit_percent = 80
kafka_linger_ms = 10
kafka_compression = lz4
kafka_acks = all
kafka_idempotence = true
```

Tune after measuring on production-like NVMe and Kafka brokers.
