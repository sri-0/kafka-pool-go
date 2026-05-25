# Shared Kafka Writer Architecture

## Goal

Reduce Kafka connection explosion from Ray Python workers by moving Kafka producing into a node-local Go process with a bounded, durable, high-throughput write path.

The target shape is one Kafka bus per Ray node. Ray workers send records to the local bus over IPC. The bus persists records to an NVMe WAL, then drains them to Kafka through a small fixed set of long-lived Kafka producers.

## Current Problem

Ray workers and actors run as separate Python processes. A Python global Kafka producer is only global inside one process, not across the node or cluster. Ray Data `Dataset.write_kafka()` now uses `confluent-kafka`, which is the right Python client for throughput, but each Ray write task creates its own `Producer` inside `KafkaDatasink.write()`.

That means producer count scales with Ray write task concurrency, and connection count scales roughly with:

```text
active_ray_write_tasks * brokers_touched_per_producer
```

At high parallelism this creates avoidable broker connection pressure, repeated authentication, repeated metadata load, poor cross-worker batching, and larger failure blast radius.

## Proposed Topology

```text
Ray node

  Python Ray workers and actors
    -> Python kafka_bus_client
    -> local gRPC stream over Unix domain socket

  Go kafka-bus process
    -> gRPC ingress
    -> admission control
    -> NVMe WAL append and fsync
    -> in-memory drain queues with WAL offsets only
    -> Kafka writer pool
    -> Kafka brokers
```

## Process Boundary

The Go bus must be a separate process, not a Go library embedded into Python. This is what gives us real sharing across Ray workers on the same node.

One process per node provides:

- Fixed producer count per node.
- Centralized WAL and recovery state.
- Centralized backpressure.
- Centralized metrics and health checks.
- Isolation from Python worker crashes, GIL pressure, and Ray worker recycling.

## Deployment Model

Recommended deployment options:

1. Kubernetes DaemonSet when Ray runs on Kubernetes.
2. systemd service when Ray runs on VMs or bare metal.
3. Ray node startup hook only for development or single-user clusters.

The service should expose:

- Unix domain socket: `/var/run/kafka-bus/kafka-bus.sock`
- Optional loopback TCP: `127.0.0.1:<port>` for environments where Unix sockets are awkward.
- Prometheus metrics: `127.0.0.1:<metrics_port>/metrics`
- Health endpoint or gRPC health service.

Use Unix sockets in production unless there is a deployment reason not to. Unix sockets avoid opening a network listener, reduce local TCP overhead, and are easy to protect with file permissions.

## Data Contract

The bus should operate on bytes, not Python objects. Python workers should serialize application records before sending them to the bus.

Record fields:

```text
topic: string
key: bytes optional
value: bytes required
headers: repeated key/value bytes
partition: int32 optional
timestamp_ms: int64 optional
message_id: string required for dedupe and tracing
attributes: map<string,string> optional
```

The `message_id` should be deterministic where possible. Good candidates:

- Source Kafka topic, partition, offset, and transform version.
- Input file path plus row index.
- Upstream event id plus output kind.
- Ray job id plus deterministic per-input sequence only if retries preserve the same id.

The bus should not assume that Ray retries are unique. It should assume duplicate submissions can happen.

## gRPC API Shape

Use bidirectional streaming for high-throughput clients:

```proto
service KafkaBus {
  rpc Produce(stream ProduceRequest) returns (stream ProduceResponse);
  rpc GetStatus(GetStatusRequest) returns (GetStatusResponse);
  rpc Drain(DrainRequest) returns (DrainResponse);
}
```

Request shape:

```proto
message ProduceRequest {
  string client_id = 1;
  uint64 client_sequence = 2;
  AckMode ack_mode = 3;
  repeated KafkaRecord records = 4;
}

enum AckMode {
  ACK_MODE_UNSPECIFIED = 0;
  ACK_MODE_WAL = 1;
  ACK_MODE_KAFKA = 2;
}
```

Response shape:

```proto
message ProduceResponse {
  uint64 client_sequence = 1;
  ProduceStatus status = 2;
  uint64 wal_offset = 3;
  string error_code = 4;
  string error_message = 5;
}
```

Do not send one gRPC request per Kafka record. Send batches of records.

Initial batch defaults:

| Setting | Initial Value | Notes |
|---|---:|---|
| Python client max batch records | 1,000 | Increase after profiling. |
| Python client max batch bytes | 1 to 4 MiB | Keep gRPC messages below large-frame limits. |
| Python client linger | 1 to 5 ms | Low latency while allowing batching. |
| Bus WAL group commit interval | 1 to 5 ms | Tune against NVMe fsync behavior. |
| Bus Kafka batch linger | 5 to 20 ms | Kafka throughput optimization. |

## Acknowledgement Semantics

Use two explicit acknowledgement modes.

| Mode | Python success means | Data loss profile | Use case |
|---|---|---|---|
| `ACK_MODE_WAL` | Records are fsynced to local NVMe WAL | Safe across bus process crash; not safe against permanent node or disk loss unless the NVMe is persistent and recovered | Default for high throughput with local durable disks |
| `ACK_MODE_KAFKA` | Records were delivered to Kafka | Stronger end-to-end signal; Python workers wait longer and retain pressure | Critical paths where Ray can tolerate waiting |

`ACK_MODE_WAL` is recommended for the main architecture because it gives fast worker release while keeping records recoverable after service restart. If the cluster can permanently lose local NVMe contents, `ACK_MODE_WAL` is not sufficient for absolute no-data-loss. In that case, use `ACK_MODE_KAFKA`, a replicated WAL, or a persistent disk class with recovery guarantees.

## Backpressure Strategy

The bus must prefer backpressure over backlog growth.

Bounded resources:

- Max total WAL bytes.
- Max open WAL segment bytes.
- Max in-memory queued bytes.
- Max in-memory queued records.
- Max per-client in-flight bytes.
- Max per-topic in-flight bytes.

Behavior by threshold:

| Threshold | Behavior |
|---|---|
| Soft queue threshold | Increase client response latency and reduce accepted batch size. |
| Hard queue threshold | Return `RESOURCE_EXHAUSTED` for new writes. |
| WAL disk soft threshold | Throttle clients and prioritize draining. |
| WAL disk hard threshold | Reject writes before disk is full. |
| Kafka unhealthy | Continue accepting only until WAL soft threshold, then backpressure. |

Python workers must treat `RESOURCE_EXHAUSTED`, `UNAVAILABLE`, and `DEADLINE_EXCEEDED` as retryable unless the response marks the batch as durably accepted.

## Kafka Writer Pool

The bus should expose a producer pool abstraction, but not a raw connection pool. Kafka clients manage their own broker connections internally.

Recommended starting point:

- 1 producer per node for a single Kafka cluster and moderate topic count.
- 2 to 4 producers per node if CPU compression, callback handling, or partition fan-out saturates one producer.
- Separate producer pool per Kafka cluster or materially different authentication profile.

Do not create one producer per Ray worker. Do not create one producer per request.

Recommended Go client:

- Start with `franz-go` (`github.com/twmb/franz-go/pkg/kgo`) for a pure-Go, high-performance producer with good Kafka protocol coverage.
- Consider `confluent-kafka-go` only if you need strict parity with librdkafka behavior and can accept cgo packaging.

Producer settings to support high throughput and durability:

```text
acks=all
enable.idempotence=true where supported
compression.type=lz4 or zstd
linger.ms=5-20
batch.size tuned to workload
delivery timeout bounded
retry backoff bounded
```

## Python Client Design

The Python client should be a small dependency used by Ray tasks and actors.

Responsibilities:

- Serialize application rows to bytes.
- Maintain one gRPC channel per worker process.
- Batch records in a background thread or explicit batch API.
- Apply local bounded queue limits.
- Retry retryable failures with exponential backoff.
- Surface durable acknowledgement failures to Ray.
- Attach deterministic `message_id` values when configured.

Recommended APIs:

```python
client = KafkaBusClient.from_env()
client.produce(topic, key=key_bytes, value=value_bytes, headers=headers)
client.flush(ack="wal")
```

For Ray Data compatibility, add a `Datasink` later that sends to the local bus instead of constructing `confluent_kafka.Producer` inside each write task.

## Observability

The bus should export metrics from day one.

Required metrics:

- `bus_ingress_records_total`
- `bus_ingress_bytes_total`
- `bus_wal_append_latency_seconds`
- `bus_wal_fsync_latency_seconds`
- `bus_wal_lag_bytes`
- `bus_wal_segments_open`
- `bus_queue_records`
- `bus_queue_bytes`
- `bus_kafka_produce_latency_seconds`
- `bus_kafka_records_delivered_total`
- `bus_kafka_records_failed_total`
- `bus_kafka_retries_total`
- `bus_backpressure_events_total`
- `bus_recovery_replayed_records_total`

Structured logs should include:

- `node_id`
- `ray_job_id`
- `client_id`
- `topic`
- `message_id`
- `wal_segment`
- `wal_offset`
- `kafka_partition`
- `kafka_offset`

## Failure Model

| Failure | Expected Behavior |
|---|---|
| Ray worker crashes before bus ack | Worker or Ray retry resubmits. No durable acceptance happened. |
| Ray worker crashes after WAL ack | Bus owns the record and drains from WAL. |
| Bus process crashes | On restart, scan WAL and resume draining undelivered records. |
| Kafka temporarily unavailable | WAL grows until soft threshold, then backpressure. |
| Kafka rejects record permanently | Move to dead-letter WAL/topic and surface metrics. |
| Node permanently lost with local-only WAL | Data can be lost unless NVMe is recoverable or replicated. |

The final row is important. A node-local WAL provides strong process-crash protection, but it is not a substitute for replicated durable storage if node loss is in scope.

## Open Decisions

| Decision | Recommendation |
|---|---|
| IPC transport | gRPC streaming over Unix domain sockets. |
| WAL ack mode | Start with `ACK_MODE_WAL`, optionally allow `ACK_MODE_KAFKA` per request. |
| Kafka Go client | Start with `franz-go`; keep writer interface pluggable. |
| Dedupe | Require deterministic `message_id`; begin with observability, add compacted dedupe ledger only if needed. |
| Ray integration | Start with explicit Python client; add Ray Data sink adapter after service stabilizes. |
