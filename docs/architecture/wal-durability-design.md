# WAL Durability Design

## Goal

Persist records to local NVMe before acknowledging them to Ray workers, while keeping steady-state backlog near zero by draining to Kafka continuously.

The WAL is the bus-owned source of truth for records that have been accepted from Python but not yet confirmed as delivered to Kafka.

## Non-Negotiable Requirements

- No acknowledged record may be lost on Go process crash.
- WAL append must happen before `ACK_MODE_WAL` is returned.
- WAL writes must be fsynced, preferably with group commit.
- Memory queues must be bounded.
- Disk usage must be bounded with soft and hard thresholds.
- Kafka outage must cause backpressure before disk fills.
- Restart must replay undelivered WAL entries.
- Dead-letter behavior must be explicit for permanent Kafka failures.

## Scope of Durability

Local NVMe WAL protects against:

- Go process crash.
- Go process restart.
- Ray worker crash after WAL acknowledgement.
- Kafka temporary unavailability.

Local NVMe WAL does not protect against:

- Permanent node loss.
- Permanent NVMe loss.
- Cloud instance termination that destroys local disks.
- Operator cleanup of WAL directories before drain completes.

If those failures are in scope, add one of these:

- `ACK_MODE_KAFKA` for records that must not be released until Kafka confirms delivery.
- Replicated WAL using network-attached persistent disks or quorum storage.
- A secondary emergency raw-events Kafka cluster or object-store spool.

## Write Path

```text
Python client
  -> ProduceRequest batch
  -> Go bus validation
  -> assign WAL sequence numbers
  -> append framed records to WAL segment
  -> fsync group commit
  -> enqueue lightweight WAL pointers
  -> return ACK_MODE_WAL response
  -> Kafka drain loop sends records
  -> Kafka delivery callback marks delivered
  -> WAL segment is checkpointed and deleted when safe
```

The in-memory queue should hold WAL pointers, not full payload copies, where practical.

## WAL Record Format

Use a framed binary format. Avoid JSON for WAL records.

Each frame:

```text
magic: uint32
version: uint16
flags: uint16
record_length: uint32
crc32c: uint32
sequence: uint64
topic_length: uint16
key_length: uint32
value_length: uint32
headers_length: uint32
payload: protobuf or compact binary payload
```

Frame-level CRC allows recovery to stop cleanly at the last complete valid record after a crash.

## Segment Layout

Directory shape:

```text
/var/lib/kafka-bus/wal/
  node-id/
    active/
      00000000000000000001.wal
      00000000000000000001.idx
    sealed/
      00000000000000000000.wal
      00000000000000000000.idx
    checkpoints/
      writer-state.json
    deadletter/
      00000000000000000002.dlq.wal
```

Segment lifecycle:

| State | Meaning |
|---|---|
| active | Current append target. |
| sealed | No more appends; still may contain undelivered records. |
| delivered | All records delivered to Kafka and checkpointed. |
| deleted | Segment removed after retention delay. |
| deadletter | Contains permanently failed records. |

## Index File

The index file maps WAL sequence numbers to byte offsets.

Index entry:

```text
sequence: uint64
offset: uint64
length: uint32
topic_hash: uint64
partition_hint: int32
```

The index can be rebuilt from the WAL file on recovery. Treat it as an optimization, not the source of truth.

## Checkpointing

Maintain a checkpoint for the highest safely delivered sequence per drain shard.

Shard choices:

- `topic + partition` when partition is known.
- `topic + hash(key) % N` when partition is not fixed.
- `topic` for low-volume topics.

Checkpoint file should be written atomically:

```text
write temp file
fsync temp file
rename over checkpoint
fsync parent directory
```

Deleting WAL before checkpoint is durable is not allowed.

## Drain Model

Prefer sharded ordered drains.

```text
WAL append shard -> drain queue -> Kafka producer -> delivery callback -> checkpoint
```

This makes segment cleanup simpler and preserves per-key or per-partition ordering where configured.

The Kafka producer can still batch internally across records.

## Fsync Strategy

Fsync every batch independently is safest but may be too slow. Use group commit:

| Setting | Initial Value |
|---|---:|
| max records per fsync group | 1,000 to 10,000 |
| max bytes per fsync group | 1 to 8 MiB |
| max fsync linger | 1 to 5 ms |

Python acknowledgements wait for the fsync group containing their batch.

Use NVMe metrics to tune. Measure p50, p95, and p99 fsync latency under expected concurrency.

## Minimal Backlog Policy

The WAL should usually be close to empty. It exists for durability and burst absorption, not as a long-term queue.

Targets:

| Metric | Target |
|---|---:|
| steady-state WAL lag | near 0 bytes |
| normal WAL age p99 | less than 5 seconds |
| Kafka outage WAL growth | bounded by disk threshold |
| in-memory queue depth | bounded by configured bytes |

Backpressure starts before WAL becomes large.

Recommended thresholds:

| Threshold | Example |
|---|---:|
| WAL soft limit | 50 percent of allocated WAL disk budget |
| WAL hard limit | 80 percent of allocated WAL disk budget |
| memory soft limit | 60 percent of queue memory budget |
| memory hard limit | 80 percent of queue memory budget |

At soft limit, slow or partially reject new requests. At hard limit, reject new requests with retryable `RESOURCE_EXHAUSTED`.

## Dedupe Strategy

At-least-once delivery means duplicates are possible after retries or ambiguous Kafka delivery failures. The WAL prevents loss, not duplication.

Use deterministic `message_id` on every record.

Initial behavior:

- Store `message_id` in Kafka headers.
- Log and metric duplicate-looking submissions per client when detected in memory.
- Allow downstream consumers to dedupe by `message_id` where needed.

Optional later behavior:

- Maintain a compacted Kafka dedupe topic keyed by `message_id`.
- Maintain a local rolling Bloom filter for recent duplicates.
- Add an application-level idempotency table if exactly-once-like behavior is required.

## Dead Letter Handling

Permanent failures must not block the entire WAL forever.

Examples:

- Message exceeds broker max size.
- Topic authorization failure.
- Invalid topic.
- Serialization contract violation caught by bus validation.

Behavior:

1. Mark record as permanently failed.
2. Write record plus error metadata to dead-letter WAL or dead-letter Kafka topic.
3. Increment high-severity metric.
4. Continue draining other records if policy allows.

Dead-letter policy should be explicit per topic.

## Recovery Algorithm

On startup:

1. Acquire exclusive WAL directory lock.
2. Load latest checkpoint state.
3. Scan active and sealed WAL segments in sequence order.
4. Validate frames and CRC.
5. Truncate the active segment to the last valid frame if needed.
6. Rebuild missing index files.
7. Re-enqueue records beyond committed checkpoints.
8. Resume Kafka drains.
9. Expose `recovering=true` in health until replay has caught up.

Readiness should fail during recovery if the bus cannot accept more records safely.

## Required Tests

The implementation plan should include tests for:

- Append and replay records.
- CRC detects torn writes.
- Segment rotation.
- Checkpoint persistence.
- Recovery after crash before checkpoint.
- Recovery after crash after checkpoint.
- Backpressure at memory soft and hard limits.
- Backpressure at WAL soft and hard limits.
- Kafka temporary outage with WAL growth.
- Permanent Kafka failure and dead-letter behavior.

## Operational Runbook Requirements

Operators need commands for:

- Show bus status.
- Show WAL lag by topic and shard.
- Pause ingress.
- Drain WAL.
- Stop after drain.
- Inspect dead-letter records.
- Requeue dead-letter records after fix.
- Emergency stop before disk full.

The bus should support graceful shutdown:

```text
mark ingress draining
reject new requests
flush active WAL group
drain Kafka up to timeout
write checkpoint
exit
```
