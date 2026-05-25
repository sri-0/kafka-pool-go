# Kafka Connection Count Comparison

## Summary

The Go Kafka bus dramatically reduces Kafka producer instances and broker connections because producer count scales with Ray nodes instead of Ray workers or Ray write tasks.

Ray `Dataset.write_kafka()` is useful, but its producer lifecycle is per Ray write task. The Go bus changes the lifecycle to per node.

## Compared Options

| Option | Kafka producer owner | Producer lifetime | Producer count scales with | Connection count scales with |
|---|---|---|---|---|
| Ray `Dataset.write_kafka()` | Ray write task | One write task invocation | Concurrent Ray write tasks | Concurrent Ray write tasks times brokers touched |
| Custom Python producer in each Ray worker | Ray worker process | Worker process | Ray worker processes | Ray workers times brokers touched |
| Node-local Go Kafka bus | Go bus process on each node | Node service lifetime | Ray nodes times configured producers per node | Ray nodes times producer pool size times brokers touched |

## Important Assumptions

Kafka clients do not usually maintain just one TCP connection. A producer connects to bootstrap brokers, metadata brokers, and partition leaders as needed. At steady state, a producer can touch multiple brokers.

For comparison, define:

```text
N = Ray nodes
W = Ray worker processes per node that may write
T = concurrent Ray write tasks per node
B = Kafka brokers touched per producer
P = Go bus Kafka producers per node
```

Approximate broker connection count:

| Option | Approximate Kafka producer instances | Approximate broker connections |
|---|---:|---:|
| Ray `write_kafka()` | `N * T` | `N * T * B` |
| Per-worker Python producer | `N * W` | `N * W * B` |
| Go Kafka bus | `N * P` | `N * P * B` |

The Go bus reduces Kafka connections by approximately:

```text
Ray write_kafka vs Go bus: T / P
Per-worker producer vs Go bus: W / P
```

## Example Cluster Comparison

Assumptions:

```text
Ray nodes (N): 20
Ray worker processes per node (W): 64
Concurrent Ray write tasks per node (T): 64
Kafka brokers touched per producer (B): 6
Go producers per node (P): 2
```

| Option | Producer Instances | Broker Connections | Relative to Go Bus |
|---|---:|---:|---:|
| Ray `write_kafka()` | `20 * 64 = 1,280` | `1,280 * 6 = 7,680` | 32x more |
| Per-worker Python producer | `20 * 64 = 1,280` | `1,280 * 6 = 7,680` | 32x more |
| Go Kafka bus | `20 * 2 = 40` | `40 * 6 = 240` | baseline |

In this example, the bus cuts approximate Kafka broker connections from 7,680 to 240.

## Smaller Example

Assumptions:

```text
Ray nodes (N): 8
Concurrent Ray write tasks per node (T): 32
Kafka brokers touched per producer (B): 3
Go producers per node (P): 1
```

| Option | Producer Instances | Broker Connections | Relative to Go Bus |
|---|---:|---:|---:|
| Ray `write_kafka()` | `8 * 32 = 256` | `256 * 3 = 768` | 32x more |
| Go Kafka bus | `8 * 1 = 8` | `8 * 1 * 3 = 24` | baseline |

In this example, the bus cuts approximate Kafka broker connections from 768 to 24.

## Larger Example

Assumptions:

```text
Ray nodes (N): 50
Concurrent Ray write tasks per node (T): 128
Kafka brokers touched per producer (B): 9
Go producers per node (P): 4
```

| Option | Producer Instances | Broker Connections | Relative to Go Bus |
|---|---:|---:|---:|
| Ray `write_kafka()` | `50 * 128 = 6,400` | `6,400 * 9 = 57,600` | 32x more |
| Go Kafka bus | `50 * 4 = 200` | `200 * 9 = 1,800` | baseline |

In this example, the bus cuts approximate Kafka broker connections from 57,600 to 1,800.

## Why the Reduction Is Real

Ray `write_kafka()` creates the Kafka producer in the write task process. Even though `confluent-kafka` is thread-safe and fast, the producer is not shared across Ray processes or tasks.

The Go bus creates a fixed number of producers per node. All local Ray workers multiplex through those producers.

```text
Ray write_kafka:
worker task -> Kafka producer -> Kafka brokers
worker task -> Kafka producer -> Kafka brokers
worker task -> Kafka producer -> Kafka brokers

Go bus:
worker task -> local bus
worker task -> local bus -> fixed producer pool -> Kafka brokers
worker task -> local bus
```

## Connection Count Table Template

Use this table with real numbers from your Ray cluster.

| Input | Value |
|---|---:|
| Ray nodes (`N`) |  |
| Concurrent write tasks per node (`T`) |  |
| Ray writer worker processes per node (`W`) |  |
| Kafka brokers touched per producer (`B`) |  |
| Go bus producers per node (`P`) |  |

| Option | Formula | Result |
|---|---|---:|
| Ray `write_kafka()` producer instances | `N * T` |  |
| Ray `write_kafka()` broker connections | `N * T * B` |  |
| Per-worker Python producer instances | `N * W` |  |
| Per-worker Python broker connections | `N * W * B` |  |
| Go bus producer instances | `N * P` |  |
| Go bus broker connections | `N * P * B` |  |
| Ray `write_kafka()` connection reduction factor | `T / P` |  |
| Per-worker connection reduction factor | `W / P` |  |

## Caveats

Connection counts are approximate. Actual counts vary with:

- Number of topic partitions.
- Partition leader distribution across brokers.
- Kafka metadata refresh behavior.
- Authentication and coordinator connections.
- Idle connection settings.
- Client library behavior.
- Multiple Kafka clusters or authentication profiles.

The comparison remains directionally correct because the scaling dimension changes from workers or tasks to nodes.

## Recommended Initial Producer Pool Size

| Workload | Producers per node (`P`) |
|---|---:|
| Single Kafka cluster, moderate throughput | 1 |
| High throughput, compression enabled | 2 |
| Very high throughput or many hot topics | 4 |
| Multiple Kafka clusters or auth profiles | 1 to 4 per profile |

Start small and scale `P` only when metrics show one producer cannot keep up.

## Operational Metric To Prove The Reduction

Measure before and after:

- Broker-side client connection count by client id.
- Kafka network processor idle percent.
- Authentication request rate.
- Producer request rate by client id.
- Ray worker count and write task concurrency.
- Bus producer count per node.

Set `client.id` clearly:

```text
Ray write_kafka: ray-write-kafka-<job>-<task>
Go bus: kafka-bus-<cluster>-<node>-<producer-index>
```

The bus should make broker-side connection graphs collapse from thousands of client ids to roughly `nodes * producers_per_node` client ids.
