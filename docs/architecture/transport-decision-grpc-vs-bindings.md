# Transport Decision: gRPC Service vs Go-Python Bindings

## Decision

Use a separate Go process with gRPC streaming over a Unix domain socket.

Do not use Go-Python bindings for the primary write path.

## Context

The goal is to reduce Kafka connections across many Ray Python workers. The important requirement is not just moving producer code from Python to Go. The important requirement is sharing long-lived Kafka producers across many Python processes on the same node.

Go-Python bindings do not naturally provide that sharing. If every Python worker loads a Go shared library, every worker still has its own Go runtime, memory queues, WAL handles, and Kafka producers unless the library itself talks to a separate daemon. At that point, the daemon is the architecture and the binding is only an IPC client.

## Options Compared

| Option | Summary | Connection Reduction | Packaging Risk | Runtime Isolation | WAL Centralization | Recommendation |
|---|---|---:|---:|---:|---:|---|
| gRPC over Unix socket to Go daemon | Python workers talk to one node-local Go process | High | Low | High | High | Use this |
| gRPC over localhost TCP to Go daemon | Same as Unix socket, but TCP loopback | High | Low | High | High | Acceptable fallback |
| Go shared library loaded via Python `ctypes` or cgo | Go runs inside every Python worker process | Low unless it also calls a daemon | High | Low | Low | Do not use |
| Python C extension wrapping Go | Similar to shared library, more custom build work | Low unless it also calls a daemon | High | Low | Low | Do not use |
| Raw Unix socket custom protocol | Daemon architecture without gRPC | High | Medium | High | High | Possible later only if gRPC overhead proves material |
| HTTP/JSON local daemon | Simple but inefficient for high-volume binary payloads | High | Low | High | High | Not recommended |

## Why gRPC Wins

gRPC gives a stable language boundary and a first-class streaming API.

Benefits:

- One Go process per node can serve all local Ray worker processes.
- Bidirectional streaming supports batching, flow control, and asynchronous acknowledgements.
- Protobuf keeps records binary-safe without ad hoc framing.
- gRPC generated clients are boring to package in Python.
- Unix domain sockets avoid opening a routable network port.
- The Go daemon can crash and restart independently from Ray workers.
- The WAL is centralized and can be recovered once per node.
- The bus can expose health, drain, and metrics endpoints consistently.

## Why Bindings Are the Wrong Primary Interface

Go-Python bindings look attractive because they avoid RPC overhead, but they work against the main goal.

Problems:

- Each Ray worker is a separate process, so a binding is loaded separately in each worker.
- A binding cannot share in-memory producers across Python processes without another shared service.
- Go shared libraries introduce cgo, platform, and deployment friction.
- Crashes, panics, memory leaks, or Go runtime issues can take down the Python worker.
- Coordinating a single WAL across many processes is harder and more dangerous than using one daemon.
- Binding lifecycle must match Ray worker lifecycle, which may be short-lived and bursty.
- Packaging Go shared objects into Python environments across Ray images is brittle.

Bindings are only reasonable for a thin client that calls a local daemon. But if the client is just IPC, generated gRPC stubs are simpler and safer.

## Expected Overhead

The gRPC overhead should not dominate if the client batches records.

Avoid:

```text
one gRPC message per Kafka record
```

Prefer:

```text
1,000 to 10,000 records per gRPC message
1 to 4 MiB per ProduceRequest
1 to 5 ms linger in the Python client
```

The Kafka write path, NVMe fsync, compression, and broker acknowledgement will usually dominate once batching is enabled.

## Transport Recommendation

Use this order:

1. gRPC over Unix domain socket for production on each Ray node.
2. gRPC over localhost TCP for development or environments without UDS support.
3. Raw custom UDS protocol only if profiling proves gRPC is a bottleneck.

## Python API Recommendation

Expose an explicit Python client first:

```python
from kafka_bus_client import KafkaBusClient

client = KafkaBusClient.from_env()
client.produce("topic", key=b"k", value=b"v")
client.flush(ack="wal")
```

Then add adapters:

- Ray task helper.
- Ray actor helper.
- Ray Data `Datasink` adapter.

Keep the Python client dumb. It should serialize, batch, retry, and apply backpressure. It should not contain Kafka producer logic.

## Final Recommendation

Build the Go service as the core product. Use protobuf plus gRPC streaming as the process boundary. Do not invest in Go-Python bindings unless there is a narrow performance problem after the daemon architecture is already working and measured.
