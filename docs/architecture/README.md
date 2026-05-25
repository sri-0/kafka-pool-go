# Ray Kafka Shared Writer Pool Architecture Notes

This directory captures the design notes for replacing per-Ray-worker Kafka producers with a node-local Go Kafka bus.

Files:

- `shared-kafka-writer-architecture.md`: end-to-end service architecture.
- `transport-decision-grpc-vs-bindings.md`: gRPC vs Go-Python bindings decision record.
- `wal-durability-design.md`: NVMe WAL and recovery design.
- `kafka-connection-count-comparison.md`: connection-count comparison between Ray `write_kafka` and the Go bus design.

Implementation plan:

- `../superpowers/plans/2026-05-25-shared-kafka-writer-pool.md`
