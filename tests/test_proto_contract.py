from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[1]
PROTO = ROOT / "proto" / "kafka_bus" / "v1" / "kafka_bus.proto"


def read_proto() -> str:
    return PROTO.read_text(encoding="utf-8")


def block_named(source: str, kind: str, name: str) -> str:
    match = re.search(rf"{kind}\s+{name}\s*\{{(?P<body>.*?)\n\}}", source, re.S)
    if not match:
        raise AssertionError(f"missing {kind} {name}")
    return match.group("body")


class ProtoContractTest(unittest.TestCase):
    def test_kafka_bus_service_uses_streaming_produce_and_admin_rpcs(self) -> None:
        proto = read_proto()
        service = block_named(proto, "service", "KafkaBus")

        self.assertIn(
            "rpc Produce(stream ProduceRequest) returns (stream ProduceResponse);",
            service,
        )
        self.assertIn("rpc GetStatus(GetStatusRequest) returns (GetStatusResponse);", service)
        self.assertIn("rpc Drain(DrainRequest) returns (DrainResponse);", service)

    def test_produce_request_supports_client_sequence_ack_mode_and_batches(self) -> None:
        proto = read_proto()
        request = block_named(proto, "message", "ProduceRequest")

        self.assertRegex(request, r"string\s+client_id\s*=\s*1;")
        self.assertRegex(request, r"uint64\s+client_sequence\s*=\s*2;")
        self.assertRegex(request, r"AckMode\s+ack_mode\s*=\s*3;")
        self.assertRegex(request, r"repeated\s+KafkaRecord\s+records\s*=\s*4;")

    def test_kafka_record_carries_raw_payload_headers_and_message_id(self) -> None:
        proto = read_proto()
        record = block_named(proto, "message", "KafkaRecord")

        expected_fields = [
            r"string\s+topic\s*=\s*1;",
            r"bytes\s+key\s*=\s*2;",
            r"bytes\s+value\s*=\s*3;",
            r"repeated\s+Header\s+headers\s*=\s*4;",
            r"int32\s+partition\s*=\s*5;",
            r"int64\s+timestamp_ms\s*=\s*6;",
            r"string\s+message_id\s*=\s*7;",
            r"map<string,\s*string>\s+attributes\s*=\s*8;",
        ]
        for field in expected_fields:
            self.assertRegex(record, field)

    def test_ack_modes_and_statuses_are_explicit(self) -> None:
        proto = read_proto()
        ack_mode = block_named(proto, "enum", "AckMode")
        response_status = block_named(proto, "enum", "ProduceStatus")

        self.assertIn("ACK_MODE_UNSPECIFIED = 0;", ack_mode)
        self.assertIn("ACK_MODE_WAL = 1;", ack_mode)
        self.assertIn("ACK_MODE_KAFKA = 2;", ack_mode)
        self.assertIn("PRODUCE_STATUS_UNSPECIFIED = 0;", response_status)
        self.assertIn("PRODUCE_STATUS_ACCEPTED = 1;", response_status)
        self.assertIn("PRODUCE_STATUS_RETRYABLE_ERROR = 2;", response_status)
        self.assertIn("PRODUCE_STATUS_PERMANENT_ERROR = 3;", response_status)


if __name__ == "__main__":
    unittest.main()
