.PHONY: test proto-lint proto-generate

test:
	python3 -m unittest discover -s tests

proto-lint:
	buf lint

proto-generate:
	buf generate
	python3 -m grpc_tools.protoc -I proto --python_out=python --grpc_python_out=python proto/kafka_bus/v1/kafka_bus.proto
