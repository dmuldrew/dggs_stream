#!/usr/bin/env bash
# Start a one-node Kafka broker in Docker for the live Kafka tests (docs/testing.md) and wait
# until it answers on 127.0.0.1:9092. Usage: scripts/kafka_test_broker.sh [container name]
# The address is numeric because the port is published on IPv4 only: a client that resolves
# `localhost` to ::1 first is refused, and can keep retrying it until its call times out.
set -euo pipefail

name="${1:-dggs-stream-kafka}"
# apache/kafka 4.4.0
image="apache/kafka@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f"

# Any KAFKA_* variable replaces the image's whole default configuration, so all of it is here.
docker run -d --name "$name" -p 127.0.0.1:9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  "$image" > /dev/null

for _ in $(seq 30); do
  if docker exec "$name" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server 127.0.0.1:9092 --list > /dev/null 2>&1; then
    echo "Kafka is ready on 127.0.0.1:9092 (container $name)"
    exit 0
  fi
  sleep 1
done
docker logs "$name"
echo "Kafka did not start" >&2
exit 1
