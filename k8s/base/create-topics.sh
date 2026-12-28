#!/usr/bin/env bash
# Shared by Docker Compose and Kubernetes. Safe to run repeatedly.
set -euo pipefail
create() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1
}
# The image topic's partition count caps the number of parallel inference workers.
create iot_images "${PARTITIONS:-8}"
create inference_result "${PARTITIONS:-8}"
create iot_images_dlq 1
