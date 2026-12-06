#!/usr/bin/env bash
# Create the Kafka topics (safe to run again).
#   suntingan      live id.wikipedia article edits; 3 partitions, key = judul, kept 7 days for replay
#   suntingan-ulang replay of past edits (suntingan_producer.py --since), same settings as suntingan
#   suntingan-uji  throughput test only; kept 1 hour
set -euo pipefail
source "$(cd "$(dirname "$0")/.." && pwd)/env.sh"
topics() { "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" "$@"; }
topics --create --if-not-exists --topic suntingan --partitions 3 --replication-factor 1 \
  --config retention.ms=604800000
topics --create --if-not-exists --topic suntingan-ulang --partitions 3 --replication-factor 1 \
  --config retention.ms=604800000
topics --create --if-not-exists --topic suntingan-uji --partitions 3 --replication-factor 1 \
  --config retention.ms=3600000
topics --describe --topic suntingan
