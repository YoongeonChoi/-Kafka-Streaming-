#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:9092}"

KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"
KAFKA_CONFIGS="/opt/kafka/bin/kafka-configs.sh"

echo "[init-kafka] waiting for broker: ${BOOTSTRAP}"
until ${KAFKA_TOPICS} --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; do
  sleep 2
  echo "[init-kafka] still waiting..."
done

create_topic() {
  local topic="$1"
  local partitions="$2"
  local replication="$3"
  shift 3
  echo "[init-kafka] create topic: ${topic} (p=${partitions}, rf=${replication})"
  ${KAFKA_TOPICS} --bootstrap-server "${BOOTSTRAP}" --create --if-not-exists \
    --topic "${topic}" --partitions "${partitions}" --replication-factor "${replication}" "$@" || true
}

alter_topic_config() {
  local topic="$1"
  local config="$2"
  echo "[init-kafka] alter config: ${topic} -> ${config}"
  ${KAFKA_CONFIGS} --bootstrap-server "${BOOTSTRAP}" \
    --entity-type topics --entity-name "${topic}" \
    --alter --add-config "${config}" || true
}

# Raw topics
create_topic "clickstream.raw.v1" 6 1
create_topic "orders.raw.v1" 3 1

# DLQ + alerts
create_topic "events.dlq.v1" 1 1
create_topic "alerts.v1" 1 1

# Metrics (compacted)
create_topic "metrics.1m.v1" 3 1
create_topic "dlq.1m.v1" 1 1

# Compaction 설정: 같은 key(window_start)로 온 최신 값만 남기기
alter_topic_config "metrics.1m.v1" "cleanup.policy=compact,min.cleanable.dirty.ratio=0.01,segment.ms=60000"
alter_topic_config "dlq.1m.v1" "cleanup.policy=compact,min.cleanable.dirty.ratio=0.01,segment.ms=60000"

# DLQ/alerts retention 7일(데모용)
alter_topic_config "events.dlq.v1" "retention.ms=604800000"
alter_topic_config "alerts.v1" "retention.ms=604800000"

echo "[init-kafka] done"
