#!/usr/bin/env bash
set -euo pipefail

KAFKA_HOST="${KAFKA_HOST:-kafka}"
KAFKA_PORT="${KAFKA_PORT:-9092}"

echo "[flink] waiting for Kafka ${KAFKA_HOST}:${KAFKA_PORT} ..."
until (echo >"/dev/tcp/${KAFKA_HOST}/${KAFKA_PORT}") >/dev/null 2>&1; do
  sleep 2
  echo "[flink] still waiting for Kafka..."
done

echo "[flink] Kafka is reachable. Starting Flink entrypoint..."
exec /docker-entrypoint.sh "$@"
