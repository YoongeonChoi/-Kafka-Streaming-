SHELL := /bin/bash
.RECIPEPREFIX := >

.PHONY: up down logs ps clean ch-metrics ch-dlq ch-truncate kafka-reset-offsets

up:
>docker compose up -d --build

down:
>docker compose down

clean:
>docker compose down -v --remove-orphans

ps:
>docker compose ps

logs:
>docker compose logs -f --tail=200

ch-metrics:
>docker compose exec -T clickhouse clickhouse-client -q "SELECT window_start, argMax(revenue_sum, updated_at) AS revenue_sum, argMax(payment_succeeded_cnt, updated_at) AS payment_succeeded_cnt, argMax(checkout_start_cnt, updated_at) AS checkout_start_cnt FROM streaming_demo.metrics_1m GROUP BY window_start ORDER BY window_start DESC LIMIT 20"

ch-dlq:
>docker compose exec -T clickhouse clickhouse-client -q "SELECT window_start, argMax(dlq_count, updated_at) AS dlq_count FROM streaming_demo.dlq_1m GROUP BY window_start ORDER BY window_start DESC LIMIT 20"

ch-truncate:
>docker compose exec -T clickhouse clickhouse-client -q "TRUNCATE TABLE IF EXISTS streaming_demo.metrics_1m"
>docker compose exec -T clickhouse clickhouse-client -q "TRUNCATE TABLE IF EXISTS streaming_demo.dlq_1m"
>docker compose exec -T clickhouse clickhouse-client -q "TRUNCATE TABLE IF EXISTS streaming_demo.alerts"

kafka-reset-offsets:
>docker compose exec -T kafka /opt/bitnami/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group flink-streaming-demo --reset-offsets --to-earliest --execute --topic clickstream.raw.v1 --topic orders.raw.v1
