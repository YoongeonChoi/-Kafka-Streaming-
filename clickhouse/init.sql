-- ClickHouse init for streaming demo
-- DB: streaming_demo

CREATE DATABASE IF NOT EXISTS streaming_demo;

-- =====================
-- Raw Clickstream
-- =====================
CREATE TABLE IF NOT EXISTS streaming_demo.raw_clickstream
(
    schema_version UInt16,
    source LowCardinality(String),
    event_id String,
    event_time DateTime64(3, 'UTC'),
    ingest_time DateTime64(3, 'UTC'),
    user_id String,
    session_id String,
    event_type LowCardinality(String),
    attributes String,
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (event_time, event_id);

CREATE TABLE IF NOT EXISTS streaming_demo.kafka_clickstream
(
    schema_version UInt16,
    source LowCardinality(String),
    event_id String,
    event_time DateTime64(3, 'UTC'),
    ingest_time DateTime64(3, 'UTC'),
    user_id String,
    session_id String,
    event_type LowCardinality(String),
    attributes String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'clickstream.raw.v1',
         kafka_group_name = 'ch_raw_clickstream',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS streaming_demo.mv_raw_clickstream
TO streaming_demo.raw_clickstream
AS
SELECT
    schema_version,
    source,
    event_id,
    event_time,
    ingest_time,
    user_id,
    session_id,
    event_type,
    attributes
FROM streaming_demo.kafka_clickstream;

-- =====================
-- Raw Orders
-- =====================
CREATE TABLE IF NOT EXISTS streaming_demo.raw_orders
(
    schema_version UInt16,
    source LowCardinality(String),
    event_id String,
    event_time DateTime64(3, 'UTC'),
    ingest_time DateTime64(3, 'UTC'),
    user_id String,
    session_id String,
    event_type LowCardinality(String),
    attributes String,
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (event_time, event_id);

CREATE TABLE IF NOT EXISTS streaming_demo.kafka_orders
(
    schema_version UInt16,
    source LowCardinality(String),
    event_id String,
    event_time DateTime64(3, 'UTC'),
    ingest_time DateTime64(3, 'UTC'),
    user_id String,
    session_id String,
    event_type LowCardinality(String),
    attributes String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'orders.raw.v1',
         kafka_group_name = 'ch_raw_orders',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS streaming_demo.mv_raw_orders
TO streaming_demo.raw_orders
AS
SELECT
    schema_version,
    source,
    event_id,
    event_time,
    ingest_time,
    user_id,
    session_id,
    event_type,
    attributes
FROM streaming_demo.kafka_orders;

-- =====================
-- DLQ Events
-- =====================
CREATE TABLE IF NOT EXISTS streaming_demo.dlq_events
(
    created_at DateTime64(3, 'UTC'),
    reason LowCardinality(String),
    raw_payload String,
    event_id String,
    source LowCardinality(String),
    event_type LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toDate(created_at)
ORDER BY (created_at, reason);

CREATE TABLE IF NOT EXISTS streaming_demo.kafka_dlq_events
(
    created_at DateTime64(3, 'UTC'),
    reason LowCardinality(String),
    raw_payload String,
    event_id String,
    source LowCardinality(String),
    event_type LowCardinality(String)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'events.dlq.v1',
         kafka_group_name = 'ch_dlq_events',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS streaming_demo.mv_dlq_events
TO streaming_demo.dlq_events
AS
SELECT created_at, reason, raw_payload, event_id, source, event_type
FROM streaming_demo.kafka_dlq_events;

-- =====================
-- Metrics 1m (business KPI)
-- Upsert-like: ReplacingMergeTree(updated_at) + (window_start)
-- =====================
CREATE TABLE IF NOT EXISTS streaming_demo.metrics_1m
(
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),

    page_view_cnt UInt64,
    product_view_cnt UInt64,
    add_to_cart_cnt UInt64,
    checkout_start_cnt UInt64,

    order_created_cnt UInt64,
    payment_succeeded_cnt UInt64,
    revenue_sum Float64,

    run_id String,
    updated_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toDate(window_start)
ORDER BY (window_start);

CREATE TABLE IF NOT EXISTS streaming_demo.kafka_metrics_1m
(
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),

    page_view_cnt UInt64,
    product_view_cnt UInt64,
    add_to_cart_cnt UInt64,
    checkout_start_cnt UInt64,

    order_created_cnt UInt64,
    payment_succeeded_cnt UInt64,
    revenue_sum Float64,

    run_id String,
    updated_at DateTime64(3, 'UTC')
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'metrics.1m.v1',
         kafka_group_name = 'ch_metrics_1m',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS streaming_demo.mv_metrics_1m
TO streaming_demo.metrics_1m
AS
SELECT
    window_start,
    window_end,
    page_view_cnt,
    product_view_cnt,
    add_to_cart_cnt,
    checkout_start_cnt,
    order_created_cnt,
    payment_succeeded_cnt,
    revenue_sum,
    run_id,
    updated_at
FROM streaming_demo.kafka_metrics_1m;

-- =====================
-- DLQ Count 1m
-- =====================
CREATE TABLE IF NOT EXISTS streaming_demo.dlq_1m
(
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    dlq_count UInt64,
    run_id String,
    updated_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toDate(window_start)
ORDER BY (window_start);

CREATE TABLE IF NOT EXISTS streaming_demo.kafka_dlq_1m
(
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    dlq_count UInt64,
    run_id String,
    updated_at DateTime64(3, 'UTC')
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'dlq.1m.v1',
         kafka_group_name = 'ch_dlq_1m',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS streaming_demo.mv_dlq_1m
TO streaming_demo.dlq_1m
AS
SELECT window_start, window_end, dlq_count, run_id, updated_at
FROM streaming_demo.kafka_dlq_1m;

-- =====================
-- Alerts
-- =====================
CREATE TABLE IF NOT EXISTS streaming_demo.alerts
(
    created_at DateTime64(3, 'UTC'),
    alert_id String,
    severity LowCardinality(String),
    title String,
    rule LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    value Float64,
    context String
)
ENGINE = MergeTree
PARTITION BY toDate(created_at)
ORDER BY (created_at, alert_id);

CREATE TABLE IF NOT EXISTS streaming_demo.kafka_alerts
(
    created_at DateTime64(3, 'UTC'),
    alert_id String,
    severity LowCardinality(String),
    title String,
    rule LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    value Float64,
    context String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'alerts.v1',
         kafka_group_name = 'ch_alerts',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS streaming_demo.mv_alerts
TO streaming_demo.alerts
AS
SELECT created_at, alert_id, severity, title, rule, window_start, window_end, value, context
FROM streaming_demo.kafka_alerts;
