# Development & Expansion Guide (For AI & Maintainers)

This document is specifically designed for future maintainers and **AI coding assistants** (e.g., Cursor, GitHub Copilot, Gemini) that will be working on modifying, refactoring, or adding features to this `streaming-e2e` project. It contains context, codebase structure, and strict guidelines for continuous integration and expansion.

## 📁 Repository Structure Overview

- **`docker-compose.yml`**: The brain of the local infrastructure. Defines Kafka (KRaft), ClickHouse, Flink (JM/TM), Grafana, Producer, and Dispatcher.
  - *Keep in mind*: Flink is configured in "Stand-alone Cluster" mode mapped to user code `streaming-job.jar`. If the Java payload is modified, `flink-jobmanager` and `flink-taskmanager` must be REBUILT and restarted.
- **`flink-job/`**: The Core Apache Flink Java application.
  - `pom.xml`: Maven dependencies. **CRITICAL**: Keep `flink-core`, `flink-clients`, `flink-java`, `flink-streaming-java`, `flink-connector-base` as `<scope>provided</scope>` to prevent `ClassCastException` inside the TaskManager.
  - `src/main/java/.../StreamingJob.java`: The primary Directed Acyclic Graph (DAG). It consumes Kafka, applies Watermarks, routes DLQs via side-outputs, Window Aggregates, and Sink to Kafka using exactly-once semantics.
- **`clickhouse/`**: Contains `init.sql`. Defines Kafka table engines and Materialized Views.
- **`producer/` & `dispatcher/`**: Python scripts mocking data and Discord webhooks.

---

## 📝 Modification & Refactoring Guidelines for AI Assistance

When requested to update or refactor this codebase, follow these strict rules:

### 1. Flink Code Refactoring (Java)
- **Lambdas vs Inner Classes**: Flink serialization occasionally struggles with deeply nested Java lambdas across different ClassLoaders (causing `SerializedLambda` assignments to fail). When writing `KeySelector`, `MapFunction`, or `AssignerWithPeriodicWatermarks`, **prefer explicit anonymous inner classes** over Java 8 Lambda functions (`->`).
- **Exactly-Once Semantics Checkpoint**: If modifying `KafkaSink`, ensure that `DeliveryGuarantee.EXACTLY_ONCE` is preserved. Any sink added must handle Flink's two-phase commit strategy.
- **State Compatibility**: If making changes to stateful operators (like updating `DlqCountAgg`), be warned that previous savepoints might break. Ensure `uid()` is declared on all new physical operators if savepoint resumption is required.

### 2. Infrastructure Changes (Docker & Kafka)
- **Transaction Timeouts**: Flink's Kafka Sink natively requests a 1-hour transaction timeout. Because of this, Kafka's `transaction.max.timeout.ms` broker setting *must* be kept at `>= 3600000` (currently configured in `docker-compose.yml`). Do not lower this without changing the Flink job configs concurrently.
- **Deployment via Docker**: The TaskManager container *must* share the same exact `Context/build` image as the JobManager. Do not revert `flink-taskmanager` to use `image: apache/flink:1.18.1` directly, as it will lack the User-Classpath required by Flink Application mode.

### 3. ClickHouse Migrations (SQL)
- When adding new metrics to Flink, you must add corresponding Materialized Views in ClickHouse.
- Ensure the `KafkaTableEngine` tables use `JSONEachRow` format and that the consumer group (`kafka_group_name`) matches the logical partition layout.
- ClickHouse data mutations are heavily async. Avoid `UPDATE/DELETE`. Instead, use `AggregatingMergeTree` or `ReplacingMergeTree` for idempotency during Flink Checkpoint replays.

---

## 🚀 Roadmap: Future Feature Implementations

If you are an AI assistant prompted to "Implement the next feature," choose from the backlog below and generate an `implementation_plan.md` for user approval:

### Option A: Debezium CDC Integration (Level: Hard)
**Objective**: Shift from a dummy Python producer to an actual Database CDC pipeline.
1. Add PostgreSQL to `docker-compose.yml` with `wal_level=logical`.
2. Add a Debezium Kafka Connect container.
3. Configure Debezium connector via REST API to stream Postgres `orders` table into Kafka.
4. Modify `StreamingJob.java` to use Flink's `KafkaRecordDeserializationSchema` to parse Debezium's specialized JSON payload (before/after state).

### Option B: Apache Iceberg & Lakehouse Implementation (Level: Extreme)
**Objective**: Persist raw streams into Iceberg format using MinIO (S3 clone).
1. Add MinIO container to `docker-compose`.
2. Add Hive Metastore or Nessie container for Iceberg catalog.
3. In `pom.xml`, add `flink-connector-iceberg` and Hadoop AWS dependencies.
4. Add a secondary sink in `StreamingJob.java` to flush `/lakehouse/clickstream/` partitions every checkpoint.
5. Integrate Trino to query the Iceberg catalog.

### Option C: CI/CD Pipeline (Level: Medium)
**Objective**: Automate the Flink Build and Docker testing process.
1. Create `.github/workflows/streaming-pipeline.yml`.
2. Step 1: `mvn clean package` the Flink job inside a generic Java 11 runner to ensure compilation.
3. Step 2: Use `testcontainers-java` to spin up Kafka and ClickHouse, executing a mini Flink integration test against `StreamingJob.java`.
4. Step 3: Lint the Python producer / dispatcher using `flake8` or `black`.

---
When providing updates, always output surgical, specific git-diff style edits rather than regenerating entire massive files.
