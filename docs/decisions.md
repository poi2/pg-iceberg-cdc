# Architecture Decisions

## Context

PoC for CDC pipeline: PostgreSQL -> Apache Iceberg on MinIO.
Production target: PostgreSQL (AlloyDB) -> GCS -> BigQuery/Trino, ~20TiB scale.

## Decisions

| # | Topic | Decision | Rationale |
|---|-------|----------|-----------|
| 1 | Iceberg Catalog | Hadoop (MinIO direct) | No extra components. Config-only change to switch to REST/Hive in production. |
| 2 | CDC Log Destination | Kafka -> S3 Sink Connector -> MinIO | Mirrors production flow (Datastream -> GCS). Batch-friendly for Spark MERGE. |
| 3 | S3 Sink Output Format | JSON | Human-readable, easy to debug. Blog-friendly. |
| 4 | Spark Execution | spark-submit scripts | Reproducible. No Jupyter notebook git complexity. |
| 5 | Test Table | `orders` table, ~5 rows | Minimal data for initial validation. Large-scale testing deferred. |
| 6 | Backfill vs CDC Timing | Snapshot-first (Phase A) | Spark backfill -> Debezium start (`snapshot.mode=never`). Production target: idempotent MERGE (Phase C). |
| 7 | Kafka Mode | KRaft (no Zookeeper) | One fewer container. KRaft is GA and the current standard. |
| 8 | Spark Image | `bitnami/spark:3.5` + custom Dockerfile | Add Iceberg, hadoop-aws, JDBC driver JARs. |
| 9 | MinIO Bucket | Single bucket `lakehouse` | `warehouse/` for Iceberg, `cdc-logs/` for Debezium output. No need for permission separation in PoC. |

## Data Flow

```
1. docker compose up (PostgreSQL, MinIO, Kafka, Kafka Connect, Spark)
2. spark-submit 1_initial_backfill.py  (PostgreSQL -> Iceberg on MinIO)
3. Register Debezium connector        (snapshot.mode=never, CDC only)
4. Register S3 Sink connector         (Kafka -> MinIO as JSON)
5. Apply changes to PostgreSQL         (INSERT/UPDATE/DELETE)
6. spark-submit 2_merge_cdc_logs.py   (CDC JSON -> MERGE INTO Iceberg)
7. Verify Iceberg table matches PostgreSQL
```
