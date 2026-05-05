# pg-iceberg-cdc

Create Iceberg Replica from PostgreSQL using CDC.

Local PoC for CDC pipelines: two approaches compared side-by-side.
See [docs/decisions.md](docs/decisions.md) for architecture decisions and [bench.md](bench.md) for performance comparison.

## Architecture

### Pipeline A: Kafka-based

```
PostgreSQL --(JDBC)--> Spark --(initial backfill)--> MinIO (Iceberg)
PostgreSQL --(WAL)---> Debezium --> Kafka --> S3 Sink --> MinIO (CDC JSON)
MinIO (CDC JSON) --> Spark --(MERGE INTO)--> MinIO (Iceberg)
```

### Pipeline B: Debezium Server (Kafka-free)

```
PostgreSQL --(WAL)---> Debezium Server --(Iceberg Sink)--> MinIO (Iceberg)
```

## Prerequisites

- Docker and Docker Compose

## Quick Start

### 1. Start all services

```bash
docker compose up -d
```

Wait for all services to be healthy:

```bash
docker compose ps
```

### 2. Run initial backfill

Export the current PostgreSQL data to an Iceberg table on MinIO:

```bash
docker compose exec spark spark-submit \
  --master local[*] \
  /opt/spark-jobs/1_initial_backfill.py
```

### 3. Register Debezium connector

Start capturing CDC events from PostgreSQL (snapshot.mode=never):

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connectors/register-debezium.json
```

### 4. Register S3 Sink connector

Route CDC events from Kafka to MinIO as JSON files:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connectors/register-s3-sink.json
```

### 5. Make changes to PostgreSQL

```bash
docker compose exec postgres psql -U postgres -c "
  INSERT INTO orders (customer_name, amount, status) VALUES ('Frank', 3000.00, 'pending');
  UPDATE orders SET status = 'shipped', updated_at = NOW() WHERE customer_name = 'Alice';
  DELETE FROM orders WHERE customer_name = 'Eve';
"
```

### 6. Wait for CDC to flow through

Check that CDC logs have been written to MinIO (may take a few seconds):

```bash
docker compose exec minio mc alias set local http://localhost:9000 minioadmin minioadmin
docker compose exec minio mc ls local/lakehouse/cdc-logs/ --recursive
```

### 7. Run MERGE job

Apply CDC changes to the Iceberg table:

```bash
docker compose exec spark spark-submit \
  --master local[*] \
  /opt/spark-jobs/2_merge_cdc_logs.py
```

### 8. Verify

The Iceberg table should now match the current PostgreSQL state:

```bash
docker compose exec postgres psql -U postgres -c "SELECT * FROM orders ORDER BY id;"
```

Compare with the Spark output from step 7.

## Pipeline B: Debezium Server (Kafka-free)

### 1. Start base services + Debezium Server

```bash
docker compose -f docker-compose.yml -f docker-compose.debezium-server.yml up -d
```

Debezium Server starts streaming WAL directly to Iceberg on MinIO (no Kafka needed).

### 2. Make changes to PostgreSQL

Same as Pipeline A step 5.

### 3. Verify

CDC events are written directly to Iceberg with upsert. No merge step needed.

```bash
# Check Debezium Server logs
docker logs pg-iceberg-cdc-debezium-server-1 2>&1 | grep "Committed"
```

## Services

| Service | Port | Description |
|---------|------|-------------|
| PostgreSQL | 15432 | Source database |
| MinIO API | 9000 | S3-compatible object storage |
| MinIO Console | 9001 | Web UI for MinIO |
| Kafka | 9092 | Message broker (KRaft mode, Pipeline A only) |
| Kafka Connect | 8083 | Connector management REST API (Pipeline A only) |
| Spark UI | 8080 | Spark master web UI |
| Debezium Server | - | Direct WAL → Iceberg (Pipeline B only) |

## Cleanup

```bash
# Pipeline A
docker compose down -v

# Pipeline B
docker compose -f docker-compose.yml -f docker-compose.debezium-server.yml down -v
```
