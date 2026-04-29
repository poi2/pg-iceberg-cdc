# Benchmark Results

## Environment

| Item | Value |
|------|-------|
| Machine | Apple M4 Pro, 12 cores, 48 GB RAM |
| Docker | 10 CPUs, 31.3 GB RAM allocated |
| Spark | 3.5.6, local[*] mode (single container) |
| Kafka | Confluent 7.6.0, KRaft mode |
| PostgreSQL | 16 |
| Iceberg | 1.5.0 |
| Debezium | 2.4.2 |

## Data Profile

| Phase | Operation | Rows |
|-------|-----------|------|
| Backfill | Initial load | 100,000 |
| CDC | UPDATE (status → cancelled) | 50,000 |
| CDC | INSERT (new customers) | 50,000 |
| CDC | DELETE | 10,000 |
| CDC Total | Kafka events (incl. tombstones) | 120,000 |
| CDC Total | Actual CDC events in MinIO | 110,000 |
| Final state | Iceberg table rows | 140,000 |

## Results

| Step | Duration | Throughput | Notes |
|------|----------|------------|-------|
| Backfill (PG → Iceberg) | 5.2s | ~19,200 rows/s | JDBC read + Parquet write to MinIO |
| CUD on PostgreSQL | 0.5s | ~220,000 ops/s | 50K UPDATE + 50K INSERT + 10K DELETE |
| CDC Sink (PG → Kafka → MinIO) | ~5s | ~22,000 events/s | 110K events → 11 JSON files (10K events/file) |
| Merge (CDC JSON → Iceberg) | 6.5s | ~16,900 events/s | Read JSON + MERGE INTO (upsert + delete) |

### Breakdown

#### Backfill: 5.2s

- Spark JDBC で PostgreSQL から 100,000 行を読み取り
- MinIO 上に Iceberg テーブル (Parquet) として書き出し
- ボトルネック: JDBC 読み取り (単一パーティション)

#### CDC Sink: ~5s

- Debezium が WAL をキャプチャし Kafka トピックへ
- S3 Sink Connector が Kafka から消費し MinIO へ JSON 書き出し
- 110,000 イベントが 11 ファイル (各 ~4.4 MB) に分割
- Debezium capture latency (source.ts_ms → ts_ms): ~400ms/event
- 全ファイルの MinIO 書き込み完了まで ~2 秒

#### Merge: 6.5s

- MinIO から 11 JSON ファイル (~48 MB) を読み取り
- op=c/u → MERGE INTO (upsert), op=d → MERGE INTO (delete)
- ボトルネック: Spark の JSON パースと Iceberg の MERGE 実行

## Extrapolation (参考)

| Scale | Backfill | CDC Sink | Merge | Total |
|-------|----------|----------|-------|-------|
| 100K | 5s | 5s | 7s | ~17s |
| 1M | ~50s | ~50s | ~1min | ~3min |
| 10M | ~8min | ~8min | ~10min | ~30min |
| 100M | ~1.5h | ~1.5h | ~2h | ~5h |
| 1B | ~15h | ~15h | ~20h | ~50h |

> **Note**: 外挿は線形スケーリングを仮定。実際にはデータ量増加に伴い I/O ボトルネック、
> Spark のシャッフル、Iceberg のファイル管理オーバーヘッドにより非線形に増加する可能性がある。
> 本番環境 (AlloyDB + GCS + 分散 Spark クラスタ) では並列度向上により大幅に改善される見込み。

## Sail (LakeSail) Comparison

[Sail](https://github.com/lakehq/sail) は Rust 製の Spark 互換エンジン。
Apache Arrow + DataFusion ベースで、PySpark API を Spark Connect 経由で提供する。

### Backfill: Spark vs Sail

| Step | Spark (Docker) | Sail (native) | Speedup |
|------|---------------|---------------|---------|
| PG read | ~3s (JDBC) | 0.1s (connectorx) | 30x |
| Iceberg write | ~2s | ~0.1s | 20x |
| Total | **5.2s** | **0.8s** | **6.5x** |

### Sail の制約 (v0.6.1 時点)

- **MERGE INTO: 未実装** → merge ステップには使えない
- **UPDATE: 未実装** → CDC の差分適用は不可
- JDBC format 非対応 → connectorx で代替
- ホストネイティブ実行のため Docker 構成との統合が別途必要

### 結論

Backfill は Sail で高速化可能だが、CDC Merge が未実装のため
パイプライン全体の置き換えは現時点では不可。
MERGE INTO の実装状況を追跡し、対応次第で再評価する。

## Debezium Server + Iceberg Sink

Kafka を使わず、Debezium Server が WAL を直接 Iceberg テーブルに書き込む構成。
`debezium-server-iceberg` ([memiiso](https://github.com/memiiso/debezium-server-iceberg)) を使用。

### Environment

| Item | Value |
|------|-------|
| Image | ghcr.io/memiiso/debezium-server-iceberg:latest |
| Platform | linux/amd64 on Apple Silicon (Rosetta) |
| Iceberg | 1.10.0 |
| Debezium | 3.x (bundled) |
| Catalog | JdbcCatalog (PostgreSQL) |
| Sink Mode | upsert (keep-deletes=true) |

### Data Profile

同一の CUD 操作 (50K UPDATE + 50K INSERT + 10K DELETE = 110K CDC events)

### Results

| Step | Duration | Throughput | Notes |
|------|----------|------------|-------|
| CUD on PostgreSQL | 0.4s | ~275,000 ops/s | Same operations as Kafka pipeline |
| CDC → Iceberg (direct upsert) | 32.5s | ~3,385 events/s | 2000 events/batch × 55 commits |
| **Total** | **32.9s** | | No separate merge step needed |

### Pipeline Comparison

| | Kafka Pipeline | Debezium Server |
|---|---|---|
| **CDC Sink** | ~5s (22K events/s) | 32.5s (3.4K events/s) |
| **Merge** | 6.5s (17K events/s) | N/A (upsert built-in) |
| **CDC + Merge Total** | ~11.5s | 32.5s |
| **End-to-end (incl. backfill)** | ~17s | 32.9s (CDC only) |
| Components | Kafka + Kafka Connect + S3 Sink + Spark | Debezium Server only |
| Merge step | Required (Spark MERGE INTO) | Not needed |
| Small file problem | 11 JSON files | 60 Parquet files + 60 snapshots |

### Analysis

- **Throughput**: Kafka pipeline は CDC + Merge 合計で ~11.5s、Debezium Server は 32.5s で約 2.8x 遅い
- **Architecture**: Debezium Server は Kafka/Spark 不要でシンプル
- **Rosetta penalty**: amd64 イメージを ARM64 で実行しているため、ネイティブ実行時はさらに高速化される見込み
- **Small files**: 2000 events/batch でコミットするため、60 個の小さな Parquet ファイルが生成される。本番運用では compaction が必要
- **Upsert mode**: 削除は `__deleted=true` マーカーで保持。クエリ時にフィルタが必要

## Merge Source Format: JSON vs Parquet

CDC ログの保存形式が merge ステップに与える影響を比較。
同一の 110K CDC events を JSON (Kafka S3 Sink) と Parquet (Debezium Server Iceberg Sink, upsert=false) から読み取り、
100K 行の warehouse Iceberg テーブルに MERGE INTO で適用。

### Results

| Step | JSON | Parquet | Diff |
|------|------|---------|------|
| Read CDC | 2.4s | 1.4s | **1.7x faster** |
| Prepare (count) | 1.0s | 1.5s | |
| MERGE (upsert) | 2.9s | 3.0s | |
| MERGE (delete) | 0.8s | 0.8s | |
| **Total** | **7.1s** | **6.8s** | **~4% faster** |

### Analysis

- **Read**: Parquet はバイナリカラムナ形式で型変換不要。JSON はテキストパースと型推論が必要で 1.7x 遅い
- **MERGE INTO**: 書き込み側のコストが支配的。ソース形式の差は全体に影響しにくい
- **スケール**: データ量が大きくなるほど Read の比率が上がり、Parquet の優位性が拡大する見込み
- **Parquet の付加価値**: クエリ可能 (BigQuery/Spark)、パーティション pruning、列単位の圧縮、time travel

## Configuration

- S3 Sink: `flush.size=10000`, `rotate.interval.ms=10000`
- Spark: single executor, default memory (1 GB)
- Sail: v0.6.1, host-native execution (no Docker overhead)
- Iceberg: Hadoop catalog, no partitioning
