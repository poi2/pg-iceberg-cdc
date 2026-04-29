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

## Configuration

- S3 Sink: `flush.size=10000`, `rotate.interval.ms=10000`
- Spark: single executor, default memory (1 GB)
- Sail: v0.6.1, host-native execution (no Docker overhead)
- Iceberg: Hadoop catalog, no partitioning
