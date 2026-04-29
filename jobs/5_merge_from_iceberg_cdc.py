"""
Merge CDC events from Iceberg table (Parquet) into warehouse Iceberg table.

Reads append-only CDC events written by Debezium Server (upsert=false)
and applies them via MERGE INTO, same logic as 2_merge_cdc_logs.py but
reading from Iceberg instead of JSON.
"""

import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("MergeFromIcebergCDC") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", "s3a://lakehouse/warehouse") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

t0 = time.time()

print("Reading CDC events from Parquet (Debezium Server output)...")
cdc_df = spark.read.parquet(
    "s3a://lakehouse/warehouse-ds/default/postgres_public_orders/data/"
)

t_read = time.time()
count = cdc_df.count()
print(f"Found {count} CDC events (read: {t_read - t0:.1f}s)")

upserts = cdc_df.filter(col("__op").isin("c", "u")).select(
    col("id").cast("int").alias("id"),
    col("customer_name"),
    col("amount").cast("decimal(10,2)").alias("amount"),
    col("status"),
    col("created_at").cast("timestamp").alias("created_at"),
    col("updated_at").cast("timestamp").alias("updated_at"),
)

deletes = cdc_df.filter(col("__op") == "d").select(
    col("id").cast("int").alias("id"),
)

upsert_count = upserts.count()
delete_count = deletes.count()
print(f"Upserts: {upsert_count}, Deletes: {delete_count}")

t_prep = time.time()

if upsert_count > 0:
    upserts.createOrReplaceTempView("upserts")
    spark.sql("""
        MERGE INTO local.default.orders t
        USING upserts s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

t_upsert = time.time()

if delete_count > 0:
    deletes.createOrReplaceTempView("deletes")
    spark.sql("""
        MERGE INTO local.default.orders t
        USING deletes s
        ON t.id = s.id
        WHEN MATCHED THEN DELETE
    """)

t_delete = time.time()

total = t_delete - t0
print(f"\n--- Merge from Iceberg CDC (Parquet) ---")
print(f"Read CDC Iceberg:  {t_read - t0:.1f}s")
print(f"Prepare (count):   {t_prep - t_read:.1f}s")
print(f"MERGE (upsert):    {t_upsert - t_prep:.1f}s")
print(f"MERGE (delete):    {t_delete - t_upsert:.1f}s")
print(f"Total:             {total:.1f}s")
print(f"Throughput:        ~{count / total:,.0f} events/s")

final_count = spark.sql("SELECT count(*) as cnt FROM local.default.orders").collect()[0]["cnt"]
print(f"\nFinal warehouse rows: {final_count}")

spark.stop()
