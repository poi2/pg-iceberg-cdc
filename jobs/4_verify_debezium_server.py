"""Verify Debezium Server Iceberg table state via Spark."""

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("VerifyDebeziumServer") \
    .config("spark.sql.catalog.ds", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.ds.type", "hadoop") \
    .config("spark.sql.catalog.ds.warehouse", "s3a://lakehouse/warehouse-ds") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

metadata_path = "s3a://lakehouse/warehouse-ds/default/postgres_public_orders/metadata/00060-ad23e7f8-7c25-453c-a793-6f5bf520464e.metadata.json"

print("=== Debezium Server Iceberg Table (upsert=false, append-only) ===")
df = spark.read.format("iceberg").load(metadata_path)
count = df.count()
print(f"Total rows: {count}")

print("\nOperation distribution:")
df.createOrReplaceTempView("orders_ds")
spark.sql("""
    SELECT __op, count(*) as cnt
    FROM orders_ds
    GROUP BY __op
    ORDER BY cnt DESC
""").show()

print("\nStatus distribution:")
spark.sql("""
    SELECT status, count(*) as cnt
    FROM orders_ds
    GROUP BY status
    ORDER BY cnt DESC
""").show()

print("Sample rows (one per op type):")
spark.sql("""
    (SELECT * FROM orders_ds WHERE __op = 'u' LIMIT 2)
    UNION ALL
    (SELECT * FROM orders_ds WHERE __op = 'c' LIMIT 2)
    UNION ALL
    (SELECT * FROM orders_ds WHERE __op = 'd' LIMIT 2)
""").show(truncate=False)

spark.stop()
