from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("MergeCDCLogs") \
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

print("Reading CDC logs from MinIO...")
cdc_df = spark.read.json("s3a://lakehouse/cdc-logs/postgres.public.orders/")
print(f"Found {cdc_df.count()} CDC events")
cdc_df.select("op", "before", "after").show(truncate=False)

upserts = cdc_df.filter(col("op").isin("c", "u")).select(
    col("after.id").cast("int").alias("id"),
    col("after.customer_name").alias("customer_name"),
    col("after.amount").cast("decimal(10,2)").alias("amount"),
    col("after.status").alias("status"),
    (col("after.created_at") / 1000000).cast("timestamp").alias("created_at"),
    (col("after.updated_at") / 1000000).cast("timestamp").alias("updated_at"),
)

deletes = cdc_df.filter(col("op") == "d").select(
    col("before.id").cast("int").alias("id"),
)

if upserts.count() > 0:
    upserts.createOrReplaceTempView("upserts")
    spark.sql("""
        MERGE INTO local.default.orders t
        USING upserts s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"Merged {upserts.count()} upserts")

if deletes.count() > 0:
    deletes.createOrReplaceTempView("deletes")
    spark.sql("""
        MERGE INTO local.default.orders t
        USING deletes s
        ON t.id = s.id
        WHEN MATCHED THEN DELETE
    """)
    print(f"Merged {deletes.count()} deletes")

print("Final Iceberg table state:")
spark.sql("SELECT * FROM local.default.orders ORDER BY id").show()

spark.stop()
