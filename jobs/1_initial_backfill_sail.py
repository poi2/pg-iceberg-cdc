import time
import connectorx as cx
from pysail.spark import SparkConnectServer
from pyspark.sql import SparkSession

server = SparkConnectServer(port=50051)
server.start()

spark = SparkSession.builder \
    .remote("sc://localhost:50051") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", "s3://lakehouse/warehouse") \
    .config("spark.sql.catalogStore.kind", "lazy") \
    .getOrCreate()

spark.conf.set("spark.hadoop.fs.s3.endpoint", "http://localhost:9000")
spark.conf.set("spark.hadoop.fs.s3.access.key", "minioadmin")
spark.conf.set("spark.hadoop.fs.s3.secret.key", "minioadmin")

t0 = time.time()
pdf = cx.read_sql(
    "postgresql://postgres:postgres@localhost:15432/postgres",
    "SELECT * FROM public.orders",
    return_type="pandas",
)
t_read = time.time()
print(f"connectorx read: {t_read - t0:.1f}s ({len(pdf)} rows)")

df = spark.createDataFrame(pdf)
t_create = time.time()
print(f"createDataFrame: {t_create - t_read:.1f}s")

spark.sql("CREATE DATABASE IF NOT EXISTS local.default")
df.writeTo("local.default.orders").createOrReplace()
t_write = time.time()
print(f"Iceberg write: {t_write - t_create:.1f}s")

print(f"SAIL_BACKFILL_TOTAL={t_write - t0:.1f}s")

print("Verifying:")
spark.sql("SELECT count(*) as cnt FROM local.default.orders").show()

server.stop()
