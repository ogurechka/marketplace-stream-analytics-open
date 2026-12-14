
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, count, countDistinct,
    concat_ws, sha2
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType
)

spark = (
    SparkSession.builder
    .appName("MarketplaceDataQualityCheck")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("event_time", StringType(), True)
])

raw = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-host:9092")
    .option("subscribe", "demo_user_marketplace_history")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

events = (
    raw.select(
        from_json(col("value").cast("string"), schema).alias("data")
    )
    .select("data.*")
)

total = events.count()
unique_orders = events.select("order_id").distinct().count()

fingerprinted = events.withColumn(
    "record_hash",
    sha2(
        concat_ws(
            "||",
            "order_id", "product_id", "seller_id",
            "product_category", "quantity",
            "price", "event_time"
        ),
        256
    )
)

unique_records = fingerprinted.select("record_hash").distinct().count()

print("===== KAFKA DATA QUALITY =====")
print(f"Total events: {total}")
print(f"Unique orders: {unique_orders}")
print(f"Unique records: {unique_records}")
print(f"Exact duplicate records: {total - unique_records}")

spark.stop()
