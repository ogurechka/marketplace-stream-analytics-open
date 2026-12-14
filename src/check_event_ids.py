from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count, countDistinct, sum as spark_sum
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

spark = SparkSession.builder.appName("CheckEventIds").getOrCreate()

schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("event_time", StringType(), True)
])

raw = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka-host:9092")
    .option("subscribe", "demo_user_marketplace_history")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

events = raw.select(
    from_json(col("value").cast("string"), schema).alias("event")
).select("event.*").cache()

total = events.count()
unique_ids = events.filter(
    col("event_id").isNotNull() & (col("event_id") != "")
).select("event_id").distinct().count()
missing_ids = events.filter(
    col("event_id").isNull() | (col("event_id") == "")
).count()

print("\n========== EVENT ID CHECK ==========")
print(f"Total messages: {total}")
print(f"Unique event_id: {unique_ids}")
print(f"Missing event_id: {missing_ids}")
print(f"Duplicate event_id: {total - unique_ids - missing_ids}")
print("====================================\n")

spark.stop()
