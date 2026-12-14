import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, countDistinct, from_json, sum as spark_sum,
    to_timestamp, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType
)


TOPIC = "demo_user_marketplace_history"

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

spark = (
    SparkSession.builder
    .appName("MarketplaceKafkaSparkBenchmark")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("===== KAFKA + SPARK BENCHMARK =====")
print(f"Topic: {TOPIC}")

start = time.perf_counter()

raw = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-host:9092")
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
    .select(col("value").cast("string").alias("json"))
)

decoded = (
    raw
    .select(from_json(col("json"), schema).alias("r"))
    .select("r.*")
    .withColumn("event_ts", to_timestamp("event_time"))
    .cache()
)

valid_condition = (
    col("event_id").isNotNull()
    & (col("event_id") != "")
    & col("order_id").isNotNull()
    & (col("order_id") != "")
    & col("product_id").isNotNull()
    & (col("product_id") != "")
    & col("quantity").isNotNull()
    & (col("quantity") > 0)
    & col("price").isNotNull()
    & (col("price") > 0)
    & col("event_ts").isNotNull()
)

metrics = (
    decoded
    .agg(
        count("*").alias("total_events"),
        spark_sum(
            when(valid_condition, 1).otherwise(0)
        ).alias("valid_events"),
        spark_sum(
            when(~valid_condition, 1).otherwise(0)
        ).alias("invalid_events"),
        countDistinct(
            when(valid_condition, col("event_id"))
        ).alias("unique_event_ids")
    )
    .first()
)

elapsed = time.perf_counter() - start

total = metrics["total_events"] or 0
valid = metrics["valid_events"] or 0
invalid = metrics["invalid_events"] or 0
unique_ids = metrics["unique_event_ids"] or 0
duplicates = valid - unique_ids

throughput = total / elapsed if elapsed > 0 else 0

print("-----------------------------------")
print(f"Total events:       {total}")
print(f"Valid events:       {valid}")
print(f"Invalid events:     {invalid}")
print(f"Unique event IDs:   {unique_ids}")
print(f"Duplicate IDs:      {duplicates}")
print(f"Processing time:    {elapsed:.3f} seconds")
print(f"Throughput:         {throughput:.2f} events/second")
print("-----------------------------------")

if total == 0:
    print("WARNING: No Kafka events were read.")
else:
    print("BENCHMARK COMPLETED")

decoded.unpersist()
spark.stop()
