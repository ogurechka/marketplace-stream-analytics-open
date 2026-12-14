from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, sum as spark_sum, count
)

spark = (
    SparkSession.builder
    .appName("MarketplaceDataQualityTest")
    .master("local[1]")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

events = [
    ("O001", "P001", 2, 100.0, "2026-11-30 10:00:00"),
    ("O002", "P002", 1, 50.0, "2026-11-30 10:01:00"),
    ("O003", "P003", 0, 100.0, "2026-11-30 10:02:00"),
    ("O004", "P004", -1, 100.0, "2026-11-30 10:03:00"),
    ("O005", "P005", 1, 0.0, "2026-11-30 10:04:00"),
    ("O006", "P006", 1, -50.0, "2026-11-30 10:05:00"),
    (None, "P007", 1, 100.0, "2026-11-30 10:06:00"),
    ("O008", None, 1, 100.0, "2026-11-30 10:07:00"),
    ("O009", "P009", 1, 100.0, "invalid-time"),
    ("O010", "P010", None, 100.0, "2026-11-30 10:09:00"),
    ("O011", "P011", 1, None, "2026-11-30 10:10:00"),
]

df = spark.createDataFrame(
    events,
    ["order_id", "product_id", "quantity", "price", "event_time"]
)

parsed = df.withColumn(
    "event_ts",
    to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss")
)

valid = parsed.filter(
    col("order_id").isNotNull()
    & (col("order_id") != "")
    & col("product_id").isNotNull()
    & (col("product_id") != "")
    & col("quantity").isNotNull()
    & (col("quantity") > 0)
    & col("price").isNotNull()
    & (col("price") > 0)
    & col("event_ts").isNotNull()
)

total_count = df.count()
valid_count = valid.count()
invalid_count = total_count - valid_count

result = valid.agg(
    spark_sum(col("price") * col("quantity")).alias("revenue"),
    spark_sum("quantity").alias("units_sold"),
    count("*").alias("order_lines")
).first()

print("\nDATA QUALITY TEST RESULTS")
print(f"Total records: {total_count}")
print(f"Valid records: {valid_count}")
print(f"Invalid records: {invalid_count}")
print(f"Revenue: {result['revenue']}")
print(f"Units sold: {result['units_sold']}")
print(f"Order lines: {result['order_lines']}")

assert total_count == 11
assert valid_count == 2
assert invalid_count == 9
assert result["revenue"] == 250.0
assert result["units_sold"] == 3
assert result["order_lines"] == 2

print("\nALL DATA QUALITY TESTS PASSED")

spark.stop()
