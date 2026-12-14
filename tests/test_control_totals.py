from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, countDistinct
)

spark = (
    SparkSession.builder
    .appName("MarketplaceControlTotalsTest")
    .master("local[1]")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

events = [
    ("O001", "P001", 2, 100.0),
    ("O002", "P001", 1, 100.0),
    ("O003", "P002", 3, 50.0),
    ("O003", "P003", 1, 200.0),
]

df = spark.createDataFrame(
    events,
    ["order_id", "product_id", "quantity", "price"]
)

valid = df.filter(
    col("order_id").isNotNull()
    & col("product_id").isNotNull()
    & (col("quantity") > 0)
    & (col("price") > 0)
)

totals = valid.agg(
    spark_sum(col("price") * col("quantity")).alias("revenue"),
    countDistinct("order_id").alias("unique_orders"),
    spark_sum("quantity").alias("units_sold")
).first()

products = {
    row["product_id"]: row["units_sold"]
    for row in (
        valid.groupBy("product_id")
        .agg(spark_sum("quantity").alias("units_sold"))
        .collect()
    )
}

print("\nCONTROL TEST RESULTS")
print(f"Revenue:       {totals['revenue']}")
print(f"Unique orders: {totals['unique_orders']}")
print(f"Units sold:    {totals['units_sold']}")
print(f"Products:      {products}")

assert totals["revenue"] == 650.0
assert totals["unique_orders"] == 3
assert totals["units_sold"] == 7
assert products == {"P001": 3, "P002": 3, "P003": 1}

print("\nALL CONTROL TESTS PASSED")

spark.stop()
