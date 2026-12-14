from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lag, round, unix_timestamp, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    TimestampType, IntegerType
)
from pyspark.sql.window import Window


spark = (
    SparkSession.builder
    .appName("MarketplaceWeekWindowTests")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("week_start", TimestampType(), False),
    StructField("units_sold", IntegerType(), False)
])

data = [
    # Three consecutive weeks: should produce GROWTH
    ("P_CONTINUOUS", datetime(2025, 1, 1), 5),
    ("P_CONTINUOUS", datetime(2025, 1, 8), 8),
    ("P_CONTINUOUS", datetime(2025, 1, 15), 12),

    # Missing one week: should produce no signal
    ("P_GAP", datetime(2025, 1, 1), 5),
    ("P_GAP", datetime(2025, 1, 8), 8),
    ("P_GAP", datetime(2025, 1, 22), 12),

    # Only two weeks: should produce no signal
    ("P_TWO_WEEKS", datetime(2025, 1, 1), 5),
    ("P_TWO_WEEKS", datetime(2025, 1, 8), 8),
]

df = spark.createDataFrame(data, schema)

w = Window.partitionBy("product_id").orderBy("week_start")

trends = (
    df
    .withColumn("previous_units", lag("units_sold", 1).over(w))
    .withColumn("previous2_units", lag("units_sold", 2).over(w))
    .withColumn("previous_week", lag("week_start", 1).over(w))
    .withColumn("previous2_week", lag("week_start", 2).over(w))
    .withColumn(
        "change_pct",
        round(
            (col("units_sold") - col("previous_units"))
            / col("previous_units") * 100,
            2
        )
    )
    .filter(
        col("previous_units").isNotNull()
        & col("previous2_units").isNotNull()
        & (
            unix_timestamp("week_start")
            - unix_timestamp("previous_week") == 604800
        )
        & (
            unix_timestamp("previous_week")
            - unix_timestamp("previous2_week") == 604800
        )
    )
)

result = (
    trends
    .withColumn(
        "signal",
        when(
            (col("units_sold") >= col("previous_units") * 3)
            & (col("units_sold") >= 3),
            "SPIKE"
        )
        .when(
            (col("units_sold") > col("previous_units"))
            & (col("previous_units") > col("previous2_units"))
            & (col("units_sold") >= col("previous_units") * 1.2),
            "GROWTH"
        )
        .when(
            (col("units_sold") < col("previous_units"))
            & (col("previous_units") < col("previous2_units"))
            & (col("units_sold") <= col("previous_units") * 0.8),
            "DECLINE"
        )
        .otherwise("STABLE")
    )
    .select("product_id", "week_start", "signal")
)

rows = result.collect()
actual_products = {row["product_id"] for row in rows}
actual_signals = {
    row["product_id"]: row["signal"] for row in rows
}

tests = [
    (
        "Three consecutive weeks",
        "P_CONTINUOUS" in actual_products
        and actual_signals.get("P_CONTINUOUS") == "GROWTH"
    ),
    (
        "Missing week",
        "P_GAP" not in actual_products
    ),
    (
        "Only two weeks",
        "P_TWO_WEEKS" not in actual_products
    )
]

print("===== SPARK WEEK WINDOW TESTS =====")

passed = 0

for name, success in tests:
    print(f'{name}: [{"PASS" if success else "FAIL"}]')
    if success:
        passed += 1

print("===================================")
print(f"Passed: {passed}/{len(tests)}")
print(f"Failed: {len(tests) - passed}/{len(tests)}")

if passed != len(tests):
    spark.stop()
    raise AssertionError("Some Spark week-window tests failed")

print("ALL SPARK WEEK WINDOW TESTS PASSED")

spark.stop()
