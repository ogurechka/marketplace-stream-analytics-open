from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lag, unix_timestamp, when
from pyspark.sql.types import (
    StructType, StructField, StringType,
    TimestampType, IntegerType
)
from pyspark.sql.window import Window


spark = (
    SparkSession.builder
    .appName("MarketplaceNoiseRobustnessTest")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("week_start", TimestampType(), False),
    StructField("units_sold", IntegerType(), False)
])

weeks = [
    datetime(2025, 1, 1),
    datetime(2025, 1, 8),
    datetime(2025, 1, 15)
]

scenarios = {
    "P_SMALL_FLUCTUATION": [10, 11, 10],
    "P_UNSTABLE_GROWTH": [10, 12, 11],
    "P_TEMPORARY_SPIKE": [10, 15, 10],
    "P_FLUCTUATION_DECLINE": [10, 8, 9],
    "P_MODERATE_NOISE": [20, 22, 21]
}

data = []

for product_id, values in scenarios.items():
    for week, units in zip(weeks, values):
        data.append((product_id, week, units))

df = spark.createDataFrame(data, schema)

w = Window.partitionBy("product_id").orderBy("week_start")

trends = (
    df
    .withColumn("previous_units", lag("units_sold", 1).over(w))
    .withColumn("previous2_units", lag("units_sold", 2).over(w))
    .withColumn("previous_week", lag("week_start", 1).over(w))
    .withColumn("previous2_week", lag("week_start", 2).over(w))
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
    .select("product_id", "signal")
)

actual = {
    row["product_id"]: row["signal"]
    for row in result.collect()
}

print("===== NOISE ROBUSTNESS TEST =====")

passed = 0
false_alerts = 0

for product_id in scenarios:
    signal = actual.get(product_id)
    success = signal == "STABLE"

    print(
        f'{product_id}: actual={signal}, '
        f'[{"PASS" if success else "FAIL"}]'
    )

    if success:
        passed += 1
    else:
        false_alerts += 1

total = len(scenarios)
false_alert_rate = false_alerts / total * 100

print("---------------------------------")
print(f"Scenarios tested: {total}")
print(f"Correctly classified as STABLE: {passed}")
print(f"False alerts: {false_alerts}")
print(f"False alert rate: {false_alert_rate:.2f}%")
print("---------------------------------")

spark.stop()

if passed != total:
    raise AssertionError("Noise robustness test failed")

print("ALL NOISE ROBUSTNESS TESTS PASSED")
