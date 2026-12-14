from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lag, unix_timestamp, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    TimestampType, IntegerType
)
from pyspark.sql.window import Window


spark = (
    SparkSession.builder
    .appName("MarketplaceDetectionQualityTest")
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
    "P_STABLE": {
        "units": [10, 10, 10],
        "expected": "STABLE"
    },
    "P_GROWTH": {
        "units": [5, 8, 12],
        "expected": "GROWTH"
    },
    "P_DECLINE": {
        "units": [12, 8, 6],
        "expected": "DECLINE"
    },
    "P_SPIKE": {
        "units": [5, 5, 20],
        "expected": "SPIKE"
    }
}

data = []

for product_id, scenario in scenarios.items():
    for week, units in zip(weeks, scenario["units"]):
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
    .select("product_id", "week_start", "signal")
)

actual = {
    row["product_id"]: row["signal"]
    for row in result.collect()
}

print("===== DETECTION QUALITY TEST =====")

passed = 0

for product_id, scenario in scenarios.items():
    expected = scenario["expected"]
    detected = actual.get(product_id)
    success = detected == expected

    print(
        f'{product_id}: expected={expected}, '
        f'actual={detected}, '
        f'[{"PASS" if success else "FAIL"}]'
    )

    if success:
        passed += 1

total = len(scenarios)
accuracy = passed / total * 100

print("----------------------------------")
print(f"Correct classifications: {passed}/{total}")
print(f"Incorrect classifications: {total - passed}")
print(f"Controlled scenario accuracy: {accuracy:.2f}%")
print("----------------------------------")

# The signal is first available at the start of week 3.
# The complete observation period covers three weekly buckets.
observation_horizon_days = (
    (weeks[2] - weeks[0]).total_seconds() / 86400
)
full_period_days = 7 * len(weeks)

print(f"First-to-third week start: {observation_horizon_days:.0f} days")
print(f"Three-week observation period: {full_period_days} days")

spark.stop()

if passed != total:
    raise AssertionError("Detection quality test failed")

print("ALL DETECTION QUALITY TESTS PASSED")
