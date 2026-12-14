from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window,
    sum as spark_sum, lag, when, round,
    unix_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType
)
from pyspark.sql.window import Window

KAFKA_BOOTSTRAP = "kafka-host:9092"
KAFKA_TOPIC = "demo_user_marketplace_history"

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
    .appName("MarketplaceTrendAnalysis")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Ограниченное чтение Kafka: от начала до последнего доступного сообщения.
raw = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

events = (
    raw.select(
        from_json(col("value").cast("string"), schema).alias("data")
    )
    .select("data.*")
    .withColumn(
        "event_ts",
        to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss")
    )
)

valid = (
    events
    .filter(
        col("event_id").isNotNull()
        & (col("event_id") != "")
        & col("order_id").isNotNull()
        & col("product_id").isNotNull()
        & col("quantity").isNotNull()
        & (col("quantity") > 0)
        & col("price").isNotNull()
        & (col("price") > 0)
        & col("event_ts").isNotNull()
    )
    .dropDuplicates(["event_id"])
)

# Недельные продажи каждого товара.
weekly = (
    valid
    .groupBy(
        window(col("event_ts"), "7 days").alias("week"),
        col("product_id"),
        col("product_category")
    )
    .agg(
        spark_sum("quantity").alias("units_sold"),
        spark_sum(col("price") * col("quantity")).alias("revenue")
    )
    .withColumn("week_start", col("week.start"))
)

# Сравнение трёх последовательных недель.
w = Window.partitionBy("product_id").orderBy("week_start")

trends = (
    weekly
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
    .select(
        "week_start",
        "product_id",
        "product_category",
        "previous2_units",
        "previous_units",
        "units_sold",
        "change_pct",
        "signal"
    )
)

print("===== MARKETPLACE PRODUCT TRENDS =====")

result.orderBy(
    col("week_start").desc(),
    col("units_sold").desc()
).show(50, truncate=False)

print("===== SIGNAL COUNTS =====")

result.groupBy("signal").count().show()


# ===== EXPORT HISTORICAL ANALYTICS =====

import json
from pathlib import Path
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "results" / "history"

TARGET.mkdir(parents=True, exist_ok=True)

summary = valid.agg(
    F.count("*").alias("event_count"),
    F.countDistinct("order_id").alias("unique_orders"),
    F.countDistinct("product_id").alias("unique_products"),
    F.countDistinct("seller_id").alias("unique_sellers"),
    F.sum("quantity").alias("units_sold"),
    F.sum(
        F.col("quantity") * F.col("price")
    ).alias("revenue"),
    F.min("event_ts").alias("period_start"),
    F.max("event_ts").alias("period_end")
).first().asDict()

products = [
    row.asDict(recursive=True)
    for row in weekly.select(
        "week_start",
        "product_id",
        "product_category",
        "units_sold",
        "revenue"
    ).orderBy(
        "week_start",
        "product_id"
    ).collect()
]

signals = [
    row.asDict(recursive=True)
    for row in result.orderBy(
        "week_start",
        "product_id"
    ).collect()
]

signal_counts = {
    name: 0
    for name in (
        "STABLE",
        "GROWTH",
        "DECLINE",
        "SPIKE"
    )
}

for row in signals:
    signal_counts[row["signal"]] += 1
if summary["event_count"] != 10000:
    raise RuntimeError(
        f"Expected 10000 historical events, "
        f"received {summary['event_count']}. "
        "Export cancelled."
    )

if not products:
    raise RuntimeError(
        "Historical product aggregates are empty. "
        "Export cancelled."
    )
history_report = {
    "dataset": "Olist",
    "source": "Kafka historical dataset",
    "timezone": spark.conf.get(
        "spark.sql.session.timeZone"
    ),
    "summary": summary,
    "products": products,
    "trends": signals,
    "signal_counts": signal_counts
}

with (TARGET / "report.json").open(
    "x", encoding="utf-8"
) as f:
    json.dump(
        history_report,
        f,
        ensure_ascii=False,
        indent=2,
        default=str
    )

print("\nHistorical analytics exported.")
print("Output:", TARGET / "report.json")
print("Events:", summary["event_count"])
print("Product windows:", len(products))
print("Trend signals:", len(signals))


spark.stop()
