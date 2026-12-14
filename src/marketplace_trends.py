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

spark.stop()
