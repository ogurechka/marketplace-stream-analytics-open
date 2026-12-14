from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window,
    sum as spark_sum, countDistinct
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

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
    .appName("MarketplaceStreamAnalytics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "1000")
    .load()
)

parsed = (
    raw.select(
        from_json(col("value").cast("string"), schema).alias("data")
    )
    .select("data.*")
    .withColumn(
        "event_ts",
        to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss")
    )
)

valid = parsed.filter(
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

deduplicated = (
    valid
    .withWatermark("event_ts", "365 days")
    .dropDuplicates(["event_id"])
)

# Агрегация выручки и проданных единиц по товару и дню.
product_metrics = (
    deduplicated
    .groupBy(
        window(col("event_ts"), "1 day"),
        col("product_id"),
        col("product_category")
    )
    .agg(
        spark_sum(col("price") * col("quantity")).alias("revenue"),
        spark_sum(col("quantity")).alias("units_sold")
    )
)

product_query = (
    product_metrics.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("numRows", "20")
    .option(
        "checkpointLocation",
        "hdfs://hdfs-host:8020/tmp/demo_user_marketplace_products_checkpoint"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

# Точное количество уникальных заказов в каждом микробатче.
def report_order_metrics(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    result = (
        batch_df
        .agg(countDistinct("order_id").alias("unique_orders"))
        .first()
    )

    print(
        f"\nBATCH {batch_id} | "
        f"Unique orders: {result['unique_orders']}"
    )


orders_query = (
    deduplicated.writeStream
    .foreachBatch(report_order_metrics)
    .option(
        "checkpointLocation",
        "hdfs://hdfs-host:8020/tmp/demo_user_marketplace_orders_checkpoint"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

spark.streams.awaitAnyTermination()
