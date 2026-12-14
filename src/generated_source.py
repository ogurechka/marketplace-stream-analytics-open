
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType
)


# 1. Схема входных событий
schema = StructType([
    StructField("event_id", StringType()),
    StructField("order_id", StringType()),
    StructField("product_id", StringType()),
    StructField("seller_id", StringType()),
    StructField("product_category", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", DecimalType(18, 2)),
    StructField("event_time", StringType()),
    StructField("sent_at", StringType()),
    StructField("run_id", StringType()),
    StructField("load_profile", StringType()),
    StructField("_corrupt_record", StringType())
])


# 2. Чтение событий из Kafka
def read_generated_events(spark, config):

    kafka = config["kafka"]

    raw = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            kafka["bootstrap_servers"]
        )
        .option("subscribe", kafka["topic"])
        .option(
            "startingOffsets",
            kafka["starting_offsets"]
        )
        .option(
            "failOnDataLoss",
            str(kafka["fail_on_data_loss"]).lower()
        )
        .load()
    )

    events = (
        raw.select(
            F.from_json(
                F.col("value").cast("string"),
                schema,
                {
                    "columnNameOfCorruptRecord":
                        "_corrupt_record"
                }
            ).alias("event"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset")
        )
        .select(
            "event.*",
            "kafka_timestamp",
            "kafka_partition",
            "kafka_offset"
        )
        .withColumn(
            "event_time",
            F.try_to_timestamp("event_time")
        )
        .withColumn(
            "sent_at",
            F.try_to_timestamp("sent_at")
        )
    )

    return events


# 3. Валидация событий
def validate_generated_events(events, config):

    profiles = list(
        config["experiment"]["load_profiles"]
    )

    condition = (
        F.col("_corrupt_record").isNull() &
        (F.col("price") > 0) &
        (F.col("quantity") > 0) &
        F.col("event_time").isNotNull() &
        F.col("sent_at").isNotNull() &
        F.col("load_profile").isin(profiles)
    )

    required_fields = [
        "event_id",
        "order_id",
        "product_id",
        "seller_id",
        "product_category",
        "run_id"
    ]

    for field in required_fields:
        condition = (
            condition &
            F.col(field).isNotNull() &
            (F.length(F.trim(F.col(field))) > 0)
        )

    return events.withColumn(
        "is_valid",
        F.coalesce(condition, F.lit(False))
    )


# 4. Фильтрация и дедупликация
def clean_generated_events(events, config):

    watermark = config["streaming"][
        "deduplication_watermark"
    ]

    clean = (
        validate_generated_events(events, config)
        .filter(F.col("is_valid"))
        .drop("_corrupt_record", "is_valid")
        .withWatermark("sent_at", watermark)
        .dropDuplicatesWithinWatermark([
            "run_id",
            "event_id"
        ])
        .withColumn(
            "revenue",
            F.col("price") * F.col("quantity")
        )
    )

    return clean
