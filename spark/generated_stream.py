
import json
import sys
import time

from pathlib import Path
from pyspark.sql import SparkSession


# 1. Подключение модулей проекта
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from generated_source import (
    read_generated_events,
    clean_generated_events
)

from aggregations import aggregate_batch_deltas
from metrics import add_processing_metrics
from aggregate_state import (
    initialize_state,
    apply_batch
)


# 2. Загрузка конфигурации
with open(
    ROOT / "config/generated.json",
    encoding="utf-8"
) as file:
    config = json.load(file)

storage = config["storage"]

db_path = ROOT / storage["aggregate_state"]


# 3. Создание SparkSession
spark = (
    SparkSession.builder
    .appName("MarketplaceGeneratedAnalytics")
    .config(
        "spark.sql.session.timeZone",
        config["streaming"]["timezone"]
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 4. Работа с HDFS
def get_hadoop_path(path):

    hadoop_path = (
        spark._jvm.org.apache.hadoop.fs.Path(path)
    )

    filesystem = hadoop_path.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )

    return filesystem, hadoop_path


def path_exists(path):

    filesystem, hadoop_path = get_hadoop_path(path)

    return filesystem.exists(hadoop_path)


# 5. Получение идентификатора потокового запроса
def get_stream_id():

    metadata_path = (
        storage["checkpoint"].rstrip("/")
        + "/metadata"
    )

    filesystem, hadoop_path = get_hadoop_path(
        metadata_path
    )

    reader = spark._jvm.java.io.BufferedReader(
        spark._jvm.java.io.InputStreamReader(
            filesystem.open(hadoop_path),
            "UTF-8"
        )
    )

    try:
        metadata = json.loads(reader.readLine())
        return metadata["id"]

    finally:
        reader.close()


# 6. Инициализация SQLite
if (
    path_exists(
        storage["checkpoint"].rstrip("/")
        + "/metadata"
    )
    and not db_path.exists()
):
    spark.stop()

    raise RuntimeError(
        "Spark checkpoint exists, "
        "but SQLite state is missing"
    )

initialize_state(db_path)


# 7. Атомарная запись служебных JSON-файлов
def write_json_atomic(path, data):

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    temporary = path.with_suffix(
        path.suffix + ".tmp"
    )

    with temporary.open("w", encoding="utf-8") as file:
        json.dump(
            data,
            file,
            ensure_ascii=False,
            indent=2,
            default=str
        )

    temporary.replace(path)


# 8. Инкрементальная обработка микробатча
def process_batch(batch_df, batch_id):

    batch_df.persist()

    try:

        # Материализация очищенного микробатча
        event_count = batch_df.count()

        if event_count == 0:
            return

        processed_at_ms = time.time_ns() // 1_000_000

        stream_id = get_stream_id()

        batch_path = (
            f"{storage['events']}/"
            f"{stream_id}/"
            f"batch-{batch_id:012d}"
        )

        # Сохранение очищенных событий
        # и измерений задержки
        if not path_exists(batch_path + "/_SUCCESS"):

            measured = add_processing_metrics(
                batch_df,
                processed_at_ms
            )

            (
                measured.write
                .mode("overwrite")
                .parquet(batch_path)
            )

        else:

            # Восстановление ранее сохранённого
            # микробатча и исходных измерений
            measured = spark.read.parquet(batch_path)

        # Расчёт изменений только по текущему пакету
        sales_delta, products_delta = (
            aggregate_batch_deltas(
                measured,
                config
            )
        )

        sales_rows = sales_delta.collect()
        product_rows = products_delta.collect()

        # Измерения производительности
        metric_rows = measured.select(
            "run_id",
            "load_profile",
            "event_id",
            "sent_at_ms",
            "processed_at_ms",
            "latency_ms"
        ).collect()

        # Транзакционное обновление SQLite
        applied = apply_batch(
            db_path,
            stream_id,
            batch_id,
            sales_rows,
            product_rows,
            metric_rows
        )

        status = (
            "COMMITTED" if applied
            else "ALREADY PROCESSED"
        )

        print(
            f"Batch {batch_id}: "
            f"{event_count} unique events | "
            f"{status}",
            flush=True
        )

    finally:
        batch_df.unpersist()


# 9. Формирование потокового DataFrame
events = read_generated_events(spark, config)

clean = clean_generated_events(events, config)


# 10. Запуск потокового запроса
query = (
    clean.writeStream
    .queryName("marketplace_generated")
    .outputMode("append")
    .foreachBatch(process_batch)
    .option(
        "checkpointLocation",
        storage["checkpoint"]
    )
    .trigger(
        processingTime=config["streaming"][
            "trigger_interval"
        ]
    )
    .start()
)

print(
    "Generated streaming analytics started.",
    flush=True
)

print(f"Stream ID: {query.id}", flush=True)


# 11. Сохранение штатных метрик Spark
saved_batches = set()

try:

    while query.isActive:

        query.awaitTermination(1)

        for progress in query.recentProgress:

            batch_id = progress["batchId"]

            if (
                progress["numInputRows"] > 0
                and batch_id not in saved_batches
            ):

                write_json_atomic(
                    ROOT / storage["progress"] /
                    str(query.id) /
                    f"batch-{batch_id:012d}.json",
                    progress
                )

                saved_batches.add(batch_id)

    query.awaitTermination()

except KeyboardInterrupt:

    print("Stopping streaming application...")

finally:

    if query.isActive:
        query.stop()

    spark.stop()

