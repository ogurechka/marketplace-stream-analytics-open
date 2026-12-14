
import sqlite3
from collections import defaultdict
from contextlib import closing, nullcontext



# 1. Фиксация задержки обработки событий

def add_processing_metrics(events, processed_at_ms):

    from pyspark.sql import functions as F

    
    return (
        events
        .withColumn(
            "processed_at_ms",
            F.lit(processed_at_ms).cast("long")
        )
        .withColumn(
            "sent_at_ms",
            F.unix_micros("sent_at") / 1000.0
        )
        .withColumn(
            "latency_ms",
            F.col("processed_at_ms") -
            F.col("sent_at_ms")
        )
    )


# 2. Расчёт итоговых метрик эксперимента
def summarize_run_metrics(events, config):

    from pyspark.sql import functions as F

    expected = config["experiment"]["events_per_run"]

    metrics = (
        events
        .groupBy("run_id", "load_profile")
        .agg(
            F.count("*").alias("processed_events"),

            F.round(
                F.avg("latency_ms"), 2
            ).alias("avg_latency_ms"),

            F.expr(
                "percentile(latency_ms, 0.50)"
            ).alias("p50_latency_ms"),

            F.expr(
                "percentile(latency_ms, 0.95)"
            ).alias("p95_latency_ms"),

            F.max("latency_ms").alias(
                "max_latency_ms"
            ),

            F.min("sent_at_ms").alias(
                "first_sent_at_ms"
            ),

            F.max("processed_at_ms").alias(
                "last_processed_at_ms"
            ),

            F.sum(
                F.when(
                    F.col("latency_ms") < 0, 1
                ).otherwise(0)
            ).alias("negative_latency_count")
        )
        .withColumn(
            "expected_events",
            F.lit(expected)
        )
        .withColumn(
            "duration_sec",
            (
                F.col("last_processed_at_ms") -
                F.col("first_sent_at_ms")
            ) / 1000.0
        )
        .withColumn(
            "effective_throughput",
            F.when(
                F.col("duration_sec") > 0,
                F.round(
                    F.col("processed_events") /
                    F.col("duration_sec"), 2
                )
            )
        )
        .withColumn(
            "completeness_pct",
            F.round(
                F.col("processed_events") /
                F.col("expected_events") * 100,
                2
            )
        )
        .withColumn(
            "count_matches_expected",
            F.col("processed_events") ==
            F.col("expected_events")
        )
    )

    return metrics

# 3. Сохранение измерений микробатча
def store_batch_metrics(conn, rows):

    conn.executemany("""
        INSERT INTO event_metrics (
            run_id,
            load_profile,
            event_id,
            sent_at_ms,
            processed_at_ms,
            latency_ms
        )
        VALUES (?, ?, ?, ?, ?, ?)
    """, [
        (
            row["run_id"],
            row["load_profile"],
            row["event_id"],
            row["sent_at_ms"],
            row["processed_at_ms"],
            row["latency_ms"]
        )
        for row in rows
    ])


# 4. Расчёт точного процентиля
def calculate_percentile(values, q):

    ordered = sorted(values)

    if not ordered:
        return None

    position = (len(ordered) - 1) * q

    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)

    fraction = position - lower

    return (
        ordered[lower] +
        fraction * (ordered[upper] - ordered[lower])
    )


# 5. Получение накопленных метрик
def read_run_metrics(db_path, config, connection=None):

    expected = config["experiment"]["events_per_run"]

    groups = defaultdict(list)

    with (
        closing(sqlite3.connect(db_path, timeout=30))
        if connection is None
        else nullcontext(connection)
    ) as conn:

        conn.row_factory = sqlite3.Row

        rows = conn.execute("""
            SELECT *
            FROM event_metrics
        """)

        for row in rows:

            key = (
                row["run_id"],
                row["load_profile"]
            )

            groups[key].append(dict(row))

    results = []

    for (run_id, profile), rows in groups.items():

        latencies = [
            row["latency_ms"] for row in rows
        ]

        count = len(rows)

        first_sent = min(
            row["sent_at_ms"] for row in rows
        )

        last_processed = max(
            row["processed_at_ms"] for row in rows
        )

        duration = (
            last_processed - first_sent
        ) / 1000.0

        results.append({
            "run_id": run_id,
            "load_profile": profile,

            "processed_events": count,
            "expected_events": expected,

            "avg_latency_ms":
                round(sum(latencies) / count, 2),

            "p50_latency_ms":
                round(calculate_percentile(
                    latencies, 0.50
                ), 2),

            "p95_latency_ms":
                round(calculate_percentile(
                    latencies, 0.95
                ), 2),

            "max_latency_ms":
                round(max(latencies), 2),

            "negative_latency_count":
                sum(value < 0 for value in latencies),

            "first_sent_at_ms": first_sent,
            "last_processed_at_ms": last_processed,

            "duration_sec":
                round(duration, 3),

            "effective_throughput":
                round(count / duration, 2)
                if duration > 0 else None,

            "completeness_pct":
                round(count / expected * 100, 2),

            "count_matches_expected":
                count == expected
        })

    return results
