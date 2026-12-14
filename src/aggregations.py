
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# 1. Формирование временных окон
def add_sales_window(events, config):

    analytics = config["analytics"]

    return events.withColumn(
        "sales_window",
        F.window(
            F.col("event_time"),
            analytics["window_duration"],
            startTime=analytics["window_start_offset"]
        )
    )


# 2. Общие показатели продаж
def aggregate_sales(events, config):

    return (
        add_sales_window(events, config)
        .groupBy(
            "run_id",
            "load_profile",
            "seller_id",
            "sales_window"
        )
        .agg(
            F.sum("revenue").alias("total_revenue"),
            F.countDistinct("order_id").alias("unique_orders"),
            F.sum("quantity").alias("units_sold"),
            F.count("*").alias("event_count")
        )
        .select(
            "run_id",
            "load_profile",
            "seller_id",
            F.col("sales_window.start").alias("window_start"),
            F.col("sales_window.end").alias("window_end"),
            "total_revenue",
            "unique_orders",
            "units_sold",
            "event_count"
        )
    )


# 3. Показатели по отдельным товарам
def aggregate_products(events, config):

    return (
        add_sales_window(events, config)
        .groupBy(
            "run_id",
            "load_profile",
            "seller_id",
            "product_id",
            "product_category",
            "sales_window"
        )
        .agg(
            F.sum("revenue").alias("product_revenue"),
            F.sum("quantity").alias("units_sold"),
            F.countDistinct("order_id").alias("unique_orders")
        )
        .select(
            "run_id",
            "load_profile",
            "seller_id",
            "product_id",
            "product_category",
            F.col("sales_window.start").alias("window_start"),
            F.col("sales_window.end").alias("window_end"),
            "product_revenue",
            "units_sold",
            "unique_orders"
        )
    )


# 4. Рейтинг популярных товаров
def get_top_products(products, config):

    top_n = config["analytics"]["top_n_products"]

    ranking = (
        Window.partitionBy(
            "run_id",
            "load_profile",
            "seller_id",
            "window_start"
        )
        .orderBy(
            F.col("units_sold").desc(),
            F.col("product_revenue").desc(),
            F.col("product_id").asc()
        )
    )

    return (
        products
        .withColumn(
            "rank",
            F.row_number().over(ranking)
        )
        .filter(F.col("rank") <= top_n)
    )

# 5. Инкрементальные агрегаты микробатча
def aggregate_batch_deltas(events, config):

    # Формирование недельных окон
    windowed = (
        add_sales_window(events, config)
        .withColumn(
            "window_start_epoch",
            F.col("sales_window.start").cast("long")
        )
        .withColumn(
            "window_end_epoch",
            F.col("sales_window.end").cast("long")
        )
    )

    # Общие ключи группировки
    sales_keys = [
        "run_id",
        "load_profile",
        "seller_id",
        "window_start_epoch",
        "window_end_epoch"
    ]

    product_keys = sales_keys + [
        "product_id",
        "product_category"
    ]

    # Изменения общих показателей
    sales_delta = (
        windowed
        .groupBy(*sales_keys)
        .agg(
            F.sum("revenue").alias("revenue_delta"),
            F.sum("quantity").alias("units_delta"),
            F.count("*").alias("events_delta"),
            F.collect_set("order_id").alias("order_ids")
        )
    )

    # Изменения показателей товаров
    products_delta = (
        windowed
        .groupBy(*product_keys)
        .agg(
            F.sum("revenue").alias("revenue_delta"),
            F.sum("quantity").alias("units_delta"),
            F.count("*").alias("events_delta"),
            F.collect_set("order_id").alias("order_ids")
        )
    )

    return sales_delta, products_delta
