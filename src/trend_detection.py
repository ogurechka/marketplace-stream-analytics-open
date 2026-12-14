def classify_demand(products, config):
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    settings = config["trend_detection"]

    growth = settings["growth_threshold"]
    decline = settings["decline_threshold"]
    spike = settings["spike_multiplier"]
    min_units = settings["spike_min_units"]

    # 1. Независимый анализ каждого товара
    w = (
        Window.partitionBy(
            "run_id",
            "load_profile",
            "seller_id",
            "product_id"
        )
        .orderBy("window_start")
    )

    # 2. Получение двух предыдущих наблюдений
    trends = (
        products
        .withColumn(
            "previous_units",
            F.lag("units_sold", 1).over(w)
        )
        .withColumn(
            "previous2_units",
            F.lag("units_sold", 2).over(w)
        )
        .withColumn(
            "previous_week",
            F.lag("window_start", 1).over(w)
        )
        .withColumn(
            "previous2_week",
            F.lag("window_start", 2).over(w)
        )
    )

    # 3. Проверка последовательности недель
    trends = trends.filter(
        F.col("previous_units").isNotNull() &
        F.col("previous2_units").isNotNull() &
        (
            F.col("window_start").cast("long") -
            F.col("previous_week").cast("long")
            == 604800
        ) &
        (
            F.col("previous_week").cast("long") -
            F.col("previous2_week").cast("long")
            == 604800
        )
    )

    current = F.col("units_sold")
    previous = F.col("previous_units")
    previous2 = F.col("previous2_units")

    # 4. Процент изменения спроса
    trends = trends.withColumn(
        "change_pct",
        F.when(
            previous > 0,
            F.round(
                (current - previous) / previous * 100,
                2
            )
        )
    )

    # 5. Классификация динамики
    trends = trends.withColumn(
        "signal",

        F.when(
            (current >= previous * spike) &
            (current >= min_units),
            "SPIKE"
        )

        .when(
            (current > previous) &
            (previous > previous2) &
            (current >= previous * (1 + growth)),
            "GROWTH"
        )

        .when(
            (current < previous) &
            (previous < previous2) &
            (current <= previous * (1 - decline)),
            "DECLINE"
        )

        .otherwise("STABLE")
    )

    return trends

def classify_units(current, previous, previous2, config):


    settings = config["trend_detection"]

    growth = settings["growth_threshold"]
    decline = settings["decline_threshold"]
    spike = settings["spike_multiplier"]
    min_units = settings["spike_min_units"]

    if (
        current >= previous * spike
        and current >= min_units
    ):
        return "SPIKE"

    if (
        current > previous > previous2
        and current >= previous * (1 + growth)
    ):
        return "GROWTH"

    if (
        current < previous < previous2
        and current <= previous * (1 - decline)
    ):
        return "DECLINE"

    return "STABLE"

