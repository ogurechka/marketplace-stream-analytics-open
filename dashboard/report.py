
import json
import sqlite3
import sys

from pathlib import Path
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from aggregate_state import read_aggregates
from metrics import read_run_metrics
from trend_detection import classify_units


# 1. Загрузка конфигурации
with open(
    ROOT / "config/generated.json",
    encoding="utf-8"
) as file:
    config = json.load(file)

DB_PATH = ROOT / config["storage"]["aggregate_state"]


# 2. Преобразование временных меток
def format_time(timestamp):

    return datetime.fromtimestamp(
        timestamp, tz=timezone.utc
    ).isoformat()


# 3. Рейтинг популярных товаров
def rank_products(products):

    groups = defaultdict(list)

    for row in products:

        key = (
            row["seller_id"],
            row["window_start"]
        )

        groups[key].append(row)

    result = []
    top_n = config["analytics"]["top_n_products"]

    for rows in groups.values():

        ranked = sorted(
            rows,
            key=lambda row: (
                -row["units_sold"],
                -row["revenue_cents"],
                row["product_id"]
            )
        )

        for rank, row in enumerate(
            ranked[:top_n], start=1
        ):

            result.append({
                **row,
                "rank": rank
            })

    return result


# 4. Анализ динамики спроса
def detect_trends(products, completed):

    groups = defaultdict(list)

    for row in products:

        key = (
            row["seller_id"],
            row["product_id"]
        )

        groups[key].append(row)

    result = []

    for rows in groups.values():

        rows.sort(
            key=lambda row: row["window_start"]
        )

        for i in range(2, len(rows)):

            current = rows[i]
            previous = rows[i - 1]
            previous2 = rows[i - 2]

            # Только последовательные недели
            if (
                current["window_start"]
                - previous["window_start"] != 604800
                or previous["window_start"]
                - previous2["window_start"] != 604800
            ):
                continue

            units = current["units_sold"]
            prev = previous["units_sold"]
            prev2 = previous2["units_sold"]

            signal = classify_units(
                units, prev, prev2, config
            )

            result.append({
                **current,
                "previous_units": prev,
                "previous2_units": prev2,
                "change_pct": round(
                    (units - prev) / prev * 100, 2
                ) if prev > 0 else None,
                "signal": signal,
                "preliminary": not completed
            })

    return result


# 5. Форматирование показателей
def format_aggregate(row):

    return {
        **row,
        "window_start_iso":
            format_time(row["window_start"]),
        "window_end_iso":
            format_time(row["window_end"]),
        "revenue":
            row["revenue_cents"] / 100
    }


# 6. Формирование аналитического отчёта
def build_report():

    report = {
    "updated_at": datetime.now(
        timezone.utc
    ).isoformat(),
    "load_profiles": config["experiment"]["load_profiles"],
    "runs": []
}

    # До первого запуска Spark базы ещё нет
    if not DB_PATH.exists():
        return report

    # Открытие базы только для чтения
    uri = DB_PATH.resolve().as_uri() + "?mode=ro"

    with closing(
        sqlite3.connect(uri, uri=True, timeout=5)
    ) as conn:

        conn.execute("BEGIN")

        aggregates = read_aggregates(
            DB_PATH, connection=conn
        )

        metrics = read_run_metrics(
            DB_PATH, config, connection=conn
        )

        # Точный подсчёт уникальных заказов
        # за весь экспериментальный прогон
        orders = conn.execute("""
            SELECT
                a.run_id,
                a.load_profile,
                COUNT(DISTINCT o.order_id)
            FROM aggregate_totals AS a
            JOIN order_keys AS o
                ON a.group_id = o.group_id
            WHERE a.group_kind = 'sales'
            GROUP BY a.run_id, a.load_profile
        """).fetchall()

        order_counts = {
            (row[0], row[1]): row[2]
            for row in orders
        }

        conn.commit()

    # Разделение результатов по прогонам
    for metric in metrics:

        run_id = metric["run_id"]
        profile = metric["load_profile"]

        rows = [
            row for row in aggregates
            if row["run_id"] == run_id
            and row["load_profile"] == profile
        ]

        sales = [
            row for row in rows
            if row["group_kind"] == "sales"
        ]

        products = [
            row for row in rows
            if row["group_kind"] == "product"
        ]

        completed = metric["count_matches_expected"]

        summary = {
            "revenue": sum(
                row["revenue_cents"]
                for row in sales
            ) / 100,

            "unique_orders": order_counts.get(
                (run_id, profile), 0
            ),

            "units_sold": sum(
                row["units_sold"]
                for row in sales
            ),

            "event_count": sum(
                row["event_count"]
                for row in sales
            )
        }

        report["runs"].append({
            "run_id": run_id,
            "load_profile": profile,
            "completed": completed,
            "summary": summary,
            "sales": [
                format_aggregate(row)
                for row in sales
            ],
            "products": [
                format_aggregate(row)
                for row in products
            ],
            "top_products": [
                format_aggregate(row)
                for row in rank_products(products)
            ],
            "trends": [
                format_aggregate(row)
                for row in detect_trends(
                    products, completed
                )
            ],
            "metrics": metric
        })

    report["runs"].sort(
        key=lambda run:
            run["metrics"]["first_sent_at_ms"],
        reverse=True
    )

    return report
