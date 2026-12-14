
import sqlite3

from pathlib import Path
from decimal import Decimal
from contextlib import closing, nullcontext

from metrics import store_batch_metrics
# 1. Инициализация базы данных
def initialize_state(db_path):

    db_path = Path(db_path)
    db_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with closing(sqlite3.connect(db_path)) as conn:

        conn.executescript("""
            CREATE TABLE IF NOT EXISTS aggregate_totals (
                group_id INTEGER PRIMARY KEY,

                group_kind TEXT NOT NULL,
                run_id TEXT NOT NULL,
                load_profile TEXT NOT NULL,
                seller_id TEXT NOT NULL,
                product_id TEXT NOT NULL,
                product_category TEXT NOT NULL,

                window_start INTEGER NOT NULL,
                window_end INTEGER NOT NULL,

                revenue_cents INTEGER NOT NULL DEFAULT 0,
                units_sold INTEGER NOT NULL DEFAULT 0,
                event_count INTEGER NOT NULL DEFAULT 0,
                unique_orders INTEGER NOT NULL DEFAULT 0,

                UNIQUE (
                    group_kind,
                    run_id,
                    load_profile,
                    seller_id,
                    product_id,
                    product_category,
                    window_start,
                    window_end
                )
            );

            CREATE TABLE IF NOT EXISTS order_keys (
                group_id INTEGER NOT NULL,
                order_id TEXT NOT NULL,

                PRIMARY KEY (group_id, order_id),

                FOREIGN KEY (group_id)
                    REFERENCES aggregate_totals(group_id)
            );

            CREATE TABLE IF NOT EXISTS applied_batches (
                batch_id INTEGER PRIMARY KEY
            );

            CREATE TABLE IF NOT EXISTS stream_identity (
                singleton INTEGER PRIMARY KEY
                    CHECK (singleton = 1),
                stream_id TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS event_metrics (
            run_id TEXT NOT NULL,
            load_profile TEXT NOT NULL,
            event_id TEXT NOT NULL,
            sent_at_ms REAL NOT NULL,
            processed_at_ms INTEGER NOT NULL,
            latency_ms REAL NOT NULL,
            PRIMARY KEY (run_id, event_id)
            );
        """)

        conn.commit()


# 2. Перевод денежных значений
# в целые сотые доли
def to_cents(value):

    cents = Decimal(str(value)) * 100

    if cents != cents.to_integral_value():
        raise ValueError(
            "Revenue contains fractional cents"
        )

    return int(cents)


# 3. Обновление одной группы
def update_group(conn, row, kind):

    key = (
        kind,
        row["run_id"],
        row["load_profile"],
        row["seller_id"],
        row["product_id"]
            if kind == "product" else "",
        row["product_category"]
            if kind == "product" else "",
        row["window_start_epoch"],
        row["window_end_epoch"]
    )

    values = key + (
        to_cents(row["revenue_delta"]),
        row["units_delta"],
        row["events_delta"]
    )

    # Добавление или обновление агрегатов
    conn.execute("""
        INSERT INTO aggregate_totals (
            group_kind,
            run_id,
            load_profile,
            seller_id,
            product_id,
            product_category,
            window_start,
            window_end,
            revenue_cents,
            units_sold,
            event_count
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)

        ON CONFLICT (
            group_kind,
            run_id,
            load_profile,
            seller_id,
            product_id,
            product_category,
            window_start,
            window_end
        )
        DO UPDATE SET
            revenue_cents =
                revenue_cents + excluded.revenue_cents,
            units_sold =
                units_sold + excluded.units_sold,
            event_count =
                event_count + excluded.event_count
    """, values)

    # Получение идентификатора группы
    group_id = conn.execute("""
        SELECT group_id
        FROM aggregate_totals
        WHERE group_kind = ?
          AND run_id = ?
          AND load_profile = ?
          AND seller_id = ?
          AND product_id = ?
          AND product_category = ?
          AND window_start = ?
          AND window_end = ?
    """, key).fetchone()[0]

    # Добавление только новых заказов
    new_orders = 0

    for order_id in row["order_ids"]:

        cursor = conn.execute("""
            INSERT INTO order_keys (
                group_id,
                order_id
            )
            VALUES (?, ?)

            ON CONFLICT (group_id, order_id)
            DO NOTHING
        """, (group_id, order_id))

        new_orders += cursor.rowcount

    # Обновление числа уникальных заказов
    conn.execute("""
        UPDATE aggregate_totals
        SET unique_orders = unique_orders + ?
        WHERE group_id = ?
    """, (new_orders, group_id))


# 4. Транзакционная обработка микробатча
def apply_batch(
    db_path,
    stream_id,
    batch_id,
    sales_rows,
    product_rows,
    metric_rows

    ):

    with closing(
        sqlite3.connect(db_path, timeout=30)
    ) as conn:

        conn.execute("PRAGMA foreign_keys = ON")

        with conn:

            conn.execute("BEGIN IMMEDIATE")

            # Привязка к потоковому запросу Spark
            conn.execute("""
                INSERT INTO stream_identity (
                    singleton, stream_id
                )
                VALUES (1, ?)
                ON CONFLICT (singleton) DO NOTHING
            """, (str(stream_id),))

            stored_id = conn.execute("""
                SELECT stream_id
                FROM stream_identity
                WHERE singleton = 1
            """).fetchone()[0]

            if stored_id != str(stream_id):
                raise RuntimeError(
                    "State database belongs "
                    "to another streaming query"
                )

            # Проверка повторного микробатча
            exists = conn.execute("""
                SELECT 1
                FROM applied_batches
                WHERE batch_id = ?
            """, (batch_id,)).fetchone()

            if exists:
                return False

            # Общие показатели продавца
            for row in sales_rows:
                update_group(conn, row, "sales")

            # Показатели отдельных товаров
            for row in product_rows:
                update_group(conn, row, "product")

            # Сохранение измерений производительности
            store_batch_metrics(conn, metric_rows)

            # Регистрация обработанного микробатча
            conn.execute("""
                INSERT INTO applied_batches (batch_id)
                VALUES (?)
            """, (batch_id,))

    return True


# 5. Чтение накопленных агрегатов
def read_aggregates(db_path, connection=None):

    with (
        closing(sqlite3.connect(db_path, timeout=30))
        if connection is None
        else nullcontext(connection)
    ) as conn:

        conn.row_factory = sqlite3.Row

        rows = conn.execute("""
            SELECT *
            FROM aggregate_totals
            ORDER BY
                run_id,
                window_start,
                seller_id,
                product_id
        """).fetchall()

        return [dict(row) for row in rows]
