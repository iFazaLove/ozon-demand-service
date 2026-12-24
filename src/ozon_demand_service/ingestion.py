from csv import DictReader
from datetime import UTC, date, datetime
from decimal import Decimal
from io import BytesIO, StringIO
from typing import Any

from openpyxl import load_workbook
from sqlalchemy import Table
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine

from .ozon import ANALYTICS_DAILY_METRICS
from .source import (
    FboPosting,
    PlacementDaily,
    ProductAttributes,
    ProductCatalog,
    StockSnapshot,
)

POSTINGS_REPORT_COLUMNS = {
    "Номер отправления": "posting_number",
    "SKU": "sku",
    "Номер заказа": "order_number",
    "Откуда заказ": "order_source",
    "Артикул": "offer_id",
    "Название товара": "name",
    "Количество": "quantity",
    "Статус": "status",
    "Принят в обработку": "processed_at",
    "Дата отгрузки": "planned_ship_at",
    "Фактическая дата передачи в доставку": "actual_ship_at",
    "Дата доставки": "delivered_at",
    "Сумма для расчета тарифа": "tariff_calculation_amount",
    "Оплачено покупателем": "buyer_paid_amount",
    "Код валюты покупателя": "buyer_currency_code",
    "Стоимость доставки": "delivery_cost",
    "Кластер отгрузки": "cluster_from",
    "Кластер доставки": "cluster_to",
    "Склад отгрузки": "warehouse_name",
    "Регион доставки": "delivery_region",
    "Город доставки": "city",
    "Способ доставки": "delivery_type",
    "Объект размещения": "placement_object",
    "Связанные отправления": "related_postings",
    "Выкуп товара": "buyout",
    "Объемный вес товаров, кг": "volume_weight_kg",
    "Сегмент клиента": "customer_segment",
    "Юридическое лицо": "legal_entity",
    "Способ оплаты": "payment_type",
}

PLACEMENT_REPORT_COLUMNS = {
    "Дата": "date",
    "SKU": "sku",
    "Артикул": "offer_id",
    "Категория товара": "category",
    "Описательный тип": "descriptive_type",
    "Склад": "warehouse_name",
    "Признак товара": "product_tag",
    "Кол-во экземпляров": "quantity",
    "Суммарный объем в миллилитрах": "volume_ml",
    "Кол-во платных экземпляров": "paid_quantity",
    "Платный объем в миллилитрах": "paid_volume_ml",
    "Начисленная стоимость размещения": "placement_cost",
}


def parse_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None

    result = datetime.fromisoformat(value)

    if result.utcoffset() is None:
        raise ValueError("Datetime must be timezone-aware")

    return result.astimezone(UTC)


def parse_report_datetime(
    value: str | None,
) -> datetime | None:
    if value is None:
        return None

    result = datetime.fromisoformat(value)

    if result.utcoffset() is None:
        result = result.replace(tzinfo=UTC)

    return result.astimezone(UTC)


def save_snapshot(
    engine: Engine,
    table: Table,
    rows: list[dict[str, Any]],
) -> None:
    if not rows:
        return

    statement = insert(table).on_conflict_do_nothing(
        index_elements=list(table.primary_key.columns),
    )

    with engine.begin() as conn:
        conn.execute(statement, rows)


def save_latest(
    engine: Engine,
    table: Table,
    rows: list[dict[str, Any]],
) -> None:
    if not rows:
        return

    primary_key = list(table.primary_key.columns)
    key_names = {column.name for column in primary_key}

    statement = insert(table)

    statement = statement.on_conflict_do_update(
        index_elements=primary_key,
        set_={
            column.name: statement.excluded[column.name]
            for column in table.columns
            if column.name not in key_names
        },
        where=(statement.excluded.observed_at > table.c.observed_at),
    )

    with engine.begin() as conn:
        conn.execute(statement, rows)


def prepare_product_catalog(
    products: list[dict[str, Any]],
    observed_at: datetime,
) -> list[dict[str, Any]]:
    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    fields = ProductCatalog.__table__.columns.keys()
    rows = []

    for product in products:
        row = {field: product.get(field) for field in fields}

        row["id"] = int(product["id"])
        row["observed_at"] = observed_at
        row["created_at"] = parse_datetime(product.get("created_at"))
        row["updated_at"] = parse_datetime(product.get("updated_at"))

        rows.append(row)

    return rows


def prepare_product_attributes(
    products: list[dict[str, Any]],
    observed_at: datetime,
) -> list[dict[str, Any]]:
    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    fields = ProductAttributes.__table__.columns.keys()
    rows = []

    for product in products:
        row = {field: product.get(field) for field in fields}

        row["id"] = int(product["id"])
        row["observed_at"] = observed_at

        if row["sku"] is not None:
            row["sku"] = int(row["sku"])

        rows.append(row)

    return rows


def prepare_fbo_postings(
    postings: list[dict[str, Any]],
    observed_at: datetime,
) -> list[dict[str, Any]]:
    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    fields = FboPosting.__table__.columns.keys()
    rows = []

    for posting in postings:
        analytics = posting.get("analytics_data") or {}
        financial = posting.get("financial_data") or {}

        row = {field: posting.get(field) for field in fields}

        row["observed_at"] = observed_at
        row["created_at"] = parse_datetime(posting["created_at"])
        row["in_process_at"] = parse_datetime(posting.get("in_process_at"))

        for field in (
            "warehouse_id",
            "warehouse_name",
            "city",
            "delivery_type",
            "is_premium",
            "is_legal",
            "payment_type_group_name",
        ):
            row[field] = analytics.get(field)

        row["cluster_from"] = financial.get("cluster_from")
        row["cluster_to"] = financial.get("cluster_to")
        row["financial_products"] = financial.get("products")

        rows.append(row)

    if len({row["posting_number"] for row in rows}) != len(rows):
        raise ValueError("Duplicate posting numbers")

    return rows


def save_fbo_postings(
    engine: Engine,
    rows: list[dict[str, Any]],
) -> None:
    save_latest(engine, FboPosting.__table__, rows)


def prepare_postings_report(
    content: bytes,
    observed_at: datetime,
) -> list[dict[str, Any]]:
    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    reader = DictReader(
        StringIO(content.decode("utf-8-sig")),
        delimiter=";",
    )

    missing_columns = set(POSTINGS_REPORT_COLUMNS) - set(reader.fieldnames or [])

    if missing_columns:
        raise ValueError(f"Missing columns: {missing_columns}")

    rows = []

    for record in reader:
        row: dict[str, Any] = {
            target: record[source] or None
            for source, target in POSTINGS_REPORT_COLUMNS.items()
        }

        row["observed_at"] = observed_at

        required_fields = (
            "posting_number",
            "sku",
            "quantity",
            "processed_at",
        )

        if any(row[field] is None for field in required_fields):
            raise ValueError("Missing required posting field")

        row["sku"] = int(row["sku"])
        row["quantity"] = int(row["quantity"])

        for field in (
            "processed_at",
            "planned_ship_at",
            "actual_ship_at",
            "delivered_at",
        ):
            row[field] = parse_report_datetime(row[field])

        for field in (
            "tariff_calculation_amount",
            "buyer_paid_amount",
            "delivery_cost",
            "volume_weight_kg",
        ):
            if row[field] is not None:
                row[field] = Decimal(row[field].replace(",", "."))

        rows.append(row)

    keys = {(row["posting_number"], row["sku"]) for row in rows}

    if len(keys) != len(rows):
        raise ValueError("Duplicate posting_number and sku pairs")

    return rows


def prepare_analytics_daily(
    data: list[dict[str, Any]],
    observed_at: datetime,
) -> list[dict[str, Any]]:
    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    rows = []

    for item in data:
        sku_dimension, day_dimension = item["dimensions"]

        row: dict[str, Any] = {
            "sku": int(sku_dimension["id"]),
            "date": date.fromisoformat(day_dimension["id"]),
            "observed_at": observed_at,
        }

        for metric, value in zip(
            ANALYTICS_DAILY_METRICS,
            item["metrics"],
            strict=True,
        ):
            if value is None:
                row[metric] = None
                continue

            number = Decimal(str(value))

            if not number.is_finite():
                raise ValueError(f"Invalid value for {metric}: {value}")

            if metric == "revenue":
                row[metric] = number
            elif number == number.to_integral_value():
                row[metric] = int(number)
            else:
                raise ValueError(f"Non-integer value for {metric}: {value}")

        rows.append(row)

    keys = {(row["sku"], row["date"]) for row in rows}

    if len(keys) != len(rows):
        raise ValueError("Duplicate SKU and date pairs")

    return rows


def prepare_stock_snapshot(
    items: list[dict[str, Any]],
    observed_at: datetime,
) -> list[dict[str, Any]]:

    fields = StockSnapshot.__table__.columns.keys()
    rows = []
    seen = set()

    for item in items:
        row = {field: item.get(field) for field in fields}

        row["sku"] = int(item["sku"])
        row["warehouse_id"] = int(item["warehouse_id"])
        row["observed_at"] = observed_at

        for field in ("ads", "idc", "ads_cluster", "idc_cluster"):
            if row[field] is not None:
                row[field] = Decimal(str(row[field]))

        if isinstance(row["placement_zone"], str):
            row["placement_zone"] = [row["placement_zone"]]

        key = (row["sku"], row["warehouse_id"])

        if key in seen:
            raise ValueError(f"Duplicate stock key: {key}")

        seen.add(key)
        rows.append(row)

    return rows


def save_stock_snapshot(
    engine: Engine,
    rows: list[dict[str, Any]],
) -> None:
    save_snapshot(engine, StockSnapshot.__table__, rows)


def prepare_placement_daily(
    content: bytes,
    observed_at: datetime,
) -> list[dict[str, Any]]:

    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    workbook = load_workbook(
        BytesIO(content),
        read_only=True,
        data_only=True,
    )

    rows = []
    seen = set()

    try:
        records = workbook.active.iter_rows(values_only=True)
        headers = next(records, ())

        missing_columns = set(PLACEMENT_REPORT_COLUMNS) - set(headers)

        if missing_columns:
            raise ValueError(f"Missing columns: {missing_columns}")

        positions = {
            target: headers.index(source)
            for source, target in PLACEMENT_REPORT_COLUMNS.items()
        }

        for record in records:
            if all(value is None for value in record):
                continue

            row = {field: record[index] for field, index in positions.items()}

            row["observed_at"] = observed_at

            if any(row[field] is None for field in ("sku", "date", "warehouse_name")):
                raise ValueError("Missing required placement field")

            if isinstance(row["date"], datetime):
                row["date"] = row["date"].date()
            elif isinstance(row["date"], str):
                row["date"] = datetime.fromisoformat(row["date"]).date()

            for field in ("sku", "quantity", "paid_quantity"):
                if row[field] is not None:
                    number = Decimal(str(row[field]))

                    if not number.is_finite() or (number != number.to_integral_value()):
                        raise ValueError(f"Invalid integer: {field}")

                    row[field] = int(number)

            for field in ("volume_ml", "paid_volume_ml", "placement_cost"):
                if row[field] is not None:
                    row[field] = Decimal(str(row[field]).replace(",", "."))

            for field in (
                "offer_id",
                "category",
                "descriptive_type",
                "product_tag",
                "warehouse_name",
            ):
                if row[field] is not None:
                    row[field] = str(row[field])

            key = (
                row["sku"],
                row["warehouse_name"],
                row["date"],
            )

            if key in seen:
                raise ValueError(f"Duplicate placement key: {key}")

            seen.add(key)
            rows.append(row)

    finally:
        workbook.close()

    return rows


def save_placement_daily(
    engine: Engine,
    rows: list[dict[str, Any]],
) -> None:
    save_latest(engine, PlacementDaily.__table__, rows)
