from csv import DictReader
from datetime import UTC, datetime
from decimal import Decimal
from io import BytesIO, StringIO
from typing import Any

from openpyxl import load_workbook
from sqlalchemy import Table
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine

from .source import (
    ClusterDirectory,
    FboPosting,
    PlacementDaily,
    ProductAttributes,
    ProductCatalog,
    StockSnapshot,
    SupplyItem,
    SupplyOrder,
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


def prepare_supply_orders(
    orders: list[dict[str, Any]],
    observed_at: datetime,
) -> list[dict[str, Any]]:

    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    fields = SupplyOrder.__table__.columns.keys()
    rows = []

    for order in orders:
        row = {field: order.get(field) for field in fields}

        row["order_id"] = int(order["order_id"])
        row["observed_at"] = observed_at

        row["created_date"] = parse_datetime(order["created_date"])
        row["state_updated_date"] = parse_datetime(order.get("state_updated_date"))

        row["dropoff_warehouse"] = order.get(
            "dropoff_warehouse", order.get("drop_off_warehouse")
        )

        timeslot = order.get("timeslot") or {}
        period = timeslot.get("timeslot") or {}

        row["timeslot_from"] = parse_datetime(period.get("from"))
        row["timeslot_to"] = parse_datetime(period.get("to"))
        row["timeslot_timezone_info"] = timeslot.get("timezone_info")

        row["supplies"] = order.get("supplies") or []

        rows.append(row)

    return rows


def prepare_supply_items(
    items: list[dict[str, Any]],
    bundle_id: str,
    observed_at: datetime,
) -> list[dict[str, Any]]:

    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    fields = SupplyItem.__table__.columns.keys()
    rows = []

    for item in items:
        row = {field: item.get(field) for field in fields}

        row["bundle_id"] = bundle_id
        row["sku"] = int(item["sku"])
        row["observed_at"] = observed_at

        if row["product_id"] is not None:
            row["product_id"] = int(row["product_id"])

        for field in ("volume_in_litres", "total_volume_in_litres"):
            if row[field] is not None:
                row[field] = Decimal(str(row[field]))

        rows.append(row)

    if len({row["sku"] for row in rows}) != len(rows):
        raise ValueError(f"Duplicate SKU in bundle {bundle_id}")

    return rows


def save_supply_orders(
    engine: Engine,
    rows: list[dict[str, Any]],
) -> None:
    save_latest(engine, SupplyOrder.__table__, rows)


def save_supply_items(
    engine: Engine,
    rows: list[dict[str, Any]],
) -> None:
    save_latest(engine, SupplyItem.__table__, rows)


def prepare_cluster_directory(
    clusters: list[dict[str, Any]],
    observed_at: datetime,
) -> list[dict[str, Any]]:

    if observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    rows = []

    for cluster in clusters:
        rows.append(
            {
                "cluster_id": int(cluster["id"]),
                "cluster_type": cluster["type"],
                "cluster_name": cluster["name"],
                "macrolocal_cluster_id": cluster.get("macrolocal_cluster_id"),
                "logistic_clusters": cluster["logistic_clusters"],
                "observed_at": observed_at,
            }
        )

    return rows


def save_cluster_directory(
    engine: Engine,
    rows: list[dict[str, Any]],
) -> None:
    save_latest(engine, ClusterDirectory.__table__, rows)
