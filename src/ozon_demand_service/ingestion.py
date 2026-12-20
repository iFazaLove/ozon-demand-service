from datetime import UTC, datetime
from typing import Any

from sqlalchemy import Table
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine

from .source import (
    FboPosting,
    ProductAttributes,
    ProductCatalog,
)


def parse_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None

    result = datetime.fromisoformat(value)

    if result.utcoffset() is None:
        raise ValueError("Datetime must be timezone-aware")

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


def prepare_product_catalog(
    products: list[dict[str, Any]],
    observed_at: datetime,
) -> list[dict[str, Any]]:
    if observed_at.utcoffset is None:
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
    if not rows:
        return

    table = FboPosting.__table__
    statement = insert(table)

    statement = statement.on_conflict_do_update(
        index_elements=["posting_number"],
        set_={
            column.name: statement.excluded[column.name]
            for column in table.columns
            if column.name != "posting_number"
        },
        where=(statement.excluded.observed_at > table.c.observed_at),
    )

    with engine.begin() as conn:
        conn.execute(statement, rows)
