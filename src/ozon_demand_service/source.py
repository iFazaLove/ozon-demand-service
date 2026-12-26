from datetime import date as CalendarDate
from datetime import datetime
from decimal import Decimal
from typing import Any, ClassVar

from sqlalchemy import ARRAY, BigInteger, Boolean, Date, DateTime, Numeric, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from .db import Base


class ProductCatalog(Base):
    __tablename__ = "product_catalog"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    id: Mapped[int] = mapped_column(
        BigInteger,
        primary_key=True,
        autoincrement=False,
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        primary_key=True,
    )

    sku: Mapped[int | None] = mapped_column(BigInteger)
    offer_id: Mapped[str | None] = mapped_column(Text)
    name: Mapped[str | None] = mapped_column(Text)
    barcodes: Mapped[list[str] | None] = mapped_column(ARRAY(Text))

    description_category_id: Mapped[int | None] = mapped_column(BigInteger)
    type_id: Mapped[int | None] = mapped_column(BigInteger)
    model_info: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))

    is_archived: Mapped[bool | None] = mapped_column(Boolean)
    is_autoarchived: Mapped[bool | None] = mapped_column(Boolean)
    is_discounted: Mapped[bool | None] = mapped_column(Boolean)
    statuses: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    availabilities: Mapped[list[dict[str, Any]] | None] = mapped_column(
        JSONB(none_as_null=True)
    )
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    sources: Mapped[list[dict[str, Any]] | None] = mapped_column(
        JSONB(none_as_null=True)
    )


class ProductAttributes(Base):
    __tablename__ = "product_attributes"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    id: Mapped[int] = mapped_column(
        BigInteger,
        primary_key=True,
        autoincrement=False,
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        primary_key=True,
    )

    sku: Mapped[int | None] = mapped_column(BigInteger)
    offer_id: Mapped[str | None] = mapped_column(Text)
    type_id: Mapped[int | None] = mapped_column(BigInteger)

    height: Mapped[int | None] = mapped_column(BigInteger)
    depth: Mapped[int | None] = mapped_column(BigInteger)
    width: Mapped[int | None] = mapped_column(BigInteger)
    dimension_unit: Mapped[str | None] = mapped_column(Text)
    weight: Mapped[int | None] = mapped_column(BigInteger)
    weight_unit: Mapped[str | None] = mapped_column(Text)

    attributes: Mapped[list[dict[str, Any]] | None] = mapped_column(
        JSONB(none_as_null=True)
    )


class FboPosting(Base):
    __tablename__ = "fbo_postings"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    posting_number: Mapped[str] = mapped_column(
        Text,
        primary_key=True,
    )
    order_id: Mapped[int | None] = mapped_column(BigInteger)
    order_number: Mapped[str | None] = mapped_column(Text)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        index=True,
    )
    in_process_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    status: Mapped[str | None] = mapped_column(Text)
    substatus: Mapped[str | None] = mapped_column(Text)
    cancel_reason_id: Mapped[int | None] = mapped_column(BigInteger)
    cancellation: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True)
    )

    products: Mapped[list[dict[str, Any]]] = mapped_column(JSONB(none_as_null=True))

    warehouse_id: Mapped[int | None] = mapped_column(BigInteger)
    warehouse_name: Mapped[str | None] = mapped_column(Text)
    cluster_from: Mapped[str | None] = mapped_column(Text)
    cluster_to: Mapped[str | None] = mapped_column(Text)
    city: Mapped[str | None] = mapped_column(Text)

    delivery_type: Mapped[str | None] = mapped_column(Text)
    is_premium: Mapped[bool | None] = mapped_column(Boolean)
    is_legal: Mapped[bool | None] = mapped_column(Boolean)
    payment_type_group_name: Mapped[str | None] = mapped_column(Text)

    financial_products: Mapped[list[dict[str, Any]] | None] = mapped_column(
        JSONB(none_as_null=True)
    )


class PostingsReport(Base):
    __tablename__ = "postings_report"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    posting_number: Mapped[str] = mapped_column(Text, primary_key=True)
    sku: Mapped[int] = mapped_column(
        BigInteger,
        primary_key=True,
        autoincrement=False,
    )

    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    order_number: Mapped[str | None] = mapped_column(Text)
    order_source: Mapped[str | None] = mapped_column(Text)
    offer_id: Mapped[str | None] = mapped_column(Text)
    name: Mapped[str | None] = mapped_column(Text)
    quantity: Mapped[int] = mapped_column(BigInteger)
    status: Mapped[str | None] = mapped_column(Text)

    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        index=True,
    )
    planned_ship_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    actual_ship_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    tariff_calculation_amount: Mapped[Decimal | None] = mapped_column(Numeric)
    buyer_paid_amount: Mapped[Decimal | None] = mapped_column(Numeric)
    buyer_currency_code: Mapped[str | None] = mapped_column(Text)
    delivery_cost: Mapped[Decimal | None] = mapped_column(Numeric)

    cluster_from: Mapped[str | None] = mapped_column(Text)
    cluster_to: Mapped[str | None] = mapped_column(Text)
    warehouse_name: Mapped[str | None] = mapped_column(Text)
    delivery_region: Mapped[str | None] = mapped_column(Text)
    city: Mapped[str | None] = mapped_column(Text)
    delivery_type: Mapped[str | None] = mapped_column(Text)

    placement_object: Mapped[str | None] = mapped_column(Text)
    related_postings: Mapped[str | None] = mapped_column(Text)
    buyout: Mapped[str | None] = mapped_column(Text)
    volume_weight_kg: Mapped[Decimal | None] = mapped_column(Numeric)
    customer_segment: Mapped[str | None] = mapped_column(Text)
    legal_entity: Mapped[str | None] = mapped_column(Text)
    payment_type: Mapped[str | None] = mapped_column(Text)


class StockSnapshot(Base):
    __tablename__ = "stock_snapshot"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    sku: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    warehouse_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), primary_key=True
    )

    offer_id: Mapped[str | None] = mapped_column(Text)
    name: Mapped[str | None] = mapped_column(Text)
    warehouse_name: Mapped[str | None] = mapped_column(Text)
    cluster_id: Mapped[int | None] = mapped_column(BigInteger)
    cluster_name: Mapped[str | None] = mapped_column(Text)
    macrolocal_cluster_id: Mapped[int | None] = mapped_column(BigInteger)

    available_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    valid_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    waiting_docs_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    expiring_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    transit_defect_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    stock_defect_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    excess_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    other_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    stock_not_being_sold: Mapped[int | None] = mapped_column(BigInteger)

    requested_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    transit_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    inbound_replenishment: Mapped[int | None] = mapped_column(BigInteger)

    return_from_customer_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    return_to_seller_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    waiting_docs_to_export_stock_count: Mapped[int | None] = mapped_column(BigInteger)
    outbound_pending_delivery: Mapped[int | None] = mapped_column(BigInteger)
    outbound_returns_picking: Mapped[int | None] = mapped_column(BigInteger)
    outbound_returns_ready_to_ship: Mapped[int | None] = mapped_column(BigInteger)
    outbound_returns_return_to_seller: Mapped[int | None] = mapped_column(BigInteger)

    ads: Mapped[Decimal | None] = mapped_column(Numeric)
    idc: Mapped[Decimal | None] = mapped_column(Numeric)
    turnover_grade: Mapped[str | None] = mapped_column(Text)
    days_without_sales: Mapped[int | None] = mapped_column(BigInteger)

    ads_cluster: Mapped[Decimal | None] = mapped_column(Numeric)
    idc_cluster: Mapped[Decimal | None] = mapped_column(Numeric)
    turnover_grade_cluster: Mapped[str | None] = mapped_column(Text)
    days_without_sales_cluster: Mapped[int | None] = mapped_column(BigInteger)

    item_tags: Mapped[list[str] | None] = mapped_column(ARRAY(Text))
    placement_zone: Mapped[list[str] | None] = mapped_column(ARRAY(Text))


class PlacementDaily(Base):
    __tablename__ = "placement_daily"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    sku: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    warehouse_name: Mapped[str] = mapped_column(Text, primary_key=True)
    date: Mapped[CalendarDate] = mapped_column(Date, primary_key=True)

    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    offer_id: Mapped[str | None] = mapped_column(Text)
    category: Mapped[str | None] = mapped_column(Text)
    descriptive_type: Mapped[str | None] = mapped_column(Text)
    product_tag: Mapped[str | None] = mapped_column(Text)

    quantity: Mapped[int | None] = mapped_column(BigInteger)
    volume_ml: Mapped[Decimal | None] = mapped_column(Numeric)

    paid_quantity: Mapped[int | None] = mapped_column(BigInteger)
    paid_volume_ml: Mapped[Decimal | None] = mapped_column(Numeric)
    placement_cost: Mapped[Decimal | None] = mapped_column(Numeric)


class SupplyOrder(Base):
    __tablename__ = "supply_orders"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    order_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)

    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    order_number: Mapped[str | None] = mapped_column(Text)
    created_date: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    state: Mapped[str | None] = mapped_column(Text)
    state_updated_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    order_tags: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    dropoff_warehouse: Mapped[dict[str, Any] | None] = mapped_column(JSONB)

    timeslot_from: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    timeslot_to: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    timeslot_timezone_info: Mapped[dict[str, Any] | None] = mapped_column(JSONB)

    supplies: Mapped[list[dict[str, Any]]] = mapped_column(JSONB)


class SupplyItem(Base):
    __tablename__ = "supply_items"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    bundle_id: Mapped[str] = mapped_column(Text, primary_key=True)
    sku: Mapped[int] = mapped_column(BigInteger, primary_key=True)

    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    product_id: Mapped[int | None] = mapped_column(BigInteger)
    offer_id: Mapped[str | None] = mapped_column(Text)
    name: Mapped[str | None] = mapped_column(Text)
    barcode: Mapped[str | None] = mapped_column(Text)

    quantity: Mapped[int | None] = mapped_column(BigInteger)
    quant: Mapped[int | None] = mapped_column(BigInteger)
    volume_in_litres: Mapped[Decimal | None] = mapped_column(Numeric)
    total_volume_in_litres: Mapped[Decimal | None] = mapped_column(Numeric)


class ClusterDirectory(Base):
    __tablename__ = "cluster_directory"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "source"}

    cluster_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    cluster_type: Mapped[str] = mapped_column(Text, primary_key=True)

    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    cluster_name: Mapped[str] = mapped_column(Text)
    macrolocal_cluster_id: Mapped[int | None] = mapped_column(BigInteger)

    logistic_clusters: Mapped[list[dict[str, Any]]] = mapped_column(JSONB)
