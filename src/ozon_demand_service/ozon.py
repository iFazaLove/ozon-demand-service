from datetime import UTC, date, datetime
from itertools import batched
from time import monotonic, sleep
from typing import Any, Self

import httpx

SUPPLY_ORDER_STATES = (
    "DATA_FILLING",
    "READY_TO_SUPPLY",
    "ACCEPTED_AT_SUPPLY_WAREHOUSE",
    "IN_TRANSIT",
    "ACCEPTANCE_AT_STORAGE_WAREHOUSE",
    "REPORTS_CONFIRMATION_AWAITING",
    "REPORT_REJECTED",
    "COMPLETED",
    "REJECTED_AT_SUPPLY_WAREHOUSE",
    "CANCELLED",
)

READ_INTERVALS = {
    "/v1/analytics/stocks": 1.5,
    "/v1/supply-order/bundle": 1.5,
}


class OzonClient:
    def __init__(self, client_id: str, api_key: str, timeout: float = 30.0) -> None:
        self._client = httpx.Client(
            base_url="https://api-seller.ozon.ru",
            headers={
                "Client-Id": client_id,
                "Api-key": api_key,
            },
            timeout=timeout,
        )
        self._next_request_at: dict[str, float] = {}

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self._client.close()

    def _post(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:

        response = self._client.post(
            path,
            json=payload,
            timeout=(self._client.timeout if timeout is None else timeout),
        )

        response.raise_for_status()

        return response.json()

    def _post_read(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:

        interval = READ_INTERVALS.get(path, 0.0)

        for attempt in range(5):
            wait = self._next_request_at.get(path, 0.0) - monotonic()

            if wait > 0:
                sleep(wait)

            self._next_request_at[path] = monotonic() + interval

            delay = 2 ** (attempt + 1)

            try:
                return self._post(path, payload, timeout=timeout)

            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code

                if status != 429 and not 500 <= status < 600:
                    raise

                if attempt == 4:
                    raise

                if status == 429:
                    delay = max(delay, 5 * 2**attempt)

                retry_after = exc.response.headers.get("Retry-After")

                if retry_after:
                    try:
                        delay = max(delay, float(retry_after))
                    except ValueError:
                        pass

            except (
                httpx.NetworkError,
                httpx.TimeoutException,
                httpx.RemoteProtocolError,
            ):
                if attempt == 4:
                    raise

            self._next_request_at[path] = max(
                self._next_request_at[path],
                monotonic() + delay,
            )

    def list_product_ids(self, visibility: str) -> list[int]:
        product_ids: set[int] = set()
        last_id = ""
        seen_cursors: set[str] = set()

        while True:
            result = self._post_read(
                "/v3/product/list",
                {
                    "filter": {"visibility": visibility},
                    "last_id": last_id,
                    "limit": 1000,
                },
            )["result"]

            items = result["items"]

            product_ids.update(int(item["product_id"]) for item in items)

            if len(product_ids) == result["total_items"]:
                return sorted(product_ids)

            next_id = result["last_id"]

            if not items or not next_id or next_id in seen_cursors:
                raise RuntimeError("Incomplete product list")

            seen_cursors.add(next_id)
            last_id = next_id

    def get_product_info(
        self,
        product_ids: list[int],
    ) -> list[dict[str, Any]]:

        products = []

        for batch in batched(dict.fromkeys(product_ids), 1000):
            response = self._post_read(
                "/v3/product/info/list",
                {
                    "product_id": [str(product_id) for product_id in batch],
                },
            )

            items = response["items"]

            received_ids = {int(item["id"]) for item in items}

            if received_ids != set(batch) or len(items) != len(batch):
                raise RuntimeError("Incomplete product info batch")

            products.extend(items)

        return products

    def get_product_attributes(
        self,
        visibility: str,
    ) -> list[dict[str, Any]]:
        products = []
        last_id = ""
        seen_cursors: set[str] = set()

        while True:
            response = self._post_read(
                "/v4/product/info/attributes",
                {
                    "filter": {"visibility": visibility},
                    "last_id": last_id,
                    "limit": 1000,
                },
            )

            items = response["result"]
            products.extend(items)

            total = response.get("total_items", response.get("total"))

            if total is not None and len(products) == int(total):
                return products

            next_id = response.get("last_id")

            if not items or not next_id:
                if total is not None and len(products) != int(total):
                    raise RuntimeError("Incomplete product attributes")
                return products

            if next_id in seen_cursors:
                raise RuntimeError("Repeated attributes cursor")

            seen_cursors.add(next_id)
            last_id = next_id

    def get_fbo_postings(
        self,
        since: datetime,
        to: datetime,
    ) -> list[dict[str, Any]]:
        if since.utcoffset() is None or to.utcoffset() is None:
            raise ValueError("Datetime must be timezone-aware")

        if since >= to:
            raise ValueError("since must be earlier than to")

        postings = []
        cursor = ""
        seen_cursors: set[str] = set()

        while True:
            response = self._post_read(
                "/v3/posting/fbo/list",
                {
                    "cursor": cursor,
                    "filter": {
                        "since": since.astimezone(UTC).isoformat(),
                        "to": to.astimezone(UTC).isoformat(),
                    },
                    "limit": 100,
                    "sort_dir": "ASC",
                    "with": {
                        "analytics_data": True,
                        "financial_data": True,
                    },
                },
            )

            postings.extend(response["postings"])

            if not response["has_next"]:
                return postings

            next_cursor = response["cursor"]

            if not next_cursor or next_cursor in seen_cursors:
                raise RuntimeError("Invalid FBO postings cursor")

            seen_cursors.add(next_cursor)
            cursor = next_cursor

    def create_postings_report(self, since: datetime, to: datetime) -> str:
        if since.utcoffset() is None or to.utcoffset() is None:
            raise ValueError("Datetime must be timezone-aware")

        if since >= to:
            raise ValueError("since must be earlier than to")

        response = self._post(
            "/v1/report/postings/create",
            {
                "filter": {
                    "processed_at_from": since.astimezone(UTC).isoformat(),
                    "processed_at_to": to.astimezone(UTC).isoformat(),
                    "delivery_schema": ["fbo"],
                },
                "with": {
                    "analytics_data": True,
                },
                "language": "RU",
            },
        )

        return response["result"]["code"]

    def download_report(
        self,
        code: str,
        timeout: float = 600.0,
        poll_interval: float = 10.0,
    ) -> bytes:
        deadline = monotonic() + timeout

        while monotonic() < deadline:
            result = self._post_read(
                "/v1/report/info",
                {"code": code},
            )["result"]

            status = result["status"]

            if status == "success":
                response = httpx.get(
                    result["file"],
                    timeout=120.0,
                    follow_redirects=True,
                )
                response.raise_for_status()
                return response.content

            if status == "failed":
                raise RuntimeError(f"Report generation failed: {result.get('error')}")

            if status not in {"waiting", "processing"}:
                raise RuntimeError(f"Unknown report status: {status}")

            sleep(poll_interval)

        raise TimeoutError(f"Report is not ready: {code}")

    def get_stock_snapshot(
        self,
        skus: list[int],
    ) -> list[dict[str, Any]]:

        items = []

        for batch in batched(sorted(set(skus)), 100):
            response = self._post_read(
                "/v1/analytics/stocks",
                {
                    "skus": [str(sku) for sku in batch],
                },
            )

            items.extend(response["items"])

        return items

    def create_placement_report(
        self,
        date_from: date,
        date_to: date,
    ) -> str:

        if date_from > date_to:
            raise ValueError("Invalid date range")

        response = self._post(
            "/v1/report/placement/by-products/create",
            {
                "date_from": date_from.isoformat(),
                "date_to": date_to.isoformat(),
            },
        )

        return response["code"]

    def list_supply_order_ids(
        self,
        states: tuple[str, ...] = SUPPLY_ORDER_STATES,
        *,
        date_from: date | None = None,
        date_to: date | None = None,
        page_size: int = 20,
        max_pages: int | None = None,
    ) -> list[int]:
        order_ids = []
        last_id = ""
        seen_cursors = set()
        pages = 0

        filters: dict[str, Any] = {"states": list(states)}

        if date_from and date_to and date_from > date_to:
            raise ValueError("Invalid date range")

        if date_from or date_to:
            period = {"timeslot_filter_type": "BY_LOCAL_TIME"}

            if date_from:
                period["from"] = f"{date_from.isoformat()}T00:00:00Z"

            if date_to:
                period["to"] = f"{date_to.isoformat()}T23:59:59Z"

            filters["timeslot_from_range"] = period

        while True:
            response = self._post_read(
                "/v3/supply-order/list",
                {
                    "filter": filters,
                    "last_id": last_id,
                    "limit": page_size,
                    "sort_by": "ORDER_CREATION",
                    "sort_dir": "DESC",
                },
            )

            batch = response["order_ids"]

            if not batch:
                break

            order_ids.extend(int(order_id) for order_id in batch)
            pages += 1

            last_id = response.get("last_id")

            if not last_id:
                break

            if max_pages is not None and pages >= max_pages:
                raise RuntimeError("Supply order page limit exceeded")

            if last_id in seen_cursors:
                raise RuntimeError("Repeated supply order cursor")

            seen_cursors.add(last_id)

        return list(dict.fromkeys(order_ids))

    def get_supply_orders(
        self,
        order_ids: list[int],
    ) -> list[dict[str, Any]]:

        orders = []

        for batch in batched(dict.fromkeys(order_ids), 20):
            response = self._post_read(
                "/v3/supply-order/get",
                {
                    "order_ids": [str(order_id) for order_id in batch],
                },
            )

            items = response["orders"]

            received_ids = {int(item["order_id"]) for item in items}

            if received_ids != set(batch) or len(items) != len(batch):
                raise RuntimeError("Incomplete supply order batch")

            orders.extend(items)

        return orders

    def get_supply_bundle(
        self,
        bundle_id: str,
    ) -> list[dict[str, Any]]:

        items = []
        last_id = ""
        seen_cursors = set()

        while True:
            response = self._post_read(
                "/v1/supply-order/bundle",
                {
                    "bundle_ids": [bundle_id],
                    "limit": 100,
                    "last_id": last_id,
                    "sort_field": "SKU",
                    "is_asc": True,
                },
            )

            items.extend(response["items"])

            if not response["has_next"]:
                break

            last_id = response["last_id"]

            if not last_id or last_id in seen_cursors:
                raise RuntimeError("Invalid supply bundle cursor")

            seen_cursors.add(last_id)

        total_count = response.get("total_count")

        if total_count is not None and len(items) != int(total_count):
            raise RuntimeError(f"Incomplete supply bundle: {bundle_id}")

        return items

    def get_clusters(self) -> list[dict[str, Any]]:
        clusters = []

        for cluster_type in (
            "CLUSTER_TYPE_OZON",
            "CLUSTER_TYPE_CIS",
        ):
            response = self._post_read(
                "/v1/cluster/list",
                {"cluster_type": cluster_type},
            )

            clusters.extend(response["clusters"])

        return clusters
