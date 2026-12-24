from datetime import UTC, date, datetime
from itertools import batched
from time import monotonic, sleep
from typing import Any, Self

import httpx

ANALYTICS_DAILY_METRICS = (
    "ordered_units",
    "revenue",
    "hits_view",
    "hits_tocart",
    "session_view",
    "delivered_units",
    "cancellations",
    "returns",
)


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
        self._analytics_next_request_at = 0.0

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self._client.close()

    def _post(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        timeout: float = 30.0,
    ) -> dict[str, Any]:
        response = self._client.post(
            path,
            json=payload,
            timeout=timeout,
        )
        response.raise_for_status()
        return response.json()

    def list_product_ids(self, visibility: str) -> list[int]:
        product_ids: set[int] = set()
        last_id = ""
        seen_cursors: set[str] = set()

        while True:
            result = self._post(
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

    def get_product_info(self, product_ids: list[int]) -> list[dict[str, Any]]:
        products = []

        for batch in batched(product_ids, 1000):
            result = self._post(
                "/v3/product/info/list",
                {
                    "product_id": [str(id_) for id_ in batch],
                },
            )

            products.extend(result["items"])

        return products

    def get_product_attributes(
        self,
        visibility: str,
    ) -> list[dict[str, Any]]:
        products = []
        last_id = ""
        seen_cursors: set[str] = set()

        while True:
            response = self._post(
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
            response = self._post(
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
            result = self._post(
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

    def get_analytics_daily(
        self,
        date_from: date,
        date_to: date,
        max_pages: int = 10,
    ) -> list[dict[str, Any]]:
        if date_from > date_to:
            raise ValueError("Invalid date range")

        limit = 1000
        rows = []

        for page_number in range(max_pages):
            wait = self._analytics_next_request_at - monotonic()

            if wait > 0:
                sleep(wait)

            self._analytics_next_request_at = monotonic() + 61.0

            response = self._post(
                "/v1/analytics/data",
                {
                    "date_from": date_from.isoformat(),
                    "date_to": date_to.isoformat(),
                    "dimension": ["sku", "day"],
                    "metrics": list(ANALYTICS_DAILY_METRICS),
                    "filters": [],
                    "sort": [{"key": "ordered_units", "order": "DESC"}],
                    "limit": limit,
                    "offset": page_number * limit,
                },
                timeout=60.0,
            )

            items = response["result"]["data"]
            rows.extend(items)

            if len(items) < limit:
                return rows

        raise RuntimeError("Analytics page limit exceeded. Reduce the date range.")

    def get_stock_snapshot(
        self,
        skus: list[int],
    ) -> list[dict[str, Any]]:

        skus = sorted(set(skus))
        items = []

        for i, batch in enumerate(batched(skus, 100)):
            if i:
                sleep(1.5)

            payload = {
                "skus": [str(sku) for sku in batch],
            }

            for attempt in range(5):
                try:
                    response = self._post(
                        "/v1/analytics/stocks",
                        payload,
                    )
                    break

                except httpx.HTTPStatusError as exc:
                    status = exc.response.status_code

                    if status != 429 and not 500 <= status < 600:
                        raise

                    if attempt == 4:
                        raise

                    retry_after = float(exc.response.headers.get("Retry-After", "0"))

                    sleep(max(retry_after, 2 ** (attempt + 1)))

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
