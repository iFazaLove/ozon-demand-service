from datetime import UTC, datetime
from itertools import batched
from typing import Any, Self

import httpx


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

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self._client.close()

    def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        response = self._client.post(path, json=payload)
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
            raise ValueError("since must be earlier than until")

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
