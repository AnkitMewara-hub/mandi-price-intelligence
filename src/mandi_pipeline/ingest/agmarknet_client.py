from __future__ import annotations

import logging
import time
from typing import Any

import requests

from config.settings import Settings, get_settings

logger = logging.getLogger(__name__)


class AgmarknetClient:
    """Client for India's free data.gov.in daily mandi price API (Agmarknet).

    Docs: https://data.gov.in/resource/current-daily-price-various-commodities-various-markets-mandi
    """

    def __init__(self, settings: Settings | None = None, timeout: int = 20, max_retries: int = 3) -> None:
        self.settings = settings or get_settings()
        self.timeout = timeout
        self.max_retries = max_retries
        self.session = requests.Session()

    def _get_with_retry(self, url: str, params: dict[str, Any]) -> dict[str, Any]:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
                resp.raise_for_status()
                return resp.json()
            except Exception as exc:
                last_exc = exc
                wait = 2 ** (attempt - 1)
                logger.warning(
                    "Agmarknet API request failed (attempt %d/%d): %s. Retrying in %ds",
                    attempt,
                    self.max_retries,
                    exc,
                    wait,
                )
                if attempt < self.max_retries:
                    time.sleep(wait)
        raise RuntimeError(f"Agmarknet API failed after {self.max_retries} retries: {last_exc}") from last_exc

    def fetch_daily_prices(
        self,
        state: str,
        arrival_date: str | None = None,
        limit: int = 1000,
        max_records: int = 10000,
    ) -> list[dict[str, Any]]:
        """Fetch paginated mandi records for a state (and optional YYYY-MM-DD arrival date)."""
        if not self.settings.data_gov_api_key:
            raise ValueError(
                "DATA_GOV_API_KEY is not set. Get a free key at https://data.gov.in "
                "or run with --mode synthetic for offline development."
            )

        url = f"{self.settings.data_gov_base_url}/{self.settings.data_gov_resource_id}"
        all_records: list[dict[str, Any]] = []
        offset = 0

        # data.gov.in resource commonly expects DD/MM/YYYY for arrival_date filter
        formatted_date = None
        if arrival_date:
            parts = arrival_date.split("-")
            if len(parts) == 3:
                formatted_date = f"{parts[2]}/{parts[1]}/{parts[0]}"
            else:
                formatted_date = arrival_date

        while offset < max_records:
            params: dict[str, Any] = {
                "api-key": self.settings.data_gov_api_key,
                "format": "json",
                "limit": limit,
                "offset": offset,
                "filters[state]": state,
            }
            if formatted_date:
                params["filters[arrival_date]"] = formatted_date

            payload = self._get_with_retry(url, params)
            batch = payload.get("records", [])
            if not batch:
                break

            all_records.extend(batch)
            logger.info(
                "Fetched %d records for state=%s date=%s (total=%d)",
                len(batch),
                state,
                arrival_date or "latest",
                len(all_records),
            )
            if len(batch) < limit:
                break
            offset += limit

        return all_records
