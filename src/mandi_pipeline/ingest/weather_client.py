from __future__ import annotations

import logging
from typing import Any

import pandas as pd
import requests

from config.settings import Settings, get_settings, load_mandi_registry

logger = logging.getLogger(__name__)


class OpenMeteoClient:
    """Free Open-Meteo historical/daily weather client (no API key required)."""

    def __init__(self, settings: Settings | None = None, timeout: int = 20) -> None:
        self.settings = settings or get_settings()
        self.timeout = timeout
        self.session = requests.Session()

    def fetch_daily_weather(
        self,
        state: str,
        start_date: str,
        end_date: str,
    ) -> pd.DataFrame:
        mandis = [m for m in load_mandi_registry() if m["state"].lower() == state.lower()]
        rows: list[dict[str, Any]] = []

        for mandi in mandis:
            params = {
                "latitude": mandi["lat"],
                "longitude": mandi["lon"],
                "start_date": start_date,
                "end_date": end_date,
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,relative_humidity_2m_mean",
                "timezone": "Asia/Kolkata",
            }
            try:
                resp = self.session.get(
                    self.settings.open_meteo_archive_url,
                    params=params,
                    timeout=self.timeout,
                )
                resp.raise_for_status()
                daily = resp.json().get("daily", {})
                dates = daily.get("time", [])
                t_max = daily.get("temperature_2m_max", [])
                t_min = daily.get("temperature_2m_min", [])
                rain = daily.get("precipitation_sum", [])
                hum = daily.get("relative_humidity_2m_mean", [])
                for i, dt in enumerate(dates):
                    rows.append(
                        {
                            "state": state,
                            "market_canonical": mandi["canonical_name"],
                            "arrival_date": dt,
                            "temp_max_c": t_max[i] if i < len(t_max) else None,
                            "temp_min_c": t_min[i] if i < len(t_min) else None,
                            "rainfall_mm": rain[i] if i < len(rain) else 0.0,
                            "humidity_pct": hum[i] if i < len(hum) else None,
                            "weather_source": "open-meteo",
                        }
                    )
            except Exception as exc:
                logger.warning("Open-Meteo fetch failed for %s: %s", mandi["canonical_name"], exc)

        return pd.DataFrame(rows)
