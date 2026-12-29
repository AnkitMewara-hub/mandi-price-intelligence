from __future__ import annotations

import json
import os
from functools import lru_cache
from pathlib import Path
from typing import Any

from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = PROJECT_ROOT / "config"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Storage mode: "local" or "aws"
    storage_mode: str = "local"
    data_dir: Path = PROJECT_ROOT / "data"

    # Default single state for low-cost local dev
    default_state: str = "Uttar Pradesh"

    # data.gov.in Agmarknet API
    data_gov_api_key: str = ""
    data_gov_resource_id: str = "9ef84268-d588-465a-a308-a864a43d0070"
    data_gov_base_url: str = "https://api.data.gov.in/resource"

    # Open-Meteo API
    open_meteo_archive_url: str = "https://archive-api.open-meteo.com/v1/archive"
    open_meteo_forecast_url: str = "https://api.open-meteo.com/v1/forecast"

    # AWS
    aws_region: str = "ap-south-1"
    s3_bucket: str = "mandi-price-intelligence-dev"
    sns_alert_topic_arn: str = ""

    # Data quality & monitoring thresholds
    freshness_sla_hours: int = 36
    max_quarantine_rate_pct: float = 25.0
    price_spike_threshold_pct: float = 15.0
    price_drop_threshold_pct: float = -15.0
    nearby_radius_km: float = 180.0
    min_better_price_diff_inr: float = 50.0
    outlier_ratio_high: float = 4.0
    outlier_ratio_low: float = 0.25

    # Webhook alerts
    alert_webhook_url: str = ""

    # API
    api_host: str = "127.0.0.1"
    api_port: int = 8000

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def curated_dir(self) -> Path:
        return self.data_dir / "curated"

    @property
    def quarantine_dir(self) -> Path:
        return self.data_dir / "quarantine"

    @property
    def metrics_dir(self) -> Path:
        return self.data_dir / "metrics"

    @property
    def weather_dir(self) -> Path:
        return self.data_dir / "weather"

    def ensure_dirs(self) -> None:
        for path in (
            self.raw_dir,
            self.curated_dir,
            self.quarantine_dir,
            self.metrics_dir,
            self.weather_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    settings = Settings()
    # Allow relative DATA_DIR in .env to resolve from project root
    if not settings.data_dir.is_absolute():
        settings.data_dir = (PROJECT_ROOT / settings.data_dir).resolve()
    return settings


@lru_cache(maxsize=1)
def load_commodity_aliases() -> dict[str, list[str]]:
    path = CONFIG_DIR / "commodity_aliases.json"
    return json.loads(path.read_text(encoding="utf-8"))


@lru_cache(maxsize=1)
def load_mandi_registry() -> list[dict[str, Any]]:
    path = CONFIG_DIR / "mandi_coords.json"
    return json.loads(path.read_text(encoding="utf-8"))["mandis"]


@lru_cache(maxsize=1)
def load_states_config() -> list[dict[str, Any]]:
    path = CONFIG_DIR / "states.json"
    return json.loads(path.read_text(encoding="utf-8"))["states"]


def state_to_slug(state_name: str) -> str:
    return (
        state_name.strip()
        .lower()
        .replace("&", "and")
        .replace("-", "_")
        .replace(" ", "_")
    )


def get_env_flag(name: str, default: bool = False) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip().lower() in {"1", "true", "yes", "y"}
