from __future__ import annotations

import math
import random
from datetime import date, timedelta
from typing import Any

import pandas as pd

from config.settings import load_commodity_aliases, load_mandi_registry

# Baseline modal price in INR/quintal for realistic Indian mandi prices
BASE_PRICES_INR: dict[str, float] = {
    "Wheat": 2380.0,
    "Potato": 1450.0,
    "Onion": 2250.0,
    "Tomato": 1850.0,
    "Paddy": 2280.0,
    "Mustard": 5650.0,
    "Arhar Dal": 9650.0,
    "Chana": 5900.0,
}

# Realistic mandi-level price multiplier (so nearby mandis differ meaningfully)
MANDI_PRICE_BIAS: dict[str, float] = {
    "Lucknow Mandi": 1.00,
    "Kanpur Mandi": 1.045,
    "Unnao Mandi": 0.965,
    "Barabanki Mandi": 1.032,
    "Sitapur Mandi": 0.955,
    "Agra Mandi": 0.985,
    "Varanasi Mandi": 1.04,
    "Prayagraj Mandi": 1.015,
    "Meerut Mandi": 1.028,
    "Bareilly Mandi": 0.975,
    "Nashik Mandi": 0.96,
    "Pune Mandi": 1.06,
    "Ludhiana Mandi": 1.02,
    "Amritsar Mandi": 0.99,
}

DATE_FORMAT_VARIANTS = ["%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"]


def _generate_date_list(start_date: str, end_date: str) -> list[date]:
    s = date.fromisoformat(start_date)
    e = date.fromisoformat(end_date)
    days = (e - s).days
    return [s + timedelta(days=i) for i in range(days + 1)]


def generate_messy_mandi_dataset(
    state: str = "Uttar Pradesh",
    start_date: str = "2026-10-01",
    end_date: str = "2026-12-28",
    seed: int = 42,
) -> tuple[dict[str, list[dict[str, Any]]], pd.DataFrame]:
    """Generate realistic raw Agmarknet-like records with intentional data quality bugs.

    Returns:
      - dict mapping ISO arrival_date -> list of raw JSON records
      - weather DataFrame matching Open-Meteo schema
    """
    rng = random.Random(seed)
    alias_map = load_commodity_aliases()
    mandis = [m for m in load_mandi_registry() if m["state"].lower() == state.lower()]
    if not mandis:
        raise ValueError(f"No mandis configured for state '{state}'")

    dates = _generate_date_list(start_date, end_date)
    raw_by_date: dict[str, list[dict[str, Any]]] = {}
    weather_rows: list[dict[str, Any]] = []

    # Create a few deliberate multi-day shock events (rain/supply crunch) for alerts
    total_days = len(dates)
    shock_events = {
        ("Onion", max(0, total_days - 5)): 1.24,      # Sudden onion spike near latest date
        ("Onion", max(0, total_days - 4)): 1.28,
        ("Onion", max(0, total_days - 3)): 1.22,
        ("Tomato", max(0, total_days - 4)): 1.32,     # Tomato surge
        ("Tomato", max(0, total_days - 3)): 1.35,
        ("Potato", max(0, total_days - 3)): 0.76,     # Sudden potato crash (bumper arrival)
        ("Potato", max(0, total_days - 2)): 0.74,
        ("Potato", max(0, total_days - 1)): 0.75,
        ("Wheat", max(0, total_days - 2)): 1.18,      # Wheat jump
        ("Wheat", max(0, total_days - 1)): 1.19,
        ("Mustard", max(0, total_days - 1)): 0.80,    # Mustard drop
    }

    # Pre-generate daily weather per mandi (used to slightly correlate perishable prices)
    weather_lookup: dict[tuple[str, str], dict[str, Any]] = {}
    for day_idx, dt in enumerate(dates):
        iso = dt.isoformat()
        # Seasonal cooling across Oct -> Dec in North India
        seasonal_base = 31.0 - (day_idx / max(total_days, 1)) * 10.0
        heavy_rain_day = day_idx in {max(0, total_days - 5), max(0, total_days - 18), max(0, total_days - 35)}

        for mandi in mandis:
            temp_max = round(seasonal_base + rng.uniform(-2.0, 2.5), 1)
            temp_min = round(temp_max - rng.uniform(9.5, 13.5), 1)
            rainfall = (
                round(rng.uniform(18.0, 52.0), 1)
                if heavy_rain_day and rng.random() < 0.75
                else (round(rng.uniform(0.5, 6.0), 1) if rng.random() < 0.14 else 0.0)
            )
            humidity = round(min(96.0, max(32.0, 52.0 + rainfall * 0.9 + rng.uniform(-8.0, 10.0))), 1)
            row = {
                "state": state,
                "market_canonical": mandi["canonical_name"],
                "arrival_date": iso,
                "temp_max_c": temp_max,
                "temp_min_c": temp_min,
                "rainfall_mm": rainfall,
                "humidity_pct": humidity,
                "weather_source": "synthetic-open-meteo",
            }
            weather_rows.append(row)
            weather_lookup[(mandi["canonical_name"], iso)] = row

    # Track running state for smooth time-series walks
    running_price: dict[tuple[str, str], float] = {}
    for mandi in mandis:
        bias = MANDI_PRICE_BIAS.get(mandi["canonical_name"], 1.0)
        for crop, base in BASE_PRICES_INR.items():
            running_price[(mandi["canonical_name"], crop)] = base * bias * rng.uniform(0.97, 1.03)

    for day_idx, dt in enumerate(dates):
        iso = dt.isoformat()
        day_records: list[dict[str, Any]] = []

        # Sunday mandi closures + occasional random missing mandi reports
        is_sunday = dt.weekday() == 6

        for mandi in mandis:
            m_name = mandi["canonical_name"]
            w = weather_lookup[(m_name, iso)]
            rain_effect = 1.0 + (0.04 if w["rainfall_mm"] > 15 else 0.0)

            for crop, base in BASE_PRICES_INR.items():
                # Simulate missing days (Sundays have ~45% reporting drop, weekdays ~4%)
                if is_sunday and rng.random() < 0.45:
                    continue
                if not is_sunday and rng.random() < 0.04:
                    continue

                prev = running_price[(m_name, crop)]
                bias = MANDI_PRICE_BIAS.get(m_name, 1.0)
                target = base * bias
                # Gentle mean reversion + daily random walk
                step = rng.uniform(-0.025, 0.025) + 0.08 * ((target - prev) / target)
                cur = prev * (1.0 + step)
                running_price[(m_name, crop)] = cur

                # Apply deliberate shock events on top without permanently distorting baseline
                shock = shock_events.get((crop, day_idx), 1.0)
                # Slightly vary shock by mandi so nearby price differences remain realistic
                if shock != 1.0:
                    if crop in {"Onion", "Tomato", "Potato", "Wheat", "Mustard"}:
                        mandi_shock = shock * rng.uniform(0.96, 1.05)
                    else:
                        mandi_shock = shock
                else:
                    mandi_shock = 1.0

                modal = round(cur * mandi_shock * (rain_effect if crop in {"Tomato", "Onion"} else 1.0), 0)
                spread = rng.uniform(0.05, 0.14)
                min_p = round(modal * (1.0 - spread), 0)
                max_p = round(modal * (1.0 + spread), 0)

                # Messy spelling variations (aliases, casing, whitespace)
                raw_crop = crop
                if rng.random() < 0.38:
                    raw_crop = rng.choice(alias_map[crop])
                    if rng.random() < 0.4:
                        raw_crop = raw_crop.upper()
                    elif rng.random() < 0.5:
                        raw_crop = f"  {raw_crop.title()}  "

                raw_market = m_name
                if rng.random() < 0.40:
                    raw_market = rng.choice(mandi["aliases"])
                    if rng.random() < 0.35:
                        raw_market = raw_market.upper()
                    elif rng.random() < 0.5:
                        raw_market = f" {raw_market} "

                # Messy date formatting
                fmt = DATE_FORMAT_VARIANTS[0] if rng.random() < 0.7 else rng.choice(DATE_FORMAT_VARIANTS)
                raw_date = dt.strftime(fmt)

                # State casing noise
                raw_state = state if rng.random() < 0.85 else f" {state.lower()} "

                record: dict[str, Any] = {
                    "state": raw_state,
                    "district": mandi["district"],
                    "market": raw_market,
                    "commodity": raw_crop,
                    "variety": rng.choice(["FAQ", "Other", "Local", "Desi", "Hybrid"]),
                    "grade": rng.choice(["FAQ", "Medium", "Large"]),
                    "arrival_date": raw_date,
                    "min_price": str(int(min_p)),
                    "max_price": str(int(max_p)),
                    "modal_price": str(int(modal)),
                    "arrivals_tonnes": round(rng.uniform(12.0, 240.0), 1),
                }

                # Inject realistic bad data records (~5.5% bad rate for quarantine showcase)
                r = rng.random()
                if r < 0.012:
                    # Zero modal price
                    record["modal_price"] = "0"
                elif r < 0.020:
                    # Negative price bug
                    record["min_price"] = str(-int(min_p))
                elif r < 0.032:
                    # 100x decimal-shift typo (e.g. Rs 2,400 entered as Rs 240,000)
                    record["modal_price"] = str(int(modal * 100))
                    record["max_price"] = str(int(max_p * 100))
                elif r < 0.041:
                    # Impossible range: min_price > max_price
                    record["min_price"] = str(int(max_p + 500))
                    record["max_price"] = str(int(min_p - 200))
                elif r < 0.047:
                    # Non-numeric / missing modal price
                    record["modal_price"] = rng.choice(["NR", "", "NA", None])
                elif r < 0.054:
                    # Abnormally low price (1/100th typo)
                    record["modal_price"] = str(max(1, int(modal / 100)))

                day_records.append(record)

                # Inject exact/near duplicates (~6% of rows) to prove idempotency & dedup
                if rng.random() < 0.06:
                    dup = dict(record)
                    # Sometimes duplicate arrives with slightly different casing/whitespace
                    if rng.random() < 0.5:
                        dup["market"] = dup["market"].upper()
                    day_records.append(dup)

        rng.shuffle(day_records)
        raw_by_date[iso] = day_records

    weather_df = pd.DataFrame(weather_rows)
    return raw_by_date, weather_df
