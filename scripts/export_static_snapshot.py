from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from mandi_pipeline.query.analytics import MandiAnalytics

OUT_DIR = ROOT / "dashboard" / "data"


def _write_json(filename: str, payload: Any) -> None:
    path = OUT_DIR / filename
    path.write_text(json.dumps(payload, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
    size_kb = path.stat().st_size / 1024
    print(f"  [EXPORT] {path.relative_to(ROOT)} ({size_kb:.1f} KB)")


def main() -> None:
    """Export precomputed JSON snapshots so the dashboard deploys cleanly on Vercel."""
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    analytics = MandiAnalytics()

    filters = analytics.get_filters()
    overview = analytics.get_overview()
    quarantine = analytics.get_quarantine_summary(limit=30)
    health = analytics.get_pipeline_health()

    # Export full 90-day trend series keyed by commodity + ("__ALL__" + each mandi)
    trends_map: dict[str, Any] = {}
    for commodity in filters.get("commodities", []):
        trends_map[f"{commodity}|"] = analytics.get_price_trends(
            commodity=commodity,
            market=None,
            days=90,
        )
        for market in filters.get("markets", []):
            trends_map[f"{commodity}|{market}"] = analytics.get_price_trends(
                commodity=commodity,
                market=market,
                days=90,
            )

    alerts = analytics.get_price_alerts(days=30, limit=150)
    nearby = analytics.get_nearby_opportunities(limit=200)

    _write_json("filters.json", filters)
    _write_json("overview.json", overview)
    _write_json("trends.json", trends_map)
    _write_json("alerts.json", {"count": len(alerts), "alerts": alerts})
    _write_json("nearby.json", nearby)
    _write_json("quarantine.json", quarantine)
    _write_json("health.json", health)

    print(f"[DONE] Static Vercel snapshot exported to {OUT_DIR}")


if __name__ == "__main__":
    main()
