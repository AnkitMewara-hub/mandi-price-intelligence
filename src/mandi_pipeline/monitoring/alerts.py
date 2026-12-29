from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from typing import Any

import boto3
import pandas as pd
import requests

from config.settings import Settings, get_settings
from mandi_pipeline.storage import DataStore

logger = logging.getLogger(__name__)


def _dispatch_external(alert: dict[str, Any], cfg: Settings) -> None:
    if cfg.alert_webhook_url:
        try:
            requests.post(
                cfg.alert_webhook_url,
                json={"text": f"[{alert['severity']}] {alert['title']}: {alert['message']}", "alert": alert},
                timeout=8,
            )
        except Exception as exc:
            logger.warning("Webhook alert delivery failed: %s", exc)

    if cfg.sns_alert_topic_arn:
        try:
            sns = boto3.client("sns", region_name=cfg.aws_region)
            sns.publish(
                TopicArn=cfg.sns_alert_topic_arn,
                Subject=f"[Mandi Alert] {alert['title']}"[:100],
                Message=alert["message"],
            )
        except Exception as exc:
            logger.warning("SNS alert delivery failed: %s", exc)


def evaluate_and_emit_alerts(
    manifest: dict[str, Any],
    curated_df: pd.DataFrame,
    settings: Settings | None = None,
    store: DataStore | None = None,
) -> list[dict[str, Any]]:
    """Generate operational & price anomaly alerts from a pipeline run."""
    cfg = settings or get_settings()
    ds = store or DataStore(cfg)
    now_iso = datetime.now(timezone.utc).isoformat()
    alerts: list[dict[str, Any]] = []

    # 1. Quarantine rate spike alert
    q_rate = float(manifest.get("quarantine_rate_pct", 0.0))
    if q_rate > cfg.max_quarantine_rate_pct:
        alerts.append(
            {
                "id": f"dq-{manifest['run_id']}",
                "type": "DATA_QUALITY",
                "severity": "HIGH",
                "title": "High quarantine rate detected",
                "message": (
                    f"{q_rate:.1f}% of raw rows were quarantined "
                    f"(threshold: {cfg.max_quarantine_rate_pct:.1f}%)."
                ),
                "created_at": now_iso,
            }
        )

    # 2. Data freshness / late-data alert
    latest_str = manifest.get("date_range", {}).get("end")
    if latest_str:
        latest_dt = date.fromisoformat(latest_str)
        age_hours = (datetime.now(timezone.utc).date() - latest_dt).days * 24
        if age_hours > cfg.freshness_sla_hours:
            alerts.append(
                {
                    "id": f"freshness-{manifest['run_id']}",
                    "type": "FRESHNESS_SLA",
                    "severity": "MEDIUM",
                    "title": "Mandi data appears stale / late",
                    "message": (
                        f"Latest partition date is {latest_str} "
                        f"(~{age_hours}h old, SLA: {cfg.freshness_sla_hours}h)."
                    ),
                    "created_at": now_iso,
                }
            )

    # 3. Sudden crop price spike/drop alerts on the latest available date
    if not curated_df.empty and latest_str:
        latest_slice = curated_df.loc[
            (curated_df["arrival_date"] == latest_str)
            & (curated_df["price_signal"].isin(["SPIKE", "DROP"]))
        ].copy()
        if not latest_slice.empty:
            latest_slice["abs_pct"] = latest_slice["pct_vs_7d_avg"].abs()
            top_movers = latest_slice.sort_values("abs_pct", ascending=False).head(12)
            for row in top_movers.itertuples(index=False):
                direction = "jumped" if row.price_signal == "SPIKE" else "dropped"
                alerts.append(
                    {
                        "id": f"price-{row.state_slug}-{row.market_canonical}-{row.commodity_canonical}-{latest_str}",
                        "type": f"PRICE_{row.price_signal}",
                        "severity": "HIGH" if abs(row.pct_vs_7d_avg) >= 22.0 else "MEDIUM",
                        "title": f"{row.commodity_canonical} {row.price_signal} at {row.market_canonical}",
                        "message": (
                            f"{row.commodity_canonical} modal price {direction} to "
                            f"Rs {row.modal_price:,.0f}/qtl ({row.pct_vs_7d_avg:+.1f}% vs 7d avg "
                            f"Rs {row.rolling_7d_avg:,.0f})."
                        ),
                        "market": row.market_canonical,
                        "commodity": row.commodity_canonical,
                        "arrival_date": latest_str,
                        "modal_price": float(row.modal_price),
                        "pct_vs_7d_avg": float(row.pct_vs_7d_avg),
                        "created_at": now_iso,
                    }
                )

    ds.write_json("metrics/alerts.json", alerts)

    for alert in alerts:
        if alert["type"] in {"DATA_QUALITY", "FRESHNESS_SLA"}:
            _dispatch_external(alert, cfg)

    return alerts
