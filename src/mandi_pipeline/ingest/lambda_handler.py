from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any

import boto3

from config.settings import get_settings, state_to_slug
from mandi_pipeline.ingest.agmarknet_client import AgmarknetClient
from mandi_pipeline.ingest.synthetic_generator import generate_messy_mandi_dataset
from mandi_pipeline.storage import DataStore

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def _publish_sns_alert(topic_arn: str, subject: str, message: str, region: str) -> None:
    if not topic_arn:
        logger.warning("SNS_ALERT_TOPIC_ARN not set. Alert logged only: %s | %s", subject, message)
        return
    sns = boto3.client("sns", region_name=region)
    sns.publish(TopicArn=topic_arn, Subject=subject[:100], Message=message)


def _date_range(start_str: str, end_str: str) -> list[str]:
    start = date.fromisoformat(start_str)
    end = date.fromisoformat(end_str)
    return [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]


def lambda_handler(event: dict[str, Any] | None, context: Any = None) -> dict[str, Any]:
    """AWS Lambda entrypoint for daily Agmarknet ingestion + backfill date ranges.

    Example event payloads:
      Daily scheduled (EventBridge): {}
      Single backfill date: {"state": "Uttar Pradesh", "start_date": "2026-12-20", "end_date": "2026-12-20"}
      Range backfill:       {"state": "Uttar Pradesh", "start_date": "2026-12-01", "end_date": "2026-12-10"}
      Offline test mode:    {"mode": "synthetic", "start_date": "2026-12-25", "end_date": "2026-12-28"}
    """
    event = event or {}
    settings = get_settings()
    store = DataStore(settings)

    state = event.get("state") or settings.default_state
    mode = event.get("mode") or os.getenv("INGEST_MODE", "live")
    today_ist = (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).date().isoformat()
    start_date = event.get("start_date") or today_ist
    end_date = event.get("end_date") or start_date
    dates = _date_range(start_date, end_date)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    results: list[dict[str, Any]] = []
    errors: list[str] = []

    try:
        if mode == "synthetic":
            raw_by_date, _ = generate_messy_mandi_dataset(
                state=state,
                start_date=start_date,
                end_date=end_date,
            )
            for dt in dates:
                recs = raw_by_date.get(dt, [])
                uri = store.write_raw_batch(state, dt, recs, source="agmarknet", batch_id=run_id)
                results.append({"date": dt, "records": len(recs), "uri": uri})
        else:
            client = AgmarknetClient(settings)
            for dt in dates:
                recs = client.fetch_daily_prices(state=state, arrival_date=dt)
                if not recs:
                    msg = f"Zero records returned for state={state}, date={dt} (data may be late)."
                    logger.warning(msg)
                    errors.append(msg)
                    continue
                uri = store.write_raw_batch(state, dt, recs, source="agmarknet", batch_id=run_id)
                results.append({"date": dt, "records": len(recs), "uri": uri})

        summary = {
            "status": "ok" if not errors else "partial",
            "run_id": run_id,
            "state": state,
            "state_slug": state_to_slug(state),
            "dates_requested": dates,
            "files_written": len(results),
            "total_records": sum(r["records"] for r in results),
            "warnings": errors,
            "results": results,
        }
        if errors:
            _publish_sns_alert(
                settings.sns_alert_topic_arn,
                f"[Mandi Pipeline] Late/empty data for {state}",
                "\n".join(errors),
                settings.aws_region,
            )
        return summary

    except Exception as exc:
        logger.exception("Lambda ingest failed")
        _publish_sns_alert(
            settings.sns_alert_topic_arn,
            f"[Mandi Pipeline] FAILED ingest for {state}",
            f"Run ID: {run_id}\nDates: {start_date}..{end_date}\nError: {exc}",
            settings.aws_region,
        )
        raise
