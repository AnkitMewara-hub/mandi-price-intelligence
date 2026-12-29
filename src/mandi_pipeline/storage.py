from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import boto3
import pandas as pd

from config.settings import Settings, get_settings, state_to_slug

logger = logging.getLogger(__name__)


class DataStore:
    """Unified storage layer for local filesystem and Amazon S3.

    Layout mirrors AWS S3 lakehouse zones:
      - raw/agmarknet/state=<slug>/arrival_date=<YYYY-MM-DD>/raw_<batch>.json
      - weather/state=<slug>/weather_<start>_<end>.parquet
      - curated/mandi_prices/state=<slug>/arrival_date=<YYYY-MM-DD>/data.parquet
      - quarantine/mandi_prices/state=<slug>/arrival_date=<YYYY-MM-DD>/bad_records.parquet
      - metrics/<file>.json
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.mode = self.settings.storage_mode.lower()
        self._s3 = None
        if self.mode == "aws":
            self._s3 = boto3.client("s3", region_name=self.settings.aws_region)
        else:
            self.settings.ensure_dirs()

    def _s3_key(self, relative_path: str) -> str:
        return relative_path.lstrip("/").replace("\\", "/")

    def write_json(self, relative_path: str, payload: Any) -> str:
        encoded = json.dumps(payload, indent=2, ensure_ascii=False, default=str)
        if self.mode == "aws":
            key = self._s3_key(relative_path)
            self._s3.put_object(
                Bucket=self.settings.s3_bucket,
                Key=key,
                Body=encoded.encode("utf-8"),
                ContentType="application/json",
            )
            return f"s3://{self.settings.s3_bucket}/{key}"

        path = self.settings.data_dir / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(encoded, encoding="utf-8")
        return str(path)

    def read_json(self, relative_path: str) -> Any:
        if self.mode == "aws":
            key = self._s3_key(relative_path)
            obj = self._s3.get_object(Bucket=self.settings.s3_bucket, Key=key)
            return json.loads(obj["Body"].read().decode("utf-8"))

        path = self.settings.data_dir / relative_path
        return json.loads(path.read_text(encoding="utf-8"))

    def write_raw_batch(
        self,
        state: str,
        arrival_date: str,
        records: list[dict[str, Any]],
        source: str = "agmarknet",
        batch_id: str | None = None,
    ) -> str:
        slug = state_to_slug(state)
        suffix = batch_id or "latest"
        rel = f"raw/{source}/state={slug}/arrival_date={arrival_date}/batch_{suffix}.json"
        payload = {
            "source": source,
            "state": state,
            "arrival_date": arrival_date,
            "record_count": len(records),
            "records": records,
        }
        return self.write_json(rel, payload)

    def list_raw_files(
        self,
        state: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        source: str = "agmarknet",
    ) -> list[Path]:
        if self.mode == "aws":
            raise NotImplementedError("Use S3 prefix listing in AWS Glue/Lambda jobs.")

        base = self.settings.raw_dir / source
        if not base.exists():
            return []

        state_slug = state_to_slug(state) if state else None
        matched: list[Path] = []
        for path in sorted(base.rglob("*.json")):
            parts = {
                p.split("=", 1)[0]: p.split("=", 1)[1]
                for p in path.parts
                if "=" in p
            }
            if state_slug and parts.get("state") != state_slug:
                continue
            part_date = parts.get("arrival_date")
            if start_date and part_date and part_date < start_date:
                continue
            if end_date and part_date and part_date > end_date:
                continue
            matched.append(path)
        return matched

    def write_partition_parquet(
        self,
        zone: str,
        dataset: str,
        state_slug: str,
        arrival_date: str,
        df: pd.DataFrame,
        filename: str = "data.parquet",
    ) -> str:
        """Atomically overwrite a single (state, arrival_date) partition for idempotency."""
        rel = f"{zone}/{dataset}/state={state_slug}/arrival_date={arrival_date}/{filename}"
        if self.mode == "aws":
            import io

            buf = io.BytesIO()
            df.to_parquet(buf, index=False, engine="pyarrow", compression="snappy")
            key = self._s3_key(rel)
            self._s3.put_object(
                Bucket=self.settings.s3_bucket,
                Key=key,
                Body=buf.getvalue(),
                ContentType="application/octet-stream",
            )
            return f"s3://{self.settings.s3_bucket}/{key}"

        path = self.settings.data_dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        # Write temp file then replace so partial writes never corrupt a partition
        tmp_path = path.with_suffix(".parquet.tmp")
        df.to_parquet(tmp_path, index=False, engine="pyarrow", compression="snappy")
        tmp_path.replace(path)
        return str(path)

    def delete_partition(self, zone: str, dataset: str, state_slug: str, arrival_date: str) -> None:
        if self.mode == "aws":
            prefix = self._s3_key(f"{zone}/{dataset}/state={state_slug}/arrival_date={arrival_date}/")
            resp = self._s3.list_objects_v2(Bucket=self.settings.s3_bucket, Prefix=prefix)
            keys = [{"Key": obj["Key"]} for obj in resp.get("Contents", [])]
            if keys:
                self._s3.delete_objects(Bucket=self.settings.s3_bucket, Delete={"Objects": keys})
            return

        part_dir = self.settings.data_dir / zone / dataset / f"state={state_slug}" / f"arrival_date={arrival_date}"
        if part_dir.exists():
            for f in part_dir.glob("*.parquet"):
                f.unlink()
