from __future__ import annotations

from typing import Any

from pydantic import BaseModel


class FiltersResponse(BaseModel):
    states: list[str]
    markets: list[str]
    commodities: list[str]
    min_date: str | None
    max_date: str | None


class TriggerPipelineRequest(BaseModel):
    state: str | None = None
    start_date: str | None = None
    end_date: str | None = None
    backfill_mode: bool = False


class GenericDictResponse(BaseModel):
    data: dict[str, Any]
