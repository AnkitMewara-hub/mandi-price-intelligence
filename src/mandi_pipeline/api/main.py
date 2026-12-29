from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from config.settings import PROJECT_ROOT, get_settings
from mandi_pipeline.api.schemas import FiltersResponse, TriggerPipelineRequest
from mandi_pipeline.query.analytics import MandiAnalytics
from mandi_pipeline.transform.pipeline import run_local_etl

DASHBOARD_DIR = PROJECT_ROOT / "dashboard"


def create_app() -> FastAPI:
    app = FastAPI(
        title="Mandi Price Intelligence API",
        description=(
            "Daily Indian mandi crop prices, sudden spike/drop alerts, "
            "nearby better-rate mandi finder, data quality quarantine & Athena cost analytics."
        ),
        version="1.0.0",
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    analytics = MandiAnalytics(get_settings())

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "query_engine": analytics.engine_name,
            "storage_mode": get_settings().storage_mode,
        }

    @app.get("/api/filters", response_model=FiltersResponse)
    def get_filters() -> dict[str, Any]:
        return analytics.get_filters()

    @app.get("/api/overview")
    def get_overview(state: str | None = Query(default=None)) -> dict[str, Any]:
        return analytics.get_overview(state=state)

    @app.get("/api/trends")
    def get_trends(
        commodity: str = Query(default="Onion"),
        market: str | None = Query(default=None),
        state: str | None = Query(default=None),
        days: int = Query(default=45, ge=7, le=180),
    ) -> dict[str, Any]:
        return analytics.get_price_trends(
            commodity=commodity,
            market=market or None,
            state=state or None,
            days=days,
        )

    @app.get("/api/alerts")
    def get_alerts(
        state: str | None = Query(default=None),
        signal: str | None = Query(default=None, description="SPIKE or DROP"),
        days: int = Query(default=7, ge=1, le=90),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict[str, Any]:
        rows = analytics.get_price_alerts(state=state, signal=signal, days=days, limit=limit)
        return {"count": len(rows), "alerts": rows}

    @app.get("/api/nearby")
    def get_nearby(
        state: str | None = Query(default=None),
        commodity: str | None = Query(default=None),
        market: str | None = Query(default=None),
        arrival_date: str | None = Query(default=None),
        limit: int = Query(default=40, ge=1, le=200),
    ) -> dict[str, Any]:
        return analytics.get_nearby_opportunities(
            state=state,
            commodity=commodity or None,
            market=market or None,
            arrival_date=arrival_date or None,
            limit=limit,
        )

    @app.get("/api/quarantine")
    def get_quarantine(limit: int = Query(default=30, ge=1, le=200)) -> dict[str, Any]:
        return analytics.get_quarantine_summary(limit=limit)

    @app.get("/api/pipeline/health")
    def get_pipeline_health() -> dict[str, Any]:
        return analytics.get_pipeline_health()

    @app.post("/api/pipeline/run")
    def trigger_pipeline(req: TriggerPipelineRequest) -> dict[str, Any]:
        try:
            manifest = run_local_etl(
                state=req.state,
                start_date=req.start_date,
                end_date=req.end_date,
                backfill_mode=req.backfill_mode,
            )
            return {"status": "ok", "manifest": manifest}
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    # Serve dashboard static assets cleanly
    if DASHBOARD_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(DASHBOARD_DIR)), name="static")

        @app.get("/")
        def serve_dashboard() -> FileResponse:
            return FileResponse(str(DASHBOARD_DIR / "index.html"))

    return app


app = create_app()
