"""FastAPI web server and operations console for WinterGuard AWS."""

from __future__ import annotations

import pathlib
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import HTMLResponse

from .aws_store import LiveAWSStore, LocalAWSStore, create_store
from .engine import IdempotencyConflictError, WinterGuardEngine
from .models import ShelterAllocateRequest, ShelterSeed, TelemetryIngest

STATIC_DIR = pathlib.Path(__file__).resolve().parent / "static"


def create_app(store: LocalAWSStore | LiveAWSStore | None = None) -> FastAPI:
    app = FastAPI(title="WinterGuard AWS", version="1.0.0")
    engine = WinterGuardEngine(store=store or create_store())
    if getattr(engine.store, "mode", "local") == "local" or not engine.store.list_shelters():
        engine.seed_default_shelters()
    app.state.engine = engine

    @app.get("/", response_class=HTMLResponse)
    def dashboard() -> str:
        return (STATIC_DIR / "index.html").read_text(encoding="utf-8")

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "service": "winterguard-aws", "mode": getattr(engine.store, "mode", "local")}

    @app.post("/api/telemetry")
    def ingest_telemetry(
        payload: TelemetryIngest,
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
        simulate_failure: bool = Query(default=False),
    ) -> dict:
        key = idempotency_key or f"auto-{payload.ward_id}-{payload.aqi}-{payload.temp_c}"
        try:
            rec = engine.ingest_telemetry(payload, idempotency_key=key, simulate_dispatch_failure=simulate_failure)
            return rec.model_dump()
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.get("/api/incidents")
    def list_incidents(limit: int = Query(default=50, ge=1, le=200)) -> list[dict]:
        return [r.model_dump() for r in engine.store.list_incidents(limit=limit)]

    @app.get("/api/shelters")
    def list_shelters() -> list[dict]:
        return [s.model_dump() for s in engine.store.list_shelters()]

    @app.post("/api/shelters/seed")
    def seed_shelter(seed: ShelterSeed) -> dict:
        return engine.store.upsert_shelter(seed).model_dump()

    @app.post("/api/shelters/allocate")
    def allocate_shelter(req: ShelterAllocateRequest) -> dict:
        res = engine.allocate_shelter_beds(req)
        if not res.allocated:
            raise HTTPException(status_code=409, detail=res.model_dump())
        return res.model_dump()

    @app.get("/api/events")
    def list_events(limit: int = Query(default=60, ge=1, le=200)) -> list[dict]:
        return [e.model_dump() for e in engine.store.list_events(limit=limit)]

    @app.post("/api/sweep")
    def trigger_sweep() -> dict:
        return engine.run_scheduled_sweep()

    @app.get("/api/metrics")
    def metrics() -> dict:
        incidents = engine.store.list_incidents(limit=200)
        shelters = engine.store.list_shelters()
        return {
            "mode": getattr(engine.store, "mode", "local"),
            "total_incidents": len(incidents),
            "dispatched_alerts": sum(1 for i in incidents if i.status == "DISPATCHED"),
            "dlq_incidents": sum(1 for i in incidents if i.status == "DLQ"),
            "total_beds": sum(s.total_beds for s in shelters),
            "available_beds": sum(s.available_beds for s in shelters),
            "sqs_dlq_messages": len(engine.store.list_sqs("dlq")),
            "events_recorded": len(engine.store.list_events(limit=200)),
        }

    return app


app = create_app()
