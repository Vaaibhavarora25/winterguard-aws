"""AWS Lambda entrypoints matching infra/template.yaml handlers."""

from __future__ import annotations

import json
import pathlib

from .engine import IdempotencyConflictError, WinterGuardEngine
from .models import ShelterAllocateRequest, TelemetryIngest

STATIC_DIR = pathlib.Path(__file__).resolve().parent / "static"
_ENGINE = WinterGuardEngine()


def _response(status_code: int, body: object, content_type: str = "application/json") -> dict:
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": content_type,
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Headers": "Content-Type,Idempotency-Key",
            "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        },
        "body": body if isinstance(body, str) else json.dumps(body),
    }


def _ensure_seeded(engine: WinterGuardEngine) -> None:
    if not engine.store.list_shelters():
        engine.seed_default_shelters()


def ingest_handler(event: dict, _context: object = None, *, engine: WinterGuardEngine | None = None) -> dict:
    eng = engine or _ENGINE
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    idem_key = headers.get("idempotency-key") or event.get("requestContext", {}).get("requestId") or "lambda-default-key"
    try:
        payload = TelemetryIngest.model_validate_json(event.get("body") or "{}")
        rec = eng.ingest_telemetry(payload, idempotency_key=idem_key)
        return _response(200 if rec.replayed else 201, rec.model_dump())
    except IdempotencyConflictError as exc:
        return _response(409, {"error": str(exc)})
    except Exception as exc:
        return _response(400, {"error": str(exc)})


def allocate_handler(event: dict, _context: object = None, *, engine: WinterGuardEngine | None = None) -> dict:
    eng = engine or _ENGINE
    try:
        _ensure_seeded(eng)
        req = ShelterAllocateRequest.model_validate_json(event.get("body") or "{}")
        res = eng.allocate_shelter_beds(req)
        return _response(200 if res.allocated else 409, res.model_dump())
    except Exception as exc:
        return _response(400, {"error": str(exc)})


def escalator_handler(event: dict, _context: object = None, *, engine: WinterGuardEngine | None = None) -> dict:
    eng = engine or _ENGINE
    records = event.get("Records") or []
    sweep = eng.run_scheduled_sweep()
    return {"processed_sqs_records": len(records), "sweep": sweep}


def console_handler(event: dict, _context: object = None, *, engine: WinterGuardEngine | None = None) -> dict:
    """Serves the dark-mode Operations Console HTML and read/sweep APIs behind API Gateway."""
    eng = engine or _ENGINE
    method = (event.get("httpMethod") or "GET").upper()
    path = (event.get("path") or "/").rstrip("/") or "/"
    if path.startswith("/prod"):
        path = path[len("/prod") :] or "/"

    if method == "OPTIONS":
        return _response(204, "")
    if method == "GET" and path == "/":
        html_doc = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
        return _response(200, html_doc, content_type="text/html; charset=utf-8")
    if method == "GET" and path == "/health":
        return _response(200, {"status": "ok", "service": "winterguard-aws", "mode": getattr(eng.store, "mode", "local")})

    _ensure_seeded(eng)
    if method == "GET" and path == "/api/shelters":
        return _response(200, [s.model_dump() for s in eng.store.list_shelters()])
    if method == "GET" and path == "/api/incidents":
        return _response(200, [i.model_dump() for i in eng.store.list_incidents(limit=50)])
    if method == "GET" and path == "/api/events":
        return _response(200, [e.model_dump() for e in eng.store.list_events(limit=60)])
    if method == "GET" and path == "/api/metrics":
        incidents = eng.store.list_incidents(limit=200)
        shelters = eng.store.list_shelters()
        return _response(
            200,
            {
                "mode": getattr(eng.store, "mode", "local"),
                "total_incidents": len(incidents),
                "dispatched_alerts": sum(1 for i in incidents if i.status == "DISPATCHED"),
                "dlq_incidents": sum(1 for i in incidents if i.status == "DLQ"),
                "total_beds": sum(s.total_beds for s in shelters),
                "available_beds": sum(s.available_beds for s in shelters),
                "sqs_dlq_messages": len(eng.store.list_sqs("dlq")),
                "events_recorded": len(eng.store.list_events(limit=200)),
            },
        )
    if method == "POST" and path == "/api/sweep":
        return _response(200, eng.run_scheduled_sweep())
    if method == "POST" and path == "/api/telemetry":
        return ingest_handler(event, _context, engine=eng)
    if method == "POST" and path == "/api/shelters/allocate":
        return allocate_handler(event, _context, engine=eng)
    return _response(404, {"error": f"Route not found: {method} {path}"})
