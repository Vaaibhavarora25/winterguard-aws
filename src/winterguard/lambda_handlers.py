"""AWS Lambda entrypoints matching infra/template.yaml handlers."""

from __future__ import annotations

import json

from .engine import IdempotencyConflictError, WinterGuardEngine
from .models import ShelterAllocateRequest, TelemetryIngest

_ENGINE = WinterGuardEngine()


def _response(status_code: int, body: dict) -> dict:
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"},
        "body": json.dumps(body),
    }


def ingest_handler(event: dict, _context: object = None) -> dict:
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    idem_key = headers.get("idempotency-key") or event.get("requestContext", {}).get("requestId") or "lambda-default-key"
    try:
        payload = TelemetryIngest.model_validate_json(event.get("body") or "{}")
        rec = _ENGINE.ingest_telemetry(payload, idempotency_key=idem_key)
        return _response(200 if rec.replayed else 201, rec.model_dump())
    except IdempotencyConflictError as exc:
        return _response(409, {"error": str(exc)})
    except Exception as exc:
        return _response(400, {"error": str(exc)})


def allocate_handler(event: dict, _context: object = None) -> dict:
    try:
        req = ShelterAllocateRequest.model_validate_json(event.get("body") or "{}")
        res = _ENGINE.allocate_shelter_beds(req)
        return _response(200 if res.allocated else 409, res.model_dump())
    except Exception as exc:
        return _response(400, {"error": str(exc)})


def escalator_handler(event: dict, _context: object = None) -> dict:
    records = event.get("Records") or []
    sweep = _ENGINE.run_scheduled_sweep()
    return {"processed_sqs_records": len(records), "sweep": sweep}
