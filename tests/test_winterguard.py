"""Comprehensive pytest suite for WinterGuard AWS."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import pathlib
import sys

from fastapi.testclient import TestClient
import pytest
import yaml

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))

from winterguard.api import create_app
from winterguard.aws_store import IdempotencyConflictError, LocalAWSStore
from winterguard.engine import (
    WinterGuardEngine,
    classify_cold_wave,
    classify_grap_stage,
    compute_risk_score,
)
from winterguard.lambda_handlers import allocate_handler, escalator_handler, ingest_handler
from winterguard.models import ColdWaveSeverity, GrapStage, ShelterAllocateRequest, ShelterSeed, TelemetryIngest


class _SamSafeLoader(yaml.SafeLoader):
    pass


for _tag in ("!Ref", "!GetAtt", "!Sub"):
    _SamSafeLoader.add_constructor(_tag, lambda loader, node: f"{node.tag}:{loader.construct_scalar(node)}")


def test_grap_thresholds():
    assert classify_grap_stage(180) == GrapStage.NORMAL
    assert classify_grap_stage(240) == GrapStage.STAGE_I
    assert classify_grap_stage(360) == GrapStage.STAGE_II
    assert classify_grap_stage(425) == GrapStage.STAGE_III
    assert classify_grap_stage(470) == GrapStage.STAGE_IV


def test_imd_cold_wave_thresholds():
    assert classify_cold_wave(7.5, -1.0) == ColdWaveSeverity.NONE
    assert classify_cold_wave(3.8, -2.0) == ColdWaveSeverity.COLD_WAVE
    assert classify_cold_wave(6.0, -4.6) == ColdWaveSeverity.COLD_WAVE
    assert classify_cold_wave(1.9, -3.0) == ColdWaveSeverity.SEVERE_COLD_WAVE
    assert classify_cold_wave(5.0, -6.7) == ColdWaveSeverity.SEVERE_COLD_WAVE


def test_risk_score_bounds_and_compounding():
    t = TelemetryIngest(
        ward_id="w-anand",
        ward_name="Anand Vihar",
        district="East Delhi",
        aqi=485,
        pm25=340.0,
        temp_c=1.6,
        temp_departure_c=-7.0,
        wind_kmh=2.0,
        vulnerable_count=2000,
        grid_load_pct=96.0,
    )
    score = compute_risk_score(t, GrapStage.STAGE_IV, ColdWaveSeverity.SEVERE_COLD_WAVE)
    assert 85.0 <= score <= 100.0


def test_idempotent_replay_and_conflict(tmp_path):
    store = LocalAWSStore(db_path=tmp_path / "wg.db", archive_dir=tmp_path / "s3")
    engine = WinterGuardEngine(store=store)
    t = TelemetryIngest(ward_id="w1", ward_name="Rohini", aqi=410, pm25=250.0, temp_c=3.2, temp_departure_c=-5.0)
    r1 = engine.ingest_telemetry(t, idempotency_key="req-001")
    r2 = engine.ingest_telemetry(t, idempotency_key="req-001")
    assert r1.replayed is False
    assert r2.replayed is True
    assert r1.incident_id == r2.incident_id
    assert len(store.list_incidents()) == 1

    different = t.model_copy(update={"aqi": 465})
    with pytest.raises(IdempotencyConflictError):
        engine.ingest_telemetry(different, idempotency_key="req-001")
    store.close()


def test_dlq_routing_on_dispatch_failure(tmp_path):
    store = LocalAWSStore(db_path=tmp_path / "dlq.db", archive_dir=tmp_path / "s3")
    engine = WinterGuardEngine(store=store)
    t = TelemetryIngest(ward_id="w2", ward_name="ISBT", aqi=460, pm25=310.0, temp_c=1.8, temp_departure_c=-6.8)
    rec = engine.ingest_telemetry(t, idempotency_key="dlq-1", simulate_dispatch_failure=True)
    assert rec.status == "DLQ"
    assert len(store.list_sqs("dlq")) == 1
    store.close()


def test_concurrent_shelter_optimistic_lock_zero_overallocation(tmp_path):
    store = LocalAWSStore(db_path=tmp_path / "lock.db")
    engine = WinterGuardEngine(store=store)
    store.upsert_shelter(
        ShelterSeed(shelter_id="s-race", name="Race Shelter", district="Delhi", total_beds=50, available_beds=10)
    )
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(
            pool.map(
                lambda i: engine.allocate_shelter_beds(
                    ShelterAllocateRequest(shelter_id="s-race", beds=1, requester=f"u-{i}"), max_retries=16
                ),
                range(30),
            )
        )
    ok_count = sum(1 for r in results if r.allocated)
    fail_count = sum(1 for r in results if not r.allocated)
    final_s = store.get_shelter("s-race")
    assert ok_count == 10
    assert fail_count == 20
    assert final_s is not None and final_s.available_beds == 0 and final_s.version == 11
    store.close()


def test_scheduled_sweep_detects_low_headroom(tmp_path):
    store = LocalAWSStore(db_path=tmp_path / "sweep.db")
    engine = WinterGuardEngine(store=store)
    store.upsert_shelter(
        ShelterSeed(shelter_id="s-low", name="Low Headroom", district="Delhi", total_beds=100, available_beds=8)
    )
    sweep = engine.run_scheduled_sweep()
    assert "s-low" in sweep["low_headroom_shelters"]
    store.close()


def test_fastapi_endpoints_and_conflict_status(tmp_path):
    store = LocalAWSStore(db_path=tmp_path / "api.db", archive_dir=tmp_path / "s3")
    app = create_app(store=store)
    client = TestClient(app)

    assert client.get("/health").status_code == 200
    assert len(client.get("/api/shelters").json()) >= 4

    payload = {"ward_id": "w-api", "ward_name": "Punjabi Bagh", "district": "West Delhi", "aqi": 455, "pm25": 305.0, "temp_c": 2.0, "temp_departure_c": -6.6}
    r1 = client.post("/api/telemetry", json=payload, headers={"Idempotency-Key": "k-api-1"})
    assert r1.status_code == 200 and r1.json()["grap_stage"] == "STAGE_IV"
    r2 = client.post("/api/telemetry", json=payload, headers={"Idempotency-Key": "k-api-1"})
    assert r2.status_code == 200 and r2.json()["replayed"] is True

    bad_payload = {**payload, "aqi": 190}
    r3 = client.post("/api/telemetry", json=bad_payload, headers={"Idempotency-Key": "k-api-1"})
    assert r3.status_code == 409

    alloc_ok = client.post("/api/shelters/allocate", json={"shelter_id": "shelter-gurugram-iffco", "beds": 5, "requester": "test"})
    assert alloc_ok.status_code == 200 and alloc_ok.json()["available_beds"] == 14
    store.close()


def test_sam_template_yaml_valid():
    tpl_path = pathlib.Path(__file__).resolve().parents[1] / "infra" / "template.yaml"
    doc = yaml.load(tpl_path.read_text(encoding="utf-8"), Loader=_SamSafeLoader)
    res = doc["Resources"]
    assert doc["Transform"] == "AWS::Serverless-2016-10-31"
    for expected in (
        "WinterGuardApi",
        "WinterGuardStateTable",
        "AlertDispatchQueue",
        "AlertDispatchDLQ",
        "TelemetryArchiveBucket",
        "IngestTelemetryFunction",
        "ShelterAllocatorFunction",
        "TriageEscalatorFunction",
    ):
        assert expected in res


def test_lambda_handlers_smoke():
    r1 = ingest_handler(
        {
            "headers": {"Idempotency-Key": "lam-1"},
            "body": json.dumps({"ward_id": "w-lam", "ward_name": "Noida Sec 62", "aqi": 412, "pm25": 270.0, "temp_c": 3.5, "temp_departure_c": -4.8}),
        }
    )
    assert r1["statusCode"] == 201
    r2 = allocate_handler({"body": json.dumps({"shelter_id": "missing-id", "beds": 1})})
    assert r2["statusCode"] == 409
    r3 = escalator_handler({"Records": [{"body": "x"}]})
    assert r3["processed_sqs_records"] == 1
