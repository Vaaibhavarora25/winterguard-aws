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
from winterguard.aws_store import IdempotencyConflictError, LiveAWSStore, LocalAWSStore, create_store
from winterguard.engine import (
    WinterGuardEngine,
    classify_cold_wave,
    classify_grap_stage,
    compute_risk_score,
)
from winterguard.lambda_handlers import allocate_handler, console_handler, escalator_handler, ingest_handler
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
        "WinterGuardConsoleFunction",
        "IngestTelemetryFunction",
        "ShelterAllocatorFunction",
        "TriageEscalatorFunction",
    ):
        assert expected in res
    assert (pathlib.Path(__file__).resolve().parents[1] / "src" / "requirements.txt").exists()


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


class _ConditionalFail(Exception):
    def __init__(self):
        super().__init__("ConditionalCheckFailedException")
        self.response = {"Error": {"Code": "ConditionalCheckFailedException"}}


class _FakeDDB:
    def __init__(self):
        self.items = {}
        self.put_calls = []
        self.update_calls = []

    def put_item(self, TableName, Item, ConditionExpression=None):
        self.put_calls.append({"TableName": TableName, "ConditionExpression": ConditionExpression})
        pk = (Item["PK"]["S"], Item["SK"]["S"])
        if ConditionExpression == "attribute_not_exists(PK)" and pk in self.items:
            raise _ConditionalFail()
        self.items[pk] = dict(Item)
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def get_item(self, TableName, Key, ConsistentRead=False):
        pk = (Key["PK"]["S"], Key["SK"]["S"])
        return {"Item": self.items[pk]} if pk in self.items else {}

    def query(self, TableName, IndexName, KeyConditionExpression, ExpressionAttributeValues, **kwargs):
        target = ExpressionAttributeValues[":pk"]["S"]
        matched = [v for v in self.items.values() if v.get("GSI1PK", {}).get("S") == target]
        return {"Items": matched}

    def update_item(self, TableName, Key, UpdateExpression, ExpressionAttributeValues, ConditionExpression=None, ExpressionAttributeNames=None, ReturnValues=None):
        self.update_calls.append({"ConditionExpression": ConditionExpression, "UpdateExpression": UpdateExpression})
        pk = (Key["PK"]["S"], Key["SK"]["S"])
        item = dict(self.items[pk])
        if ConditionExpression and "#ver = :expected AND available_beds >= :b" in ConditionExpression:
            expected_v = int(ExpressionAttributeValues[":expected"]["N"])
            beds_req = int(ExpressionAttributeValues[":b"]["N"])
            cur_v = int(item["version"]["N"])
            cur_b = int(item["available_beds"]["N"])
            if cur_v != expected_v or cur_b < beds_req:
                raise _ConditionalFail()
            item["available_beds"] = {"N": str(cur_b - beds_req)}
            item["version"] = {"N": str(cur_v + 1)}
            item["updated_at"] = ExpressionAttributeValues[":now"]
        elif ":st" in ExpressionAttributeValues:
            item["status"] = ExpressionAttributeValues[":st"]
            item["data_json"] = ExpressionAttributeValues[":dj"]
        self.items[pk] = item
        return {"Attributes": item}


class _FakeSQS:
    def __init__(self):
        self.sent = []

    def send_message(self, QueueUrl, MessageBody):
        self.sent.append({"QueueUrl": QueueUrl, "MessageBody": json.loads(MessageBody)})
        return {"MessageId": f"real-sqs-{len(self.sent)}"}


class _FakeS3:
    def __init__(self):
        self.puts = []

    def put_object(self, Bucket, Key, Body, ContentType):
        self.puts.append({"Bucket": Bucket, "Key": Key, "Body": Body, "ContentType": ContentType})


class _FakeEvents:
    def __init__(self):
        self.entries = []

    def put_events(self, Entries):
        self.entries.extend(Entries)
        return {"FailedEntryCount": 0}


def test_live_aws_store_conditional_idempotency_and_routing():
    ddb = _FakeDDB()
    sqs = _FakeSQS()
    s3 = _FakeS3()
    ev = _FakeEvents()
    live = LiveAWSStore(
        table_name="WinterGuardStateTable",
        queue_url="https://sqs.ap-south-1.amazonaws.com/123/alerts",
        dlq_url="https://sqs.ap-south-1.amazonaws.com/123/dlq",
        bucket_name="wg-archive-bucket",
        event_bus_name="default",
        dynamodb_client=ddb,
        sqs_client=sqs,
        s3_client=s3,
        events_client=ev,
    )
    engine = WinterGuardEngine(store=live)
    t = TelemetryIngest(ward_id="w-live", ward_name="Anand Vihar", aqi=468, pm25=330.0, temp_c=1.9, temp_departure_c=-6.7)

    rec1 = engine.ingest_telemetry(t, idempotency_key="live-key-1")
    assert rec1.status == "DISPATCHED" and rec1.replayed is False
    assert ddb.put_calls[0]["ConditionExpression"] == "attribute_not_exists(PK)"
    assert len(s3.puts) == 1 and s3.puts[0]["Bucket"] == "wg-archive-bucket"
    assert len(sqs.sent) == 1 and sqs.sent[0]["QueueUrl"].endswith("/alerts")

    # Replay with exact same key & payload returns existing record cleanly
    rec2 = engine.ingest_telemetry(t, idempotency_key="live-key-1")
    assert rec2.replayed is True and rec2.incident_id == rec1.incident_id and len(sqs.sent) == 1

    # Different payload with same key raises IdempotencyConflictError
    with pytest.raises(IdempotencyConflictError):
        engine.ingest_telemetry(t.model_copy(update={"aqi": 150}), idempotency_key="live-key-1")

    # Simulated failure routes directly to DLQ
    rec_dlq = engine.ingest_telemetry(t, idempotency_key="live-key-dlq", simulate_dispatch_failure=True)
    assert rec_dlq.status == "DLQ" and sqs.sent[-1]["QueueUrl"].endswith("/dlq")


def test_live_aws_store_shelter_cas_and_eventbridge():
    ddb = _FakeDDB()
    ev = _FakeEvents()
    live = LiveAWSStore(table_name="WinterGuardStateTable", event_bus_name="default", dynamodb_client=ddb, events_client=ev)
    engine = WinterGuardEngine(store=live)
    live.upsert_shelter(ShelterSeed(shelter_id="sh-live", name="ISBT Live", district="Delhi", total_beds=20, available_beds=3))

    ok = engine.allocate_shelter_beds(ShelterAllocateRequest(shelter_id="sh-live", beds=2, requester="ops"))
    assert ok.allocated is True and ok.available_beds == 1 and ok.version == 2
    assert "#ver = :expected AND available_beds >= :b" in ddb.update_calls[0]["ConditionExpression"]

    fail = engine.allocate_shelter_beds(ShelterAllocateRequest(shelter_id="sh-live", beds=5, requester="ops"))
    assert fail.allocated is False and fail.available_beds == 1

    sweep = engine.run_scheduled_sweep()
    assert sweep["shelters_checked"] == 1
    assert len(ev.entries) == 1 and ev.entries[0]["Source"] == "winterguard.aws"


def test_create_store_mode_selection(monkeypatch):
    monkeypatch.setenv("AWS_MODE", "local")
    assert isinstance(create_store(), LocalAWSStore)
    monkeypatch.setenv("AWS_MODE", "live")
    assert isinstance(create_store(), LiveAWSStore)


def test_console_lambda_handler_serves_stage_relative_ui_and_live_apis():
    ddb = _FakeDDB()
    ev = _FakeEvents()
    live = LiveAWSStore(table_name="WinterGuardStateTable", event_bus_name="default", dynamodb_client=ddb, events_client=ev)
    eng = WinterGuardEngine(store=live)

    html_resp = console_handler({"httpMethod": "GET", "path": "/prod/"}, engine=eng)
    assert html_resp["statusCode"] == 200
    assert "text/html" in html_resp["headers"]["Content-Type"]
    assert "API_BASE" in html_resp["body"] and "fetch('/api/" not in html_resp["body"]

    health_resp = console_handler({"httpMethod": "GET", "path": "/health"}, engine=eng)
    assert health_resp["statusCode"] == 200 and json.loads(health_resp["body"])["mode"] == "live"

    shelters_resp = console_handler({"httpMethod": "GET", "path": "/api/shelters"}, engine=eng)
    assert shelters_resp["statusCode"] == 200 and len(json.loads(shelters_resp["body"])) == 4

    metrics_resp = console_handler({"httpMethod": "GET", "path": "/api/metrics"}, engine=eng)
    assert metrics_resp["statusCode"] == 200 and json.loads(metrics_resp["body"])["total_beds"] == 525

    sweep_resp = console_handler({"httpMethod": "POST", "path": "/api/sweep"}, engine=eng)
    assert sweep_resp["statusCode"] == 200 and json.loads(sweep_resp["body"])["shelters_checked"] == 4


