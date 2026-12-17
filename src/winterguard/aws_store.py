"""Dual-mode persistence & AWS service adapter (local SQLite/queue mirror + live boto3)."""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import hashlib
import json
import os
import pathlib
import sqlite3
import threading
import uuid

from .models import DispatchEvent, IncidentRecord, ShelterSeed, ShelterState


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class IdempotencyConflictError(ValueError):
    """Raised when an Idempotency-Key is reused with a different request payload."""


class LocalAWSStore:
    """Thread-safe SQLite store mirroring DynamoDB conditional locks, SQS/DLQ, S3, and EventBridge."""

    mode: str = "local"

    def __init__(self, db_path: str | pathlib.Path = ":memory:", archive_dir: pathlib.Path | None = None):
        self._lock = threading.RLock()
        self._db_path = str(db_path)
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._archive_dir = archive_dir
        if self._archive_dir:
            self._archive_dir.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS incidents (
                    incident_id TEXT PRIMARY KEY,
                    idempotency_key TEXT UNIQUE NOT NULL,
                    payload_hash TEXT NOT NULL,
                    ward_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    risk_score REAL NOT NULL,
                    data_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS shelters (
                    shelter_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    district TEXT NOT NULL,
                    total_beds INTEGER NOT NULL,
                    available_beds INTEGER NOT NULL,
                    heating_ready INTEGER NOT NULL,
                    air_purifier_ready INTEGER NOT NULL,
                    version INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    detail_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS sqs_messages (
                    msg_id TEXT PRIMARY KEY,
                    queue_name TEXT NOT NULL,
                    body_json TEXT NOT NULL,
                    receive_count INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def record_event(self, channel: str, detail_type: str, payload: dict) -> DispatchEvent:
        ev = DispatchEvent(
            event_id=f"ev-{uuid.uuid4().hex[:10]}",
            channel=channel,  # type: ignore[arg-type]
            detail_type=detail_type,
            payload=payload,
            created_at=utc_now_iso(),
        )
        with self._lock:
            self._conn.execute(
                "INSERT INTO events (event_id, channel, detail_type, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                (ev.event_id, ev.channel, ev.detail_type, json.dumps(ev.payload), ev.created_at),
            )
        return ev

    def archive_s3_snapshot(self, key: str, payload: dict) -> str:
        if self._archive_dir:
            target = self._archive_dir / key.lstrip("/").replace("/", "_")
            target.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        self.record_event("S3", "TelemetryArchived", {"s3_key": key, "bytes": len(json.dumps(payload))})
        return key

    def enqueue_sqs(self, queue_name: str, body: dict) -> str:
        msg_id = f"sqs-{uuid.uuid4().hex[:12]}"
        with self._lock:
            self._conn.execute(
                "INSERT INTO sqs_messages (msg_id, queue_name, body_json, receive_count, status, created_at) VALUES (?, ?, ?, 0, 'READY', ?)",
                (msg_id, queue_name, json.dumps(body), utc_now_iso()),
            )
        self.record_event("SQS_DLQ" if queue_name == "dlq" else "SQS", f"MessageQueued:{queue_name}", {"msg_id": msg_id, **body})
        return msg_id

    def list_sqs(self, queue_name: str | None = None) -> list[dict]:
        with self._lock:
            if queue_name:
                rows = self._conn.execute(
                    "SELECT * FROM sqs_messages WHERE queue_name = ? ORDER BY created_at DESC", (queue_name,)
                ).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM sqs_messages ORDER BY created_at DESC").fetchall()
        return [{**dict(r), "body": json.loads(r["body_json"])} for r in rows]

    def get_incident_by_key(self, idempotency_key: str, payload_hash: str) -> IncidentRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT payload_hash, data_json FROM incidents WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
            if not row:
                return None
            if row["payload_hash"] != payload_hash:
                raise IdempotencyConflictError(
                    f"Idempotency-Key '{idempotency_key}' was already committed with a different payload."
                )
            rec = IncidentRecord.model_validate_json(row["data_json"])
            return rec.model_copy(update={"replayed": True})

    def put_incident(self, record: IncidentRecord, payload_hash: str) -> IncidentRecord:
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE;")
                existing = self._conn.execute(
                    "SELECT payload_hash, data_json FROM incidents WHERE idempotency_key = ?", (record.idempotency_key,)
                ).fetchone()
                if existing:
                    self._conn.execute("ROLLBACK;")
                    if existing["payload_hash"] != payload_hash:
                        raise IdempotencyConflictError(
                            f"Idempotency-Key '{record.idempotency_key}' reused with mismatched payload."
                        )
                    rec = IncidentRecord.model_validate_json(existing["data_json"])
                    return rec.model_copy(update={"replayed": True})
                self._conn.execute(
                    """
                    INSERT INTO incidents (incident_id, idempotency_key, payload_hash, ward_id, status, risk_score, data_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record.incident_id,
                        record.idempotency_key,
                        payload_hash,
                        record.ward_id,
                        record.status,
                        record.risk_score,
                        record.model_dump_json(),
                        record.created_at,
                    ),
                )
                self._conn.execute("COMMIT;")
            except IdempotencyConflictError:
                raise
            except Exception:
                try:
                    self._conn.execute("ROLLBACK;")
                except Exception:
                    pass
                raise
        self.record_event(
            "DYNAMODB",
            "ConditionalPutIncident",
            {"incident_id": record.incident_id, "ward_id": record.ward_id, "grap_stage": record.grap_stage.value},
        )
        return record

    def update_incident_status(self, incident_id: str, new_status: str) -> None:
        with self._lock:
            row = self._conn.execute("SELECT data_json FROM incidents WHERE incident_id = ?", (incident_id,)).fetchone()
            if not row:
                return
            rec = IncidentRecord.model_validate_json(row["data_json"]).model_copy(update={"status": new_status})
            self._conn.execute(
                "UPDATE incidents SET status = ?, data_json = ? WHERE incident_id = ?",
                (new_status, rec.model_dump_json(), incident_id),
            )

    def list_incidents(self, limit: int = 50) -> list[IncidentRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT data_json FROM incidents ORDER BY rowid DESC LIMIT ?", (limit,)
            ).fetchall()
        return [IncidentRecord.model_validate_json(r["data_json"]) for r in rows]

    def upsert_shelter(self, seed: ShelterSeed) -> ShelterState:
        now = utc_now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO shelters (shelter_id, name, district, total_beds, available_beds, heating_ready, air_purifier_ready, version, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
                ON CONFLICT(shelter_id) DO UPDATE SET
                    name=excluded.name,
                    district=excluded.district,
                    total_beds=excluded.total_beds,
                    available_beds=excluded.available_beds,
                    heating_ready=excluded.heating_ready,
                    air_purifier_ready=excluded.air_purifier_ready,
                    version=shelters.version + 1,
                    updated_at=excluded.updated_at
                """,
                (
                    seed.shelter_id,
                    seed.name,
                    seed.district,
                    seed.total_beds,
                    seed.available_beds,
                    int(seed.heating_ready),
                    int(seed.air_purifier_ready),
                    now,
                ),
            )
            row = self._conn.execute("SELECT * FROM shelters WHERE shelter_id = ?", (seed.shelter_id,)).fetchone()
        return self._row_to_shelter(row)

    def get_shelter(self, shelter_id: str) -> ShelterState | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM shelters WHERE shelter_id = ?", (shelter_id,)).fetchone()
        return self._row_to_shelter(row) if row else None

    def list_shelters(self) -> list[ShelterState]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM shelters ORDER BY shelter_id ASC").fetchall()
        return [self._row_to_shelter(r) for r in rows]

    def compare_and_allocate_beds(self, shelter_id: str, beds: int, expected_version: int) -> ShelterState | None:
        """Optimistic conditional write mirroring DynamoDB ConditionExpression (`version = :v AND available_beds >= :n`)."""
        now = utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = self._conn.execute(
                    """
                    UPDATE shelters
                    SET available_beds = available_beds - ?,
                        version = version + 1,
                        updated_at = ?
                    WHERE shelter_id = ? AND version = ? AND available_beds >= ?
                    """,
                    (beds, now, shelter_id, expected_version, beds),
                )
                if cur.rowcount == 0:
                    self._conn.execute("ROLLBACK;")
                    return None
                row = self._conn.execute("SELECT * FROM shelters WHERE shelter_id = ?", (shelter_id,)).fetchone()
                self._conn.execute("COMMIT;")
                return self._row_to_shelter(row)
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def list_events(self, limit: int = 80) -> list[DispatchEvent]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM events ORDER BY seq DESC LIMIT ?", (limit,)).fetchall()
        return [
            DispatchEvent(
                event_id=r["event_id"],
                channel=r["channel"],
                detail_type=r["detail_type"],
                payload=json.loads(r["payload_json"]),
                created_at=r["created_at"],
            )
            for r in rows
        ]

    @staticmethod
    def _row_to_shelter(row: sqlite3.Row) -> ShelterState:
        return ShelterState(
            shelter_id=row["shelter_id"],
            name=row["name"],
            district=row["district"],
            total_beds=int(row["total_beds"]),
            available_beds=int(row["available_beds"]),
            heating_ready=bool(row["heating_ready"]),
            air_purifier_ready=bool(row["air_purifier_ready"]),
            version=int(row["version"]),
            updated_at=row["updated_at"],
        )


def _is_conditional_check_failed(exc: Exception) -> bool:
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict) and resp.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
        return True
    return "ConditionalCheckFailedException" in type(exc).__name__ or "ConditionalCheckFailedException" in str(exc)


class LiveAWSStore:
    """Real AWS SDK store using DynamoDB conditional expressions, SQS + DLQ, S3, and EventBridge."""

    mode: str = "live"

    def __init__(
        self,
        *,
        table_name: str | None = None,
        queue_url: str | None = None,
        dlq_url: str | None = None,
        bucket_name: str | None = None,
        event_bus_name: str | None = None,
        region_name: str | None = None,
        dynamodb_client: object | None = None,
        sqs_client: object | None = None,
        s3_client: object | None = None,
        events_client: object | None = None,
    ):
        self.table_name = table_name or os.environ.get("STATE_TABLE_NAME", "WinterGuardStateTable")
        self.queue_url = queue_url if queue_url is not None else os.environ.get("ALERT_QUEUE_URL", "")
        self.dlq_url = dlq_url if dlq_url is not None else os.environ.get("ALERT_DLQ_URL", "")
        self.bucket_name = bucket_name if bucket_name is not None else os.environ.get("ARCHIVE_BUCKET_NAME", "")
        self.event_bus_name = event_bus_name if event_bus_name is not None else os.environ.get("EVENT_BUS_NAME", "default")
        self.region_name = region_name or os.environ.get("AWS_REGION", "ap-south-1")

        self._ddb = dynamodb_client
        self._sqs = sqs_client
        self._s3 = s3_client
        self._events = events_client
        self._lock = threading.RLock()
        self._recent_events: deque[DispatchEvent] = deque(maxlen=200)
        self._dlq_seen = 0

    def _client(self, service: str):
        import boto3  # type: ignore

        return boto3.client(service, region_name=self.region_name)

    @property
    def ddb(self):
        if self._ddb is None:
            self._ddb = self._client("dynamodb")
        return self._ddb

    @property
    def sqs(self):
        if self._sqs is None:
            self._sqs = self._client("sqs")
        return self._sqs

    @property
    def s3(self):
        if self._s3 is None:
            self._s3 = self._client("s3")
        return self._s3

    @property
    def events(self):
        if self._events is None:
            self._events = self._client("events")
        return self._events

    def close(self) -> None:
        return None

    def record_event(self, channel: str, detail_type: str, payload: dict) -> DispatchEvent:
        ev = DispatchEvent(
            event_id=f"ev-{uuid.uuid4().hex[:10]}",
            channel=channel,  # type: ignore[arg-type]
            detail_type=detail_type,
            payload=payload,
            created_at=utc_now_iso(),
        )
        with self._lock:
            self._recent_events.appendleft(ev)
        if channel == "EVENTBRIDGE" and self.event_bus_name:
            self.events.put_events(
                Entries=[
                    {
                        "Source": "winterguard.aws",
                        "DetailType": detail_type,
                        "Detail": json.dumps(payload),
                        "EventBusName": self.event_bus_name,
                    }
                ]
            )
        return ev

    def archive_s3_snapshot(self, key: str, payload: dict) -> str:
        body = json.dumps(payload, indent=2).encode("utf-8")
        if self.bucket_name:
            self.s3.put_object(Bucket=self.bucket_name, Key=key, Body=body, ContentType="application/json")
        self.record_event("S3", "TelemetryArchived", {"bucket": self.bucket_name, "s3_key": key, "bytes": len(body)})
        return key

    def enqueue_sqs(self, queue_name: str, body: dict) -> str:
        target_url = self.dlq_url if queue_name == "dlq" else self.queue_url
        if queue_name == "dlq":
            self._dlq_seen += 1
        msg_id = f"sqs-{uuid.uuid4().hex[:12]}"
        if target_url:
            resp = self.sqs.send_message(QueueUrl=target_url, MessageBody=json.dumps(body))
            if isinstance(resp, dict) and resp.get("MessageId"):
                msg_id = str(resp["MessageId"])
        self.record_event(
            "SQS_DLQ" if queue_name == "dlq" else "SQS",
            f"MessageQueued:{queue_name}",
            {"msg_id": msg_id, "queue_url": target_url, **body},
        )
        return msg_id

    def list_sqs(self, queue_name: str | None = None) -> list[dict]:
        with self._lock:
            items = list(self._recent_events)
        target_ch = "SQS_DLQ" if queue_name == "dlq" else "SQS"
        return [
            {"msg_id": e.payload.get("msg_id", e.event_id), "queue_name": queue_name or e.channel, "body": e.payload, "created_at": e.created_at}
            for e in items
            if (queue_name is None and e.channel in ("SQS", "SQS_DLQ")) or e.channel == target_ch
        ]

    @staticmethod
    def _idem_key_pk(idempotency_key: str) -> dict:
        return {"PK": {"S": f"IDEM#{idempotency_key}"}, "SK": {"S": "META"}}

    def get_incident_by_key(self, idempotency_key: str, payload_hash: str) -> IncidentRecord | None:
        resp = self.ddb.get_item(TableName=self.table_name, Key=self._idem_key_pk(idempotency_key), ConsistentRead=True)
        item = resp.get("Item")
        if not item:
            return None
        if item["payload_hash"]["S"] != payload_hash:
            raise IdempotencyConflictError(
                f"Idempotency-Key '{idempotency_key}' was already committed with a different payload."
            )
        rec = IncidentRecord.model_validate_json(item["data_json"]["S"])
        return rec.model_copy(update={"replayed": True})

    def put_incident(self, record: IncidentRecord, payload_hash: str) -> IncidentRecord:
        ttl = int(datetime.now(timezone.utc).timestamp()) + (14 * 86400)
        item = {
            **self._idem_key_pk(record.idempotency_key),
            "GSI1PK": {"S": "INCIDENT"},
            "GSI1SK": {"S": f"{record.created_at}#{record.incident_id}"},
            "incident_id": {"S": record.incident_id},
            "payload_hash": {"S": payload_hash},
            "ward_id": {"S": record.ward_id},
            "status": {"S": record.status},
            "data_json": {"S": record.model_dump_json()},
            "expires_at": {"N": str(ttl)},
        }
        try:
            self.ddb.put_item(
                TableName=self.table_name,
                Item=item,
                ConditionExpression="attribute_not_exists(PK)",
            )
        except Exception as exc:
            if _is_conditional_check_failed(exc):
                existing = self.get_incident_by_key(record.idempotency_key, payload_hash)
                if existing is not None:
                    return existing
            raise
        self.record_event(
            "DYNAMODB",
            "ConditionalPutIncident",
            {"table": self.table_name, "incident_id": record.incident_id, "ward_id": record.ward_id, "grap_stage": record.grap_stage.value},
        )
        return record

    def update_incident_status(self, incident_id: str, new_status: str) -> None:
        resp = self.ddb.query(
            TableName=self.table_name,
            IndexName="StatusIndex",
            KeyConditionExpression="GSI1PK = :pk",
            ExpressionAttributeValues={":pk": {"S": "INCIDENT"}},
            ScanIndexForward=False,
            Limit=25,
        )
        for item in resp.get("Items", []):
            if item.get("incident_id", {}).get("S") == incident_id:
                rec = IncidentRecord.model_validate_json(item["data_json"]["S"]).model_copy(update={"status": new_status})
                self.ddb.update_item(
                    TableName=self.table_name,
                    Key={"PK": item["PK"], "SK": item["SK"]},
                    UpdateExpression="SET #st = :st, data_json = :dj",
                    ExpressionAttributeNames={"#st": "status"},
                    ExpressionAttributeValues={":st": {"S": new_status}, ":dj": {"S": rec.model_dump_json()}},
                )
                break

    def list_incidents(self, limit: int = 50) -> list[IncidentRecord]:
        resp = self.ddb.query(
            TableName=self.table_name,
            IndexName="StatusIndex",
            KeyConditionExpression="GSI1PK = :pk",
            ExpressionAttributeValues={":pk": {"S": "INCIDENT"}},
            ScanIndexForward=False,
            Limit=limit,
        )
        return [IncidentRecord.model_validate_json(it["data_json"]["S"]) for it in resp.get("Items", [])]

    @staticmethod
    def _shelter_key(shelter_id: str) -> dict:
        return {"PK": {"S": f"SHELTER#{shelter_id}"}, "SK": {"S": "STATE"}}

    def upsert_shelter(self, seed: ShelterSeed) -> ShelterState:
        now = utc_now_iso()
        existing = self.get_shelter(seed.shelter_id)
        if existing is not None:
            return existing
        item = {
            **self._shelter_key(seed.shelter_id),
            "GSI1PK": {"S": "SHELTER"},
            "GSI1SK": {"S": seed.shelter_id},
            "shelter_id": {"S": seed.shelter_id},
            "name": {"S": seed.name},
            "district": {"S": seed.district},
            "total_beds": {"N": str(seed.total_beds)},
            "available_beds": {"N": str(seed.available_beds)},
            "heating_ready": {"BOOL": seed.heating_ready},
            "air_purifier_ready": {"BOOL": seed.air_purifier_ready},
            "version": {"N": "1"},
            "updated_at": {"S": now},
        }
        try:
            self.ddb.put_item(TableName=self.table_name, Item=item, ConditionExpression="attribute_not_exists(PK)")
        except Exception as exc:
            if not _is_conditional_check_failed(exc):
                raise
        return self._item_to_shelter(item)

    def get_shelter(self, shelter_id: str) -> ShelterState | None:
        resp = self.ddb.get_item(TableName=self.table_name, Key=self._shelter_key(shelter_id), ConsistentRead=True)
        item = resp.get("Item")
        return self._item_to_shelter(item) if item else None

    def list_shelters(self) -> list[ShelterState]:
        resp = self.ddb.query(
            TableName=self.table_name,
            IndexName="StatusIndex",
            KeyConditionExpression="GSI1PK = :pk",
            ExpressionAttributeValues={":pk": {"S": "SHELTER"}},
            ScanIndexForward=True,
        )
        return [self._item_to_shelter(it) for it in resp.get("Items", [])]

    def compare_and_allocate_beds(self, shelter_id: str, beds: int, expected_version: int) -> ShelterState | None:
        now = utc_now_iso()
        try:
            resp = self.ddb.update_item(
                TableName=self.table_name,
                Key=self._shelter_key(shelter_id),
                UpdateExpression="SET available_beds = available_beds - :b, #ver = #ver + :one, updated_at = :now",
                ConditionExpression="#ver = :expected AND available_beds >= :b",
                ExpressionAttributeNames={"#ver": "version"},
                ExpressionAttributeValues={
                    ":b": {"N": str(beds)},
                    ":one": {"N": "1"},
                    ":expected": {"N": str(expected_version)},
                    ":now": {"S": now},
                },
                ReturnValues="ALL_NEW",
            )
            return self._item_to_shelter(resp["Attributes"])
        except Exception as exc:
            if _is_conditional_check_failed(exc):
                return None
            raise

    def list_events(self, limit: int = 80) -> list[DispatchEvent]:
        with self._lock:
            return list(self._recent_events)[:limit]

    @staticmethod
    def _item_to_shelter(item: dict) -> ShelterState:
        return ShelterState(
            shelter_id=item["shelter_id"]["S"],
            name=item["name"]["S"],
            district=item["district"]["S"],
            total_beds=int(item["total_beds"]["N"]),
            available_beds=int(item["available_beds"]["N"]),
            heating_ready=bool(item["heating_ready"]["BOOL"]),
            air_purifier_ready=bool(item["air_purifier_ready"]["BOOL"]),
            version=int(item["version"]["N"]),
            updated_at=item["updated_at"]["S"],
        )


def create_store() -> LocalAWSStore | LiveAWSStore:
    """Selects LiveAWSStore when AWS_MODE=live, otherwise zero-config LocalAWSStore."""
    if os.environ.get("AWS_MODE", "local").strip().lower() == "live":
        return LiveAWSStore()
    db_path = os.environ.get("WINTERGUARD_DB_PATH", ":memory:")
    return LocalAWSStore(db_path=db_path)


def invoke_aws_bedrock_optional(prompt_payload: dict) -> dict | None:
    """Calls Amazon Bedrock Runtime when AWS_MODE=live and boto3 credentials exist."""
    if os.environ.get("AWS_MODE", "local").lower() != "live":
        return None
    try:
        import boto3  # type: ignore

        client = boto3.client("bedrock-runtime", region_name=os.environ.get("AWS_REGION", "ap-south-1"))
        model_id = os.environ.get("BEDROCK_MODEL_ID", "anthropic.claude-3-5-sonnet-20241022-v2:0")
        body = json.dumps(
            {
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": 350,
                "temperature": 0.1,
                "messages": [{"role": "user", "content": json.dumps(prompt_payload)}],
            }
        )
        resp = client.invoke_model(modelId=model_id, body=body, contentType="application/json", accept="application/json")
        parsed = json.loads(resp["body"].read().decode("utf-8"))
        txt = parsed["content"][0]["text"]
        return json.loads(txt)
    except Exception:
        return None


def stable_payload_hash(payload: dict) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
