# WinterGuard AWS

AWS-native North India winter cold-wave, CPCB GRAP Stage I-IV air-quality escalation, and optimistic night-shelter bed dispatch platform built for **AWS Winter Hacks (Bharat Builds Tour 2026)**.

## What It Solves

During December-January in Delhi NCR, two concurrent emergencies spike together: severe PM2.5/AQI episodes (CPCB GRAP Stages I-IV) and cold-wave/severe cold-wave drops (IMD thresholds). Relief teams dispatching shelters and grid advisories suffer from two classic distributed-systems failures:
1. Duplicate sensor/webhook bursts causing flood alerts.
2. Concurrent allocation races overbooking night-shelter bed capacities.

WinterGuard solves both with real AWS serverless primitives (`AWS_MODE=live` via `LiveAWSStore`: `API Gateway`, `Lambda`, `DynamoDB` conditional writes + TTL, `SQS` + `DLQ`, `EventBridge`, `S3`, `Amazon Bedrock`) and runs zero-config locally (`AWS_MODE=local` via `LocalAWSStore`) with SQLite transaction isolation mirroring identical versioned compare-and-set locks and idempotency guarantees.

## Architecture

- [`infra/template.yaml`](infra/template.yaml): Full AWS SAM template defining `WinterGuardApi`, 3 Lambda functions (`IngestTelemetryFunction`, `ShelterAllocatorFunction`, `TriageEscalatorFunction`), DynamoDB single-table (`WinterGuardStateTable` with `StatusIndex` GSI + TTL), `AlertDispatchQueue` + `AlertDispatchDLQ` (`maxReceiveCount: 3`), EventBridge 5-minute sweep rule + `events:PutEvents` IAM policy, S3 archive bucket, and scoped `bedrock:InvokeModel` IAM policy.
- [`src/winterguard/aws_store.py`](src/winterguard/aws_store.py): Dual-mode persistence implementing `LiveAWSStore` (real `boto3` DynamoDB `ConditionExpression` locks, `sqs.send_message`, `s3.put_object`, `events.put_events`) and `LocalAWSStore` (SQLite mirror).
- [`src/winterguard/engine.py`](src/winterguard/engine.py): Deterministic CPCB GRAP I-IV + IMD cold-wave classification, composite risk scoring, `Idempotency-Key` SHA-256 payload conflict detection, optimistic shelter bed allocator, and Bedrock advisory synthesizer with deterministic fallback.
- [`src/winterguard/api.py`](src/winterguard/api.py) & [`src/winterguard/static/index.html`](src/winterguard/static/index.html): FastAPI service + dark-mode NCR Operations Console showing live `AWS_MODE=live` vs `local`.

## Verified Results (Local Measurement)

- **Test Suite (`pytest -v`):** **13 passed** (`tests/test_winterguard.py` covering GRAP/IMD thresholds, risk scoring, idempotency replay + HTTP 409 conflict, DLQ routing, 16-worker concurrent lock race, EventBridge sweep, FastAPI endpoints, SAM YAML validity, Lambda handlers, and `LiveAWSStore` `ConditionExpression` / SQS / S3 / EventBridge verification).
- **Concurrency & Idempotency Benchmark (`eval/benchmark.py`):**
  - 100 concurrent workers competing for 25 available shelter beds: **`allocated=25`**, **`rejected=75`**, **`remaining_beds=0`** (`final_version=26`, zero over-allocation).
  - 50 ingestion requests across 25 keys (2x replay): **`unique_created=25`**, **`replays_suppressed=25`**, **`dedup_rate=100.0%`**.
  - Ingestion latency across 50 measured operations: **`p50=17.596 ms`**, **`p95=22.683 ms`**, **`p99=25.867 ms`**.

## Quick Start & AWS Deployment

```bash
pip install -r requirements.txt
uvicorn winterguard.api:app --app-dir src --reload
pytest -v
python eval/benchmark.py
```

See [`docs/AWS_DEPLOY_GUIDE.md`](docs/AWS_DEPLOY_GUIDE.md) and [`scripts/deploy_aws.ps1`](scripts/deploy_aws.ps1) for 5-minute deployment via AWS CloudShell or local SAM CLI.
