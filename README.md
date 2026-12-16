# WinterGuard AWS

AWS-native North India winter cold-wave, CPCB GRAP Stage I-IV air-quality escalation, and optimistic night-shelter bed dispatch platform built for **AWS Winter Hacks (Bharat Builds Tour 2026)**.

## What It Solves

During December-January in Delhi NCR, two concurrent emergencies spike together: severe PM2.5/AQI episodes (CPCB GRAP Stages I-IV) and cold-wave/severe cold-wave drops (IMD thresholds). Relief teams dispatching shelters and grid advisories suffer from two classic distributed-systems failures:
1. Duplicate sensor/webhook bursts causing flood alerts.
2. Concurrent allocation races overbooking night-shelter bed capacities.

WinterGuard solves both with AWS serverless primitives (`API Gateway`, `Lambda`, `DynamoDB` conditional writes + TTL, `SQS` + `DLQ`, `EventBridge`, `S3`, `Amazon Bedrock`) and runs zero-config locally (`AWS_MODE=local`) with SQLite transaction isolation mirroring identical versioned compare-and-set locks and idempotency guarantees.

## Architecture

- [`infra/template.yaml`](infra/template.yaml): Full AWS SAM template defining `WinterGuardApi`, 3 Lambda functions (`IngestTelemetryFunction`, `ShelterAllocatorFunction`, `TriageEscalatorFunction`), DynamoDB single-table (`WinterGuardStateTable` with `StatusIndex` GSI + TTL), `AlertDispatchQueue` + `AlertDispatchDLQ` (`maxReceiveCount: 3`), EventBridge 5-minute sweep rule, S3 archive bucket, and `bedrock:InvokeModel` IAM policy.
- [`src/winterguard/engine.py`](src/winterguard/engine.py): Deterministic CPCB GRAP I-IV + IMD cold-wave classification, composite risk scoring, `Idempotency-Key` SHA-256 payload conflict detection, optimistic shelter bed allocator, and Bedrock advisory synthesizer with deterministic fallback.
- [`src/winterguard/api.py`](src/winterguard/api.py) & [`src/winterguard/static/index.html`](src/winterguard/static/index.html): FastAPI service + dark-mode NCR Operations Console.

## Verified Results (Local Measurement)

- **Test Suite (`pytest -v`):** **10 passed in 1.32s** (`tests/test_winterguard.py` covering GRAP thresholds, IMD cold-wave thresholds, risk scoring, idempotency replay + HTTP 409 payload conflict, DLQ routing, 16-worker concurrent shelter lock race, EventBridge sweep, FastAPI endpoints, SAM YAML structure, and Lambda handlers).
- **Concurrency & Idempotency Benchmark (`eval/benchmark.py`):**
  - 100 concurrent workers competing for 25 available shelter beds: **`allocated=25`**, **`rejected=75`**, **`remaining_beds=0`** (`final_version=26`, zero over-allocation).
  - 50 ingestion requests across 25 keys (2x replay): **`unique_created=25`**, **`replays_suppressed=25`**, **`dedup_rate=100.0%`**.
  - Ingestion latency across 50 measured operations: **`p50=17.596 ms`**, **`p95=22.683 ms`**, **`p99=25.867 ms`**.

## Quick Start

```bash
pip install -r requirements.txt
uvicorn winterguard.api:app --app-dir src --reload
pytest -v
python eval/benchmark.py
```
