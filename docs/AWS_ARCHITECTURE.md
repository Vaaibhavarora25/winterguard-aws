# WinterGuard AWS Architecture

1. **API Gateway (`WinterGuardApi`):** Accepts ward AQI/weather telemetry (`POST /api/telemetry` with `Idempotency-Key`) and shelter allocation requests (`POST /api/shelters/allocate`).
2. **DynamoDB (`WinterGuardStateTable`):**
   - Idempotency & incident records guarded by SHA-256 payload hash checks (duplicate key + identical payload replays safely; duplicate key + different payload returns HTTP 409).
   - Shelter bed allocation guarded by conditional version checks (`version = :expected AND available_beds >= :requested`), backed locally by SQLite `BEGIN IMMEDIATE` optimistic CAS retries.
3. **S3 (`TelemetryArchiveBucket`):** Stores versioned JSON telemetry snapshots per incident (`telemetry/{ward_id}/{incident_id}.json`).
4. **SQS + DLQ (`AlertDispatchQueue` / `AlertDispatchDLQ`):** Routes high-severity GRAP III/IV, cold-wave, or >=90% grid load events asynchronously with a 3-attempt redrive policy into the dead-letter queue on downstream timeouts.
5. **EventBridge (`PeriodicSweep`):** Runs every 5 minutes via `TriageEscalatorFunction` to surface shelters below 15% remaining bed headroom and non-empty DLQ counts.
6. **Amazon Bedrock (`InvokeModel`):** Synthesizes operator advisories when `AWS_MODE=live`, falling back deterministically offline without breaking incident delivery.
