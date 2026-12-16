# Under-3-Minute Demo Script (AWS Winter Hacks)

Target runtime: **2:25** (strictly under 3:00, recorded cleanly with signed-out public/unlisted YouTube verification).

1. **0:00 - 0:25 | Problem Hook (Delhi NCR Dual Winter Crisis):**
   - Show North India winter scenario: AQI spiking past 450 (CPCB GRAP Stage IV) while overnight temperatures drop below 2C (IMD Severe Cold Wave).
   - Explain the two failure modes during surge dispatches: duplicate webhook alert storms and night-shelter bed double-booking.
2. **0:25 - 0:55 | AWS SAM Architecture Walkthrough (`infra/template.yaml`):**
   - Briefly pan through API Gateway -> Lambda (`IngestTelemetryFunction`, `ShelterAllocatorFunction`, `TriageEscalatorFunction`) -> DynamoDB conditional writes + TTL -> S3 archive -> SQS + DLQ (`maxReceiveCount: 3`) -> EventBridge 5-min sweep -> Bedrock advisory IAM policy.
3. **0:55 - 1:45 | Live Local Operations Console Demo:**
   - Open `http://127.0.0.1:8000` (`WinterGuard AWS`).
   - Click **Simulate GRAP IV + Severe Cold Wave (Anand Vihar)** -> show real-time GRAP IV + `SEVERE_COLD_WAVE` risk score, SQS dispatch, S3 archive, and Bedrock fallback trace in the event log.
   - Click **Allocate 2** on a night shelter -> show `version` increment (`v1 -> v2`) and atomic bed decrement.
   - Click **Trigger EventBridge 5-Min Sweep** -> show `ScheduledWinterSweep` trace event.
4. **1:45 - 2:25 | Proof Under Load (`pytest -v` + `eval/benchmark.py`):**
   - Run `pytest -v` in terminal (`10 passed in 1.32s`).
   - Run `python eval/benchmark.py` -> point directly to `100 concurrent workers -> 25 beds` (`allocated=25, rejected=75, remaining_beds=0`), `100.0%` idempotency dedup, and `17.60 ms` p50 / `22.68 ms` p95 latency.
