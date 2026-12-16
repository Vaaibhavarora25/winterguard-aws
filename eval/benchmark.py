"""Runnable concurrency, idempotency, and latency benchmark for WinterGuard AWS."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import pathlib
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))

from winterguard.aws_store import LocalAWSStore
from winterguard.engine import WinterGuardEngine
from winterguard.models import ShelterAllocateRequest, ShelterSeed, TelemetryIngest


def percentile(values: list[float], p: float) -> float:
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int((p / 100.0) * len(s))))
    return round(s[idx], 3)


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        store = LocalAWSStore(db_path=pathlib.Path(tmp) / "bench.db", archive_dir=pathlib.Path(tmp) / "s3")
        engine = WinterGuardEngine(store=store)
        engine.upsert = store.upsert_shelter(
            ShelterSeed(
                shelter_id="bench-shelter",
                name="Benchmark Stress Shelter",
                district="New Delhi",
                total_beds=100,
                available_beds=25,
                heating_ready=True,
                air_purifier_ready=True,
            )
        )

        # 1. 100 concurrent allocation threads fighting for 25 available beds
        allocated_count = 0
        rejected_count = 0
        with ThreadPoolExecutor(max_workers=24) as pool:
            futs = [
                pool.submit(
                    engine.allocate_shelter_beds,
                    ShelterAllocateRequest(shelter_id="bench-shelter", beds=1, requester=f"worker-{i}"),
                    20,
                )
                for i in range(100)
            ]
            for f in as_completed(futs):
                res = f.result()
                if res.allocated:
                    allocated_count += 1
                else:
                    rejected_count += 1

        final_shelter = store.get_shelter("bench-shelter")
        assert allocated_count == 25, f"Expected 25 allocated, got {allocated_count}"
        assert rejected_count == 75, f"Expected 75 rejected, got {rejected_count}"
        assert final_shelter is not None and final_shelter.available_beds == 0

        # 2. Idempotency replay benchmark (25 unique keys x 2 sends = 50 calls)
        unique_created = 0
        replays = 0
        latencies_ms: list[float] = []
        for idx in range(25):
            payload = TelemetryIngest(
                ward_id=f"ward-{idx:02d}",
                ward_name=f"Delhi Ward {idx}",
                district="Delhi NCR",
                aqi=415 + (idx % 60),
                pm25=290.0,
                temp_c=1.8 if idx % 3 == 0 else 3.6,
                temp_departure_c=-6.6 if idx % 3 == 0 else -4.8,
                wind_kmh=2.5,
                vulnerable_count=800,
                grid_load_pct=91.5,
            )
            key = f"bench-idem-{idx:02d}"
            for _attempt in range(2):
                t0 = time.perf_counter()
                rec = engine.ingest_telemetry(payload, idempotency_key=key)
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                if rec.replayed:
                    replays += 1
                else:
                    unique_created += 1

        assert unique_created == 25 and replays == 25
        store.close()

        print("=== WinterGuard AWS Benchmark Results ===")
        print(f"Concurrency Stress (100 workers -> 25 beds): allocated={allocated_count}, rejected={rejected_count}, remaining_beds={final_shelter.available_beds}, final_version={final_shelter.version}")
        print(f"Idempotency Guard (50 requests / 25 keys): unique_created={unique_created}, replays_suppressed={replays}, dedup_rate=100.0%")
        print(f"Ingestion Latency (ms, 50 ops): p50={percentile(latencies_ms, 50)}, p95={percentile(latencies_ms, 95)}, p99={percentile(latencies_ms, 99)}")


if __name__ == "__main__":
    main()
