"""Core WinterGuard engine: GRAP classification, cold-wave triage, idempotent dispatch, and locking."""

from __future__ import annotations

import uuid

from .aws_store import (
    IdempotencyConflictError,
    LiveAWSStore,
    LocalAWSStore,
    create_store,
    invoke_aws_bedrock_optional,
    stable_payload_hash,
    utc_now_iso,
)
from .models import (
    AdvisoryOutput,
    ColdWaveSeverity,
    GrapStage,
    IncidentRecord,
    ShelterAllocateRequest,
    ShelterAllocateResult,
    ShelterSeed,
    ShelterState,
    TelemetryIngest,
)

DEFAULT_DELHI_SHELTERS = [
    ShelterSeed(
        shelter_id="shelter-isbt-kashmere",
        name="ISBT Kashmere Gate Night Shelter A",
        district="Central Delhi",
        total_beds=180,
        available_beds=64,
        heating_ready=True,
        air_purifier_ready=True,
    ),
    ShelterSeed(
        shelter_id="shelter-anand-vihar",
        name="Anand Vihar Transit Shelter",
        district="East Delhi",
        total_beds=140,
        available_beds=28,
        heating_ready=True,
        air_purifier_ready=True,
    ),
    ShelterSeed(
        shelter_id="shelter-rohini-sec16",
        name="Rohini Sector 16 Rain Basera",
        district="North West Delhi",
        total_beds=110,
        available_beds=42,
        heating_ready=True,
        air_purifier_ready=False,
    ),
    ShelterSeed(
        shelter_id="shelter-gurugram-iffco",
        name="Gurugram IFFCO Chowk Shelter",
        district="Gurugram",
        total_beds=95,
        available_beds=19,
        heating_ready=True,
        air_purifier_ready=False,
    ),
]


def classify_grap_stage(aqi: int) -> GrapStage:
    """CPCB Graded Response Action Plan (GRAP) air-quality thresholds for Delhi NCR."""
    if aqi > 450:
        return GrapStage.STAGE_IV
    if aqi >= 401:
        return GrapStage.STAGE_III
    if aqi >= 301:
        return GrapStage.STAGE_II
    if aqi >= 201:
        return GrapStage.STAGE_I
    return GrapStage.NORMAL


def classify_cold_wave(temp_c: float, temp_departure_c: float) -> ColdWaveSeverity:
    """IMD plain-station criteria for cold wave / severe cold wave."""
    if temp_c <= 2.0 or temp_departure_c <= -6.5:
        return ColdWaveSeverity.SEVERE_COLD_WAVE
    if temp_c <= 4.0 or temp_departure_c <= -4.5:
        return ColdWaveSeverity.COLD_WAVE
    return ColdWaveSeverity.NONE


def compute_risk_score(telemetry: TelemetryIngest, grap: GrapStage, cold: ColdWaveSeverity) -> float:
    aqi_component = min(50.0, (telemetry.aqi / 500.0) * 50.0)
    cold_component = 30.0 if cold == ColdWaveSeverity.SEVERE_COLD_WAVE else (20.0 if cold == ColdWaveSeverity.COLD_WAVE else max(0.0, (12.0 - telemetry.temp_c) * 1.5))
    grid_component = min(10.0, max(0.0, (telemetry.grid_load_pct - 75.0) * 0.25))
    vuln_component = min(10.0, telemetry.vulnerable_count / 250.0)
    bonus = 5.0 if (grap in (GrapStage.STAGE_III, GrapStage.STAGE_IV) and cold != ColdWaveSeverity.NONE and telemetry.wind_kmh < 6.0) else 0.0
    return round(min(100.0, aqi_component + cold_component + grid_component + vuln_component + bonus), 2)


def derive_actions(grap: GrapStage, cold: ColdWaveSeverity, telemetry: TelemetryIngest) -> list[str]:
    actions: list[str] = []
    if grap == GrapStage.STAGE_I:
        actions.append("GRAP_I_DUST_AND_DG_CHECK")
    elif grap == GrapStage.STAGE_II:
        actions.extend(["GRAP_II_MECHANIZED_SWEEPING", "GRAP_II_DG_SET_CURTAILMENT"])
    elif grap == GrapStage.STAGE_III:
        actions.extend(["GRAP_III_CONSTRUCTION_BAN", "GRAP_III_PRIMARY_SCHOOL_HYBRID"])
    elif grap == GrapStage.STAGE_IV:
        actions.extend(["GRAP_IV_TRUCK_ENTRY_BAN", "GRAP_IV_WORK_FROM_HOME_ADVISORY", "GRAP_IV_EMERGENCY_TASKFORCE"])

    if cold == ColdWaveSeverity.COLD_WAVE:
        actions.extend(["NIGHT_SHELTER_SURGE_STANDBY", "BLANKET_MOBILE_VAN_DISPATCH"])
    elif cold == ColdWaveSeverity.SEVERE_COLD_WAVE:
        actions.extend(["EMERGENCY_SHELTER_OPEN_ALL", "MOBILE_HEATING_VAN_DISPATCH", "HIGH_RISK_PATROL"])

    if telemetry.grid_load_pct >= 90.0:
        actions.append("GRID_FEEDER_LOAD_BALANCE_ALERT")
    return actions


class WinterGuardEngine:
    """Orchestrates telemetry ingestion, incident escalation, Bedrock advisories, and shelter locks."""

    def __init__(self, store: LocalAWSStore | LiveAWSStore | None = None):
        self.store = store or create_store()

    def seed_default_shelters(self) -> list[ShelterState]:
        return [self.store.upsert_shelter(s) for s in DEFAULT_DELHI_SHELTERS]

    def generate_advisory(
        self,
        telemetry: TelemetryIngest,
        grap: GrapStage,
        cold: ColdWaveSeverity,
        actions: list[str],
    ) -> AdvisoryOutput:
        live = invoke_aws_bedrock_optional(
            {
                "ward": telemetry.ward_name,
                "district": telemetry.district,
                "aqi": telemetry.aqi,
                "temp_c": telemetry.temp_c,
                "grap_stage": grap.value,
                "cold_wave": cold.value,
                "actions": actions,
            }
        )
        if isinstance(live, dict) and live.get("headline") and isinstance(live.get("actions"), list):
            return AdvisoryOutput(
                headline=str(live["headline"])[:200],
                grap_stage=grap,
                cold_wave=cold,
                actions=[str(a) for a in live["actions"]][:8],
                source="bedrock",
            )
        headline = (
            f"{telemetry.ward_name} ({telemetry.district}): AQI {telemetry.aqi} [{grap.value}], "
            f"Temp {telemetry.temp_c:.1f}C [{cold.value}]"
        )
        self.store.record_event("BEDROCK", "AdvisorySynthesized", {"ward_id": telemetry.ward_id, "source": "deterministic-fallback"})
        return AdvisoryOutput(
            headline=headline,
            grap_stage=grap,
            cold_wave=cold,
            actions=actions or ["MONITOR_NOMINAL"],
            source="deterministic-fallback",
        )

    def ingest_telemetry(
        self,
        telemetry: TelemetryIngest,
        idempotency_key: str,
        *,
        simulate_dispatch_failure: bool = False,
    ) -> IncidentRecord:
        payload_dict = telemetry.model_dump()
        p_hash = stable_payload_hash(payload_dict)

        existing = self.store.get_incident_by_key(idempotency_key, p_hash)
        if existing is not None:
            return existing

        grap = classify_grap_stage(telemetry.aqi)
        cold = classify_cold_wave(telemetry.temp_c, telemetry.temp_departure_c)
        risk = compute_risk_score(telemetry, grap, cold)
        actions = derive_actions(grap, cold, telemetry)
        advisory = self.generate_advisory(telemetry, grap, cold, actions)

        incident_id = f"inc-{uuid.uuid4().hex[:10]}"
        now = utc_now_iso()
        initial_status = "OPEN"
        record = IncidentRecord(
            incident_id=incident_id,
            idempotency_key=idempotency_key,
            ward_id=telemetry.ward_id,
            ward_name=telemetry.ward_name,
            district=telemetry.district,
            aqi=telemetry.aqi,
            temp_c=telemetry.temp_c,
            grap_stage=grap,
            cold_wave=cold,
            risk_score=risk,
            actions=actions,
            advisory=advisory,
            status=initial_status,
            replayed=False,
            created_at=now,
        )
        committed = self.store.put_incident(record, p_hash)
        if committed.replayed:
            return committed

        self.store.archive_s3_snapshot(
            f"telemetry/{telemetry.ward_id}/{incident_id}.json",
            {"incident_id": incident_id, "telemetry": payload_dict, "risk_score": risk, "created_at": now},
        )

        if grap in (GrapStage.STAGE_III, GrapStage.STAGE_IV) or cold != ColdWaveSeverity.NONE or telemetry.grid_load_pct >= 90.0:
            if simulate_dispatch_failure:
                self.store.enqueue_sqs("dlq", {"incident_id": incident_id, "reason": "downstream_webhook_timeout_after_3_retries"})
                self.store.update_incident_status(incident_id, "DLQ")
                return committed.model_copy(update={"status": "DLQ"})
            self.store.enqueue_sqs(
                "alerts",
                {"incident_id": incident_id, "ward_id": telemetry.ward_id, "grap_stage": grap.value, "cold_wave": cold.value},
            )
            self.store.update_incident_status(incident_id, "DISPATCHED")
            return committed.model_copy(update={"status": "DISPATCHED"})

        return committed

    def allocate_shelter_beds(self, req: ShelterAllocateRequest, max_retries: int = 8) -> ShelterAllocateResult:
        """Optimistically allocates shelter beds using version compare-and-set with zero over-allocation."""
        retries = 0
        while retries <= max_retries:
            current = self.store.get_shelter(req.shelter_id)
            if current is None:
                return ShelterAllocateResult(
                    allocated=False,
                    shelter_id=req.shelter_id,
                    beds_requested=req.beds,
                    available_beds=0,
                    version=0,
                    retries_taken=retries,
                    message="Shelter not found",
                )
            if current.available_beds < req.beds:
                return ShelterAllocateResult(
                    allocated=False,
                    shelter_id=req.shelter_id,
                    beds_requested=req.beds,
                    available_beds=current.available_beds,
                    version=current.version,
                    retries_taken=retries,
                    message="Insufficient beds available",
                )
            updated = self.store.compare_and_allocate_beds(req.shelter_id, req.beds, current.version)
            if updated is not None:
                self.store.record_event(
                    "DYNAMODB",
                    "ShelterBedsAllocated",
                    {
                        "shelter_id": updated.shelter_id,
                        "beds": req.beds,
                        "remaining": updated.available_beds,
                        "version": updated.version,
                        "requester": req.requester,
                    },
                )
                return ShelterAllocateResult(
                    allocated=True,
                    shelter_id=updated.shelter_id,
                    beds_requested=req.beds,
                    available_beds=updated.available_beds,
                    version=updated.version,
                    retries_taken=retries,
                    message="Allocated",
                )
            retries += 1

        latest = self.store.get_shelter(req.shelter_id)
        return ShelterAllocateResult(
            allocated=False,
            shelter_id=req.shelter_id,
            beds_requested=req.beds,
            available_beds=latest.available_beds if latest else 0,
            version=latest.version if latest else 0,
            retries_taken=retries,
            message="Optimistic lock contention retry budget exhausted",
        )

    def run_scheduled_sweep(self) -> dict:
        """Simulates EventBridge 5-minute sweep checking shelter headroom and DLQ depth."""
        shelters = self.store.list_shelters()
        incidents = self.store.list_incidents(limit=200)
        dlq = self.store.list_sqs("dlq")
        low_shelters = [s.shelter_id for s in shelters if s.total_beds > 0 and (s.available_beds / s.total_beds) <= 0.15]
        summary = {
            "shelters_checked": len(shelters),
            "low_headroom_shelters": low_shelters,
            "open_or_dispatched_incidents": sum(1 for i in incidents if i.status in ("OPEN", "DISPATCHED")),
            "dlq_depth": len(dlq),
        }
        self.store.record_event("EVENTBRIDGE", "ScheduledWinterSweep", summary)
        return summary


__all__ = [
    "IdempotencyConflictError",
    "WinterGuardEngine",
    "classify_cold_wave",
    "classify_grap_stage",
    "compute_risk_score",
    "derive_actions",
]
