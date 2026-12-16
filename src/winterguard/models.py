"""Typed schemas for telemetry ingestion, GRAP classification, shelters, and AWS dispatch."""

from __future__ import annotations

from enum import Enum
from typing import Literal
from pydantic import BaseModel, Field


class GrapStage(str, Enum):
    NORMAL = "NORMAL"
    STAGE_I = "STAGE_I"
    STAGE_II = "STAGE_II"
    STAGE_III = "STAGE_III"
    STAGE_IV = "STAGE_IV"


class ColdWaveSeverity(str, Enum):
    NONE = "NONE"
    COLD_WAVE = "COLD_WAVE"
    SEVERE_COLD_WAVE = "SEVERE_COLD_WAVE"


class TelemetryIngest(BaseModel):
    ward_id: str = Field(..., min_length=2, max_length=64)
    ward_name: str = Field(..., min_length=2, max_length=120)
    district: str = Field(default="New Delhi", min_length=2, max_length=80)
    aqi: int = Field(..., ge=0, le=999)
    pm25: float = Field(..., ge=0.0, le=1500.0)
    temp_c: float = Field(..., ge=-20.0, le=55.0)
    temp_departure_c: float = Field(default=0.0, ge=-25.0, le=25.0)
    wind_kmh: float = Field(default=4.0, ge=0.0, le=150.0)
    vulnerable_count: int = Field(default=0, ge=0, le=500000)
    grid_load_pct: float = Field(default=65.0, ge=0.0, le=150.0)


class AdvisoryOutput(BaseModel):
    headline: str
    grap_stage: GrapStage
    cold_wave: ColdWaveSeverity
    actions: list[str]
    source: Literal["bedrock", "deterministic-fallback"] = "deterministic-fallback"


class IncidentRecord(BaseModel):
    incident_id: str
    idempotency_key: str
    ward_id: str
    ward_name: str
    district: str
    aqi: int
    temp_c: float
    grap_stage: GrapStage
    cold_wave: ColdWaveSeverity
    risk_score: float
    actions: list[str]
    advisory: AdvisoryOutput
    status: Literal["OPEN", "DISPATCHED", "DLQ", "RESOLVED"]
    replayed: bool = False
    created_at: str


class ShelterSeed(BaseModel):
    shelter_id: str = Field(..., min_length=2, max_length=64)
    name: str = Field(..., min_length=2, max_length=120)
    district: str = Field(..., min_length=2, max_length=80)
    total_beds: int = Field(..., ge=1, le=5000)
    available_beds: int = Field(..., ge=0, le=5000)
    heating_ready: bool = True
    air_purifier_ready: bool = False


class ShelterState(ShelterSeed):
    version: int = 1
    updated_at: str


class ShelterAllocateRequest(BaseModel):
    shelter_id: str = Field(..., min_length=2, max_length=64)
    beds: int = Field(default=1, ge=1, le=50)
    requester: str = Field(default="dispatch-unit", min_length=2, max_length=64)


class ShelterAllocateResult(BaseModel):
    allocated: bool
    shelter_id: str
    beds_requested: int
    available_beds: int
    version: int
    retries_taken: int
    message: str


class DispatchEvent(BaseModel):
    event_id: str
    channel: Literal["DYNAMODB", "SQS", "SQS_DLQ", "S3", "EVENTBRIDGE", "BEDROCK"]
    detail_type: str
    payload: dict
    created_at: str
