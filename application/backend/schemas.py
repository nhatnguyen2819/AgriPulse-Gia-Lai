# -*- coding: utf-8 -*-
"""Pydantic Schemas chuẩn hóa đầu vào / đầu ra cho tất cả các endpoint API."""

from datetime import datetime
from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, ConfigDict, Field


class HealthResponse(BaseModel):
    mode: Literal['RESEARCH', 'PUBLIC'] = 'RESEARCH'
    status: str
    service: str
    version: str
    serving_cells_loaded: int
    forecast_status: str
    forecast_last_updated_utc: Optional[str] = None
    data_version: Optional[int] = None
    spark_per_request: bool = False
    dss_data_version: Optional[str] = None
    forecast_data_version: Optional[int] = None




class AdminLoginRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=64)
    password: str = Field(..., min_length=1, max_length=128)


class AdminLoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    username: str
    expires_in_sec: int

# Đầu vào DSS chính thức sử dụng bảng multicrop, không tính lại trọng số.
class RecommendationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    grid_id: Optional[str] = Field(None, pattern=r"^GL1K_[0-9]{6}$")
    lat: Optional[float] = Field(None, ge=-90, le=90)
    lon: Optional[float] = Field(None, ge=-180, le=180)
    crop_code: Literal["MZE", "GRD", "all"] = "all"
    water_regime: Literal["rainfed", "irrigated"] = "rainfed"
    sowing_month: Optional[int] = Field(None, ge=1, le=12)
    land_use_type: Literal["unknown", "agricultural", "forest", "water", "protected", "urban"] = "unknown"


class PolygonAnalysisRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    geometry: Dict[str, Any]
    crop_code: Literal["MZE", "GRD", "all"] = "all"
    water_regime: Literal["rainfed", "irrigated"] = "rainfed"


class GridAnalysisResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    grid_id: str
    water_regime: Literal["rainfed", "irrigated"]
    dss_decision_status: Literal["RECOMMENDED_WITH_EVIDENCE", "RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION", "EXCLUDED_NO_CROPPING_DATA_OR_SLOPE", "NO_SUITABLE_CROP_BELOW_THRESHOLD"]
    confidence_tier: str
    coastal_ml_risk_flag: Optional[bool]
    lc_legal_caveat: str
    water_regime_guidance: str
    data_version: Dict[str, Any]
    comparison: List[Dict[str, Any]]
    recommendation: Optional[Dict[str, Any]]
    calendar: List[Dict[str, Any]]
    rotations: List[Dict[str, Any]]


class PolygonResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    polygon_area_km2: float
    covered_area_km2: float
    outside_study_area_km2: float
    intersection_cell_count: int
    area_by_decision_status_km2: Dict[str, float]
    comparison: List[Dict[str, Any]]
    data_version: Dict[str, Any]
    legal_parcel_area: bool


class BusinessRecord(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    id: str = Field(..., validation_alias="_id")
    user_id: Optional[str] = None


class BusinessPage(BaseModel):
    data: List[BusinessRecord]
    total: int
    page: int
    limit: int



class PublicUser(BaseModel):
    id: str
    email: Optional[str] = None
    username: str
    role: Literal["USER", "ADMIN"]
    profile: Dict[str, Any]


class AuthenticationResponse(BaseModel):
    access_token: Optional[str] = Field(None, repr=False)
    token_type: Literal["bearer", "cookie"]
    username: str
    expires_in_sec: int
    user: PublicUser


class SessionResponse(BaseModel):
    id: str
    created_at: datetime
    expires_at: Optional[datetime] = None
    current: bool


class ActionResponse(BaseModel):
    status: str
    reauthentication_required: Optional[bool] = None


class AccountStatusResponse(BaseModel):
    id: str
    active: bool


class AdminOverviewResponse(BaseModel):
    counts: Dict[str, int]
    active_users: Optional[int] = None
    active_sessions: Optional[int] = None
    mongodb_ping: Optional[float] = None
    hdfs_status: str
    serving_loaded: Optional[int] = None
    data_version: Dict[str, Any]
    quality: Dict[str, int]
    period: Dict[str, Any]
    accounts: Optional[Dict[str, Any]] = None
    activity: Optional[Dict[str, Any]] = None
    diary: Optional[Dict[str, Any]] = None
    contribution: Optional[Dict[str, Any]] = None
    feedback: Optional[Dict[str, Any]] = None
    research: Optional[Dict[str, Any]] = None
    system: List[Dict[str, Any]]
    issues: List[Dict[str, Any]]
    sources_checked: bool
    checked_at: datetime
    supported_crops: Dict[str, str]


class RotationResponse(BaseModel):
    grid_id: str
    rows: List[Dict[str, Any]]
    data_version: Dict[str, Any]
    notice: str


class EnvironmentResponse(BaseModel):
    grid_id: str
    environment: Dict[str, Any]
    dss_decision_status: str
    lc_legal_caveat: str
    data_version: Dict[str, Any]


class GridPageResponse(BaseModel):
    data: List[Dict[str, Any]]
    total: int
    page: int
    limit: int
    data_version: Dict[str, Any]


class MapResponse(BaseModel):
    type: Literal["FeatureCollection"]
    crop_code: Literal["MZE", "GRD"]
    water_regime: Literal["rainfed", "irrigated"]
    features: List[Dict[str, Any]]
    data_version: Dict[str, Any]
