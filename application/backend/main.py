# -*- coding: utf-8 -*-
"""
AgriPulse Gia Lai - FastAPI Backend Application
Cung cấp toàn bộ REST API phục vụ Web GIS, Hệ thống Hỗ trợ Quyết định (DSS),
Khí tượng, Phân tích Big Data/ML và Quản trị hệ thống.
"""

from __future__ import annotations

import sys
import os
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.trustedhost import TrustedHostMiddleware
from fastapi.staticfiles import StaticFiles

from .config import (
    API_DESCRIPTION,
    API_TITLE,
    API_VERSION,
    APP_DIR,
    CORS_ORIGINS,
    LOGS_DIR,
    PROJECT_ROOT,
    ENVIRONMENT,
    ALLOWED_HOSTS,
    PUBLIC_MODE,
)
from .auth import authenticate, bootstrap_admin, require_admin, router as auth_router
from .mongodb import PyMongoError, close_database, get_database, initialize_database
from .multicrop import CROPS, PUBLIC_CROP_CODES, WATER, NOTICE, get_multicrop_store as get_store, json_safe
from .geocoding import router as geocoding_router
from .business import router as business_router
from .cultivation import router as cultivation_router
from .news import router as news_router, news_service
from .schemas import (
    AdminLoginRequest,
    AdminLoginResponse,
    HealthResponse,
    RotationResponse,
    EnvironmentResponse,
    GridPageResponse,
    MapResponse,
    GridAnalysisResponse,
    PolygonResponse,
    PolygonAnalysisRequest,
    RecommendationRequest,
)

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.update_open_meteo_forecast import update_forecasts, get_home_weather  # noqa: E402

app = FastAPI(
    title=API_TITLE,
    version=API_VERSION,
    description=API_DESCRIPTION,
    docs_url="/api/docs",
    redoc_url="/api/redoc",
    openapi_url="/api/openapi.json",
)
from .monitoring import MonitoringMiddleware
app.add_middleware(MonitoringMiddleware)
if ENVIRONMENT!='development':
    app.add_middleware(TrustedHostMiddleware,allowed_hosts=ALLOWED_HOSTS)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["ETag"],
)

# Quyền quản trị được đối chiếu từ tài khoản và phiên MongoDB mỗi request.
_verify_admin_token = require_admin
app.include_router(auth_router)
app.include_router(business_router)
app.include_router(cultivation_router)
app.include_router(news_router)
app.include_router(geocoding_router)


@app.get('/api/weather', tags=['Climate'])
def homepage_weather(latitude: float = Query(13.9833, ge=-90, le=90),
                     longitude: float = Query(108.0, ge=-180, le=180)):
    return get_home_weather(latitude, longitude)


@app.middleware("http")
async def redact_geocoding_query_from_access_log(request: Request, call_next):
    try:
        response = await call_next(request)
        if request.scope.get("path") == "/api/geocoding/search":
            response.headers["Cache-Control"] = "no-store"
        return response
    finally:
        if request.scope.get("path") == "/api/geocoding/search":
            request.scope["query_string"] = b""

CropCode = Literal["MZE", "GRD"]
WaterRegime = Literal["rainfed", "irrigated"]
_WEATHER_LOCK = threading.Lock()


@app.exception_handler(PyMongoError)
def handle_database_error(request: Request, error: PyMongoError):
    request.state.monitor_exception=type(error).__name__
    return JSONResponse(status_code=503, content={"detail": "Dịch vụ dữ liệu tạm thời không khả dụng."},
        headers={"Cache-Control": "no-store"})


@app.exception_handler(RequestValidationError)
async def handle_validation_error(request: Request, error: RequestValidationError):
    errors = [{"loc": list(item["loc"]), "type": item["type"], "msg": "Dữ liệu không hợp lệ."}
        for item in error.errors()]
    return JSONResponse(status_code=422, content={"detail": errors},
        headers={"Cache-Control": "no-store"})


class ApiRequestBoundary:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        if PUBLIC_MODE and scope['path'].startswith('/api/'):
            from .public_policy import public_route_allowed
            if not public_route_allowed(scope['path']):
                return await JSONResponse(status_code=403,
                    content={'detail': 'Chức năng này chưa được công bố trong phiên bản công khai.'},
                    headers={'Cache-Control': 'no-store'})(scope, receive, send)
        private = scope["path"].startswith(("/api/auth/", "/api/admin/", "/api/farm-areas",
            "/api/analysis-history", "/api/cultivation-plans", "/api/feedbacks"))
        async def safe_send(message):
            if private and message["type"] == "http.response.start":
                headers = [(k, v) for k, v in message.get("headers", []) if k.lower() != b"cache-control"]
                message = {**message, "headers": headers + [(b"cache-control", b"no-store")]}
            await send(message)
        if scope["method"] in ("POST", "PATCH", "PUT") and scope["path"].startswith("/api/"):
            payload, size = bytearray(), 0
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return
                size += len(message.get("body", b""))
                if size > 262144:
                    return await JSONResponse(status_code=413, content={"detail": "REQUEST_BODY_TOO_LARGE"})(scope, receive, safe_send)
                payload.extend(message.get("body", b""))
                if not message.get("more_body", False):
                    break
            sent = False
            async def replay():
                nonlocal sent
                if not sent:
                    sent = True
                    return {"type": "http.request", "body": bytes(payload), "more_body": False}
                return await receive()
            return await self.app(scope, replay, safe_send)
        return await self.app(scope, receive, safe_send)


app.add_middleware(ApiRequestBoundary)


@app.get("/api/rotations/{grid_id}", tags=["Calendar"], response_model=RotationResponse)
def get_rotations(grid_id: str = Path(..., pattern=r"^GL1K_[0-9]{6}$"), water_regime: WaterRegime = "rainfed"):
    store = get_store()
    gid = store.locate(grid_id=grid_id)
    return {"grid_id": gid, "rows": store.rotation_rows(gid, water_regime),
        "data_version": store.version, "notice": NOTICE}


@app.get("/api/metrics", tags=["Analytics & ML"])
def get_metrics() -> Dict[str, Any]:
    return get_store().metrics()


@app.get("/api/environment", tags=["GIS"], response_model=EnvironmentResponse)
def get_environment(lat: float = Query(..., ge=-90, le=90), lon: float = Query(..., ge=-180, le=180)):
    result = get_store().analyze(RecommendationRequest(lat=lat, lon=lon))
    return {key: result[key] for key in ("grid_id", "environment", "dss_decision_status",
        "lc_legal_caveat", "data_version")}



@app.on_event("startup")
def on_startup() -> None:
    if ENVIRONMENT!='development' and os.getenv('AGRIPULSE_BOOTSTRAP_ADMIN','').lower()=='true':
        raise RuntimeError('SERVER_ADMIN_BOOTSTRAP_FORBIDDEN')
    initialize_database()
    if ENVIRONMENT=='development':
        bootstrap_admin()
    if not PUBLIC_MODE:
        get_store()
    news_service.start()


@app.on_event("shutdown")
def on_shutdown() -> None:
    news_service.stop()
    close_database()


@app.get("/api/health", response_model=HealthResponse, tags=["System"])
def get_health() -> HealthResponse:
    if PUBLIC_MODE:
        get_database().command('ping')
        return HealthResponse(status='ok', service='AgriPulse Gia Lai Backend', version=API_VERSION,
            mode='PUBLIC', serving_cells_loaded=0, forecast_status='LIVE_WEATHER_SEPARATE', data_version=None)
    store = get_store()
    meta = store.get_forecast_status_meta()
    return HealthResponse(status="ok", service="AgriPulse Gia Lai Backend", version=API_VERSION,
        serving_cells_loaded=len(store.final), forecast_status="EXPIRED" if meta["is_expired"] else meta["overall_status"],
        forecast_last_updated_utc=meta["last_successful_update_utc"], data_version=meta["data_version"],
        spark_per_request=False, dss_data_version=store.version["id"], forecast_data_version=meta["data_version"])


@app.get("/api/summary", tags=["Overview"])
def get_summary() -> Dict[str, Any]:
    if PUBLIC_MODE:
        return {'scope': 'public_independent_features',
            'supported_crops': {code: CROPS[code] for code in PUBLIC_CROP_CODES},
            'water_regimes': WATER, 'spatial_analysis_available': False,
            'seasonal_recommendations_available': False}
    store = get_store()
    public_crops = {code: CROPS[code] for code in PUBLIC_CROP_CODES}
    public_suitability = store.suitability[store.suitability.crop_id.isin(PUBLIC_CROP_CODES)]
    return {"scope": "two_crop_dss", "supported_crops": public_crops, "water_regimes": WATER,
        "total_grid_cells": len(store.final), "total_suitability_scenarios": len(public_suitability),
        "decision_distribution": store.final.dss_decision_status.value_counts().to_dict(),
        "data_version": store.version, "notice": NOTICE, "profit_forecast_included": False}


@app.get("/api/regions", tags=["GIS"])
def get_regions() -> Dict[str, Any]:
    store = get_store()
    return {"geojson": store.districts_geojson, "districts": json_safe(store.final.groupby(
        ["district_id", "district_name", "province_name"], observed=True).size().reset_index(name="grid_count").to_dict("records")),
        "data_version": store.version}


@app.get("/api/map/grid.geojson", tags=["GIS"], response_model=MapResponse,
    responses={304: {"description": "GeoJSON unchanged; use the previously cached representation."}})
def get_map_grid_geojson(request: Request, crop_code: CropCode = "MZE", water_regime: WaterRegime = "rainfed"):
    payload, etag = get_store().map_response(crop_code, water_regime)
    headers = {"ETag": etag, "Cache-Control": "public, max-age=60"}
    supplied = {value.strip() for value in request.headers.get("if-none-match", "").split(",")}
    if etag in supplied or ("W/" + etag) in supplied or "*" in supplied:
        return Response(status_code=304, headers=headers)
    return Response(content=payload, media_type="application/json", headers=headers)


@app.get("/api/map/details.json", tags=["GIS"], response_model=GridPageResponse)
def get_map_details_json(crop_code: CropCode = "MZE", water_regime: WaterRegime = "rainfed",
        page: int = Query(1, ge=1, le=10000), limit: int = Query(1000, ge=1, le=5000)):
    return get_store().grid_list(crop_code, water_regime, page, limit)


@app.get("/api/map/monthly-summary", tags=["GIS"])
def get_map_monthly_summary() -> Dict[str, Any]:
    store = get_store()
    calendar = store.calendar[store.calendar.crop_id.isin(PUBLIC_CROP_CODES)]
    return {"scope": "two_crop_dss", "rows": json_safe(calendar.groupby(
        ["crop_id", "water_regime", "sowing_month", "calendar_evidence_status"], as_index=False, observed=True)
        .agg(mean_climate_score=("seasonal_climate_score", "mean")).to_dict("records")),
        "data_version": store.version}


@app.post("/api/analyze-polygon", tags=["DSS"], response_model=PolygonResponse)
def post_analyze_polygon(payload: PolygonAnalysisRequest) -> Dict[str, Any]:
    return get_store().polygon(payload.geometry, payload.water_regime, payload.crop_code)


@app.get("/api/grid", tags=["GIS"])
def get_grid_layer(crop_code: CropCode = "MZE", water_regime: WaterRegime = "rainfed",
    page: int = Query(1, ge=1, le=10000), limit: int = Query(1000, ge=1, le=5000),
    district_name: Optional[str] = Query(None, max_length=120), cluster_id: Optional[int] = Query(None, ge=0, le=3),
    min_lon: Optional[float] = Query(None, ge=-180, le=180), min_lat: Optional[float] = Query(None, ge=-90, le=90),
    max_lon: Optional[float] = Query(None, ge=-180, le=180), max_lat: Optional[float] = Query(None, ge=-90, le=90),
    ph_min: Optional[float] = Query(None, ge=0, le=14), ph_max: Optional[float] = Query(None, ge=0, le=14),
    slope_max: Optional[float] = Query(None, ge=0, le=90)) -> Dict[str, Any]:
    for lower, upper in ((min_lon, max_lon), (min_lat, max_lat), (ph_min, ph_max)):
        if lower is not None and upper is not None and lower > upper:
            raise HTTPException(status_code=422, detail="INVALID_FILTER_RANGE")
    return get_store().grid_list(crop_code, water_regime, page, limit, district_name, cluster_id,
        min_lon, min_lat, max_lon, max_lat, ph_min, ph_max, slope_max)


@app.get("/api/grid/{grid_id}", tags=["GIS"], response_model=GridAnalysisResponse)
def get_grid_detail(grid_id: str = Path(..., pattern=r"^GL1K_[0-9]{6}$"), water_regime: WaterRegime = "rainfed") -> Dict[str, Any]:
    return get_store().analyze(RecommendationRequest(grid_id=grid_id, water_regime=water_regime))


@app.get("/api/climate/{grid_id}", tags=["Climate"])
def get_climate(grid_id: str = Path(..., pattern=r"^GL1K_[0-9]{6}$"), water_regime: WaterRegime = "rainfed") -> Dict[str, Any]:
    store = get_store()
    gid = store.locate(grid_id=grid_id)
    row = store.grid_by_id[gid]
    station = store.find_nearest_om_station(row["centroid_lat"], row["centroid_lon"])
    return {"grid_id": gid, "climate_baseline": "2005-2020", "climate_cycle_scenarios":
        store.calendar_rows(gid, water_regime), "forecast_status": store.get_forecast_status_meta(),
        "forecast": store.get_station_forecast(station["station_id"]) if station else {"available": False},
        "forecast_affects_strategic_dss": False, "data_version": store.version,
        "water_balance_caveat": "P_total - ET0 is not exact irrigation demand."}


@app.get("/api/suitability/{grid_id}", tags=["DSS"], response_model=GridAnalysisResponse)
def get_suitability(grid_id: str = Path(..., pattern=r"^GL1K_[0-9]{6}$"), water_regime: WaterRegime = "rainfed") -> Dict[str, Any]:
    return get_store().analyze(RecommendationRequest(grid_id=grid_id, water_regime=water_regime))


@app.get("/api/calendar/{grid_id}", tags=["Calendar"])
def get_calendar(grid_id: str = Path(..., pattern=r"^GL1K_[0-9]{6}$"), crop_code: Optional[CropCode] = None,
        water_regime: WaterRegime = "rainfed") -> Dict[str, Any]:
    store = get_store()
    gid = store.locate(grid_id=grid_id)
    return {"grid_id": gid, "rows": store.calendar_rows(gid, water_regime, crop_code),
        "climate_baseline": "2005-2020", "proposed_windows_are_verified": False,
        "data_version": store.version}


@app.get("/api/clusters", tags=["Analytics & ML"])
def get_clusters() -> Dict[str, Any]:
    store = get_store()
    metrics = store.metrics()
    clusters = store.final[store.final.cluster_id >= 0]
    excluded = store.final[store.final.cluster_id < 0]
    return {"scope": "multicrop_6crops", "clusters": json_safe(clusters.groupby(
        ["cluster_id", "cluster_name_vi"], observed=True).size().reset_index(name="grid_count").to_dict("records")),
        "excluded_bucket": {"grid_count": len(excluded), "meaning": "Not assigned to a KMeans cluster"},
        "ml": metrics, "data_version": store.version}




@app.get("/api/data-quality", tags=["Data Quality"])
def get_data_quality() -> Dict[str, Any]:
    store = get_store()
    return {"scope": "multicrop_6crops", "decision_distribution": store.final.dss_decision_status.value_counts().to_dict(),
        "imputed_soil_grid_count": int(store.final.is_soil_imputed.sum()),
        "hard_excluded_grid_count": int(store.final.is_hard_excluded.sum()),
        "data_version": store.version, "notice": NOTICE}


@app.get("/api/data-sources", tags=["Data Center"])
def get_data_sources() -> Dict[str, Any]:
    store = get_store()
    return {"scope": "multicrop_6crops", "data_version": store.version,
        "sources": ["FAO GAEZ v5 HP0120", "NASA POWER 2005-2020", "SoilGrids", "SRTM", "ESA WorldCover 2021"],
        "project_archive_catalog": store.catalog, "catalog_scope": "Includes legacy sources; not all are multicrop features.",
        "audited_offline_methods": ["Hadoop HDFS", "Spark RDD", "Spark DataFrame", "SparkSQL"],
        "infrastructure_evidence": "reports/final_audit/02_hadoop_spark_report.md",
        "methodology": store.metrics(), "legacy_scope": "Archived for research reproducibility; not a recommendation fallback.",
        "spark_per_request": False, "notice": NOTICE}


@app.post("/api/recommendations", tags=["DSS"], response_model=GridAnalysisResponse)
def post_recommendations(payload: RecommendationRequest) -> Dict[str, Any]:
    return get_store().analyze(payload)


# ==============================================================================
# ADMIN ENDPOINTS (Trang 8 - Quản trị hệ thống có xác thực)
# ==============================================================================
@app.post("/api/admin/login", response_model=AdminLoginResponse, tags=["Admin"])
def admin_login(body: AdminLoginRequest, request: Request, response: Response) -> AdminLoginResponse:
    result = authenticate(body, request, response, admin_only=True)
    return AdminLoginResponse(**{key: result[key] for key in
        ("access_token", "username", "expires_in_sec")})

@app.get("/api/admin/status", tags=["Admin"])
def get_admin_status(admin_user: str = Depends(_verify_admin_token)) -> Dict[str, Any]:
    store = get_store()
    fc_meta = store.get_forecast_status_meta()

    log_tail: List[str] = []
    updater_log = LOGS_DIR / "weather_updater.log"
    if updater_log.exists():
        with open(updater_log, "r", encoding="utf-8", errors="ignore") as f:
            lines = f.readlines()
            log_tail = [ln.strip() for ln in lines[-25:]]

    return {
        "authenticated_as": admin_user,
        "server_time_utc": datetime.now(timezone.utc).isoformat(),
        "data_version": fc_meta["data_version"],
        "dss_data_version": store.version,
        "serving_layer_cells": len(store.df_grid),
        "forecast_status": fc_meta,
        "recent_weather_logs": log_tail,
        "security_note": "Thông tin cấu hình nhạy cảm, mật khẩu và cổng nội bộ Hadoop/Spark được ẩn khỏi API công khai.",
    }


@app.post("/api/admin/refresh-weather", tags=["Admin"])
def admin_refresh_weather(admin_user: str = Depends(_verify_admin_token)) -> Dict[str, Any]:
    if not _WEATHER_LOCK.acquire(blocking=False):
        raise HTTPException(status_code=409, detail="WEATHER_REFRESH_IN_PROGRESS")
    try:
        store = get_store()
        from .config import RAW_DIR
        metadata = store._load_json(RAW_DIR / "open_meteo/forecast_status.json", {})
        last = metadata.get("last_attempt_utc")
        if last:
            try:
                age = (datetime.now(timezone.utc) - datetime.fromisoformat(last.replace("Z", "+00:00"))).total_seconds()
                if 0 <= age < 300:
                    return {"status": "SKIPPED_COOLDOWN", "forecast_meta": store.get_forecast_status_meta()}
            except (ValueError, TypeError):
                pass
        result = update_forecasts(request_delay_sec=0.25, timeout_sec=12)
        db = get_database()
        user = db.users.find_one({"username": admin_user}, {"_id": 1})
        db.audit_logs.insert_one({"user_id": user["_id"], "action": "WEATHER_REFRESH",
            "created_at": datetime.now(timezone.utc)})
        safe = {key: value for key, value in result.items() if key != "stations"}
        safe["stations"] = [{key: value for key, value in row.items() if key in
            ("station_id", "status", "updated_at", "sha256")} for row in result.get("stations", [])]
        return {"status": result.get("overall_status", "FAILED"), "result": safe}
    finally:
        _WEATHER_LOCK.release()


# Phục vụ Frontend build tĩnh + SPA fallback cho React Router (trừ /api/*)
_FRONTEND_DIST = APP_DIR / "frontend" / "dist"
if _FRONTEND_DIST.exists():
    from fastapi.responses import FileResponse

    _ASSETS_DIR = _FRONTEND_DIST / "assets"
    if _ASSETS_DIR.exists():
        app.mount("/assets", StaticFiles(directory=str(_ASSETS_DIR)), name="frontend-assets")

    @app.get("/{full_path:path}", include_in_schema=False)
    def serve_spa(full_path: str):
        norm = full_path.lower().strip("/")
        blocked_prefixes = (".git", ".env", "src/", "config/", "deployment/", "notebooks/", "scripts/", "tests/", "data/", "logs/", "models/", "reports/", "..")
        if norm.startswith(blocked_prefixes) or "/.git" in norm or "/.env" in norm or ".." in full_path:
            raise HTTPException(status_code=404, detail="Not found")
        if full_path.startswith("api/"):
            raise HTTPException(status_code=404, detail="API endpoint not found")
        candidate = (_FRONTEND_DIST / full_path).resolve()
        try:
            candidate.relative_to(_FRONTEND_DIST.resolve())
        except ValueError:
            raise HTTPException(status_code=404, detail="Not found")
        if full_path and candidate.is_file():
            return FileResponse(str(candidate))
        return FileResponse(str(_FRONTEND_DIST / "index.html"))
