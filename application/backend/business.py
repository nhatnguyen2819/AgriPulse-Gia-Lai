# -*- coding: utf-8 -*-
"""Nghiệp vụ cá nhân và quản trị; mọi liên kết đều được kiểm tra quyền sở hữu."""

import hashlib
import json
import subprocess

from datetime import datetime, timezone
from typing import Any, Dict, Literal, Optional
from urllib.parse import urlsplit
from uuid import UUID, uuid4


import requests
from bson import BSON
from shapely.geometry import mapping
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError
from pymongo.write_concern import WriteConcern

from .auth import require_user
from .config import HDFS_WEB_URL
from .mongodb import get_database
from .multicrop import STATES, get_multicrop_store, json_safe, polygon_geometry
from .schemas import ActionResponse, AccountStatusResponse, AdminOverviewResponse, BusinessPage, BusinessRecord, RecommendationRequest

router = APIRouter(prefix="/api", tags=["Business"])
PlanState = Literal["DRAFT", "PLANNED", "IN_PROGRESS", "COMPLETED", "CANCELLED"]
FeedbackState = Literal["NEW", "REVIEWING", "RESOLVED"]


class Payload(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class AreaInput(Payload):
    name: str = Field(..., min_length=1, max_length=120, pattern=r"\S")
    geometry: Dict[str, Any]
    notes: str = Field("", max_length=2000)


class AreaUpdate(Payload):
    expected_version: int = Field(..., ge=1)
    name: Optional[str] = Field(None, min_length=1, max_length=120, pattern=r"\S")
    geometry: Optional[Dict[str, Any]] = None
    notes: Optional[str] = Field(None, max_length=2000)


class AnalysisInput(Payload):
    request_id: UUID
    area_id: Optional[UUID] = None
    parameters: RecommendationRequest = Field(default_factory=RecommendationRequest)


class ReanalysisInput(Payload):
    request_id: UUID


class PlanInput(Payload):
    area_id: UUID
    analysis_id: UUID
    crop_code: Literal["MZE", "GRD", "GRM", "SES", "SPO", "SOY"]
    water_regime: Literal["rainfed", "irrigated"]
    sowing_month: int = Field(..., ge=1, le=12)
    sowing_year: int = Field(..., ge=2020, le=2100)
    rotation_rule_id: Optional[str] = Field(None, pattern=r"^ROT_0[1-6]$")
    rotation_rank: Optional[int] = Field(None, ge=1, le=3)
    notes: str = Field("", max_length=2000)
    status: Literal["DRAFT", "PLANNED"] = "DRAFT"


class PlanUpdate(Payload):
    expected_version: int = Field(..., ge=1)
    notes: Optional[str] = Field(None, max_length=2000)
    crop_code: Optional[Literal["MZE", "GRD", "GRM", "SES", "SPO", "SOY"]] = None
    water_regime: Optional[Literal["rainfed", "irrigated"]] = None
    sowing_month: Optional[int] = Field(None, ge=1, le=12)
    sowing_year: Optional[int] = Field(None, ge=2020, le=2100)
    rotation_rule_id: Optional[str] = Field(None, pattern=r"^ROT_0[1-6]$")
    rotation_rank: Optional[int] = Field(None, ge=1, le=3)


class PlanTransition(Payload):
    expected_version: int = Field(..., ge=1)
    status: PlanState


class FeedbackInput(Payload):
    message: str = Field(..., min_length=1, max_length=4000)
    analysis_id: Optional[UUID] = None

    @field_validator("message")
    @classmethod
    def plain_text(cls, value):
        if not value.strip() or "<" in value or ">" in value:
            raise ValueError("PLAIN_TEXT_REQUIRED")
        return value.strip()


class FeedbackUpdate(Payload):
    expected_version: int = Field(..., ge=1)
    status: FeedbackState
    response: str = Field("", max_length=2000)

    @field_validator("response")
    @classmethod
    def plain_text(cls, value):
        if "<" in value or ">" in value:
            raise ValueError("PLAIN_TEXT_REQUIRED")
        return value.strip()


class AccountStatus(Payload):
    active: bool


def now():
    return datetime.now(timezone.utc)


def document(row):
    if row is None:
        raise HTTPException(status_code=404, detail="NOT_FOUND")
    return json_safe({**row, "_id": str(row["_id"])})


def owner(identity):
    return identity[0]["_id"]


def admin(identity):
    if identity[0]["role"] != "ADMIN":
        raise HTTPException(status_code=403, detail="ADMIN_REQUIRED")
    return owner(identity)


def owned(db, collection, key, user, session=None):
    return document(db[collection].find_one({"_id": str(key), "user_id": user}, session=session))


def audit(db, user, action, target, session=None):
    db.audit_logs.insert_one({"user_id": user, "action": action, "target_id": str(target), "created_at": now()}, session=session)


def transaction(callback):
    db = get_database()
    with db.client.start_session() as session:
        return session.with_transaction(lambda tx: callback(db, tx),
            write_concern=WriteConcern("majority"), max_commit_time_ms=5000)


def touch_area(db, key, user, session):
    # Cùng một document được khóa ghi cho tạo liên kết và xóa khu vực.
    row = db.farm_areas.find_one_and_update({"_id": str(key), "user_id": user, "deleted_at": {"$exists": False}},
        {"$inc": {"reference_version": 1}}, return_document=ReturnDocument.AFTER, session=session)
    return document(row)


def page_rows(db, collection, query, page, limit, projection=None):
    rows = db[collection].find(query, projection).sort([("created_at", -1), ("_id", -1)]).skip((page - 1) * limit).limit(limit)
    return {"data": [document(row) for row in rows], "total": db[collection].count_documents(query),
        "page": page, "limit": limit}


def check_geometry(geometry):
    store = get_multicrop_store()
    if geometry.get("type") == "Point":
        coordinates = geometry.get("coordinates")
        if not isinstance(coordinates, list) or len(coordinates) != 2:
            raise HTTPException(status_code=422, detail="INVALID_POINT")
        try:
            lon, lat = float(coordinates[0]), float(coordinates[1])
            store.locate(lat=lat, lon=lon)
            geometry = {"type": "Point", "coordinates": [lon, lat]}
        except (ValueError, TypeError):
            raise HTTPException(status_code=422, detail="INVALID_POINT")
    else:
        geometry = json.loads(json.dumps(mapping(polygon_geometry(geometry))))
        result = store.polygon(geometry, "rainfed")
        if result["covered_area_km2"] <= 0:
            raise HTTPException(status_code=422, detail="OUTSIDE_STUDY_AREA")
    return geometry


@router.post("/farm-areas", status_code=201, response_model=BusinessRecord, response_model_exclude_none=True)
def create_area(body: AreaInput, identity=Depends(require_user)):
    geometry = check_geometry(body.geometry)
    user, key, timestamp = owner(identity), str(uuid4()), now()
    row = {"_id": key, "user_id": user, "name": body.name.strip(), "geometry": geometry,
        "notes": body.notes, "created_at": timestamp, "updated_at": timestamp, "version": 1}
    def write(db, tx):
        db.farm_areas.insert_one(row, session=tx)
        audit(db, user, "AREA_CREATE", key, tx)
        return document(row)
    return transaction(write)


@router.get("/farm-areas", response_model=BusinessPage, response_model_exclude_none=True)
def list_areas(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    return page_rows(get_database(), "farm_areas", {"user_id": owner(identity), "deleted_at": {"$exists": False}}, page, limit)


@router.get("/farm-areas/{area_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def get_area(area_id: UUID, identity=Depends(require_user)):
    return owned(get_database(), "farm_areas", area_id, owner(identity))


@router.patch("/farm-areas/{area_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def update_area(area_id: UUID, body: AreaUpdate, identity=Depends(require_user)):
    values = body.model_dump(exclude_none=True, exclude={"expected_version"})
    if not values:
        raise HTTPException(status_code=422, detail="EMPTY_UPDATE")
    if "geometry" in values:
        values["geometry"] = check_geometry(values["geometry"])
    if "name" in values:
        values["name"] = values["name"].strip()
    user = owner(identity)
    def write(db, tx):
        touch_area(db, area_id, user, tx)
        row = db.farm_areas.find_one_and_update({"_id": str(area_id), "user_id": user,
            "version": body.expected_version}, {"$set": {**values, "updated_at": now()}, "$inc": {"version": 1}},
            return_document=ReturnDocument.AFTER, session=tx)
        if not row:
            raise HTTPException(status_code=409, detail="VERSION_CONFLICT")
        audit(db, user, "AREA_UPDATE", area_id, tx)
        return document(row)
    return transaction(write)


@router.delete("/farm-areas/{area_id}", response_model=ActionResponse, response_model_exclude_none=True)
def delete_area(area_id: UUID, expected_version: int = Query(..., ge=1), identity=Depends(require_user)):
    user = owner(identity)
    def write(db, tx):
        area = touch_area(db, area_id, user, tx)
        if area["version"] != expected_version:
            raise HTTPException(status_code=409, detail="VERSION_CONFLICT")
        for collection in ("analysis_history", "cultivation_plans"):
            if db[collection].find_one({"user_id": user, "area_id": str(area_id)}, {"_id": 1}, session=tx):
                raise HTTPException(status_code=409, detail="AREA_HAS_REFERENCES")
        db.farm_areas.update_one({"_id": str(area_id), "user_id": user},
            {"$set": {"deleted_at": now(), "updated_at": now()}, "$inc": {"version": 1}}, session=tx)
        audit(db, user, "AREA_ARCHIVE", area_id, tx)
        return {"status": "ARCHIVED"}
    return transaction(write)


def compute_analysis(body, user):
    params = body.parameters
    if body.area_id:
        area = owned(get_database(), "farm_areas", body.area_id, user)
        if area.get("deleted_at"):
            raise HTTPException(status_code=409, detail="AREA_ARCHIVED")
        if params.grid_id or params.lat is not None or params.lon is not None:
            raise HTTPException(status_code=422, detail="AREA_OR_LOCATION_REQUIRED")
        geometry = area["geometry"]
        if geometry["type"] == "Point":
            params = params.model_copy(update={"lon": geometry["coordinates"][0], "lat": geometry["coordinates"][1]})
            result = get_multicrop_store().analyze(params)
        else:
            result = get_multicrop_store().polygon(geometry, params.water_regime, params.crop_code)
        result["area_snapshot"] = {key: area[key] for key in ("_id", "name", "geometry", "version")}
        return result
    return get_multicrop_store().analyze(params)


@router.post("/analysis-history", status_code=201, response_model=BusinessRecord, response_model_exclude_none=True)
def save_analysis(body: AnalysisInput, identity=Depends(require_user)):
    user = owner(identity)
    canonical = body.model_dump(mode="json")
    digest = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    query = {"user_id": user, "request_id": str(body.request_id)}
    db = get_database()
    def replay(row):
        if row["request_digest"] != digest:
            raise HTTPException(status_code=409, detail="REQUEST_ID_CONFLICT")
        return document(row)
    previous = db.analysis_history.find_one(query)
    if previous:
        return replay(previous)
    result = compute_analysis(body, user)
    if len(BSON.encode({"result": result})) > 262144:
        raise HTTPException(status_code=413, detail="SNAPSHOT_LIMIT_256_KIB")
    timestamp, key = now(), str(uuid4())
    row = {"_id": key, **query, "request_digest": digest, "area_id": str(body.area_id) if body.area_id else None,
        "parameters": body.parameters.model_dump(mode="json"), "result": result, "data_version": result["data_version"],
        "created_at": timestamp, "updated_at": timestamp}
    def write(database, tx):
        if body.area_id:
            area = touch_area(database, body.area_id, user, tx)
            if area["version"] != result["area_snapshot"]["version"]:
                raise HTTPException(status_code=409, detail="AREA_CHANGED_DURING_ANALYSIS")
        existing = database.analysis_history.find_one(query, session=tx)
        if existing:
            return replay(existing)
        database.analysis_history.insert_one(row, session=tx)
        audit(database, user, "ANALYSIS_SAVE", key, tx)
        return document(row)
    try:
        return transaction(write)
    except DuplicateKeyError:
        return replay(db.analysis_history.find_one(query))


@router.get("/analysis-history", response_model=BusinessPage, response_model_exclude_none=True)
def list_analyses(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    return page_rows(get_database(), "analysis_history", {"user_id": owner(identity)}, page, limit,
        {"result": 0, "request_digest": 0})


@router.get("/analysis-history/{analysis_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def get_analysis(analysis_id: UUID, identity=Depends(require_user)):
    return owned(get_database(), "analysis_history", analysis_id, owner(identity))


@router.post("/analysis-history/{analysis_id}/reanalyze", status_code=201, response_model=BusinessRecord, response_model_exclude_none=True)
def reanalyze(analysis_id: UUID, body: ReanalysisInput, identity=Depends(require_user)):
    old = owned(get_database(), "analysis_history", analysis_id, owner(identity))
    return save_analysis(AnalysisInput(request_id=body.request_id, area_id=old.get("area_id"),
        parameters=RecommendationRequest(**old["parameters"])), identity)


@router.delete("/analysis-history/{analysis_id}", response_model=ActionResponse, response_model_exclude_none=True)
def delete_analysis(analysis_id: UUID, identity=Depends(require_user)):
    user = owner(identity)
    def write(db, tx):
        row = owned(db, "analysis_history", analysis_id, user, tx)
        if row.get("area_id"):
            touch_area(db, row["area_id"], user, tx)
        db.analysis_history.update_one({"_id": str(analysis_id), "user_id": user},
            {"$inc": {"reference_version": 1}}, session=tx)
        if db.cultivation_plans.find_one({"user_id": user, "analysis_id": str(analysis_id)}, {"_id": 1}, session=tx):
            raise HTTPException(status_code=409, detail="ANALYSIS_HAS_PLANS")
        if db.feedbacks.find_one({"user_id": user, "analysis_id": str(analysis_id)}, {"_id": 1}, session=tx):
            raise HTTPException(status_code=409, detail="ANALYSIS_HAS_FEEDBACK")
        db.analysis_history.delete_one({"_id": str(analysis_id), "user_id": user}, session=tx)
        audit(db, user, "ANALYSIS_DELETE", analysis_id, tx)
        return {"status": "DELETED"}
    return transaction(write)


def planning_basis(body, analysis):
    if (body.rotation_rule_id is None) != (body.rotation_rank is None):
        raise HTTPException(status_code=422, detail="ROTATION_RULE_AND_RANK_REQUIRED")
    result = analysis["result"]
    if body.water_regime != result["water_regime"]:
        raise HTTPException(status_code=422, detail="ANALYSIS_WATER_MISMATCH")
    crop = next((row for row in result["comparison"] if row.get("crop_id") == body.crop_code), None)
    if not crop:
        raise HTTPException(status_code=422, detail="CROP_NOT_IN_ANALYSIS")
    calendar = [row for row in result.get("calendar", []) if row["crop_id"] == body.crop_code and
        row["sowing_month"] == body.sowing_month and row["calendar_evidence_status"] == "VERIFIED_LOCAL_WINDOW"]
    if "whole_polygon_supported" in crop:
        eligible = crop["whole_polygon_supported"] and result.get("dss_decision_status") == STATES[0]
    else:
        eligible = result.get("dss_decision_status") == STATES[0] and crop.get("dss_actionable_score") is not None and crop["dss_actionable_score"] >= 45 and not crop["is_crop_hard_n"] and crop["gaez_class_raw"] != 8
    rotation = None
    if body.rotation_rule_id:
        rotation = next((r for r in result.get("rotations", []) if r["rule_id"] == body.rotation_rule_id and
            r["rotation_rank"] == body.rotation_rank and r["crop_1"] == body.crop_code and r["sow_m1"] == body.sowing_month), None)
        if not rotation:
            raise HTTPException(status_code=422, detail="ROTATION_NOT_VERIFIED_IN_SNAPSHOT")
    endorsed = bool(eligible and calendar)
    harvest_month = calendar[0]["harvest_month"] if calendar else None
    return {"dss_endorsed": endorsed, "harvest_month": harvest_month,
        "harvest_year": body.sowing_year + int(harvest_month < body.sowing_month) if harvest_month else None,
        "calendar_evidence_status": "VERIFIED_LOCAL_WINDOW" if calendar else "UNVERIFIED_DRAFT",
        "rotation": rotation, "notice": result["notice"]}


@router.post("/cultivation-plans", status_code=201, response_model=BusinessRecord, response_model_exclude_none=True)
def create_plan(body: PlanInput, identity=Depends(require_user)):
    user, key, timestamp = owner(identity), str(uuid4()), now()
    def write(db, tx):
        touch_area(db, body.area_id, user, tx)
        analysis = owned(db, "analysis_history", body.analysis_id, user, tx)
        db.analysis_history.update_one({"_id": str(body.analysis_id), "user_id": user},
            {"$inc": {"reference_version": 1}}, session=tx)
        if analysis.get("area_id") != str(body.area_id):
            raise HTTPException(status_code=422, detail="AREA_ANALYSIS_MISMATCH")
        basis = planning_basis(body, analysis)
        if body.status != "DRAFT" and not basis["dss_endorsed"]:
            raise HTTPException(status_code=409, detail="DSS_NOT_ENDORSED")
        row = {"_id": key, "user_id": user, "area_id": str(body.area_id), "farm_area_id": str(body.area_id),
            "analysis_id": str(body.analysis_id), "crop": body.crop_code,
            "plan": {**body.model_dump(mode="json"), **basis, "area_snapshot": analysis["result"].get("area_snapshot")}, "status": body.status,
            "data_version": analysis["data_version"], "created_at": timestamp, "updated_at": timestamp, "version": 1}
        db.cultivation_plans.insert_one(row, session=tx)
        audit(db, user, "PLAN_CREATE", key, tx)
        return document(row)
    return transaction(write)


@router.get("/cultivation-plans", response_model=BusinessPage, response_model_exclude_none=True)
def list_plans(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    return page_rows(get_database(), "cultivation_plans", {"user_id": owner(identity)}, page, limit)


@router.get("/cultivation-plans/{plan_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def get_plan(plan_id: UUID, identity=Depends(require_user)):
    return owned(get_database(), "cultivation_plans", plan_id, owner(identity))


@router.patch("/cultivation-plans/{plan_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def update_plan(plan_id: UUID, body: PlanUpdate, identity=Depends(require_user)):
    user = owner(identity)
    changes = body.model_dump(exclude_unset=True, exclude={"expected_version"})
    if not changes:
        raise HTTPException(status_code=422, detail="EMPTY_UPDATE")
    def write(db, tx):
        row = owned(db, "cultivation_plans", plan_id, user, tx)
        if row["version"] != body.expected_version or row["status"] not in ("DRAFT", "PLANNED"):
            raise HTTPException(status_code=409, detail="PLAN_UPDATE_CONFLICT")
        if set(changes) - {"notes"} and row["status"] != "DRAFT":
            raise HTTPException(status_code=409, detail="ONLY_DRAFT_SELECTION_CAN_CHANGE")
        values = {key: row["plan"].get(key) for key in PlanInput.model_fields}
        try:
            candidate = PlanInput(**{**values, **changes})
        except ValueError:
            raise HTTPException(status_code=422, detail="INVALID_PLAN_UPDATE") from None
        analysis = owned(db, "analysis_history", row["analysis_id"], user, tx)
        basis = planning_basis(candidate, analysis)
        updated = db.cultivation_plans.find_one_and_update({"_id": str(plan_id), "user_id": user,
            "version": body.expected_version}, {"$set": {"plan": {**row["plan"],
                **candidate.model_dump(mode="json"), **basis}, "crop": candidate.crop_code, "updated_at": now()},
                "$inc": {"version": 1}}, return_document=ReturnDocument.AFTER, session=tx)
        audit(db, user, "PLAN_UPDATE", plan_id, tx)
        return document(updated)
    return transaction(write)


@router.patch("/cultivation-plans/{plan_id}/status", response_model=BusinessRecord, response_model_exclude_none=True)
def transition_plan(plan_id: UUID, body: PlanTransition, identity=Depends(require_user)):
    user = owner(identity)
    transitions = {"DRAFT": ["PLANNED", "CANCELLED"], "PLANNED": ["IN_PROGRESS", "CANCELLED"],
        "IN_PROGRESS": ["COMPLETED", "CANCELLED"], "COMPLETED": [], "CANCELLED": []}
    def write(db, tx):
        row = owned(db, "cultivation_plans", plan_id, user, tx)
        if body.status not in transitions[row["status"]] or row["version"] != body.expected_version:
            raise HTTPException(status_code=409, detail="PLAN_STATE_CONFLICT")
        if body.status != "CANCELLED" and not row["plan"]["dss_endorsed"]:
            raise HTTPException(status_code=409, detail="DSS_NOT_ENDORSED")
        updated = db.cultivation_plans.find_one_and_update({"_id": str(plan_id), "user_id": user,
            "version": body.expected_version}, {"$set": {"status": body.status, "plan.status": body.status,
                "updated_at": now()}, "$inc": {"version": 1}}, return_document=ReturnDocument.AFTER, session=tx)
        audit(db, user, "PLAN_STATUS_" + body.status, plan_id, tx)
        return document(updated)
    return transaction(write)


@router.delete("/cultivation-plans/{plan_id}", response_model=ActionResponse, response_model_exclude_none=True)
def delete_plan(plan_id: UUID, expected_version: int = Query(..., ge=1), identity=Depends(require_user)):
    user = owner(identity)
    owned(get_database(), "cultivation_plans", plan_id, user)
    result = get_database().cultivation_plans.delete_one({"_id": str(plan_id), "user_id": user,
        "version": expected_version, "status": {"$in": ["DRAFT", "CANCELLED"]}})
    if not result.deleted_count:
        raise HTTPException(status_code=409, detail="PLAN_DELETE_CONFLICT")
    return {"status": "DELETED"}


@router.post("/feedbacks", status_code=201, response_model=BusinessRecord, response_model_exclude_none=True)
def create_feedback(body: FeedbackInput, identity=Depends(require_user)):
    user, key, timestamp = owner(identity), str(uuid4()), now()
    row = {"_id": key, "user_id": user, "analysis_id": str(body.analysis_id) if body.analysis_id else None,
        "message": body.message, "status": "NEW", "version": 1, "created_at": timestamp, "updated_at": timestamp}
    def write(db, tx):
        if body.analysis_id:
            owned(db, "analysis_history", body.analysis_id, user, tx)
            db.analysis_history.update_one({"_id": str(body.analysis_id), "user_id": user},
                {"$inc": {"reference_version": 1}}, session=tx)
        db.feedbacks.insert_one(row, session=tx)
        return document(row)
    return transaction(write)


@router.get("/feedbacks", response_model=BusinessPage, response_model_exclude_none=True)
def list_feedbacks(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    return page_rows(get_database(), "feedbacks", {"user_id": owner(identity)}, page, limit)


@router.get("/feedbacks/{feedback_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def get_feedback(feedback_id: UUID, identity=Depends(require_user)):
    return owned(get_database(), "feedbacks", feedback_id, owner(identity))


@router.get("/admin/feedbacks", response_model=BusinessPage, response_model_exclude_none=True)
def admin_feedbacks(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    admin(identity)
    return page_rows(get_database(), "feedbacks", {}, page, limit)


@router.patch("/admin/feedbacks/{feedback_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def process_feedback(feedback_id: UUID, body: FeedbackUpdate, identity=Depends(require_user)):
    user = admin(identity)
    def write(db, tx):
        previous = db.feedbacks.find_one({"_id": str(feedback_id)}, session=tx)
        if not previous:
            raise HTTPException(status_code=404, detail="FEEDBACK_NOT_FOUND")
        allowed = {"NEW": ("NEW", "REVIEWING", "RESOLVED"), "REVIEWING": ("REVIEWING", "RESOLVED"), "RESOLVED": ("RESOLVED",)}
        if body.status not in allowed[previous["status"]]:
            raise HTTPException(status_code=409, detail="FEEDBACK_STATE_CONFLICT")
        row = db.feedbacks.find_one_and_update({"_id": str(feedback_id), "version": body.expected_version},
            {"$set": {"status": body.status, "admin_response": body.response, "updated_at": now()},
                "$inc": {"version": 1}}, return_document=ReturnDocument.AFTER, session=tx)
        if not row:
            raise HTTPException(status_code=409, detail="FEEDBACK_UPDATE_CONFLICT")
        audit(db, user, "FEEDBACK_" + body.status, feedback_id, tx)
        return document(row)
    return transaction(write)


@router.get("/admin/users", response_model=BusinessPage, response_model_exclude_none=True)
def admin_users(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    admin(identity)
    return page_rows(get_database(), "users", {}, page, limit,
        {"password_hash": 0, "profile": 0})


@router.patch("/admin/users/{user_id}/status", response_model=AccountStatusResponse)
def admin_account_status(user_id: str, body: AccountStatus, identity=Depends(require_user)):
    actor = admin(identity)
    def write(db, tx):
        target = db.users.find_one({"_id": user_id}, session=tx)
        if not target:
            raise HTTPException(status_code=404, detail="USER_NOT_FOUND")
        if not body.active and target["role"] == "ADMIN":
            guard = db.users.find_one({"role": "ADMIN"}, sort=[("_id", 1)], session=tx)
            db.users.update_one({"_id": guard["_id"]}, {"$inc": {"access_revision": 1}}, session=tx)
            if db.users.count_documents({"role": "ADMIN", "active": True}, session=tx) <= 1 and target["active"]:
                raise HTTPException(status_code=409, detail="LAST_ACTIVE_ADMIN")
        db.users.update_one({"_id": user_id}, {"$set": {"active": body.active, "updated_at": now()},
            "$inc": {"auth_version": 1}}, session=tx)
        db.sessions.delete_many({"user_id": user_id}, session=tx)
        audit(db, actor, "USER_UNLOCK" if body.active else "USER_LOCK", user_id, tx)
        return {"id": user_id, "active": body.active}
    return transaction(write)


@router.get("/admin/overview", response_model=AdminOverviewResponse)
def admin_overview(identity=Depends(require_user)):
    admin(identity)
    db = get_database()
    store = get_multicrop_store()
    counts = {name: db[name].count_documents({}) for name in
        ("users", "sessions", "farm_areas", "analysis_history", "cultivation_plans", "feedbacks")}
    if HDFS_WEB_URL:
        endpoint = urlsplit(HDFS_WEB_URL)
        if endpoint.scheme not in ("http", "https") or not endpoint.hostname or endpoint.username or endpoint.password or endpoint.path or endpoint.query or endpoint.fragment:
            hdfs = "INVALID_HDFS_MONITOR_CONFIGURATION"
        else:
            try:
                with requests.Session() as connection:
                    connection.trust_env = False
                    response = connection.get(HDFS_WEB_URL + "/webhdfs/v1/agripulse/multicrop/dss",
                        params={"op": "GETFILESTATUS", "user.name": "nguyen"},
                        timeout=(2, 2), allow_redirects=False)
                payload = response.json() if response.status_code == 200 else None
                status = payload.get("FileStatus") if isinstance(payload, dict) else None
                valid = isinstance(status, dict) and status.get("type") == "DIRECTORY"
                hdfs = "DSS_PATH_READABLE" if valid else "UNAVAILABLE_OR_PATH_NOT_READABLE"
            except (requests.RequestException, ValueError):
                hdfs = "UNAVAILABLE_OR_TIMEOUT"
    else:
        try:
            result = subprocess.run(["wsl", "-d", "Ubuntu", "--",
                "/home/nguyen/bigdata/hadoop/bin/hdfs", "dfs", "-test", "-e", "/agripulse/multicrop/dss"],
                timeout=3, capture_output=True)
            hdfs = "DSS_PATH_READABLE" if result.returncode == 0 else "UNAVAILABLE_OR_PATH_NOT_READABLE"
        except (OSError, subprocess.TimeoutExpired):
            hdfs = "UNAVAILABLE_OR_TIMEOUT"
    return {"counts": counts,
        "active_users": db.users.count_documents({"active": True}),
        "active_sessions": db.sessions.count_documents({"expires_at": {"$gt": now()}}),
        "mongodb_ping": db.command("ping")["ok"], "hdfs_status": hdfs,
        "serving_loaded": len(store.final), "data_version": store.version,
        "quality": store.final.dss_decision_status.value_counts().to_dict()}


@router.get("/admin/audit-logs", response_model=BusinessPage, response_model_exclude_none=True)
def admin_audit_logs(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    admin(identity)
    return page_rows(get_database(), "audit_logs", {}, page, limit)

