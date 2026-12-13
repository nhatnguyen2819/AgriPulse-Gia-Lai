# -*- coding: utf-8 -*-
"""Nghiệp vụ cá nhân và quản trị; mọi liên kết đều được kiểm tra quyền sở hữu."""

import hashlib
import json
import subprocess

from datetime import datetime, timezone, timedelta
from functools import lru_cache
from typing import Any, Dict, Literal, Optional
from urllib.parse import urlsplit
from uuid import UUID, uuid4


import requests
from bson import BSON
from shapely.geometry import mapping
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError
from pymongo.write_concern import WriteConcern

from .auth import require_user, active_session_filter
from .config import HDFS_WEB_URL, ENVIRONMENT, PUBLIC_MODE
from .mongodb import get_database
from .multicrop import PUBLIC_CROP_CODES, CROPS, STATES, get_multicrop_store, json_safe, polygon_geometry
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
    title: str = Field('', max_length=160, pattern=r'^[^<>]*$')
    category: Literal['BUG','SUGGESTION','SUPPORT','OTHER'] = 'OTHER'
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


def analysis_document(row):
    record = document(row)
    result = record.get("result")
    if not isinstance(result, dict):
        return record
    result = dict(result)
    if isinstance(result.get("comparison"), list):
        result["comparison"] = [item for item in result["comparison"]
            if isinstance(item, dict) and item.get("crop_id") in PUBLIC_CROP_CODES]
    if isinstance(result.get("calendar"), list):
        result["calendar"] = [item for item in result["calendar"]
            if isinstance(item, dict) and item.get("crop_id") in PUBLIC_CROP_CODES]
    if isinstance(result.get("rotations"), list):
        result["rotations"] = [item for item in result["rotations"]
            if isinstance(item, dict) and item.get("crop_1") in PUBLIC_CROP_CODES
            and item.get("crop_2") in PUBLIC_CROP_CODES]
    recommendation = result.get("recommendation")
    if isinstance(recommendation, dict):
        if recommendation.get("top1_crop") not in PUBLIC_CROP_CODES:
            result["recommendation"] = None
        elif recommendation.get("top2_crop") not in PUBLIC_CROP_CODES:
            result["recommendation"] = {key: value for key, value in recommendation.items()
                if not key.startswith("top2_")}
    for key in tuple(result):
        if key.startswith(("top1_", "top2_")):
            del result[key]
    if result.get("scope") == "multicrop_6crops":
        result["scope"] = "two_crop_dss"
    record["result"] = result
    return record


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
        return analysis_document(row)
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
        return analysis_document(row)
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
    return analysis_document(owned(get_database(), "analysis_history", analysis_id, owner(identity)))


@router.post("/analysis-history/{analysis_id}/reanalyze", status_code=201, response_model=BusinessRecord, response_model_exclude_none=True)
def reanalyze(analysis_id: UUID, body: ReanalysisInput, identity=Depends(require_user)):
    old = owned(get_database(), "analysis_history", analysis_id, owner(identity))
    parameters = dict(old["parameters"])
    if parameters.get("crop_code") not in (*PUBLIC_CROP_CODES, "all"):
        parameters["crop_code"] = "all"
    return save_analysis(AnalysisInput(request_id=body.request_id, area_id=old.get("area_id"),
        parameters=RecommendationRequest(**parameters)), identity)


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


def notify_feedback(db, row, actor, tx):
    recipients=[row['user_id']] if actor!=row['user_id'] else [u['_id'] for u in db.users.find({'role':'ADMIN','active':True},{'_id':1},session=tx)]
    for recipient in recipients:
        db.notifications.insert_one({'_id':str(uuid4()),'user_id':recipient,'feedback_id':row['_id'],
            'message':'Phản hồi có cập nhật mới','read':False,'created_at':now(),
            'is_test':bool(row.get('is_test'))},session=tx)


@router.get('/notifications')
def notifications(identity=Depends(require_user)):
    db=get_database(); query={'user_id':owner(identity)}
    return {'data':[document(r) for r in db.notifications.find(query).sort('created_at',-1).limit(50)],
        'unread':db.notifications.count_documents({**query,'read':False})}


@router.post('/notifications/read')
def read_notifications(key: Optional[UUID] = None, identity=Depends(require_user)):
    query={'user_id':owner(identity)}
    if key: query['_id']=str(key)
    get_database().notifications.update_many(query,{'$set':{'read':True}})
    return {'status':'OK'}


class FeedbackMessage(Payload):
    expected_version: int = Field(ge=1)
    message: str = Field(min_length=1,max_length=2000,pattern=r'^[^<>]+$')


@router.post('/feedbacks/{feedback_id}/messages', response_model=BusinessRecord)
def supplement_feedback(feedback_id: UUID, body: FeedbackMessage, identity=Depends(require_user)):
    user=owner(identity)
    if not body.message.strip(): raise HTTPException(422,'EMPTY_MESSAGE')
    def write(db,tx):
        old=db.feedbacks.find_one({'_id':str(feedback_id),'user_id':user,'deleted_at':{'$exists':False}},session=tx)
        if not old: raise HTTPException(404,'NOT_FOUND')
        if (now()-old['updated_at'].replace(tzinfo=timezone.utc)).total_seconds()<3:
            raise HTTPException(429,'PLEASE_WAIT')
        row=db.feedbacks.find_one_and_update({'_id':str(feedback_id),'user_id':user,'version':body.expected_version},
            {'$set':{'status':'NEW' if old['status']=='RESOLVED' else old['status'],'updated_at':now()},
             '$inc':{'version':1},'$push':{'messages':{'sender':user,'role':'USER','message':body.message.strip(),'created_at':now()}}},
            return_document=ReturnDocument.AFTER,session=tx)
        if not row: raise HTTPException(409,'UPDATE_CONFLICT')
        notify_feedback(db,row,user,tx);audit(db,user,'FEEDBACK_SUPPLEMENT',feedback_id,tx)
        return document(row)
    return transaction(write)


@router.post("/feedbacks", status_code=201, response_model=BusinessRecord, response_model_exclude_none=True)
def create_feedback(body: FeedbackInput, identity=Depends(require_user)):
    user, key, timestamp = owner(identity), str(uuid4()), now()
    row = {"_id": key, "user_id": user, "analysis_id": str(body.analysis_id) if body.analysis_id else None,
        "message": body.message, "title": body.title, "category": body.category, "status": "NEW", "version": 1, "created_at": timestamp, "updated_at": timestamp,
        "is_test": bool(identity[0].get('is_test')), "messages": []}
    def write(db, tx):
        recent=db.feedbacks.count_documents({'user_id':user,'created_at':{'$gte':now()-timedelta(minutes=1)}},session=tx)
        if recent>=5: raise HTTPException(429,'PLEASE_WAIT')
        if body.analysis_id:
            owned(db, "analysis_history", body.analysis_id, user, tx)
            db.analysis_history.update_one({"_id": str(body.analysis_id), "user_id": user},
                {"$inc": {"reference_version": 1}}, session=tx)
        db.feedbacks.insert_one(row, session=tx)
        notify_feedback(db,row,user,tx)
        return document(row)
    return transaction(write)


@router.get("/feedbacks", response_model=BusinessPage, response_model_exclude_none=True)
def list_feedbacks(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    return page_rows(get_database(), "feedbacks", {"user_id": owner(identity),"deleted_at":{"$exists":False}}, page, limit)


@router.get("/feedbacks/{feedback_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def get_feedback(feedback_id: UUID, identity=Depends(require_user)):
    return document(get_database().feedbacks.find_one({'_id':str(feedback_id),'user_id':owner(identity),'deleted_at':{'$exists':False}}))


@router.get("/admin/feedbacks", response_model=BusinessPage, response_model_exclude_none=True)
def admin_feedbacks(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user), status: Optional[FeedbackState] = None, search: str = Query('',max_length=160)):
    admin(identity)
    import re
    db=get_database(); query={'deleted_at':{'$exists':False}}
    if status: query['status']=status
    if search:
        names=db.users.distinct('_id',{'username':{'$regex':re.escape(search),'$options':'i'}})
        query['$or']=[{'message':{'$regex':re.escape(search),'$options':'i'}},{'user_id':{'$in':names}}]
    result=page_rows(db, 'feedbacks', query, page, limit)
    for row in result['data']:
        sender=db.users.find_one({'_id':row['user_id']},{'username':1})
        row['sender_name']=sender['username'] if sender else 'Tài khoản không còn tồn tại'
    return result


@router.get('/admin/feedbacks/{feedback_id}', response_model=BusinessRecord)
def admin_feedback_detail(feedback_id: UUID, identity=Depends(require_user)):
    admin(identity)
    db=get_database();row=db.feedbacks.find_one({'_id':str(feedback_id),'deleted_at':{'$exists':False}})
    if not row:raise HTTPException(404,'FEEDBACK_NOT_FOUND')
    sender=db.users.find_one({'_id':row['user_id']},{'username':1})
    row['sender_name']=sender['username'] if sender else 'Tài khoản không còn tồn tại'
    return document(row)


@router.delete('/admin/feedbacks/{feedback_id}')
def delete_feedback(feedback_id: UUID, expected_version: int = Query(...,ge=1), identity=Depends(require_user)):
    actor=admin(identity)
    def write(db,tx):
        row=db.feedbacks.find_one_and_update({'_id':str(feedback_id),'version':expected_version,'deleted_at':{'$exists':False}},
            {'$set':{'deleted_at':now(),'deleted_by':actor},'$inc':{'version':1}},session=tx)
        if not row: raise HTTPException(409,'FEEDBACK_UPDATE_CONFLICT')
        audit(db,actor,'FEEDBACK_SOFT_DELETE',feedback_id,tx)
        return {'status':'DELETED'}
    return transaction(write)


@router.patch("/admin/feedbacks/{feedback_id}", response_model=BusinessRecord, response_model_exclude_none=True)
def process_feedback(feedback_id: UUID, body: FeedbackUpdate, identity=Depends(require_user)):
    user = admin(identity)
    def write(db, tx):
        previous = db.feedbacks.find_one({"_id": str(feedback_id),'deleted_at':{'$exists':False}}, session=tx)
        if not previous:
            raise HTTPException(status_code=404, detail="FEEDBACK_NOT_FOUND")
        allowed = {s: ('NEW','REVIEWING','RESOLVED') for s in ('NEW','REVIEWING','RESOLVED')}
        if body.status not in allowed[previous["status"]]:
            raise HTTPException(status_code=409, detail="FEEDBACK_STATE_CONFLICT")
        row = db.feedbacks.find_one_and_update({"_id": str(feedback_id), "version": body.expected_version,'deleted_at':{'$exists':False}},
            {"$set": {"status": body.status, "admin_response": body.response or previous.get('admin_response',''), "updated_at": now()},
                "$push": {"messages": {"sender": user, "role": "ADMIN", "message": body.response, "status": body.status, "created_at": now()}},
                "$inc": {"version": 1}}, return_document=ReturnDocument.AFTER, session=tx)
        if not row:
            raise HTTPException(status_code=409, detail="FEEDBACK_UPDATE_CONFLICT")
        audit(db, user, "FEEDBACK_" + body.status, feedback_id, tx)
        notify_feedback(db,row,user,tx)
        return document(row)
    return transaction(write)


@router.get("/admin/users", response_model=BusinessPage, response_model_exclude_none=True)
def admin_users(page: int = Query(1, ge=1, le=10000), limit: int = Query(10, ge=1, le=100), identity=Depends(require_user),
        search: str = Query('',max_length=64), role: Optional[Literal['USER','ADMIN']] = None, active: Optional[bool] = None):
    import re
    actor=admin(identity); db=get_database();query={}
    if search.strip():query['username']={'$regex':re.escape(search.strip()),'$options':'i'}
    if role is not None:query['role']=role
    if active is not None:query['active']=active
    result=page_rows(db,'users',query,page,limit,{'_id':1,'username':1,'role':1,'active':1,'created_at':1})
    active_admins=db.users.count_documents({'role':'ADMIN','active':True})
    for row in result['data']:
        row['can_lock']=row['_id']!=actor and not(row['role']=='ADMIN' and row['active'] and active_admins<=1)
    return result


@router.patch("/admin/users/{user_id}/status", response_model=AccountStatusResponse)
def admin_account_status(user_id: str, body: AccountStatus, identity=Depends(require_user)):
    actor = admin(identity)
    if user_id==actor and not body.active:
        raise HTTPException(status_code=403,detail='SELF_LOCK_FORBIDDEN')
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


_KNOWN_TEST_ACCOUNTS = tuple(f"agripulse_test{i:02d}" for i in range(1, 21))


def overview_attempt(read):
    try:
        return read()
    except (PyMongoError, HTTPException, OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def overview_count(facet, key):
    return facet[key][0]["value"] if facet.get(key) else 0


def overview_buckets(rows, allowed=None):
    values = {}
    for row in rows:
        key = row["_id"] if allowed is None or row["_id"] in allowed else "OTHER"
        values[key] = values.get(key, 0) + row["value"]
    return [{"key": key, "value": value} for key, value in values.items()]


def overview_aggregate(db, collection, pipeline):
    return list(db[collection].aggregate(pipeline, maxTimeMS=4000, allowDiskUse=True))


@lru_cache(maxsize=8)
def overview_research(version_id, water):
    store = get_multicrop_store()
    rows = store.suitability[(store.suitability.crop_id.isin(PUBLIC_CROP_CODES)) & (store.suitability.water_regime == water)]
    eligible = rows[(rows.dss_actionable_score >= 45) & rows.is_crop_hard_n.ne(True) & (rows.gaez_class_raw != 8)]
    eligible_ids = set(eligible.grid_id)
    final = store.final
    permitted = final.dss_decision_status.eq(STATES[0]) & final.grid_id.isin(eligible_ids)
    distribution = []
    for code in PUBLIC_CROP_CODES:
        counts = rows[rows.crop_id == code].dss_fao_class.value_counts(dropna=False).to_dict()
        distribution.append({"crop": code, "name": CROPS[code], **{key: int(counts.get(key, 0)) for key in ("S1", "S2", "S3", "N")},
            "unassessed": int(sum(value for key, value in counts.items() if key not in ("S1", "S2", "S3", "N")))})
    priorities = final.loc[permitted, "top1_crop_" + water].value_counts().to_dict()
    recommended = [{"key": code, "value": int(priorities.get(code, 0))} for code in PUBLIC_CROP_CODES]
    recommended.append({"key": "UNCLASSIFIED", "value": int(permitted.sum()) - sum(row["value"] for row in recommended)})
    return {"cells": len(final), "crops": {code: CROPS[code] for code in PUBLIC_CROP_CODES}, "water_regime": water,
        "provinces": sorted(final.province_name.dropna().unique().tolist()), "districts": int(final.district_name.nunique()),
        "suitability": distribution, "recommended": recommended,
        "cell_states": {"eligible": int(permitted.sum()), "restricted": int(final.dss_decision_status.eq(STATES[1]).sum()),
            "excluded": int(final.dss_decision_status.eq(STATES[2]).sum()),
            "unsuitable": int((final.dss_decision_status.eq(STATES[3]) | (final.dss_decision_status.eq(STATES[0]) & ~permitted)).sum())},
        "updated_at": store.version.get("registry_created_at"), "version": version_id}


def overview_diary(db, base, created, recorded, bucket, today):
    count = [{"$count": "value"}]
    facet = overview_aggregate(db, "cultivation_logs", [{"$match": base}, {"$facet": {
        "total": [{"$match": created}, *count],
        "participants": [{"$match": created}, {"$group": {"_id": "$user_id"}}, *count],
        "seasons": [{"$match": created}, {"$group": {"_id": {"user": "$user_id", "season": "$season_id"}}}, *count],
        "harvests": [{"$match": {**created, "stage": "HARVEST"}}, *count],
        "pests": [{"$match": {**created, "condition": "PESTS"}}, *count],
        "quality_all": [{"$match": {**created, "quality_flags.0": {"$exists": True}}}, *count],
        "incomplete_all": [{"$match": {**created, "quality_flags": "INCOMPLETE_HARVEST"}}, *count],
        "stages": [{"$match": created}, {"$group": {"_id": "$stage", "value": {"$sum": 1}}}],
        "conditions": [{"$match": created}, {"$group": {"_id": "$condition", "value": {"$sum": 1}}}],
        "by_crop": [{"$match": created}, {"$group": {"_id": {"user": "$user_id", "season": "$season_id"}, "crop": {"$first": "$crop_code"}}}, {"$group": {"_id": "$crop", "value": {"$sum": 1}}}],
        "trend": [{"$match": created}, {"$group": {"_id": bucket, "value": {"$sum": 1}}}, {"$sort": {"_id": 1}}],
        "consented": [{"$match": {**created, "research_consent": True}}, *count],
        "contributors": [{"$match": {**created, "research_consent": True}}, {"$group": {"_id": "$user_id"}}, *count],
        "quality": [{"$match": {**created, "research_consent": True, "quality_flags.0": {"$exists": True}}}, *count],
        "incomplete": [{"$match": {**created, "research_consent": True, "quality_flags": "INCOMPLETE_HARVEST"}}, *count],
        "yield_review": [{"$match": {**created, "research_consent": True, "quality_flags": "YIELD_REVIEW"}}, *count],
    }}])[0]
    production = overview_aggregate(db, "cultivation_logs", [{"$match": {**base, **recorded, "research_consent": True, "stage": "HARVEST", "production_kg": {"$type": "number"}}},
        {"$sort": {"updated_at": -1}}, {"$group": {"_id": {"user": "$user_id", "season": "$season_id", "round": {"$ifNull": ["$harvest_round", "$_id"]}}, "row": {"$first": "$$ROOT"}}},
        {"$group": {"_id": {"crop": "$row.crop_code", "basis": "$row.mass_basis", "moisture": "$row.moisture_pct"}, "kg": {"$sum": "$row.production_kg"}, "records": {"$sum": 1}}},
        {"$project": {"_id": 0, "crop": "$_id.crop", "basis": "$_id.basis", "moisture": "$_id.moisture", "kg": 1, "records": 1}}])
    in_period = {"$and": [{"$lte": ["$recorded_date", today]}, {"$gte": ["$recorded_date", recorded.get("recorded_date", {}).get("$gte", "0001-01-01")]}]}
    yields = overview_aggregate(db, "cultivation_logs", [{"$match": {**base, "research_consent": True, "stage": "HARVEST"}},
        {"$sort": {"updated_at": -1}}, {"$group": {"_id": {"user": "$user_id", "season": "$season_id", "round": {"$ifNull": ["$harvest_round", "$_id"]}}, "row": {"$first": "$$ROOT"}}}, {"$replaceRoot": {"newRoot": "$row"}},
        {"$group": {"_id": {"user": "$user_id", "season": "$season_id"}, "crop": {"$first": "$crop_code"},
            "areas": {"$addToSet": {"$ifNull": ["$harvest_area_m2", None]}}, "bases": {"$addToSet": {"basis": "$mass_basis", "moisture": "$moisture_pct"}},
            "kg": {"$sum": "$production_kg"}, "records": {"$sum": 1}, "latest": {"$max": "$recorded_date"},
            "complete": {"$sum": {"$cond": [{"$and": [{"$isNumber": "$production_kg"}, {"$isNumber": "$harvest_area_m2"}]}, 1, 0]}},
            "review": {"$sum": {"$cond": [{"$gt": [{"$size": {"$ifNull": ["$quality_flags", []]}}, 0]}, 1, 0]}}, "in_period": {"$max": {"$cond": [in_period, 1, 0]}}}},
        {"$match": {"in_period": 1, "review": 0, "latest": {"$lte": today}, "$expr": {"$and": [{"$eq": [{"$size": "$areas"}, 1]}, {"$eq": [{"$size": "$bases"}, 1]}, {"$eq": ["$complete", "$records"]}]}}},
        {"$set": {"area": {"$arrayElemAt": ["$areas", 0]}, "basis": {"$arrayElemAt": ["$bases", 0]}}},
        {"$match": {"area": {"$gt": 0}, "basis.basis": {"$in": ["fresh", "dry"]}}},
        {"$lookup": {"from": "cultivation_logs", "let": {"user": "$_id.user", "season": "$_id.season"}, "pipeline": [
            {"$match": {"research_consent": {"$ne": True}, "stage": "HARVEST", "$expr": {"$and": [{"$eq": ["$user_id", "$$user"]}, {"$eq": ["$season_id", "$$season"]}]}}}, {"$limit": 1}, {"$project": {"_id": 1}}], "as": "not_consented"}},
        {"$match": {"not_consented": {"$size": 0}}},
        {"$group": {"_id": {"crop": "$crop", "basis": "$basis.basis", "moisture": "$basis.moisture"}, "kg": {"$sum": "$kg"}, "area_m2": {"$sum": "$area"}, "seasons": {"$sum": 1}}},
        {"$project": {"_id": 0, "crop": "$_id.crop", "basis": "$_id.basis", "moisture": "$_id.moisture", "kg": 1, "area_m2": 1, "seasons": 1, "yield_t_ha": {"$divide": [{"$multiply": ["$kg", 10]}, "$area_m2"]}}}])
    diary = {key: overview_count(facet, key) for key in ("total", "participants", "seasons", "harvests", "pests", "quality_all", "incomplete_all")}
    allowed = {"stages": ("PREPARATION", "SOWING", "GROWTH", "FLOWERING", "CARE", "HARVEST"),
        "conditions": ("GOOD", "NORMAL", "POOR", "PESTS", "WEATHER", "OTHER"), "by_crop": PUBLIC_CROP_CODES}
    diary.update({key: overview_buckets(facet[key], allowed.get(key)) for key in ("stages", "conditions", "by_crop", "trend")})
    contribution = {key: overview_count(facet, key) for key in ("consented", "contributors", "quality", "incomplete", "yield_review")}
    contribution.update(production=production, yields=yields)
    return diary, contribution


@router.get("/admin/overview", response_model=AdminOverviewResponse)
def admin_overview(identity=Depends(require_user), period: Literal["today", "7d", "30d", "all"] = "30d",
        water_regime: Literal["rainfed", "irrigated"] = "rainfed",
        data_mode: Literal["production", "qa100", "all"] = "production"):
    admin(identity)
    checked = now()
    if ENVIRONMENT!='development' and data_mode!='production':
        raise HTTPException(403,'PRODUCTION_STATISTICS_ONLY')
    local = checked.astimezone(timezone(timedelta(hours=7)))
    days = {"today": 1, "7d": 7, "30d": 30}.get(period)
    start = (local.replace(hour=0, minute=0, second=0, microsecond=0)-timedelta(days=days-1)).astimezone(timezone.utc) if days else None
    created = {"created_at": {**({"$gte": start} if start else {}), "$lte": checked}}
    recorded = {"recorded_date": {**({"$gte": start.astimezone(timezone(timedelta(hours=7))).date().isoformat()} if start else {}), "$lte": local.date().isoformat()}}
    date_format = "%Y-%m-%d" if days else "%Y-%m"
    bucket = {"$dateToString": {"format": date_format, "date": "$created_at", "timezone": "Asia/Ho_Chi_Minh"}}
    count = [{"$count": "value"}]
    db = overview_attempt(get_database)
    mongo_ok = overview_attempt(lambda: db.command("ping")["ok"]) if db is not None else None
    test_query = {"$or": [{"username": {"$in": list(_KNOWN_TEST_ACCOUNTS)}}, {"is_test": True}]}
    qa_query = {"username": {"$regex": r"^agripulse_qa(?:0[0-9]{2}|1[0-9]{2})$"}, "role": "USER"}
    test_ids = overview_attempt(lambda: db.users.distinct("_id", test_query)) if mongo_ok else None
    accounts = activity = diary = contribution = feedback = None
    store = None if PUBLIC_MODE else overview_attempt(get_multicrop_store)
    research = overview_attempt(lambda: overview_research(store.version["id"], water_regime)) if store else None
    if mongo_ok and test_ids is not None:
        scope_query = {} if data_mode == "all" else qa_query if data_mode == "qa100" else {"username": {"$nin": list(_KNOWN_TEST_ACCOUNTS)}, "is_test": {"$ne": True}}
        scoped_ids = overview_attempt(lambda: db.users.distinct("_id", scope_query)) or []
        official = scope_query
        business_filter = {"user_id": {"$in": scoped_ids}, **({} if data_mode == "all" else {"is_test": True} if data_mode == "qa100" else {"is_test": {"$ne": True}})}
        def account_stats():
            facet = overview_aggregate(db, "users", [{"$facet": {
                "total": [{"$match": official}, *count], "test": [{"$match": {"$and": [official, test_query]}}, *count],
                "active_all": [{"$match": {**official, "active": True}}, *count],
                "locked_all": [{"$match": {**official, "active": False}}, *count],
                "active": [{"$match": {**official, "active": True}}, *count],
                "locked": [{"$match": {**official, "active": False}}, *count],
                "new": [{"$match": {**official, **created}}, *count],
                "trend": [{"$match": {**official, **created}}, {"$group": {"_id": bucket, "value": {"$sum": 1}}}, {"$sort": {"_id": 1}}]}}])[0]
            logins = overview_aggregate(db, "audit_logs", [{"$match": {"user_id": {"$in": scoped_ids}, **created, "action": "LOGIN"}}, {"$group": {"_id": "$user_id"}}, *count])
            return {"total": overview_count(facet, "total"), "test": overview_count(facet, "test"),
                "active_all": overview_count(facet, "active_all"), "locked_all": overview_count(facet, "locked_all"),
                "active": overview_count(facet, "active"), "locked": overview_count(facet, "locked"), "new": overview_count(facet, "new"),
                "login_users": logins[0]["value"] if logins else 0, "trend": overview_buckets(facet["trend"])}
        accounts = overview_attempt(account_stats)
        def analysis_stats():
            facet = overview_aggregate(db, "analysis_history", [{"$match": {**business_filter, **created}}, {"$facet": {
                "total": count, "trend": [{"$group": {"_id": bucket, "value": {"$sum": 1}}}, {"$sort": {"_id": 1}}],
                "regions": [{"$group": {"_id": "$result.district_name", "value": {"$sum": 1}}}, {"$sort": {"value": -1}}, {"$limit": 12}],
                "crops": [{"$group": {"_id": {"$cond": [{"$in": ["$parameters.crop_code", list(PUBLIC_CROP_CODES)+["all"]]}, "$parameters.crop_code", "UNCLASSIFIED"]}, "value": {"$sum": 1}}}]}}])[0]
            allowed_regions = set(store.final.district_name) if store is not None else set()
            regions = [{"key": r['_id'] if r['_id'] in allowed_regions else "UNCLASSIFIED", "value": r['value']} for r in facet['regions']]
            return {"saved_analyses": overview_count(facet, "total"), "trend": overview_buckets(facet["trend"]), "regions": regions, "crops": overview_buckets(facet["crops"]), "total_analysis_requests": None}
        activity = None if PUBLIC_MODE else overview_attempt(analysis_stats)
        diary_result = overview_attempt(lambda: overview_diary(db, {**business_filter, **({} if data_mode != "production" else {"data_origin": {"$ne": "TEST"}}), "crop_code": {"$in": list(PUBLIC_CROP_CODES)}}, created, recorded, bucket, local.date().isoformat()))
        if diary_result is not None:
            diary, contribution = diary_result
            if data_mode != "production":
                simulated = overview_aggregate(db, "cultivation_logs", [{"$match": {**business_filter, **created, "$or": [{"research_consent": True}, {"is_test": True,"qa_research_consent": True}]}}, {"$group": {"_id": "$user_id"}}, *count])
                contribution["contributors"] = simulated[0]["value"] if simulated else 0
        def feedback_stats():
            facet = overview_aggregate(db, "feedbacks", [{"$match": {**business_filter,'deleted_at':{'$exists':False}}}, {"$facet": {
                "total": [{"$match": created}, *count],
                "statuses": [{"$match": created}, {"$group": {"_id": "$status", "value": {"$sum": 1}}}],
                "trend": [{"$match": created}, {"$group": {"_id": bucket, "value": {"$sum": 1}}}, {"$sort": {"_id": 1}}],
                "pending_all": [{"$match": {**created, "status": "NEW"}}, *count]}}])[0]
            return {"total": overview_count(facet, "total"), "pending_all": overview_count(facet, "pending_all"), "statuses": overview_buckets(facet["statuses"], ("NEW", "REVIEWING", "RESOLVED")), "trend": overview_buckets(facet["trend"]), "categories": None}
        feedback = overview_attempt(feedback_stats)
    from .news import news_service
    from scripts.update_open_meteo_forecast import get_home_weather_status
    news = overview_attempt(news_service.status)
    weather = overview_attempt(get_home_weather_status)
    labels = {"FRESH": "Ho\u1ea1t \u0111\u1ed9ng b\u00ecnh th\u01b0\u1eddng", "STALE": "C\u1ea7n c\u1eadp nh\u1eadt", "UNAVAILABLE": "T\u1ea1m th\u1eddi gi\u00e1n \u0111o\u1ea1n", "UNKNOWN": "Ch\u01b0a x\u00e1c \u0111\u1ecbnh"}
    def status(key, label, state, updated=None):
        return {"key": key, "label": label, "state": state, "status": labels.get(state, labels["UNKNOWN"]), "updated_at": updated}
    system = [status("website", "D\u1ecbch v\u1ee5 website", "FRESH"), status("mongodb", "MongoDB", "FRESH" if mongo_ok else "UNAVAILABLE"),
        status("research", "D\u1eef li\u1ec7u nghi\u00ean c\u1ee9u", "FRESH" if research else ("UNKNOWN" if store else "UNAVAILABLE"), research.get("updated_at") if research else None),
        status("weather", "Th\u1eddi ti\u1ebft Open-Meteo", weather['state'] if weather else "UNKNOWN", weather.get('updated_at') if weather else None),
        status("news", "Tin t\u1ee9c n\u00f4ng nghi\u1ec7p", news['source_status'] if news and (news.get('last_attempt_at') or news.get('last_success_at')) else "UNKNOWN", news.get('last_success_at') if news else None)]
    if PUBLIC_MODE:
        system = [row for row in system if row['key'] != 'research']
    issues = [{"key": row["key"], "message": row["label"] + ": " + row["status"]} for row in system if row['state'] in ('STALE', 'UNAVAILABLE')]
    if feedback and feedback['pending_all']:
        issues.append({"key": "feedback", "message": f"{feedback['pending_all']} ph\u1ea3n h\u1ed3i ch\u01b0a x\u1eed l\u00fd"})
    if diary and diary['quality_all']:
        issues.append({"key": "quality", "message": f"{diary['quality_all']} nh\u1eadt k\u00fd c\u1ea7n ki\u1ec3m tra ch\u1ea5t l\u01b0\u1ee3ng"})
    required_groups = (accounts, diary, contribution, feedback) if PUBLIC_MODE else (accounts, activity, diary, contribution, feedback, research)
    sources_checked = all(group is not None for group in required_groups) and all(row['state'] != 'UNKNOWN' and row['state'] != 'UPDATING' for row in system)
    from .monitoring import observe, active
    for row in system:
        observe('source:'+row['key'],row['state'] in ('STALE','UNAVAILABLE'),
            'critical' if row['key'] in ('mongodb','research') else 'warning',
            row['label']+': '+row['status'],known=row['state'] not in ('UNKNOWN','UPDATING'))
    # Administrative counts are scoped to the selected dataset, not operational incidents.
    administrative=[]
    for key, value, message in (('feedback',feedback['pending_all'] if feedback else 0,'Phản hồi chưa xử lý'),
            ('quality',diary['quality_all'] if diary else 0,'Nhật ký cần kiểm tra chất lượng')):
        scoped_key=f'task:{data_mode}:{period}:{key}'
        observe(scoped_key,bool(value),'action',f'{value} {message.lower()}',
            known=feedback is not None if key=='feedback' else diary is not None,occurrences=value)
        administrative.extend(row for row in active() if row['key']==scoped_key)
    issues=[row for row in active() if row['kind']=='technical']+administrative
    counts = {"users": accounts['total']} if accounts else {}
    if activity is not None: counts['analysis_history'] = activity['saved_analyses']
    if feedback is not None: counts['feedbacks'] = feedback['total']
    return {"counts": counts, "active_users": accounts['active_all'] if accounts else None,
        "active_sessions": overview_attempt(lambda: db.sessions.count_documents(active_session_filter(checked))) if mongo_ok else None,
        "mongodb_ping": mongo_ok, "hdfs_status": "OFFLINE_NOT_CHECKED", "serving_loaded": research['cells'] if research else None,
        "data_version": {"id": research['version']} if research else {}, "quality": research['cell_states'] if research else {},
        "period": {"key": period, "start": start, "end": checked, "timezone": "Asia/Ho_Chi_Minh", "bucket": "day" if days else "month"},
        "accounts": accounts, "activity": activity, "diary": diary, "contribution": contribution, "feedback": feedback, "research": research,
        "system": system, "issues": issues, "sources_checked": sources_checked, "checked_at": checked, "supported_crops": {code: CROPS[code] for code in PUBLIC_CROP_CODES}}


@router.get("/admin/audit-logs", response_model=BusinessPage, response_model_exclude_none=True)
def admin_audit_logs(page: int = Query(1, ge=1, le=10000), limit: int = Query(20, ge=1, le=100), identity=Depends(require_user)):
    admin(identity)
    return page_rows(get_database(), "audit_logs", {}, page, limit)

