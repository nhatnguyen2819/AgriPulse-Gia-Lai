# -*- coding: utf-8 -*-
"""
Kiểm thử toàn diện Backend FastAPI, DSS Engine và Bộ cập nhật Thời tiết trên dữ liệu thực tế.
"""
import os
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from application.backend.main import app  # noqa: E402
from src.decision_engine.dss_engine import DSSRequest, evaluate_dss  # noqa: E402
from scripts.update_open_meteo_forecast import update_forecasts  # noqa: E402
from application.backend.news import fetch_feed as news_live_fetch  # noqa: E402


@pytest.fixture(scope="module")
def client():
    from unittest.mock import patch
    from application.backend.news import FeedFailure
    # Regression không tự gọi nguồn RSS thật trong startup nền.
    with patch("application.backend.news.fetch_feed", side_effect=FeedFailure("OFFLINE_TEST")):
        with TestClient(app) as c:
            yield c


def test_health_and_summary(client):
    assert client.get("/api/health").json()["serving_cells_loaded"] == 22160
    data = client.get("/api/summary").json()
    assert set(data["supported_crops"]) == {"MZE", "GRD", "GRM", "SES", "SPO", "SOY"}
    assert set(data["water_regimes"]) == {"rainfed", "irrigated"}
    assert data["total_suitability_scenarios"] == 265920
    assert sum(data["decision_distribution"].values()) == 22160
    assert data["profit_forecast_included"] is False
    assert data["data_version"]["scope"] == "multicrop_6crops"


def test_regions_and_grid_cross_check(client):
    from application.backend.multicrop import get_multicrop_store
    store = get_multicrop_store()
    assert len(client.get("/api/regions").json()["districts"]) == 28
    result = client.get("/api/grid?district_name=Pleiku&crop_code=SES&water_regime=rainfed&limit=10").json()
    assert result["total"] > 0 and len(result["data"]) == 10
    for row in result["data"]:
        source = store.suitability[(store.suitability.grid_id == row["grid_id"]) &
            (store.suitability.crop_id == "SES") & (store.suitability.water_regime == "rainfed")].iloc[0]
        assert row["dss_actionable_score"] == source.dss_actionable_score or (
            row["dss_actionable_score"] is None and pd.isna(source.dss_actionable_score))
    assert client.get("/api/grid?min_lon=109&max_lon=108").status_code == 422


def test_detail_climate_suitability_calendar_endpoints(client):
    from application.backend.multicrop import get_multicrop_store
    store = get_multicrop_store()
    for gid in ("GL1K_010778", "GL1K_001039", "GL1K_011523", "GL1K_019476"):
        for water in ("rainfed", "irrigated"):
            response = client.get("/api/grid/" + gid + "?water_regime=" + water)
            assert response.status_code == 200
            data = response.json()
            source = store.grid_by_id[gid]
            assert len(data["comparison"]) == 6
            for key in ("dss_decision_status", "coastal_ml_risk_flag", "lc_legal_caveat", "water_regime_guidance"):
                assert data[key] == source[key]
            assert data["top1_crop_" + water] == source["top1_crop_" + water]
            if source["top1_rank_score_" + water] is not None:
                assert data["recommendation"]["top1_rank_score"] == source["top1_rank_score_" + water]
            else:
                assert data["recommendation"] is None
    assert client.get("/api/grid/GL1K_999999").status_code == 404
    calendar = client.get("/api/calendar/GL1K_011523?crop_code=GRD&water_regime=irrigated").json()["rows"]
    assert len(calendar) == 12
    assert any(row["sowing_month"] == 12 and row["harvest_month"] == 3 and row["crosses_year_end"] for row in calendar)
    assert all(row["representative_differs_from_grid"] for row in calendar)
    assert client.get("/api/climate/GL1K_010778").json()["forecast_affects_strategic_dss"] is False


def test_clusters_quality_sources_endpoints(client):
    data = client.get("/api/clusters").json()
    assert len(data["clusters"]) == 4
    assert all(row["cluster_id"] >= 0 for row in data["clusters"])
    assert sum(row["grid_count"] for row in data["clusters"]) + data["excluded_bucket"]["grid_count"] == 22160
    assert data["ml"]["r2_is_accuracy"] is False
    assert data["ml"]["ml_affects_dss_ranking"] is False
    assert len(data["ml"]["models"]) == 12
    assert data["ml"]["metrics"]
    assert "feature_group_ablation_val" in data["ml"]["experiments"]
    assert client.get("/api/data-quality").json()["hard_excluded_grid_count"] == 616
    assert client.get("/api/data-sources").json()["scope"] == "multicrop_6crops"


def test_dss_recommendations_and_edge_cases(client):
    from application.backend.multicrop import get_multicrop_store
    store = get_multicrop_store()
    final = store.final
    for state in final.dss_decision_status.unique():
        gid = final[final.dss_decision_status == state].iloc[0].grid_id
        response = client.post("/api/recommendations", json={"grid_id": gid})
        assert response.status_code == 200 and response.json()["dss_decision_status"] == state
        if state != "RECOMMENDED_WITH_EVIDENCE":
            assert response.json()["recommendation"] is None
    for mask in (store.suitability.is_water_body, store.suitability.is_nodata,
            store.suitability.slope_mean_deg > 25, store.suitability.is_soil_imputed,
            store.suitability.gaez_class_raw == 8,
            store.suitability.cultivability_status == "VERIFIED_BUILTUP_URBAN"):
        source = store.suitability[mask].iloc[0]
        result = client.post("/api/recommendations", json={"grid_id": source.grid_id,
            "water_regime": source.water_regime}).json()
        row = next(r for r in result["comparison"] if r["crop_id"] == source.crop_id)
        assert result["coastal_ml_risk_flag"] == store.grid_by_id[source.grid_id]["coastal_ml_risk_flag"]
        assert row["is_nodata"] == bool(source.is_nodata)
        assert row["is_soil_imputed"] == bool(source.is_soil_imputed)
        if source.gaez_class_raw == 8:
            assert not row["dss_actionable_score"] or row["dss_actionable_score"] < 45 or row["is_crop_hard_n"]
    outside = client.post("/api/recommendations", json={"lat": 21.03, "lon": 105.85})
    assert outside.status_code == 422 and outside.json()["detail"] == "OUTSIDE_STUDY_AREA"
    assert client.post("/api/recommendations", json={"grid_id": "GL1K_010778", "crop": "both"}).status_code == 422
    restricted = client.post("/api/recommendations", json={"grid_id": "GL1K_019476"}).json()
    assert restricted["recommendation"] is None and restricted["coastal_ml_risk_flag"] is True
    assert client.post("/api/recommendations", json={"grid_id": "GL1K_010778",
        "land_use_type": "forest"}).json()["recommendation"] is None
    # Archive engine remains reproducible, but is not called by the official API.
    assert evaluate_dss(DSSRequest(lat=21.03, lon=105.85), None, None)["status"] == "OUT_OF_BOUNDS"


def test_admin_auth_protection(client, auth_accounts):
    assert client.get("/api/admin/status").status_code == 401
    name = auth_accounts["admin_name"]
    password = auth_accounts["password"]
    assert client.post("/api/admin/login", json={"username": name, "password": "wrong"}).status_code == 401
    response = client.post("/api/admin/login", json={"username": name, "password": password})
    assert response.status_code == 200
    headers = {"Authorization": "Bearer " + response.json()["access_token"]}
    result = client.get("/api/admin/status", headers=headers)
    assert result.status_code == 200
    assert result.json()["authenticated_as"] == name
    assert result.json()["serving_layer_cells"] == 22160

def test_spa_deep_link_serving(client):
    """Kiểm tra phục vụ Frontend build tĩnh và SPA fallback khi tải trực tiếp các route con."""
    for path in ["/", "/calendar-climate", "/bigdata", "/admin", "/map", "/decision"]:
        r = client.get(path)
        assert r.status_code == 200, f"Route {path} returned {r.status_code}"
        assert "AgriPulse Gia Lai" in r.text


def test_security_blocks_internal_paths(client):
    """Không công khai .git, .env, mã nguồn nội bộ, cấu hình nhạy cảm hoặc data raw."""
    for blocked in ["/.git/HEAD", "/.git/config", "/.env", "/config/settings.json", "/src/decision_engine/dss_engine.py", "/data/raw/prices/agricultural_commodity_prices_2018_2024.csv"]:
        r = client.get(blocked)
        assert r.status_code == 404, f"Sensitive path {blocked} was not blocked (got {r.status_code})"


def test_map_geojson_and_12m_details(client):
    response = client.get("/api/map/grid.geojson?crop_code=SES&water_regime=irrigated")
    assert response.status_code == 200
    data = response.json()
    assert len(data["features"]) == 22160
    assert data["crop_code"] == "SES" and data["water_regime"] == "irrigated"
    assert all("score_maize" not in f["properties"] for f in data["features"])
    import hashlib
    from application.backend.multicrop import get_multicrop_store
    etag = response.headers["etag"]
    assert etag == '"' + hashlib.sha256(response.content).hexdigest() + '"'
    unchanged = client.get("/api/map/grid.geojson?crop_code=SES&water_regime=irrigated",
        headers={"If-None-Match": etag})
    assert unchanged.status_code == 304 and unchanged.content == b""
    assert unchanged.headers["etag"] == etag
    other = client.get("/api/map/grid.geojson?crop_code=MZE", headers={"If-None-Match": etag})
    assert other.status_code == 200 and other.headers["etag"] != etag
    cache = get_multicrop_store()._map_response.cache_info()
    assert cache.maxsize == 2 and cache.currsize <= 2
    details = client.get("/api/map/details.json?crop_code=SOY&limit=7&page=2").json()
    assert details["total"] == 22160 and len(details["data"]) == 7 and details["page"] == 2
    assert client.get("/api/map/monthly-summary").json()["scope"] == "multicrop_6crops"


def test_polygon_intersection_inside_outside_partial(client):
    from application.backend.multicrop import get_multicrop_store
    from shapely.geometry import mapping, box, MultiPolygon
    store = get_multicrop_store()
    geometries = [store.spatial_wgs[store.spatial_ids.index(gid)] for gid in ("GL1K_010778", "GL1K_019476")]
    geom = geometries[0]
    xmin, ymin, xmax, ymax = geom.bounds
    half = geom.intersection(box(xmin, ymin, (xmin + xmax) / 2, ymax))
    result = client.post("/api/analyze-polygon", json={"geometry": mapping(half)}).json()
    assert 0.40 < result["polygon_area_km2"] < 0.60
    assert result["covered_area_km2"] == pytest.approx(result["polygon_area_km2"], rel=1e-5)
    assert sum(result["area_by_decision_status_km2"].values()) == pytest.approx(result["covered_area_km2"])
    assert result["legal_parcel_area"] is False
    mixed = client.post("/api/analyze-polygon", json={"geometry": mapping(MultiPolygon(geometries))}).json()
    assert mixed["area_by_decision_status_km2"]["RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION"] > 0
    assert not any(row["whole_polygon_supported"] for row in mixed["comparison"])
    assert mixed["dss_decision_status"] is None
    assert client.post("/api/analyze-polygon", json={"geometry":{"type":"Point","coordinates":[108,14]}}).status_code == 422
    bow = {"type":"Polygon","coordinates":[[[108,14],[109,15],[108,15],[109,14],[108,14]]]}
    assert client.post("/api/analyze-polygon", json={"geometry":bow}).status_code == 422
    assert client.post("/api/analyze-polygon", json={"geometry":{"type":"Unknown","coordinates":[]}}).status_code == 422
    outside = client.post("/api/analyze-polygon", json={"geometry":{"type":"Polygon","coordinates":[[[105,21],[105.001,21],[105.001,21.001],[105,21.001],[105,21]]]}}).json()
    assert outside["covered_area_km2"] == 0
    assert client.post("/api/recommendations",content=b'{"lat":NaN,"lon":108}',headers={"Content-Type":"application/json"}).status_code == 422
    assert client.post("/api/recommendations",content=b'x'*262145,headers={"Content-Type":"application/json"}).status_code == 413


def test_weather_updater_fallback_when_api_fails():
    """Kiểm tra khi API Open-Meteo lỗi, updater giữ nguyên dữ liệu hợp lệ gần nhất và không sinh dữ liệu giả."""
    status_fp = PROJECT_ROOT / "data" / "raw" / "open_meteo" / "forecast_status.json"
    backup = status_fp.read_text(encoding="utf-8") if status_fp.exists() else None
    try:
        res = update_forecasts(api_url="http://127.0.0.1:59999/unreachable", request_delay_sec=0.0, timeout_sec=1)
        assert res["overall_status"] == "STALE_FALLBACK"
        assert res["updated_count"] == 0
        assert res["failed_count"] == 28
        fc_files = list((PROJECT_ROOT / "data" / "raw" / "open_meteo" / "forecast").glob("forecast_*.json"))
        assert len(fc_files) == 28
    finally:
        if backup is not None:
            status_fp.write_text(backup, encoding="utf-8")
        elif status_fp.exists():
            status_fp.unlink()

@pytest.fixture(scope="module")
def auth_accounts(client):
    if os.getenv("AGRIPULSE_AUTH_WRITE_TEST_APPROVED") != "true":
        pytest.skip("Explicit approval required for temporary Atlas authentication accounts.")
    import secrets
    from uuid import uuid4
    from unittest.mock import patch
    from application.backend.auth import bootstrap_admin
    from application.backend.mongodb import get_database

    db = get_database()
    assert db.name == "agripulse"
    prefix = "acceptance_" + uuid4().hex[:12]
    names = [prefix + suffix for suffix in ("_a", "_b", "_race1", "_race2", "_email1", "_email2", "_admin")]
    assert db.users.count_documents({"username": {"$in": names}}) == 0
    initial_ids = set(db.users.distinct("_id"))
    initial_collections = {name: set(db[name].distinct("_id")) for name in db.list_collection_names()}
    ids = set()
    password = secrets.token_urlsafe(24)
    created = {"prefix": prefix, "password": password, "db": db, "ids": ids}
    try:
        for label, username in zip(("A", "B"), names):
            response = client.post("/api/auth/register", json={
                "email": username + "@example.invalid", "username": username, "password": password})
            assert response.status_code == 201
            created[label] = response.json()
            ids.add(response.json()["id"])
        # Bootstrap is exercised only when there is no pre-existing administrator.
        if db.users.count_documents({"role": "ADMIN"}) == 0 and "bootstrap-admin" not in initial_ids:
            with patch.dict(os.environ, {
                "AGRIPULSE_BOOTSTRAP_ADMIN": "true",
                "AGRIPULSE_BOOTSTRAP_ADMIN_EMAIL": names[-1] + "@example.invalid",
                "AGRIPULSE_BOOTSTRAP_ADMIN_USERNAME": names[-1],
                "AGRIPULSE_BOOTSTRAP_ADMIN_PASSWORD": password,
            }):
                admin_id = bootstrap_admin()
                assert admin_id == "bootstrap-admin"
                ids.add(admin_id)
                assert bootstrap_admin() is None
            created["admin_name"] = names[-1]
        else:
            now = __import__("datetime").datetime.now(__import__("datetime").timezone.utc)
            from application.backend.auth import hash_password
            admin_id = str(uuid4())
            db.users.insert_one({"_id": admin_id, "username": names[-1],
                "email": names[-1] + "@example.invalid", "password_hash": hash_password(password),
                "role": "ADMIN", "active": True, "profile": {}, "created_at": now, "updated_at": now})
            ids.add(admin_id)
            created["admin_name"] = names[-1]
        yield created
    finally:
        # Exact, unique usernames were absent before this run; include racing registrations.
        ids.update(db.users.distinct("_id", {"username": {"$in": names}}))
        assert not ids.intersection(initial_ids)
        if ids:
            for collection in ("feedbacks", "cultivation_plans", "analysis_history", "farm_areas", "sessions", "audit_logs"):
                db[collection].delete_many({"user_id": {"$in": list(ids)},
                    "_id": {"$nin": list(initial_collections[collection])}})
            db.users.delete_many({"_id": {"$in": list(ids)}})
            for collection in initial_collections:
                assert set(db[collection].distinct("_id")) == initial_collections[collection]
            assert db.users.count_documents({"_id": {"$in": list(ids)}}) == 0
            assert db.sessions.count_documents({"user_id": {"$in": list(ids)}}) == 0
            assert db.audit_logs.count_documents({"user_id": {"$in": list(ids)}}) == 0
        assert set(db.users.distinct("_id")) == initial_ids


def test_mongodb_authentication_and_session_isolation(client, auth_accounts):
    from concurrent.futures import ThreadPoolExecutor
    from datetime import datetime, timedelta, timezone
    from application.backend.mongodb import get_client
    data = auth_accounts
    db, password = data["db"], data["password"]

    # Separate client addresses represent independent devices without modifying runtime throttling.
    devices = [TestClient(app, client=("127.0.0." + str(i), 50000)) for i in range(2, 10)]
    a1, a2, b1, admin, races, rate, changed, extra = devices
    import time
    import math
    import json
    login_timings = []
    def login(device, account, supplied=password):
        started = time.perf_counter()
        response = device.post("/api/auth/login", json={"username": account["username"], "password": supplied})
        login_timings.append((time.perf_counter() - started) * 1000)
        assert response.status_code == 200
        return {"Authorization": "Bearer " + response.json()["access_token"]}
    try:
        for body in (
            {"email": data["A"]["email"], "username": data["prefix"] + "_race1", "password": password},
            {"email": data["prefix"] + "_b2@example.invalid", "username": data["B"]["username"], "password": password},
        ):
            assert races.post("/api/auth/register", json=body).status_code == 409
        assert races.post("/api/auth/register", json={
            "email": data["prefix"] + "@example.invalid", "username": data["prefix"],
            "password": password, "role": "ADMIN"}).status_code == 422

        # Actual simultaneous writes: unique username and unique email are exercised separately.
        for suffixes, same_field in ((("_race1", "_race2"), "username"), (("_email1", "_email2"), "email")):
            bodies = [{"username": data["prefix"] + s, "email": data["prefix"] + s + "@example.invalid",
                "password": password} for s in suffixes]
            bodies[1][same_field] = bodies[0][same_field]
            with ThreadPoolExecutor(max_workers=2) as pool:
                replies = list(pool.map(lambda body: races.post("/api/auth/register", json=body), bodies))
            assert sorted(r.status_code for r in replies) == [201, 409]

        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(login, a1, data["A"]), pool.submit(login, a2, data["A"]), pool.submit(login, b1, data["B"])]
            ha1, ha2, hb = [f.result() for f in futures]
        assert len({ha1["Authorization"], ha2["Authorization"], hb["Authorization"]}) == 3
        with ThreadPoolExecutor(max_workers=3) as pool:
            calls = [(a1, ha1, data["A"]), (a2, ha2, data["A"]), (b1, hb, data["B"])]
            replies = list(pool.map(lambda row: row[0].get("/api/auth/me", headers=row[1]).json(), calls))
        assert [r["id"] for r in replies] == [data["A"]["id"], data["A"]["id"], data["B"]["id"]]

        for identity, headers in ((data["A"], ha1), (data["B"], hb)):
            rows = list(db.sessions.find({"user_id": identity["id"]}))
            assert all("token" not in r and "access_token" not in r for r in rows)
            assert all(len(r["token_hash"]) == 64 for r in rows)
            assert headers["Authorization"][7:] not in str(rows)
        profile = a1.patch("/api/auth/me", headers=ha1, json={
            "display_name": "Acceptance", "phone": "", "district": ""})
        assert profile.status_code == 200
        assert a2.get("/api/auth/me", headers=ha2).json()["profile"]["display_name"] == "Acceptance"
        assert b1.get("/api/auth/me", headers=hb).json()["profile"].get("display_name") != "Acceptance"
        assert a1.patch("/api/auth/me", headers=ha1, json={"display_name": "", "role": "ADMIN"}).status_code == 422

        bsession = b1.get("/api/auth/sessions", headers=hb).json()[0]["id"]
        assert a1.delete("/api/auth/sessions/" + bsession, headers=ha1).status_code == 404
        assert all(r["id"] != bsession for r in a1.get("/api/auth/sessions", headers=ha1).json())
        assert a1.get("/api/admin/status", headers=ha1).status_code == 403
        assert a1.post("/api/admin/login", json={"username": data["A"]["username"], "password": password}).status_code == 401

        assert a1.post("/api/auth/logout", headers=ha1).status_code == 200
        assert a1.get("/api/auth/me", headers=ha1).status_code == 401
        assert a2.get("/api/auth/me", headers=ha2).status_code == 200
        assert b1.get("/api/auth/me", headers=hb).status_code == 200
        other = login(extra, data["A"])
        other_id = next(r["id"] for r in extra.get("/api/auth/sessions", headers=other).json() if r["current"])
        assert a2.delete("/api/auth/sessions/" + other_id, headers=ha2).status_code == 200
        assert extra.get("/api/auth/me", headers=other).status_code == 401

        db.users.update_one({"_id": data["B"]["id"]}, {"$set": {"active": False}})
        assert b1.get("/api/auth/me", headers=hb).status_code == 401
        assert b1.post("/api/auth/login", json={"username": data["B"]["username"], "password": password}).status_code == 401
        db.users.update_one({"_id": data["B"]["id"]}, {"$set": {"active": True}})
        expired = login(extra, data["B"])
        digest = __import__("hashlib").sha256(expired["Authorization"][7:].encode()).hexdigest()
        db.sessions.update_one({"token_hash": digest}, {"$set": {"expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
        assert extra.get("/api/auth/me", headers=expired).status_code == 401
        assert extra.get("/api/auth/me", headers={"Authorization": "Bearer " + "x" * 43}).status_code == 401

        assert a2.post("/api/auth/change-password", headers=ha2,
            json={"current_password": password + "wrong", "new_password": password + "new"}).status_code == 401
        assert a2.post("/api/auth/change-password", headers=ha2,
            json={"current_password": password, "new_password": password + "new"}).status_code == 200
        assert a2.get("/api/auth/me", headers=ha2).status_code == 401
        assert changed.post("/api/auth/login", json={"username": data["A"]["username"], "password": password}).status_code == 401
        new1 = login(changed, data["A"], password + "new")
        new2 = login(extra, data["A"], password + "new")
        assert changed.post("/api/auth/logout-all", headers=new1).status_code == 200
        assert changed.get("/api/auth/me", headers=new1).status_code == 401
        assert extra.get("/api/auth/me", headers=new2).status_code == 401
        assert b1.get("/api/auth/me", headers=hb).status_code == 200

        for i in range(11):
            response = rate.post("/api/auth/login", json={"username": data["A"]["username"], "password": "incorrect"})
            assert response.status_code == (401 if i < 10 else 429)
        assert response.headers["retry-after"] == "60"

        indexes = {i["name"]: i for i in db.sessions.list_indexes()}
        assert indexes["expires_at_1"]["expireAfterSeconds"] == 0
        assert indexes["token_hash_1"]["unique"] is True
        assert db.users.index_information()["email_1"]["unique"] is True
        assert db.users.index_information()["username_1"]["unique"] is True
        assert get_client().options.pool_options.max_pool_size == 30
        schema = client.get("/api/openapi.json").json()
        assert schema["paths"]["/api/auth/me"]["get"]["security"]
        assert "HTTPBearer" in schema["components"]["securitySchemes"]
        restored = login(extra, data["A"], password + "new")
        assert extra.post("/api/auth/change-password", headers=restored,
            json={"current_password":password + "new","new_password":password}).status_code == 200
    finally:
        if login_timings:
            ordered = sorted(login_timings)
            print(json.dumps({"atlas_login_existing_scenarios": len(ordered),
                "max_concurrent_login_in_scenario": 3,
                "median_ms": round(ordered[math.ceil(len(ordered) * .5) - 1], 2),
                "p95_ms": round(ordered[math.ceil(len(ordered) * .95) - 1], 2),
                "p99_ms": round(ordered[math.ceil(len(ordered) * .99) - 1], 2)}))
        for device in devices:
            device.close()


def test_mongodb_unavailable_returns_safe_error(auth_accounts):
    import subprocess
    # Do not run startup against an unavailable database; exercise the actual auth route.
    code = """
from fastapi.testclient import TestClient
from application.backend.main import app
client = TestClient(app, raise_server_exceptions=False)
response = client.get('/api/auth/me', headers={'Authorization':'Bearer ' + 'x' * 43})
assert response.status_code == 503
assert 'mongodb' not in response.text.lower()
assert 'password' not in response.text.lower()
client.close()
print('UNAVAILABLE_DATABASE_HANDLED')
"""
    env = dict(os.environ, MONGODB_URI="mongodb://127.0.0.1:1/agripulse",
        PYTHONDONTWRITEBYTECODE="1", PYTHONIOENCODING="utf-8")
    result = subprocess.run([sys.executable, "-B", "-X", "utf8", "-c", code],
        cwd=PROJECT_ROOT, env=env, capture_output=True, text=True, timeout=25)
    assert result.returncode == 0, "Unavailable database route did not return the controlled 503."
    assert "UNAVAILABLE_DATABASE_HANDLED" in result.stdout


def test_multicrop_business_mongodb_ownership_and_replay(client, auth_accounts):
    from concurrent.futures import ThreadPoolExecutor
    from uuid import uuid4
    import copy
    from application.backend.multicrop import get_multicrop_store
    store = get_multicrop_store()
    db = auth_accounts["db"]
    password = auth_accounts["password"]
    devices = [TestClient(app, client=("127.0.1." + str(i), 50000)) for i in (1, 2, 3)]
    a, b, admin_client = devices
    def login(device, username):
        response = device.post("/api/auth/login", json={"username": username, "password": password})
        assert response.status_code == 200
        return {"Authorization": "Bearer " + response.json()["access_token"]}
    def point(gid):
        row = store.grid_by_id[gid]
        return {"type": "Point", "coordinates": [row["centroid_lon"], row["centroid_lat"]]}
    try:
        ha = login(a, auth_accounts["A"]["username"])
        hb = login(b, auth_accounts["B"]["username"])
        hm = login(admin_client, auth_accounts["admin_name"])
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(device.post, "/api/farm-areas", headers=header, json={
                "name": name, "geometry": point(gid)}) for device, header, name, gid in (
                (a, ha, "Acceptance A", "GL1K_010778"), (b, hb, "Acceptance B", "GL1K_011523"))]
            replies = [f.result() for f in futures]
        assert all(r.status_code == 201 for r in replies)
        area_a, area_b = [r.json() for r in replies]
        aid, bid = area_a["_id"], area_b["_id"]
        assert a.get("/api/farm-areas", headers=ha).json()["total"] == 1
        assert b.get("/api/farm-areas", headers=hb).json()["total"] == 1
        for method, kwargs in (("get", {}), ("patch", {"json":{"name":"Forbidden","expected_version":1}}),
                ("delete", {"params":{"expected_version":1}})):
            assert getattr(b, method)("/api/farm-areas/" + aid, headers=hb, **kwargs).status_code == 404
        assert a.post("/api/farm-areas", headers=ha, json={"name":"x","geometry":point("GL1K_010778"),
            "user_id":auth_accounts["B"]["id"]}).status_code == 422
        assert a.get("/api/farm-areas/not-an-id",headers=ha).status_code == 422

        body = {"request_id":str(uuid4()),"area_id":aid,"parameters":{"water_regime":"rainfed"}}
        with ThreadPoolExecutor(max_workers=2) as pool:
            saved = list(pool.map(lambda _: a.post("/api/analysis-history",headers=ha,json=body),range(2)))
        assert all(r.status_code == 201 for r in saved)
        assert saved[0].json()["_id"] == saved[1].json()["_id"]
        assert db.analysis_history.count_documents({"user_id":auth_accounts["A"]["id"],"request_id":body["request_id"]}) == 1
        history = saved[0].json()
        hid = history["_id"]
        snapshot = copy.deepcopy(history["result"])
        assert snapshot["grid_id"] == "GL1K_010778"
        assert snapshot["area_snapshot"]["geometry"] == point("GL1K_010778")
        assert snapshot["top1_crop_rainfed"] == store.grid_by_id["GL1K_010778"]["top1_crop_rainfed"]
        changed = {**body,"parameters":{"water_regime":"irrigated"}}
        assert a.post("/api/analysis-history",headers=ha,json=changed).status_code == 409
        assert a.post("/api/analysis-history",headers=ha,json={**body,"result":{"score":100}}).status_code == 422
        assert b.get("/api/analysis-history/" + hid,headers=hb).status_code == 404
        assert b.delete("/api/analysis-history/" + hid,headers=hb).status_code == 404
        assert a.delete("/api/farm-areas/" + aid,headers=ha,params={"expected_version":1}).status_code == 409

        crop = snapshot["recommendation"]["top1_crop"]
        window = next(row for row in snapshot["calendar"] if row["crop_id"]==crop and row["calendar_evidence_status"]=="VERIFIED_LOCAL_WINDOW")
        plan_body = {"area_id":aid,"analysis_id":hid,"crop_code":crop,"water_regime":"rainfed",
            "sowing_month":window["sowing_month"],"sowing_year":2027,"status":"DRAFT"}
        assert b.post("/api/cultivation-plans",headers=hb,json=plan_body).status_code == 404
        assert b.post("/api/cultivation-plans",headers=hb,json={**plan_body,"area_id":bid}).status_code == 404
        response = a.post("/api/cultivation-plans",headers=ha,json=plan_body)
        assert response.status_code == 201
        plan = response.json();pid=plan["_id"]
        assert plan["plan"]["dss_endorsed"] is True
        assert plan["plan"]["harvest_month"] == window["harvest_month"]
        assert b.get("/api/cultivation-plans/" + pid,headers=hb).status_code == 404
        assert b.patch("/api/cultivation-plans/" + pid,headers=hb,json={"notes":"x","expected_version":1}).status_code == 404
        assert b.delete("/api/cultivation-plans/" + pid,headers=hb,params={"expected_version":1}).status_code == 404
        assert a.patch("/api/cultivation-plans/" + pid + "/status",headers=ha,
            json={"expected_version":1,"status":"COMPLETED"}).status_code == 409
        plan = a.patch("/api/cultivation-plans/" + pid,headers=ha,json={"expected_version":1,
            "notes":"Acceptance notes","sowing_year":2028}).json()
        assert plan["plan"]["sowing_year"]==2028
        assert plan["plan"]["harvest_year"]==2028+int(window["harvest_month"]<window["sowing_month"])
        for state in ("PLANNED","IN_PROGRESS","COMPLETED"):
            response = a.patch("/api/cultivation-plans/" + pid + "/status",headers=ha,json={
                "expected_version":plan["version"],"status":state})
            assert response.status_code == 200
            plan=response.json()
        assert a.delete("/api/cultivation-plans/" + pid,headers=ha,params={"expected_version":plan["version"]}).status_code == 409
        assert a.delete("/api/analysis-history/" + hid,headers=ha).status_code == 409

        # Concurrent optimistic updates cannot silently overwrite one another.
        with ThreadPoolExecutor(max_workers=2) as pool:
            replies=list(pool.map(lambda name:a.patch("/api/farm-areas/"+aid,headers=ha,
                json={"expected_version":1,"name":name}),("First","Second")))
        assert sorted(r.status_code for r in replies)==[200,409]
        area = a.get("/api/farm-areas/"+aid,headers=ha).json()
        assert a.patch("/api/farm-areas/"+aid,headers=ha,json={"expected_version":area["version"],
            "geometry":point("GL1K_001039")}).status_code == 200
        new = a.post("/api/analysis-history/"+hid+"/reanalyze",headers=ha,json={"request_id":str(uuid4())})
        assert new.status_code==201 and new.json()["result"]["grid_id"]=="GL1K_001039"
        assert a.get("/api/analysis-history/"+hid,headers=ha).json()["result"]==snapshot
        assert a.get("/api/cultivation-plans/"+pid,headers=ha).json()["plan"]["area_snapshot"]["geometry"]==point("GL1K_010778")

        assert b.post("/api/feedbacks",headers=hb,json={"message":"x","analysis_id":hid}).status_code==404
        assert a.post("/api/feedbacks",headers=ha,json={"message":"<script>alert(1)</script>"}).status_code==422
        feedback=a.post("/api/feedbacks",headers=ha,json={"message":"Acceptance feedback","analysis_id":hid})
        assert feedback.status_code==201
        fid=feedback.json()["_id"]
        assert feedback.json()["status"]=="NEW"
        assert b.get("/api/feedbacks/"+fid,headers=hb).status_code==404
        assert a.get("/api/admin/feedbacks",headers=ha).status_code==403
        assert a.patch("/api/admin/feedbacks/"+fid,headers=ha,json={"status":"RESOLVED","expected_version":1}).status_code==403
        processed=admin_client.patch("/api/admin/feedbacks/"+fid,headers=hm,json={
            "status":"REVIEWING","expected_version":1,"response":"Acceptance response"})
        assert processed.status_code==200 and processed.json()["status"]=="REVIEWING"
        assert admin_client.patch("/api/admin/feedbacks/"+fid,headers=hm,json={
            "status":"RESOLVED","expected_version":2}).status_code==200
        assert a.get("/api/feedbacks/"+fid,headers=ha).json()["status"]=="RESOLVED"
        assert db.audit_logs.count_documents({"user_id":db.users.find_one({"username":auth_accounts["admin_name"]})["_id"],
            "action":"FEEDBACK_RESOLVED"})==1
        target=auth_accounts["B"]["id"]
        assert admin_client.patch("/api/admin/users/"+target+"/status",headers=hm,json={"active":False}).status_code==200
        assert b.get("/api/auth/me",headers=hb).status_code==401
        assert admin_client.patch("/api/admin/users/"+target+"/status",headers=hm,json={"active":True}).status_code==200
        assert b.get("/api/auth/me",headers=hb).status_code==401
        hb=login(b,auth_accounts["B"]["username"])
        admin_id=db.users.find_one({"username":auth_accounts["admin_name"]})["_id"]
        if db.users.count_documents({"role":"ADMIN","active":True})==1:
            assert admin_client.patch("/api/admin/users/"+admin_id+"/status",headers=hm,json={"active":False}).status_code==409
        audit=admin_client.get("/api/admin/audit-logs",headers=hm).json()
        assert audit["total"]>0
        assert "password_hash" not in str(audit) and "token_hash" not in str(audit)
        assert admin_client.get("/api/admin/overview",headers=hm).status_code==200
        assert b.delete("/api/farm-areas/"+bid,headers=hb,params={"expected_version":1}).status_code==200

        # Restricted land can only produce an explicitly unendorsed draft.
        restricted=a.post("/api/farm-areas",headers=ha,json={"name":"Restricted acceptance",
            "geometry":point("GL1K_019476")}).json()
        rh=a.post("/api/analysis-history",headers=ha,json={"request_id":str(uuid4()),
            "area_id":restricted["_id"]}).json()
        blocked={"area_id":restricted["_id"],"analysis_id":rh["_id"],"crop_code":"MZE",
            "water_regime":"rainfed","sowing_month":5,"sowing_year":2027,"status":"PLANNED"}
        assert a.post("/api/cultivation-plans",headers=ha,json=blocked).status_code==409
        draft=a.post("/api/cultivation-plans",headers=ha,json={**blocked,"status":"DRAFT"})
        assert draft.status_code==201 and draft.json()["plan"]["dss_endorsed"] is False
        draft_id=draft.json()["_id"]
        assert a.patch("/api/cultivation-plans/"+draft_id+"/status",headers=ha,
            json={"expected_version":1,"status":"PLANNED"}).status_code==409
        cancelled=a.patch("/api/cultivation-plans/"+draft_id+"/status",headers=ha,
            json={"expected_version":1,"status":"CANCELLED"}).json()
        assert a.delete("/api/cultivation-plans/"+draft_id,headers=ha,params={"expected_version":cancelled["version"]}).status_code==200
        assert a.delete("/api/analysis-history/"+rh["_id"],headers=ha).status_code==200
        assert a.delete("/api/farm-areas/"+restricted["_id"],headers=ha,params={"expected_version":1}).status_code==200
        schema=client.get("/api/openapi.json").json()
        assert schema["paths"]["/api/analysis-history"]["post"]["security"]
        assert schema["paths"]["/api/recommendations"]["post"]["responses"]["200"]["content"]["application/json"]["schema"]
    finally:
        for device in devices:device.close()


def test_weather_refresh_endpoint_real_provider(client, auth_accounts):
    if os.getenv("AGRIPULSE_WEATHER_WRITE_TEST_APPROVED")!="true":
        pytest.skip("Weather source update requires explicit approval.")
    from application.backend.multicrop import get_multicrop_store
    store=get_multicrop_store()
    login=client.post("/api/admin/login",json={"username":auth_accounts["admin_name"],
        "password":auth_accounts["password"]})
    assert login.status_code==200
    headers={"Authorization":"Bearer "+login.json()["access_token"]}
    response=client.post("/api/admin/refresh-weather",headers=headers)
    assert response.status_code==200
    data=response.json()
    assert data["status"] in ("FRESH","PARTIAL_STALE","STALE_FALLBACK","SKIPPED_COOLDOWN")
    if data["status"]!="SKIPPED_COOLDOWN":
        assert data["result"]["updated_count"]+data["result"]["failed_count"]==28
    result=client.get("/api/climate/GL1K_010778").json()
    assert result["forecast_affects_strategic_dss"] is False
    forecast=result["forecast"]
    if forecast["available"]:
        assert forecast["daily"]
    else:
        assert forecast["status"]=="EXPIRED_OR_UNAVAILABLE" and forecast["daily"]==[]


def test_multicrop_rotation_integrity_from_source(client):
    from application.backend.multicrop import get_multicrop_store
    store=get_multicrop_store()
    rows=store.rotations
    assert "ROT_07" not in set(rows.rule_id)
    assert set(rows.loc[rows.rule_id=="ROT_03","province_name"])=={"Bình Định"}
    assert set(rows.loc[rows.rule_id=="ROT_04","province_name"])=={"Gia Lai"}
    for row in rows.itertuples():
        first={(row.sow_m1-1+i)%12+1 for i in range(row.len_1)}
        second={(row.sow_m2-1+i)%12+1 for i in range(row.len_2)}
        assert not first.intersection(second)
        assert row.harv_m1==(row.sow_m1+row.len_1-2)%12+1
        assert row.harv_m2==(row.sow_m2+row.len_2-2)%12+1
    indexed=store.suitability.set_index(["grid_id","crop_id","water_regime"])
    for suffix in ("1","2"):
        keys=list(zip(rows.grid_id,rows["crop_"+suffix],rows["water_"+suffix]))
        selected=indexed.reindex(keys)
        assert len(selected)==len(rows)
        assert selected.dss_actionable_score.notna().all()
        assert selected.dss_actionable_score.ge(45).all()
        assert not selected.is_crop_hard_n.any()
        assert not selected.gaez_class_raw.eq(8).any()
    data=client.get("/api/rotations/GL1K_011523?water_regime=rainfed").json()
    assert data["rows"]


def test_polygon_business_verified_calendar(client, auth_accounts):
    from uuid import uuid4
    from shapely.geometry import mapping
    from application.backend.multicrop import get_multicrop_store
    store=get_multicrop_store()
    device=TestClient(app,client=("127.0.2.1",50000))
    try:
        response=device.post("/api/auth/login",json={"username":auth_accounts["A"]["username"],
            "password":auth_accounts["password"]})
        assert response.status_code==200
        headers={"Authorization":"Bearer "+response.json()["access_token"]}
        geom=store.spatial_wgs[store.spatial_ids.index("GL1K_010778")].buffer(-0.001)
        assert not geom.is_empty
        area=device.post("/api/farm-areas",headers=headers,json={"name":"Polygon acceptance",
            "geometry":mapping(geom)})
        assert area.status_code==201
        history=device.post("/api/analysis-history",headers=headers,json={
            "request_id":str(uuid4()),"area_id":area.json()["_id"]})
        assert history.status_code==201
        snapshot=history.json()["result"]
        assert snapshot["covered_area_km2"]==pytest.approx(snapshot["polygon_area_km2"],rel=1e-5)
        assert snapshot["calendar"]
        window=snapshot["calendar"][0]
        candidate=next(r for r in snapshot["comparison"] if r["crop_id"]==window["crop_id"])
        assert candidate["whole_polygon_supported"] is True
        plan=device.post("/api/cultivation-plans",headers=headers,json={
            "area_id":area.json()["_id"],"analysis_id":history.json()["_id"],"crop_code":window["crop_id"],
            "water_regime":"rainfed","sowing_month":window["sowing_month"],"sowing_year":2027,"status":"PLANNED"})
        assert plan.status_code==201
        assert plan.json()["plan"]["dss_endorsed"] is True
        assert plan.json()["plan"]["harvest_month"]==window["harvest_month"]
    finally:
        device.close()


def test_last_admin_concurrent_lock(client, auth_accounts):
    from concurrent.futures import ThreadPoolExecutor
    from datetime import datetime, timezone
    from uuid import uuid4
    from application.backend.auth import hash_password
    db=auth_accounts["db"]
    first=db.users.find_one({"username":auth_accounts["admin_name"]})
    assert first["_id"] in auth_accounts["ids"]
    if db.users.count_documents({"role":"ADMIN","active":True})!=1:
        pytest.skip("Cannot change unrelated administrator accounts for a last-admin race test.")
    second_id=str(uuid4())
    auth_accounts["ids"].add(second_id)
    username=auth_accounts["prefix"]+"_admin2"
    timestamp=datetime.now(timezone.utc)
    db.users.insert_one({"_id":second_id,"username":username,"email":username+"@example.invalid",
        "password_hash":hash_password(auth_accounts["password"]),"role":"ADMIN","active":True,
        "profile":{},"created_at":timestamp,"updated_at":timestamp})
    devices=[TestClient(app,client=("127.0.4."+str(i),50000)) for i in (1,2)]
    try:
        credentials=[]
        for device,name in zip(devices,(first["username"],username)):
            response=device.post("/api/auth/login",json={"username":name,"password":auth_accounts["password"]})
            assert response.status_code==200
            credentials.append({"Authorization":"Bearer "+response.json()["access_token"]})
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures=[pool.submit(device.patch,"/api/admin/users/"+uid+"/status",headers=header,
                json={"active":False}) for device,uid,header in zip(devices,(first["_id"],second_id),credentials)]
            responses=[f.result() for f in futures]
        assert sorted(r.status_code for r in responses)==[200,409]
        assert db.users.count_documents({"role":"ADMIN","active":True})==1
    finally:
        for uid in (first["_id"],second_id):
            db.users.update_one({"_id":uid},{"$set":{"active":True},"$inc":{"auth_version":1}})
        for device in devices:
            device.close()



def news_rss_fixture():
    # Mẫu XML kiểm thử cô lập; không phải dữ liệu được đưa vào cache live hoặc MongoDB.
    return b"""<rss version="2.0"><channel>
    <item><title>RSS A</title><link>https://nongnghiepmoitruong.vn/a.html?utm_source=rss</link>
    <description><![CDATA[<script>hidden</script><p>Metadata A</p><img src="http://127.0.0.1/private">]]></description>
    <pubDate>Wed, 02 Dec 2026 19:13:42 +0700</pubDate></item>
    <item><title>RSS A</title><link>http://www.nongnghiepmoitruong.vn/a.html#section</link>
    <pubDate>Wed, 02 Dec 2026 19:13:42 +0700</pubDate></item>
    <item><title>RSS B</title><link>https://nongnghiepmoitruong.vn/b.html</link>
    <pubDate>Wed, 02 Dec 2026 18:52:39 +0700</pubDate></item>
    <item><title>RSS C</title><link>https://nongnghiepmoitruong.vn/c.html</link></item>
    <item><title>Forbidden</title><link>http://127.0.0.1/private.html</link></item>
    </channel></rss>"""


def test_news_parser_security_and_nulls():
    from application.backend.news import parse_feed, FeedFailure, article_url, plain_text
    assert plain_text("&lt;script&gt;hidden&lt;/script&gt;Visible", 400) == "Visible"
    assert plain_text("&amp;lt;script&amp;gt;hidden&amp;lt;/script&amp;gt;Visible", 400) == "Visible"
    rows = parse_feed(news_rss_fixture())
    assert len(rows) == 3
    assert rows[0]["source_url"] == "https://nongnghiepmoitruong.vn/a.html"
    assert rows[0]["published_at"] == "2026-12-02T12:13:42+00:00"
    assert rows[0]["summary"] == "Metadata A"
    assert rows[0]["image_url"] is None
    assert rows[2]["published_at"] is None and rows[2]["summary"] is None
    assert all("<" not in (r["summary"] or "") for r in rows)
    for url in ("https://nongnghiepmoitruong.vn.evil.test/a.html",
            "https://user:pass@nongnghiepmoitruong.vn/a.html", "file:///a.html",
            "https://nongnghiepmoitruong.vn:8080/a.html", "https://127.0.0.1/a.html"):
        assert article_url(url) is None
    for data in (b"<html/>", b"<rss>", b'<rss><channel/></rss>',
            b'<!DOCTYPE rss [<!ENTITY x "danger">]><rss><channel/></rss>',
            '<!DOCTYPE rss><rss/>'.encode("utf-16")):
        with pytest.raises(FeedFailure):
            parse_feed(data)


def test_news_cache_failure_limits_and_concurrency(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from datetime import datetime, timedelta, timezone
    import threading
    import requests
    from application.backend import news
    service = news.NewsFeedService()
    rows = news.parse_feed(news_rss_fixture())
    records = [{**rows[0], "id": str(i), "source_url": "https://nongnghiepmoitruong.vn/item" + str(i) + ".html"} for i in range(30)]
    calls = []
    def fetch():
        calls.append(1)
        return records
    monkeypatch.setattr(news, "fetch_feed", fetch)
    assert service.refresh()["result"] == "UPDATED"
    assert service.status()["article_count"] == 15
    assert service.refresh()["result"] == "COOLDOWN"
    with ThreadPoolExecutor(max_workers=12) as pool:
        pages = list(pool.map(lambda _: service.page("", None, 1, 15), range(40)))
    assert len(calls) == 1 and all(len(p["articles"]) == 15 for p in pages)
    assert service.page("RSS A", news.CATEGORY, 2, 5)["total"] == 15
    assert len(service.page("", None, 4, 5)["articles"]) == 0
    assert service.page("", "unknown", 1, 15)["total"] == 0
    last = service.status()["last_success_at"]
    service._next_attempt = datetime.now(timezone.utc) - timedelta(seconds=1)
    monkeypatch.setattr(news, "fetch_feed", lambda: (_ for _ in ()).throw(requests.Timeout("not exposed")))
    assert service.refresh()["result"] == "FAILED"
    assert service.status()["source_status"] == "STALE"
    assert service.status()["last_success_at"] == last
    assert service.status()["last_error"] == "SOURCE_TIMEOUT"
    assert service.status()["article_count"] == 15
    empty = news.NewsFeedService()
    assert empty.refresh()["status"]["source_status"] == "UNAVAILABLE"
    assert empty.status()["last_success_at"] is None
    service._next_attempt = datetime.now(timezone.utc) - timedelta(seconds=1)
    entered, release = threading.Event(), threading.Event()
    def blocking():
        entered.set()
        assert release.wait(3)
        return rows
    monkeypatch.setattr(news, "fetch_feed", blocking)
    with ThreadPoolExecutor(max_workers=2) as pool:
        future = pool.submit(service.refresh)
        try:
            assert entered.wait(2)
            assert service.refresh()["result"] == "IN_PROGRESS"
        finally:
            release.set()
        assert future.result()["result"] == "UPDATED"


def test_news_scheduler_lifecycle(monkeypatch):
    import threading
    from application.backend import news
    rows = news.parse_feed(news_rss_fixture())
    twice = threading.Event()
    calls = []
    def fetch():
        calls.append(1)
        if len(calls) >= 2:
            twice.set()
        return rows
    monkeypatch.setattr(news, "NEWS_REFRESH_INTERVAL_MINUTES", 0.001)
    monkeypatch.setattr(news, "fetch_feed", fetch)
    service = news.NewsFeedService()
    try:
        service.start()
        first = service._thread
        service.start()
        assert service._thread is first
        assert twice.wait(4)
    finally:
        service.stop()
    assert not service._thread.is_alive()
    assert len(calls) == 2


def test_news_http_transport_boundaries(monkeypatch):
    import requests
    from application.backend import news
    calls = []
    class Response:
        status_code = 200
        headers = {"Content-Type": "text/xml"}
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def iter_content(self, size):
            yield news_rss_fixture()
    response = Response()
    class Session:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def get(self, url, **kwargs):
            assert self.trust_env is False
            calls.append((url, kwargs))
            return response
    monkeypatch.setattr(requests, "Session", Session)
    assert len(news_live_fetch()) == 3
    assert len(calls) == 1 and calls[0][0] == news.FEED_URL
    assert calls[0][1]["allow_redirects"] is False
    assert calls[0][1]["timeout"] == (3, 8) and calls[0][1]["stream"] is True
    assert "Authorization" not in calls[0][1]["headers"]
    response.status_code = 302
    with pytest.raises(news.FeedFailure, match="SOURCE_HTTP_ERROR"):
        news_live_fetch()
    assert len(calls) == 2
    response.status_code, response.headers = 429, {"Retry-After": "7200"}
    with pytest.raises(news.FeedFailure) as error:
        news_live_fetch()
    assert error.value.retry_after == 7200
    service = news.NewsFeedService()
    monkeypatch.setattr(news, "fetch_feed", lambda: (_ for _ in ()).throw(news.FeedFailure("SOURCE_RATE_LIMITED", 7200)))
    assert service.refresh()["result"] == "FAILED"
    assert (service.status()["next_attempt_at"] - service.status()["last_attempt_at"]).total_seconds() >= 7200


def test_news_public_contract_and_admin_authorization(client, auth_accounts, monkeypatch):
    from application.backend import news
    service = news.NewsFeedService()
    monkeypatch.setattr(news, "news_service", service)
    unavailable = client.get("/api/news")
    assert unavailable.status_code == 503
    assert unavailable.json()["status"]["source_status"] == "UNAVAILABLE"
    assert client.get("/api/news/status").status_code == 200
    assert client.post("/api/admin/news/refresh").status_code == 401
    accounts = auth_accounts
    def login(username):
        r = client.post("/api/auth/login", json={"username": username, "password": accounts["password"]})
        assert r.status_code == 200
        return {"Authorization": "Bearer " + r.json()["access_token"]}
    user = login(accounts["A"]["username"])
    admin = login(accounts["admin_name"])
    assert client.post("/api/admin/news/refresh", headers=user).status_code == 403
    assert client.post("/api/admin/news/refresh", headers=admin,
        json={"url": "http://127.0.0.1/private"}).status_code == 422
    assert client.get("/api/health").status_code == 200
    calls = []
    def fetch():
        calls.append(1)
        return news.parse_feed(news_rss_fixture())
    monkeypatch.setattr(news, "fetch_feed", fetch)
    refresh = client.post("/api/admin/news/refresh", headers=admin)
    assert refresh.status_code == 200 and refresh.json()["result"] == "UPDATED"
    assert client.post("/api/admin/news/refresh", headers=admin).json()["result"] == "COOLDOWN"
    result = client.get("/api/news", params={"q": "RSS A", "category": news.CATEGORY, "limit": 1}).json()
    assert result["total"] == 1 and len(result["articles"]) == 1
    assert len(calls) == 1
    assert result["status"]["max_articles"] == 15
    assert client.get("/api/news?limit=16").status_code == 422
    paths = client.get("/api/openapi.json").json()["paths"]
    assert all(p in paths for p in ("/api/news", "/api/news/status", "/api/admin/news/refresh"))



def test_news_live_rss_admin_and_cache(client, auth_accounts, monkeypatch):
    if os.getenv("AGRIPULSE_NEWS_LIVE_TEST_APPROVED") != "true":
        pytest.skip("Explicit approval required for one real RSS refresh.")
    import json
    from concurrent.futures import ThreadPoolExecutor
    from application.backend import news
    service = news.NewsFeedService()
    monkeypatch.setattr(news, "news_service", service)
    parse = news.parse_feed
    received = []
    def observed_parse(payload):
        records = parse(payload)
        received.extend(records)
        return records
    monkeypatch.setattr(news, "parse_feed", observed_parse)
    # Bỏ duy nhất mock mạng của fixture client trong lượt live được phê duyệt.
    monkeypatch.setattr(news, "fetch_feed", news_live_fetch)
    accounts = auth_accounts
    login = client.post("/api/auth/login", json={"username": accounts["admin_name"], "password": accounts["password"]})
    assert login.status_code == 200
    headers = {"Authorization": "Bearer " + login.json()["access_token"]}
    response = client.post("/api/admin/news/refresh", headers=headers)
    assert response.status_code == 200 and response.json()["result"] == "UPDATED"
    result = client.get("/api/news").json()
    rows = result["articles"]
    expected = [news.Article.model_validate(r).model_dump(mode="json") for r in received[:15]]
    assert rows == expected and len(rows) == 15
    assert len({r["source_url"] for r in rows}) == 15
    dates = [r["published_at"] for r in rows if r["published_at"]]
    assert dates == sorted(dates, reverse=True)
    assert all(r["source_name"] == news.SOURCE_NAME and r["image_url"] is None for r in rows)
    assert result["status"]["source_status"] == "FRESH"
    assert result["status"]["last_success_at"] is not None
    term = rows[0]["title"][:15]
    assert client.get("/api/news", params={"q": term}).json()["total"] >= 1
    assert client.get("/api/news", params={"category": news.CATEGORY}).json()["total"] == 15
    assert len(client.get("/api/news?limit=5&page=2").json()["articles"]) == 5
    def forbidden_fetch():
        raise AssertionError("Read request must not access RSS source")
    monkeypatch.setattr(news, "fetch_feed", forbidden_fetch)
    with ThreadPoolExecutor(max_workers=8) as pool:
        pages = list(pool.map(lambda _: client.get("/api/news").json(), range(24)))
    assert all(p["articles"] == rows for p in pages)
    assert client.post("/api/admin/news/refresh", headers=headers).json()["result"] == "COOLDOWN"
    print(json.dumps({"live_rss_http": 200, "admin_refresh": "UPDATED",
        "rss_items": len(received), "cached_articles": len(rows), "latest_title": rows[0]["title"],
        "latest_published_at": rows[0]["published_at"], "concurrent_cache_reads": len(pages),
        "source": news.FEED_URL}, ensure_ascii=False))




def test_serving_cache_is_bounded_and_response_copies(client, monkeypatch):
    import json
    from application.backend.multicrop import get_multicrop_store
    store = get_multicrop_store()
    gid = "GL1K_010778"
    for public, private, args in (
            (store.crop_rows, store._crop_json, (gid, "rainfed")),
            (store.calendar_rows, store._calendar_json, (gid, "rainfed", None)),
            (store.rotation_rows, store._rotation_json, (gid, "rainfed"))):
        rows = public(*args)
        assert rows
        original = json.dumps(rows, sort_keys=True, allow_nan=False)
        rows[0]["mutation_must_not_escape"] = True
        assert json.dumps(public(*args), sort_keys=True, allow_nan=False) == original
        info = private.cache_info()
        assert info.maxsize == 128 and info.currsize <= 128 and info.hits >= 1
    def no_parquet_read(*args, **kwargs):
        raise AssertionError("Request must use initialized Serving memory")
    monkeypatch.setattr(pq, "read_table", no_parquet_read)
    for path in ("/api/grid/" + gid, "/api/calendar/" + gid, "/api/rotations/" + gid, "/api/metrics"):
        response = client.get(path)
        assert response.status_code == 200
        json.loads(response.text, parse_constant=lambda value: (_ for _ in ()).throw(AssertionError(value)))


def test_stage4_openapi_cors_and_invalid_inputs(client):
    schema = client.get("/api/openapi.json").json()
    operations = []
    for path, methods in schema["paths"].items():
        for method, operation in methods.items():
            if method not in ("get", "post", "patch", "delete", "put"):
                continue
            operations.append((path, method))
            success = operation["responses"].get("200", operation["responses"].get("201", {}))
            assert success.get("content", {}).get("application/json", {}).get("schema"), (path, method)
            protected = path.startswith(("/api/farm-areas", "/api/analysis-history",
                "/api/cultivation-plans", "/api/feedbacks", "/api/admin/", "/api/auth/"))
            if protected and path not in ("/api/auth/register", "/api/auth/login", "/api/admin/login"):
                assert operation.get("security"), (path, method)
    assert len(operations) == 60
    assert ("/api/geocoding/search", "get") in operations
    assert schema["paths"]["/api/auth/login"]["post"]["responses"]["200"]["content"]["application/json"]["schema"]["$ref"].endswith("AuthenticationResponse")
    for payload in ({"username": {"$ne": None}, "password": "bad"},
            {"username": "user", "password": {"$regex": ".*"}}):
        assert client.post("/api/auth/login", json=payload).status_code == 422
    for path in ("/api/environment?lat=nan&lon=108", "/api/environment?lat=14&lon=inf",
            "/api/grid?min_lon=110&max_lon=108", "/api/grid?limit=5001",
            "/api/grid/not-a-grid", "/api/suitability/not-a-grid",
            "/api/calendar/not-a-grid", "/api/rotations/not-a-grid",
            "/api/grid?page=1000000000000000000000"):
        assert client.get(path).status_code == 422
    allowed = client.options("/api/news", headers={"Origin": "http://localhost:5173",
        "Access-Control-Request-Method": "GET"})
    assert allowed.headers["access-control-allow-origin"] == "http://localhost:5173"
    denied = client.options("/api/news", headers={"Origin": "https://untrusted.example.invalid",
        "Access-Control-Request-Method": "GET"})
    assert "access-control-allow-origin" not in denied.headers
    assert client.get("/api/auth/me", headers={"Authorization": "Bearer bad"}).status_code == 401
    for path in ("/api/farm-areas", "/api/analysis-history", "/api/cultivation-plans", "/api/feedbacks"):
        response = client.get(path)
        assert response.status_code == 401 and response.headers["cache-control"] == "no-store"


def test_stage4_password_contract_and_scrypt_limit(monkeypatch):
    from application.backend import auth
    from fastapi import HTTPException
    password = "Local verification only 2026!"
    first, second = auth.hash_password(password), auth.hash_password(password)
    assert first != second and first.startswith("scrypt$32768$8$3$")
    assert auth.verify_password(password, first)
    assert not auth.verify_password(password + "wrong", first)
    class Busy:
        def acquire(self, timeout):
            assert timeout == 5
            return False
    monkeypatch.setattr(auth, "_PASSWORD_SLOTS", Busy())
    with pytest.raises(HTTPException) as error:
        auth.hash_password(password)
    assert error.value.status_code == 429 and error.value.detail == "AUTH_BUSY"


def test_stage4_hdfs_monitor_real(client, auth_accounts):
    if os.getenv("AGRIPULSE_HDFS_READ_TEST_APPROVED") != "true":
        pytest.skip("Explicit HDFS read acceptance is not enabled.")
    data = auth_accounts
    device = TestClient(app, client=("127.0.0.74", 50000))
    try:
        response = device.post("/api/admin/login", json={"username": data["admin_name"], "password": data["password"]})
        assert response.status_code == 200
        headers = {"Authorization": "Bearer " + response.json()["access_token"]}
        overview = device.get("/api/admin/overview", headers=headers)
        assert overview.status_code == 200
        assert overview.json()["hdfs_status"] == "DSS_PATH_READABLE"
        assert overview.json()["serving_loaded"] == 22160
        for path in ("/api/farm-areas", "/api/analysis-history", "/api/cultivation-plans",
                "/api/feedbacks", "/api/admin/audit-logs"):
            assert device.get(path, params={"page": 10**30}, headers=headers).status_code == 422
    finally:
        device.close()



def test_stage4_mongodb_recovery_and_forecast_expiry(client, auth_accounts):
    from unittest.mock import patch
    from pymongo.errors import ServerSelectionTimeoutError
    from application.backend import auth
    from application.backend.mongodb import get_client
    from application.backend.multicrop import get_multicrop_store
    from application.backend.data_loader import AgriPulseDataStore
    data = auth_accounts
    device = TestClient(app, client=("127.0.0.75", 50000))
    try:
        response = device.post("/api/auth/login", json={"username": data["A"]["username"], "password": data["password"]})
        assert response.status_code == 200
        headers = {"Authorization": "Bearer " + response.json()["access_token"]}
        shared_client = get_client()
        assert device.get("/api/auth/me", headers=headers).status_code == 200
        with patch.object(auth, "get_database", side_effect=ServerSelectionTimeoutError("controlled outage")):
            failure = device.get("/api/auth/me", headers=headers)
            assert failure.status_code == 503
            assert "controlled outage" not in failure.text and "mongodb" not in failure.text.lower()
        assert device.get("/api/auth/me", headers=headers).json()["id"] == data["A"]["id"]
        assert get_client() is shared_client
    finally:
        device.close()
    store = get_multicrop_store()
    station_id = store.om_stations[0]["station_id"]
    original = store.get_station_forecast(station_id)
    metadata = dict(store.get_forecast_status_meta())
    with patch.object(store, "get_forecast_status_meta", return_value={**metadata, "is_expired": True}):
        expired = store.get_station_forecast(station_id)
        assert expired["available"] is False and expired["daily"] == []
        assert expired["status"] == "EXPIRED_OR_UNAVAILABLE"
    assert store.get_station_forecast(station_id) == original
    with patch.object(AgriPulseDataStore, "get_forecast_status_meta",
            return_value={**metadata, "age_hours": -1, "is_expired": False, "overall_status": "FRESH"}):
        future = store.get_forecast_status_meta()
        assert future["is_expired"] is True and future["overall_status"] == "EXPIRED_OR_UNAVAILABLE"



def test_stage4_large_polygon_concurrency_guard(client, monkeypatch):
    from pyproj import Transformer
    from shapely.geometry import box, mapping
    from shapely import transform
    import numpy as np
    from application.backend.multicrop import get_multicrop_store
    store = get_multicrop_store()
    row = store.grid_by_id["GL1K_010778"]
    x, y = store.project.transform(row["centroid_lon"], row["centroid_lat"])
    back = Transformer.from_crs(32649, 4326, always_xy=True)
    def coordinates(values):
        lon, lat = back.transform(values[:, 0], values[:, 1])
        return np.column_stack([lon, lat])
    geometry = mapping(transform(box(x - 10000, y - 10000, x + 10000, y + 10000), coordinates))
    slots = store._large_polygon_slots
    assert slots.acquire(blocking=False) and slots.acquire(blocking=False)
    try:
        response = client.post("/api/analyze-polygon", json={"geometry": geometry})
        assert response.status_code == 429
        assert response.json()["detail"] == "LARGE_POLYGON_BUSY"
        assert response.headers["retry-after"] == "2"
    finally:
        slots.release()
        slots.release()
    def failing(*args):
        raise RuntimeError("controlled geometry failure")
    with monkeypatch.context() as context:
        context.setattr(store, "_polygon_intersections", failing)
        with pytest.raises(RuntimeError, match="controlled geometry failure"):
            store.polygon(geometry, "rainfed")
    assert slots.acquire(blocking=False) and slots.acquire(blocking=False)
    slots.release()
    slots.release()



def test_stage4_docker_static_required_inputs():
    docker = (PROJECT_ROOT / "deployment/Dockerfile").read_text(encoding="utf-8")
    ignore = (PROJECT_ROOT / ".dockerignore").read_text(encoding="utf-8")
    for name in ("multicrop_model_registry.json", "multicrop_model_metrics.parquet", "multicrop_feature_importance.parquet"):
        path = "models/multicrop/" + name
        assert (PROJECT_ROOT / path).is_file()
        assert "COPY " + path + " " in docker and "!" + path in ignore.splitlines()
    for name in ("feature_selection", "feature_group_ablation_val", "clustering_k_sweep",
            "hyperparameter_trials", "dataset_split_report", "model_comparison"):
        path = "reports/multicrop_machine_learning/" + name + ".csv"
        assert (PROJECT_ROOT / path).is_file()
        assert "COPY " + path + " " in docker and "!" + path in ignore.splitlines()
    for pattern in (".runtime", ".git", "**/*credentials*.env", "**/.env", "**/.env.*", "data/raw/landcover"):
        assert pattern in ignore.splitlines()
    assert '"--workers", "1"' in docker
    assert "atlas-credentials.env" not in docker and "COPY . " not in docker



def test_04b_webhdfs_monitor_validation(monkeypatch):
    from unittest.mock import MagicMock
    from application.backend import business
    db = MagicMock()
    db.command.return_value = {"ok": 1}
    store = MagicMock()
    store.version = {"id": "unit"}
    store.final.dss_decision_status.value_counts.return_value.to_dict.return_value = {}
    monkeypatch.setattr(business, "get_database", lambda: db)
    monkeypatch.setattr(business, "get_multicrop_store", lambda: store)
    connection = MagicMock()
    session = MagicMock()
    session.__enter__.return_value = connection
    monkeypatch.setattr(business.requests, "Session", lambda: session)
    monkeypatch.setattr(business, "HDFS_WEB_URL", "http://namenode.example.invalid:9870")
    response = connection.get.return_value
    response.status_code = 200
    response.json.return_value = {"FileStatus": {"type": "DIRECTORY"}}
    identity = ({"_id": "unit-admin", "role": "ADMIN"}, {})
    assert business.admin_overview(identity)["hdfs_status"] == "DSS_PATH_READABLE"
    kwargs = connection.get.call_args.kwargs
    assert kwargs["allow_redirects"] is False and kwargs["timeout"] == (2, 2)
    assert kwargs["params"]["op"] == "GETFILESTATUS"
    for malformed in ([], {"FileStatus": None}, {"FileStatus": []}):
        response.json.return_value = malformed
        assert business.admin_overview(identity)["hdfs_status"] == "UNAVAILABLE_OR_PATH_NOT_READABLE"
    response.status_code = 307
    assert business.admin_overview(identity)["hdfs_status"] == "UNAVAILABLE_OR_PATH_NOT_READABLE"
    monkeypatch.setattr(business, "HDFS_WEB_URL", "http://unit:placeholder@namenode.example.invalid:9870")
    connection.get.reset_mock()
    assert business.admin_overview(identity)["hdfs_status"] == "INVALID_HDFS_MONITOR_CONFIGURATION"
    connection.get.assert_not_called()



def test_geocoding_public_policy_cache_and_dedup(monkeypatch):
    from collections import OrderedDict
    from concurrent.futures import ThreadPoolExecutor
    from time import sleep, monotonic
    from application.backend import geocoding
    from application.backend.multicrop import get_multicrop_store
    from fastapi import HTTPException
    monkeypatch.setenv("AGRIPULSE_GEOCODING_ENABLED", "true")
    monkeypatch.setenv("AGRIPULSE_GEOCODING_CONTACT", "offline-test@example.invalid")
    monkeypatch.setattr(geocoding, "_CACHE", OrderedDict())
    monkeypatch.setattr(geocoding, "_INFLIGHT", {})
    row = get_multicrop_store().grid_by_id["GL1K_010778"]
    place = geocoding.Place(id="unit", label="Offline fixture", lat=row["centroid_lat"],
        lon=row["centroid_lon"], in_study_area=True, kind="locality")
    calls = []
    def upstream(*args):
        calls.append(1)
        sleep(.05)
        return [place]
    monkeypatch.setattr(geocoding, "fetch_places", upstream)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: geocoding.search("offline locality", True), range(4)))
    assert len(calls) == 1 and all(len(result.results) == 1 for result in results)
    assert geocoding.search("offline locality", True).cached
    key = next(iter(geocoding._CACHE))
    geocoding._CACHE[key] = (monotonic() - 1, [place])
    geocoding.search("offline locality", True)
    assert len(calls) == 2
    for query, consent in (("private@example.invalid", True), ("13.9,108.4", True), ("12 private street", True), ("public name", False)):
        with pytest.raises(HTTPException) as error:
            geocoding.search(query, consent)
        assert error.value.status_code == 422
    monkeypatch.setenv("AGRIPULSE_GEOCODING_ENABLED", "false")
    with pytest.raises(HTTPException) as error:
        geocoding.search("offline locality", True)
    assert error.value.status_code == 503


def test_geocoding_http_contract_without_network(client, monkeypatch):
    from application.backend import geocoding
    from collections import OrderedDict
    monkeypatch.setenv("AGRIPULSE_GEOCODING_ENABLED", "true")
    monkeypatch.setenv("AGRIPULSE_GEOCODING_CONTACT", "offline-test@example.invalid")
    monkeypatch.setattr(geocoding, "_CACHE", OrderedDict())
    monkeypatch.setattr(geocoding, "_INFLIGHT", {})
    calls = []
    def upstream(*args):
        calls.append(1)
        return []
    monkeypatch.setattr(geocoding, "fetch_places", upstream)
    invalid = client.get("/api/geocoding/search", params={"q": "public name"})
    assert invalid.status_code == 422 and not calls
    result = client.get("/api/geocoding/search", params={"q": "offline locality", "public_place_only": "true"})
    assert result.status_code == 200 and result.headers["cache-control"] == "no-store"
    assert result.json()["results"] == [] and result.json()["cached"] is False
    second = client.get("/api/geocoding/search", params={"q": "offline locality", "public_place_only": "true"})
    assert second.json()["cached"] is True and len(calls) == 1
