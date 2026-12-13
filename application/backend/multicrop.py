# -*- coding: utf-8 -*-
"""Serving DSS sáu cây: chỉ đọc kết quả đã kiểm toán, không chạy Spark/ML."""

import gzip
import hashlib
import json
import math
import threading
from functools import lru_cache
from datetime import datetime, timezone, timedelta

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from fastapi import HTTPException
from pyproj import Transformer
from shapely import transform
from shapely.geometry import Point, shape, mapping
from shapely.strtree import STRtree
from shapely.errors import ShapelyError

from .config import PROJECT_ROOT, SERVING_DIR, RAW_DIR, FORECAST_EXPIRE_HOURS, PUBLIC_MODE
from .data_loader import AgriPulseDataStore
from .schemas import MapResponse

CROPS = {"MZE": "Ngô", "GRD": "Lạc", "GRM": "Đậu xanh", "SES": "Mè", "SPO": "Khoai lang", "SOY": "Đậu tương"}
PUBLIC_CROP_CODES = ("MZE", "GRD")
WATER = ("rainfed", "irrigated")
STATES = ("RECOMMENDED_WITH_EVIDENCE", "RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION",
    "EXCLUDED_NO_CROPPING_DATA_OR_SLOPE", "NO_SUITABLE_CROP_BELOW_THRESHOLD")
TABLES = {"suitability": "dss_crop_suitability_6crops.parquet",
    "calendar": "dss_planting_calendar_6crops.parquet",
    "rotations": "dss_rotation_plans_6crops.parquet",
    "final": "dss_final_recommendations_6crops.parquet"}
ENV_FIELDS = ("elevation_mean_m", "slope_mean_deg", "phh2o_0_15cm_pH", "sand_0_15cm_pct",
    "clay_0_15cm_pct", "soc_0_15cm_g_kg", "usda_texture_0_15cm", "lc_dominant_name",
    "lc_tree_pct", "lc_cropland_pct", "lc_builtup_pct", "lc_water_pct",
    "is_soil_imputed", "is_dem_imputed", "climate_cell_id")
NOTICE = ("Điểm DSS không phải xác suất trồng thành công. GAEZ/ML là năng suất tiềm năng kg DW/ha, "
    "không phải năng suất thu hoạch. Phải xác minh hiện trạng và quyền sử dụng đất; irrigated chỉ là giả định có tưới.")


def json_safe(value):
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, np.ndarray)):
        return [json_safe(v) for v in value]
    if isinstance(value, np.generic):
        return json_safe(value.item())
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if value is pd.NA or value is pd.NaT:
        return None
    return value


def polygon_geometry(geometry):
    try:
        if len(json.dumps(geometry, allow_nan=False).encode("utf-8")) > 100000:
            raise ValueError
        geom = shape(geometry)
        if geom.geom_type not in ("Polygon", "MultiPolygon") or geom.is_empty or not geom.is_valid:
            raise ValueError
        rings = [geom] if geom.geom_type == "Polygon" else list(geom.geoms)
        vertices = [coord for poly in rings for ring in [poly.exterior, *poly.interiors] for coord in ring.coords]
        if len(vertices) > 2000 or any(len(c) != 2 or not (-180 <= c[0] <= 180 and -90 <= c[1] <= 90) for c in vertices):
            raise ValueError
        return geom
    except (ValueError, TypeError, KeyError, IndexError, ShapelyError):
        raise HTTPException(status_code=422, detail="INVALID_OR_TOO_COMPLEX_POLYGON")


class MulticropStore(AgriPulseDataStore):
    @staticmethod
    def _read_serving_table(path):
        # Dictionary-encode repeated strings before materializing pandas; keep all
        # scientific columns and their numeric precision unchanged.
        schema = pq.ParquetDataset(path).schema
        strings = [field.name for field in schema
            if pa.types.is_string(field.type) or pa.types.is_large_string(field.type)]
        return pq.read_table(path, read_dictionary=strings, use_threads=False).to_pandas(
            strings_to_categorical=True, use_threads=False, split_blocks=True)

    def _load_static_layers(self):
        base = SERVING_DIR / "multicrop"
        digests = {}
        for attribute, name in TABLES.items():
            path = base / name
            if not path.exists():
                raise RuntimeError("MULTICROP_SERVING_UNAVAILABLE")
            digest = hashlib.sha256()
            for file in sorted(path.rglob("*.parquet")) if path.is_dir() else [path]:
                digest.update(file.name.encode())
                digest.update(hashlib.sha256(file.read_bytes()).digest())
            digests[name] = digest.hexdigest()
            setattr(self, attribute, self._read_serving_table(path))
        for attribute, keys in {
            "suitability": ["grid_id", "crop_id", "water_regime"],
            "final": ["grid_id"],
            "calendar": ["district_id", "crop_id", "water_regime", "sowing_month"],
            "rotations": ["grid_id", "crop_1", "crop_2", "water_1", "water_2", "rule_id", "sow_m1", "sow_m2"],
        }.items():
            if getattr(self, attribute).duplicated(keys).any():
                raise RuntimeError("MULTICROP_DUPLICATE_KEY")
        if set(self.suitability.crop_id) != set(CROPS) or set(self.suitability.water_regime) != set(WATER):
            raise RuntimeError("MULTICROP_DOMAIN_MISMATCH")
        if not set(self.final.dss_decision_status).issubset(STATES):
            raise RuntimeError("MULTICROP_STATUS_MISMATCH")
        if len(self.suitability) != len(self.final) * len(CROPS) * len(WATER):
            raise RuntimeError("MULTICROP_CARDINALITY_MISMATCH")
        self.registry = self._load_json(PROJECT_ROOT / "models/multicrop/multicrop_model_registry.json")
        sesame = self.suitability[self.suitability.crop_id == "SES"]
        if not np.allclose(sesame.pred_yield_final_kgha, sesame.pred_yield_single_kgha, equal_nan=True):
            raise RuntimeError("SES_REGISTRY_PREDICTION_MISMATCH")
        for model in self.registry["crop_models"]:
            rows = self.suitability[(self.suitability.crop_id == model["crop_id"]) &
                (self.suitability.water_regime == model["water_regime"])]
            if set(rows.reg_model_used.dropna()) != {model["regressor_algorithm"]}:
                raise RuntimeError("ML_REGISTRY_MODEL_MISMATCH")
        self.model_metrics = pq.read_table(PROJECT_ROOT / "models/multicrop/multicrop_model_metrics.parquet").to_pandas()
        self.feature_importance = pq.read_table(PROJECT_ROOT / "models/multicrop/multicrop_feature_importance.parquet").to_pandas()
        self.research_tables = {}
        for name in ("feature_selection", "feature_group_ablation_val", "clustering_k_sweep", "hyperparameter_trials", "dataset_split_report", "model_comparison"):
            path = PROJECT_ROOT / "reports/multicrop_machine_learning" / (name + ".csv")
            if path.exists():
                self.research_tables[name] = json_safe(pd.read_csv(path).to_dict("records"))
        self.version = {"scope": "multicrop_6crops", "table_sha256": digests,
            "registry_created_at": self.registry["created_at"], "climate_baseline": "2005-2020"}
        self.version["id"] = hashlib.sha256(json.dumps(self.version, sort_keys=True).encode()).hexdigest()
        self._row_cache_lock = threading.RLock()
        self._large_polygon_slots = threading.BoundedSemaphore(2)
        self._map_cache_lock = threading.Lock()
        self.df_grid = self.final
        self.grid_by_id = {row["grid_id"]: row for row in json_safe(self.final.to_dict("records"))}
        self.environment = self.suitability[(self.suitability.crop_id == "MZE") &
            (self.suitability.water_regime == "rainfed")].set_index("grid_id")
        self.suit_index = self.suitability.groupby(["grid_id", "water_regime"], observed=True).indices
        self.calendar_index = self.calendar.groupby(["district_id", "water_regime"], observed=True).indices
        self.rotation_index = self.rotations.groupby("grid_id", observed=True).indices
        self.spatial_ids, self.spatial_wgs, self.spatial_utm = [], [], []
        self.project = Transformer.from_crs("EPSG:4326", "EPSG:32649", always_xy=True)
        def project_coordinates(coords):
            x, y = self.project.transform(coords[:, 0], coords[:, 1])
            return np.column_stack([x, y])
        self.project_coordinates = project_coordinates
        with gzip.open(SERVING_DIR / "grid_1km_web.geojson.gz", "rt", encoding="utf-8") as stream:
            features = json.load(stream)["features"]
        for feature in features:
            geom = shape(feature["geometry"])
            gid = feature["properties"]["grid_id"]
            if not geom.is_valid or gid not in self.grid_by_id:
                raise RuntimeError("MULTICROP_GEOMETRY_MISMATCH")
            self.spatial_ids.append(gid)
            self.spatial_wgs.append(geom)
            self.spatial_utm.append(transform(geom, self.project_coordinates))
        if set(self.spatial_ids) != set(self.grid_by_id) or len(set(self.spatial_ids)) != len(self.spatial_ids):
            raise RuntimeError("MULTICROP_GEOMETRY_KEY_MISMATCH")
        self.point_tree = STRtree(self.spatial_wgs)
        self.polygon_tree = STRtree(self.spatial_utm)
        self.districts_geojson = self._load_json(SERVING_DIR / "gialai_districts_simplified.geojson")
        catalog_path = PROJECT_ROOT / "data/data_catalog.csv"
        catalog = pd.read_csv(catalog_path) if catalog_path.exists() else pd.DataFrame()
        public_columns = [key for key in ("source_name", "url", "temporal_coverage", "format",
            "file_size_bytes", "record_count", "resolution", "collection_status") if key in catalog.columns]
        self.catalog = json_safe(catalog[public_columns].to_dict("records"))
        self.om_stations = []
        for path in sorted((RAW_DIR / "open_meteo/forecast").glob("forecast_*.json")):
            raw = self._load_json(path, {})
            self.om_stations.append({"station_id": path.stem.removeprefix("forecast_"), "file_path": path,
                "latitude": raw.get("latitude"), "longitude": raw.get("longitude")})

    def locate(self, grid_id=None, lat=None, lon=None):
        if grid_id:
            if lat is not None or lon is not None:
                raise HTTPException(status_code=422, detail="USE_GRID_OR_COORDINATES")
            if grid_id not in self.grid_by_id:
                raise HTTPException(status_code=404, detail="GRID_NOT_FOUND")
            return grid_id
        if lat is None or lon is None or not math.isfinite(lat) or not math.isfinite(lon) or not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise HTTPException(status_code=422, detail="INVALID_COORDINATES")
        point = Point(lon, lat)
        matches = self.point_tree.query(point, predicate="intersects")
        if not len(matches):
            raise HTTPException(status_code=422, detail="OUTSIDE_STUDY_AREA")
        return min(self.spatial_ids[int(i)] for i in matches)

    def crop_rows(self, grid_id, water):
        with self._row_cache_lock:
            payload = self._crop_json(grid_id, water)
        return json.loads(payload)

    @lru_cache(maxsize=128)
    def _crop_json(self, grid_id, water):
        rows = self.suitability.iloc[self.suit_index[(grid_id, water)]]
        return json.dumps(json_safe(rows.sort_values("crop_id").to_dict("records")), allow_nan=False)

    def calendar_rows(self, grid_id, water, crop=None):
        with self._row_cache_lock:
            payload = self._calendar_json(grid_id, water, crop)
        return json.loads(payload)

    @lru_cache(maxsize=128)
    def _calendar_json(self, grid_id, water, crop):
        env = self.environment.loc[grid_id]
        key = (env["district_id"], water)
        rows = self.calendar.iloc[self.calendar_index.get(key, [])]
        if crop and crop != "all":
            rows = rows[rows.crop_id == crop]
        else:
            rows = rows[rows.crop_id.isin(PUBLIC_CROP_CODES)]
        records = json_safe(rows.sort_values(["crop_id", "sowing_rank", "sowing_month"]).to_dict("records"))
        for record in records:
            record["calendar_scope"] = "DISTRICT_REPRESENTATIVE"
            record["grid_climate_cell_id"] = env["climate_cell_id"]
            record["representative_differs_from_grid"] = record["climate_cell_id"] != env["climate_cell_id"]
        return json.dumps(records, allow_nan=False)

    def rotation_rows(self, grid_id, water):
        with self._row_cache_lock:
            payload = self._rotation_json(grid_id, water)
        return json.loads(payload)

    @lru_cache(maxsize=128)
    def _rotation_json(self, grid_id, water):
        rows = self.rotations.iloc[self.rotation_index.get(grid_id, [])]
        scenario = "rainfed_full_year" if water == "rainfed" else "irrigated_dry_season_needed"
        rows = rows[(rows.rotation_water_scenario == scenario) & (rows.rule_id != "ROT_07") &
            rows.crop_1.isin(PUBLIC_CROP_CODES) & rows.crop_2.isin(PUBLIC_CROP_CODES)]
        accepted = []
        for row in json_safe(rows.sort_values("rotation_rank").to_dict("records")):
            if row["rotation_status"] != "FEASIBLE_VERIFIED_2SEASON_RULE":
                continue
            if row["rule_id"] == "ROT_03" and row["province_name"] != "Bình Định":
                raise RuntimeError("ROTATION_GEOGRAPHY_MISMATCH")
            if row["rule_id"] == "ROT_04" and row["province_name"] != "Gia Lai":
                raise RuntimeError("ROTATION_GEOGRAPHY_MISMATCH")
            months1 = {(row["sow_m1"] - 1 + i) % 12 + 1 for i in range(row["len_1"])}
            months2 = {(row["sow_m2"] - 1 + i) % 12 + 1 for i in range(row["len_2"])}
            if months1.intersection(months2):
                raise RuntimeError("ROTATION_OVERLAP")
            valid = True
            for suffix in ("1", "2"):
                crop = next(x for x in self.crop_rows(grid_id, row["water_" + suffix]) if x["crop_id"] == row["crop_" + suffix])
                valid = valid and crop["dss_actionable_score"] is not None and crop["dss_actionable_score"] >= 45 and not crop["is_crop_hard_n"] and crop["gaez_class_raw"] != 8
            if valid:
                accepted.append(row)
        return json.dumps(accepted, allow_nan=False)

    def analyze(self, request):
        gid = self.locate(request.grid_id, request.lat, request.lon)
        source = self.grid_by_id[gid]
        result = {**source, "data_version": self.version, "water_regime": request.water_regime,
            "notice": NOTICE, "score_is_probability": False, "ml_affects_dss_ranking": False}
        for key in tuple(result):
            if key.startswith(("top1_", "top2_")):
                del result[key]
        rows = self.crop_rows(gid, request.water_regime)
        result["environment"] = {key: rows[0].get(key) for key in ENV_FIELDS}
        visible_crop_codes = PUBLIC_CROP_CODES if request.crop_code == "all" else (request.crop_code,)
        result["comparison"] = [r for r in rows if r["crop_id"] in visible_crop_codes]
        official_top1 = source.get("top1_crop_" + request.water_regime)
        confidence = source.get("top1_conf_" + request.water_regime) if official_top1 in visible_crop_codes else None
        if not isinstance(confidence, str) or not confidence:
            tiers = {row["confidence_tier"] for row in result["comparison"]
                if isinstance(row.get("confidence_tier"), str) and row["confidence_tier"]}
            # Preserve the actual public crops' assessment without borrowing a hidden crop's tier.
            confidence = next(iter(tiers)) if len(tiers) == 1 else (
                "MIXED_CROP_CONFIDENCE" if tiers else "INSUFFICIENT_OR_EXCLUDED")
        result["confidence_tier"] = confidence
        if request.land_use_type in ("forest", "water", "protected", "urban") and result["dss_decision_status"] != STATES[2]:
            result["dss_decision_status"] = STATES[1]
            result["decision_origin"] = "ADDITIONAL_USER_DECLARED_RESTRICTION"
        eligible_crops = [row for row in result["comparison"] if row["dss_actionable_score"] is not None
            and row["dss_actionable_score"] >= 45 and not row["is_crop_hard_n"] and row["gaez_class_raw"] != 8]
        if result["dss_decision_status"] == STATES[0] and not eligible_crops:
            result["dss_decision_status"] = STATES[3]
        allowed = result["dss_decision_status"] == STATES[0]
        result["recommendation"] = None
        if allowed and official_top1:
            recommendation = {k.removesuffix("_" + request.water_regime): v for k, v in source.items()
                if k.startswith(("top1_", "top2_")) and k.endswith("_" + request.water_regime)}
            if recommendation.get("top1_crop") in visible_crop_codes:
                result["recommendation"] = {key: value for key, value in recommendation.items()
                    if key.startswith("top1_") or (
                        key.startswith("top2_") and recommendation.get("top2_crop") in visible_crop_codes)}
        result["calendar"] = self.calendar_rows(gid, request.water_regime, request.crop_code)
        if request.sowing_month:
            result["calendar"] = [r for r in result["calendar"] if r["sowing_month"] == request.sowing_month]
        result["rotations"] = self.rotation_rows(gid, request.water_regime) if allowed else []
        return json_safe(result)

    def polygon(self, geometry, water, crop="all"):
        raw = polygon_geometry(geometry)
        projected = transform(raw, self.project_coordinates)
        area = projected.area / 1000000
        if not math.isfinite(area) or area <= 0 or area > 2500:
            raise HTTPException(status_code=422, detail="POLYGON_AREA_LIMIT_2500_KM2")
        large = area > 100
        if large and not self._large_polygon_slots.acquire(blocking=False):
            raise HTTPException(status_code=429, detail="LARGE_POLYGON_BUSY", headers={"Retry-After": "2"})
        try:
            return self._polygon_intersections(projected, area, water, crop)
        finally:
            if large:
                self._large_polygon_slots.release()

    def _polygon_intersections(self, projected, area, water, crop):
        groups = {state: 0.0 for state in STATES}
        totals = {code: {"supported_area_km2": 0.0, "weighted_score_sum": 0.0, "supported_cells": 0}
            for code in PUBLIC_CROP_CODES}
        cells = []
        for index in self.polygon_tree.query(projected, predicate="intersects"):
            index = int(index)
            intersection = self.spatial_utm[index].intersection(projected).area / 1000000
            if intersection <= 1e-10:
                continue
            gid = self.spatial_ids[index]
            final = self.grid_by_id[gid]
            groups[final["dss_decision_status"]] += intersection
            cells.append({"grid_id": gid, "intersection_area_km2": intersection,
                "dss_decision_status": final["dss_decision_status"],
                "coastal_ml_risk_flag": final["coastal_ml_risk_flag"]})
            if final["dss_decision_status"] == STATES[0]:
                for row in self.crop_rows(gid, water):
                    if row["crop_id"] not in totals:
                        continue
                    if row["dss_actionable_score"] is not None and row["dss_actionable_score"] >= 45 and not row["is_crop_hard_n"] and row["gaez_class_raw"] != 8:
                        totals[row["crop_id"]]["supported_cells"] += 1
                        totals[row["crop_id"]]["supported_area_km2"] += intersection
                        totals[row["crop_id"]]["weighted_score_sum"] += intersection * row["dss_actionable_score"]
        covered = sum(groups.values())
        if covered > area * 1.00001:
            raise RuntimeError("GRID_OVERLAPPING_AREA")
        planning_calendar = []
        comparisons = []
        for code, values in totals.items():
            if crop != "all" and code != crop:
                continue
            supported = values["supported_area_km2"]
            comparisons.append({"crop_id": code, "supported_area_km2": supported,
                "score_on_supported_area_only": values["weighted_score_sum"] / supported if supported else None,
                "whole_polygon_supported": covered > 0 and values["supported_cells"] == len(cells) and abs(supported - area) < max(1e-8, area * 1e-6)})
        for candidate in comparisons:
            if not candidate["whole_polygon_supported"]:
                continue
            scopes = {}
            for cell in cells:
                env = self.environment.loc[cell["grid_id"]]
                scopes.setdefault(env["district_id"], cell["grid_id"])
            common = None
            for gid in scopes.values():
                windows = {(int(row["sowing_month"]), int(row["harvest_month"]), int(row["cycle_length_months"]))
                    for row in self.calendar_rows(gid, water, candidate["crop_id"])
                    if row["calendar_evidence_status"] == "VERIFIED_LOCAL_WINDOW"}
                common = windows if common is None else common.intersection(windows)
            for sow, harvest, length in sorted(common or []):
                planning_calendar.append({"crop_id": candidate["crop_id"], "sowing_month": sow,
                    "harvest_month": harvest, "cycle_length_months": length,
                    "crosses_year_end": harvest < sow, "calendar_evidence_status": "VERIFIED_LOCAL_WINDOW",
                    "calendar_scope": "ALL_INTERSECTED_DISTRICTS_VERIFIED", "district_ids": sorted(scopes)})
        tiers = set()
        guidance = set()
        for cell in cells:
            source = self.grid_by_id[cell["grid_id"]]
            tier = source.get("top1_conf_" + water)
            if tier:
                tiers.add(tier)
            guidance.add(source["water_regime_guidance"])
        occupied_states = [key for key, value in groups.items() if value > 0]
        return json_safe({"scope": "two_crop_dss", "water_regime": water, "polygon_area_km2": area,
            "dss_decision_status": occupied_states[0] if len(occupied_states) == 1 else None,
            "mixed_decisions": len(occupied_states) > 1, "confidence_tier": sorted(tiers),
            "water_regime_guidance": sorted(guidance), "calendar": planning_calendar,
            "covered_area_km2": covered, "outside_study_area_km2": max(0, area - covered),
            "intersection_cell_count": len(cells), "area_by_decision_status_km2": groups,
            "comparison": comparisons, "cells": cells[:200], "cells_truncated": len(cells) > 200,
            "data_version": self.version, "notice": NOTICE,
            "legal_parcel_area": False, "coastal_ml_risk_flag": (
                True if any(x["coastal_ml_risk_flag"] is True for x in cells) else
                None if any(x["coastal_ml_risk_flag"] is None for x in cells) or not cells else False),
            "lc_legal_caveat": "Research grid intersections are not cadastral boundaries or legal land-use permission."})

    def grid_list(self, crop, water, page, limit, district=None, cluster=None, min_lon=None,
            min_lat=None, max_lon=None, max_lat=None, ph_min=None, ph_max=None, slope_max=None):
        rows = self.suitability[(self.suitability.crop_id == crop) & (self.suitability.water_regime == water)]
        if district:
            rows = rows[rows.district_name == district]
        if cluster is not None:
            rows = rows[rows.cluster_id == cluster]
        for field, lower, upper in (("centroid_lon", min_lon, max_lon), ("centroid_lat", min_lat, max_lat),
                ("phh2o_0_15cm_pH", ph_min, ph_max)):
            if lower is not None:
                rows = rows[rows[field] >= lower]
            if upper is not None:
                rows = rows[rows[field] <= upper]
        if slope_max is not None:
            rows = rows[rows.slope_mean_deg <= slope_max]
        fields = ["grid_id", "crop_id", "water_regime", "district_name", "cluster_id", "cluster_name_vi",
            "centroid_lon", "centroid_lat", "dss_actionable_score", "dss_biophysical_score", "dss_fao_class",
            "dss_exclusion_status", "confidence_tier", "coastal_ml_risk_flag", "lc_legal_caveat"]
        selected = rows.sort_values("grid_id").iloc[(page - 1) * limit:page * limit]
        data = json_safe(selected[fields].to_dict("records"))
        for record in data:
            record["dss_decision_status"] = self.grid_by_id[record["grid_id"]]["dss_decision_status"]
        return {"data": data, "total": len(rows), "page": page, "limit": limit, "data_version": self.version}

    def map_geojson(self, crop, water):
        columns = ["grid_id", "dss_actionable_score", "dss_fao_class", "confidence_tier"]
        selected = self.suitability.loc[(self.suitability.crop_id == crop) &
            (self.suitability.water_regime == water), columns]
        values = json_safe(selected.set_index("grid_id").to_dict("index"))
        features = []
        for gid, geom in zip(self.spatial_ids, self.spatial_wgs):
            row = values[gid]
            source = self.grid_by_id[gid]
            props = {k: source[k] for k in ("grid_id", "district_name", "cluster_id", "cluster_name_vi",
                "dss_decision_status", "coastal_ml_risk_flag", "lc_legal_caveat")}
            props.update({k: row[k] for k in ("dss_actionable_score", "dss_fao_class", "confidence_tier")})
            features.append({"type": "Feature", "geometry": mapping(geom), "properties": json_safe(props)})
        return {"type": "FeatureCollection", "crop_code": crop, "water_regime": water, "features": features,
            "data_version": self.version}

    def map_response(self, crop, water):
        with self._map_cache_lock:
            return self._map_response(crop, water)

    @lru_cache(maxsize=2)
    def _map_response(self, crop, water):
        payload = MapResponse.model_validate(self.map_geojson(crop, water)).model_dump_json().encode("utf-8")
        return payload, '"' + hashlib.sha256(payload).hexdigest() + '"'

    def metrics(self):
        models = [{k: v for k, v in model.items() if not k.endswith("_path")} for model in self.registry["crop_models"]]
        return json_safe({"scope": "multicrop_6crops", "target_definition": self.registry["target_definition"],
            "temporal_alignment": self.registry["temporal_alignment"], "leakage_control": self.registry["leakage_control"],
            "clustering": {k: v for k, v in self.registry["clustering_model"].items() if k not in ("pipeline_path", "output_table")},
            "feature_sets": self.registry["feature_sets"], "models": models, "metrics": self.model_metrics.to_dict("records"),
            "feature_importance": self.feature_importance.to_dict("records"), "experiments": self.research_tables,
            "data_version": self.version, "r2_is_accuracy": False, "ml_affects_dss_ranking": False})

    def get_forecast_status_meta(self):
        metadata = super().get_forecast_status_meta()
        metadata["source_status"] = metadata["overall_status"]
        if metadata["age_hours"] is not None and metadata["age_hours"] < 0:
            metadata["is_expired"] = True
        if metadata["is_expired"]:
            metadata["overall_status"] = "EXPIRED_OR_UNAVAILABLE"
        return metadata

    def get_station_forecast(self, station_id):
        try:
            forecast = super().get_station_forecast(station_id)
        except (ValueError, TypeError, KeyError):
            return {"station_id": station_id, "available": False, "status": "EXPIRED_OR_UNAVAILABLE",
                "daily": [], "precip_7d_mm": None, "max_daily_precip_mm": None}
        raw = self._load_json(RAW_DIR / "open_meteo/forecast" / ("forecast_" + station_id + ".json"), {})
        times = raw.get("hourly", {}).get("time", [])
        try:
            end = datetime.fromisoformat(times[-1]).replace(tzinfo=timezone(timedelta(seconds=raw.get("utc_offset_seconds", 0))))
            expired = datetime.now(timezone.utc) >= end or self.get_forecast_status_meta()["is_expired"]
            path = RAW_DIR / "open_meteo/forecast" / ("forecast_" + station_id + ".json")
            expired = expired or (datetime.now(timezone.utc).timestamp() - path.stat().st_mtime) > FORECAST_EXPIRE_HOURS * 3600
        except (IndexError, ValueError, TypeError):
            expired = True
        if expired:
            return {"station_id": station_id, "available": False, "status": "EXPIRED_OR_UNAVAILABLE",
                "daily": [], "precip_7d_mm": None, "max_daily_precip_mm": None}
        local_today = datetime.now(timezone(timedelta(seconds=raw.get("utc_offset_seconds", 0)))).date().isoformat()
        forecast["daily"] = [row for row in forecast["daily"] if row["date"] >= local_today]
        forecast["precip_7d_mm"] = round(sum(row["precip_sum_mm"] for row in forecast["daily"]), 1)
        forecast["max_daily_precip_mm"] = max((row["precip_sum_mm"] for row in forecast["daily"]), default=None)
        source = self.get_forecast_status_meta()["source_status"]
        forecast["status"] = "FRESH_SHORT_TERM_ONLY" if source == "FRESH" else "CACHED_VALID_SHORT_TERM_ONLY"
        return json_safe(forecast)


_INSTANCE = None
_LOCK = threading.Lock()


def get_multicrop_store():
    global _INSTANCE
    if PUBLIC_MODE:
        raise HTTPException(status_code=403, detail='Phân tích nghiên cứu chưa được công bố trong phiên bản này.')
    if _INSTANCE is None:
        with _LOCK:
            if _INSTANCE is None:
                _INSTANCE = MulticropStore()
    return _INSTANCE

