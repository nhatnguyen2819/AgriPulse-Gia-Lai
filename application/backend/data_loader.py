# -*- coding: utf-8 -*-
"""
Tầng nạp dữ liệu Serving Layer (Parquet/JSON/GeoJSON) vào bộ nhớ một lần khi khởi động.
Không khởi chạy SparkSession hay Spark Job trên mỗi HTTP request.
"""

from __future__ import annotations

import gzip
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from pyproj import Transformer
from shapely import transform as shapely_vec_transform
from shapely.geometry import shape
from shapely.strtree import STRtree
from shapely.validation import make_valid

from .config import (
    CONFIG_DIR,
    DATA_DIR,
    FORECAST_EXPIRE_HOURS,
    LOGS_DIR,
    PROCESSED_DIR,
    RAW_DIR,
    REPORTS_DIR,
    SERVING_DIR,
    STAGING_DIR,
)


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


class AgriPulseDataStore:
    def __init__(self) -> None:
        self._load_static_layers()

    def _load_json(self, path: Path, default: Any = None) -> Any:
        if not path.exists():
            return default
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _load_static_layers(self) -> None:
        # 1. Đọc bảng khuyến nghị tối ưu Serving Layer
        web_pq = SERVING_DIR / "recommendations_web.parquet"
        rec_pq = SERVING_DIR / "recommendations.parquet"
        if web_pq.exists():
            self.df_grid = pq.read_table(web_pq).to_pandas()
        else:
            self.df_grid = pq.read_table(rec_pq).to_pandas()

        # Bổ sung thông tin từ Gold & Infrastructure & GAEZ nếu thiếu
        df_gold = pq.read_table(PROCESSED_DIR / "agripulse_feature_matrix_1km.parquet").to_pandas()
        extra_cols = [
            "grid_id", "elevation_m_raw", "soil_ph_raw", "soil_silt_pct", "soil_cec_cmolc_kg",
            "soil_bulk_density_g_cm3", "soil_texture_class", "climate_source_distance_km",
            "climate_temp_max_c", "climate_temp_min_c", "climate_rh_mean_pct",
            "climate_solar_rad_mj_m2_day", "climate_wind_speed_ms",
            "maize_potential_yield_kgha", "maize_fao_suitability",
            "peanut_potential_yield_kgha", "peanut_fao_suitability",
            "dist_national_highway_km", "dist_provincial_road_km",
            "dist_pleiku_hub_km", "dist_quynhon_seaport_km",
            "logistics_accessibility_score", "irrigation_proximity_class",
            "is_elev_imputed", "is_soil_imputed", "is_ph_winsorized",
        ]
        avail_extra = [c for c in extra_cols if c not in self.df_grid.columns or c == "grid_id"]
        if len(avail_extra) > 1:
            self.df_grid = self.df_grid.merge(df_gold[avail_extra], on="grid_id", how="left")

        df_infra = pq.read_table(STAGING_DIR / "infrastructure_osm_staging.parquet").to_pandas()
        self.df_grid = self.df_grid.merge(
            df_infra[["grid_id", "dist_to_major_water_body_km"]],
            on="grid_id", how="left",
        )

        # Lấy bản đồ tra cứu nhanh theo grid_id
        self.grid_by_id: Dict[str, Dict[str, Any]] = {}
        for rec in self.df_grid.to_dict(orient="records"):
            self.grid_by_id[rec["grid_id"]] = rec

        self.coords_lat = self.df_grid["centroid_lat"].to_numpy(dtype=float)
        self.coords_lon = self.df_grid["centroid_lon"].to_numpy(dtype=float)
        self.grid_ids_arr = self.df_grid["grid_id"].to_numpy()

        # 2. Đọc kịch bản 12 tháng Ngô & Lạc (531.840 dòng) đánh chỉ mục nhanh theo grid_id
        from collections import defaultdict

        def _index_by_grid(df_in: pd.DataFrame) -> Dict[str, List[Dict[str, Any]]]:
            df_sorted = df_in.sort_values(["grid_id", "sowing_month"])
            idx_map: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
            for r in df_sorted.to_dict(orient="records"):
                idx_map[r["grid_id"]].append(r)
            return dict(idx_map)

        df_m = pq.read_table(STAGING_DIR / "suitability_maize_staging.parquet").to_pandas()
        df_p = pq.read_table(STAGING_DIR / "suitability_peanut_staging.parquet").to_pandas()
        self.maize_by_grid = _index_by_grid(df_m)
        self.peanut_by_grid = _index_by_grid(df_p)

        # 3. Đọc Lịch thời vụ cấp huyện & Khí hậu 4 tháng & Khí hậu NASA POWER lịch sử
        self.df_calendar = pq.read_table(SERVING_DIR / "planting_calendar.parquet").to_pandas()
        self.df_official_cal = pq.read_table(STAGING_DIR / "agronomy_calendar_staging.parquet").to_pandas()
        self.df_clim_cal = pq.read_table(STAGING_DIR / "climate_crop_calendar.parquet").to_pandas()
        self.df_nasa = pq.read_table(STAGING_DIR / "climate_nasa_power_staging.parquet").to_pandas()
        self.df_rules = pq.read_table(STAGING_DIR / "agronomic_rules_matrix.parquet").to_pandas()

        # 4. Đọc các file JSON / GeoJSON tổng hợp Serving
        self.districts_geojson = self._load_json(SERVING_DIR / "gialai_districts_simplified.geojson", {"type": "FeatureCollection", "features": []})
        self.districts_summary = self._load_json(SERVING_DIR / "districts_summary_clean.json", [])
        self.clusters_summary = self._load_json(SERVING_DIR / "clusters_summary.json", [])
        self.benchmark_results = self._load_json(SERVING_DIR / "benchmark_results.json", {})
        self.audit_dq = self._load_json(SERVING_DIR / "audit_data_quality_summary.json", {})
        self.ml_audit = self._load_json(SERVING_DIR / "ml_audit_summary.json", {})
        self.dss_tests = self._load_json(SERVING_DIR / "dss_test_summary.json", [])
        self.sources_meta = self._load_json(CONFIG_DIR / "sources.json", {})
        self.settings_meta = self._load_json(CONFIG_DIR / "settings.json", {})

        # 5. Đọc Open-Meteo metadata trạm (28 trạm)
        self.om_stations: List[Dict[str, Any]] = []
        om_fc_dir = RAW_DIR / "open_meteo" / "forecast"
        for fp in sorted(om_fc_dir.glob("forecast_*.json")):
            data = self._load_json(fp, {})
            if data:
                self.om_stations.append({
                    "station_id": fp.stem.replace("forecast_", ""),
                    "file_path": fp,
                    "latitude": float(data.get("latitude", 0.0)),
                    "longitude": float(data.get("longitude", 0.0)),
                })

        # 6. Đọc Data Catalog (CSV đã chuẩn hóa) & Bảng tổng hợp 12 tháng
        cat_path = DATA_DIR / "data_catalog.csv"
        self.catalog_records = pd.read_csv(cat_path).fillna("").to_dict(orient="records") if cat_path.exists() else []
        msum_path = SERVING_DIR / "suitability_monthly_summary.csv"
        self.monthly_summary = pd.read_csv(msum_path).to_dict(orient="records") if msum_path.exists() else []

        # 7. Xây dựng chỉ mục không gian STRtree (EPSG:32649) từ grid_1km_web.geojson.gz phục vụ tính giao cắt Polygon
        self.to_utm49n = Transformer.from_crs("EPSG:4326", "EPSG:32649", always_xy=True)

        def _proj_coords(coords):
            x, y = self.to_utm49n.transform(coords[:, 0], coords[:, 1])
            return np.column_stack([x, y])

        self._proj_coords = _proj_coords
        self.grid_utm_geoms: List[Any] = []
        self.grid_utm_ids: List[str] = []
        grid_gz_path = SERVING_DIR / "grid_1km_web.geojson.gz"
        if grid_gz_path.exists():
            with gzip.open(grid_gz_path, "rt", encoding="utf-8") as gf:
                gj = json.load(gf)
            for feat in gj.get("features", []):
                gid = feat["properties"]["grid_id"]
                g_wgs = shape(feat["geometry"])
                g_utm = shapely_vec_transform(g_wgs, _proj_coords)
                if not g_utm.is_valid:
                    g_utm = make_valid(g_utm)
                self.grid_utm_geoms.append(g_utm)
                self.grid_utm_ids.append(gid)
            self.strtree = STRtree(self.grid_utm_geoms)
        else:
            self.strtree = None

    def analyze_polygon_intersection(
        self,
        geometry_geojson: Dict[str, Any],
        crop: str = "maize",
        sowing_month: int = 5,
        irrigation_available: bool = False,
        land_use_type: str = "unknown",
    ) -> Dict[str, Any]:
        """Tính diện tích giao cắt polygon với lưới 1km và tổng hợp chỉ số có trọng số diện tích."""
        if self.strtree is None:
            raise RuntimeError("Chưa nạp được lưới không gian STRtree từ grid_1km_web.geojson.gz")

        raw_geom = shape(geometry_geojson)
        if not raw_geom.is_valid:
            raw_geom = make_valid(raw_geom)

        parcel_utm = shapely_vec_transform(raw_geom, self._proj_coords)
        if not parcel_utm.is_valid:
            parcel_utm = make_valid(parcel_utm)

        parcel_area_m2 = float(parcel_utm.area)
        if parcel_area_m2 < 10.0:
            return {
                "status": "TOO_SMALL",
                "message": "Ranh giới polygon quá nhỏ (< 10 m²). Vui lòng vẽ thửa đất lớn hơn.",
                "parcel_area_ha": round(parcel_area_m2 / 10000.0, 4),
                "profit_forecast_included": False,
            }

        cand_indices = self.strtree.query(parcel_utm)
        hits: List[Dict[str, Any]] = []
        for idx in cand_indices:
            cell_geom = self.grid_utm_geoms[int(idx)]
            if not parcel_utm.intersects(cell_geom):
                continue
            inter_area = float(parcel_utm.intersection(cell_geom).area)
            if inter_area > 0.1:
                gid = self.grid_utm_ids[int(idx)]
                hits.append({"grid_id": gid, "area_m2": inter_area, "row": self.grid_by_id[gid]})

        covered_m2 = sum(h["area_m2"] for h in hits)
        if not hits or covered_m2 <= 0.1:
            return {
                "status": "OUT_OF_BOUNDS",
                "message": "Polygon nằm hoàn toàn ngoài phạm vi dữ liệu 22.160 ô lưới của tỉnh Gia Lai.",
                "parcel_area_ha": round(parcel_area_m2 / 10000.0, 2),
                "covered_area_ha": 0.0,
                "coverage_pct": 0.0,
                "intersected_cells_count": 0,
                "profit_forecast_included": False,
            }

        coverage_pct = min(100.0, covered_m2 / parcel_area_m2 * 100.0)
        status_code = "OK" if coverage_pct >= 99.0 else "PARTIAL_COVERAGE"

        def _wmean(key: str) -> Optional[float]:
            num, den = 0.0, 0.0
            for h in hits:
                v = h["row"].get(key)
                if v is not None and not pd.isna(v):
                    num += float(v) * h["area_m2"]
                    den += h["area_m2"]
            return round(num / den, 2) if den > 0 else None

        # Tổng hợp thuộc tính có trọng số diện tích giao cắt
        w_elev = _wmean("elevation_m")
        w_slope = _wmean("slope_deg")
        w_ph_clean = _wmean("soil_ph_clean")
        w_ph_raw = _wmean("soil_ph_raw")
        w_soc = _wmean("soil_soc_g_kg")
        w_sand = _wmean("soil_sand_pct")
        w_clay = _wmean("soil_clay_pct")
        w_rain = _wmean("climate_precip_annual_mm")
        w_temp = _wmean("climate_temp_annual_mean_c")

        raw_soil_area = sum(h["area_m2"] for h in hits if not h["row"].get("is_soil_imputed", False))
        water_area = sum(h["area_m2"] for h in hits if h["row"].get("is_water_or_nodata", False))
        raw_soil_pct = round(raw_soil_area / covered_m2 * 100.0, 1)
        water_pct = round(water_area / covered_m2 * 100.0, 1)

        # Phân bố diện tích theo lớp S1, S2, S3, N, Không đủ dữ liệu cho tháng được chọn
        def _crop_dist_and_profile(crop_key: str) -> Tuple[Dict[str, float], List[Dict[str, Any]], float]:
            class_areas: Dict[str, float] = {"S1": 0.0, "S2": 0.0, "S3": 0.0, "N": 0.0, "Không đủ dữ liệu": 0.0}
            lookup = self.maize_by_grid if crop_key == "maize" else self.peanut_by_grid
            m_idx = sowing_month - 1

            monthly_profile = []
            for m in range(1, 13):
                s_num, s_den = 0.0, 0.0
                for h in hits:
                    gid = h["grid_id"]
                    is_wat = bool(h["row"].get("is_water_or_nodata", False))
                    lst = lookup.get(gid, [])
                    rec_m = lst[m - 1] if len(lst) >= m else None
                    if is_wat or rec_m is None:
                        if m == sowing_month:
                            class_areas["Không đủ dữ liệu"] += h["area_m2"]
                        continue
                    sc = float(rec_m["suitability_score"])
                    cls = str(rec_m["fao_suitability_class"])
                    s_num += sc * h["area_m2"]
                    s_den += h["area_m2"]
                    if m == sowing_month:
                        class_areas[cls] = class_areas.get(cls, 0.0) + h["area_m2"]
                monthly_profile.append({
                    "month": m,
                    "weighted_score": round(s_num / s_den, 1) if s_den > 0 else 0.0,
                })

            dist_pct = {k: round(v / covered_m2 * 100.0, 1) for k, v in class_areas.items() if v > 0}
            active_score = monthly_profile[m_idx]["weighted_score"]
            return dist_pct, monthly_profile, active_score

        maize_dist, maize_12m, maize_score = _crop_dist_and_profile("maize")
        peanut_dist, peanut_12m, peanut_score = _crop_dist_and_profile("peanut")

        # Tóm tắt danh sách huyện và ô lưới giao cắt (top 15 ô theo diện tích)
        districts = sorted({str(h["row"]["district_name"]) for h in hits if h["row"].get("district_name")})
        hits_sorted = sorted(hits, key=lambda x: x["area_m2"], reverse=True)
        top_cells = [
            {
                "grid_id": h["grid_id"],
                "district_name": h["row"]["district_name"],
                "intersect_ha": round(h["area_m2"] / 10000.0, 3),
                "share_pct": round(h["area_m2"] / covered_m2 * 100.0, 1),
                "is_soil_imputed": bool(h["row"].get("is_soil_imputed", False)),
                "is_water_or_nodata": bool(h["row"].get("is_water_or_nodata", False)),
            }
            for h in hits_sorted[:15]
        ]

        # Thời tiết ngắn hạn tại tâm polygon
        centroid_wgs = raw_geom.centroid
        st = self.find_nearest_om_station(float(centroid_wgs.y), float(centroid_wgs.x))
        fc_meta = self.get_forecast_status_meta()
        fc_data = self.get_station_forecast(st["station_id"]) if st else {}

        best_m_maize = max(maize_12m, key=lambda x: x["weighted_score"])
        best_m_peanut = max(peanut_12m, key=lambda x: x["weighted_score"])

        # Yếu tố hạn chế & khuyến cáo kiểm tra hiện trạng đất
        limiting = []
        if w_slope is not None and w_slope > 15.0:
            limiting.append(f"Độ dốc trung bình cao ({w_slope}°), nguy cơ xói mòn khi canh tác.")
        if w_ph_clean is not None and w_ph_clean < 5.2:
            limiting.append(f"Đất có xu hướng chua (pH TB {w_ph_clean}), cần xét nghiệm đất tại ruộng.")
        if not irrigation_available and sowing_month in [12, 1, 2, 3]:
            limiting.append("Tháng gieo rơi vào mùa khô Tây Nguyên và chưa có tưới bổ sung.")
        if raw_soil_pct < 90.0:
            limiting.append(f"Chỉ {raw_soil_pct}% diện tích có dữ liệu SoilGrids gốc (phần còn lại là giá trị nội suy).")
        if water_pct > 0:
            limiting.append(f"Có {water_pct}% diện tích giao cắt rơi vào vùng mặt nước hoặc ô NoData GAEZ.")
        if land_use_type in ("forest", "water", "protected"):
            limiting.append("Người dùng khai báo khu vực thuộc đất rừng / mặt nước / bảo tồn — KHÔNG khuyến nghị canh tác.")

        return {
            "status": status_code,
            "parcel_area_ha": round(parcel_area_m2 / 10000.0, 2),
            "covered_area_ha": round(covered_m2 / 10000.0, 2),
            "coverage_pct": round(coverage_pct, 1),
            "intersected_cells_count": len(hits),
            "districts": districts,
            "crop": crop,
            "sowing_month": sowing_month,
            "irrigation_available": irrigation_available,
            "land_use_type": land_use_type,
            "weighted_properties": {
                "elevation_m": w_elev,
                "slope_deg": w_slope,
                "soil_ph_clean": w_ph_clean,
                "soil_ph_raw": w_ph_raw,
                "soil_soc_g_kg": w_soc,
                "soil_sand_pct": w_sand,
                "soil_clay_pct": w_clay,
                "climate_precip_annual_mm": w_rain,
                "climate_temp_annual_mean_c": w_temp,
                "raw_soil_coverage_pct": raw_soil_pct,
                "water_or_nodata_pct": water_pct,
            },
            "maize": {
                "weighted_score_at_month": maize_score,
                "class_area_pct": maize_dist,
                "best_month": best_m_maize["month"],
                "best_month_score": best_m_maize["weighted_score"],
                "monthly_12_scores": maize_12m,
            },
            "peanut": {
                "weighted_score_at_month": peanut_score,
                "class_area_pct": peanut_dist,
                "best_month": best_m_peanut["month"],
                "best_month_score": best_m_peanut["weighted_score"],
                "monthly_12_scores": peanut_12m,
            },
            "short_term_weather": {
                "station_id": st["station_id"] if st else None,
                "forecast_status": "EXPIRED" if fc_meta["is_expired"] else fc_meta["overall_status"],
                "precip_7d_mm": fc_data.get("precip_7d_mm") if not fc_meta["is_expired"] else None,
                "last_updated_utc": fc_meta.get("last_successful_update_utc"),
            },
            "limiting_factors": limiting,
            "top_intersected_cells": top_cells,
            "profit_forecast_included": False,
            "scientific_disclaimers": [
                "Kết quả tổng hợp theo diện tích giao cắt với ô lưới 1 km (từ DEM 30m, SoilGrids 250m, GAEZ v5 ~9km, NASA POWER ~50km); không thay thế khảo sát mẫu đất tại ruộng.",
                "Chưa có dữ liệu hiện trạng sử dụng đất cấp thửa; cần xác minh không thuộc đất rừng, mặt nước hoặc khu vực hạn chế trước khi canh tác.",
                "Đã loại bỏ dự báo lợi nhuận chưa kiểm chứng khỏi phạm vi khuyến nghị.",
            ],
        }

    def find_nearest_grid(self, lat: float, lon: float, max_dist_km: float = 2.5) -> Tuple[Optional[Dict[str, Any]], float]:
        """Tìm ô lưới 1km gần nhất theo khoảng cách xấp xỉ mặt cầu; trả về None nếu ngoài phạm vi Gia Lai."""
        dlat = np.radians(self.coords_lat - lat)
        dlon = np.radians(self.coords_lon - lon)
        a = np.sin(dlat / 2) ** 2 + math.cos(math.radians(lat)) * np.cos(np.radians(self.coords_lat)) * np.sin(dlon / 2) ** 2
        dists = 2.0 * 6371.0 * np.arcsin(np.sqrt(np.clip(a, 0.0, 1.0)))
        idx = int(np.argmin(dists))
        min_d = float(dists[idx])
        if min_d > max_dist_km:
            return None, min_d
        gid = str(self.grid_ids_arr[idx])
        return self.grid_by_id[gid], round(min_d, 3)

    def find_nearest_om_station(self, lat: float, lon: float) -> Optional[Dict[str, Any]]:
        if not self.om_stations:
            return None
        best = min(self.om_stations, key=lambda s: _haversine_km(lat, lon, s["latitude"], s["longitude"]))
        return best

    def get_forecast_status_meta(self) -> Dict[str, Any]:
        status_file = RAW_DIR / "open_meteo" / "forecast_status.json"
        if status_file.exists():
            meta = self._load_json(status_file, {})
            last_ok = meta.get("last_successful_update_utc")
            data_ver = int(meta.get("data_version", 1))
            overall = meta.get("overall_status", "UNKNOWN")
        else:
            # Suy ra từ mtime của file forecast đầu tiên nếu chưa có forecast_status.json
            sample_fp = self.om_stations[0]["file_path"] if self.om_stations else None
            if sample_fp and sample_fp.exists():
                mtime = datetime.fromtimestamp(sample_fp.stat().st_mtime, tz=timezone.utc)
                last_ok = mtime.isoformat()
                overall = "CACHED_INITIAL"
            else:
                last_ok = None
                overall = "UNAVAILABLE"
            data_ver = 1

        is_expired = True
        age_hours: Optional[float] = None
        if last_ok:
            try:
                ts = datetime.fromisoformat(last_ok.replace("Z", "+00:00"))
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                age_hours = round((datetime.now(timezone.utc) - ts).total_seconds() / 3600.0, 2)
                is_expired = age_hours > FORECAST_EXPIRE_HOURS
            except Exception:
                is_expired = True

        return {
            "overall_status": overall,
            "data_version": data_ver,
            "last_successful_update_utc": last_ok,
            "age_hours": age_hours,
            "is_expired": is_expired,
            "expire_threshold_hours": FORECAST_EXPIRE_HOURS,
        }

    def get_station_forecast(self, station_id: str) -> Dict[str, Any]:
        fp = RAW_DIR / "open_meteo" / "forecast" / f"forecast_{station_id}.json"
        if not fp.exists():
            return {"station_id": station_id, "available": False, "daily": [], "precip_7d_mm": None, "max_daily_precip_mm": None}

        raw = self._load_json(fp, {})
        hourly = raw.get("hourly", {})
        times = hourly.get("time", [])
        temps = hourly.get("temperature_2m", [])
        rhs = hourly.get("relative_humidity_2m", [])
        precips = hourly.get("precipitation", [])
        et0s = hourly.get("et0_fao_evapotranspiration", [])
        winds = hourly.get("wind_speed_10m", [])

        df_h = pd.DataFrame({
            "time": times,
            "temp": temps,
            "rh": rhs,
            "precip": precips,
            "et0": et0s,
            "wind": winds,
        })
        if df_h.empty:
            return {"station_id": station_id, "available": False, "daily": [], "precip_7d_mm": None, "max_daily_precip_mm": None}

        df_h["date"] = df_h["time"].astype(str).str.slice(0, 10)
        daily_df = df_h.groupby("date", as_index=False).agg(
            temp_mean_c=("temp", lambda x: round(float(np.mean(x)), 1)),
            temp_max_c=("temp", lambda x: round(float(np.max(x)), 1)),
            temp_min_c=("temp", lambda x: round(float(np.min(x)), 1)),
            rh_mean_pct=("rh", lambda x: round(float(np.mean(x)), 1)),
            precip_sum_mm=("precip", lambda x: round(float(np.sum(x)), 1)),
            et0_sum_mm=("et0", lambda x: round(float(np.sum(x)), 1)),
            wind_max_kmh=("wind", lambda x: round(float(np.max(x)), 1)),
        )
        precip_7d = round(float(daily_df["precip_sum_mm"].sum()), 1)
        max_daily_p = round(float(daily_df["precip_sum_mm"].max()), 1)
        return {
            "station_id": station_id,
            "available": True,
            "latitude": raw.get("latitude"),
            "longitude": raw.get("longitude"),
            "precip_7d_mm": precip_7d,
            "max_daily_precip_mm": max_daily_p,
            "daily": daily_df.to_dict(orient="records"),
        }

    def get_climate_month_row(self, climate_cell_id: str, sowing_month: int) -> Optional[Dict[str, Any]]:
        sub = self.df_clim_cal[(self.df_clim_cal["climate_cell_id"] == climate_cell_id) & (self.df_clim_cal["sowing_month"] == sowing_month)]
        if sub.empty:
            return None
        return sub.iloc[0].to_dict()


_STORE_INSTANCE: Optional[AgriPulseDataStore] = None


def get_store() -> AgriPulseDataStore:
    global _STORE_INSTANCE
    if _STORE_INSTANCE is None:
        _STORE_INSTANCE = AgriPulseDataStore()
    return _STORE_INSTANCE
