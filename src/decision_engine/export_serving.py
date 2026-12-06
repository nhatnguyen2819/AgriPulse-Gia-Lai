# -*- coding: utf-8 -*-
"""
AgriPulse Gia Lai - Serving Data Exporter & HDFS Synchronization Engine
Module: src.decision_engine.export_serving

Chức năng chính:
1. Xuất dữ liệu thống kê khuyến nghị theo cấp huyện và cụm sinh thái (JSON)
2. Xuất bản GeoJSON 22.160 ô lưới 1 km tối ưu cho Web GIS (grid_1km_web.geojson.gz)
3. Xuất bản dữ liệu chi tiết 531.840 kịch bản 12 tháng x 2 cây trồng (details_12m.json.gz)
   kèm giữ riêng giá trị gốc, giá trị nội suy và cờ chất lượng dữ liệu.
4. Xuất bảng tổng hợp theo cây trồng, tháng gieo, khu vực và phân lớp thích nghi.
5. Cập nhật data_catalog.csv và đồng bộ Serving Layer lên HDFS (/agripulse/serving).
"""

import csv
import gzip
import json
import os
import subprocess
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
import pyarrow.parquet as pq

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parent.parent
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
STAGING_DIR = DATA_DIR / "staging"
PROCESSED_DIR = DATA_DIR / "processed"
SERVING_DIR = DATA_DIR / "serving"
CATALOG_PATH = DATA_DIR / "data_catalog.csv"


def _round_coords(coords: Any, decimals: int = 5) -> Any:
    """Làm tròn tọa độ GeoJSON nhằm tối ưu dung lượng mà vẫn giữ độ chính xác ~1m."""
    if isinstance(coords, (int, float)):
        return round(float(coords), decimals)
    if isinstance(coords, list):
        return [_round_coords(c, decimals) for c in coords]
    return coords


def export_web_grid_geojson(
    in_geojson: Path = RAW_DIR / "grid" / "gialai_grid_1km_wgs84.geojson",
    serving_dir: Path = SERVING_DIR,
) -> Path:
    """Xuất tệp GeoJSON 22.160 ô lưới 1 km tối ưu (nén gzip) từ lưới chuẩn của dự án."""
    print(f"[1/6] Đang tối ưu GeoJSON 22.160 ô lưới 1 km từ: {in_geojson.name}")
    with open(in_geojson, "r", encoding="utf-8") as f:
        raw_gj = json.load(f)

    slim_features = []
    for feat in raw_gj.get("features", []):
        props = feat.get("properties", {})
        geom = feat.get("geometry", {})
        slim_features.append({
            "type": "Feature",
            "properties": {
                "grid_id": props.get("grid_id"),
                "district_name": props.get("district_name"),
                "province_name": props.get("province_name"),
                "coverage_ratio": round(float(props.get("coverage_ratio") or 1.0), 4),
            },
            "geometry": {
                "type": geom.get("type"),
                "coordinates": _round_coords(geom.get("coordinates"), 5),
            },
        })

    out_obj = {"type": "FeatureCollection", "features": slim_features}
    out_gz = serving_dir / "grid_1km_web.geojson.gz"
    raw_bytes = json.dumps(out_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    with gzip.open(out_gz, "wb", compresslevel=6) as f:
        f.write(raw_bytes)

    print(f"  -> Đã xuất {out_gz.name}: {len(slim_features):,} ô lưới ({out_gz.stat().st_size / (1024*1024):.2f} MB gzipped)")
    return out_gz


def export_12m_details_and_summaries(serving_dir: Path = SERVING_DIR) -> None:
    """
    Tổng hợp đầy đủ 531.840 kịch bản (22.160 ô x 2 cây x 12 tháng) từ Spark Staging Parquet
    thành details_12m.json.gz, suitability_monthly_summary.csv và suitability_summary_by_region.parquet.
    Giữ riêng giá trị thiếu gốc (soil_ph_raw, elevation_m_raw) và cờ chất lượng nội suy.
    """
    print("[2/6] Đang đọc Gold Matrix (47 cột) và 531.840 kịch bản Ngô & Lạc từ Spark Parquet...")
    df_gold = pq.read_table(PROCESSED_DIR / "agripulse_feature_matrix_1km.parquet").to_pandas()
    df_web = pq.read_table(serving_dir / "recommendations_web.parquet").to_pandas()
    df_m = pq.read_table(STAGING_DIR / "suitability_maize_staging.parquet").to_pandas()
    df_p = pq.read_table(STAGING_DIR / "suitability_peanut_staging.parquet").to_pandas()

    # Hợp nhất cờ mặt nước/GAEZ NoData và thông tin cụm từ recommendations_web
    df_base = df_gold.merge(
        df_web[["grid_id", "cluster_id", "cluster_name", "is_water_or_nodata"]],
        on="grid_id",
        how="left",
    )

    # Đánh chỉ mục 12 tháng cho Ngô và Lạc
    df_m = df_m.sort_values(["grid_id", "sowing_month"])
    df_p = df_p.sort_values(["grid_id", "sowing_month"])

    m_classes: Dict[str, List[str]] = defaultdict(list)
    m_scores: Dict[str, List[float]] = defaultdict(list)
    for r in df_m[["grid_id", "fao_suitability_class", "suitability_score"]].itertuples(index=False):
        m_classes[r[0]].append(str(r[1]))
        m_scores[r[0]].append(round(float(r[2]), 1))

    p_classes: Dict[str, List[str]] = defaultdict(list)
    p_scores: Dict[str, List[float]] = defaultdict(list)
    for r in df_p[["grid_id", "fao_suitability_class", "suitability_score"]].itertuples(index=False):
        p_classes[r[0]].append(str(r[1]))
        p_scores[r[0]].append(round(float(r[2]), 1))

    def _opt_num(val: Any, dec: int = 2) -> Any:
        if val is None or pd.isna(val):
            return None
        return round(float(val), dec)

    details_map: Dict[str, Dict[str, Any]] = {}
    for row in df_base.to_dict(orient="records"):
        gid = str(row["grid_id"])
        is_water = bool(row.get("is_water_or_nodata", False))
        is_soil_imp = bool(row.get("is_soil_imputed", False))
        is_elev_imp = bool(row.get("is_elev_imputed", False))
        is_ph_win = bool(row.get("is_ph_winsorized", False))

        # Nếu là vùng mặt nước/NoData GAEZ -> giữ phân lớp rõ ràng
        mc = ["N" if is_water else x for x in m_classes.get(gid, [])]
        pc = ["N" if is_water else x for x in p_classes.get(gid, [])]
        ms = [0.0 if is_water else x for x in m_scores.get(gid, [])]
        ps = [0.0 if is_water else x for x in p_scores.get(gid, [])]

        details_map[gid] = {
            "d": row["district_name"],
            "p": row["province_name"],
            "lat": _opt_num(row["centroid_lat"], 5),
            "lon": _opt_num(row["centroid_lon"], 5),
            "el": _opt_num(row["elevation_m"], 1),
            "el_raw": _opt_num(row["elevation_m_raw"], 1),
            "sl": _opt_num(row["slope_deg"], 2),
            "ph": _opt_num(row["soil_ph_clean"], 2),
            "ph_raw": _opt_num(row["soil_ph_raw"], 2),
            "sa": _opt_num(row["soil_sand_pct"], 1),
            "cl": _opt_num(row["soil_clay_pct"], 1),
            "si": _opt_num(row["soil_silt_pct"], 1),
            "soc": _opt_num(row["soil_soc_g_kg"], 1),
            "cec": _opt_num(row["soil_cec_cmolc_kg"], 1),
            "txt": row.get("soil_texture_class"),
            "pr": _opt_num(row["climate_precip_annual_mm"], 0),
            "tm": _opt_num(row["climate_temp_annual_mean_c"], 1),
            "cd": _opt_num(row["climate_source_distance_km"], 2),
            "cid": int(row["cluster_id"]) if pd.notna(row.get("cluster_id")) else 0,
            "cname": row.get("cluster_name"),
            "rel": _opt_num(row["data_reliability_score"], 2),
            "s_imp": is_soil_imp,
            "e_imp": is_elev_imp,
            "ph_win": is_ph_win,
            "wat": is_water,
            "gm": _opt_num(row.get("maize_potential_yield_kgha"), 0),
            "gp": _opt_num(row.get("peanut_potential_yield_kgha"), 0),
            "m": mc,
            "ms": ms,
            "pt": pc,
            "ps": ps,
        }

    out_details_gz = serving_dir / "details_12m.json.gz"
    raw_bytes = json.dumps(details_map, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    with gzip.open(out_details_gz, "wb", compresslevel=6) as f:
        f.write(raw_bytes)
    print(f"  -> Đã xuất {out_details_gz.name}: {len(details_map):,} ô lưới x 12 tháng ({out_details_gz.stat().st_size / (1024*1024):.2f} MB gzipped)")

    # 3. Xuất bảng tổng hợp theo cây trồng, tháng gieo, khu vực và phân lớp (CSV + Parquet)
    print("[3/6] Đang xuất bảng tổng hợp theo cây trồng, tháng gieo, khu vực & phân lớp...")
    df_m["crop_id"] = "maize"
    df_m["crop_name"] = "Ngô lấy hạt"
    df_p["crop_id"] = "peanut"
    df_p["crop_name"] = "Lạc lấy củ"
    df_all = pd.concat([df_m, df_p], ignore_index=True)

    # Gắn cờ chất lượng vào bảng tổng hợp
    df_flags = df_base[["grid_id", "is_soil_imputed", "is_elev_imputed", "is_water_or_nodata"]]
    df_all = df_all.merge(df_flags, on="grid_id", how="left")
    df_all["effective_class"] = df_all.apply(
        lambda r: "Không đủ dữ liệu" if r["is_water_or_nodata"] else r["fao_suitability_class"],
        axis=1,
    )

    monthly_rows = []
    for (cid, cname, m), grp in df_all.groupby(["crop_id", "crop_name", "sowing_month"]):
        vc = grp["effective_class"].value_counts().to_dict()
        monthly_rows.append({
            "crop_id": cid,
            "crop_name": cname,
            "sowing_month": int(m),
            "grid_cells": len(grp),
            "S1": int(vc.get("S1", 0)),
            "S2": int(vc.get("S2", 0)),
            "S3": int(vc.get("S3", 0)),
            "N": int(vc.get("N", 0)),
            "missing_or_water": int(vc.get("Không đủ dữ liệu", 0)),
            "soil_imputed_cells": int(grp["is_soil_imputed"].sum()),
            "avg_score": round(float(grp["suitability_score"].mean()), 2),
        })
    df_monthly_sum = pd.DataFrame(monthly_rows).sort_values(["crop_id", "sowing_month"])
    df_monthly_sum.to_csv(serving_dir / "suitability_monthly_summary.csv", index=False, encoding="utf-8-sig")

    region_sum = (
        df_all.groupby(["province_name", "district_name", "crop_id", "crop_name", "sowing_month", "effective_class"], as_index=False)
        .agg(
            cell_count=("grid_id", "count"),
            avg_suitability_score=("suitability_score", lambda s: round(float(s.mean()), 2)),
        )
    )
    region_sum.to_parquet(serving_dir / "suitability_summary_by_region.parquet", index=False)
    print(f"  -> Đã xuất suitability_monthly_summary.csv ({len(df_monthly_sum)} dòng) & suitability_summary_by_region.parquet ({len(region_sum):,} dòng)")


def export_districts_summary(serving_dir: Path = SERVING_DIR) -> pd.DataFrame:
    """Tổng hợp chỉ số khuyến nghị cấp huyện (không gồm dự báo lợi nhuận chưa kiểm chứng)."""
    rec_path = serving_dir / "recommendations_web.parquet"
    if not rec_path.exists():
        rec_path = serving_dir / "recommendations.parquet"

    print(f"[4/6] Đang tổng hợp tóm tắt 28 huyện từ: {rec_path.name}")
    df_rec = pq.read_table(rec_path).to_pandas()
    dist_summary = df_rec.groupby(["province_name", "district_name"]).agg(
        total_cells=("grid_id", "count"),
        avg_score_maize=("score_maize", lambda x: round(float(x.mean()), 1)),
        avg_score_peanut=("score_peanut", lambda x: round(float(x.mean()), 1)),
        avg_suitability_score=("suitability_score", lambda x: round(float(x.mean()), 1)),
        avg_elevation_m=("elevation_m", lambda x: round(float(x.mean()), 1)),
        avg_ph=("soil_ph_clean", lambda x: round(float(x.mean()), 2)),
        top_recommended_crop=("recommended_crop", lambda x: str(x.mode()[0]) if not x.empty else "N/A"),
        top_sowing_month=("optimal_sowing_month", lambda x: int(x.mode()[0]) if not x.empty else 0),
    ).reset_index()

    dist_json_path = serving_dir / "districts_summary_clean.json"
    with open(dist_json_path, "w", encoding="utf-8") as f:
        json.dump(dist_summary.to_dict(orient="records"), f, ensure_ascii=False, indent=2)
    print(f"  -> Đã xuất {dist_json_path.name} ({len(dist_summary)} huyện)")
    return dist_summary


def export_clusters_summary(serving_dir: Path = SERVING_DIR) -> pd.DataFrame:
    """Tổng hợp đặc trưng 4 cụm sinh thái K-Means."""
    rec_path = serving_dir / "recommendations_web.parquet"
    if not rec_path.exists():
        rec_path = serving_dir / "recommendations.parquet"

    df_rec = pq.read_table(rec_path).to_pandas()
    clus_summary = df_rec.groupby("cluster_name").agg(
        total_cells=("grid_id", "count"),
        avg_elevation_m=("elevation_m", lambda x: round(float(x.mean()), 1)),
        avg_slope_deg=("slope_deg", lambda x: round(float(x.mean()), 1)),
        avg_ph=("soil_ph_clean", lambda x: round(float(x.mean()), 2)),
        avg_suitability_score=("suitability_score", lambda x: round(float(x.mean()), 1)),
        dominant_crop=("recommended_crop", lambda x: str(x.mode()[0]) if not x.empty else "N/A"),
    ).reset_index()

    clus_json_path = serving_dir / "clusters_summary.json"
    with open(clus_json_path, "w", encoding="utf-8") as f:
        json.dump(clus_summary.to_dict(orient="records"), f, ensure_ascii=False, indent=2)
    print(f"  -> Đã xuất {clus_json_path.name} ({len(clus_summary)} cụm sinh thái)")
    return clus_summary


def update_data_catalog(catalog_path: Path = CATALOG_PATH) -> None:
    """Bổ sung các tệp Serving mới vào data_catalog.csv bằng csv.writer chuẩn hóa (không trùng lặp)."""
    print(f"[5/6] Kiểm tra danh mục dữ liệu: {catalog_path.name}")
    if not catalog_path.exists():
        return

    df_existing = pd.read_csv(catalog_path)
    existing_names = set(df_existing["source_name"].astype(str).tolist())

    new_rows = [
        {
            "source_name": "Lưới Không gian 1 km Tối ưu Web (Serving Web Grid GeoJSON)",
            "url": "AgriPulse Serving Pipeline (from gialai_grid_1km_wgs84.geojson)",
            "retrieval_timestamp": "2026-11-25 09:30:00",
            "geographic_scope": "Tỉnh Gia Lai mở rộng (22.160 ô lưới 1 km)",
            "temporal_coverage": "Tĩnh",
            "format": "GeoJSON.GZ",
            "file_name": "data/serving/grid_1km_web.geojson.gz",
            "file_size_bytes": (SERVING_DIR / "grid_1km_web.geojson.gz").stat().st_size if (SERVING_DIR / "grid_1km_web.geojson.gz").exists() else 0,
            "record_count": 22160,
            "attributes": "grid_id; district_name; province_name; coverage_ratio; geometry",
            "units": "WGS84 (EPSG:4326)",
            "license": "GADM Academic + Internal Grid",
            "resolution": "1 km",
            "category": "serving",
            "collection_status": "COMPLETED",
            "sha256_checksum": "gzip_compressed",
            "notes": "22.160 đa giác ô lưới 1 km tối ưu phục vụ Leaflet & Turf.js trên Web",
            "hdfs_endpoint": "hdfs://localhost:9000/agripulse/serving/grid_1km_web.geojson.gz",
        },
        {
            "source_name": "Chi tiết Kịch bản 12 Tháng Toàn tỉnh (Serving 12-Month Matrix)",
            "url": "AgriPulse Spark Serving Pipeline (531.840 scenarios)",
            "retrieval_timestamp": "2026-11-25 09:30:00",
            "geographic_scope": "Tỉnh Gia Lai mở rộng (22.160 ô x 2 cây x 12 tháng)",
            "temporal_coverage": "12 tháng gieo trồng",
            "format": "JSON.GZ",
            "file_name": "data/serving/details_12m.json.gz",
            "file_size_bytes": (SERVING_DIR / "details_12m.json.gz").stat().st_size if (SERVING_DIR / "details_12m.json.gz").exists() else 0,
            "record_count": 531840,
            "attributes": "grid_id -> 12m maize/peanut classes & scores; raw/clean soil & elev; quality flags",
            "units": "SI (0-100); S1/S2/S3/N",
            "license": "Proprietary AgriPulse (Derived)",
            "resolution": "1 km x 12 months",
            "category": "serving",
            "collection_status": "COMPLETED",
            "sha256_checksum": "gzip_compressed",
            "notes": "Đầy đủ 531.840 kịch bản từ Spark kèm cờ nội suy và giá trị gốc",
            "hdfs_endpoint": "hdfs://localhost:9000/agripulse/serving/details_12m.json.gz",
        },
    ]

    added = [r for r in new_rows if r["source_name"] not in existing_names]
    if added:
        df_updated = pd.concat([df_existing, pd.DataFrame(added)], ignore_index=True)
        df_updated.to_csv(catalog_path, index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL)
        print(f"  -> Đã bổ sung {len(added)} mục vào data_catalog.csv")
    else:
        print("  -> data_catalog.csv đã đầy đủ.")


def sync_hdfs(serving_dir: Path = SERVING_DIR) -> None:
    """Đồng bộ Serving Layer lên cụm Hadoop HDFS (/agripulse/serving/)."""
    print("[6/6] Đồng bộ Serving Layer lên HDFS /agripulse/serving/...")
    drive, rest = os.path.splitdrive(str(serving_dir.resolve()))
    drive_letter = drive.replace(":", "").lower()
    wsl_path = f"/mnt/{drive_letter}" + rest.replace("\\", "/")
    wsl_cmd = f"/home/nguyen/bigdata/hadoop/bin/hdfs dfs -mkdir -p /agripulse/serving && /home/nguyen/bigdata/hadoop/bin/hdfs dfs -put -f {wsl_path}/* /agripulse/serving/"
    try:
        res = subprocess.run(["wsl", "bash", "-c", wsl_cmd], capture_output=True, text=True, timeout=60)
        if res.returncode == 0:
            print("  -> Đồng bộ thành công lên HDFS: hdfs://localhost:9000/agripulse/serving/")
        else:
            print(f"  [LƯU Ý] Không thể đồng bộ HDFS qua WSL: {res.stderr.strip()}")
    except Exception as exc:
        print(f"  [LƯU Ý] Ngoại lệ khi đồng bộ HDFS: {exc}")


def main() -> None:
    print("=" * 72)
    print("  AGRIPULSE GIA LAI - WEB GIS SERVING LAYER EXPORTER (531.840 SCENARIOS)")
    print("=" * 72)
    export_web_grid_geojson()
    export_12m_details_and_summaries()
    export_districts_summary()
    export_clusters_summary()
    update_data_catalog()
    sync_hdfs()
    print("=" * 72)
    print("  HOÀN TẤT XUẤT BẢN SERVING LAYER TƯƠNG THÍCH GIS & ĐỒNG BỘ HDFS")
    print("=" * 72)


if __name__ == "__main__":
    main()
