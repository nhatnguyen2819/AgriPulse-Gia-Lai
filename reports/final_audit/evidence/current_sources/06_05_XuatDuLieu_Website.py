# CELL 2
# Resolve project paths explicitly; an audit can use an isolated data copy.
import os
import sys
from pathlib import Path
_source_root = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src/notebook_runtime.py").is_file())
if str(_source_root) not in sys.path:
    sys.path.insert(0, str(_source_root))
from src.notebook_runtime import PROJECT_ROOT, HDFS_ROOT, HDFS_PATH, wsl_path
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("HADOOP_HOME", r"D:\hadoop")
os.environ.setdefault("hadoop.home.dir", os.environ["HADOOP_HOME"])
print("Interpreter:", sys.executable)
print("Project root:", PROJECT_ROOT, "| HDFS:", HDFS_ROOT)

# 1. Khởi tạo và đọc Serving Layer từ Spark/PyArrow
import os, sys, json, subprocess
from pathlib import Path
import geopandas as gpd
import pandas as pd
import pyarrow.parquet as pq

PROJECT_ROOT = Path((str(PROJECT_ROOT)))
SERVING_DIR = PROJECT_ROOT / "data" / "serving"
BOUNDARY_DIR = PROJECT_ROOT / "data" / "raw" / "boundaries"

df_rec = pq.read_table(SERVING_DIR / "recommendations.parquet").to_pandas()
df_suit = pq.read_table(SERVING_DIR / "crop_suitability.parquet").to_pandas()
df_dq = pq.read_table(SERVING_DIR / "data_quality.parquet").to_pandas()
df_gold = pq.read_table(PROJECT_ROOT / "data" / "processed" / "agripulse_feature_matrix_1km.parquet").to_pandas()
df_gaez = pq.read_table(PROJECT_ROOT / "data" / "staging" / "gaez_1km_staging.parquet").to_pandas()

print(f"Đã nạp dữ liệu Serving: {len(df_rec):,} ô lưới.")

# CELL 3
# 2. Đơn giản hóa GeoJSON ranh giới 28 huyện (Tối ưu tải bản đồ Web)
dist_geojson_in = BOUNDARY_DIR / "gialai_binhdinh_districts_wgs84.geojson"
dist_geojson_out = SERVING_DIR / "gialai_districts_simplified.geojson"

gdf_dist = gpd.read_file(str(dist_geojson_in))
gdf_dist["geometry"] = gdf_dist["geometry"].simplify(tolerance=0.002, preserve_topology=True)

# Gắn thống kê tóm tắt từng huyện (không bao gồm dự báo lợi nhuận chưa kiểm chứng)
dist_stats = df_rec.groupby("district_name").agg(
    total_cells=("grid_id", "count"),
    avg_score_maize=("score_maize", lambda s: round(float(s.mean()), 1)),
    avg_score_peanut=("score_peanut", lambda s: round(float(s.mean()), 1)),
    avg_elevation_m=("elevation_m", lambda s: round(float(s.mean()), 1)),
    avg_ph=("soil_ph_clean", lambda s: round(float(s.mean()), 2)),
    dominant_crop=("recommended_crop", lambda s: str(s.mode()[0]) if not s.empty else "N/A")
).reset_index()

gdf_out = gdf_dist.merge(dist_stats, left_on="NAME_2", right_on="district_name", how="left")
keep_cols = ["GID_2", "NAME_1", "NAME_2", "TYPE_2", "total_cells", "avg_score_maize", "avg_score_peanut", "avg_elevation_m", "avg_ph", "dominant_crop", "geometry"]
gdf_out = gdf_out[[c for c in keep_cols if c in gdf_out.columns]]
gdf_out.to_file(str(dist_geojson_out), driver="GeoJSON")

orig_kb = dist_geojson_in.stat().st_size / 1024
simp_kb = dist_geojson_out.stat().st_size / 1024
print(f"GeoJSON cấp huyện: Gốc = {orig_kb:.1f} KB -> Simplified = {simp_kb:.1f} KB (Giảm {(1 - simp_kb/orig_kb)*100:.1f}%)")

# CELL 4
# 3. Xuất bản lưới Web tinh gọn (loại bỏ lợi nhuận chưa kiểm chứng, bổ sung cờ chất lượng & mặt nước)
df_web = df_rec[[
    "grid_id", "district_id", "district_name", "province_name",
    "centroid_lon", "centroid_lat",
    "elevation_m", "slope_deg", "soil_ph_clean", "soil_sand_pct", "soil_clay_pct", "soil_soc_g_kg",
    "climate_cell_id", "climate_precip_annual_mm", "climate_temp_annual_mean_c",
    "cluster_id", "cluster_name",
    "best_month_maize", "score_maize", "fao_maize",
    "best_month_peanut", "score_peanut", "fao_peanut",
    "recommended_crop", "optimal_sowing_month", "season_name", "suitability_score", "fao_class",
    "primary_limiting_factor", "soil_amendment_advice",
    "pred_maize_rf_kgha", "pred_peanut_rf_kgha", "data_reliability_score"
]].merge(
    df_dq[["grid_id", "is_elev_imputed", "is_soil_imputed", "is_ph_winsorized"]],
    on="grid_id", how="left"
).merge(
    df_gaez[["grid_id", "mze_suit_class_rainfed"]],
    on="grid_id", how="left"
)

df_web["is_water_or_nodata"] = (df_web["elevation_m"] < 0) | (df_web["mze_suit_class_rainfed"].isna())
df_web["land_use_verified"] = False

# Làm tròn gọn nhẹ dung lượng phục vụ Web
for col, dec in [("centroid_lon", 4), ("centroid_lat", 4), ("elevation_m", 1), ("slope_deg", 1),
                 ("soil_ph_clean", 2), ("climate_precip_annual_mm", 0), ("climate_temp_annual_mean_c", 1),
                 ("score_maize", 1), ("score_peanut", 1), ("suitability_score", 1),
                 ("pred_maize_rf_kgha", 0), ("pred_peanut_rf_kgha", 0)]:
    df_web[col] = df_web[col].round(dec)

web_parquet = SERVING_DIR / "recommendations_web.parquet"
df_web.drop(columns=["mze_suit_class_rainfed"]).to_parquet(web_parquet, index=False)

# Xuất districts_summary_clean.json (không có profit chưa kiểm chứng)
dist_clean = df_web.groupby(["province_name", "district_name"]).agg(
    total_cells=("grid_id", "count"),
    avg_score_maize=("score_maize", lambda x: round(float(x.mean()), 1)),
    avg_score_peanut=("score_peanut", lambda x: round(float(x.mean()), 1)),
    avg_suitability_score=("suitability_score", lambda x: round(float(x.mean()), 1)),
    avg_elevation_m=("elevation_m", lambda x: round(float(x.mean()), 1)),
    avg_ph=("soil_ph_clean", lambda x: round(float(x.mean()), 2)),
    top_recommended_crop=("recommended_crop", lambda x: str(x.mode()[0]) if not x.empty else "N/A"),
    top_sowing_month=("optimal_sowing_month", lambda x: int(x.mode()[0]) if not x.empty else 0),
    water_or_nodata_cells=("is_water_or_nodata", "sum")
).reset_index()

with open(SERVING_DIR / "districts_summary_clean.json", "w", encoding="utf-8") as f:
    json.dump(dist_clean.to_dict(orient="records"), f, ensure_ascii=False, indent=2)

# Kiểm chứng đối soát tổng số ô lưới
assert len(df_web) == 22160
assert int(dist_clean["total_cells"].sum()) == 22160
print(f"Đã xuất {web_parquet.name} ({web_parquet.stat().st_size/1024:.1f} KB) và districts_summary_clean.json (28 huyện, tổng 22.160 ô).")

# CELL 5
# Rebuild website JSON/GeoJSON from the newly generated serving tables.
from src.decision_engine import export_serving
export_serving.export_web_grid_geojson()
export_serving.export_12m_details_and_summaries()
export_serving.export_districts_summary()
export_serving.export_clusters_summary()

# 4. Replace datasets rather than merging new and old Parquet part files.
from src.notebook_runtime import sync_serving_hdfs
sync_serving_hdfs()
print("Đã thay thế các tập Serving trên HDFS từ output hiện tại.")
