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

# 1. Khởi tạo SparkSession và cấu hình kết nối HDFS theo tài liệu giảng viên (Bài 4 & Bài 5)
import os, sys, json, glob
from pathlib import Path
import pandas as pd
import pyspark.sql.functions as fn
from pyspark.sql import SparkSession

os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

PROJECT_ROOT = Path((str(PROJECT_ROOT)))

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_06_01_DataQualityAudit") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")
print(f"Spark Version: {spark.version} | Master: {sc.master}")

# CELL 3
# 2. Kiểm kê 29 Notebook từ Giai đoạn 1 đến Giai đoạn 5
nb_files = sorted(glob.glob(str(PROJECT_ROOT / "notebooks" / "**" / "*.ipynb"), recursive=True))
nb_prior = [p for p in nb_files if "06_evaluation" not in p]

audit_nbs = []
for p in nb_prior:
    with open(p, "r", encoding="utf-8") as f:
        nb = json.load(f)
    code_cells = [c for c in nb.get("cells", []) if c.get("cell_type") == "code"]
    out_cells = [c for c in code_cells if c.get("outputs")]
    err_cnt = sum(
        1 for c in code_cells for o in c.get("outputs", [])
        if o.get("output_type") == "error"
    )
    audit_nbs.append({
        "notebook": os.path.relpath(p, PROJECT_ROOT),
        "code_cells": len(code_cells),
        "executed_cells": len(out_cells),
        "errors": err_cnt
    })

df_nb_audit = pd.DataFrame(audit_nbs)
print(f"Tổng số notebook 5 giai đoạn đầu: {len(df_nb_audit)}")
print(f"Tổng số Code Cell đã thực thi: {df_nb_audit['executed_cells'].sum()}/{df_nb_audit['code_cells'].sum()}")
print(f"Tổng số lỗi phát hiện: {df_nb_audit['errors'].sum()}")
assert len(df_nb_audit) == 29 and df_nb_audit['errors'].sum() == 0

# CELL 4
# 3. Kiểm tra dữ liệu Processed Gold Layer trên HDFS và Local bằng Spark DataFrame (Bài 5)
hdfs_gold = ("hdfs://localhost:9000/agripulse/processed/agripulse_feature_matrix_1km.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
local_gold = str(PROJECT_ROOT / "data" / "processed" / "agripulse_feature_matrix_1km.parquet")

df_gold = spark.read.parquet(hdfs_gold)
gold_source = "HDFS (" + hdfs_gold + ")"

print("Nguồn đọc Gold Matrix:", gold_source)
print(f"Số ô lưới: {df_gold.count():,} | Số thuộc tính: {len(df_gold.columns)}")
assert df_gold.count() == 22160
assert df_gold.select("grid_id").distinct().count() == 22160

# CELL 5
# 4. Kiểm tra tính nhất quán giữa FAO GAEZ v4 (metadata cũ) và FAO GAEZ v5 (dữ liệu thực tải)
with open(PROJECT_ROOT / "config" / "sources.json", "r", encoding="utf-8") as f:
    sources_cfg = json.load(f)
with open(PROJECT_ROOT / "data" / "raw" / "gaez" / "gaez_download_manifest.json", "r", encoding="utf-8") as f:
    gaez_manifest = json.load(f)

print("=== KIỂM TRA NHẤT QUÁN FAO GAEZ v4 vs v5 ===")
print("Metadata config/sources.json :", sources_cfg["data_sources"]["fao_gaez"]["name"])
print("Số tệp GeoTIFF thực tải GAEZ :", len(gaez_manifest))
first_key = next(iter(gaez_manifest))
print("Phiên bản tệp thực tải       :", gaez_manifest[first_key]["file_name"])
print("Nguồn khí hậu nền GAEZ v5    :", gaez_manifest[first_key]["climate_source"], gaez_manifest[first_key]["period"])

df_gaez = spark.read.parquet(str(PROJECT_ROOT / "data" / "staging" / "gaez_1km_staging.parquet"))
print("\nPhân bố cấp thích nghi GAEZ v5 (Ngô nước trời):")
df_gaez.groupBy("mze_fao_class_rainfed").count().orderBy("mze_fao_class_rainfed").show()

print("Cảnh báo đối soát: Metadata ban đầu của đề tài ghi GAEZ v4, trong khi pipeline Giai đoạn 1 đã tải bản nâng cấp GAEZ v5 (AgERA5 2001-2020). Cần ghi chú rõ phiên bản GAEZ v5 trên website và báo cáo.")

# CELL 6
# 5. Kiểm tra giá trị gốc vs nội suy, cờ chất lượng dữ liệu & ranh giới diễn giải (Bài 6)
df_dq = spark.read.parquet(str(PROJECT_ROOT / "data" / "serving" / "data_quality.parquet"))
df_audit_dq = df_gold.select(
    "grid_id", "elevation_m", "elevation_m_raw", "is_elev_imputed",
    "soil_ph_raw", "soil_ph_clean", "is_soil_imputed", "is_ph_winsorized",
    "climate_source_distance_km", "data_reliability_score"
)

summary_dq = df_audit_dq.agg(
    fn.count("grid_id").alias("total_cells"),
    fn.sum(fn.col("is_elev_imputed").cast("int")).alias("elev_imputed_cells"),
    fn.sum(fn.col("is_soil_imputed").cast("int")).alias("soil_imputed_cells"),
    fn.sum(fn.col("is_ph_winsorized").cast("int")).alias("ph_winsorized_cells"),
    fn.round(fn.min("soil_ph_raw"), 2).alias("ph_raw_min"),
    fn.round(fn.max("soil_ph_raw"), 2).alias("ph_raw_max"),
    fn.round(fn.min("soil_ph_clean"), 2).alias("ph_clean_min"),
    fn.round(fn.max("soil_ph_clean"), 2).alias("ph_clean_max"),
    fn.round(fn.avg("climate_source_distance_km"), 2).alias("avg_climate_dist_km"),
    fn.round(fn.max("climate_source_distance_km"), 2).alias("max_climate_dist_km"),
    fn.round(fn.min("data_reliability_score"), 3).alias("min_reliability"),
    fn.round(fn.avg("data_reliability_score"), 4).alias("avg_reliability"),
    fn.round(fn.max("data_reliability_score"), 3).alias("max_reliability")
)
summary_dq.show(truncate=False)

row_dq = summary_dq.collect()[0].asDict()
# Kiểm tra ô mặt nước / độ cao âm
water_or_neg_elev = df_gold.filter(fn.col("elevation_m") < 0).count()
steep_cells = df_gold.filter(fn.col("slope_deg") > 25).count()
gaez_null_cells = df_gaez.filter(fn.col("mze_suit_class_rainfed").isNull()).count()

print(f"Ô độ cao < 0m (mặt nước/trũng ven biển): {water_or_neg_elev}")
print(f"Ô GAEZ v5 NoData/Nước (suit_class null): {gaez_null_cells}")
print(f"Ô độ dốc > 25° (ràng buộc cứng N):       {steep_cells}")

# Lưu báo cáo JSON phục vụ Website & Nghiệm thu
audit_out = {
    "notebooks_prior_count": len(df_nb_audit),
    "notebooks_total_code_cells": int(df_nb_audit["code_cells"].sum()),
    "notebooks_errors": int(df_nb_audit["errors"].sum()),
    "gold_cells": int(row_dq["total_cells"]),
    "elev_imputed_cells": int(row_dq["elev_imputed_cells"]),
    "soil_imputed_cells": int(row_dq["soil_imputed_cells"]),
    "ph_winsorized_cells": int(row_dq["ph_winsorized_cells"]),
    "ph_raw_range": [float(row_dq["ph_raw_min"]), float(row_dq["ph_raw_max"])],
    "ph_clean_range": [float(row_dq["ph_clean_min"]), float(row_dq["ph_clean_max"])],
    "avg_climate_source_distance_km": float(row_dq["avg_climate_dist_km"]),
    "max_climate_source_distance_km": float(row_dq["max_climate_dist_km"]),
    "reliability_score_range": [float(row_dq["min_reliability"]), float(row_dq["max_reliability"])],
    "reliability_score_mean": float(row_dq["avg_reliability"]),
    "water_or_neg_elev_cells": int(water_or_neg_elev),
    "gaez_nodata_water_cells": int(gaez_null_cells),
    "steep_slope_gt25_cells": int(steep_cells),
    "gaez_version_verified": "FAO/IIASA GAEZ v5 (AgERA5 2001-2020 baseline)",
    "important_caveats": [
        "Dữ liệu nội suy/lấp thiếu (is_soil_imputed, is_elev_imputed) KHÔNG phải quan trắc thực địa.",
        "data_reliability_score phản ánh tỷ lệ trường nguồn có giá trị; khoảng cách khí tượng được báo riêng, KHÔNG phải xác suất dự báo chính xác.",
        "Chưa có lớp bản đồ hiện trạng sử dụng đất (đất rừng/mặt nước chi tiết cấp thửa)."
    ]
}
with open(PROJECT_ROOT / "data" / "serving" / "audit_data_quality_summary.json", "w", encoding="utf-8") as f:
    json.dump(audit_out, f, ensure_ascii=False, indent=2)
print("Đã lưu audit_data_quality_summary.json thành công.")
spark.stop()