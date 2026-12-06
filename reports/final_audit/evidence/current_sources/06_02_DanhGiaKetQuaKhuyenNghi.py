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

# 1. Khởi tạo SparkSession và nạp dữ liệu Đánh giá Phù hợp + Dự báo RF
import os, sys, json
from pathlib import Path
import pyspark.sql.functions as fn
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

PROJECT_ROOT = Path((str(PROJECT_ROOT)))

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_06_02_RecommendationAudit") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df_maize = spark.read.parquet(str(PROJECT_ROOT / "data" / "staging" / "suitability_maize_staging.parquet")) \
    .withColumn("crop_id", fn.lit("maize"))
df_peanut = spark.read.parquet(str(PROJECT_ROOT / "data" / "staging" / "suitability_peanut_staging.parquet")) \
    .withColumn("crop_id", fn.lit("peanut"))

df_all_531k = df_maize.unionByName(df_peanut)
total_rows = df_all_531k.count()
print(f"Tổng số kịch bản đánh giá (Ngô + Lạc): {total_rows:,} (Kỳ vọng: 531,840)")
assert total_rows == 531840

# CELL 3
# 2. Kiểm tra khóa chính (grid_id, crop_id, sowing_month) và tính đầy đủ 12 tháng x 2 cây trồng
dup_keys = df_all_531k.groupBy("grid_id", "crop_id", "sowing_month").count().filter("count > 1").count()
null_keys = df_all_531k.filter(
    fn.col("grid_id").isNull() | fn.col("crop_id").isNull() | fn.col("sowing_month").isNull()
).count()
print(f"Số khóa (grid_id, crop_id, sowing_month) trùng lặp: {dup_keys}")
print(f"Số khóa bị NULL: {null_keys}")
assert dup_keys == 0 and null_keys == 0

# Kiểm tra left_anti join đủ 22.160 ô x 2 cây x 12 tháng
df_grid = spark.read.parquet(str(PROJECT_ROOT / "data" / "staging" / "grid_1km_staging.parquet")).select("grid_id")
df_crops = spark.createDataFrame([("maize",), ("peanut",)], ["crop_id"])
df_months = spark.createDataFrame([(m,) for m in range(1, 13)], ["sowing_month"])
expected_combos = df_grid.crossJoin(df_crops).crossJoin(df_months)
missing_combos = expected_combos.join(df_all_531k, on=["grid_id", "crop_id", "sowing_month"], how="left_anti").count()
print(f"Số tổ hợp bị thiếu (left_anti join): {missing_combos}")
assert missing_combos == 0

df_all_531k.groupBy("crop_id", "fao_suitability_class").count().orderBy("crop_id", "fao_suitability_class").show()

# CELL 4
# 3. Kiểm thử Rò rỉ Không gian (Spatial Leakage Test) cho mô hình Random Forest (Bài 7)
df_gold = spark.read.parquet(str(PROJECT_ROOT / "data" / "processed" / "agripulse_feature_matrix_1km.parquet"))

feature_cols = [
    "elevation_m", "slope_deg", "soil_ph_clean",
    "soil_sand_pct", "soil_clay_pct", "soil_soc_g_kg",
    "climate_precip_annual_mm", "climate_temp_annual_mean_c", "climate_solar_rad_mj_m2_day"
]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features")
scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
df_labeled = df_gold.filter(fn.col("maize_potential_yield_kgha").isNotNull() & fn.col("peanut_potential_yield_kgha").isNotNull())
print("Excluded rows with missing target:", df_gold.count() - df_labeled.count())
df_feat = assembler.transform(df_labeled)

# A) Phép chia ngẫu nhiên cấp ô lưới (từ 04_04 - có nguy cơ rò rỉ không gian giữa các ô lân cận)
train_rand, test_rand = df_feat.randomSplit([0.8, 0.2], seed=42)

# B) Phép chia khối không gian theo huyện (Hold-out 6 huyện không nằm trong tập Train để hạn chế rò rỉ không gian)
holdout_districts = ["An Khê", "Chư Sê", "Krông Pa", "Quy Nhơn", "Hoài Nhơn", "Tây Sơn"]
train_spat = df_feat.filter(~fn.col("district_name").isin(holdout_districts))
test_spat = df_feat.filter(fn.col("district_name").isin(holdout_districts))

print(f"Random Split -> Train: {train_rand.count():,} | Test: {test_rand.count():,}")
print(f"Spatial Block Split (Hold-out 6 huyện) -> Train: {train_spat.count():,} | Test: {test_spat.count():,}")

assert train_rand.select("grid_id").intersect(test_rand.select("grid_id")).count() == 0
assert train_spat.select("district_name").intersect(test_spat.select("district_name")).count() == 0
scaler_rand = scaler.fit(train_rand)
scaler_spat = scaler.fit(train_spat)
train_rand, test_rand = scaler_rand.transform(train_rand), scaler_rand.transform(test_rand)
train_spat, test_spat = scaler_spat.transform(train_spat), scaler_spat.transform(test_spat)
results_ml = {}
for crop_key, label_col in [("maize", "maize_potential_yield_kgha"), ("peanut", "peanut_potential_yield_kgha")]:
    ev_r2 = RegressionEvaluator(labelCol=label_col, predictionCol="prediction", metricName="r2")
    ev_rmse = RegressionEvaluator(labelCol=label_col, predictionCol="prediction", metricName="rmse")
    ev_mae = RegressionEvaluator(labelCol=label_col, predictionCol="prediction", metricName="mae")

    rf = RandomForestRegressor(featuresCol="features", labelCol=label_col, numTrees=50, maxDepth=8, seed=42)
    m_rand = rf.fit(train_rand)
    p_rand = m_rand.transform(test_rand)

    m_spat = rf.fit(train_spat)
    p_spat = m_spat.transform(test_spat)

    results_ml[crop_key] = {
        "random_split_r2": round(float(ev_r2.evaluate(p_rand)), 4),
        "random_split_rmse": round(float(ev_rmse.evaluate(p_rand)), 1),
        "random_split_mae": round(float(ev_mae.evaluate(p_rand)), 1),
        "spatial_block_r2": round(float(ev_r2.evaluate(p_spat)), 4),
        "spatial_block_rmse": round(float(ev_rmse.evaluate(p_spat)), 1),
        "spatial_block_mae": round(float(ev_mae.evaluate(p_spat)), 1),
    }
    print(f"\n[{crop_key.upper()} - Xấp xỉ năng suất tiềm năng FAO GAEZ v5]")
    print(f"  Random Split        -> R2: {results_ml[crop_key]['random_split_r2']} | RMSE: {results_ml[crop_key]['random_split_rmse']} kg/ha")
    print(f"  Spatial Block Split -> R2: {results_ml[crop_key]['spatial_block_r2']} | RMSE: {results_ml[crop_key]['spatial_block_rmse']} kg/ha")

# CELL 5
# 4. Kiểm chứng quy tắc lợi nhuận, bón vôi và sử dụng đất
df_rec = spark.read.parquet(str(PROJECT_ROOT / "data" / "serving" / "recommendations.parquet"))
print("Số dòng có soil_ph_clean < 5.0 (quy tắc bón vôi cũ):", df_rec.filter(fn.col("soil_ph_clean") < 5.0).count())
print("Các giá trị cost_per_ha_vnd trong bản Serving cũ:", [r[0] for r in df_rec.select("cost_per_ha_vnd").distinct().collect()])
print("-> XÁC NHẬN: cost_per_ha_vnd là hằng số ước lượng (20/23/26 triệu đồng/ha), chưa có khảo sát chi phí thực địa độc lập -> LOẠI BỎ chức năng dự báo lợi nhuận khỏi phạm vi chính DSS.")

# Kiểm tra phân cụm KMeans hiện có
df_clus = spark.read.parquet(str(PROJECT_ROOT / "data" / "serving" / "ecological_clusters.parquet"))
print("\nPhân bố 4 cụm sinh thái K-Means:")
df_clus.groupBy("cluster_id").count().orderBy("cluster_id").show()

ml_audit_out = {
    "total_suitability_scenarios": int(total_rows),
    "duplicate_keys": int(dup_keys),
    "missing_combinations": int(missing_combos),
    "rf_role_clarification": "Mô hình Random Forest xấp xỉ năng suất tiềm năng FAO GAEZ v5 (Surrogate Model), KHÔNG phải dự báo năng suất thực tế tại nông hộ.",
    "spatial_leakage_comparison": results_ml,
    "holdout_districts": holdout_districts,
    "profit_forecast_status": "EXCLUDED_FROM_PRIMARY_SCOPE",
    "profit_exclusion_reason": "Nguồn chi phí sản xuất (cost_per_ha_vnd) trong bản nháp là hằng số giả định và giá nông sản chưa đủ dữ liệu kiểm chứng chi phí vùng.",
    "land_use_status": "UNVERIFIED_LULC_REQUIRES_FIELD_CHECK"
}
with open(PROJECT_ROOT / "data" / "serving" / "ml_audit_summary.json", "w", encoding="utf-8") as f:
    json.dump(ml_audit_out, f, ensure_ascii=False, indent=2)
print("Đã lưu ml_audit_summary.json.")
spark.stop()