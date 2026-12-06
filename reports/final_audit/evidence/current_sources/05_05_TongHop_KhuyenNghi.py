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

# 1. Khởi tạo SparkSession và Nạp Dữ Liệu Tích Hợp Đa Nguồn
import os, sys, time
from datetime import datetime
from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_05_05_TongHop_KhuyenNghi") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

path_matrix = (str(PROJECT_ROOT / 'data/processed/agripulse_feature_matrix_1km.parquet'))
path_maize = (str(PROJECT_ROOT / 'data/staging/suitability_maize_staging.parquet'))
path_peanut = (str(PROJECT_ROOT / 'data/staging/suitability_peanut_staging.parquet'))
path_rf_pred = (str(PROJECT_ROOT / 'data/staging/crop_yield_predictions_staging.parquet'))
path_clusters = (str(PROJECT_ROOT / 'data/staging/ecological_clusters_staging.parquet'))

df_matrix = spark.read.parquet(path_matrix)
df_maize_suit = spark.read.parquet(path_maize)
df_peanut_suit = spark.read.parquet(path_peanut)
df_rf = spark.read.parquet(path_rf_pred)
df_clus = spark.read.parquet(path_clusters).withColumn(
    "cluster_name", fn.concat(fn.lit("Cụm sinh thái "), fn.col("cluster_id"))
)

print("Đã nạp toàn bộ các lớp dữ liệu nền tảng cho Động cơ DSS.")

# CELL 4
# 2. Trích xuất thông số tối ưu từng cây trồng
window_m = Window.partitionBy("grid_id").orderBy(fn.desc("suitability_score"), "sowing_month")
df_best_m = df_maize_suit.withColumn("rank_m", fn.row_number().over(window_m)) \
    .filter(fn.col("rank_m") == 1) \
    .select(
        "grid_id",
        fn.col("sowing_month").alias("best_month_maize"),
        fn.col("suitability_score").alias("score_maize"),
        fn.col("fao_suitability_class").alias("fao_maize"),
        fn.col("limiting_factor").alias("limit_maize")
    )

window_p = Window.partitionBy("grid_id").orderBy(fn.desc("suitability_score"), "sowing_month")
df_best_p = df_peanut_suit.withColumn("rank_p", fn.row_number().over(window_p)) \
    .filter(fn.col("rank_p") == 1) \
    .select(
        "grid_id",
        fn.col("sowing_month").alias("best_month_peanut"),
        fn.col("suitability_score").alias("score_peanut"),
        fn.col("fao_suitability_class").alias("fao_peanut"),
        fn.col("limiting_factor").alias("limit_peanut")
    )

df_base = df_matrix.select("*").join(df_best_m, on="grid_id", how="inner") \
 .join(df_best_p, on="grid_id", how="inner") \
 .join(df_rf.select("grid_id", "pred_maize_rf_kgha", "pred_peanut_rf_kgha"), on="grid_id", how="inner") \
 .join(df_clus.select("grid_id", "cluster_id", "cluster_name"), on="grid_id", how="left")

print(f"Bảng hợp nhất: {df_base.count():,} ô lưới")

# CELL 6
# 3. Vận hành Động cơ Quyết định DSS
df_dss = df_base.withColumn(
    "recommended_crop",
    fn.when((fn.col("slope_deg") > 25.0) | (fn.col("elevation_m") < 0.0), "Không khuyến nghị canh tác (Đất dốc/Mặt nước)")
      .when((fn.col("score_maize") >= 45.0) & (fn.col("score_maize") > fn.col("score_peanut") + 5.0), "Ngô lấy hạt")
      .when((fn.col("score_peanut") >= 45.0) & (fn.col("score_peanut") > fn.col("score_maize") + 5.0), "Lạc (Đậu phộng)")
      .when((fn.col("score_maize") >= 45.0) & (fn.col("score_peanut") >= 45.0), "Luân canh Ngô - Lạc")
      .otherwise("Kém thích hợp (Cần cải tạo trước khi trồng)")
).withColumn(
    "optimal_sowing_month",
    fn.when(fn.col("recommended_crop") == "Ngô lấy hạt", fn.col("best_month_maize"))
      .when(fn.col("recommended_crop") == "Lạc (Đậu phộng)", fn.col("best_month_peanut"))
      .when(fn.col("recommended_crop") == "Luân canh Ngô - Lạc", fn.col("best_month_maize"))
      .otherwise(0)
).withColumn(
    "season_name",
    fn.when(fn.col("optimal_sowing_month").isin([4, 5, 6]), "Vụ Hè-Thu (Đón mưa Tây Nguyên)")
      .when(fn.col("optimal_sowing_month").isin([11, 12, 1]), "Vụ Đông-Xuân (Thu hoạch khô ráo)")
      .when(fn.col("optimal_sowing_month").isin([7, 8]), "Vụ Thu-Đông (Cần tưới tiêu thoát nước)")
      .otherwise("Không áp dụng")
).withColumn(
    "suitability_score",
    fn.when(fn.col("recommended_crop") == "Ngô lấy hạt", fn.col("score_maize"))
      .when(fn.col("recommended_crop") == "Lạc (Đậu phộng)", fn.col("score_peanut"))
      .when(fn.col("recommended_crop") == "Luân canh Ngô - Lạc", fn.round((fn.col("score_maize") + fn.col("score_peanut")) / 2.0, 1))
      .otherwise(fn.least("score_maize", "score_peanut"))
).withColumn(
    "fao_class",
    fn.when((fn.col("slope_deg") > 25.0) | (fn.col("elevation_m") < 0.0), "N")
      .when(fn.col("suitability_score") >= 80.0, "S1")
      .when(fn.col("suitability_score") >= 65.0, "S2")
      .when(fn.col("suitability_score") >= 45.0, "S3")
      .otherwise("N")
).withColumn(
    "primary_limiting_factor",
    fn.when(fn.col("recommended_crop") == "Ngô lấy hạt", fn.col("limit_maize"))
      .when(fn.col("recommended_crop") == "Lạc (Đậu phộng)", fn.col("limit_peanut"))
      .when(fn.col("recommended_crop") == "Luân canh Ngô - Lạc", "Không có hạn chế lớn - Đất thích hợp luân canh")
      .when(fn.col("recommended_crop") == "Không khuyến nghị canh tác (Đất dốc/Mặt nước)", "Độ dốc lớn hoặc điều kiện tự nhiên bất lợi")
      .otherwise(fn.col("limit_maize"))
).withColumn(
    "expected_yield_kgha",
    fn.when(fn.col("recommended_crop") == "Ngô lấy hạt", fn.col("pred_maize_rf_kgha"))
      .when(fn.col("recommended_crop") == "Lạc (Đậu phộng)", fn.col("pred_peanut_rf_kgha"))
      .when(fn.col("recommended_crop") == "Luân canh Ngô - Lạc", fn.col("pred_maize_rf_kgha"))
      .otherwise(0.0)
).withColumn(
    "market_price_vnd_kg",
    fn.when(fn.col("recommended_crop") == "Ngô lấy hạt", 6500.0)
      .when(fn.col("recommended_crop") == "Lạc (Đậu phộng)", 22000.0)
      .when(fn.col("recommended_crop") == "Luân canh Ngô - Lạc", 6500.0)
      .otherwise(0.0)
).withColumn(
    "cost_per_ha_vnd",
    fn.when(fn.col("recommended_crop") == "Ngô lấy hạt", 20000000.0)
      .when(fn.col("recommended_crop") == "Lạc (Đậu phộng)", 26000000.0)
      .when(fn.col("recommended_crop") == "Luân canh Ngô - Lạc", 23000000.0)
      .otherwise(0.0)
).withColumn("gross_revenue_vnd_ha", fn.round(fn.col("expected_yield_kgha") * fn.col("market_price_vnd_kg"), 0)) \
 .withColumn("net_profit_vnd_ha", fn.when(fn.col("gross_revenue_vnd_ha") > 0.0, fn.col("gross_revenue_vnd_ha") - fn.col("cost_per_ha_vnd")).otherwise(0.0)) \
 .withColumn("profit_margin_pct", fn.when(fn.col("gross_revenue_vnd_ha") > 0.0, fn.round(fn.col("net_profit_vnd_ha") * 100.0 / fn.col("gross_revenue_vnd_ha"), 1)).otherwise(0.0))

# Chỉ dẫn Cải tạo Đất
df_dss = df_dss.withColumn(
    "soil_amendment_advice",
    fn.concat_ws("; ",
        fn.when(fn.col("soil_ph_clean") < 5.0, "Bón vôi bột khử chua (500 - 800 kg CaCO3/ha)").otherwise(None),
        fn.when(fn.col("soil_soc_g_kg") < 15.0, "Bổ sung phân chuồng hoai mục (5-10 tấn/ha) hoặc phân hữu cơ vi sinh").otherwise(None),
        fn.when(fn.col("slope_deg") > 8.0, "Canh tác theo đường đồng mức, trồng băng cỏ Vetiver chống xói mòn").otherwise(None)
    )
).withColumn(
    "soil_amendment_advice",
    fn.when((fn.col("soil_amendment_advice") == "") | fn.col("soil_amendment_advice").isNull(), "Đất tốt, duy trì chế độ phân bón cân đối NPK").otherwise(fn.col("soil_amendment_advice"))
)

df_dss.groupBy("recommended_crop") \
    .agg(
        fn.count("grid_id").alias("so_o_luoi"),
        fn.round(fn.count("grid_id") * 100.0 / 22160, 2).alias("ty_le_pct"),
        fn.round(fn.avg("suitability_score"), 1).alias("diem_si_tb"),
        fn.round(fn.avg("net_profit_vnd_ha") / 1e6, 1).alias("loi_nhuan_tb_trieu_dong")
    ).orderBy(fn.desc("so_o_luoi")).show(truncate=False)

# CELL 8
# 4. Đánh giá theo Cụm sinh thái
df_dss.groupBy("cluster_name", "recommended_crop") \
    .agg(
        fn.count("grid_id").alias("so_o_luoi"),
        fn.round(fn.avg("suitability_score"), 1).alias("diem_si_tb"),
        fn.round(fn.avg("expected_yield_kgha"), 0).alias("nang_suat_tb_kgha"),
        fn.round(fn.avg("net_profit_vnd_ha") / 1e6, 1).alias("loi_nhuan_trieu_ha")
    ).orderBy("cluster_name", fn.desc("so_o_luoi")).show(15, truncate=False)

# CELL 10
# 5. Xuất bản Serving Layer
serving_dir = (str(PROJECT_ROOT / 'data/serving'))
os.makedirs(serving_dir, exist_ok=True)

rec_path = os.path.join(serving_dir, "recommendations.parquet")
df_dss.write.mode("overwrite").parquet(rec_path)
print(f"1. Đã xuất bản recommendations.parquet: {df_dss.count():,} bản ghi")

suit_path = os.path.join(serving_dir, "crop_suitability.parquet")
df_dss.select(
    "grid_id", "district_id", "district_name", "province_name", "centroid_lon", "centroid_lat",
    "score_maize", "fao_maize", "best_month_maize",
    "score_peanut", "fao_peanut", "best_month_peanut",
    "recommended_crop", "suitability_score", "fao_class"
).write.mode("overwrite").parquet(suit_path)
print(f"2. Đã xuất bản crop_suitability.parquet")

# Refresh all serving tables from this execution, rather than retaining baseline tables.
quality_cols = ["grid_id", "district_name", "province_name", "is_elev_imputed", "is_soil_imputed", "is_ph_winsorized", "data_reliability_score"]
df_matrix.select(*quality_cols).write.mode("overwrite").parquet(str(PROJECT_ROOT / "data/serving/data_quality.parquet"))
df_clus.write.mode("overwrite").parquet(str(PROJECT_ROOT / "data/serving/ecological_clusters.parquet"))
assert df_dss.count() == df_matrix.count()
assert df_dss.select("grid_id").distinct().count() == df_matrix.count()
spark.stop()