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

# 1. Khởi tạo SparkSession và Tích Hợp Không Gian - Thời Gian
import os, sys, time
from datetime import datetime
from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_05_03_DanhGiaMucPhuHop_Lac") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

local_matrix = (str(PROJECT_ROOT / 'data/processed/agripulse_feature_matrix_1km.parquet'))
local_calendar = (str(PROJECT_ROOT / 'data/staging/climate_crop_calendar.parquet'))

df_matrix = spark.read.parquet(local_matrix)
df_cycle = spark.read.parquet(local_calendar)

# Tích hợp Không gian - Thời gian: 22,160 ô lưới x 12 tháng = 265,920 kịch bản
df_grid_cycle = df_matrix.join(df_cycle, on="climate_cell_id", how="inner")
print(f"Tổng số kịch bản đánh giá Lạc: {df_grid_cycle.count():,} bản ghi")

# CELL 4
# 2. Tính toán điểm thành phần cho Cây Lạc
# 1. Điểm Địa hình
df_scored = df_grid_cycle.withColumn(
    "score_slope",
    fn.when(fn.col("slope_deg") <= 3.0, 100.0)
      .when(fn.col("slope_deg") <= 5.0, 95.0)
      .when(fn.col("slope_deg") <= 10.0, 95.0 - (fn.col("slope_deg") - 5.0) * 5.0)
      .when(fn.col("slope_deg") <= 15.0, 70.0 - (fn.col("slope_deg") - 10.0) * 6.0)
      .otherwise(0.0)
).withColumn(
    "score_elev",
    fn.when(fn.col("elevation_m") <= 300.0, 100.0)
      .when((fn.col("elevation_m") > 300.0) & (fn.col("elevation_m") <= 600.0), 80.0)
      .when((fn.col("elevation_m") > 600.0) & (fn.col("elevation_m") <= 800.0), 50.0)
      .otherwise(20.0)
).withColumn("s_topo", fn.round(0.70 * fn.col("score_slope") + 0.30 * fn.col("score_elev"), 1))

# 2. Điểm Thổ nhưỡng
df_scored = df_scored.withColumn(
    "score_ph",
    fn.when((fn.col("soil_ph_clean") >= 5.8) & (fn.col("soil_ph_clean") <= 6.8), 100.0)
      .when((fn.col("soil_ph_clean") >= 5.2) & (fn.col("soil_ph_clean") < 5.8), 85.0)
      .when((fn.col("soil_ph_clean") > 6.8) & (fn.col("soil_ph_clean") <= 7.5), 85.0)
      .when((fn.col("soil_ph_clean") >= 4.8) & (fn.col("soil_ph_clean") < 5.2), 60.0)
      .otherwise(30.0)
).withColumn(
    "score_texture",
    fn.when((fn.col("soil_sand_pct") >= 45.0) & (fn.col("soil_sand_pct") <= 75.0) & (fn.col("soil_clay_pct") <= 20.0), 100.0)
      .when((fn.col("soil_sand_pct") >= 30.0) & (fn.col("soil_sand_pct") < 45.0) & (fn.col("soil_clay_pct") <= 30.0), 80.0)
      .when(fn.col("soil_clay_pct") > 40.0, 25.0)
      .when(fn.col("soil_sand_pct") < 30.0, 55.0)
      .otherwise(70.0)
).withColumn(
    "score_soc",
    fn.when(fn.col("soil_soc_g_kg") >= 15.0, 100.0)
      .when(fn.col("soil_soc_g_kg") >= 10.0, 85.0)
      .when(fn.col("soil_soc_g_kg") >= 6.0, 70.0)
      .otherwise(50.0)
).withColumn("s_soil", fn.round(0.35 * fn.col("score_ph") + 0.40 * fn.col("score_texture") + 0.25 * fn.col("score_soc"), 1))

# 3. Điểm Khí hậu
df_scored = df_scored.withColumn(
    "score_precip",
    fn.when((fn.col("tot_cycle_precip_mm") >= 450.0) & (fn.col("tot_cycle_precip_mm") <= 700.0), 100.0)
      .when((fn.col("tot_cycle_precip_mm") >= 350.0) & (fn.col("tot_cycle_precip_mm") < 450.0), 80.0)
      .when((fn.col("tot_cycle_precip_mm") > 700.0) & (fn.col("tot_cycle_precip_mm") <= 900.0), 85.0)
      .when((fn.col("tot_cycle_precip_mm") >= 250.0) & (fn.col("tot_cycle_precip_mm") < 350.0), 60.0)
      .when((fn.col("tot_cycle_precip_mm") > 900.0) & (fn.col("tot_cycle_precip_mm") <= 1100.0), 60.0)
      .otherwise(30.0)
).withColumn(
    "score_temp",
    fn.when((fn.col("avg_cycle_temp_c") >= 24.0) & (fn.col("avg_cycle_temp_c") <= 30.0), 100.0)
      .when((fn.col("avg_cycle_temp_c") >= 21.0) & (fn.col("avg_cycle_temp_c") < 24.0), 80.0)
      .when((fn.col("avg_cycle_temp_c") > 30.0) & (fn.col("avg_cycle_temp_c") <= 32.0), 85.0)
      .when((fn.col("avg_cycle_temp_c") >= 19.0) & (fn.col("avg_cycle_temp_c") < 21.0), 55.0)
      .when((fn.col("avg_cycle_temp_c") > 32.0) & (fn.col("avg_cycle_temp_c") <= 34.0), 60.0)
      .otherwise(25.0)
).withColumn("s_clim", fn.round(0.50 * fn.col("score_precip") + 0.50 * fn.col("score_temp"), 1))

# Phạt rủi ro
df_scored = df_scored.withColumn("penalty_heat", fn.when(fn.col("flowering_max_temp_c") > 35.0, 15.0).otherwise(0.0)) \
                     .withColumn("penalty_waterlogging", fn.when(fn.col("harvest_precip_mm") > 200.0, 20.0).otherwise(0.0))

# CELL 6
# 3. Tính điểm SI và phân cấp thích nghi FAO cho Lạc
df_eval_peanut = df_scored.withColumn(
    "raw_si",
    0.25 * fn.col("s_topo") + 0.35 * fn.col("s_soil") + 0.40 * fn.col("s_clim") - fn.col("penalty_heat") - fn.col("penalty_waterlogging")
).withColumn(
    "suitability_score",
    fn.when((fn.col("slope_deg") > 15.0) | (fn.col("elevation_m") < 0.0), 0.0)
      .otherwise(fn.round(fn.when(fn.col("raw_si") < 0.0, 0.0).when(fn.col("raw_si") > 100.0, 100.0).otherwise(fn.col("raw_si")), 1))
).withColumn(
    "fao_suitability_class",
    fn.when((fn.col("slope_deg") > 15.0) | (fn.col("elevation_m") < 0.0), "N")
      .when(fn.col("suitability_score") >= 80.0, "S1")
      .when(fn.col("suitability_score") >= 65.0, "S2")
      .when(fn.col("suitability_score") >= 45.0, "S3")
      .otherwise("N")
).withColumn(
    "limiting_factor",
    fn.when(fn.col("slope_deg") > 15.0, "Độ dốc quá lớn đối với cây lạc (>15°)")
      .when(fn.col("elevation_m") < 0.0, "Vùng mặt nước / Hải đảo ven biển")
      .when(fn.col("penalty_waterlogging") > 0.0, "Mưa lớn úng ngập làm thối củ lúc thu hoạch (>200mm)")
      .when(fn.col("penalty_heat") > 0.0, "Sốc nhiệt giai đoạn đâm tia tạo củ (Tmax>35°C)")
      .when(fn.col("score_texture") < 50.0, "Đất sét nặng (>40% sét) cản trở đâm tia")
      .when(fn.col("score_ph") < 65.0, "Đất chua (pH<5.2) hạn chế nốt sần Rhizobium")
      .otherwise("Không có hạn chế đáng kể")
)

df_eval_peanut.groupBy("fao_suitability_class") \
    .agg(
        fn.count("grid_id").alias("so_kich_ban"),
        fn.round(fn.count("grid_id") * 100.0 / 265920, 2).alias("ty_le_pct"),
        fn.round(fn.avg("suitability_score"), 1).alias("diem_si_tb")
    ).orderBy(fn.desc("diem_si_tb")).show(truncate=False)

# CELL 8
# 4. Tìm tháng gieo tối ưu cho từng ô lưới
window_grid = Window.partitionBy("grid_id").orderBy(fn.desc("suitability_score"), "sowing_month")

df_best_sowing_peanut = df_eval_peanut.withColumn("rank", fn.row_number().over(window_grid)) \
    .filter(fn.col("rank") == 1) \
    .select(
        "grid_id", "district_name", "province_name", 
        fn.col("sowing_month").alias("best_sowing_month"), "suitability_score", "fao_suitability_class", "limiting_factor"
    )

df_best_sowing_peanut.groupBy("district_name", "province_name") \
    .agg(
        fn.count("grid_id").alias("tong_o_luoi"),
        fn.round(fn.avg("suitability_score"), 1).alias("diem_si_tb"),
        fn.first("best_sowing_month").alias("thang_gieo_chu_dao")
    ).orderBy(fn.desc("diem_si_tb")).show(10, truncate=False)

# CELL 10
# 5. Lưu trữ và đồng bộ HDFS
local_out_path = (str(PROJECT_ROOT / 'data/staging/suitability_peanut_staging.parquet'))
df_eval_peanut.select(
    "grid_id", "district_id", "district_name", "province_name", 
    "climate_cell_id", "sowing_month", "cycle_span",
    "s_topo", "s_soil", "s_clim", "penalty_heat", "penalty_waterlogging",
    "suitability_score", "fao_suitability_class", "limiting_factor"
).write.mode("overwrite").parquet(local_out_path)

print(f"Đã xuất bản thành công {df_eval_peanut.count():,} bản ghi thích nghi Lạc vào Staging.")
spark.stop()