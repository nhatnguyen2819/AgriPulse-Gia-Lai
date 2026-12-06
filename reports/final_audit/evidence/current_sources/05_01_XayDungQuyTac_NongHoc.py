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

# 1. Khởi tạo SparkSession và Nạp Dữ Liệu Nền Tảng
import os, sys, time
from datetime import datetime
from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_05_01_XayDungQuyTac_NongHoc") \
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
local_ext = (str(PROJECT_ROOT / 'data/staging/agronomy_calendar_staging.parquet'))

df_matrix = spark.read.parquet(local_matrix)
df_cycle = spark.read.parquet(local_calendar)
df_ext = spark.read.parquet(local_ext)

print(f"1. Ma trận đặc trưng: {df_matrix.count():,} ô lưới")
print(f"2. Chu kỳ thời vụ khí hậu: {df_cycle.count():,} kịch bản")

# CELL 4
# 2. Xây dựng DataFrame quy chuẩn tiêu chí và trọng số nông học
rules_data = [
    ("maize", "Ngô lấy hạt", "Địa hình", "Độ dốc (Slope)", "0 - 8°", "8 - 15°", "15 - 25°", "> 25°", 17.5, "TCVN 8409:2010 Cấp I-II"),
    ("maize", "Ngô lấy hạt", "Địa hình", "Độ cao (Elevation)", "200 - 800m", "50 - 200m; 800 - 1000m", "1000 - 1200m", "> 1200m", 7.5, "Phân tầng sinh thái Tây Nguyên"),
    ("maize", "Ngô lấy hạt", "Thổ nhưỡng", "Độ chua đất (pH)", "5.5 - 7.0", "5.0 - 5.5; 7.0 - 7.5", "4.5 - 5.0", "< 4.5 hoặc > 8.0", 12.25, "Giáo trình Cây Lương thực"),
    ("maize", "Ngô lấy hạt", "Thổ nhưỡng", "Cơ cấu hạt (Sét & Cát)", "Sét 20-35%, Cát 20-50%", "Sét 35-45%, Cát 50-65%", "Sét > 45%, Cát > 65%", "Cát biển > 80%", 14.0, "Đất đỏ bazan thịt pha sét"),
    ("maize", "Ngô lấy hạt", "Thổ nhưỡng", "Chất hữu cơ (SOC)", "> 20 g/kg", "12 - 20 g/kg", "8 - 12 g/kg", "< 8 g/kg", 8.75, "Đánh giá phì nhiêu đất FAO"),
    ("maize", "Ngô lấy hạt", "Khí hậu", "Tổng mưa chu kỳ 4 tháng", "550 - 850 mm", "400 - 550; 850 - 1100 mm", "300 - 400; 1100 - 1400 mm", "< 300 hoặc > 1400 mm", 20.0, "Nhu cầu nước tưới ngô FAO"),
    ("maize", "Ngô lấy hạt", "Khí hậu", "Nhiệt độ TB vụ", "23 - 28°C", "20 - 23; 28 - 31°C", "18 - 20; 31 - 33°C", "< 18 hoặc > 33°C", 20.0, "Ngưỡng sinh lý cây ngô C4"),

    ("peanut", "Lạc (Đậu phộng)", "Địa hình", "Độ dốc (Slope)", "0 - 5°", "5 - 10°", "10 - 15°", "> 15°", 17.5, "TCVN 8409:2010 Cấp I"),
    ("peanut", "Lạc (Đậu phộng)", "Địa hình", "Độ cao (Elevation)", "0 - 300m", "300 - 600m", "600 - 800m", "> 800m", 7.5, "Sinh thái vùng đồi ven biển"),
    ("peanut", "Lạc (Đậu phộng)", "Thổ nhưỡng", "Độ chua đất (pH)", "5.8 - 6.8", "5.2 - 5.8; 6.8 - 7.5", "4.8 - 5.2", "< 4.8 hoặc > 7.8", 12.25, "Nốt sần cố định đạm Rhizobium"),
    ("peanut", "Lạc (Đậu phộng)", "Thổ nhưỡng", "Cơ cấu hạt (Sát pha)", "Cát 45-75%, Sét < 20%", "Cát 30-45%, Sét 20-30%", "Cát < 30%, Sét 30-40%", "Sét nặng > 40%", 14.0, "Đất cát pha tơi xốp đâm tia"),
    ("peanut", "Lạc (Đậu phộng)", "Thổ nhưỡng", "Chất hữu cơ (SOC)", "> 15 g/kg", "10 - 15 g/kg", "6 - 10 g/kg", "< 6 g/kg", 8.75, "Thổ nhưỡng cây họ đậu"),
    ("peanut", "Lạc (Đậu phộng)", "Khí hậu", "Tổng mưa chu kỳ 4 tháng", "450 - 700 mm", "350 - 450; 700 - 900 mm", "250 - 350; 900 - 1100 mm", "< 250 hoặc > 1100 mm", 20.0, "Nhu cầu nước cây lạc ICRISAT"),
    ("peanut", "Lạc (Đậu phộng)", "Khí hậu", "Nhiệt độ TB vụ", "24 - 30°C", "21 - 24; 30 - 32°C", "19 - 21; 32 - 34°C", "< 19 hoặc > 34°C", 20.0, "Cây ưa ấm nhiệt đới")
]

rules_schema = StructType([
    StructField("crop_id", StringType(), False),
    StructField("crop_name", StringType(), False),
    StructField("criteria_group", StringType(), False),
    StructField("parameter_name", StringType(), False),
    StructField("optimal_range_s1", StringType(), False),
    StructField("moderate_range_s2", StringType(), False),
    StructField("marginal_range_s3", StringType(), False),
    StructField("unsuitable_range_n", StringType(), False),
    StructField("weight_pct", DoubleType(), False),
    StructField("governing_standard", StringType(), False)
])

df_rules = spark.createDataFrame(rules_data, rules_schema)
df_rules.select("crop_id", "criteria_group", "parameter_name", "weight_pct", "optimal_range_s1", "governing_standard").show(14, truncate=False)

# CELL 6
# 3. Định nghĩa logic công thức tổng hợp chỉ số SI
print("Công thức tổng hợp chỉ số thích nghi đất đai & thời vụ (SI - Suitability Index):")
print("  SI_total = (0.25 * S_topography + 0.35 * S_soil + 0.40 * S_climate) - Risk_Penalty")
print("Phân hạng FAO: S1 (>=80), S2 (65-80), S3 (45-65), N (<45 hoặc vi phạm ràng buộc cứng).")

# CELL 8
# 4. Chạy kiểm chứng trên 10 ô lưới mẫu
sample_ids = ["GL1K_000001", "GL1K_000002", "GL1K_007000", "GL1K_007001", "GL1K_012000", "GL1K_012001", "GL1K_018000", "GL1K_018001", "GL1K_020000", "GL1K_020001"]
df_sample = df_matrix.filter(fn.col("grid_id").isin(sample_ids))

df_sample_cycle = df_sample.join(
    df_cycle.filter(fn.col("sowing_month").isin([1, 5])),
    on="climate_cell_id",
    how="inner"
)

# Chấm điểm thử nghiệm
df_eval_test = df_sample_cycle.withColumn(
    "score_slope_maize",
    fn.when(fn.col("slope_deg") <= 8.0, 100.0)
      .when(fn.col("slope_deg") <= 15.0, 100.0 - (fn.col("slope_deg") - 8.0) * 4.0)
      .when(fn.col("slope_deg") <= 25.0, 72.0 - (fn.col("slope_deg") - 15.0) * 4.0)
      .otherwise(0.0)
).withColumn(
    "score_soil_maize",
    fn.when((fn.col("soil_ph_clean") >= 5.5) & (fn.col("soil_ph_clean") <= 7.0), 95.0)
      .when((fn.col("soil_ph_clean") >= 5.0) & (fn.col("soil_ph_clean") < 5.5), 80.0)
      .otherwise(60.0)
).withColumn(
    "score_precip_maize",
    fn.when((fn.col("tot_cycle_precip_mm") >= 550.0) & (fn.col("tot_cycle_precip_mm") <= 900.0), 100.0)
      .when((fn.col("tot_cycle_precip_mm") >= 400.0) & (fn.col("tot_cycle_precip_mm") < 550.0), 75.0)
      .when((fn.col("tot_cycle_precip_mm") > 900.0) & (fn.col("tot_cycle_precip_mm") <= 1200.0), 80.0)
      .otherwise(40.0)
).withColumn(
    "si_maize_test",
    fn.round(0.25 * fn.col("score_slope_maize") + 0.35 * fn.col("score_soil_maize") + 0.40 * fn.col("score_precip_maize"), 1)
).withColumn(
    "fao_class_maize_test",
    fn.when(fn.col("si_maize_test") >= 80.0, "S1")
      .when(fn.col("si_maize_test") >= 65.0, "S2")
      .when(fn.col("si_maize_test") >= 45.0, "S3")
      .otherwise("N")
)

df_eval_test.select(
    "grid_id", "district_name", "province_name", "sowing_month", 
    "slope_deg", "soil_ph_clean", "tot_cycle_precip_mm", "si_maize_test", "fao_class_maize_test"
).show(10, truncate=False)

# CELL 10
# 5. Lưu trữ tệp quy chuẩn vào Staging
local_rules_path = (str(PROJECT_ROOT / 'data/staging/agronomic_rules_matrix.parquet'))
df_rules.write.mode("overwrite").parquet(local_rules_path)
print(f"Đã lưu tệp Parquet ma trận quy tắc: {local_rules_path}")

spark.stop()