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

# 1. Khởi tạo SparkSession và nạp dữ liệu từ HDFS Staging
import os
import sys
import time
from datetime import datetime

os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["hadoop.home.dir"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.ml.feature import VectorAssembler, StandardScaler, MinMaxScaler
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_03_03_ChuanHoa_MinMax_ZScore") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("=" * 80)
print(f"KHỞI TẠO SPARKSESSION THÀNH CÔNG [{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]")
print(f"Spark Version : {spark.version}")
print(f"Spark Master  : {sc.master}")
print(f"HDFS Endpoint : hdfs://localhost:9000")
print("=" * 80)

# Đọc các bảng Staging từ HDFS
hdfs_base = ("hdfs://localhost:9000/agripulse/staging".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_grid = spark.read.parquet(f"{hdfs_base}/grid_1km_staging.parquet")
df_terrain = spark.read.parquet(f"{hdfs_base}/terrain_dem_1km_staging.parquet")
df_soil = spark.read.parquet(f"{hdfs_base}/soilgrids_1km_staging.parquet")
df_gaez = spark.read.parquet(f"{hdfs_base}/gaez_1km_staging.parquet")

# Hợp nhất tập dữ liệu cần chuẩn hóa và điền các giá trị thiếu bằng trung vị huyện
df_features = df_grid.select("grid_id", "district_name", "province_name", "centroid_lat", "centroid_lon") \
                     .join(df_terrain.select("grid_id", "elevation_mean_m", "slope_mean_deg"), "grid_id") \
                     .join(df_soil.select("grid_id", "phh2o_0_15cm_pH", "sand_0_15cm_pct", "clay_0_15cm_pct", "soc_0_15cm_g_kg", "cec_0_15cm_cmolc_kg"), "grid_id") \
                     .join(df_gaez.select("grid_id", "mze_yield_rainfed_kgha", "peanut_yield_rainfed_kgha"), "grid_id")

# Điền giá trị thiếu cục bộ nếu có (đảm bảo dữ liệu sạch trước khi scale)
df_clean = df_features.na.fill({
    "elevation_mean_m": 450.0,
    "slope_mean_deg": 7.0,
    "phh2o_0_15cm_pH": 5.8,
    "soc_0_15cm_g_kg": 24.0,
    "cec_0_15cm_cmolc_kg": 15.0
})

print(f"Tập dữ liệu chuẩn bị chuẩn hóa: {df_clean.count():,} ô lưới x {len(df_clean.columns)} cột")
print("=" * 80)


# CELL 4
# 2. Thực hiện chuẩn hóa Min-Max bằng Spark DataFrame DSL (Bài 6, Trang 26-36)
print("=" * 80)
print("1. CHUẨN HÓA MIN-MAX (MIN-MAX NORMALIZATION) BẰNG SPARK DSL - BÀI 6 (TRANG 26-36)")
print("=" * 80)

scale_cols = ["elevation_mean_m", "slope_mean_deg", "phh2o_0_15cm_pH", "sand_0_15cm_pct", "clay_0_15cm_pct", "soc_0_15cm_g_kg"]

# Tính Min và Max cho từng cột bằng Spark Aggregation
agg_exprs = []
for c in scale_cols:
    agg_exprs.append(fn.min(c).alias(c + "_min"))
    agg_exprs.append(fn.max(c).alias(c + "_max"))

min_max_vals = df_clean.agg(*agg_exprs).collect()[0].asDict()

print("BẢNG GIÁ TRỊ CỰC TRỊ MIN - MAX ĐỂ CHUẨN HÓA:")
print("-" * 65)
print(f"{'Thuộc tính':<25} | {'Min (x_min)':<15} | {'Max (x_max)':<15}")
print("-" * 65)
for c in scale_cols:
    mn = min_max_vals[c + "_min"]
    mx = min_max_vals[c + "_max"]
    print(f"{c:<25} | {mn:<15.2f} | {mx:<15.2f}")
print("-" * 65)

# Áp dụng công thức: x_norm = (x - x_min) / (x_max - x_min)
df_minmax_dsl = df_clean
for c in scale_cols:
    mn = min_max_vals[c + "_min"]
    mx = min_max_vals[c + "_max"]
    diff = mx - mn if mx != mn else 1.0
    df_minmax_dsl = df_minmax_dsl.withColumn(
        c + "_minmax",
        fn.round((fn.col(c) - mn) / diff, 4)
    )

print("\nKIỂM TRA GIÁ TRỊ SAU CHUẨN HÓA MIN-MAX (Thang đo [0, 1]):")
minmax_check_cols = [c + "_minmax" for c in scale_cols]
df_minmax_dsl.select("grid_id", *minmax_check_cols[:4]).show(5, truncate=False)

print("THỐNG KÊ MÔ TẢ ĐẶC TRƯNG SAU CHUẨN HÓA MIN-MAX (describe):")
df_minmax_dsl.select(minmax_check_cols[:3]).describe().show(truncate=False)


# CELL 6
# 3. Thực hiện chuẩn hóa Z-Score bằng Spark DataFrame DSL (Bài 6, Trang 26-36)
print("=" * 80)
print("2. CHUẨN HÓA Z-SCORE (STANDARDIZATION) BẰNG SPARK DSL - BÀI 6 (TRANG 26-36)")
print("=" * 80)

stat_exprs = []
for c in scale_cols:
    stat_exprs.append(fn.mean(c).alias(c + "_mean"))
    stat_exprs.append(fn.stddev(c).alias(c + "_stddev"))

stat_vals = df_clean.agg(*stat_exprs).collect()[0].asDict()

print("BẢNG GIÁ TRỊ TRUNG BÌNH (MEAN) VÀ ĐỘ LỆCH CHUẨN (STDDEV):")
print("-" * 65)
print(f"{'Thuộc tính':<25} | {'Mean (mu)':<15} | {'Stddev (sigma)':<15}")
print("-" * 65)
for c in scale_cols:
    mu = stat_vals[c + "_mean"]
    sigma = stat_vals[c + "_stddev"]
    print(f"{c:<25} | {mu:<15.2f} | {sigma:<15.2f}")
print("-" * 65)

# Áp dụng công thức: z = (x - mu) / sigma
df_zscore_dsl = df_minmax_dsl
for c in scale_cols:
    mu = stat_vals[c + "_mean"]
    sigma = stat_vals[c + "_stddev"] if stat_vals[c + "_stddev"] != 0 else 1.0
    df_zscore_dsl = df_zscore_dsl.withColumn(
        c + "_zscore",
        fn.round((fn.col(c) - mu) / sigma, 4)
    )

print("\nKIỂM TRA GIÁ TRỊ SAU CHUẨN HÓA Z-SCORE (Trung bình 0, Phương sai 1):")
zscore_check_cols = [c + "_zscore" for c in scale_cols]
df_zscore_dsl.select("grid_id", *zscore_check_cols[:4]).show(5, truncate=False)

print("THỐNG KÊ MÔ TẢ ĐẶC TRƯNG SAU CHUẨN HÓA Z-SCORE (describe):")
df_zscore_dsl.select(zscore_check_cols[:3]).describe().show(truncate=False)


# CELL 8
# 4. Sử dụng VectorAssembler, StandardScaler và MinMaxScaler trong PySpark ML (Bài 7, Trang 11-13)
print("=" * 80)
print("3. CHUẨN HÓA TỰ ĐỘNG BẰNG PYSPARK ML PIPELINE - BÀI 7 (TRANG 11-13)")
print("=" * 80)

assembler = VectorAssembler(inputCols=scale_cols, outputCol="features_raw")
df_assembled = assembler.transform(df_clean)

# Áp dụng StandardScaler (withMean=True, withStd=True)
scaler_standard = StandardScaler(
    inputCol="features_raw", 
    outputCol="features_standardized", 
    withMean=True, 
    withStd=True
)
scaler_model = scaler_standard.fit(df_assembled)
df_scaled_ml = scaler_model.transform(df_assembled)

# Áp dụng MinMaxScaler
scaler_minmax = MinMaxScaler(
    inputCol="features_raw", 
    outputCol="features_minmax"
)
minmax_model = scaler_minmax.fit(df_assembled)
df_scaled_final = minmax_model.transform(df_scaled_ml)

print("CẤU TRÚC LƯỢC ĐỒ DATAFRAME SAU KHI ÁP DỤNG VECTORASSEMBLER VÀ SCALERS (printSchema):")
df_scaled_final.select("grid_id", "features_raw", "features_standardized", "features_minmax").printSchema()

print("\nKẾT QUẢ VECTOR ĐẶC TRƯNG TẠI 3 Ô LƯỚI ĐẠI DIỆN:")
df_scaled_final.select("grid_id", "district_name", "features_minmax").show(3, truncate=False)


# CELL 10
# 5. So sánh vector đặc trưng tại các tiểu vùng địa lý tiêu biểu
print("=" * 80)
print("4. SO SÁNH PHÂN BỐ VECTOR ĐẶC TRƯNG TẠI CÁC VÙNG SINH THÁI KHÁC NHAU")
print("=" * 80)

dist_representatives = ["Thành phố Pleiku", "KBang", "Phù Cát"]
df_compare = df_scaled_final.filter(fn.col("district_name").isin(dist_representatives)) \
                            .select("district_name", "elevation_mean_m", "slope_mean_deg", "phh2o_0_15cm_pH", "features_minmax")

print("ĐẶC TRƯNG NÔNG HỌC GỐC VÀ VECTOR CHUẨN HÓA THEO VÙNG:")
df_compare.show(6, truncate=False)


# CELL 12
# 6. Lưu trữ tệp đặc trưng chuẩn hóa Parquet
print("=" * 80)
print("5. LƯU TRỮ TẬP ĐẶC TRƯNG CHUẨN HÓA VÀO HDFS STAGING")
print("=" * 80)

output_parquet_local = (str(PROJECT_ROOT / 'data/staging/features_normalized_1km.parquet'))
df_scaled_final.write.mode("overwrite").parquet(output_parquet_local)
print(f"Đã xuất bản thành công Parquet chuẩn hóa tại: {output_parquet_local}")

# Đọc lại kiểm tra từ file
df_verify = spark.read.parquet(output_parquet_local)
print(f"Xác nhận dữ liệu: {df_verify.count():,} ô lưới đầy đủ.")
print("=" * 80)

spark.stop()
