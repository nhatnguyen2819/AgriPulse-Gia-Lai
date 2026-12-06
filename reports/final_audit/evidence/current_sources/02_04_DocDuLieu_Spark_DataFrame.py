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

# 1. Khởi tạo SparkSession kết nối HDFS (Bài 5, Trang 4-11)
import os
import sys
import time
from datetime import datetime

# Cấu hình HADOOP_HOME và WinUtils cho môi trường Windows (Bài 2, Trang 10-15)
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["hadoop.home.dir"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")

# Cấu hình biến môi trường Python cho Spark Worker & Driver
python_exec = sys.executable
os.environ["PYSPARK_PYTHON"] = python_exec
os.environ["PYSPARK_DRIVER_PYTHON"] = python_exec

from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_02_04_DataFrame_SparkSQL") \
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


# CELL 4
# 2. Đọc các bảng dữ liệu Staging Parquet trực tiếp từ HDFS (Bài 5, Trang 12-22)
hdfs_base = ("hdfs://localhost:9000/agripulse/staging".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))

df_climate = spark.read.parquet(f"{hdfs_base}/climate_nasa_power_staging.parquet")
df_soil = spark.read.parquet(f"{hdfs_base}/soilgrids_1km_staging.parquet")
df_terrain = spark.read.parquet(f"{hdfs_base}/terrain_dem_1km_staging.parquet")
df_gaez = spark.read.parquet(f"{hdfs_base}/gaez_1km_staging.parquet")

print("=" * 80)
print("KIỂM TRA CÁC TẬP DỮ LIỆU ĐỌC TỪ HDFS VÀO SPARK DATAFRAME:")
print("=" * 80)
print(f"1. df_climate : {df_climate.count():,d} dòng, {len(df_climate.columns)} cột")
print(f"2. df_soil    : {df_soil.count():,d} dòng, {len(df_soil.columns)} cột")
print(f"3. df_terrain : {df_terrain.count():,d} dòng, {len(df_terrain.columns)} cột")
print(f"4. df_gaez    : {df_gaez.count():,d} dòng, {len(df_gaez.columns)} cột")
print("-" * 80)
print("LƯỢC ĐỒ df_climate (printSchema):")
df_climate.printSchema()
print("-" * 80)
print("3 DÒNG DỮ LIỆU MẪU df_soil (show):")
df_soil.select("grid_id", "phh2o_0_15cm_pH", "sand_0_15cm_pct", "clay_0_15cm_pct", "soc_0_15cm_g_kg", "usda_texture_0_15cm").show(3, truncate=False)


# CELL 6
# 3. Phân tích tương quan địa hình - thổ nhưỡng bằng DataFrame DSL (Bài 5, Trang 23-35)
print("=" * 80)
print("THỐNG KÊ MÔ TẢ ĐỘ DỐC VÀ ĐỘ CAO ĐỊA HÌNH (describe):")
print("=" * 80)
df_terrain.select("elevation_mean_m", "slope_mean_deg").describe().show()

print("=" * 80)
print("TƯƠNG QUAN GIỮA CẤP ĐỘ DỐC ĐỊA HÌNH VÀ CÁC THUỘC TÍNH ĐẤT (DataFrame DSL groupBy & agg):")
print("=" * 80)
df_joined_dsl = df_terrain.join(df_soil, on="grid_id")

df_slope_soil = df_joined_dsl.groupBy("slope_class_maize_tcvn").agg(
    fn.count("grid_id").alias("cell_count"),
    fn.round(fn.avg("elevation_mean_m"), 1).alias("avg_elevation_m"),
    fn.round(fn.avg("slope_mean_deg"), 2).alias("avg_slope_deg"),
    fn.round(fn.avg("phh2o_0_15cm_pH"), 2).alias("avg_ph"),
    fn.round(fn.avg("sand_0_15cm_pct"), 1).alias("avg_sand_pct"),
    fn.round(fn.avg("clay_0_15cm_pct"), 1).alias("avg_clay_pct"),
    fn.round(fn.avg("soc_0_15cm_g_kg"), 2).alias("avg_soc_g_kg")
).orderBy("avg_slope_deg")

df_slope_soil.show(truncate=False)


# CELL 8
# 4. Đăng ký bảng ảo TempViews cho SparkSQL (Bài 5, Trang 36-45)
df_climate.createOrReplaceTempView("v_climate")
df_soil.createOrReplaceTempView("v_soil")
df_terrain.createOrReplaceTempView("v_terrain")
df_gaez.createOrReplaceTempView("v_gaez")

print("=" * 80)
print("DANH SÁCH CÁC BẢNG ẢO TEMPVIEWS ĐÃ ĐĂNG KÝ THÀNH CÔNG:")
print("=" * 80)
views = spark.catalog.listTables()
for v in views:
    if v.isTemporary:
        print(f"  Bảng ảo: {v.name:<15} | Loại: Temporary View | Catalog: Spark InMemory")
print("=" * 80)


# CELL 10
# 5. Thực thi câu lệnh truy vấn SparkSQL tích hợp đa nguồn nông nghiệp (Bài 5, Trang 36-45)
sql_query = '''
SELECT 
    g.mze_fao_class_rainfed AS suitability_class,
    COUNT(g.grid_id) AS total_cells,
    ROUND(COUNT(g.grid_id) * 100.0 / 22160.0, 2) AS area_percentage,
    ROUND(AVG(t.elevation_mean_m), 1) AS avg_elevation_m,
    ROUND(AVG(t.slope_mean_deg), 2) AS avg_slope_deg,
    ROUND(AVG(s.phh2o_0_15cm_pH), 2) AS avg_ph,
    ROUND(AVG(g.mze_yield_rainfed_kgha), 1) AS avg_yield_kg_ha
FROM v_gaez g
JOIN v_terrain t ON g.grid_id = t.grid_id
JOIN v_soil s ON g.grid_id = s.grid_id
GROUP BY g.mze_fao_class_rainfed
ORDER BY avg_yield_kg_ha DESC
'''

df_sql_result = spark.sql(sql_query)

print("=" * 80)
print("KẾT QUẢ TRUY VẤN SPARKSQL TÍCH HỢP ĐA NGUỒN (GAEZ + DEM + SoilGrids):")
print("=" * 80)
df_sql_result.show(truncate=False)


# CELL 12
# 6. Truy vấn phân tích cơ hội cơ giới hóa ngô và lạc tại Gia Lai (Bài 5, Trang 36-45)
sql_mechanization = '''
SELECT 
    CASE 
        WHEN t.slope_mean_deg <= 8.0 AND s.phh2o_0_15cm_pH BETWEEN 5.5 AND 7.5 THEN 'Vùng Ưu tiên 1 (Đất bằng, pH tối ưu)'
        WHEN t.slope_mean_deg <= 8.0 THEN 'Vùng Ưu tiên 2 (Đất bằng, pH hơi chua cần vôi)'
        WHEN t.slope_mean_deg <= 15.0 AND s.phh2o_0_15cm_pH BETWEEN 5.5 AND 7.5 THEN 'Vùng Ưu tiên 3 (Đồi lượn sóng, pH tốt)'
        ELSE 'Vùng Hạn chế (Dốc cao > 15° hoặc đất chua)'
    END AS zoning_category,
    COUNT(*) AS cell_count,
    ROUND(COUNT(*) * 100.0 / 22160.0, 2) AS pct_total_area,
    ROUND(AVG(g.mze_yield_rainfed_kgha), 1) AS maize_yield_kg_ha,
    ROUND(AVG(g.peanut_yield_rainfed_kgha), 1) AS peanut_yield_kg_ha
FROM v_gaez g
JOIN v_terrain t ON g.grid_id = t.grid_id
JOIN v_soil s ON g.grid_id = s.grid_id
GROUP BY 1
ORDER BY maize_yield_kg_ha DESC
'''

df_zoning = spark.sql(sql_mechanization)

print("=" * 80)
print("PHÂN VÙNG TIỀM NĂNG CƠ GIỚI HÓA VÀ CANH TÁC NGÔ - LẠC (SPARKSQL):")
print("=" * 80)
df_zoning.show(truncate=False)


# CELL 14
# 7. Khảo sát kế hoạch thực thi Catalyst Optimizer bằng df.explain(True) (Bài 5, Trang 46-55)
print("=" * 80)
print("KẾ HOẠCH TỐI ƯU HÓA TRUY VẤN CATALYST OPTIMIZER (df_sql_result.explain(True)):")
print("=" * 80)
df_sql_result.explain(extended=True)
print("=" * 80)


# CELL 16
# 8. Benchmark so sánh hiệu năng: RDD vs DataFrame trên HDFS (Bài 5, Trang 50-55)
print("=" * 80)
print("BENCHMARK SO SÁNH HIỆU NĂNG: RDD VS DATAFRAME TRÊN HDFS")
print("=" * 80)

# 1. Đo thời gian thực thi Spark DataFrame DSL
t0_df = time.time()
df_res_bm = df_soil.filter(fn.col("phh2o_0_15cm_pH").isNotNull() & fn.col("usda_texture_0_15cm").isNotNull()) \
                   .groupBy("usda_texture_0_15cm") \
                   .agg(fn.count("grid_id").alias("n"), fn.avg("phh2o_0_15cm_pH").alias("ph")) \
                   .collect()
time_df_ms = (time.time() - t0_df) * 1000.0

# 2. Đo thời gian thực thi Spark RDD
t0_rdd = time.time()
rdd_bm = df_soil.select("usda_texture_0_15cm", "phh2o_0_15cm_pH").rdd \
                .filter(lambda row: row[0] is not None and row[1] is not None) \
                .map(lambda row: (row[0], (float(row[1]), 1))) \
                .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) \
                .mapValues(lambda v: v[0] / v[1]) \
                .collect()
time_rdd_ms = (time.time() - t0_rdd) * 1000.0

speedup = time_rdd_ms / time_df_ms if time_df_ms > 0 else 1.0

print(f"Thời gian xử lý Spark DataFrame (Catalyst + Tungsten): {time_df_ms:.1f} ms")
print(f"Thời gian xử lý Spark RDD (JVM-Python Serialization) : {time_rdd_ms:.1f} ms")
print(f"Mức tăng tốc hiệu năng (Speedup Factor)              : {speedup:.2f}x lần")
print("=" * 80)

spark.stop()
