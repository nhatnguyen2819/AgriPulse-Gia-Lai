# CELL 1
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
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_03_01_LamSach_NgoaiLai_IQR") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("=" * 80)
print(f"KHỞI TẠO SPARKSESSION GIAI ĐOẠN 3 THÀNH CÔNG [{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]")
print(f"Spark Version : {spark.version}")
print(f"Spark Master  : {sc.master}")
print(f"HDFS Endpoint : hdfs://localhost:9000")
print("=" * 80)

# Đọc các tập dữ liệu staging từ HDFS
hdfs_base = ("hdfs://localhost:9000/agripulse/staging".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_grid = spark.read.parquet(f"{hdfs_base}/grid_1km_staging.parquet")
df_terrain = spark.read.parquet(f"{hdfs_base}/terrain_dem_1km_staging.parquet")
df_soil = spark.read.parquet(f"{hdfs_base}/soilgrids_1km_staging.parquet")
df_gaez = spark.read.parquet(f"{hdfs_base}/gaez_1km_staging.parquet")

print("ĐÃ NẠP CÁC TẬP DỮ LIỆU TỪ HDFS VÀO SPARK DATAFRAME:")
print(f"1. df_grid    : {df_grid.count():,} bản ghi ô lưới 1km")
print(f"2. df_terrain : {df_terrain.count():,} bản ghi địa hình DEM")
print(f"3. df_soil    : {df_soil.count():,} bản ghi thổ nhưỡng SoilGrids")
print(f"4. df_gaez    : {df_gaez.count():,} bản ghi thích nghi cây trồng GAEZ")
print("=" * 80)


# CELL 3
# 2. Kiểm tra trùng lặp bản ghi trên ô lưới 1km 
print("=" * 80)
print("1. KIỂM TRA DỮ LIỆU TRÙNG LẶP (DUPLICATE DETECTION) ")
print("=" * 80)

total_rows_grid = df_grid.count()
distinct_ids_grid = df_grid.select("grid_id").distinct().count()
print(f"Tổng số hàng df_grid    : {total_rows_grid:,}")
print(f"Số lượng grid_id duy nhất: {distinct_ids_grid:,}")

if total_rows_grid == distinct_ids_grid:
    print("=> KẾT LUẬN: Khóa chính 'grid_id' là DUY NHẤT 100%, KHÔNG CÓ BẢN GHI TRÙNG LẶP.")
else:
    print(f"=> CẢNH BÁO: Phát hiện {total_rows_grid - distinct_ids_grid} bản ghi trùng lặp!")

# Kiểm tra tương tự trên df_terrain và df_soil
dup_terrain = df_terrain.count() - df_terrain.select("grid_id").distinct().count()
dup_soil = df_soil.count() - df_soil.select("grid_id").distinct().count()
print(f"Số bản ghi trùng lặp trong df_terrain: {dup_terrain}")
print(f"Số bản ghi trùng lặp trong df_soil   : {dup_soil}")

assert total_rows_grid == distinct_ids_grid
assert dup_terrain == 0 and dup_soil == 0, "Đầu vào HDFS có khóa trùng"

# Minh họa phương thức dropDuplicates và monotonically_increasing_id 
df_dedup_demo = df_grid.dropDuplicates(["grid_id"])
print(f"Số dòng sau khi áp dụng dropDuplicates(['grid_id']): {df_dedup_demo.count():,}")

df_with_new_id = df_grid.select("grid_id", "district_name", "province_name") \
                         .withColumn("spark_seq_id", fn.monotonically_increasing_id())
print("\nMinh họa tạo khóa số thứ tự tăng dần monotonically_increasing_id :")
df_with_new_id.show(5, truncate=False)


# CELL 5
# 3. Tính tỷ lệ thiếu dữ liệu 
print("=" * 80)
print("2. ĐÁNH GIÁ TỶ LỆ DỮ LIỆU THIẾU (MISSING DATA)")
print("=" * 80)

# Cú pháp chuẩn của giảng viên:
# df_miss.agg(*[(1 - (fn.count(c) / fn.count('*'))).alias(c + '_missing')])
terrain_cols = ["elevation_mean_m", "elevation_median_m", "slope_mean_deg", "slope_median_deg"]
df_terrain_missing = df_terrain.agg(*[
    fn.round((1 - (fn.count(c) / fn.count("*"))) * 100.0, 3).alias(c + "_missing_pct")
    for c in terrain_cols
])
print("TỶ LỆ KHUYẾT THIẾU DỮ LIỆU ĐỊA HÌNH (DEM SRTM/NASADEM):")
df_terrain_missing.show(truncate=False)

soil_cols = ["phh2o_0_15cm_pH", "sand_0_15cm_pct", "clay_0_15cm_pct", "silt_0_15cm_pct", "soc_0_15cm_g_kg", "cec_0_15cm_cmolc_kg"]
df_soil_missing = df_soil.agg(*[
    fn.round((1 - (fn.count(c) / fn.count("*"))) * 100.0, 3).alias(c + "_missing_pct")
    for c in soil_cols
])
print("TỶ LỆ KHUYẾT THIẾU DỮ LIỆU THỔ NHƯỠNG (SOILGRIDS 250M):")
df_soil_missing.show(truncate=False)

# Kiểm tra chi tiết các ô lưới có giá trị null
null_terrain_count = df_terrain.filter(fn.col("elevation_mean_m").isNull()).count()
null_soil_count = df_soil.filter(fn.col("phh2o_0_15cm_pH").isNull()).count()
print(f"Số lượng ô lưới khuyết thiếu độ cao: {null_terrain_count} ô / 22.160 ô ({null_terrain_count * 100.0 / 22160.0:.2f}%)")
print(f"Số lượng ô lưới khuyết thiếu pH đất : {null_soil_count} ô / 22.160 ô ({null_soil_count * 100.0 / 22160.0:.2f}%)")

# Áp dụng điền khuyết thiếu bằng giá trị trung vị phân vùng theo huyện
if null_terrain_count > 0:
    elev_by_dist = df_grid.join(df_terrain, "grid_id") \
                          .filter(fn.col("elevation_mean_m").isNotNull()) \
                          .groupBy("district_name") \
                          .agg(fn.round(fn.avg("elevation_mean_m"), 1).alias("dist_elev_mean"))
    print("\nMột số giá trị độ cao trung bình cấp huyện để điền khuyết thiếu:")
    elev_by_dist.show(5, truncate=False)
else:
    print("\n=> Không cần điền khuyết thiếu cho dữ liệu địa hình (Toàn bộ 22.160 ô đầy đủ 100%).")


# CELL 7
# 4. Tính toán ngưỡng IQR bằng approxQuantile (Bài 6, Trang 18 & BTH9, Trang 25)
print("=" * 80)
print("3. PHÁT HIỆN GIÁ TRỊ NGOẠI LAI (OUTLIERS) BẰNG IQR - BÀI 6 (TRANG 16-20) & BTH9 (TRANG 25-26)")
print("=" * 80)

# Chuẩn bị DataFrame tích hợp để kiểm tra ngoại lai
df_eda = df_grid.select("grid_id", "district_name", "province_name", "centroid_lat", "centroid_lon") \
                .join(df_terrain.select("grid_id", "elevation_mean_m", "slope_mean_deg"), "grid_id") \
                .join(df_soil.select("grid_id", "phh2o_0_15cm_pH", "sand_0_15cm_pct", "clay_0_15cm_pct", "soc_0_15cm_g_kg"), "grid_id")

analysis_cols = ["elevation_mean_m", "slope_mean_deg", "phh2o_0_15cm_pH", "sand_0_15cm_pct", "clay_0_15cm_pct", "soc_0_15cm_g_kg"]

bounds = {}
print("BẢNG XÁC ĐỊNH NGƯỠNG BIÊN NGOẠI LAI (IQR METHOD):")
print("-" * 88)
print(f"{'Thuộc tính':<20} | {'Q1 (25%)':<10} | {'Median':<10} | {'Q3 (75%)':<10} | {'IQR':<10} | {'Cận dưới':<10} | {'Cận trên':<10}")
print("-" * 88)

for c in analysis_cols:
    quantiles = df_eda.approxQuantile(c, [0.25, 0.50, 0.75], 0.01)
    q1 = quantiles[0]
    med = quantiles[1]
    q3 = quantiles[2]
    iqr = q3 - q1
    lower_bound = q1 - 1.5 * iqr
    upper_bound = q3 + 1.5 * iqr
    bounds[c] = [lower_bound, upper_bound]
    print(f"{c:<20} | {q1:<10.2f} | {med:<10.2f} | {q3:<10.2f} | {iqr:<10.2f} | {lower_bound:<10.2f} | {upper_bound:<10.2f}")

print("-" * 88)


# CELL 9
# 5. Gắn cờ và trích xuất outlier theo đúng cú pháp BTH9 (Trang 26)
print("=" * 80)
print("4. TẠO BẢNG GẮN CỜ NGOẠI LAI VÀ THỐNG KÊ SỐ LƯỢNG - BTH9 (TRANG 26)")
print("=" * 80)

# Cú pháp chuẩn của Bài thực hành 9 (Trang 26):
outliers_flags = df_eda.select(*['grid_id'] + [
    ((df_eda[c] < bounds[c][0]) | (df_eda[c] > bounds[c][1])).alias(c + "_o")
    for c in analysis_cols
])

# Join lại với DataFrame gốc
df_with_outliers = df_eda.join(outliers_flags, "grid_id")

# Đếm số lượng ngoại lai cho từng thuộc tính
print("THỐNG KÊ SỐ LƯỢNG VÀ TỶ LỆ Ô LƯỚI NGOẠI LAI TRÊN TOÀN TỈNH GIA LAI:")
print("-" * 75)
print(f"{'Thuộc tính sinh thái':<25} | {'Số ô ngoại lai':<15} | {'Tỷ lệ diện tích (%)':<20}")
print("-" * 75)

for c in analysis_cols:
    flag_col = c + "_o"
    outlier_count = df_with_outliers.filter(fn.col(flag_col) == True).count()
    pct = outlier_count * 100.0 / 22160.0
    print(f"{c:<25} | {outlier_count:<15,} | {pct:<20.2f}%")

print("-" * 75)

# Liệt kê các trường hợp ngoại lai cao nhất của độ cao (đỉnh núi)
print("\nTOP 5 Ô LƯỚI CÓ ĐỘ CAO NGOẠI LAI LỚN NHẤT (VÙNG NÚI CAO HIỂM TRỞ):")
df_with_outliers.filter(fn.col("elevation_mean_m_o") == True) \
                .select("grid_id", "district_name", "province_name", "elevation_mean_m", "slope_mean_deg") \
                .orderBy(fn.col("elevation_mean_m").desc()) \
                .show(5, truncate=False)

# Liệt kê các trường hợp ngoại lai của pH đất (quá chua hoặc hơi kiềm)
print("\nTOP 5 Ô LƯỚI CÓ ĐỘ CHUA ĐẤT (pH) NGOẠI LAI THẤP NHẤT (ĐẤT RẤT CHUA):")
df_with_outliers.filter(fn.col("phh2o_0_15cm_pH_o") == True) \
                .select("grid_id", "district_name", "province_name", "phh2o_0_15cm_pH", "clay_0_15cm_pct") \
                .orderBy(fn.col("phh2o_0_15cm_pH").asc()) \
                .show(5, truncate=False)


# CELL 11
# 6. Thống kê phân bố ngoại lai theo từng huyện (BTH9, Trang 23)
print("=" * 80)
print("5. PHÂN BỐ NGOẠI LAI THEO ĐƠN VỊ HÀNH CHÍNH CẤP HUYỆN")
print("=" * 80)

df_dist_outliers = df_with_outliers.groupBy("province_name", "district_name") \
    .agg(
        fn.count("grid_id").alias("total_cells"),
        fn.sum(fn.when(fn.col("elevation_mean_m_o") == True, 1).otherwise(0)).alias("elev_outliers"),
        fn.sum(fn.when(fn.col("slope_mean_deg_o") == True, 1).otherwise(0)).alias("slope_outliers"),
        fn.sum(fn.when(fn.col("phh2o_0_15cm_pH_o") == True, 1).otherwise(0)).alias("ph_outliers")
    ) \
    .withColumn("pct_elev_outliers", fn.round(fn.col("elev_outliers") * 100.0 / fn.col("total_cells"), 1)) \
    .orderBy(fn.col("elev_outliers").desc(), fn.col("slope_outliers").desc())

print("BẢNG PHÂN BỐ NGOẠI LAI TẠI CÁC HUYỆN TIÊU BIỂU:")
df_dist_outliers.show(10, truncate=False)


# CELL 13
# 7. Áp dụng kỹ thuật Capping / Winsorization và xuất bản Parquet Clean
print("=" * 80)
print("6. XỬ LÝ NGOẠI LAI (WINSORIZATION & CAPPING) VÀ XUẤT BẢN STAGING CLEAN")
print("=" * 80)

df_soil_clean = df_soil.withColumn(
    "phh2o_0_15cm_pH_clean",
    fn.when(fn.col("phh2o_0_15cm_pH") < bounds["phh2o_0_15cm_pH"][0], bounds["phh2o_0_15cm_pH"][0])
      .when(fn.col("phh2o_0_15cm_pH") > bounds["phh2o_0_15cm_pH"][1], bounds["phh2o_0_15cm_pH"][1])
      .otherwise(fn.col("phh2o_0_15cm_pH"))
).withColumn(
    "soc_0_15cm_g_kg_clean",
    fn.when(fn.col("soc_0_15cm_g_kg") < bounds["soc_0_15cm_g_kg"][0], bounds["soc_0_15cm_g_kg"][0])
      .when(fn.col("soc_0_15cm_g_kg") > bounds["soc_0_15cm_g_kg"][1], bounds["soc_0_15cm_g_kg"][1])
      .otherwise(fn.col("soc_0_15cm_g_kg"))
)

print("SO SÁNH THỐNG KÊ TRƯỚC VÀ SAU KHI LÀM SẠCH (WINSORIZATION):")
print("-" * 80)
df_soil.select("phh2o_0_15cm_pH", "soc_0_15cm_g_kg").describe().show()
df_soil_clean.select("phh2o_0_15cm_pH_clean", "soc_0_15cm_g_kg_clean").describe().show()

# Lưu trữ Parquet local
local_clean_path = (str(PROJECT_ROOT / 'data/staging/soilgrids_1km_clean.parquet'))
df_soil_clean.write.mode("overwrite").parquet(local_clean_path)
print(f"Đã lưu Parquet đã làm sạch tại: {local_clean_path}")

spark.stop()
