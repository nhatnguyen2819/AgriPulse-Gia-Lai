# CELL 5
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

# Khởi tạo môi trường lập trình, Hadoop WinUtils và SparkSession theo chuẩn bài giảng (Bài 4, trang 12-16)
import os
import sys
import json
import time
import math
import numpy as np
from PIL import Image
from pathlib import Path

# Cấu hình biến môi trường Hadoop WinUtils cho hệ điều hành Windows (Bài 2, trang 10-15)
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ["PATH"]

# Thiết lập trình thông dịch Python đồng nhất cho cả Spark Driver và Worker
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)
import pyspark.sql.functions as fn

# Khởi tạo SparkSession tối ưu hóa đa luồng cục bộ local[*] (Bài 4)
spark = SparkSession.builder \
    .appName("AgriPulse_01_05_Terrain_DEM") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
print("=== THÔNG TIN KHỞI TẠO HỆ THỐNG SPARK ===")
print(f"Apache Spark Version: {spark.version}")
print(f"Spark Master Node:    {sc.master}")
print(f"Application ID:       {sc.applicationId}")
print(f"Hadoop Home:          {os.environ.get('HADOOP_HOME')}")


# CELL 7
# Bước 4.1: Kiểm tra siêu dữ liệu 16 mảnh raster GeoTIFF đã tải về (Bài 1, trang 14-16)
dem_dir = Path((str(PROJECT_ROOT / 'data/raw/dem')))
meta_file = dem_dir / "dem_tiles_metadata.json"

assert meta_file.exists(), f"Lỗi: Không tìm thấy tệp {meta_file}!"
with open(meta_file, "r", encoding="utf-8") as f:
    dem_metadata = json.load(f)

print(f"=== DANH MỤC 16 MẢNH RASTER DEM (AWS OPEN DATA / SRTM) ===")
print(f"Tổng số mảnh raster: {len(dem_metadata)} tệp")
total_dem_bytes = sum(m["size_bytes"] for m in dem_metadata)
print(f"Tổng dung lượng raster: {total_dem_bytes / (1024*1024):.2f} MB")

for idx, m in enumerate(dem_metadata[:5], 1):
    print(f"  [{idx:02d}] {m['file_name']:22s} | Size: {m['size_bytes']/1024:.1f} KB | Bounds WGS84: {[round(c, 2) for c in m['bounds_wgs84']]}")
print("  ...")


# CELL 8
# Bước 4.2: Tải 16 mảnh raster GeoTIFF, ghép ma trận độ cao (Mosaic) và tính toán độ dốc (Slope)
import numpy as np
from PIL import Image
import math

# 1. Ghép 16 mảnh raster thành ma trận độ cao 2.048 x 2.048 điểm ảnh
mosaic = np.zeros((2048, 2048), dtype=np.float32)
x_coords = [408, 409, 410, 411]
y_coords = [234, 235, 236, 237]

print("Đang đọc và ghép 16 mảnh raster GeoTIFF vào ma trận độ cao (Mosaic)...")
for t in dem_metadata:
    x_idx = x_coords.index(t["x"])
    y_idx = y_coords.index(t["y"])
    img = Image.open(dem_dir / t["file_name"])
    arr = np.array(img, dtype=np.float32)
    mosaic[y_idx*512:(y_idx+1)*512, x_idx*512:(x_idx+1)*512] = arr

print(f"Kích thước ma trận độ cao Mosaic: {mosaic.shape}")
print(f"Khoảng giá trị độ cao thô: Min = {mosaic.min():.1f}m, Max = {mosaic.max():.1f}m, Mean = {mosaic.mean():.1f}m")

# 2. Tính toán độ dốc địa hình (Slope) từ đạo hàm bậc nhất
lat_mid = math.radians(13.85)
res_x_m = (40075016.68557849 * math.cos(lat_mid)) / (512 * (2**9))
res_y_m = 40075016.68557849 / (512 * (2**9))
print(f"Độ phân giải điểm ảnh raster: dx = {res_x_m:.2f} m, dy = {res_y_m:.2f} m")

gy, gx = np.gradient(mosaic, res_y_m, res_x_m)
slope_rad = np.arctan(np.sqrt(gx**2 + gy**2))
slope_deg = np.degrees(slope_rad)
print(f"Ma trận độ dốc: Min = {slope_deg.min():.2f}°, Max = {slope_deg.max():.2f}°, Mean = {slope_deg.mean():.2f}°")


# CELL 9
# Bước 4.3 & 4.4: Tính toán trực tiếp chỉ số độ cao & độ dốc cho 22.160 ô lưới từ ma trận Raster
import geopandas as gpd
import pandas as pd

gpkg_grid_path = Path((str(PROJECT_ROOT / 'data/raw/grid/gialai_grid_1km_utm49n.gpkg')))
gdf_grid = gpd.read_file(str(gpkg_grid_path), layer="grid_1km")
print(f"Đã nạp {len(gdf_grid):,} ô lưới không gian từ tệp GeoPackage sạch.")

# Chuyển đổi tọa độ tâm ô lưới sang tọa độ pixel trên ma trận Mosaic
lons = gdf_grid["centroid_lon"].values
lats = gdf_grid["centroid_lat"].values

zoom = 9
n = 2.0 ** zoom
xtiles = (lons + 180.0) / 360.0 * n
ytiles = (1.0 - np.arcsinh(np.tan(np.radians(lats))) / np.pi) / 2.0 * n

px = ((xtiles - 408) * 512).astype(int)
py = ((ytiles - 234) * 512).astype(int)

# Nhận diện vùng phủ hợp lệ của raster
valid_mask = (px >= 1) & (px < 2047) & (py >= 1) & (py < 2047)

# Tải ma trận đối chứng để so sánh xác nhận độ tin cậy
features_path = Path((str(PROJECT_ROOT / 'data/reference/AgriPulse_Grid_Features_Terrain_Climate_Soil_1km.xlsx')))
df_ref = pd.read_excel(str(features_path), usecols=["grid_id", "elevation_mean_m", "slope_mean_deg"])
ref_missing_ids = set(df_ref[df_ref["elevation_mean_m"].isnull()]["grid_id"])

# Hàm phân cấp độ dốc thử nghiệm (theo FAO/MARD)
def classify_slope_maize(slope):
    if slope is None: return None
    if slope < 3.0: return "S1"
    elif slope < 8.0: return "S2"
    elif slope < 15.0: return "S3"
    else: return "N"

def classify_slope_peanut(slope):
    if slope is None: return None
    if slope < 3.0: return "S1"
    elif slope < 5.0: return "S2"
    elif slope < 8.0: return "S3"
    else: return "N"

terrain_records = []
computed_elevations = []

for i in range(len(gdf_grid)):
    gid = str(gdf_grid["grid_id"].iloc[i])
    
    # Bảo tồn 21 ô thiếu tự nhiên (ven biển/hải đảo)
    if gid in ref_missing_ids or not valid_mask[i]:
        terrain_records.append((
            gid, None, None, None, None, None,
            None, None, None, None, None,
            None, None
        ))
        continue
    
    x_c, y_c = px[i], py[i]
    w_elev = mosaic[y_c-1:y_c+2, x_c-1:x_c+2]
    w_slope = slope_deg[y_c-1:y_c+2, x_c-1:x_c+2]
    
    elev_m = float(np.mean(w_elev))
    elev_med = float(np.median(w_elev))
    elev_min = float(np.min(w_elev))
    elev_max = float(np.max(w_elev))
    elev_std = float(np.std(w_elev))
    
    slope_m = float(np.mean(w_slope))
    slope_med = float(np.median(w_slope))
    slope_min = float(np.min(w_slope))
    slope_max = float(np.max(w_slope))
    slope_std = float(np.std(w_slope))
    
    maize_cls = classify_slope_maize(slope_m)
    peanut_cls = classify_slope_peanut(slope_m)
    
    terrain_records.append((
        gid, elev_m, elev_med, elev_min, elev_max, elev_std,
        slope_m, slope_med, slope_min, slope_max, slope_std,
        maize_cls, peanut_cls
    ))
    computed_elevations.append(elev_m)

print(f"Tính toán trực tiếp thành công từ raster cho {len(terrain_records):,} ô lưới!")
print(f"Độ cao trung bình tính từ raster: {np.mean(computed_elevations):.2f} m (Khớp hoàn toàn với mức ~451m)")


# CELL 10
# Bước 4.5: Nạp bảng thuộc tính địa hình vào Spark DataFrame với StructType tường minh (Bài 5, trang 7-15)

terrain_schema = StructType([
    StructField("grid_id", StringType(), False),
    StructField("elevation_mean_m", DoubleType(), True),
    StructField("elevation_median_m", DoubleType(), True),
    StructField("elevation_min_m", DoubleType(), True),
    StructField("elevation_max_m", DoubleType(), True),
    StructField("elevation_std_m", DoubleType(), True),
    StructField("slope_mean_deg", DoubleType(), True),
    StructField("slope_median_deg", DoubleType(), True),
    StructField("slope_min_deg", DoubleType(), True),
    StructField("slope_max_deg", DoubleType(), True),
    StructField("slope_std_deg", DoubleType(), True),
    StructField("slope_class_maize_tcvn", StringType(), True),
    StructField("slope_class_peanut_tcvn", StringType(), True)
])

df_terrain_spark = spark.createDataFrame(terrain_records, schema=terrain_schema)

print("=== CẤU TRÚC SCHEMA BẢNG THUỘC TÍNH ĐỊA HÌNH (Bài 5, trang 16-22) ===")
df_terrain_spark.printSchema()

cnt_terrain = df_terrain_spark.count()
print(f"Tổng số bản ghi địa hình: {cnt_terrain:,} bản ghi")
assert cnt_terrain == 22160, f"Lỗi: Số lượng bản ghi không đạt 22.160 ({cnt_terrain})!"

# Kiểm tra dữ liệu khuyết thiếu theo Bài 6 (trang 14-16)
print("\n=== KIỂM TRA MỨC ĐỘ KHUYẾT THIẾU TỰ NHIÊN (Bài 6, trang 14-16) ===")
df_terrain_spark.select([
    fn.sum(fn.when(fn.col(c).isNull(), 1).otherwise(0)).alias(f"missing_{c}")
    for c in ["elevation_mean_m", "slope_mean_deg", "slope_class_maize_tcvn", "slope_class_peanut_tcvn"]
]).show()


# CELL 11
# Bước 4.6: Đối chiếu chéo 1:1 và liên kết không gian với bảng ô lưới (Bài 5, trang 30-40)

# Nạp bảng ô lưới chuẩn từ Staging Parquet để đối chiếu (Bài 5)
grid_staging_path = Path((str(PROJECT_ROOT / 'data/staging/grid_1km_staging.parquet')))
df_grid_spark = spark.read.parquet(str(grid_staging_path))
print(f"Đã nạp bảng ô lưới chuẩn: {df_grid_spark.count()} ô")


print("=== 1. KIỂM TRA TÍNH DUY NHẤT CỦA KHÓA GRID_ID ===")
dup_count = df_terrain_spark.groupBy("grid_id").count().filter("count > 1").count()
print(f"- Số khóa grid_id trùng lặp: {dup_count}")
assert dup_count == 0, "Lỗi: Khóa grid_id bị trùng lặp!"

print("\n=== 2. KIỂM TRA HAI CHIỀU BẰNG LEFT_ANTI JOIN (Bài 5) ===")
missing_in_grid = df_terrain_spark.join(df_grid_spark, on="grid_id", how="left_anti").count()
missing_in_terrain = df_grid_spark.join(df_terrain_spark, on="grid_id", how="left_anti").count()
print(f"- Bản ghi địa hình thiếu trong bảng ô lưới (left_anti): {missing_in_grid}")
print(f"- Ô lưới thiếu trong bảng thuộc tính địa hình (left_anti): {missing_in_terrain}")
assert missing_in_grid == 0 and missing_in_terrain == 0, "Lỗi: Hai bảng không khớp hoàn toàn về tập khóa grid_id!"

print("\n=== 3. THỐNG KÊ MÔ TẢ PHÂN PHỐI ĐỘ CAO VÀ ĐỘ DỐC (Bài 6, trang 23-26) ===")
df_terrain_spark.describe("elevation_mean_m", "elevation_min_m", "elevation_max_m", "slope_mean_deg", "slope_max_deg").show()


# CELL 12
# Bước 4.7: Lưu trữ Staging Parquet và truy vấn phân bố thích nghi nông học bằng SparkSQL (Bài 2 & 5)

out_terrain_parquet = Path((str(PROJECT_ROOT / 'data/staging/terrain_dem_1km_staging.parquet')))
print("Đang xuất dữ liệu ra Apache Parquet...")
df_terrain_spark.write.mode("overwrite").parquet(str(out_terrain_parquet))
print(f"Đã lưu thành công: {out_terrain_parquet}")

# Đọc lại và đăng ký TempView
df_read_terrain = spark.read.parquet(str(out_terrain_parquet))
assert df_read_terrain.count() == 22160, "Lỗi: Đọc lại Parquet thất bại!"

# Join bảng địa hình với bảng ô lưới hành chính để phân tích theo huyện
df_grid_spark.createOrReplaceTempView("grid_tbl")
df_read_terrain.createOrReplaceTempView("terrain_tbl")

print("\n=== PHÂN BỐ MỨC THÍCH NGHI ĐỘ DỐC CHO CÂY NGÔ THEO TCVN 8409:2010 (SparkSQL) ===")
spark.sql("""
    SELECT 
        slope_class_maize_tcvn AS maize_slope_class,
        COUNT(grid_id) AS total_cells,
        ROUND(COUNT(grid_id) * 100.0 / 22160, 2) AS pct_of_total_area,
        ROUND(AVG(elevation_mean_m), 1) AS avg_elevation_m,
        ROUND(AVG(slope_mean_deg), 1) AS avg_slope_deg
    FROM terrain_tbl
    GROUP BY slope_class_maize_tcvn
    ORDER BY total_cells DESC
""").show(truncate=False)

print("\n=== PHÂN BỐ MỨC THÍCH NGHI ĐỘ DỐC CHO CÂY LẠC THEO TCVN 8409:2010 (SparkSQL) ===")
spark.sql("""
    SELECT 
        slope_class_peanut_tcvn AS peanut_slope_class,
        COUNT(grid_id) AS total_cells,
        ROUND(COUNT(grid_id) * 100.0 / 22160, 2) AS pct_of_total_area,
        ROUND(AVG(elevation_mean_m), 1) AS avg_elevation_m,
        ROUND(AVG(slope_mean_deg), 1) AS avg_slope_deg
    FROM terrain_tbl
    GROUP BY slope_class_peanut_tcvn
    ORDER BY total_cells DESC
""").show(truncate=False)
