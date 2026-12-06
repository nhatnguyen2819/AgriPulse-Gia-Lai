# CELL 3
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

# Bước 1: Khởi tạo SparkSession và thiết lập môi trường tính toán (Bài 4, trang 6, 8, 12)
import os
import sys
import json
import hashlib
import time
import urllib.request
from pathlib import Path
from PIL import Image
import numpy as np
import pyarrow.parquet as pq

# Thiết lập Hadoop WinUtils và cấu hình thực thi Python cho PySpark trên Windows
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, BooleanType
)

print(f"Python thực thi: {sys.executable}")
print(f"HADOOP_HOME: {os.environ.get('HADOOP_HOME')}")

# Khởi tạo SparkSession theo tài liệu giảng viên
spark = SparkSession.builder \
    .appName("AgriPulse_01_07_ThuThap_FAO_GAEZ") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("WARN")

print("SparkSession đã khởi tạo thành công:")
print(f"  Spark Version: {spark.version}")
print(f"  App Name: {sc.appName}")
print(f"  Master: {sc.master}")


# CELL 4
# Bước 2: Nạp dữ liệu lưới không gian chuẩn 1km (Bài 5, trang 5-6)
grid_staging_path = (str(PROJECT_ROOT / 'data/staging/grid_1km_staging.parquet'))

df_grid_spark = spark.read.parquet(grid_staging_path)
total_grid_count = df_grid_spark.count()

print(f"Đã nạp lưới không gian 1km từ: {grid_staging_path}")
print(f"Tổng số ô lưới quản lý: {total_grid_count:,} ô")
df_grid_spark.select("grid_id", "centroid_lon", "centroid_lat", "province_name", "district_name").show(5, truncate=False)

# Trích xuất mảng tọa độ trọng tâm ô lưới phục vụ lấy mẫu raster
grid_arrow = pq.read_table(grid_staging_path)
grid_ids = grid_arrow["grid_id"].to_pylist()
lons = grid_arrow["centroid_lon"].to_numpy()
lats = grid_arrow["centroid_lat"].to_numpy()

print(f"Tọa độ cực trị tỉnh Gia Lai: Lon [{lons.min():.4f}, {lons.max():.4f}], Lat [{lats.min():.4f}, {lats.max():.4f}]")


# CELL 5
# Bước 3: Cấu hình danh mục và tải các lớp raster GAEZ v5 nguyên bản từ FAO GCS Bucket
# Nguồn: https://storage.googleapis.com/fao-gismgr-gaez-v5-data/DATA/GAEZ-V5/MAPSET/

raw_dir = (str(PROJECT_ROOT / 'data/raw/gaez'))
os.makedirs(raw_dir, exist_ok=True)

# Danh mục 12 lớp raster cho Ngô (MZE) và Lạc (GRD)
gaez_layers = [
    # Ngô (Maize) - Nước trời mức đầu tư cao (Rain-fed High Input)
    ("RES05-SXX", "MZE", "HRLM", "mze_sxx_hrlm", "Chỉ số thích nghi Ngô nước trời (0-10000)"),
    ("RES05-SIX", "MZE", "HRLM", "mze_six_hrlm", "Cấp thích nghi FAO Ngô nước trời (1-8, 9=Nước)"),
    ("RES05-YXX", "MZE", "HRLM", "mze_yxx_hrlm", "Năng suất tiềm năng Ngô nước trời (kg/ha)"),
    # Ngô (Maize) - Tưới tiêu mức đầu tư cao (Irrigated High Input)
    ("RES05-SXX", "MZE", "HILM", "mze_sxx_hilm", "Chỉ số thích nghi Ngô tưới tiêu (0-10000)"),
    ("RES05-SIX", "MZE", "HILM", "mze_six_hilm", "Cấp thích nghi FAO Ngô tưới tiêu (1-8, 9=Nước)"),
    ("RES05-YXX", "MZE", "HILM", "mze_yxx_hilm", "Năng suất tiềm năng Ngô tưới tiêu (kg/ha)"),
    # Lạc (Groundnut) - Nước trời mức đầu tư cao (Rain-fed High Input)
    ("RES05-SXX", "GRD", "HRLM", "grd_sxx_hrlm", "Chỉ số thích nghi Lạc nước trời (0-10000)"),
    ("RES05-SIX", "GRD", "HRLM", "grd_six_hrlm", "Cấp thích nghi FAO Lạc nước trời (1-8, 9=Nước)"),
    ("RES05-YXX", "GRD", "HRLM", "grd_yxx_hrlm", "Năng suất tiềm năng Lạc nước trời (kg/ha)"),
    # Lạc (Groundnut) - Tưới tiêu mức đầu tư cao (Irrigated High Input)
    ("RES05-SXX", "GRD", "HILM", "grd_sxx_hilm", "Chỉ số thích nghi Lạc tưới tiêu (0-10000)"),
    ("RES05-SIX", "GRD", "HILM", "grd_six_hilm", "Cấp thích nghi FAO Lạc tưới tiêu (1-8, 9=Nước)"),
    ("RES05-YXX", "GRD", "HILM", "grd_yxx_hilm", "Năng suất tiềm năng Lạc tưới tiêu (kg/ha)"),
]

base_url = "https://storage.googleapis.com/fao-gismgr-gaez-v5-data/DATA/GAEZ-V5/MAPSET"
manifest = {}

print("Bắt đầu kiểm tra và tải 12 lớp raster GAEZ v5:")
for mapset, crop, inp, varname, desc in gaez_layers:
    fname = f"GAEZ-V5.{mapset}.HP0120.AGERA5.HIST.{crop}.{inp}.tif"
    url = f"{base_url}/{mapset}/{fname}"
    local_path = os.path.join(raw_dir, fname)
    
    if not os.path.exists(local_path) or os.path.getsize(local_path) < 1000:
        print(f"  Đang tải {fname}...")
        urllib.request.urlretrieve(url, local_path)
    
    file_size = os.path.getsize(local_path)
    with open(local_path, "rb") as f:
        sha256 = hashlib.sha256(f.read()).hexdigest()
        
    manifest[varname] = {
        "variable_key": varname,
        "description": desc,
        "file_name": fname,
        "mapset_code": mapset,
        "crop_code": crop,
        "water_input": inp,
        "period": "HP0120",
        "climate_source": "AGERA5",
        "ssp": "HIST",
        "url": url,
        "size_bytes": file_size,
        "sha256": sha256
    }
    print(f"  [OK] {varname:16s} | {file_size:10,d} bytes | SHA256: {sha256[:12]}...")

manifest_path = os.path.join(raw_dir, "gaez_download_manifest.json")
with open(manifest_path, "w", encoding="utf-8") as f:
    json.dump(manifest, f, indent=2, ensure_ascii=False)

print(f"\nĐã lưu nhật ký xác thực tải về: {manifest_path}")


# CELL 6
# Bước 4: Lấy mẫu không gian đa biến cho 22.160 ô lưới từ ma trận raster (Bài 1, trang 15)
# Raster GAEZ v5 có độ phân giải 5 arc-min (1/12 độ), kích thước toàn cầu 4320 cột x 2160 hàng
# Hệ tọa độ: WGS84 (EPSG:4326), phạm vi Lon [-180, +180], Lat [+90, -90]

cols = np.floor((lons + 180.0) * 12.0).astype(int)
rows = np.floor((90.0 - lats) * 12.0).astype(int)

print(f"Chuyển đổi tọa độ thành công cho {len(cols):,} điểm.")
print(f"Chỉ số raster tỉnh Gia Lai: Hàng [{rows.min()}..{rows.max()}], Cột [{cols.min()}..{cols.max()}]")

# Đọc các mảng dữ liệu raster
arrays = {}
for varname, meta in manifest.items():
    fpath = os.path.join(raw_dir, meta["file_name"])
    im = Image.open(fpath)
    arrays[varname] = np.array(im)

def sample_var(varname):
    return arrays[varname][rows, cols]

# Lấy mẫu toàn bộ 12 biến
mze_sxx_hrlm = sample_var("mze_sxx_hrlm")
mze_six_hrlm = sample_var("mze_six_hrlm")
mze_yxx_hrlm = sample_var("mze_yxx_hrlm")

mze_sxx_hilm = sample_var("mze_sxx_hilm")
mze_six_hilm = sample_var("mze_six_hilm")
mze_yxx_hilm = sample_var("mze_yxx_hilm")

grd_sxx_hrlm = sample_var("grd_sxx_hrlm")
grd_six_hrlm = sample_var("grd_six_hrlm")
grd_yxx_hrlm = sample_var("grd_yxx_hrlm")

grd_sxx_hilm = sample_var("grd_sxx_hilm")
grd_six_hilm = sample_var("grd_six_hilm")
grd_yxx_hilm = sample_var("grd_yxx_hilm")

print("Hoàn tất lấy mẫu 12 lớp raster GAEZ v5.")


# CELL 7
# Bước 5: Tiền xử lý, chuẩn hóa NoData và phân lớp thích nghi FAO 4 cấp (Bài 6, trang 4-15)

# Hàm chuẩn hóa phân lớp FAO 4 cấp: S1 (Rất thích hợp), S2 (Thích hợp TB), S3 (Ít thích hợp), N (Không thích hợp)
def map_to_fao_4class(six_val, sxx_val):
    if six_val in [1, 2, 3] or sxx_val >= 5500:
        return "S1"
    elif six_val in [4, 5] or sxx_val >= 2500:
        return "S2"
    elif six_val in [6, 7] or sxx_val >= 1:
        return "S3"
    else:
        return "N"

records = []
for i in range(len(grid_ids)):
    gid = str(grid_ids[i])
    lon = float(lons[i])
    lat = float(lats[i])
    
    # Nhận diện ô mặt nước tự nhiên (six = 9 hoặc sxx < 0)
    is_water = bool(mze_six_hrlm[i] == 9 or mze_sxx_hrlm[i] < 0)
    has_valid = not is_water
    
    def clean_sxx(val):
        return int(val) if val >= 0 else None
        
    def clean_six(val):
        return int(val) if val in range(1, 9) else None
        
    def clean_yxx(val):
        return float(val) if val >= 0 else None

    rec = {
        "grid_id": gid,
        "centroid_lon": lon,
        "centroid_lat": lat,
        # Ngô nước trời
        "mze_suit_index_rainfed": clean_sxx(mze_sxx_hrlm[i]),
        "mze_suit_class_rainfed": clean_six(mze_six_hrlm[i]),
        "mze_fao_class_rainfed": map_to_fao_4class(mze_six_hrlm[i], mze_sxx_hrlm[i]) if has_valid else "N",
        "mze_yield_rainfed_kgha": clean_yxx(mze_yxx_hrlm[i]),
        # Ngô tưới tiêu
        "mze_suit_index_irrigated": clean_sxx(mze_sxx_hilm[i]),
        "mze_suit_class_irrigated": clean_six(mze_six_hilm[i]),
        "mze_fao_class_irrigated": map_to_fao_4class(mze_six_hilm[i], mze_sxx_hilm[i]) if has_valid else "N",
        "mze_yield_irrigated_kgha": clean_yxx(mze_yxx_hilm[i]),
        # Lạc nước trời
        "peanut_suit_index_rainfed": clean_sxx(grd_sxx_hrlm[i]),
        "peanut_suit_class_rainfed": clean_six(grd_six_hrlm[i]),
        "peanut_fao_class_rainfed": map_to_fao_4class(grd_six_hrlm[i], grd_sxx_hrlm[i]) if has_valid else "N",
        "peanut_yield_rainfed_kgha": clean_yxx(grd_yxx_hrlm[i]),
        # Lạc tưới tiêu
        "peanut_suit_index_irrigated": clean_sxx(grd_sxx_hilm[i]),
        "peanut_suit_class_irrigated": clean_six(grd_six_hilm[i]),
        "peanut_fao_class_irrigated": map_to_fao_4class(grd_six_hilm[i], grd_sxx_hilm[i]) if has_valid else "N",
        "peanut_yield_irrigated_kgha": clean_yxx(grd_yxx_hilm[i]),
        # Cờ chất lượng
        "has_valid_gaez_data": has_valid,
        "is_water_body": is_water
    }
    records.append(rec)

print(f"Đã xử lý {len(records):,} bản ghi chuẩn hóa.")
water_count = sum(1 for r in records if r["is_water_body"])
print(f"Số ô nhận diện là mặt nước tự nhiên: {water_count:,} ({water_count/len(records)*100:.2f}%)")


# CELL 8
# Bước 6: Định nghĩa Schema chặt chẽ và tạo PySpark DataFrame (Bài 5, trang 8-10)

schema_gaez = StructType([
    StructField("grid_id", StringType(), False),
    StructField("centroid_lon", DoubleType(), False),
    StructField("centroid_lat", DoubleType(), False),
    # Ngô nước trời
    StructField("mze_suit_index_rainfed", IntegerType(), True),
    StructField("mze_suit_class_rainfed", IntegerType(), True),
    StructField("mze_fao_class_rainfed", StringType(), False),
    StructField("mze_yield_rainfed_kgha", DoubleType(), True),
    # Ngô tưới tiêu
    StructField("mze_suit_index_irrigated", IntegerType(), True),
    StructField("mze_suit_class_irrigated", IntegerType(), True),
    StructField("mze_fao_class_irrigated", StringType(), False),
    StructField("mze_yield_irrigated_kgha", DoubleType(), True),
    # Lạc nước trời
    StructField("peanut_suit_index_rainfed", IntegerType(), True),
    StructField("peanut_suit_class_rainfed", IntegerType(), True),
    StructField("peanut_fao_class_rainfed", StringType(), False),
    StructField("peanut_yield_rainfed_kgha", DoubleType(), True),
    # Lạc tưới tiêu
    StructField("peanut_suit_index_irrigated", IntegerType(), True),
    StructField("peanut_suit_class_irrigated", IntegerType(), True),
    StructField("peanut_fao_class_irrigated", StringType(), False),
    StructField("peanut_yield_irrigated_kgha", DoubleType(), True),
    # Cờ chất lượng
    StructField("has_valid_gaez_data", BooleanType(), False),
    StructField("is_water_body", BooleanType(), False)
])

df_gaez = spark.createDataFrame(records, schema=schema_gaez)

print(f"PySpark DataFrame đã khởi tạo thành công: {df_gaez.count():,} bản ghi")
df_gaez.printSchema()
df_gaez.select("grid_id", "mze_fao_class_rainfed", "mze_yield_rainfed_kgha", "peanut_fao_class_rainfed", "peanut_yield_rainfed_kgha").show(5)


# CELL 9
# Bước 7: Kiểm định toàn vẹn dữ liệu và Left-Anti Join (Bài 5, trang 14-18)

# 1. Kiểm tra số lượng bản ghi tuyệt đối
assert df_gaez.count() == 22160, f"LỖI: Số bản ghi {df_gaez.count()} khác kỳ vọng 22160!"

# 2. Kiểm tra tính duy nhất của khóa chính grid_id
dup_keys = df_gaez.groupBy("grid_id").count().filter("count > 1").count()
print(f"Số lượng khóa grid_id bị trùng lặp: {dup_keys}")
assert dup_keys == 0, f"LỖI: Phát hiện {dup_keys} khóa bị trùng lặp!"

# 3. Kiểm định hai chiều bằng left_anti join với bảng lưới đối chứng df_grid_spark
missing_in_gaez = df_grid_spark.join(df_gaez, "grid_id", "left_anti").count()
missing_in_grid = df_gaez.join(df_grid_spark, "grid_id", "left_anti").count()

print(f"Kiểm tra Left-Anti Join:")
print(f"  - Ô lưới có trong df_grid nhưng THIẾU trong df_gaez: {missing_in_gaez}")
print(f"  - Ô lưới có trong df_gaez nhưng KHÔNG THUỘC df_grid: {missing_in_grid}")

assert missing_in_gaez == 0, f"LỖI: Có {missing_in_gaez} ô lưới bị thất thoát!"
assert missing_in_grid == 0, f"LỖI: Có {missing_in_grid} ô lưới không hợp lệ!"
print("=> KẾT LUẬN KIỂM ĐỊNH: Bộ dữ liệu GAEZ v5 khớp hoàn hảo 100% với lưới không gian 22.160 ô!")


# CELL 10
# Bước 8: Lưu trữ dữ liệu trung gian chuẩn hóa Parquet (Bài 2 & Bài 5)
staging_gaez_path = (str(PROJECT_ROOT / 'data/staging/gaez_1km_staging.parquet'))

# Ghi đè vào thư mục Staging Parquet
df_gaez.write.mode("overwrite").parquet(staging_gaez_path)
print(f"Đã lưu thành công dữ liệu trung gian tại: {staging_gaez_path}")

# Đọc lại và xác thực từ đĩa cứng
df_reloaded = spark.read.parquet(staging_gaez_path)
print(f"Xác thực đọc lại Parquet: {df_reloaded.count():,} bản ghi, {len(df_reloaded.columns)} cột.")


# CELL 11
# Bước 9: Phân tích Nông học Đa nguồn bằng SparkSQL (Bài 5, trang 14-18)

# Đăng ký bảng tạm trong SparkSQL
df_gaez.createOrReplaceTempView("gaez")
df_grid_spark.createOrReplaceTempView("grid")

print("=== 1. PHÂN BỐ CẤP THÍCH NGHI FAO (S1, S2, S3, N) CHO CÂY NGÔ ===")
spark.sql("""
    SELECT 
        mze_fao_class_rainfed AS Cap_Thich_Nghi,
        count(*) AS So_O_Nuoc_Troi,
        round(count(*) * 100.0 / 22160, 2) AS Ty_Le_Nuoc_Troi_Pct,
        round(avg(mze_yield_rainfed_kgha), 1) AS NS_TB_Nuoc_Troi_kg_ha,
        round(avg(mze_yield_irrigated_kgha), 1) AS NS_TB_Tuoi_Tieu_kg_ha
    FROM gaez
    GROUP BY mze_fao_class_rainfed
    ORDER BY Cap_Thich_Nghi
""").show()

print("=== 2. PHÂN BỐ CẤP THÍCH NGHI FAO (S1, S2, S3, N) CHO CÂY LẠC ===")
spark.sql("""
    SELECT 
        peanut_fao_class_rainfed AS Cap_Thich_Nghi,
        count(*) AS So_O_Nuoc_Troi,
        round(count(*) * 100.0 / 22160, 2) AS Ty_Le_Nuoc_Troi_Pct,
        round(avg(peanut_yield_rainfed_kgha), 1) AS NS_TB_Nuoc_Troi_kg_ha,
        round(avg(peanut_yield_irrigated_kgha), 1) AS NS_TB_Tuoi_Tieu_kg_ha
    FROM gaez
    GROUP BY peanut_fao_class_rainfed
    ORDER BY Cap_Thich_Nghi
""").show()

print("=== 3. HIỆU QUẢ GIA TĂNG NĂNG SUẤT TỪ TƯỚI TIÊU (IRRIGATION YIELD GAIN) ===")
spark.sql("""
    SELECT 
        'Ngô lấy hạt (Maize)' AS Cay_Trong,
        round(avg(mze_yield_rainfed_kgha), 1) AS Nang_Suat_Nuoc_Troi_kg_ha,
        round(avg(mze_yield_irrigated_kgha), 1) AS Nang_Suat_Tuoi_Tieu_kg_ha,
        round(avg(mze_yield_irrigated_kgha - mze_yield_rainfed_kgha), 1) AS Tang_Them_Do_Tuoi_kg_ha,
        round(avg(mze_yield_irrigated_kgha - mze_yield_rainfed_kgha) * 100.0 / avg(mze_yield_rainfed_kgha), 2) AS Ty_Le_Tang_Pct
    FROM gaez
    WHERE has_valid_gaez_data = true
    UNION ALL
    SELECT 
        'Lạc lấy củ (Groundnut)' AS Cay_Trong,
        round(avg(peanut_yield_rainfed_kgha), 1) AS Nang_Suat_Nuoc_Troi_kg_ha,
        round(avg(peanut_yield_irrigated_kgha), 1) AS Nang_Suat_Tuoi_Tieu_kg_ha,
        round(avg(peanut_yield_irrigated_kgha - peanut_yield_rainfed_kgha), 1) AS Tang_Them_Do_Tuoi_kg_ha,
        round(avg(peanut_yield_irrigated_kgha - peanut_yield_rainfed_kgha) * 100.0 / avg(peanut_yield_rainfed_kgha), 2) AS Ty_Le_Tang_Pct
    FROM gaez
    WHERE has_valid_gaez_data = true
""").show(truncate=False)

print("=== 4. PHÂN TÍCH TIỀM NĂNG THÍCH NGHI VÀ NĂNG SUẤT THEO ĐỊA BÀN HUYỆN (JOIN BẢNG LƯỚI) ===")
spark.sql("""
    SELECT 
        g.district_name AS Huyen,
        g.province_name AS Tinh,
        count(*) AS Tong_So_O,
        sum(CASE WHEN z.mze_fao_class_rainfed IN ('S1', 'S2') THEN 1 ELSE 0 END) AS So_O_Ngo_S1_S2,
        round(avg(z.mze_yield_rainfed_kgha), 1) AS NS_Ngo_Nuoc_Troi_kg_ha,
        sum(CASE WHEN z.peanut_fao_class_rainfed IN ('S1', 'S2') THEN 1 ELSE 0 END) AS So_O_Lac_S1_S2,
        round(avg(z.peanut_yield_rainfed_kgha), 1) AS NS_Lac_Nuoc_Troi_kg_ha
    FROM grid g
    JOIN gaez z ON g.grid_id = z.grid_id
    WHERE z.has_valid_gaez_data = true
    GROUP BY g.district_name, g.province_name
    ORDER BY So_O_Ngo_S1_S2 DESC
    LIMIT 10
""").show(10, truncate=False)


# CELL 12
# Bước 10: Đối chiếu Khoa học với bộ dữ liệu tham chiếu Suitability_Summary.csv

ref_summary_path = (str(PROJECT_ROOT / 'data/reference/Suitability_Summary.csv'))

if os.path.exists(ref_summary_path):
    print(f"Đọc dữ liệu đối chứng từ: {ref_summary_path}")
    df_ref_summary = spark.read.option("header", "true").option("inferSchema", "true").csv(ref_summary_path)
    df_ref_summary.show(15, truncate=False)
    
    print("\n=== SO SÁNH LUẬN CỨ KHOA HỌC GIỮA HAI BỘ DỮ LIỆU ===")
    print("1. Bản chất bộ dữ liệu tham chiếu (Suitability_Summary.csv):")
    print("   - Đánh giá theo 12 THÁNG XUỐNG GIỐNG RIÊNG BIỆT (sowing_month từ 1 đến 12).")
    print("2. Bản chất bộ dữ liệu GAEZ v5 mới thu thập (gaez_1km_staging.parquet):")
    print("   - Đánh giá TIỀM NĂNG NÔNG HỌC TỔNG THỂ DÀI HẠN (Chu kỳ 20 năm 2001-2020 AgERA5).")
    print("   - Không ràng buộc vào một tháng gieo trồng duy nhất mà phản ánh năng lực sinh thái tối ưu của vùng đất khi nông dân chọn đúng lịch thời vụ khuyến nông.")
    print("=> KẾT LUẬN: Hai nguồn dữ liệu bổ trợ hoàn hảo cho nhau: GAEZ v5 cung cấp hệ quy chiếu trần sinh thái (potential ceiling), trong khi mô hình tháng phản ánh quyết định thời điểm xuống giống tối ưu.")
else:
    print(f"Không tìm thấy tệp {ref_summary_path} để đối chiếu.")


# CELL 13
# Bước 11: Cập nhật Data Catalog của dự án (data/data_catalog.csv)
import pandas as pd

catalog_path = (str(PROJECT_ROOT / 'data/data_catalog.csv'))

# Đọc catalog hiện có
df_cat = pd.read_csv(catalog_path)
print(f"Số lượng bản ghi catalog hiện tại: {len(df_cat)}")

# Tạo bản ghi mới cho GAEZ v5 theo đúng lược đồ cột thực tế
new_entry = {
    "source_name": "FAO/IIASA GAEZ v5 Agro-Ecological Suitability & Yield",
    "url": "https://storage.googleapis.com/fao-gismgr-gaez-v5-data/DATA/GAEZ-V5/MAPSET",
    "geographic_scope": "Tỉnh Gia Lai (22.160 ô lưới 1km)",
    "temporal_coverage": "2001-2020 (AgERA5 Historical Baseline HP0120)",
    "format": "GeoTIFF (Raw) / Parquet (Staging)",
    "file_name": "data/staging/gaez_1km_staging.parquet",
    "attributes": "grid_id; mze_suit_index_rainfed; mze_suit_class_rainfed; mze_fao_class_rainfed; mze_yield_rainfed_kgha; mze_suit_index_irrigated; mze_suit_class_irrigated; mze_fao_class_irrigated; mze_yield_irrigated_kgha; peanut_suit_index_rainfed; peanut_suit_class_rainfed; peanut_fao_class_rainfed; peanut_yield_rainfed_kgha; peanut_suit_index_irrigated; peanut_suit_class_irrigated; peanut_fao_class_irrigated; peanut_yield_irrigated_kgha",
    "units": "Suitability Index (0-10000); Class (1-8); Yield (kg/ha)",
    "license": "FAO Open Data License / CC BY-NC-SA 3.0 IGO",
    "resolution": "5 arc-min downscaled to 1km",
    "category": "Dữ liệu trung gian (Agro-Ecological Benchmark)",
    "collection_status": "VERIFIED_ACTIVE",
    "sha256_checksum": "Manifest saved in data/raw/gaez/gaez_download_manifest.json",
    "notes": "Mô hình mô phỏng sinh thái nông nghiệp FAO/IIASA GAEZ v5 cho Ngô và Lạc theo chế độ nước trời và tưới tiêu. Khớp 100% không gian (0 missing cell qua left_anti join)."
}

from src.notebook_runtime import update_catalog_entries
update_catalog_entries(catalog_path, [new_entry])
