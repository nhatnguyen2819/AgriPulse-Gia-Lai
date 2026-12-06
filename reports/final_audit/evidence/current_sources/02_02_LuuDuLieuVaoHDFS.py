# CELL 6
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

# 1. Khởi tạo môi trường lập trình và SparkSession kết nối HDFS (Bài 2, Trang 10-15; Bài 5, Trang 4-11)
import os
import sys
import json
import time
import subprocess
import pandas as pd
from datetime import datetime

# Cấu hình HADOOP_HOME và WinUtils cho môi trường Windows
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["hadoop.home.dir"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")

# Cấu hình biến môi trường Python cho Spark Worker & Driver
python_exec = sys.executable
os.environ["PYSPARK_PYTHON"] = python_exec
os.environ["PYSPARK_DRIVER_PYTHON"] = python_exec

from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, DoubleType

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse Gia Lai - 02_02 Luu Du Lieu Vao HDFS") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("=" * 80)
print(f"SPARKSESSION KẾT NỐI HDFS THÀNH CÔNG [{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]")
print(f"Spark Version : {spark.version}")
print(f"HDFS Master   : hdfs://localhost:9000")
print(f"Python Worker : {python_exec}")
print("=" * 80)


# CELL 7
# 2. Liệt kê toàn bộ cấu trúc thư mục và tập tin trên HDFS bằng CLI (Bài 2, Trang 28-34)
cmd_ls = ["wsl", "bash", "-c", ("/home/nguyen/bigdata/hadoop/bin/hdfs dfs -ls -R /agripulse".replace("/agripulse", HDFS_PATH))]
res_ls = subprocess.run(cmd_ls, capture_output=True, text=True, check=True)

lines = res_ls.stdout.strip().splitlines()
dirs = [l for l in lines if l.startswith("d")]
files = [l for l in lines if l.startswith("-")]

print("=" * 80)
print(f"DANH MỤC THÀNH PHẦN HDFS TẠI /agripulse: {len(dirs)} THƯ MỤC, {len(files)} TẬP TIN DỮ LIỆU")
print("=" * 80)

# Hiển thị cấu trúc thư mục cấp 1 và cấp 2
for line in lines:
    parts = line.split()
    if len(parts) >= 8:
        perm = parts[0]
        path = parts[-1]
        depth = path.count("/")
        if depth <= 4:
            prefix = "  " * (depth - 2) + ("📁 " if perm.startswith("d") else "📄 ")
            print(f"{prefix}{os.path.basename(path)} ({path})")


# CELL 8
# 3. Thống kê chi tiết kích thước lưu trữ phân tán cho từng tập dữ liệu (Bài 2, Trang 22-27)
cmd_du_staging = ["wsl", "bash", "-c", ("/home/nguyen/bigdata/hadoop/bin/hdfs dfs -du -h /agripulse/staging".replace("/agripulse", HDFS_PATH))]
res_du_staging = subprocess.run(cmd_du_staging, capture_output=True, text=True, check=True)

print("=" * 80)
print(("DUNG LƯỢNG CÁC TẬP DỮ LIỆU PARQUET TẠI /agripulse/staging:".replace("/agripulse", HDFS_PATH)))
print("=" * 80)
print(res_du_staging.stdout)

cmd_du_raw = ["wsl", "bash", "-c", ("/home/nguyen/bigdata/hadoop/bin/hdfs dfs -du -h /agripulse/raw".replace("/agripulse", HDFS_PATH))]
res_du_raw = subprocess.run(cmd_du_raw, capture_output=True, text=True, check=True)

print("=" * 80)
print(("DUNG LƯỢNG CÁC TẬP DỮ LIỆU NGUYÊN BẢN TẠI /agripulse/raw:".replace("/agripulse", HDFS_PATH)))
print("=" * 80)
print(res_du_raw.stdout)


# CELL 9
# 4. Đọc kiểm tra toàn bộ 13 tập dữ liệu Staging Parquet trực tiếp từ HDFS (Bài 5, Trang 12-22)
staging_datasets = [
    {"name": "agricultural_prices", "path": ("hdfs://localhost:9000/agripulse/staging/agricultural_prices_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Giá nông sản & vật tư nông nghiệp (2018-2024)"},
    {"name": "agronomy_calendar", "path": ("hdfs://localhost:9000/agripulse/staging/agronomy_calendar_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Lịch thời vụ ngô và lạc Gia Lai & Bình Định"},
    {"name": "agronomy_requirements", "path": ("hdfs://localhost:9000/agripulse/staging/agronomy_requirements_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Yêu cầu sinh thái ngô và lạc (WASI & ASISOV)"},
    {"name": "boundaries_districts", "path": ("hdfs://localhost:9000/agripulse/staging/boundaries_districts_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Ranh giới 28 huyện thị Gia Lai & Bình Định"},
    {"name": "climate_nasa_power", "path": ("hdfs://localhost:9000/agripulse/staging/climate_nasa_power_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Khí hậu tái phân tích NASA MERRA-2 (2005-2025)"},
    {"name": "gaez_1km", "path": ("hdfs://localhost:9000/agripulse/staging/gaez_1km_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Năng suất & độ thích hợp GAEZ v5 1km"},
    {"name": "grid_1km", "path": ("hdfs://localhost:9000/agripulse/staging/grid_1km_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Lưới không gian chuẩn hóa 1km (22.160 ô lưới)"},
    {"name": "infrastructure_osm", "path": ("hdfs://localhost:9000/agripulse/staging/infrastructure_osm_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Khoảng cách hạ tầng giao thông & thủy lợi OSM 1km"},
    {"name": "nso_statistics", "path": ("hdfs://localhost:9000/agripulse/staging/nso_statistics_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Thống kê diện tích, năng suất, sản lượng niên giám (2015-2023)"},
    {"name": "open_meteo_forecast", "path": ("hdfs://localhost:9000/agripulse/staging/open_meteo_forecast_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Dự báo thời tiết 7 ngày 28 tọa độ Open-Meteo"},
    {"name": "open_meteo_historical", "path": ("hdfs://localhost:9000/agripulse/staging/open_meteo_historical_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Thời tiết theo giờ 10 năm 28 tọa độ (491.232 dòng)"},
    {"name": "soilgrids_1km", "path": ("hdfs://localhost:9000/agripulse/staging/soilgrids_1km_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Đặc trưng thổ nhưỡng SoilGrids 1km (pH, cát, sét, SOC)"},
    {"name": "terrain_dem_1km", "path": ("hdfs://localhost:9000/agripulse/staging/terrain_dem_1km_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)), "desc": "Độ cao & độ dốc địa hình Copernicus DEM 1km"}
]

print("=" * 80)
print(f"{'Tập dữ liệu Staging (HDFS)':<25} | {'Số dòng':<10} | {'Số cột':<8} | {'Trạng thái':<10} | {'Mô tả ngắn gọn'}")
print("-" * 80)

summary_rows = []
total_records = 0

for ds in staging_datasets:
    try:
        local_path = str(PROJECT_ROOT / "data/staging" / ds["path"].rsplit("/", 1)[1])
        local_frame = spark.read.parquet(local_path)
        # Ingest current local staging, replacing the entire Parquet dataset.
        local_frame.write.mode("overwrite").parquet(ds["path"])
        df_temp = spark.read.parquet(ds["path"])
        n_rows = df_temp.count()
        n_cols = len(df_temp.columns)
        local_path = str(PROJECT_ROOT / "data/staging" / ds["path"].rsplit("/", 1)[1])
        local_frame = spark.read.parquet(local_path)
        assert n_rows == local_frame.count(), f"Local/HDFS row mismatch: {ds['name']}"
        assert df_temp.exceptAll(local_frame).limit(1).count() == 0, f"Local/HDFS value mismatch: {ds['name']}"
        assert df_temp.schema == local_frame.schema, f"Local/HDFS schema mismatch: {ds['name']}"
        if "grid_id" in df_temp.columns:
            assert df_temp.select("grid_id").distinct().count() == n_rows, f"Duplicate grid_id: {ds['name']}"
        total_records += n_rows
        status_str = "HỢP LỆ" if n_rows > 0 else "RỖNG"
        print(f"{ds['name']:<25} | {n_rows:<10,d} | {n_cols:<8d} | {status_str:<10} | {ds['desc']}")
        summary_rows.append((ds["name"], ds["path"], n_rows, n_cols, status_str, ds["desc"]))
    except Exception as e:
        print(f"{ds['name']:<25} | ERROR: {e}")
        summary_rows.append((ds["name"], ds["path"], 0, 0, "LỖI", str(e)))

print("-" * 80)
print(f"TỔNG CỘNG 13 BẢNG STAGING: {total_records:,} BẢN GHI DỮ LIỆU ĐÃ NẠP THÀNH CÔNG VÀO HDFS!")
print("=" * 80)

assert all(row[4] == "HỢP LỆ" for row in summary_rows), "Có bảng HDFS lỗi hoặc rỗng; không xác nhận thành công"


# CELL 10
# 5. Khởi tạo DataFrame tổng hợp kết quả nạp HDFS và xuất lược đồ (Bài 5, Trang 12-22)
schema_staging_summary = StructType([
    StructField("dataset_id", StringType(), False),
    StructField("hdfs_uri", StringType(), False),
    StructField("record_count", LongType(), False),
    StructField("column_count", IntegerType(), False),
    StructField("ingestion_status", StringType(), False),
    StructField("dataset_description", StringType(), False)
])

df_staging_summary = spark.createDataFrame(summary_rows, schema=schema_staging_summary)

print("=" * 80)
print("LƯỢC ĐỒ BẢNG TỔNG KẾT NẠP HDFS (df_staging_summary.printSchema):")
print("=" * 80)
df_staging_summary.printSchema()

print("=" * 80)
print("BẢNG TỔNG HỢP KIỂM KÊ DỮ LIỆU STAGING TRÊN HDFS:")
print("=" * 80)
df_staging_summary.select("dataset_id", "record_count", "column_count", "ingestion_status").show(15, truncate=False)


# CELL 11
# 6. Cập nhật đường dẫn HDFS vào danh mục dữ liệu dự án (data/data_catalog.csv)
catalog_path = (str(PROJECT_ROOT / 'data/data_catalog.csv'))
if os.path.exists(catalog_path):
    df_cat = pd.read_csv(catalog_path)
    print(f"Đọc thành công danh mục dữ liệu hiện có: {len(df_cat)} bản ghi.")
    
    # Bổ sung cột hdfs_uri nếu chưa có
    if "hdfs_endpoint" not in df_cat.columns:
        df_cat["hdfs_endpoint"] = ""
    
    # Cập nhật đường dẫn HDFS tương ứng
    for ds in staging_datasets:
        mask = df_cat["source_name"].str.contains(ds["name"], case=False, na=False) | df_cat["file_name"].str.contains(ds["name"], case=False, na=False)
        if mask.any():
            df_cat.loc[mask, "hdfs_endpoint"] = ds["path"]
            
    df_cat.to_csv(catalog_path, index=False)
    print("=" * 80)
    print("ĐÃ CẬP NHẬT HDFS ENDPOINTS VÀO data/data_catalog.csv THÀNH CÔNG!")
    print("=" * 80)
else:
    print(f"Không tìm thấy file: {catalog_path}")

spark.stop()
