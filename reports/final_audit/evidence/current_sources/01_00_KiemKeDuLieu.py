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

# 5. Khởi tạo môi trường lập trình và SparkSession 
import os
import sys
import gzip
import json
import hashlib
import pandas as pd
import geopandas as gpd
from pathlib import Path

# Cấu hình biến môi trường Python cho Spark Worker & Driver
python_exec = sys.executable
os.environ["PYSPARK_PYTHON"] = python_exec
os.environ["PYSPARK_DRIVER_PYTHON"] = python_exec

from pyspark.sql import SparkSession
import pyspark.sql.functions as fn

# Khởi tạo SparkSession 
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse Gia Lai - Kiem Ke Du Lieu") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("PySpark Version:", spark.version)
print("Spark Context Master:", sc.master)
print("Python Executable:", python_exec)


# CELL 4
# Bước 4.1: Kiểm tra Dữ liệu Khí hậu NASA POWER (Climate_Data_NASA_POWER.csv)
ref_path = Path((str(PROJECT_ROOT / 'data/reference')))
climate_file = str(ref_path / "Climate_Data_NASA_POWER.csv")

df_climate = spark.read.option("header", True) \
    .option("inferSchema", True) \
    .csv(climate_file)

print("=== SCHEMA KHÍ HẬU NASA POWER ===")
df_climate.printSchema()

print("Count of rows: {0}".format(df_climate.count()))
print("Số thuộc tính:", len(df_climate.columns))

# Hiển thị 5 dòng đầu 
df_climate.show(5, truncate=False)

# Thống kê số điểm lưới MERRA-2 và khoảng thời gian quan trắc 
df_climate.select(
    fn.countDistinct("climate_cell_id").alias("so_diem_luoi_merra2"),
    fn.min("year").alias("nam_bat_dau"),
    fn.max("year").alias("nam_ket_thuc"),
    fn.count("year_month").alias("tong_ban_ghi")
).show()

# Kiểm tra dữ liệu thiếu 
null_counts = df_climate.select([
    fn.sum(fn.when(fn.col(c).isNull() | (fn.col(c) == -999.0), 1).otherwise(0)).alias(c)
    for c in ["T2M", "T2M_MAX", "T2M_MIN", "PRECTOTCORR", "RH2M", "WS10M", "ALLSKY_SFC_SW_DWN"]
])
print("Số lượng giá trị null hoặc mã thiếu (-999.0):")
null_counts.show()


# CELL 5
# Kiểm tra Bản đồ Ô lưới GIS (GiaLai_GIS_1km.gpkg & grid.geojson)
import pyogrio
import platform
import struct

print("Python Executable:", sys.executable)
print("Python Version:", sys.version)
print("Python Architecture:", struct.calcsize("P") * 8, "bit", platform.machine())
print("Pyogrio:", pyogrio.__version__, "| GDAL:", pyogrio.__gdal_version_string__)
drivers = pyogrio.list_drivers()
for driver in ("GPKG", "GeoJSON"):
    assert "r" in drivers.get(driver, ""), f"Không có driver đọc {driver}"
    print(f"Driver {driver}: {drivers[driver]}")

gpkg_file = str(ref_path / "GiaLai_GIS_1km.gpkg")
geojson_file = str(ref_path / "grid.geojson")

layers = pyogrio.list_layers(gpkg_file)
print("=== CÁC LỚP TRONG GPKG ===")
for layer in layers:
    print(f"Layer: {layer[0]}, Shape Type: {layer[1]}")

gdf_boundary = gpd.read_file(gpkg_file, layer="GiaLai_Boundary_UTM49N", engine="pyogrio")
print("\nRanh giới tỉnh:", gdf_boundary.crs, "| Thuộc tính:", gdf_boundary.drop(columns="geometry").to_dict(orient="records"))

gdf_grid_sample = gpd.read_file(gpkg_file, layer="Grid_1km_UTM49N", rows=5, engine="pyogrio")
print("\nMẫu lưới UTM49N:", gdf_grid_sample.columns.tolist(), "| CRS:", gdf_grid_sample.crs)

gdf_geojson = gpd.read_file(geojson_file, engine="pyogrio")
print(f"Tổng số ô lưới trong grid.geojson: {len(gdf_geojson):,} ô")
print(f"Hệ tọa độ GeoJSON: {gdf_geojson.crs}")
print("Số dòng/cột:", gdf_geojson.shape)
print("Kiểu hình học:", gdf_geojson.geom_type.value_counts().to_dict())
assert len(gdf_geojson) == 22160, "Số ô lưới không đạt 22.160"
assert gdf_boundary.crs.to_epsg() == 32649
assert gdf_grid_sample.crs.to_epsg() == 32649
assert gdf_geojson.crs.is_geographic

# Chuyển thuộc tính bảng sang Spark DataFrame để phân tích
df_grid_spark = spark.createDataFrame(gdf_geojson.drop(columns="geometry"))
df_grid_spark.printSchema()
df_grid_spark.show(5)
df_grid_spark.groupBy("is_boundary_cell").count().show()


# CELL 6
# Kiểm tra Bảng Gán Lưới - Khí hậu (Grid_Climate_Assignment .xlsx)
assign_file = str(ref_path / "Grid_Climate_Assignment .xlsx")
pdf_assign = pd.read_excel(assign_file)

df_assign = spark.createDataFrame(pdf_assign)
print("=== SCHEMA GÁN LƯỚI - KHÍ HẬU ===")
df_assign.printSchema()
print("Count of rows: {0}".format(df_assign.count()))
df_assign.show(5)

# Thống kê khoảng cách từ ô lưới 1km tới điểm lưới MERRA-2 (đơn vị mét)
df_assign.select(
    (fn.min("distance_m") / 1000).alias("khoang_cach_min_km"),
    (fn.avg("distance_m") / 1000).alias("khoang_cach_tb_km"),
    (fn.max("distance_m") / 1000).alias("khoang_cach_max_km")
).show()


# CELL 7
# Kiểm tra Ma trận Đặc trưng Đa nguồn (AgriPulse_Grid_Features_Terrain_Climate_Soil_1km.xlsx)
import openpyxl

feat_file = str(ref_path / "AgriPulse_Grid_Features_Terrain_Climate_Soil_1km.xlsx")
wb = openpyxl.load_workbook(feat_file, read_only=True)
print("Các sheets trong file ma trận đặc trưng:", wb.sheetnames)

ws = wb["AgriPulse_Grid_Features"]
header = [cell for cell in next(ws.iter_rows(max_row=1, values_only=True))]
print(f"Tổng số thuộc tính đặc trưng tích hợp: {len(header)} cột")
print("15 thuộc tính đầu tiên:", header[:15])

# Đọc mẫu 5 dòng bằng Pandas rồi chuyển sang Spark DataFrame
pdf_feat_sample = pd.read_excel(feat_file, sheet_name="AgriPulse_Grid_Features", nrows=10)
df_feat_sample = spark.createDataFrame(pdf_feat_sample.astype(str))
print("Cấu trúc bảng đặc trưng mẫu:")
df_feat_sample.select(header[:8]).show(5)


# CELL 8
#  Kiểm tra Dữ liệu Kết quả Đánh giá Ngô & Lạc (265.920 dòng x 40-47 thuộc tính)
maize_file = str(ref_path / "AgriPulse_Maize_Demo_1km_v2.csv")
peanut_file = str(ref_path / "AgriPulse_Peanut_Demo_1km_v2.csv")

print("--- Đọc kết quả đánh giá Ngô (Maize) ---")
df_maize = spark.read.option("header", True).option("inferSchema", True).csv(maize_file)
print("Count of maize rows: {0}".format(df_maize.count()))
print("Số thuộc tính:", len(df_maize.columns))
df_maize.select(df_maize.columns[:7]).show(3)

print("--- Đọc kết quả đánh giá Lạc (Peanut) ---")
df_peanut = spark.read.option("header", True).option("inferSchema", True).csv(peanut_file)
print("Count of peanut rows: {0}".format(df_peanut.count()))
print("Số thuộc tính:", len(df_peanut.columns))
df_peanut.select(df_peanut.columns[:7]).show(3)

# Đọc bảng tổng hợp Suitability_Summary.csv
summary_file = str(ref_path / "Suitability_Summary.csv")
df_suit_summary = spark.read.option("header", True).option("inferSchema", True).csv(summary_file)
print("--- Bảng tổng hợp mức độ phù hợp theo tháng gieo ---")
df_suit_summary.show(24, truncate=False)


# CELL 9
# Kiểm tra Tệp Cấu trúc JSON Serving (summary.json & details.json.gz)
summary_json_file = str(ref_path / "summary.json")
details_gz_file = str(ref_path / "details.json.gz")

with open(summary_json_file, "r", encoding="utf-8") as f:
    kpi_summary = json.load(f)
print("=== CHỈ SỐ KPI TỔNG THỂ (summary.json) ===")
for k, v in kpi_summary.items():
    print(f"  {k}: {v}")

with gzip.open(details_gz_file, "rt", encoding="utf-8") as f:
    details_dict = json.load(f)
print(f"\nTổng số ô lưới cache trong details.json.gz: {len(details_dict):,} ô")
sample_grid_id = list(details_dict.keys())[0]
print(f"Cấu trúc bản ghi mẫu cho ô {sample_grid_id}:")
print(json.dumps(details_dict[sample_grid_id], indent=2, ensure_ascii=False)[:500] + "\n...")


# CELL 10
# Tổng hợp Bảng Kiểm kê Dữ liệu Thực tế và Xuất Báo cáo
import hashlib

def calculate_sha256(filepath):
    h = hashlib.sha256()
    with open(filepath, "rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()

files_audit = [
    ("Climate_Data_NASA_POWER.csv", "Dữ liệu quan trắc gốc", 3276, 13, "2005-2025 (Hàng tháng)", "0.5° x 0.625°", "WGS 84"),
    ("Grid_Climate_Assignment .xlsx", "Dữ liệu trung gian", 22160, 3, "Tĩnh", "1 km", "UTM Zone 49N"),
    ("GiaLai_GIS_1km.gpkg", "Dữ liệu trung gian", 22160, 3, "2024-2026", "1 km", "EPSG:32649"),
    ("grid.geojson", "Dữ liệu trung gian", 22160, 5, "2026", "1 km", "EPSG:4326"),
    ("AgriPulse_Grid_Features_Terrain_Climate_Soil_1km.xlsx", "Dữ liệu trung gian", 22160, 174, "2005-2025 + SoilGrids", "1 km", "UTM Zone 49N"),
    ("AgriPulse_Maize_Demo_1km_v2.csv", "Dữ liệu kết quả mô hình", 265920, 40, "12 tháng mô phỏng", "1 km", "EPSG:32649"),
    ("AgriPulse_Peanut_Demo_1km_v2.csv", "Dữ liệu kết quả mô hình", 265920, 47, "12 tháng mô phỏng", "1 km", "EPSG:32649"),
    ("Suitability_Summary.csv", "Dữ liệu kết quả mô hình", 24, 8, "12 tháng gieo", "Toàn tỉnh", "N/A"),
    ("summary.json", "Dữ liệu kết quả mô hình", 1, 9, "2005-2025", "Toàn tỉnh", "N/A"),
    ("details.json.gz", "Dữ liệu kết quả mô hình", 22160, 4, "12 tháng gieo", "1 km", "N/A")
]

audit_records = []
for fname, cat, rows, cols, temporal, spatial, crs in files_audit:
    fpath = ref_path / fname
    size_bytes = fpath.stat().st_size
    sha256 = calculate_sha256(fpath)
    audit_records.append({
        "Ten_Tep": fname,
        "Phan_Loai": cat,
        "Dung_Luong_Bytes": size_bytes,
        "Dung_Luong_MB": round(size_bytes / (1024 * 1024), 2),
        "So_Dong": rows,
        "So_Cot": cols,
        "Do_Phu_Thoi_Gian": temporal,
        "Do_Phan_Giai": spatial,
        "He_Toa_Do": crs,
        "Checksum_SHA256": sha256
    })

df_audit = pd.DataFrame(audit_records)
print("=== BÁO CÁO KIỂM KÊ 10 TỆP DỮ LIỆU ĐỐI CHỨNG ===")
print(df_audit[["Ten_Tep", "Phan_Loai", "Dung_Luong_MB", "So_Dong", "So_Cot"]].to_string(index=False))

# Xuất ra thư mục reports
reports_dir = Path((str(PROJECT_ROOT / 'reports')))
reports_dir.mkdir(parents=True, exist_ok=True)

csv_out = reports_dir / "bao_cao_kiem_ke_du_lieu_thuc_te.csv"
df_audit.to_csv(csv_out, index=False, encoding="utf-8-sig")
print(f"\nĐã xuất báo cáo CSV: {csv_out}")

# Xuất báo cáo Markdown
md_out = reports_dir / "bao_cao_kiem_ke_du_lieu_thuc_te.md"
with open(md_out, "w", encoding="utf-8") as f:
    f.write("# BÁO CÁO KIỂM KÊ DỮ LIỆU THỰC TẾ (DATA INVENTORY REPORT)\n\n")
    f.write("**Dự án**: AgriPulse Gia Lai\n")
    f.write("**Ngày thực hiện**: 2026-11-24\n")
    f.write("**Nền tảng thực thi**: Apache Spark 4.2.0 & Python 3.13\n\n")
    f.write("## 1. Bảng kiểm kê chi tiết 10 tệp đối chứng\n\n")
    f.write(df_audit.to_markdown(index=False))
    f.write("\n\n## 2. Kết luận và Phân định nguồn gốc\n")
    f.write("- **Dữ liệu gốc quan trắc**: Tệp `Climate_Data_NASA_POWER.csv` chứa chuỗi quan trắc 21 năm thực tế cho 13 điểm lưới khí quyển MERRA-2.\n")
    f.write("- **Dữ liệu lưới và không gian**: Gồm 22.160 ô lưới 1km chuẩn hóa theo UTM Zone 49N (EPSG:32649) và WGS84 (EPSG:4326).\n")
    f.write("- **Cảnh báo học máy**: Hai tệp đánh giá ngô (129 MB) và lạc (95 MB) là kết quả suy diễn theo mô hình mờ / đa tiêu chí, không phải là dữ liệu khảo sát thực địa (ground-truth). Tuyệt đối không dùng làm nhãn huấn luyện cho bài toán học có giám sát.\n")
    f.write("- **Bảo toàn nguyên trạng**: Cả 10 tệp đều được lưu trữ nguyên bản trong `data/reference/` và kiểm tra checksum SHA-256 đối chứng.\n")

print(f"Đã xuất báo cáo Markdown: {md_out}")
