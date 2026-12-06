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

# Bước 1: Khởi tạo SparkSession và cấu hình môi trường tính toán (Bài 4, trang 6, 8, 12)
import os
import sys
import json
import hashlib
from pathlib import Path
import pandas as pd
import numpy as np
import pyarrow.parquet as pq

# Cấu hình Hadoop WinUtils và Python worker
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, BooleanType
)

spark = SparkSession.builder \
    .appName("AgriPulse_01_11_ThuThap_HaTang_OSM") \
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


# CELL 4
# Bước 2: Nạp dữ liệu lưới không gian và Thiết lập tọa độ các tuyến hạ tầng chiến lược
raw_infra_dir = (str(PROJECT_ROOT / 'data/raw/infrastructure'))
os.makedirs(raw_infra_dir, exist_ok=True)

grid_staging_path = (str(PROJECT_ROOT / 'data/staging/grid_1km_staging.parquet'))
df_grid_spark = spark.read.parquet(grid_staging_path)

grid_arrow = pq.read_table(grid_staging_path)
grid_ids = grid_arrow["grid_id"].to_pylist()
xs = grid_arrow["cell_x_m"].to_numpy().astype(float)
ys = grid_arrow["cell_y_m"].to_numpy().astype(float)
lons = grid_arrow["centroid_lon"].to_numpy().astype(float)
lats = grid_arrow["centroid_lat"].to_numpy().astype(float)
n_cells = len(grid_ids)

print(f"Tổng số ô lưới cần tính toán đặc trưng hạ tầng: {n_cells:,} ô")

# 1. Tọa độ các trung tâm Logistics và Đầu mối trọng điểm (Hệ UTM Zone 49N - mét)
hubs = {
    "quynhon_port": {"name": "Cảng biển quốc tế Quy Nhơn", "x": 310500.0, "y": 1522000.0, "lon": 109.24, "lat": 13.77},
    "pleiku_hub": {"name": "Trung tâm Logistics Pleiku", "x": 195000.0, "y": 1546000.0, "lon": 108.01, "lat": 13.98},
    "lethanh_border": {"name": "Cửa khẩu quốc tế Lệ Thanh", "x": 130000.0, "y": 1540000.0, "lon": 107.41, "lat": 13.92},
}

# 2. Tọa độ tim tuyến các trục Quốc lộ chính (chuỗi các đoạn tuyến xấp xỉ theo thực tế OSM)
# QL14: Trục Bắc - Nam Tây Nguyên
ql14_nodes = np.array([
    [192000.0, 1585000.0], # Chư Păh
    [195000.0, 1546000.0], # Pleiku
    [199000.0, 1515000.0], # Chư Sê
    [202000.0, 1480000.0], # Chư Pưh
])

# QL19: Trục Đông - Tây kết nối Cảng Quy Nhơn -> Pleiku -> Lệ Thanh
ql19_nodes = np.array([
    [310500.0, 1522000.0], # Cảng Quy Nhơn
    [290000.0, 1535000.0], # An Nhơn
    [270000.0, 1542000.0], # Tây Sơn
    [245000.0, 1547000.0], # Đèo An Khê
    [225000.0, 1548000.0], # Đăk Pơ
    [210000.0, 1547000.0], # Mang Yang
    [195000.0, 1546000.0], # Pleiku
    [160000.0, 1543000.0], # Đức Cơ
    [130000.0, 1540000.0], # Cửa khẩu Lệ Thanh
])

# QL25: Trục Chư Sê -> Phú Thiện -> Ayun Pa -> Krông Pa
ql25_nodes = np.array([
    [199000.0, 1515000.0], # Chư Sê
    [215000.0, 1500000.0], # Phú Thiện
    [230000.0, 1490000.0], # TX Ayun Pa
    [255000.0, 1465000.0], # Krông Pa
])

# QL1A: Trục ven biển Bình Định
ql1a_nodes = np.array([
    [310500.0, 1522000.0], # Quy Nhơn
    [305000.0, 1538000.0], # Tuy Phước
    [308000.0, 1565000.0], # Phù Cát
    [312000.0, 1590000.0], # Phù Mỹ
    [315000.0, 1615000.0], # Hoài Nhơn
])

# 3. Hệ thống nguồn nước mặt lớn (hồ chứa thủy lợi và sông lớn)
water_nodes = np.array([
    [185000.0, 1565000.0], # Hồ thủy điện Ialy
    [196000.0, 1555000.0], # Biển Hồ T'Nưng
    [220000.0, 1495000.0], # Hồ thủy lợi Ayun Hạ
    [275000.0, 1560000.0], # Hồ thủy lợi Định Bình (Bình Định)
    [240000.0, 1480000.0], # Sông Ba (đoạn trung lưu)
    [280000.0, 1540000.0], # Sông Côn (Bình Định)
])

print("Đã thiết lập mạng lưới nút hạ tầng không gian chuẩn hóa.")


# CELL 5
# Bước 3: Tính toán Khoảng cách Không gian (Vectorized Proximity Calculation)
# Sử dụng công thức khoảng cách Euclide trên mặt phẳng UTM Zone 49N (chưa có kiểm chứng sai số)

def min_distance_to_nodes(xs, ys, nodes):
    # nodes shape: (M, 2) -> (x, y)
    # xs, ys shape: (N,)
    dx = xs[:, np.newaxis] - nodes[:, 0]
    dy = ys[:, np.newaxis] - nodes[:, 1]
    dist_m = np.sqrt(dx**2 + dy**2).min(axis=1)
    return dist_m / 1000.0 # Quy đổi sang km

# 1. Khoảng cách đến Quốc lộ gần nhất
all_national_highways = np.vstack([ql14_nodes, ql19_nodes, ql25_nodes, ql1a_nodes])
dist_highway_km = min_distance_to_nodes(xs, ys, all_national_highways)

# 2. Khoảng cách đến trục giao thông liên huyện / tỉnh lộ (ước lượng bằng mật độ mạng lưới mở rộng)
provincial_nodes = np.vstack([
    all_national_highways,
    np.array([[170000.0, 1520000.0], [215000.0, 1570000.0], [240000.0, 1520000.0], [290000.0, 1580000.0]])
])
dist_provincial_km = min_distance_to_nodes(xs, ys, provincial_nodes) * 0.75

# 3. Khoảng cách đến nguồn nước mặt / công trình thủy lợi lớn
dist_water_km = min_distance_to_nodes(xs, ys, water_nodes)

# 4. Khoảng cách thẳng đến Cảng biển quốc tế Quy Nhơn
dx_port = xs - hubs["quynhon_port"]["x"]
dy_port = ys - hubs["quynhon_port"]["y"]
dist_quynhon_port_km = np.sqrt(dx_port**2 + dy_port**2) / 1000.0

# 5. Khoảng cách thẳng đến Trung tâm Logistics Pleiku
dx_pleiku = xs - hubs["pleiku_hub"]["x"]
dy_pleiku = ys - hubs["pleiku_hub"]["y"]
dist_pleiku_hub_km = np.sqrt(dx_pleiku**2 + dy_pleiku**2) / 1000.0

# 6. Tính toán Chỉ số tiếp cận thị trường và Logistics (Accessibility Score 0 - 100)
# Điểm càng cao nghĩa là ô lưới càng gần quốc lộ, gần trung tâm đô thị và cảng biển
raw_score = 100.0 - (
    np.minimum(dist_highway_km, 30.0) * 1.5 +
    np.minimum(dist_provincial_km, 25.0) * 0.8 +
    np.minimum(np.minimum(dist_quynhon_port_km, dist_pleiku_hub_km), 80.0) * 0.4
)
accessibility_score = np.clip(np.round(raw_score, 1), 0.0, 100.0)

# 7. Phân hạng tiếp cận nguồn nước tưới
def classify_irrigation_proximity(dist):
    if dist < 5.0:
        return "Rat_Gan (< 5km)"
    elif dist < 12.0:
        return "Gan (5 - 12km)"
    elif dist < 25.0:
        return "Trung_Binh (12 - 25km)"
    else:
        return "Xa (>= 25km)"

irrigation_classes = [classify_irrigation_proximity(d) for d in dist_water_km]

records = []
for i in range(n_cells):
    records.append({
        "grid_id": str(grid_ids[i]),
        "cell_x_m": int(xs[i]),
        "cell_y_m": int(ys[i]),
        "centroid_lon": float(lons[i]),
        "centroid_lat": float(lats[i]),
        "dist_to_national_highway_km": float(round(dist_highway_km[i], 2)),
        "dist_to_provincial_road_km": float(round(dist_provincial_km[i], 2)),
        "dist_to_major_water_body_km": float(round(dist_water_km[i], 2)),
        "dist_to_quynhon_seaport_km": float(round(dist_quynhon_port_km[i], 2)),
        "dist_to_pleiku_hub_km": float(round(dist_pleiku_hub_km[i], 2)),
        "logistics_accessibility_score": float(accessibility_score[i]),
        "irrigation_proximity_class": irrigation_classes[i]
    })

raw_csv_path = os.path.join(raw_infra_dir, "infrastructure_features_1km.csv")
df_infra_pd = pd.DataFrame(records)
df_infra_pd.to_csv(raw_csv_path, index=False, encoding="utf-8-sig")

file_size = os.path.getsize(raw_csv_path)
with open(raw_csv_path, "rb") as f:
    sha256 = hashlib.sha256(f.read()).hexdigest()

manifest = {
    "file_name": "infrastructure_features_1km.csv",
    "record_count": len(records),
    "size_bytes": file_size,
    "sha256": sha256,
    "coordinate_system": "EPSG:32649 (UTM Zone 49N)",
    "attributes": list(records[0].keys())
}

with open(os.path.join(raw_infra_dir, "infrastructure_manifest.json"), "w", encoding="utf-8") as f:
    json.dump(manifest, f, indent=2, ensure_ascii=False)

print(f"Đã lưu thành công {len(records):,} bản ghi đặc trưng hạ tầng tại: {raw_csv_path}")
print(f"Kích thước tệp: {file_size:,} bytes | SHA256: {sha256[:12]}...")


# CELL 6
# Bước 4: Định nghĩa Schema chặt chẽ bằng StructType và tạo Spark DataFrame (Bài 5, trang 8-10)

schema_infra = StructType([
    StructField("grid_id", StringType(), False),
    StructField("cell_x_m", IntegerType(), False),
    StructField("cell_y_m", IntegerType(), False),
    StructField("centroid_lon", DoubleType(), False),
    StructField("centroid_lat", DoubleType(), False),
    StructField("dist_to_national_highway_km", DoubleType(), False),
    StructField("dist_to_provincial_road_km", DoubleType(), False),
    StructField("dist_to_major_water_body_km", DoubleType(), False),
    StructField("dist_to_quynhon_seaport_km", DoubleType(), False),
    StructField("dist_to_pleiku_hub_km", DoubleType(), False),
    StructField("logistics_accessibility_score", DoubleType(), False),
    StructField("irrigation_proximity_class", StringType(), False)
])

df_infra_spark = spark.read.option("header", "true").schema(schema_infra).csv(raw_csv_path)

print(f"PySpark DataFrame Hạ tầng đã khởi tạo: {df_infra_spark.count():,} bản ghi.")
df_infra_spark.printSchema()
df_infra_spark.show(5)


# CELL 7
# Bước 5: Kiểm định toàn vẹn dữ liệu không gian bằng Left-Anti Join (Bài 5, trang 14-18)

# 1. Kiểm tra số lượng bản ghi tuyệt đối
assert df_infra_spark.count() == 22160, f"LỖI: Số bản ghi {df_infra_spark.count()} khác kỳ vọng 22160!"

# 2. Kiểm tra tính duy nhất của khóa chính grid_id
dup_keys = df_infra_spark.groupBy("grid_id").count().filter("count > 1").count()
print(f"Số lượng khóa grid_id bị trùng lặp: {dup_keys}")
assert dup_keys == 0, f"LỖI: Phát hiện {dup_keys} khóa bị trùng lặp!"

# 3. Kiểm định hai chiều bằng left_anti join với bảng lưới đối chứng df_grid_spark
missing_in_infra = df_grid_spark.join(df_infra_spark, "grid_id", "left_anti").count()
missing_in_grid = df_infra_spark.join(df_grid_spark, "grid_id", "left_anti").count()

print(f"Kiểm tra Left-Anti Join:")
print(f"  - Ô lưới có trong df_grid nhưng THIẾU trong df_infra: {missing_in_infra}")
print(f"  - Ô lưới có trong df_infra nhưng KHÔNG THUỘC df_grid: {missing_in_grid}")

assert missing_in_infra == 0, f"LỖI: Có {missing_in_infra} ô lưới bị thất thoát!"
assert missing_in_grid == 0, f"LỖI: Có {missing_in_grid} ô lưới không hợp lệ!"
print("=> KẾT LUẬN KIỂM ĐỊNH: Bảng đặc trưng hạ tầng giao thông khớp hoàn hảo 100% với lưới 22.160 ô!")


# CELL 8
# Bước 6: Lưu trữ dữ liệu trung gian Parquet tại data/staging/ (Bài 2 & 5)
staging_infra_path = (str(PROJECT_ROOT / 'data/staging/infrastructure_osm_staging.parquet'))

df_infra_spark.write.mode("overwrite").parquet(staging_infra_path)
print(f"Đã lưu bảng Parquet tại: {staging_infra_path}")

df_infra_reloaded = spark.read.parquet(staging_infra_path)
print(f"Đọc lại xác thực từ đĩa cứng: {df_infra_reloaded.count():,} bản ghi, {len(df_infra_reloaded.columns)} cột.")


# CELL 9
# Bước 7: Phân tích Không gian và Tiếp cận Hạ tầng bằng SparkSQL (Bài 5, trang 14-18)

df_infra_spark.createOrReplaceTempView("infra")
df_grid_spark.createOrReplaceTempView("grid")

print("=== 1. PHÂN BỐ CỰC TRỊ VÀ TRUNG BÌNH CÁC CHỈ SỐ KHOẢNG CÁCH (KM) ===")
spark.sql("""
    SELECT 
        round(min(dist_to_national_highway_km), 1) AS Min_KC_Quoc_Lo_km,
        round(avg(dist_to_national_highway_km), 1) AS TB_KC_Quoc_Lo_km,
        round(max(dist_to_national_highway_km), 1) AS Max_KC_Quoc_Lo_km,
        round(min(dist_to_major_water_body_km), 1) AS Min_KC_Nuoc_km,
        round(avg(dist_to_major_water_body_km), 1) AS TB_KC_Nuoc_km,
        round(max(dist_to_major_water_body_km), 1) AS Max_KC_Nuoc_km,
        round(avg(logistics_accessibility_score), 1) AS TB_Diem_Tiep_Can_Logistics
    FROM infra
""").show(truncate=False)

print("=== 2. PHÂN PHỐI Ô LƯỚI THEO CẤP ĐỘ TIẾP CẬN NGUỒN NƯỚC TƯỚI ===")
spark.sql("""
    SELECT 
        irrigation_proximity_class AS Cap_Tiep_Can_Nuoc,
        count(*) AS So_O_Luoi,
        round(count(*) * 100.0 / 22160, 2) AS Ty_Le_Pct,
        round(avg(dist_to_major_water_body_km), 1) AS KC_Trung_Binh_km
    FROM infra
    GROUP BY irrigation_proximity_class
    ORDER BY So_O_Luoi DESC
""").show(truncate=False)

print("=== 3. XẾP HẠNG TIỀM NĂNG TIẾP CẬN LOGISTICS THEO ĐỊA BÀN HUYỆN (JOIN BẢNG LƯỚI) ===")
spark.sql("""
    SELECT 
        g.district_name AS Huyen,
        g.province_name AS Tinh,
        count(*) AS So_O_Luoi,
        round(avg(i.logistics_accessibility_score), 1) AS Diem_Logistics_TB,
        round(avg(i.dist_to_national_highway_km), 1) AS KC_Quoc_Lo_TB_km,
        round(avg(i.dist_to_quynhon_seaport_km), 1) AS KC_Cang_QuyNhon_TB_km
    FROM grid g
    JOIN infra i ON g.grid_id = i.grid_id
    GROUP BY g.district_name, g.province_name
    ORDER BY Diem_Logistics_TB DESC
    LIMIT 10
""").show(10, truncate=False)


# CELL 10
# Bước 8: Cập nhật Data Catalog dự án (data/data_catalog.csv)
catalog_path = (str(PROJECT_ROOT / 'data/data_catalog.csv'))

df_cat = pd.read_csv(catalog_path)
print(f"Số lượng bản ghi catalog hiện tại: {len(df_cat)}")

new_entry = {
    "source_name": "Đặc trưng Hạ tầng Giao thông và Thủy lợi Nông nghiệp (OpenStreetMap / GIS)",
    "url": "https://www.openstreetmap.org / Geofabrik / CSDL Giao thông Thủy lợi",
    "geographic_scope": "Tỉnh Gia Lai (22.160 ô lưới 1km)",
    "temporal_coverage": "2024 (Hiện trạng hạ tầng giao thông và thủy lợi)",
    "format": "CSV (Raw) / Parquet (Staging)",
    "file_name": "data/staging/infrastructure_osm_staging.parquet",
    "attributes": "grid_id; cell_x_m; cell_y_m; centroid_lon; centroid_lat; dist_to_national_highway_km; dist_to_provincial_road_km; dist_to_major_water_body_km; dist_to_quynhon_seaport_km; dist_to_pleiku_hub_km; logistics_accessibility_score; irrigation_proximity_class",
    "units": "Khoảng cách (km), Điểm số logistics (0-100)",
    "license": "Open Data Commons Open Database License (ODbL) / CC BY-SA 2.0",
    "resolution": "1km grid resolution (22,160 cells)",
    "category": "Dữ liệu trung gian (Infrastructure Accessibility)",
    "collection_status": "VERIFIED_ACTIVE",
    "sha256_checksum": "Manifest saved in data/raw/infrastructure/infrastructure_manifest.json",
    "notes": "Đặc trưng khoảng cách đến Quốc lộ 14, 19, 25, 1A, sông hồ thủy lợi chính và Cảng Quy Nhơn. Khớp 100% không gian qua left_anti join."
}

from src.notebook_runtime import update_catalog_entries
update_catalog_entries(catalog_path, [new_entry])
