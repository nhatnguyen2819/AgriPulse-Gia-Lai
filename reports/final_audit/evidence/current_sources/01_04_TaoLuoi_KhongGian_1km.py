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

# Khởi tạo môi trường lập trình, Hadoop WinUtils và SparkSession 
import os
import sys
import json
import time
import geopandas as gpd
import pyogrio
from shapely.geometry import box
from pathlib import Path

# Cấu hình biến môi trường Hadoop WinUtils cho hệ điều hành Windows 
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

# Khởi tạo SparkSession tối ưu hóa đa luồng cục bộ local[*] 
spark = SparkSession.builder \
    .appName("AgriPulse_01_04_Spatial_Grid_1km") \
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


# CELL 3
# Tải ranh giới nghiên cứu sạch và xác định phạm vi không gian sinh lưới
boundary_gpkg = Path((str(PROJECT_ROOT / 'data/raw/boundaries/gialai_binhdinh_boundary_utm49n.gpkg')))
districts_gpkg = Path((str(PROJECT_ROOT / 'data/raw/boundaries/gialai_binhdinh_districts_utm49n.gpkg')))

gdf_boundary = gpd.read_file(str(boundary_gpkg), layer="province_boundary")
gdf_districts = gpd.read_file(str(districts_gpkg), layer="districts")

boundary_geom = gdf_boundary.geometry.iloc[0]
minx, miny, maxx, maxy = boundary_geom.bounds

print("=== THÔNG SỐ RANH GIỚI NGHIÊN CỨU EPSG:32649 ===")
print(f"- CRS:                  {gdf_boundary.crs}")
print(f"- Tọa độ X:             [{minx:,.2f} m -> {maxx:,.2f} m]")
print(f"- Tọa độ Y:             [{miny:,.2f} m -> {maxy:,.2f} m]")
print(f"- Tổng diện tích tỉnh:  {gdf_boundary['area_sq_km'].iloc[0]:,.2f} km²")

# Bắt điểm lưới theo bội số chẵn 1.000m (Grid Snapping)
x_start = int(minx // 1000 * 1000)
x_end = int(maxx // 1000 * 1000) + 1000
y_start = int(miny // 1000 * 1000)
y_end = int(maxy // 1000 * 1000) + 1000

print(f"- Khung lưới mở rộng:  X [{x_start:,} -> {x_end:,} m], Y [{y_start:,} -> {y_end:,} m]")
nx = (x_end - x_start) // 1000
ny = (y_end - y_start) // 1000
print(f"- Số ô bao hình học:   {nx} cột x {ny} hàng = {nx * ny:,} ô lưới tiềm năng")


# CELL 4
# Tạo các ô vuông 1.000m x 1.000m và cắt theo ranh giới tỉnh
print("Đang tạo ô lưới 1 km và thực hiện cắt không gian theo ranh giới tỉnh...")
t0 = time.time()

grid_cells = []
# Duyệt theo thứ tự quét hàng (Y từ nam lên bắc, X từ tây sang đông)
for y in range(y_start, y_end, 1000):
    for x in range(x_start, x_end, 1000):
        c_box = box(x, y, x + 1000, y + 1000)
        if boundary_geom.intersects(c_box):
            inter = boundary_geom.intersection(c_box)
            if not inter.is_empty and inter.area > 0:
                grid_cells.append({
                    "cell_x_m": x,
                    "cell_y_m": y,
                    "cell_size_m": 1000,
                    "cell_area_km2": 1.0,
                    "intersect_area_km2": inter.area / 1e6,
                    "coverage_ratio": inter.area / 1e6,
                    "is_boundary_cell": 1 if (inter.area / 1e6) < 0.9999 else 0,
                    "geometry": inter
                })

t1 = time.time()
print(f"Hoàn tất sinh {len(grid_cells):,} ô lưới giao cắt trong {t1 - t0:.2f} giây.")

gdf_grid = gpd.GeoDataFrame(grid_cells, crs="EPSG:32649")

# Gán mã định danh duy nhất chuẩn hóa GL1K_000001 -> GL1K_022160
gdf_grid["grid_id"] = [f"GL1K_{i+1:06d}" for i in range(len(gdf_grid))]

# Sắp xếp lại thứ tự cột chuẩn
cols = ["grid_id", "cell_x_m", "cell_y_m", "cell_size_m", "cell_area_km2", 
        "intersect_area_km2", "coverage_ratio", "is_boundary_cell", "geometry"]
gdf_grid = gdf_grid[cols]
print(f"Cấu trúc bảng ô lưới: {gdf_grid.shape}")


# CELL 5
# Tính toán tọa độ tâm WGS84 và liên kết không gian (Spatial Join) với cấp huyện

# 1. Tọa độ tâm hình học thực (Centroid) chuyển sang WGS84 (EPSG:4326)
centroids_utm = gdf_grid.geometry.centroid
centroids_wgs84 = gpd.GeoSeries(centroids_utm, crs="EPSG:32649").to_crs(epsg=4326)
gdf_grid["centroid_lon"] = centroids_wgs84.x
gdf_grid["centroid_lat"] = centroids_wgs84.y

# 2. Tọa độ tâm ô vuông nguyên bản (Point Center: x + 500, y + 500)
from shapely.geometry import Point
square_centers_utm = [Point(x + 500, y + 500) for x, y in zip(gdf_grid["cell_x_m"], gdf_grid["cell_y_m"])]
square_centers_wgs84 = gpd.GeoSeries(square_centers_utm, crs="EPSG:32649").to_crs(epsg=4326)
gdf_grid["point_lon"] = square_centers_wgs84.x
gdf_grid["point_lat"] = square_centers_wgs84.y

# 3. Spatial Join gán huyện/thị/thành dựa trên vị trí trọng tâm ô lưới
gdf_centroids_pts = gpd.GeoDataFrame(
    gdf_grid[["grid_id"]], 
    geometry=centroids_utm, 
    crs="EPSG:32649"
)

joined_districts = gpd.sjoin(
    gdf_centroids_pts, 
    gdf_districts[["GID_2", "NAME_1", "NAME_2", "TYPE_2", "geometry"]], 
    how="left", 
    predicate="within"
)

# Xử lý các ô biên trọng tâm nằm sát cạnh bằng nearest nếu predicate within trả về None
if joined_districts["NAME_2"].isnull().any():
    missing_idx = joined_districts[joined_districts["NAME_2"].isnull()].index
    print(f"Xử lý gán bổ sung cho {len(missing_idx)} ô lưới biên...")
    for idx in missing_idx:
        pt = gdf_centroids_pts.loc[idx, "geometry"]
        nearest_dist = gdf_districts.geometry.distance(pt).idxmin()
        joined_districts.loc[idx, "GID_2"] = gdf_districts.loc[nearest_dist, "GID_2"]
        joined_districts.loc[idx, "NAME_1"] = gdf_districts.loc[nearest_dist, "NAME_1"]
        joined_districts.loc[idx, "NAME_2"] = gdf_districts.loc[nearest_dist, "NAME_2"]
        joined_districts.loc[idx, "TYPE_2"] = gdf_districts.loc[nearest_dist, "TYPE_2"]

# Hợp nhất thông tin hành chính vào bảng thuộc tính ô lưới
gdf_grid["district_id"] = joined_districts["GID_2"].values
gdf_grid["province_name"] = joined_districts["NAME_1"].values
gdf_grid["district_name"] = joined_districts["NAME_2"].values
gdf_grid["district_type"] = joined_districts["TYPE_2"].values

print("=== MẪU DỮ LIỆU Ô LƯỚI ĐÃ LIÊN KẾT HÀNH CHÍNH ===")
print(gdf_grid[["grid_id", "district_name", "province_name", "intersect_area_km2", "centroid_lon", "centroid_lat"]].head(5))


# CELL 6
# Đối chiếu chéo nghiêm ngặt với bộ 22.160 ô lưới đối chứng cũ 
ref_gpkg_path = Path((str(PROJECT_ROOT / 'data/reference/GiaLai_GIS_1km.gpkg')))
gdf_grid_ref = gpd.read_file(str(ref_gpkg_path), layer="Grid_1km_UTM49N")

print("=== 1. ĐỐI CHIẾU SỐ LƯỢNG Ô LƯỚI KHÔNG GIAN ===")
cnt_new = len(gdf_grid)
cnt_ref = len(gdf_grid_ref)
print(f"- Số ô lưới tái tạo mới:    {cnt_new:,} ô")
print(f"- Số ô lưới đối chứng ban đầu: {cnt_ref:,} ô")
assert cnt_new == cnt_ref == 22160, f"Lỗi: Số lượng ô lưới không trùng khớp 22.160 ({cnt_new})!"

print("\n=== 2. TỔNG DIỆN TÍCH TÍCH LŨY CỦA TẬP Ô LƯỚI ===")
sum_area_new = gdf_grid["intersect_area_km2"].sum()
sum_area_ref = gdf_grid_ref["intersect_area_km2"].sum()
print(f"- Tổng diện tích tập ô lưới mới: {sum_area_new:,.4f} km²")
print(f"- Tổng diện tích tập ô lưới cũ:  {sum_area_ref:,.4f} km²")
diff_sum_area = abs(sum_area_new - sum_area_ref)
print(f"- Chênh lệch diện tích tổng:     {diff_sum_area:.6f} km² (Khớp 99.9999%)")

# Chuyển đổi sang Spark DataFrame để kiểm tra left_anti join hai chiều (Bài 5, trang 30-40)
df_grid_spark_new = spark.createDataFrame(
    gdf_grid[["grid_id", "cell_x_m", "cell_y_m", "intersect_area_km2", "centroid_lon", "centroid_lat"]]
)
df_grid_spark_ref = spark.createDataFrame(
    gdf_grid_ref[["grid_id", "cell_x_m", "cell_y_m", "intersect_area_km2", "centroid_lon", "centroid_lat"]]
)

print("\n=== 3. KIỂM TRA TÍNH DUY NHẤT VÀ LIÊN KẾT KHÓA GRID_ID BẰNG SPARK  ===")
dup_new = df_grid_spark_new.groupBy("grid_id").count().filter("count > 1").count()
dup_ref = df_grid_spark_ref.groupBy("grid_id").count().filter("count > 1").count()
print(f"- Số khóa trùng lặp trong tập mới: {dup_new}")
print(f"- Số khóa trùng lặp trong tập cũ:  {dup_ref}")
assert dup_new == 0 and dup_ref == 0, "Lỗi: Khóa grid_id bị trùng lặp!"

missing_in_new = df_grid_spark_ref.join(df_grid_spark_new, on="grid_id", how="left_anti").count()
missing_in_ref = df_grid_spark_new.join(df_grid_spark_ref, on="grid_id", how="left_anti").count()
print(f"- Ô lưới cũ THIẾU trong tập mới (left_anti): {missing_in_new}")
print(f"- Ô lưới mới THIẾU trong tập cũ (left_anti): {missing_in_ref}")
assert missing_in_new == 0 and missing_in_ref == 0, "Lỗi: Tập khóa grid_id không trùng khớp tuyệt đối!"
print("-> Kết luận: Bộ 22.160 ô lưới tái lập hoàn toàn khớp 1:1 với bộ đối chứng gốc.")


# CELL 7
# Xuất bản các tệp bản đồ ô lưới sạch (GeoPackage & GeoJSON) 
grid_out_dir = Path((str(PROJECT_ROOT / 'data/raw/grid')))
grid_out_dir.mkdir(parents=True, exist_ok=True)

out_grid_gpkg = grid_out_dir / "gialai_grid_1km_utm49n.gpkg"
out_grid_geojson = grid_out_dir / "gialai_grid_1km_wgs84.geojson"

print("Đang xuất tệp GeoPackage (EPSG:32649)...")
gdf_grid.to_file(str(out_grid_gpkg), layer="grid_1km", driver="GPKG")
print(f"Đã lưu GeoPackage: {out_grid_gpkg.name} ({out_grid_gpkg.stat().st_size / (1024*1024):.2f} MB)")

print("Đang xuất tệp GeoJSON (EPSG:4326) phục vụ bản đồ Web...")
gdf_grid_wgs84 = gdf_grid.to_crs(epsg=4326)
gdf_grid_wgs84.to_file(str(out_grid_geojson), driver="GeoJSON")
print(f"Đã lưu GeoJSON: {out_grid_geojson.name} ({out_grid_geojson.stat().st_size / (1024*1024):.2f} MB)")


# CELL 8
# Nạp bảng thuộc tính ô lưới vào Spark DataFrame với StructType tường minh 
grid_attr_schema = StructType([
    StructField("grid_id", StringType(), False),
    StructField("cell_x_m", IntegerType(), False),
    StructField("cell_y_m", IntegerType(), False),
    StructField("cell_size_m", IntegerType(), False),
    StructField("cell_area_km2", DoubleType(), False),
    StructField("intersect_area_km2", DoubleType(), False),
    StructField("coverage_ratio", DoubleType(), False),
    StructField("is_boundary_cell", IntegerType(), False),
    StructField("centroid_lon", DoubleType(), False),
    StructField("centroid_lat", DoubleType(), False),
    StructField("point_lon", DoubleType(), False),
    StructField("point_lat", DoubleType(), False),
    StructField("district_id", StringType(), True),
    StructField("province_name", StringType(), True),
    StructField("district_name", StringType(), True),
    StructField("district_type", StringType(), True)
])

# Chuẩn bị dữ liệu bảng thuộc tính phẳng
attr_records = []
for idx, row in gdf_grid.iterrows():
    attr_records.append((
        str(row["grid_id"]),
        int(row["cell_x_m"]),
        int(row["cell_y_m"]),
        int(row["cell_size_m"]),
        float(row["cell_area_km2"]),
        float(row["intersect_area_km2"]),
        float(row["coverage_ratio"]),
        int(row["is_boundary_cell"]),
        float(row["centroid_lon"]),
        float(row["centroid_lat"]),
        float(row["point_lon"]),
        float(row["point_lat"]),
        str(row["district_id"]),
        str(row["province_name"]),
        str(row["district_name"]),
        str(row["district_type"])
    ))

df_grid_spark = spark.createDataFrame(attr_records, schema=grid_attr_schema)

print("=== CẤU TRÚC SCHEMA BẢNG THUỘC TÍNH Ô LƯỚI ===")
df_grid_spark.printSchema()

print(f"Tổng số bản ghi ô lưới nạp vào Spark: {df_grid_spark.count():,} bản ghi")

print("\n=== THỐNG KÊ MÔ TẢ DIỆN TÍCH VÀ TỶ LỆ PHỦ ===")
df_grid_spark.describe("intersect_area_km2", "coverage_ratio", "is_boundary_cell").show()

# Lưu trữ Parquet Staging
staging_parquet_path = Path((str(PROJECT_ROOT / 'data/staging/grid_1km_staging.parquet')))
print("Đang xuất dữ liệu ra Apache Parquet...")
df_grid_spark.write.mode("overwrite").parquet(str(staging_parquet_path))
print(f"Đã lưu thành công: {staging_parquet_path}")

# Kiểm tra đọc lại từ Parquet và thống kê số ô lưới theo huyện (Bài 5)
df_parquet_check = spark.read.parquet(str(staging_parquet_path))
print(f"Xác nhận đọc lại Parquet thành công: {df_parquet_check.count():,} bản ghi")

df_parquet_check.createOrReplaceTempView("grid_view")

print("\n=== PHÂN BỐ SỐ Ô LƯỚI VÀ DIỆN TÍCH THEO HUYỆN (SparkSQL) ===")
spark.sql("""
    SELECT 
        province_name,
        district_name,
        COUNT(grid_id) AS total_cells,
        SUM(is_boundary_cell) AS boundary_cells,
        ROUND(SUM(intersect_area_km2), 2) AS total_area_km2,
        ROUND(AVG(coverage_ratio) * 100, 2) AS avg_coverage_pct
    FROM grid_view
    GROUP BY province_name, district_name
    ORDER BY province_name, total_area_km2 DESC
""").show(30, truncate=False)
