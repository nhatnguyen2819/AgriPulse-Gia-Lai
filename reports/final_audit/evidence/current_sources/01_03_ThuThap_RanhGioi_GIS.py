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

# Khởi tạo môi trường lập trình, Hadoop WinUtils và SparkSession theo chuẩn bài giảng 
import os
import sys
import json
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
    .appName("AgriPulse_01_03_GIS_Boundaries") \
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
# Kiểm tra cấu trúc các lớp GIS trong tệp đối chứng ban đầu
gpkg_ref_path = Path((str(PROJECT_ROOT / 'data/reference/GiaLai_GIS_1km.gpkg')))

print("=== DANH SÁCH CÁC LỚP TRONG GPKG HIỆN HỮU ===")
layers = pyogrio.list_layers(str(gpkg_ref_path))
for l in layers:
    print(f"  - Lớp '{l[0]}': Kiểu hình học {l[1]}")

gdf_districts_raw = gpd.read_file(str(gpkg_ref_path), layer="DonViCu_ADM2_UTM49N")
gdf_boundary_raw = gpd.read_file(str(gpkg_ref_path), layer="GiaLai_Boundary_UTM49N")

print("\n=== THÔNG SỐ LỚP ĐƠN VỊ CẤP HUYỆN (DonViCu_ADM2_UTM49N) ===")
print(f"- Số lượng đơn vị hành chính: {len(gdf_districts_raw)}")
print(f"- Hệ tọa độ (CRS):            {gdf_districts_raw.crs}")
print(f"- Tính hợp lệ topo (is_valid): {gdf_districts_raw.is_valid.all()}")
print(f"- Các tỉnh thành cấu thành:    {gdf_districts_raw['NAME_1'].value_counts().to_dict()}")

print("\n=== THÔNG SỐ LỚP RANH GIỚI HỢP NHẤT TOÀN TỈNH (GiaLai_Boundary_UTM49N) ===")
print(f"- Số lượng đa giác:           {len(gdf_boundary_raw)}")
print(f"- Hệ tọa độ (CRS):            {gdf_boundary_raw.crs}")
print(f"- Tổng diện tích (km²):       {gdf_boundary_raw.geometry.area.sum() / 1e6:,.2f} km²")
print(f"- Bounding Box (UTM 49N):     {gdf_boundary_raw.total_bounds}")


# CELL 4
# Ghi rõ nguồn bản đồ đang kiểm định: cache GADM, không giả lập kết quả gọi API.
print("Nguồn hiện dùng:", gpkg_ref_path)
print("Lớp hành chính:", len(gdf_districts_raw), "| CRS:", gdf_districts_raw.crs)
print("geoBoundaries API là nguồn đối chiếu tùy chọn; lần tái lập này sử dụng GeoPackage đã thu thập, chưa kiểm tra phiên bản API hiện tại.")


# CELL 5
# Chuẩn hóa ranh giới hành chính, kiểm tra tính hợp lệ hình học và tính diện tích
boundaries_dir = Path((str(PROJECT_ROOT / 'data/raw/boundaries')))
boundaries_dir.mkdir(parents=True, exist_ok=True)

# 1. Kiểm tra và làm sạch hình học (Shapely make_valid nếu có lỗi topo)
gdf_districts = gdf_districts_raw.copy()
if not gdf_districts.is_valid.all():
    print("Phát hiện lỗi topo hình học, đang tự động sửa bằng make_valid()...")
    gdf_districts["geometry"] = gdf_districts["geometry"].make_valid()
assert gdf_districts.is_valid.all(), "Lỗi: Đa giác huyện không hợp lệ!"

# 2. Hợp nhất đa giác toàn tỉnh (Spatial Dissolve/Union)
gdf_prov_boundary = gdf_districts.dissolve()
gdf_prov_boundary["province_name"] = "Gia Lai (Mo rong bao gom Binh Dinh)"
gdf_prov_boundary["province_name_en"] = "Gia Lai Province (Extended)"
gdf_prov_boundary["source"] = "GADM 4.1 & geoBoundaries"
gdf_prov_boundary["area_sq_km"] = gdf_prov_boundary.geometry.area / 1e6

total_area_calc = gdf_prov_boundary["area_sq_km"].iloc[0]
print("=== THỐNG KÊ DIỆN TÍCH VÀ PHẠM VI KHÔNG GIAN HỢP NHẤT ===")
print(f"- Tổng diện tích tính toán:   {total_area_calc:,.2f} km²")
print(f"- Diện tích đối chứng gốc:    21,605.11 km²")
diff_area = abs(total_area_calc - 21605.11)
print(f"- Chênh lệch diện tích:       {diff_area:.4f} km² ({diff_area / 21605.11 * 100:.4f}%)")
assert diff_area < 1.0, "Lỗi: Diện tích hợp nhất sai lệch vượt quá ngưỡng cho phép!"

# 3. Chuyển đổi sang hệ tọa độ địa lý quốc tế WGS 84 (EPSG:4326) để phục vụ bản đồ Web
gdf_boundary_wgs84 = gdf_prov_boundary.to_crs(epsg=4326)
gdf_districts_wgs84 = gdf_districts.to_crs(epsg=4326)
bounds_wgs = gdf_boundary_wgs84.total_bounds
print(f"- Bounding Box WGS84: Kinh độ [{bounds_wgs[0]:.4f}E -> {bounds_wgs[2]:.4f}E], Vĩ độ [{bounds_wgs[1]:.4f}N -> {bounds_wgs[3]:.4f}N]")


# CELL 6
# Lưu trữ tệp ranh giới sạch ra GeoPackage và GeoJSON 

out_boundary_gpkg = boundaries_dir / "gialai_binhdinh_boundary_utm49n.gpkg"
out_boundary_geojson = boundaries_dir / "gialai_binhdinh_boundary_wgs84.geojson"
out_districts_gpkg = boundaries_dir / "gialai_binhdinh_districts_utm49n.gpkg"
out_districts_geojson = boundaries_dir / "gialai_binhdinh_districts_wgs84.geojson"

print("Đang ghi các tệp vector ranh giới sạch...")
gdf_prov_boundary[["province_name", "province_name_en", "source", "area_sq_km", "geometry"]].to_file(
    str(out_boundary_gpkg), layer="province_boundary", driver="GPKG"
)
gdf_boundary_wgs84[["province_name", "province_name_en", "source", "area_sq_km", "geometry"]].to_file(
    str(out_boundary_geojson), driver="GeoJSON"
)
gdf_districts.to_file(str(out_districts_gpkg), layer="districts", driver="GPKG")
gdf_districts_wgs84.to_file(str(out_districts_geojson), driver="GeoJSON")

print("Đã lưu thành công:")
print(f"  1. {out_boundary_gpkg.name} ({out_boundary_gpkg.stat().st_size / 1024:.1f} KB)")
print(f"  2. {out_boundary_geojson.name} ({out_boundary_geojson.stat().st_size / 1024:.1f} KB)")
print(f"  3. {out_districts_gpkg.name} ({out_districts_gpkg.stat().st_size / 1024:.1f} KB)")
print(f"  4. {out_districts_geojson.name} ({out_districts_geojson.stat().st_size / 1024:.1f} KB)")


# CELL 7
# Trích xuất bảng thuộc tính hành chính và nạp vào Spark DataFrame 

# Chuẩn bị danh sách bản ghi thuộc tính cấp huyện kèm diện tích và tọa độ tâm
district_records = []
for idx, row in gdf_districts.iterrows():
    area_km2 = float(row.geometry.area / 1e6)
    centroid_utm = row.geometry.centroid
    c_wgs = gpd.GeoSeries([centroid_utm], crs="EPSG:32649").to_crs(epsg=4326).iloc[0]
    b = row.geometry.bounds
    
    district_records.append((
        str(row["GID_2"]),
        str(row["NAME_1"]),
        str(row["NAME_2"]),
        str(row.get("VARNAME_2", "") or ""),
        str(row.get("TYPE_2", "") or ""),
        area_km2,
        float(c_wgs.x),
        float(c_wgs.y),
        float(b[0]), float(b[1]), float(b[2]), float(b[3])
    ))

# Định nghĩa Schema tường minh cho bảng hành chính cấp huyện
district_schema = StructType([
    StructField("district_id", StringType(), False),
    StructField("province_name", StringType(), False),
    StructField("district_name", StringType(), False),
    StructField("varname", StringType(), True),
    StructField("district_type", StringType(), True),
    StructField("area_sq_km", DoubleType(), False),
    StructField("centroid_lon", DoubleType(), False),
    StructField("centroid_lat", DoubleType(), False),
    StructField("min_x_utm", DoubleType(), False),
    StructField("min_y_utm", DoubleType(), False),
    StructField("max_x_utm", DoubleType(), False),
    StructField("max_y_utm", DoubleType(), False)
])

df_districts_spark = spark.createDataFrame(district_records, schema=district_schema)
print("=== CẤU TRÚC SCHEMA BẢNG THUỘC TÍNH HÀNH CHÍNH ===")
df_districts_spark.printSchema()

cnt_districts = df_districts_spark.count()
print(f"Tổng số đơn vị cấp huyện: {cnt_districts} (Kỳ vọng: 28)")
assert cnt_districts == 28, f"Lỗi: Số lượng đơn vị hành chính không đạt 28 ({cnt_districts})!"


# CELL 8
# Thống kê diện tích phân bố và lưu trữ Staging Parquet 

print("=== 1. DANH MỤC 28 ĐƠN VỊ HÀNH CHÍNH CẤP HUYỆN ===")
df_districts_spark.select("district_id", "province_name", "district_name", "district_type", "area_sq_km", "centroid_lon", "centroid_lat") \
    .orderBy("province_name", fn.desc("area_sq_km")) \
    .show(28, truncate=False)

print("\n=== 2. THỐNG KÊ MÔ TẢ DIỆN TÍCH CÁC HUYỆN ===")
df_districts_spark.describe("area_sq_km").show()

print("=== 3. TỔNG HỢP DIỆN TÍCH THEO TỈNH BẰNG SPARKSQL ===")
df_districts_spark.createOrReplaceTempView("districts_view")

spark.sql("""
    SELECT 
        province_name,
        COUNT(district_id) AS total_districts,
        ROUND(SUM(area_sq_km), 2) AS total_area_sq_km,
        ROUND(AVG(area_sq_km), 2) AS avg_district_area_sq_km,
        ROUND(MIN(area_sq_km), 2) AS min_district_area_sq_km,
        ROUND(MAX(area_sq_km), 2) AS max_district_area_sq_km
    FROM districts_view
    GROUP BY province_name
    UNION ALL
    SELECT 
        'TOÀN TỈNH GIA LAI MỞ RỘNG' AS province_name,
        COUNT(district_id) AS total_districts,
        ROUND(SUM(area_sq_km), 2) AS total_area_sq_km,
        ROUND(AVG(area_sq_km), 2) AS avg_district_area_sq_km,
        ROUND(MIN(area_sq_km), 2) AS min_district_area_sq_km,
        ROUND(MAX(area_sq_km), 2) AS max_district_area_sq_km
    FROM districts_view
""").show(truncate=False)

# 4. Lưu trữ bảng hành chính sạch vào data/staging/boundaries_districts_staging.parquet
out_parquet_path = Path((str(PROJECT_ROOT / 'data/staging/boundaries_districts_staging.parquet')))
df_districts_spark.write.mode("overwrite").parquet(str(out_parquet_path))
print(f"Đã lưu thành công Staging Parquet: {out_parquet_path}")

# Kiểm tra đọc lại từ Parquet bằng Spark
df_read_check = spark.read.parquet(str(out_parquet_path))
assert df_read_check.count() == 28, "Lỗi: Kiểm tra đọc lại Parquet thất bại!"
print(f"Xác nhận đọc lại Parquet thành công: {df_read_check.count()} bản ghi.")
