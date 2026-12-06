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

# 1. Khởi tạo SparkSession và nạp toàn bộ các tập dữ liệu Staging từ HDFS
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
    .appName("AgriPulse_GiaLai_03_04_TichHop_MaTran_DacTrung_1km") \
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
df_soil_clean = spark.read.parquet((str(PROJECT_ROOT / 'data/staging/soilgrids_1km_clean.parquet')))
df_climate_raw = spark.read.parquet(f"{hdfs_base}/climate_nasa_power_staging.parquet")
df_climate_assign = spark.read.parquet(f"{hdfs_base}/grid_climate_assignment_staging.parquet")
df_gaez = spark.read.parquet(f"{hdfs_base}/gaez_1km_staging.parquet")
df_infra = spark.read.parquet(f"{hdfs_base}/infrastructure_osm_staging.parquet")

print("ĐÃ NẠP TOÀN BỘ CÁC TẬP DỮ LIỆU ĐA NGUỒN TỪ HDFS STAGING:")
print(f"1. df_grid           : {df_grid.count():,} ô lưới không gian")
print(f"2. df_terrain        : {df_terrain.count():,} bản ghi địa hình DEM")
print(f"3. df_soil_clean     : {df_soil_clean.count():,} bản ghi thổ nhưỡng đã làm sạch")
print(f"4. df_climate_raw    : {df_climate_raw.count():,} bản ghi khí hậu tháng NASA POWER")
print(f"5. df_climate_assign : {df_climate_assign.count():,} bản ghi gán ô lưới khí tượng")
print(f"6. df_gaez           : {df_gaez.count():,} bản ghi phân hạng thích nghi FAO GAEZ")
print(f"7. df_infra          : {df_infra.count():,} bản ghi khoảng cách hạ tầng giao thông OSM")
print("=" * 80)


# CELL 4
# 2. Tổng hợp chuẩn khí hậu nhiều năm và gán vào từng ô lưới (Bài 5, Trang 12-22)
print("=" * 80)
print("1. TỔNG HỢP CHUẨN KHÍ HẬU 20 NĂM (2005-2025) THEO TỪNG Ô LƯỚI KHÍ TƯỢNG (BÀI 5, TRANG 12-22)")
print("=" * 80)

df_precip_years = (df_climate_raw.withColumn("precip_month_total_mm", fn.col("PRECTOTCORR") * fn.dayofmonth(fn.last_day(fn.make_date(fn.col("year"), fn.col("month"), fn.lit(1))))).groupBy("climate_cell_id", "year").agg(fn.sum("precip_month_total_mm").alias("precip_year_mm"), fn.countDistinct("month").alias("months_available")))
assert df_precip_years.filter(fn.col("months_available") != 12).count() == 0
df_precip_normals = df_precip_years.groupBy("climate_cell_id").agg(fn.round(fn.avg("precip_year_mm"), 1).alias("climate_precip_annual_mm"))

df_climate_normals = df_climate_raw.groupBy("climate_cell_id") \
    .agg(
        fn.round(fn.avg("T2M"), 2).alias("climate_temp_annual_mean_c"),
        fn.round(fn.avg("T2M_MAX"), 2).alias("climate_temp_max_c"),
        fn.round(fn.avg("T2M_MIN"), 2).alias("climate_temp_min_c"),
        fn.round(fn.avg("RH2M"), 1).alias("climate_rh_mean_pct"),
        fn.round(fn.avg("ALLSKY_SFC_SW_DWN"), 2).alias("climate_solar_rad_mj_m2_day"),
        fn.round(fn.avg("WS10M"), 2).alias("climate_wind_speed_ms")
    )

print("BẢNG CHUẨN KHÍ HẬU 20 NĂM CỦA 13 VÙNG KHÍ TƯỢNG ĐẠI DIỆN TỈNH GIA LAI:")
df_climate_normals = df_climate_normals.join(df_precip_normals, "climate_cell_id")
df_climate_normals.show(13, truncate=False)

# Nối với bảng ánh xạ ô lưới để gán chỉ số khí hậu cho 22.160 ô lưới 1km
df_climate_grid = df_climate_assign.join(df_climate_normals, "climate_cell_id") \
                                   .select(
                                       "grid_id", "climate_cell_id", fn.round(fn.col("distance_m") / 1000.0, 2).alias("climate_source_distance_km"),
                                       "climate_precip_annual_mm", "climate_temp_annual_mean_c",
                                       "climate_temp_max_c", "climate_temp_min_c",
                                       "climate_rh_mean_pct", "climate_solar_rad_mj_m2_day",
                                       "climate_wind_speed_ms"
                                   )

print(f"Đã gán thành công chỉ số khí hậu chuẩn cho {df_climate_grid.count():,} ô lưới 1km.")


# CELL 6
# 3. Đăng ký bảng ảo TempViews và thực thi SparkSQL tích hợp (Bài 5, Trang 20-35)
print("=" * 80)
print("2. ĐĂNG KÝ TEMPORARY VIEWS VÀ TRUY VẤN TÍCH HỢP ĐA NGUỒN SPARKSQL (BÀI 5, TRANG 20-35)")
print("=" * 80)

df_grid.createOrReplaceTempView("v_grid")
df_terrain.createOrReplaceTempView("v_terrain")
df_soil_clean.createOrReplaceTempView("v_soil")
df_climate_grid.createOrReplaceTempView("v_climate")
df_gaez.createOrReplaceTempView("v_gaez")
df_infra.createOrReplaceTempView("v_infra")

sql_integrate = '''
SELECT 
    -- 1. Khóa định danh & Không gian hành chính
    g.grid_id,
    g.district_id,
    g.district_name,
    g.province_name,
    g.district_type,
    ROUND(g.centroid_lon, 5) AS centroid_lon,
    ROUND(g.centroid_lat, 5) AS centroid_lat,
    g.is_boundary_cell,
    
    -- 2. Địa hình & Độ dốc (SRTM / NASADEM)
    ROUND(COALESCE(t.elevation_mean_m, 450.0), 1) AS elevation_m,
    t.elevation_mean_m AS elevation_m_raw,
    (t.elevation_mean_m IS NULL OR t.slope_mean_deg IS NULL) AS is_elev_imputed,
    ROUND(COALESCE(t.slope_mean_deg, 7.0), 2) AS slope_deg,
    t.slope_class_maize_tcvn,
    t.slope_class_peanut_tcvn,
    
    -- 3. Thổ nhưỡng Lý hóa tầng mặt 0-15cm (SoilGrids 250m)
    s.phh2o_0_15cm_pH AS soil_ph_raw,
    ROUND(COALESCE(s.phh2o_0_15cm_pH_clean, 5.8), 2) AS soil_ph_clean,
    (s.phh2o_0_15cm_pH IS NULL) AS is_soil_imputed,
    COALESCE(s.phh2o_0_15cm_pH != s.phh2o_0_15cm_pH_clean, FALSE) AS is_ph_winsorized,
    ROUND(s.sand_0_15cm_pct, 1) AS soil_sand_pct,
    ROUND(s.clay_0_15cm_pct, 1) AS soil_clay_pct,
    ROUND(s.silt_0_15cm_pct, 1) AS soil_silt_pct,
    ROUND(COALESCE(s.soc_0_15cm_g_kg_clean, 24.0), 1) AS soil_soc_g_kg,
    ROUND(s.cec_0_15cm_cmolc_kg, 1) AS soil_cec_cmolc_kg,
    ROUND(s.bdod_0_15cm_g_cm3, 2) AS soil_bulk_density_g_cm3,
    s.usda_texture_0_15cm AS soil_texture_class,
    s.maize_soil_suitability,
    s.peanut_soil_suitability,
    
    -- 4. Khí hậu chuẩn 20 năm (NASA POWER MERRA-2)
    c.climate_cell_id,
    c.climate_source_distance_km,
    c.climate_precip_annual_mm,
    c.climate_temp_annual_mean_c,
    c.climate_temp_max_c,
    c.climate_temp_min_c,
    c.climate_rh_mean_pct,
    c.climate_solar_rad_mj_m2_day,
    c.climate_wind_speed_ms,
    
    -- 5. Tiềm năng năng suất & Phân hạng FAO (GAEZ v4)
    ROUND(gz.mze_yield_rainfed_kgha, 1) AS maize_potential_yield_kgha,
    gz.mze_fao_class_rainfed AS maize_fao_suitability,
    ROUND(gz.peanut_yield_rainfed_kgha, 1) AS peanut_potential_yield_kgha,
    gz.peanut_fao_class_rainfed AS peanut_fao_suitability,
    
    -- 6. Hạ tầng giao thông & Tiếp cận thị trường (OpenStreetMap)
    ROUND(i.dist_to_national_highway_km, 2) AS dist_national_highway_km,
    ROUND(i.dist_to_provincial_road_km, 2) AS dist_provincial_road_km,
    ROUND(i.dist_to_pleiku_hub_km, 2) AS dist_pleiku_hub_km,
    ROUND(i.dist_to_quynhon_seaport_km, 2) AS dist_quynhon_seaport_km,
    i.logistics_accessibility_score,
    i.irrigation_proximity_class,
    ((CASE WHEN t.elevation_mean_m IS NOT NULL THEN 1.0 ELSE 0.0 END) +
     (CASE WHEN t.slope_mean_deg IS NOT NULL THEN 1.0 ELSE 0.0 END) +
     (CASE WHEN s.phh2o_0_15cm_pH IS NOT NULL THEN 1.0 ELSE 0.0 END) +
     (CASE WHEN c.climate_temp_annual_mean_c IS NOT NULL THEN 1.0 ELSE 0.0 END)) / 4.0 AS data_reliability_score

FROM v_grid g
JOIN v_terrain t ON g.grid_id = t.grid_id
JOIN v_soil s ON g.grid_id = s.grid_id
JOIN v_climate c ON g.grid_id = c.grid_id
JOIN v_gaez gz ON g.grid_id = gz.grid_id
JOIN v_infra i ON g.grid_id = i.grid_id
'''

df_feature_matrix = spark.sql(sql_integrate).withColumn("data_reliability_score", fn.col("data_reliability_score").cast("double"))
df_feature_matrix.cache()
assert df_feature_matrix.count() == df_grid.count()
assert df_feature_matrix.select("grid_id").distinct().count() == df_grid.count()
assert len(df_feature_matrix.columns) == len(set(df_feature_matrix.columns))

print("KẾT QUẢ TRUY VẤN SPARKSQL TÍCH HỢP MA TRẬN ĐẶC TRƯNG:")
print(f"Tổng số bản ghi : {df_feature_matrix.count():,} ô lưới")
print(f"Tổng số đặc trưng: {len(df_feature_matrix.columns)} cột")
print("-" * 80)
df_feature_matrix.select("grid_id", "district_name", "elevation_m", "slope_deg", "soil_ph_clean", "maize_potential_yield_kgha").show(5, truncate=False)


# CELL 8
# 4. Kiểm tra tính toàn vẹn và chất lượng ma trận (Bài 6, Trang 37-44)
print("=" * 80)
print("3. KIỂM ĐỊNH CHẤT LƯỢNG VÀ TÍNH TOÀN VẸN CỦA MA TRẬN ĐẶC TRƯNG - BÀI 6 (TRANG 37-44)")
print("=" * 80)

# 1. Kiểm tra tính duy nhất của grid_id
total_cells = df_feature_matrix.count()
distinct_cells = df_feature_matrix.select("grid_id").distinct().count()
print(f"1. Kiểm tra tính duy nhất  : {distinct_cells:,} / {total_cells:,} ô lưới (Khóa chính hợp lệ 100%)")

# 2. Kiểm tra tỷ lệ khuyết thiếu (Missing rate) trên toàn bộ các cột chính
core_cols = [
    "elevation_m", "slope_deg", "soil_ph_clean", "soil_sand_pct", "soil_clay_pct", 
    "climate_precip_annual_mm", "climate_temp_annual_mean_c", 
    "maize_potential_yield_kgha", "peanut_potential_yield_kgha",
    "dist_national_highway_km", "dist_pleiku_hub_km"
]

missing_check = df_feature_matrix.agg(*[
    fn.round((1 - (fn.count(c) / fn.count("*"))) * 100.0, 3).alias(c + "_miss_pct")
    for c in core_cols
])
print("\n2. TỶ LỆ KHUYẾT THIẾU TRÊN CÁC CỘT ĐẶC TRƯNG CỐT LÕI (YÊU CẦU: 0.000%):")
missing_check.show(vertical=True, truncate=False)

# 3. Thống kê mô tả tổng hợp ma trận đặc trưng
print("3. THỐNG KÊ MÔ TẢ TỔNG QUAN MA TRẬN ĐẶC TRƯNG (describe):")
df_feature_matrix.select("elevation_m", "slope_deg", "soil_ph_clean", "climate_precip_annual_mm", "maize_potential_yield_kgha").describe().show()


# CELL 10
# 5. Xuất bản Ma trận đặc trưng Gold Layer vào HDFS và Local Parquet
print("=" * 80)
print("4. XUẤT BẢN MA TRẬN ĐẶC TRƯNG HỢP NHẤT VÀO HDFS PROCESSED VÀ LOCAL PARQUET")
print("=" * 80)

local_output_path = (str(PROJECT_ROOT / 'data/processed/agripulse_feature_matrix_1km.parquet'))
hdfs_output_path = ("hdfs://localhost:9000/agripulse/processed/agripulse_feature_matrix_1km.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))

print(f"Đang ghi Ma trận đặc trưng cục bộ tại: {local_output_path}...")
df_feature_matrix.write.mode("overwrite").parquet(local_output_path)
# Keep the next HDFS consumer consistent with the newly generated local Gold table.
df_feature_matrix.write.mode("overwrite").parquet(hdfs_output_path)
print("=> Ghi tệp Parquet cục bộ hoàn tất!")

df_verify = spark.read.parquet(local_output_path)
print(f"Xác nhận tệp Parquet: {df_verify.count():,} ô lưới, {len(df_verify.columns)} cột.")
print(f"Kích thước tệp Parquet nén Snappy: Đạt chuẩn Big Data định dạng cột.")
print("=" * 80)


# CELL 12
# 6. Trích xuất và phân tích đặc trưng tại 5 tiểu vùng nông nghiệp đại diện
print("=" * 80)
print("5. TRÍCH XUẤT VÀ HIỂN THỊ MẪU MA TRẬN ĐẶC TRƯNG TẠI 5 TIỂU VÙNG ĐẠI DIỆN")
print("=" * 80)

sample_districts = ["Thành phố Pleiku", "KBang", "Chư Sê", "Phù Cát", "Tây Sơn"]

df_samples = df_feature_matrix.filter(fn.col("district_name").isin(sample_districts)) \
                              .groupBy("district_name") \
                              .agg(
                                  fn.first("grid_id").alias("sample_grid_id"),
                                  fn.round(fn.avg("elevation_m"), 1).alias("avg_elevation_m"),
                                  fn.round(fn.avg("slope_deg"), 1).alias("avg_slope_deg"),
                                  fn.round(fn.avg("soil_ph_clean"), 2).alias("avg_ph"),
                                  fn.round(fn.avg("climate_precip_annual_mm"), 0).alias("annual_precip_mm"),
                                  fn.round(fn.avg("maize_potential_yield_kgha"), 0).alias("maize_yield_kgha"),
                                  fn.round(fn.avg("peanut_potential_yield_kgha"), 0).alias("peanut_yield_kgha"),
                                  fn.round(fn.avg("dist_national_highway_km"), 1).alias("dist_highway_km")
                              ) \
                              .orderBy(fn.col("avg_elevation_m").desc())

print("BẢNG ĐẶC TRƯNG ĐA NGUỒN TẠI 5 TIỂU VÙNG NÔNG NGHIỆP ĐẠI DIỆN:")
df_samples.show(truncate=False)

spark.stop()
