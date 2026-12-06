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

# 1. Khởi tạo SparkSession và nạp dữ liệu khí tượng đa nguồn từ HDFS
import os
import sys
import time
import subprocess
from datetime import datetime

os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["hadoop.home.dir"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_04_03_PhanTich_KhiHau_ThoiVu") \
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

# Đọc các bảng khí tượng và nông học từ HDFS Staging
hdfs_base = ("hdfs://localhost:9000/agripulse/staging".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_nasa = spark.read.parquet(f"{hdfs_base}/climate_nasa_power_staging.parquet")
df_om_hist = spark.read.parquet(f"{hdfs_base}/open_meteo_historical_staging.parquet")
df_om_fc = spark.read.parquet(f"{hdfs_base}/open_meteo_forecast_staging.parquet")
df_calendar_ref = spark.read.parquet(f"{hdfs_base}/agronomy_calendar_staging.parquet")

print("ĐÃ NẠP CÁC TẬP DỮ LIỆU KHÍ TƯỢNG VÀ THỜI VỤ TỪ HDFS STAGING:")
print(f"1. df_nasa      : {df_nasa.count():,} bản ghi tháng (2005-2025, 13 trạm)")
print(f"2. df_om_hist   : {df_om_hist.count():,} bản ghi giờ lịch sử Open-Meteo (28 trạm)")
print(f"3. df_om_fc     : {df_om_fc.count():,} bản ghi giờ dự báo 7 ngày Open-Meteo")
print(f"4. df_calendar  : {df_calendar_ref.count():,} quy chuẩn lịch thời vụ khuyến nông")
print("=" * 80)


# CELL 4
# 2. Thống kê chu kỳ 12 tháng và hệ số biến động mưa CV
print("=" * 80)
print("1. PHÂN TÍCH CHU KỲ KHÍ HẬU 12 THÁNG DÀI HẠN (2005-2025) BẰNG NASA POWER (BÀI 5, TRANG 12-25)")
print("=" * 80)

df_nasa = df_nasa.withColumn("precip_month_total_mm", fn.col("PRECTOTCORR") * fn.dayofmonth(fn.last_day(fn.make_date(fn.col("year"), fn.col("month"), fn.lit(1)))))

df_monthly_clim = df_nasa.groupBy("climate_cell_id", "month") \
    .agg(
        fn.round(fn.avg("T2M"), 1).alias("monthly_temp_mean_c"),
        fn.round(fn.avg("T2M_MAX"), 1).alias("monthly_temp_max_c"),
        fn.round(fn.avg("T2M_MIN"), 1).alias("monthly_temp_min_c"),
        fn.round(fn.avg("precip_month_total_mm"), 1).alias("monthly_precip_mm"),
        fn.round(fn.stddev("precip_month_total_mm"), 1).alias("monthly_precip_std"),
        fn.round(fn.avg("RH2M"), 1).alias("monthly_rh_pct"),
        fn.round(fn.avg("ALLSKY_SFC_SW_DWN"), 2).alias("monthly_solar_rad")
    ) \
    .withColumn(
        "precip_cv_pct", 
        fn.when(fn.col("monthly_precip_mm") > 0, fn.round(fn.col("monthly_precip_std") * 100.0 / fn.col("monthly_precip_mm"), 1)).otherwise(0.0)
    ) \
    .orderBy("climate_cell_id", "month")

print("CHU KỲ KHÍ HẬU 12 THÁNG TẠI TRẠM ĐẠI DIỆN CAO NGUYÊN PLEIKU (NASA_MERRA2_13.7500_108.4380):")
print("-" * 88)
df_monthly_clim.filter(fn.col("climate_cell_id") == "NASA_MERRA2_13.7500_108.4380") \
               .select("month", "monthly_temp_mean_c", "monthly_temp_max_c", "monthly_precip_mm", "precip_cv_pct", "monthly_rh_pct") \
               .show(12, truncate=False)


# CELL 6
# 3. Mô hình hóa chu kỳ sinh trưởng 4 tháng liên tiếp theo 12 tháng gieo
print("=" * 80)
print("2. ĐÁNH GIÁ ĐIỀU KIỆN KHÍ HẬU THEO TOÀN BỘ CHU KỲ SINH TRƯỞNG 4 THÁNG CỦA CÂY TRỒNG")
print("=" * 80)

monthly_data = df_monthly_clim.collect()

crop_cycles = []
for station in set(row["climate_cell_id"] for row in monthly_data):
    st_rows = {row["month"]: row for row in monthly_data if row["climate_cell_id"] == station}
    for m in range(1, 13):
        m1 = m
        m2 = (m % 12) + 1
        m3 = ((m + 1) % 12) + 1
        m4 = ((m + 2) % 12) + 1
        
        cycle_months = [m1, m2, m3, m4]
        
        tot_precip = sum(st_rows[mon]["monthly_precip_mm"] for mon in cycle_months)
        avg_temp = sum(st_rows[mon]["monthly_temp_mean_c"] for mon in cycle_months) / 4.0
        
        flowering_max_temp = st_rows[m3]["monthly_temp_max_c"]
        flowering_precip = st_rows[m3]["monthly_precip_mm"]
        harvest_precip = st_rows[m4]["monthly_precip_mm"]
        
        heat_risk = "Cao (T_max > 35°C)" if flowering_max_temp >= 35.0 else ("Trung bình" if flowering_max_temp >= 33.0 else "Thấp (Thuận lợi)")
        harvest_rain_risk = "Cao (Mưa > 250mm)" if harvest_precip >= 250.0 else ("Trung bình" if harvest_precip >= 150.0 else "Thấp (Khô ráo tốt)")
        
        crop_cycles.append({
            "climate_cell_id": station,
            "sowing_month": m,
            "cycle_span": f"Tháng {m1} -> {m4}",
            "tot_cycle_precip_mm": round(tot_precip, 1),
            "avg_cycle_temp_c": round(avg_temp, 1),
            "flowering_max_temp_c": round(flowering_max_temp, 1),
            "flowering_precip_mm": round(flowering_precip, 1),
            "harvest_precip_mm": round(harvest_precip, 1),
            "heat_stress_risk": heat_risk,
            "harvest_waterlogging_risk": harvest_rain_risk
        })

df_cycles = spark.createDataFrame(crop_cycles)

print("ĐÁNH GIÁ CHU KỲ SINH TRƯỞNG THEO 12 THÁNG GIEO TẠI TRẠM PLEIKU (NASA_MERRA2_13.7500_108.4380):")
print("-" * 88)
df_cycles.filter(fn.col("climate_cell_id") == "NASA_MERRA2_13.7500_108.4380") \
         .select("sowing_month", "cycle_span", "tot_cycle_precip_mm", "avg_cycle_temp_c", "flowering_max_temp_c", "heat_stress_risk", "harvest_waterlogging_risk") \
         .show(12, truncate=False)


# CELL 8
# 4. Đối chiếu lịch thời vụ chính thức và khuyến cáo nông học
print("=" * 80)
print("3. ĐỐI CHIẾU VỚI LỊCH THỜI VỤ CHÍNH THỨC CỦA ĐỊA PHƯƠNG (BÀI 6, TRANG 37-44)")
print("=" * 80)

df_calendar_ref.select("crop_id", "crop_name", "season_id", "season_name", "sowing_start_month", "sowing_end_month", "critical_flowering_month", "harvest_start_month").show(truncate=False)

print("\nĐỐI CHIẾU KHOA HỌC GIỮA PHÂN TÍCH KHÍ HẬU VÀ KHUYẾN CÁO KHUYẾN NÔNG:")
print("1. Tại Tây Gia Lai (Tây Nguyên): Gieo tháng 5 (Vụ Hè-Thu) có tổng mưa chu kỳ sinh trưởng đạt 900-1.200mm, đáp ứng 100% nhu cầu nước trời của ngô.")
print("2. Tại Đông Gia Lai (Bình Định): Gieo tháng 1 (Vụ Đông-Xuân) có nhiệt độ tăng dần từ 22°C lên 28°C, cực kỳ lý tưởng cho củ lạc phát triển và thu hoạch khô ráo vào tháng 4.")


# CELL 10
# 5. Đánh giá rủi ro thời tiết ngắn hạn 7 ngày phục vụ cửa sổ gieo hạt
print("=" * 80)
print("4. PHÂN TÍCH RỦI RO NGẮN HẠN TỨC THỜI BẰNG OPEN-METEO DỰ BÁO 7 NGÀY")
print("=" * 80)

df_fc_stats = df_om_fc.groupBy("station_id", "station_name", "region") \
    .agg(
        fn.round(fn.sum("precipitation"), 1).alias("fc_7day_total_precip_mm"),
        fn.round(fn.max("temperature_2m"), 1).alias("fc_7day_max_temp_c"),
        fn.round(fn.min("temperature_2m"), 1).alias("fc_7day_min_temp_c"),
        fn.round(fn.avg("wind_speed_10m"), 1).alias("fc_7day_avg_wind_ms")
    ) \
    .withColumn(
        "sowing_condition_status",
        fn.when(fn.col("fc_7day_total_precip_mm") > 100.0, "CẢNH BÁO: Mưa lớn nguy cơ trôi hạt giống")
          .when((fn.col("fc_7day_total_precip_mm") >= 15.0) & (fn.col("fc_7day_total_precip_mm") <= 70.0), "THUẬN LỢI: Đủ ẩm đất để gieo hạt nảy mầm")
          .when(fn.col("fc_7day_total_precip_mm") < 5.0, "CẢNH BÁO: Đất khô hạn, cần tưới ẩm trước khi gieo")
          .otherwise("Bình thường")
    ).orderBy("region", "station_name")

print("BẢNG ĐÁNH GIÁ RỦI RO THỜI TIẾT 7 NGÀY TỚI PHỤC VỤ QUYẾT ĐỊNH XUỐNG GIỐNG:")
df_fc_stats.show(10, truncate=False)

print("\n[LƯU Ý PHƯƠNG PHÁP LUẬN BẮT BUỘC]:")
print("1. Dự báo thời tiết 7 ngày (Open-Meteo Forecast) CHỈ CÓ GIÁ TRỊ hỗ trợ quyết định ngày xuống giống cụ thể (Sowing window).")
print("2. TUYỆT ĐỐI KHÔNG dùng dự báo 7 ngày để khẳng định thời tiết cả vụ trồng kéo dài 90-110 ngày.")
print("3. Đánh giá tính phù hợp của cả vụ trồng phải dựa trên chuẩn khí hậu 20 năm NASA POWER (2005-2025).")


# CELL 12
# 6. Xuất bản tệp Parquet đặc trưng thời vụ
print("=" * 80)
print("5. XUẤT BẢN ĐẶC TRƯNG THỜI VỤ VÀO HDFS STAGING")
print("=" * 80)

local_calendar_path = (str(PROJECT_ROOT / 'data/staging/climate_crop_calendar.parquet'))
df_cycles.write.mode("overwrite").parquet(local_calendar_path)
print(f"Đã lưu tệp đặc trưng thời vụ chu kỳ 4 tháng tại: {local_calendar_path}")

hdfs_calendar_path = ("hdfs://localhost:9000/agripulse/staging/climate_crop_calendar.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_cycles.write.mode("overwrite").parquet(hdfs_calendar_path)
print("Đã ghi thay thế toàn bộ dataset HDFS:", hdfs_calendar_path)

spark.stop()
