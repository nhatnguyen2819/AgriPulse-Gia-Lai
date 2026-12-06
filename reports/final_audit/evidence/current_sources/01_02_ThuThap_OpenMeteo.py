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
import hashlib
from pathlib import Path

# Cấu hình biến môi trường Hadoop WinUtils cho hệ điều hành Windows 
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ["PATH"]

# Thiết lập trình thông dịch Python đồng nhất cho cả Spark Driver và Worker
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)
import pyspark.sql.functions as fn

# Khởi tạo SparkSession tối ưu hóa đa luồng cục bộ local[*] 
spark = SparkSession.builder \
    .appName("AgriPulse_01_02_OpenMeteo_Ingestion") \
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
print(f"Python Driver Exec:   {sys.executable}")


# CELL 3
#  Danh mục 28 điểm lưới đại diện các tiểu vùng sinh thái nông nghiệp
stations = [
    # --- KHU VỰC TỈNH GIA LAI (TÂY NGUYÊN) ---
    {"station_id": "OM_GL_01_Pleiku", "name": "TP. Pleiku", "region": "Gia Lai - Cao nguyen Pleiku", "lat": 13.98, "lon": 108.00},
    {"station_id": "OM_GL_02_AnKhe", "name": "TX. An Khe", "region": "Gia Lai - Thung lung An Khe", "lat": 13.95, "lon": 108.65},
    {"station_id": "OM_GL_03_AyunPa", "name": "TX. Ayun Pa", "region": "Gia Lai - Ha luu song Ba", "lat": 13.53, "lon": 108.45},
    {"station_id": "OM_GL_04_ChuSe", "name": "H. Chu Se", "region": "Gia Lai - Cao nguyen Bazan Nam", "lat": 13.65, "lon": 108.13},
    {"station_id": "OM_GL_05_ChuProng", "name": "H. Chu Prong", "region": "Gia Lai - Ban bien dia Tay Nam", "lat": 13.55, "lon": 107.85},
    {"station_id": "OM_GL_06_ChuPuh", "name": "H. Chu Puh", "region": "Gia Lai - Vung giap Dak Lak", "lat": 13.38, "lon": 108.20},
    {"station_id": "OM_GL_07_DakDoa", "name": "H. Dak Doa", "region": "Gia Lai - Binh nguyen Bazan", "lat": 14.05, "lon": 108.15},
    {"station_id": "OM_GL_08_DakPo", "name": "H. Dak Po", "region": "Gia Lai - Suon dong Truong Son", "lat": 14.00, "lon": 108.52},
    {"station_id": "OM_GL_09_DucCo", "name": "H. Duc Co", "region": "Gia Lai - Bien gioi Tay", "lat": 13.82, "lon": 107.55},
    {"station_id": "OM_GL_10_IaGrai", "name": "H. Ia Grai", "region": "Gia Lai - Luu vuc song Se San", "lat": 14.02, "lon": 107.78},
    {"station_id": "OM_GL_11_IaPa", "name": "H. Ia Pa", "region": "Gia Lai - Canh dong Ayun Ha", "lat": 13.58, "lon": 108.62},
    {"station_id": "OM_GL_12_KBang", "name": "H. KBang", "region": "Gia Lai - Vung nui cao phia Bac", "lat": 14.30, "lon": 108.60},
    {"station_id": "OM_GL_13_KongChro", "name": "H. Kong Chro", "region": "Gia Lai - Doi nui thap Dong Nam", "lat": 13.78, "lon": 108.75},
    {"station_id": "OM_GL_14_KrongPa", "name": "H. Krong Pa", "region": "Gia Lai - Vung kho han Dong Nam", "lat": 13.20, "lon": 108.65},
    {"station_id": "OM_GL_15_MangYang", "name": "H. Mang Yang", "region": "Gia Lai - Deo Mang Yang", "lat": 14.00, "lon": 108.30},
    {"station_id": "OM_GL_16_PhuThien", "name": "H. Phu Thien", "region": "Gia Lai - Vua lua Ayun Ha", "lat": 13.50, "lon": 108.30},
    {"station_id": "OM_GL_17_ChuPah", "name": "H. Chu Pah", "region": "Gia Lai - Nui Chu Dang Ya", "lat": 14.20, "lon": 107.95},
    {"station_id": "OM_GL_18_IaO", "name": "X. Ia O", "region": "Gia Lai - Bien gioi Campuchia", "lat": 14.15, "lon": 107.45},
    {"station_id": "OM_GL_19_KonPne", "name": "X. Kon Pne", "region": "Gia Lai - Rung dac dung nui cao", "lat": 14.60, "lon": 108.50},
    {"station_id": "OM_GL_20_IaHleo_Border", "name": "Ranh gioi Nam", "region": "Gia Lai - Chuyen tiep Dak Lak", "lat": 13.15, "lon": 108.25},

    # --- KHU VỰC TỈNH BÌNH ĐỊNH (DUYÊN HẢI MIỀN TRUNG) ---
    {"station_id": "OM_BD_21_QuyNhon", "name": "TP. Quy Nhon", "region": "Binh Dinh - Duyen hai Quy Nhon", "lat": 13.77, "lon": 109.22},
    {"station_id": "OM_BD_22_AnNhon", "name": "TX. An Nhon", "region": "Binh Dinh - Ha luu song Kon", "lat": 13.88, "lon": 109.11},
    {"station_id": "OM_BD_23_HoaiNhon", "name": "TX. Hoai Nhon", "region": "Binh Dinh - Dong bang phia Bac", "lat": 14.52, "lon": 109.02},
    {"station_id": "OM_BD_24_TaySon", "name": "H. Tay Son", "region": "Binh Dinh - Chuyen tiep deo An Khe", "lat": 13.92, "lon": 108.90},
    {"station_id": "OM_BD_25_VanCanh", "name": "H. Van Canh", "region": "Binh Dinh - Doi nui giap Gia Lai", "lat": 13.62, "lon": 109.00},
    {"station_id": "OM_BD_26_VinhThanh", "name": "H. Vinh Thanh", "region": "Binh Dinh - Thuong luu ho Dinh Binh", "lat": 14.25, "lon": 108.85},
    {"station_id": "OM_BD_27_PhuCat", "name": "H. Phu Cat", "region": "Binh Dinh - Dong bang ven bien", "lat": 14.00, "lon": 109.05},
    {"station_id": "OM_BD_28_AnLao", "name": "H. An Lao", "region": "Binh Dinh - Nui cao phia Bac", "lat": 14.62, "lon": 108.88}
]

df_stations_spark = spark.createDataFrame([
    (s["station_id"], s["name"], s["region"], float(s["lat"]), float(s["lon"]))
    for s in stations
], ["station_id", "station_name", "region", "latitude", "longitude"])

print(f"Tổng số điểm lưới khí tượng đại diện: {df_stations_spark.count()} điểm")
df_stations_spark.show(28, truncate=False)


# CELL 4
# Kiểm tra phản hồi API đã thu thập; không tải lại dữ liệu khi cache có sẵn.
import requests
hourly_vars = ["temperature_2m", "relative_humidity_2m", "precipitation", "rain", "shortwave_radiation", "wind_speed_10m", "et0_fao_evapotranspiration", "soil_temperature_0_to_7cm"]
for kind in ("forecast", "historical"):
    files = sorted((PROJECT_ROOT / "data/raw/open_meteo" / kind).glob("*.json"))
    if not files:
        raise FileNotFoundError(f"Thiếu nguồn đã thu thập: {kind}; chạy collector trước")
    with open(files[0], encoding="utf-8") as stream:
        sample = json.load(stream)
    assert "time" in sample["hourly"]
    assert all(key in sample["hourly"] for key in hourly_vars)
    print(kind, files[0].name, "số giờ:", len(sample["hourly"]["time"]), "đơn vị:", sample.get("hourly_units"))
print("Đã kiểm tra cấu trúc phản hồi lưu trữ; không xác nhận kết nối API trực tiếp trong lần chạy cache.")


# CELL 5
# Kiểm tra tệp dữ liệu thô đã tải, nhật ký SHA-256 và kiểm định tọa độ nguồn Open-Meteo
hist_dir = Path((str(PROJECT_ROOT / 'data/raw/open_meteo/historical')))
fc_dir = Path((str(PROJECT_ROOT / 'data/raw/open_meteo/forecast')))
log_path = Path((str(PROJECT_ROOT / 'data/raw/open_meteo/retrieval_log.json')))

print("=== KIỂM KÊ THƯ MỤC DỮ LIỆU THÔ OPEN-METEO ===")
hist_files = list(hist_dir.glob("historical_*.json"))
fc_files = list(fc_dir.glob("forecast_*.json"))
print(f"- Số tệp Lịch sử (Archive 2023-2024): {len(hist_files)} / 28 tệp")
print(f"- Số tệp Dự báo (Forecast 7 ngày):      {len(fc_files)} / 28 tệp")

# Kiểm định tọa độ nguồn trả về, mô hình, độ phân giải và múi giờ từ các phản hồi JSON
returned_coords = set()
for hf in hist_files:
    with open(hf, "r", encoding="utf-8") as f:
        d = json.load(f)
    r_lat = round(float(d.get("latitude", 0.0)), 3)
    r_lon = round(float(d.get("longitude", 0.0)), 3)
    tz = d.get("timezone")
    utc_off = d.get("utc_offset_seconds")
    returned_coords.add((r_lat, r_lon))

print("\n=== KIỂM ĐỊNH TỌA ĐỘ NGUỒN VÀ KHÔNG TRÙNG LẶP Ô LƯỚI KHÍ TƯỢNG ===")
print(f"- Tổng số tọa độ yêu cầu truy vấn:     {len(hist_files)} tọa độ")
print(f"- Tổng số tọa độ ô lưới nguồn trả về: {len(returned_coords)} tọa độ duy nhất")
print(f"- Múi giờ phản hồi từ API:            {tz} (UTC offset: {utc_off}s = +7h)")
print(f"- Mô hình lịch sử:                     ERA5-Land reanalysis (~0.1° / ~9-11 km)")
print(f"- Mô hình dự báo:                      ECMWF IFS / GFS seamless (~0.1°)")
assert len(returned_coords) == len(hist_files) == 28, "Cảnh báo: Có tọa độ bị trùng ô lưới mô hình!"
print("-> Kết luận: Toàn bộ 28 điểm khí tượng thuộc về 28 ô lưới mô hình độc lập, không bị trùng lặp ô lưới.")


# CELL 6
# Phân tích cú pháp JSON và nạp vào Spark DataFrame với StructType tường minh 

# Định nghĩa Schema tường minh cho tập dữ liệu thời tiết theo giờ (Hourly Time Series)
hourly_schema = StructType([
    StructField("station_id", StringType(), False),
    StructField("station_name", StringType(), False),
    StructField("region", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
    StructField("elevation", DoubleType(), True),
    StructField("time_iso", StringType(), False),
    StructField("temperature_2m", DoubleType(), True),
    StructField("relative_humidity_2m", DoubleType(), True),
    StructField("precipitation", DoubleType(), True),
    StructField("rain", DoubleType(), True),
    StructField("shortwave_radiation", DoubleType(), True),
    StructField("wind_speed_10m", DoubleType(), True),
    StructField("et0_fao_evapotranspiration", DoubleType(), True),
    StructField("soil_temperature_0_to_7cm", DoubleType(), True),
])

def parse_openmeteo_json(file_path, st_info):
    with open(file_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    elevation = float(data.get("elevation", 0.0))
    hourly = data.get("hourly", {})
    times = hourly.get("time", [])
    
    t2m = hourly.get("temperature_2m", [])
    rh = hourly.get("relative_humidity_2m", [])
    precip = hourly.get("precipitation", [])
    rain = hourly.get("rain", [])
    sw = hourly.get("shortwave_radiation", [])
    ws = hourly.get("wind_speed_10m", [])
    et0 = hourly.get("et0_fao_evapotranspiration", [])
    soil_t = hourly.get("soil_temperature_0_to_7cm", [])
    
    rows = []
    n = len(times)
    for i in range(n):
        rows.append((
            st_info["station_id"],
            st_info["name"],
            st_info["region"],
            float(st_info["lat"]),
            float(st_info["lon"]),
            elevation,
            times[i],
            float(t2m[i]) if t2m[i] is not None else None,
            float(rh[i]) if rh[i] is not None else None,
            float(precip[i]) if precip[i] is not None else None,
            float(rain[i]) if rain[i] is not None else None,
            float(sw[i]) if sw[i] is not None else None,
            float(ws[i]) if ws[i] is not None else None,
            float(et0[i]) if et0[i] is not None else None,
            float(soil_t[i]) if soil_t[i] is not None else None,
        ))
    return rows

station_map = {s["station_id"]: s for s in stations}

# 1. Nạp tập dữ liệu Lịch sử (Historical 2023-2024)
print("Đang phân tích cú pháp 28 tệp Lịch sử vào Spark DataFrame...")
all_hist_rows = []
for hf in hist_files:
    sid = hf.name.replace("historical_", "").replace(".json", "")
    if sid in station_map:
        all_hist_rows.extend(parse_openmeteo_json(hf, station_map[sid]))

df_historical = spark.createDataFrame(all_hist_rows, schema=hourly_schema)
df_historical = df_historical.withColumn("timestamp", fn.to_timestamp("time_iso", "yyyy-MM-dd'T'HH:mm"))

# 2. Nạp tập dữ liệu Dự báo (Forecast 7 ngày)
print("Đang phân tích cú pháp 28 tệp Dự báo vào Spark DataFrame...")
all_fc_rows = []
for ff in fc_files:
    sid = ff.name.replace("forecast_", "").replace(".json", "")
    if sid in station_map:
        all_fc_rows.extend(parse_openmeteo_json(ff, station_map[sid]))

df_forecast = spark.createDataFrame(all_fc_rows, schema=hourly_schema)
df_forecast = df_forecast.withColumn("timestamp", fn.to_timestamp("time_iso", "yyyy-MM-dd'T'HH:mm"))

print("Khởi tạo hoàn tất cả hai Spark DataFrame!")


# CELL 7
# Khảo sát cấu trúc, số lượng và thống kê phân phối 

print("=== 1. CẤU TRÚC SCHEMA TẬP DỮ LIỆU LỊCH SỬ  ===")
df_historical.printSchema()

cnt_hist = df_historical.count()
print(f"Tổng số bản ghi giờ lịch sử (2023-2024): {cnt_hist:,} bản ghi")
print("Kỳ vọng lý thuyết: 28 trạm x (365 + 366 ngày) x 24 giờ = 28 x 17.544 = 491.232 bản ghi")
assert cnt_hist == 491232, f"Lỗi: Số lượng bản ghi không đạt chuẩn ({cnt_hist})!"

print("\n=== MẪU 10 BẢN GHI ĐẦU TIÊN  ===")
df_historical.select(
    "station_id", "timestamp", "temperature_2m", "relative_humidity_2m",
    "precipitation", "wind_speed_10m", "et0_fao_evapotranspiration", "soil_temperature_0_to_7cm"
).show(10, truncate=False)

print("\n=== 2. THỐNG KÊ MÔ TẢ GIÁ TRỊ VẬT LÝ TRÊN TẬP LỊCH SỬ  ===")
df_historical.describe(
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "et0_fao_evapotranspiration", "soil_temperature_0_to_7cm"
).show()

print("=== 3. CẤU TRÚC VÀ SỐ LƯỢNG TẬP DỰ BÁO 7 NGÀY ===")
cnt_fc = df_forecast.count()
print(f"Tổng số bản ghi dự báo 7 ngày: {cnt_fc:,} bản ghi")
print("Kỳ vọng: 28 trạm x 7 ngày x 24 giờ = 4.704 bản ghi")
assert cnt_fc == 4704, f"Lỗi: Số lượng bản ghi dự báo không đạt ({cnt_fc})!"
df_forecast.select("station_id", "timestamp", "temperature_2m", "precipitation", "et0_fao_evapotranspiration").show(5)


# CELL 8
# Lưu trữ dữ liệu Parquet phân vùng tại data/staging/ và kiểm tra bằng SparkSQL 
hist_parquet_path = Path((str(PROJECT_ROOT / 'data/staging/open_meteo_historical_staging.parquet')))
fc_parquet_path = Path((str(PROJECT_ROOT / 'data/staging/open_meteo_forecast_staging.parquet')))

print("Đang xuất dữ liệu Lịch sử ra Apache Parquet...")
df_historical.write.mode("overwrite").parquet(str(hist_parquet_path))
print(f"Đã lưu thành công: {hist_parquet_path}")

print("Đang xuất dữ liệu Dự báo ra Apache Parquet...")
df_forecast.write.mode("overwrite").parquet(str(fc_parquet_path))
print(f"Đã lưu thành công: {fc_parquet_path}")

# Kiểm tra đọc lại dữ liệu Parquet bằng Spark 
print("\n=== KIỂM CHỨNG ĐỌC LẠI TỪ STAGING PARQUET BẰNG SPARKSQL ===")
df_hist_parquet = spark.read.parquet(str(hist_parquet_path))
df_fc_parquet = spark.read.parquet(str(fc_parquet_path))

print(f"- Số bản ghi Parquet Lịch sử: {df_hist_parquet.count():,}")
print(f"- Số bản ghi Parquet Dự báo:  {df_fc_parquet.count():,}")

# Đăng ký TempView và thực thi câu truy vấn phân tích tổng hợp 
df_hist_parquet.createOrReplaceTempView("historical_weather")

print("\n=== TỔNG HỢP KHÍ HẬU NÔNG NGHIỆP NĂM 2024 THEO TIỂU VÙNG ===")
spark.sql("""
    SELECT 
        region,
        ROUND(AVG(temperature_2m), 2) AS avg_temp_c,
        ROUND(MIN(temperature_2m), 2) AS min_temp_c,
        ROUND(MAX(temperature_2m), 2) AS max_temp_c,
        ROUND(SUM(precipitation) / COUNT(DISTINCT station_id), 1) AS avg_annual_rainfall_mm,
        ROUND(SUM(et0_fao_evapotranspiration) / COUNT(DISTINCT station_id), 1) AS avg_annual_et0_mm,
        ROUND(AVG(soil_temperature_0_to_7cm), 2) AS avg_soil_temp_c
    FROM historical_weather
    WHERE YEAR(timestamp) = 2024
    GROUP BY region
    ORDER BY avg_annual_rainfall_mm DESC
""").show(15, truncate=False)
