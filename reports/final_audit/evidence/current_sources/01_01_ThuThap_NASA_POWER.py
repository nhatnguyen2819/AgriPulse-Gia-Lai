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

# . Khởi tạo môi trường lập trình, Hadoop WinUtils và SparkSession 
import os
import sys
import time
import json
import requests
import hashlib
import pandas as pd
from datetime import datetime
from pathlib import Path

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
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse Gia Lai - Thu Thap NASA POWER") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("PySpark Version:", spark.version)
print("Spark Context Master:", sc.master)
print("HADOOP_HOME:", os.environ.get("HADOOP_HOME"))
print("Python Executable:", python_exec)


# CELL 4
# Danh sách 13 điểm lưới khí tượng MERRA-2
coords_list = [
    {"cell_id": "NASA_MERRA2_12.7500_108.4380", "lat": 12.75, "lon": 108.438},
    {"cell_id": "NASA_MERRA2_13.2500_107.8120", "lat": 13.25, "lon": 107.812},
    {"cell_id": "NASA_MERRA2_13.2500_108.4380", "lat": 13.25, "lon": 108.438},
    {"cell_id": "NASA_MERRA2_13.2500_109.0620", "lat": 13.25, "lon": 109.062},
    {"cell_id": "NASA_MERRA2_13.7500_107.1880", "lat": 13.75, "lon": 107.188},
    {"cell_id": "NASA_MERRA2_13.7500_107.8120", "lat": 13.75, "lon": 107.812},
    {"cell_id": "NASA_MERRA2_13.7500_108.4380", "lat": 13.75, "lon": 108.438},
    {"cell_id": "NASA_MERRA2_13.7500_109.0620", "lat": 13.75, "lon": 109.062},
    {"cell_id": "NASA_MERRA2_14.2500_107.8120", "lat": 14.25, "lon": 107.812},
    {"cell_id": "NASA_MERRA2_14.2500_108.4380", "lat": 14.25, "lon": 108.438},
    {"cell_id": "NASA_MERRA2_14.2500_109.0620", "lat": 14.25, "lon": 109.062},
    {"cell_id": "NASA_MERRA2_14.7500_108.4380", "lat": 14.75, "lon": 108.438},
    {"cell_id": "NASA_MERRA2_14.7500_109.0620", "lat": 14.75, "lon": 109.062}
]

df_coords = pd.DataFrame(coords_list)
print("=== DANH SÁCH 13 TRẠM MERRA-2 THU THẬP ===")
print(df_coords.to_string(index=False))


# CELL 5
# Thử nghiệm thu thập tại 1 điểm khí tượng mẫu (Point 1: 12.75°N, 108.438°E)
api_url = "https://power.larc.nasa.gov/api/temporal/monthly/point"
test_point = coords_list[0]

test_params = {
    "parameters": "T2M,T2M_MAX,T2M_MIN,PRECTOTCORR,RH2M,WS10M,ALLSKY_SFC_SW_DWN",
    "community": "AG",
    "longitude": test_point["lon"],
    "latitude": test_point["lat"],
    "start": "2005",
    "end": "2025",
    "format": "JSON"
}

raw_dir = PROJECT_ROOT / "data/raw/nasa_power"
raw_dir.mkdir(parents=True, exist_ok=True)
test_file = raw_dir / f"test_{test_point['cell_id']}.json"
cached_file = test_file if test_file.exists() else raw_dir / f"{test_point['cell_id']}.json"
if cached_file.exists():
    with open(cached_file, encoding="utf-8") as stream:
        raw_json = json.load(stream)
    print("Kiểm tra phản hồi NASA đã thu thập:", cached_file)
else:
    response = requests.get(api_url, params=test_params, timeout=30)
    response.raise_for_status()
    raw_json = response.json()
    with open(test_file, "w", encoding="utf-8") as stream:
        json.dump(raw_json, stream, ensure_ascii=False, indent=2)
assert len(raw_json["properties"]["parameter"]) == len(test_params["parameters"].split(","))
print("Header metadata:", raw_json.get("header", {}))
print("Các biến:", list(raw_json["properties"]["parameter"]))


# CELL 6
# Thực hiện thu thập tự động toàn bộ 13 điểm lưới (có timeout, retry, delay an toàn)
logs_dir = Path((str(PROJECT_ROOT / 'logs')))
logs_dir.mkdir(parents=True, exist_ok=True)
log_file = logs_dir / "nasa_power_collection.log"

collected_files = []

with open(log_file, "a", encoding="utf-8") as logger:
    logger.write(f"\n--- BẮT ĐẦU PHIÊN THU THẬP NASA POWER: {datetime.now().isoformat()} ---\n")
    
    for i, pt in enumerate(coords_list, start=1):
        cell_id = pt["cell_id"]
        out_json_path = raw_dir / f"{cell_id}.json"
        
        # Nếu file đã tồn tại và hợp lệ thì đọc lại (cơ chế cache thông minh)
        if out_json_path.exists() and out_json_path.stat().st_size > 1000:
            print(f"[{i}/13] {cell_id} đã tồn tại trong bộ nhớ đệm ({out_json_path.stat().st_size:,} bytes).")
            collected_files.append(out_json_path)
            continue
            
        print(f"[{i}/13] Đang tải {cell_id} (Lat: {pt['lat']}, Lon: {pt['lon']})...")
        
        query_params = {
            "parameters": "T2M,T2M_MAX,T2M_MIN,PRECTOTCORR,RH2M,WS10M,ALLSKY_SFC_SW_DWN",
            "community": "AG",
            "longitude": pt["lon"],
            "latitude": pt["lat"],
            "start": "2005",
            "end": "2025",
            "format": "JSON"
        }
        
        success = False
        retries = 3
        for attempt in range(1, retries + 1):
            try:
                t0 = time.time()
                resp = requests.get(api_url, params=query_params, timeout=35)
                dur = time.time() - t0
                
                if resp.status_code == 200:
                    data = resp.json()
                    data["_retrieval_metadata"] = {
                        "query_url": resp.url,
                        "retrieval_timestamp": datetime.now().isoformat(),
                        "cell_id": cell_id,
                        "latency_sec": round(dur, 2)
                    }
                    with open(out_json_path, "w", encoding="utf-8") as f:
                        json.dump(data, f, ensure_ascii=False, indent=2)
                    
                    logger.write(f"SUCCESS | {cell_id} | Status: 200 | Latency: {dur:.2f}s | Size: {out_json_path.stat().st_size} bytes\n")
                    print(f"    -> Thành công! Lưu tại: {out_json_path.name} ({dur:.2f}s)")
                    collected_files.append(out_json_path)
                    success = True
                    break
                else:
                    logger.write(f"WARN | {cell_id} | Status: {resp.status_code} | Attempt: {attempt}\n")
                    print(f"    -> Thử lại lần {attempt}/{retries} do HTTP {resp.status_code}")
                    time.sleep(2)
            except Exception as e:
                logger.write(f"ERROR | {cell_id} | Attempt: {attempt} | Error: {str(e)}\n")
                print(f"    -> Thử lại lần {attempt}/{retries} do Exception: {e}")
                time.sleep(2)
                
        if not success:
            raise RuntimeError(f"Không thể thu thập dữ liệu cho trạm {cell_id} sau {retries} lần thử!")
            
        time.sleep(0.5)

print(f"\nHoàn tất thu thập toàn bộ {len(collected_files)} điểm lưới khí tượng.")


# CELL 7
#  Phân tích cú pháp JSON, làm phẳng dữ liệu và nạp vào Spark DataFrame

schema_nasa = StructType([
    StructField("climate_cell_id", StringType(), False),
    StructField("year_month", IntegerType(), False),
    StructField("year", IntegerType(), False),
    StructField("month", IntegerType(), False),
    StructField("source_latitude", DoubleType(), False),
    StructField("source_longitude", DoubleType(), False),
    StructField("T2M", DoubleType(), True),
    StructField("T2M_MAX", DoubleType(), True),
    StructField("T2M_MIN", DoubleType(), True),
    StructField("PRECTOTCORR", DoubleType(), True),
    StructField("RH2M", DoubleType(), True),
    StructField("WS10M", DoubleType(), True),
    StructField("ALLSKY_SFC_SW_DWN", DoubleType(), True)
])

rows_data = []

for pt in coords_list:
    cell_id = pt["cell_id"]
    json_path = raw_dir / f"{cell_id}.json"
    
    with open(json_path, "r", encoding="utf-8") as f:
        doc = json.load(f)
        
    params = doc["properties"]["parameter"]
    t2m_dict = params["T2M"]
    
    for ym_str, val_t2m in t2m_dict.items():
        year = int(ym_str[:4])
        month = int(ym_str[4:])
        
        # BỎ QUA tháng 13 (giá trị trung bình năm do API tự động tính)
        if month > 12:
            continue
            
        ym_int = int(ym_str)
        
        row_tuple = (
            cell_id,
            ym_int,
            year,
            month,
            float(pt["lat"]),
            float(pt["lon"]),
            float(params["T2M"].get(ym_str, -999.0)),
            float(params["T2M_MAX"].get(ym_str, -999.0)),
            float(params["T2M_MIN"].get(ym_str, -999.0)),
            float(params["PRECTOTCORR"].get(ym_str, -999.0)),
            float(params["RH2M"].get(ym_str, -999.0)),
            float(params["WS10M"].get(ym_str, -999.0)),
            float(params["ALLSKY_SFC_SW_DWN"].get(ym_str, -999.0))
        )
        rows_data.append(row_tuple)

print(f"Tổng số bản ghi trích xuất (loại bỏ tháng 13): {len(rows_data):,} dòng")

# Khởi tạo Spark DataFrame với Schema tường minh 
df_reconstructed = spark.createDataFrame(rows_data, schema=schema_nasa)
print("=== SCHEMA SPARK DATAFRAME TÁI LẬP ===")
df_reconstructed.printSchema()

print("Count of rows: {0}".format(df_reconstructed.count()))
df_reconstructed.show(5)


# CELL 8
# Đối chiếu chéo 1:1 với bộ dữ liệu đối chứng ban đầu (Validation & Parity Check)
# Áp dụng chuẩn kiểm thử nghiêm ngặt:
# 1. Kiểm tra tính duy nhất của khóa tổng hợp (climate_cell_id, year_month)
# 2. Kiểm tra hai chiều bằng left_anti join để phát hiện bản ghi thiếu
# 3. So sánh độ lệch số học tuyệt đối trên 7 biến khí hậu và kiểm tra mã missing -999.0 

ref_file = Path((str(PROJECT_ROOT / 'data/reference/Climate_Data_NASA_POWER.csv')))

df_reference = spark.read.option("header", True) \
    .option("inferSchema", True) \
    .csv(str(ref_file))

if df_reference.columns[0].startswith("\ufeff"):
    df_reference = df_reference.withColumnRenamed(df_reference.columns[0], "climate_cell_id")

print("=== 1. KIỂM TRA SỐ LƯỢNG BẢN GHI TỔNG THỂ ===")
cnt_reconstructed = df_reconstructed.count()
cnt_reference = df_reference.count()
print(f"- Dữ liệu thu thập mới từ API: {cnt_reconstructed:,} bản ghi")
print(f"- Dữ liệu đối chứng ban đầu:    {cnt_reference:,} bản ghi")
assert cnt_reconstructed == cnt_reference == 3276, "Lỗi: Số lượng bản ghi không đạt 3.276!"

print("\n=== 2. KIỂM TRA TÍNH DUY NHẤT CỦA CẶP KHÓA (climate_cell_id, year_month) ===")
dup_recon = df_reconstructed.groupBy("climate_cell_id", "year_month").count().filter("count > 1").count()
dup_ref = df_reference.groupBy("climate_cell_id", "year_month").count().filter("count > 1").count()
print(f"- Số khóa trùng lặp trong tập thu thập mới: {dup_recon}")
print(f"- Số khóa trùng lặp trong tập đối chứng cũ: {dup_ref}")
assert dup_recon == 0 and dup_ref == 0, "Lỗi: Phát hiện khóa trùng lặp!"

print("\n=== 3. KIỂM TRA HAI CHIỀU BẰNG LEFT_ANTI JOIN  ===")
# Bản ghi có trong đối chứng nhưng thiếu trong tập mới
missing_in_recon = df_reference.join(df_reconstructed, on=["climate_cell_id", "year_month"], how="left_anti")
cnt_missing_recon = missing_in_recon.count()
print(f"- Bản ghi trong tập đối chứng nhưng THIẾU trong tập mới (left_anti): {cnt_missing_recon}")

# Bản ghi có trong tập mới nhưng không có trong đối chứng
missing_in_ref = df_reconstructed.join(df_reference, on=["climate_cell_id", "year_month"], how="left_anti")
cnt_missing_ref = missing_in_ref.count()
print(f"- Bản ghi trong tập mới nhưng THIẾU trong tập đối chứng (left_anti): {cnt_missing_ref}")
assert cnt_missing_recon == 0 and cnt_missing_ref == 0, "Lỗi: Hai tập dữ liệu không khớp hoàn toàn về tập khóa!"

print("\n=== 4. ĐỐI CHIẾU SỐ HỌC TUYỆT ĐỐI TRÊN 7 BIẾN KHÍ HẬU  ===")
df_joined = df_reconstructed.alias("new").join(
    df_reference.alias("ref"),
    (fn.col("new.climate_cell_id") == fn.col("ref.climate_cell_id")) &
    (fn.col("new.year_month") == fn.col("ref.year_month")),
    "inner"
)

diff_summary = df_joined.select(
    fn.max(fn.abs(fn.col("new.T2M") - fn.col("ref.T2M"))).alias("max_diff_T2M"),
    fn.max(fn.abs(fn.col("new.T2M_MAX") - fn.col("ref.T2M_MAX"))).alias("max_diff_T2M_MAX"),
    fn.max(fn.abs(fn.col("new.T2M_MIN") - fn.col("ref.T2M_MIN"))).alias("max_diff_T2M_MIN"),
    fn.max(fn.abs(fn.col("new.PRECTOTCORR") - fn.col("ref.PRECTOTCORR"))).alias("max_diff_PRECTOTCORR"),
    fn.max(fn.abs(fn.col("new.RH2M") - fn.col("ref.RH2M"))).alias("max_diff_RH2M"),
    fn.max(fn.abs(fn.col("new.WS10M") - fn.col("ref.WS10M"))).alias("max_diff_WS10M"),
    fn.max(fn.abs(fn.col("new.ALLSKY_SFC_SW_DWN") - fn.col("ref.ALLSKY_SFC_SW_DWN"))).alias("max_diff_SW_DWN")
)
diff_summary.show()

print("Sai lệch tối đa được tính trực tiếp ở bảng trên; không suy đoán nguyên nhân khác biệt phiên bản.")
print("\n=== 5. KIỂM TRA MÃ DỮ LIỆU THIẾU (-999.0) THEO CHUẨN NASA  ===")
df_reconstructed.select([
    fn.sum(fn.when(fn.col(c) == -999.0, 1).otherwise(0)).alias(f"missing_{c}")
    for c in ["T2M", "T2M_MAX", "T2M_MIN", "PRECTOTCORR", "RH2M", "WS10M", "ALLSKY_SFC_SW_DWN"]
]).show()


# CELL 9
# Lưu trữ kết quả đầu ra sạch (CSV & Parquet)
staging_dir = Path((str(PROJECT_ROOT / 'data/staging')))
staging_dir.mkdir(parents=True, exist_ok=True)

csv_out = raw_dir / "Climate_Data_NASA_POWER_Reconstructed.csv"
parquet_out = staging_dir / "climate_nasa_power_staging.parquet"

df_sorted = df_reconstructed.orderBy("climate_cell_id", "year_month")

# Xuất bản sao CSV đơn lẻ bằng Pandas
pdf_export = df_sorted.toPandas()
pdf_export.to_csv(csv_out, index=False, encoding="utf-8")
print(f"Đã xuất CSV tái lập: {csv_out} ({csv_out.stat().st_size:,} bytes)")

# Xuất định dạng Parquet nén bằng Spark 
df_sorted.write.mode("overwrite").parquet(str(parquet_out))
print(f"Đã lưu Spark Parquet tối ưu: {parquet_out}")

# Tính toán SHA256 Checksum
def get_sha256(filepath):
    h = hashlib.sha256()
    with open(filepath, "rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()

sha_reconstructed = get_sha256(csv_out)
print(f"SHA-256 tệp mới tạo: {sha_reconstructed}")
