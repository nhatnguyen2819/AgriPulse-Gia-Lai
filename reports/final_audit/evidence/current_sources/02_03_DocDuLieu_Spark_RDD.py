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

# 1. Khởi tạo môi trường lập trình và SparkContext sc (Bài 4, Trang 4-10)
import os
import sys
import time
from datetime import datetime

# Cấu hình HADOOP_HOME và WinUtils cho môi trường Windows (Bài 2, Trang 10-15)
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["hadoop.home.dir"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")

# Cấu hình biến môi trường Python cho Spark Worker & Driver
python_exec = sys.executable
os.environ["PYSPARK_PYTHON"] = python_exec
os.environ["PYSPARK_DRIVER_PYTHON"] = python_exec

from pyspark.sql import SparkSession

# Khởi tạo SparkSession và SparkContext với tên biến chuẩn học phần: sc
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse Gia Lai - 02_03 Spark RDD") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("=" * 80)
print(f"KHỞI TẠO SPARKCONTEXT THÀNH CÔNG [{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]")
print(f"Tên ứng dụng (appName)  : {sc.appName}")
print(f"Chế độ thực thi (master): {sc.master}")
print(f"Phiên bản Spark Version : {sc.version}")
print(f"HDFS Master Endpoint    : hdfs://localhost:9000")
print("=" * 80)


# CELL 4
# 2. Đọc tệp dữ liệu thô từ HDFS vào RDD và kiểm tra số phân vùng (Bài 4, Trang 11-18)
hdfs_climate_path = ("hdfs://localhost:9000/agripulse/raw/nasa_power/Climate_Data_NASA_POWER_Reconstructed.csv".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))

# Khởi tạo RDD từ HDFS với biến rdd chuẩn theo giáo trình
rdd = sc.textFile(hdfs_climate_path).map(lambda line: line)

# Thực thi Action: count(), first() và collect()[:3] để kiểm tra dữ liệu
total_lines = rdd.count()
num_partitions = rdd.getNumPartitions()
sample_lines = rdd.collect()[:3]
first_line = sample_lines[0]

print("=" * 80)
print(f"KẾT QUẢ ĐỌC RDD TỪ HDFS: {hdfs_climate_path}")
print("=" * 80)
print(f"Tổng số dòng trong RDD (rdd.count())          : {total_lines:,} dòng")
print(f"Số phân vùng xử lý song song (getNumPartitions): {num_partitions} partitions")
print(f"Dòng đầu tiên (rdd.first() - Header)           : {first_line}")
print("-" * 80)
print("3 dòng mẫu đầu tiên (rdd.collect()[:3]):")
for idx, line in enumerate(sample_lines):
    print(f"  [{idx}] {line}")
print("=" * 80)


# CELL 6
# 3. Vận dụng phép biến đổi filter() và map() tạo Pair RDD (Bài 4, Trang 19-24)
# Hàm lọc dữ liệu hợp lệ: loại bỏ dòng tiêu đề và chọn lọc giai đoạn từ năm 2015 trở lại đây
def is_valid_climate_line(line):
    try:
        parts = line.strip().split(",")
        return len(parts) >= 13 and parts[2].isdigit() and int(parts[2]) >= 2015
    except Exception:
        return False

# Phép biến đổi filter(): chọn lọc các bản ghi khí tượng thỏa mãn điều kiện
rdd1 = rdd.filter(is_valid_climate_line)

# Hàm bóc tách dữ liệu khí tượng: climate_cell_id, rainfall, temperature
def parse_climate(line):
    parts = line.strip().split(",")
    cell_id = parts[0]
    year = int(parts[2])
    month = int(parts[3])
    t2m = float(parts[6])       # Nhiệt độ trung bình (độ C)
    precip = float(parts[9])    # Lượng mưa ngày (mm/day)
    precip_month = precip * 30.0 # Quy đổi ước tính tháng (30 ngày)
    return (cell_id, (precip_month, t2m, 1))

# Phép biến đổi map(): chuyển đổi chuỗi sang cặp khóa-giá trị (Key-Value Pair RDD)
rdd2 = rdd1.map(parse_climate)

print("=" * 80)
print(f"Số bản ghi sau khi filter (năm 2015-2024): {rdd2.count():,} bản ghi")
print("-" * 80)
print("5 phần tử mẫu của Pair RDD rdd2 (rdd2.collect()[:5]):")
for sample in rdd2.collect()[:5]:
    print(f"  Khóa (Cell ID): {sample[0]:<35} -> Giá trị (Mưa, Nhiệt độ, Count): {sample[1]}")
print("=" * 80)


# CELL 8
# 4. Vận dụng reduceByKey(), mapValues() và sortByKey() (Bài 4, Trang 25-30)
# Hàm gộp nhị phân: cộng dồn lượng mưa, cộng dồn nhiệt độ, cộng dồn số tháng
def combine_climate(val1, val2):
    precip1, temp1, count1 = val1
    precip2, temp2, count2 = val2
    return (precip1 + precip2, temp1 + temp2, count1 + count2)

# Phép biến đổi reduceByKey(): gộp dữ liệu theo từng ô lưới khí hậu
rdd3 = rdd2.reduceByKey(combine_climate)

# Phép biến đổi mapValues(): tính giá trị lượng mưa trung bình năm và nhiệt độ trung bình 10 năm
# (Tổng lượng mưa / 10 năm = Mưa TB năm; Tổng nhiệt độ / số tháng = Nhiệt độ TB)
rdd4 = rdd3.mapValues(lambda val: (round(val[0] / 10.0, 1), round(val[1] / val[2], 2), val[2]))

# Đổi khóa sang lượng mưa để sắp xếp bằng sortByKey(False): giảm dần
rdd_sorted = rdd4.map(lambda item: (item[1][0], (item[0], item[1][1], item[1][2]))) \
                 .sortByKey(ascending=False)

# Hành động Action: take(13) lấy toàn bộ 13 vùng khí hậu đối chiếu
res = rdd_sorted.take(13)

print("=" * 80)
print(f"{'Xếp hạng':<8} | {'Ô lưới khí hậu (climate_cell_id)':<35} | {'Lượng mưa TB (mm/năm)':<22} | {'Nhiệt độ TB (°C)':<18}")
print("-" * 80)
for rank, (precip_yr, (cell_id, avg_temp, n_months)) in enumerate(res, 1):
    print(f"Top {rank:<4} | {cell_id:<35} | {precip_yr:<22,.1f} | {avg_temp:<18.2f}")
print("=" * 80)


# CELL 10
# 5. Bài toán Word Count kinh điển phân tích văn bản khuyến nông từ HDFS (Bài 4, Trang 25-28)
import re

hdfs_calendar_path = ("hdfs://localhost:9000/agripulse/raw/agronomy/crop_calendar.csv".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
rdd_text = sc.textFile(hdfs_calendar_path).map(lambda line: line)

# Danh sách từ dừng (Stop words) tiếng Việt cơ bản trong xử lý văn bản
stop_words = {"và", "các", "cho", "của", "tại", "khi", "trong", "được", "với", "là", "theo", "đầu", "trước", "sau"}

# Pipeline Word Count kinh điển bằng Spark RDD
word_counts = rdd_text.flatMap(lambda line: re.split(r'[,\s"\(\)\.\&\/\-]+', line.lower())) \
                      .filter(lambda word: len(word) >= 3 and word not in stop_words) \
                      .map(lambda word: (word, 1)) \
                      .reduceByKey(lambda a, b: a + b) \
                      .map(lambda item: (item[1], item[0])) \
                      .sortByKey(ascending=False)

top_words = word_counts.take(15)

print("=" * 80)
print(f"KẾT QUẢ WORD COUNT PHÂN TÁN TRÊN DỮ LIỆU KHUYẾN NÔNG: {hdfs_calendar_path}")
print("=" * 80)
print(f"{'Hạng':<6} | {'Thuật ngữ nông học':<25} | {'Số lần xuất hiện (Tần suất)'}")
print("-" * 80)
for rank, (count, word) in enumerate(top_words, 1):
    print(f"#{rank:<5} | {word:<25} | {count}")
print("=" * 80)


# CELL 12
# 6. Khảo sát cây phả hệ dữ liệu Lineage Graph bằng toDebugString() (Bài 4, Trang 41-48)
print("=" * 80)
print("CÂY PHẢ HỆ DỮ LIỆU LINEAGE GRAPH CỦA RDD rdd_sorted:")
print("=" * 80)
lineage_str = rdd_sorted.toDebugString().decode("utf-8")
print(lineage_str)
print("=" * 80)

# Dừng SparkSession sau khi hoàn tất các tác vụ RDD
spark.stop()
