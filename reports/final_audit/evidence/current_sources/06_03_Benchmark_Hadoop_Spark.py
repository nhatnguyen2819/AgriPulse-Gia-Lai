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

# 1. Khởi tạo SparkSession cấu hình chuẩn cố định cho toàn bộ phiên Benchmark (Bài 4 & Bài 5)
import os, sys, time, json, statistics
from pathlib import Path
from pyspark.sql import SparkSession
import pyspark.sql.functions as fn

os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

PROJECT_ROOT = Path((str(PROJECT_ROOT)))

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_06_03_Benchmark") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")
print(f"Spark {spark.version} | Master: {sc.master} | Shuffle partitions: 8")

# CELL 3
# 2. Định nghĩa cùng tập dữ liệu và cùng tác vụ trên 531.840 kịch bản đánh giá (Suitability Matrix)
path_m = str(PROJECT_ROOT / "data" / "staging" / "suitability_maize_staging.parquet")
path_p = str(PROJECT_ROOT / "data" / "staging" / "suitability_peanut_staging.parquet")

df_m = spark.read.parquet(path_m).withColumn("crop_id", fn.lit("maize"))
df_p = spark.read.parquet(path_p).withColumn("crop_id", fn.lit("peanut"))
df_531k = df_m.unionByName(df_p).cache()
n_rows = df_531k.count()
print(f"Đã nạp và cache tập Benchmark: {n_rows:,} bản ghi.")

# Chuyển sang RDD chung để so sánh công bằng phần xử lý logic trên cùng dữ liệu đã nạp bộ nhớ
rdd_531k = df_531k.select("district_name", "crop_id", "sowing_month", "suitability_score", "fao_suitability_class").rdd.cache()
_ = rdd_531k.count()

# Tác vụ chung: Lọc kịch bản đạt ngưỡng S1/S2 (score >= 65.0), gom nhóm theo (district_name, crop_id) tính số lượng & điểm trung bình
def run_rdd_task():
    res = (
        rdd_531k
        .filter(lambda r: r[3] is not None and r[3] >= 65.0)
        .map(lambda r: ((r[0], r[1]), (float(r[3]), 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda v: (v[1], round(v[0] / v[1], 2)))
        .collect()
    )
    return len(res)

def run_df_task():
    res = (
        df_531k
        .filter(fn.col("suitability_score") >= 65.0)
        .groupBy("district_name", "crop_id")
        .agg(
            fn.count("suitability_score").alias("cnt"),
            fn.round(fn.avg("suitability_score"), 2).alias("avg_si")
        )
        .collect()
    )
    return len(res)

df_531k.createOrReplaceTempView("v_suitability_all")
def run_sql_task():
    res = spark.sql('''
        SELECT district_name, crop_id, COUNT(suitability_score) AS cnt, ROUND(AVG(suitability_score), 2) AS avg_si
        FROM v_suitability_all
        WHERE suitability_score >= 65.0
        GROUP BY district_name, crop_id
    ''').collect()
    return len(res)

# CELL 4
# 3. Thực thi Warm-up + 5 vòng đo lặp lại và tính Trung vị (Median)
# Warm-up
assert run_rdd_task() == run_df_task() == run_sql_task()

N_RUNS = 5
benchmarks = {"Spark_RDD": [], "Spark_DataFrame_DSL": [], "Spark_SQL": []}

for i in range(N_RUNS):
    t0 = time.perf_counter()
    c1 = run_rdd_task()
    benchmarks["Spark_RDD"].append(round(time.perf_counter() - t0, 4))

    t0 = time.perf_counter()
    c2 = run_df_task()
    benchmarks["Spark_DataFrame_DSL"].append(round(time.perf_counter() - t0, 4))

    t0 = time.perf_counter()
    c3 = run_sql_task()
    benchmarks["Spark_SQL"].append(round(time.perf_counter() - t0, 4))

summary_rows = []
for engine, times in benchmarks.items():
    summary_rows.append({
        "engine": engine,
        "runs_sec": times,
        "median_sec": round(statistics.median(times), 4),
        "mean_sec": round(statistics.mean(times), 4),
        "min_sec": round(min(times), 4),
        "max_sec": round(max(times), 4),
        "std_sec": round(statistics.stdev(times), 4)
    })

df_bm_res = spark.createDataFrame(summary_rows)
print("=== KẾT QUẢ BENCHMARK 5 LẦN CHẠY TRÊN 531.840 KỊCH BẢN (BÁO CÁO TRUNG VỊ) ===")
df_bm_res.select("engine", "median_sec", "mean_sec", "min_sec", "max_sec", "std_sec").show(truncate=False)

# CELL 5
# 4. Benchmark Đọc dữ liệu từ HDFS vs Local Parquet (22.160 ô lưới Gold Matrix, 5 lần chạy)
hdfs_path = ("hdfs://localhost:9000/agripulse/processed/agripulse_feature_matrix_1km.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
local_path = str(PROJECT_ROOT / "data" / "processed" / "agripulse_feature_matrix_1km.parquet")

io_benchmarks = {"HDFS_Parquet_Read_Agg": [], "Local_Parquet_Read_Agg": []}
for i in range(N_RUNS):
    t0 = time.perf_counter()
    _ = spark.read.parquet(hdfs_path).groupBy("province_name").count().collect()
    io_benchmarks["HDFS_Parquet_Read_Agg"].append(round(time.perf_counter() - t0, 4))

    t0 = time.perf_counter()
    _ = spark.read.parquet(local_path).groupBy("province_name").count().collect()
    io_benchmarks["Local_Parquet_Read_Agg"].append(round(time.perf_counter() - t0, 4))

io_summary = []
for k, vals in io_benchmarks.items():
    valid_v = [v for v in vals if v is not None]
    if valid_v:
        io_summary.append({
            "source": k,
            "runs_sec": valid_v,
            "median_sec": round(statistics.median(valid_v), 4),
            "min_sec": round(min(valid_v), 4),
            "max_sec": round(max(valid_v), 4)
        })
    else:
        io_summary.append({"source": k, "status": "UNAVAILABLE"})

print("=== BENCHMARK ĐỌC PARQUET HDFS vs LOCAL ===")
print(json.dumps(io_summary, indent=2, ensure_ascii=False))

bm_export = {
    "dataset": "suitability_maize_staging + suitability_peanut_staging (531,840 rows)",
    "task_description": "Filter suitability_score >= 65.0 and aggregate count + avg(suitability_score) by (district_name, crop_id)",
    "spark_config": {"master": "local[*]", "driver_memory": "4g", "shuffle_partitions": 8},
    "n_runs": N_RUNS,
    "compute_engines": summary_rows,
    "storage_io": io_summary
}
with open(PROJECT_ROOT / "data" / "serving" / "benchmark_results.json", "w", encoding="utf-8") as f:
    json.dump(bm_export, f, ensure_ascii=False, indent=2)
print("Đã xuất benchmark_results.json thành công.")
spark.stop()