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

# 1. Khởi tạo SparkSession và Hợp Nhất Dữ Liệu Thích Nghi 531,840 Kịch Bản
import os, sys, time
from datetime import datetime
from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_05_04_XepHang_ThoiVu") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

path_maize = (str(PROJECT_ROOT / 'data/staging/suitability_maize_staging.parquet'))
path_peanut = (str(PROJECT_ROOT / 'data/staging/suitability_peanut_staging.parquet'))
path_clusters = (str(PROJECT_ROOT / 'data/staging/ecological_clusters_staging.parquet'))

df_m = spark.read.parquet(path_maize).withColumn("crop_id", fn.lit("maize")).withColumn("crop_name", fn.lit("Ngô lấy hạt"))
df_p = spark.read.parquet(path_peanut).withColumn("crop_id", fn.lit("peanut")).withColumn("crop_name", fn.lit("Lạc (Đậu phộng)"))
df_clus = spark.read.parquet(path_clusters).select("grid_id", "cluster_id")     .withColumn("cluster_name",
        fn.when(fn.col("cluster_id") == 0, "Cụm 0: Đồi núi cao Bazan")
          .when(fn.col("cluster_id") == 1, "Cụm 1: Cao nguyên Bazan")
          .when(fn.col("cluster_id") == 2, "Cụm 2: Bán sơn địa")
          .otherwise("Cụm 3: Duyên hải")
    )

df_all_suit = df_m.unionByName(df_p).join(df_clus, on="grid_id", how="left")
print(f"Tổng số kịch bản hợp nhất: {df_all_suit.count():,} bản ghi")

# CELL 4
# 2. Xếp hạng 12 tháng gieo cho từng huyện và cây trồng
df_dist_month = df_all_suit.groupBy("district_id", "district_name", "province_name", "crop_id", "crop_name", "sowing_month") \
    .agg(
        fn.count("grid_id").alias("total_cells"),
        fn.round(fn.avg("suitability_score"), 1).alias("avg_si_score"),
        fn.round(fn.sum(fn.when(fn.col("fao_suitability_class") == "S1", 1).otherwise(0)) * 100.0 / fn.count("grid_id"), 1).alias("pct_s1")
    )

window_dist_crop = Window.partitionBy("district_id", "crop_id").orderBy(fn.desc("avg_si_score"), fn.desc("pct_s1"), "sowing_month")

df_ranked = df_dist_month.withColumn("sowing_rank", fn.row_number().over(window_dist_crop)) \
    .withColumn(
        "calendar_tier",
        fn.when(fn.col("sowing_rank") == 1, "Vụ chính tối ưu (Primary Optimal Window)")
          .when(fn.col("sowing_rank") == 2, "Vụ chính bổ trợ (Primary Backup Window)")
          .when(fn.col("sowing_rank").isin([3, 4]), "Vụ phụ khả thi (Secondary Feasible Window)")
          .when(fn.col("sowing_rank").isin([5, 6, 7, 8]), "Thời vụ điều kiện / Cân nhắc (Conditional Window)")
          .otherwise("Thời vụ rủi ro cao / Kiêng kỵ (High-risk Window)")
    )

# Xem kết quả mẫu tại TP Pleiku và Huyện Phù Cát
df_ranked.filter((fn.col("district_name") == "Pleiku") & (fn.col("crop_id") == "maize")) \
    .select("sowing_rank", "sowing_month", "avg_si_score", "pct_s1", "calendar_tier") \
    .orderBy("sowing_rank").show(6, truncate=False)

# CELL 6
# 3. Xếp hạng theo Cụm sinh thái
df_cluster_month = df_all_suit.filter(fn.col("cluster_id").isNotNull()) \
    .groupBy("cluster_id", "cluster_name", "crop_id", "crop_name", "sowing_month") \
    .agg(
        fn.count("grid_id").alias("total_cells"),
        fn.round(fn.avg("suitability_score"), 1).alias("avg_si_score"),
        fn.round(fn.sum(fn.when(fn.col("fao_suitability_class") == "S1", 1).otherwise(0)) * 100.0 / fn.count("grid_id"), 1).alias("pct_s1")
    )

window_clus_crop = Window.partitionBy("cluster_id", "crop_id").orderBy(fn.desc("avg_si_score"))

df_clus_ranked = df_cluster_month.withColumn("sowing_rank", fn.row_number().over(window_clus_crop)) \
    .filter(fn.col("sowing_rank") <= 3) \
    .orderBy("cluster_id", "crop_id", "sowing_rank")

df_clus_ranked.select("cluster_name", "crop_name", "sowing_rank", "sowing_month", "avg_si_score", "pct_s1").show(12, truncate=False)

# CELL 8
# 4. Trích xuất Vụ chính Top 1 cho 28 huyện
df_dist_summary = df_ranked.filter(fn.col("sowing_rank") == 1) \
    .select(
        "district_id", "district_name", "province_name", "crop_id",
        fn.col("sowing_month").alias("primary_sowing_month"),
        fn.col("avg_si_score").alias("primary_score"),
        fn.col("pct_s1").alias("primary_s1_pct")
    )

df_dist_summary.orderBy("province_name", "district_name", "crop_id").show(10, truncate=False)

# CELL 10
# 5. Lưu trữ tệp Parquet
local_ranked_path = (str(PROJECT_ROOT / 'data/staging/planting_calendar_ranked.parquet'))
df_ranked.write.mode("overwrite").parquet(local_ranked_path)
print(f"Đã lưu thành công tệp Parquet xếp hạng thời vụ: {local_ranked_path} ({df_ranked.count():,} bản ghi)")

calendar_output = PROJECT_ROOT / "data/serving/planting_calendar.parquet"
df_ranked.write.mode("overwrite").parquet(str(calendar_output))
assert df_ranked.count() == df_all_suit.select("district_id", "crop_id", "sowing_month").distinct().count()
spark.stop()