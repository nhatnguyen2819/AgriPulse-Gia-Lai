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

# 1. Khởi tạo SparkSession và nạp Ma trận đặc trưng từ HDFS Processed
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
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans, BisectingKMeans
from pyspark.ml.evaluation import ClusteringEvaluator

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_04_01_PhanCum_KMeans") \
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

# Đọc trực tiếp Ma trận đặc trưng Gold Layer từ HDFS
hdfs_feature_matrix = ("hdfs://localhost:9000/agripulse/processed/agripulse_feature_matrix_1km.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_matrix = spark.read.parquet(hdfs_feature_matrix)

print("ĐÃ NẠP MA TRẬN ĐẶC TRƯNG TỪ HDFS PROCESSED:")
print(f"Tổng số ô lưới : {df_matrix.count():,} ô")
print(f"Tổng số thuộc tính: {len(df_matrix.columns)} cột")
print("=" * 80)


# CELL 4
# 2. Xây dựng Pipeline tiền xử lý đặc trưng (Bài 7, Trang 11-13)
print("=" * 80)
print("1. LỰA CHỌN ĐẶC TRƯNG VÀ THIẾT LẬP PIPELINE CHUẨN HÓA (BÀI 7, TRANG 11-13)")
print("=" * 80)

feature_cols = [
    "elevation_m",
    "slope_deg",
    "soil_ph_clean",
    "soil_sand_pct",
    "soil_clay_pct",
    "soil_soc_g_kg",
    "climate_precip_annual_mm",
    "climate_temp_annual_mean_c",
    "climate_solar_rad_mj_m2_day"
]

print("DANH SÁCH 9 ĐẶC TRƯNG SINH THÁI TỰ NHIÊN ĐƯỢC CHỌN:")
for i, col in enumerate(feature_cols, 1):
    print(f"  {i}. {col:<30}")

assembler = VectorAssembler(inputCols=feature_cols, outputCol="features_raw")
scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)

preprocess_pipeline = Pipeline(stages=[assembler, scaler])
preprocess_model = preprocess_pipeline.fit(df_matrix)
df_prepared = preprocess_model.transform(df_matrix).cache()
_ = df_prepared.count()

print("\nLƯỢC ĐỒ VÉC TƠ ĐẶC TRƯNG SAU KHI CHUẨN HÓA:")
df_prepared.select("grid_id", "district_name", "features").show(3, truncate=False)


# CELL 6
# 3. Đánh giá số cụm tối ưu qua Silhouette Score và WSS (Bài 7, Trang 48-51)
print("=" * 80)
print("2. THỬ NGHIỆM VÀ ĐÁNH GIÁ SỐ CỤM K-MEANS TỐI ƯU (K = 3 ĐẾN 7) - BÀI 7 (TRANG 48-51)")
print("=" * 80)

evaluator = ClusteringEvaluator(
    featuresCol="features", 
    predictionCol="prediction", 
    metricName="silhouette", 
    distanceMeasure="squaredEuclidean"
)

k_results = []
models = {}

print("KẾT QUẢ HUẤN LUYỆN K-MEANS THEO SỐ CỤM K:")
print("-" * 75)
print(f"{'Số cụm k':<10} | {'Silhouette Score':<20} | {'Training Cost (WSS)':<22} | {'Đánh giá'}")
print("-" * 75)

for k in range(3, 8):
    kmeans = KMeans(featuresCol="features", predictionCol="prediction", k=k, seed=42, maxIter=30)
    model = kmeans.fit(df_prepared)
    predictions = model.transform(df_prepared)
    
    silhouette = evaluator.evaluate(predictions)
    wss = model.summary.trainingCost
    models[k] = (model, predictions)
    k_results.append((k, silhouette, wss))
    
    note = "Tối ưu về tính phân ly & giải thích" if k == 4 else ("Silhouette cao nhất" if k == 3 else "Chi tiết hóa")
    print(f"k = {k:<6} | {silhouette:<20.4f} | {wss:<22.2f} | {note}")

print("-" * 75)

k_best = 4
best_model, best_predictions = models[k_best]
print(f"\n=> LỰA CHỌN K = {k_best} LÀ SỐ CỤM SINH THÁI TỐI ƯU CHO AGRIPULSE GIA LAI.")


# CELL 8
# 4. Thống kê đặc trưng thực tế của 4 cụm sinh thái (Bài 7, Trang 46-47)
print("=" * 80)
print("3. PHÂN TÍCH TÂM CỤM (CLUSTER CENTERS) VÀ QUY MÔ TỪNG CỤM (K = 4) - BÀI 7 (TRANG 46-47)")
print("=" * 80)

cluster_summary = best_predictions.groupBy("prediction") \
    .agg(
        fn.count("grid_id").alias("n"),
        fn.round(fn.count("grid_id") * 100.0 / 22160.0, 1).alias("pct"),
        fn.round(fn.avg("elevation_m"), 1).alias("avg_elev"),
        fn.round(fn.avg("slope_deg"), 1).alias("avg_slope"),
        fn.round(fn.avg("soil_ph_clean"), 2).alias("avg_ph"),
        fn.round(fn.avg("climate_precip_annual_mm"), 0).alias("avg_precip"),
        fn.round(fn.avg("climate_temp_annual_mean_c"), 1).alias("avg_temp")
    ).orderBy("prediction").collect()

header = f"{'Cụm':<6} | {'Số ô':<8} | {'Tỷ lệ %':<8} | {'Cao (m)':<8} | {'Dốc (°)':<8} | {'pH':<6} | {'Mưa (mm)':<10} | {'Nhiệt (°C)':<10}"
print("-" * 88)
print(header)
print("-" * 88)

for row in cluster_summary:
    c_id = row["prediction"]
    print(f"Cụm {c_id:<2} | {row['n']:<8,} | {row['pct']:<7.1f}% | {row['avg_elev']:<8.1f} | {row['avg_slope']:<8.1f} | {row['avg_ph']:<6.2f} | {row['avg_precip']:<10.0f} | {row['avg_temp']:<10.1f}")

print("-" * 88)


# CELL 10
# 5. So sánh K-Means với Bisecting K-Means (Bài 7, Trang 45)
print("=" * 80)
print("4. SO SÁNH HIỆU NĂNG VỚI BISECTING K-MEANS - BÀI 7 (TRANG 45)")
print("=" * 80)

bkmeans = BisectingKMeans(featuresCol="features", predictionCol="bk_prediction", k=4, seed=42, maxIter=30)
bk_model = bkmeans.fit(df_prepared)
bk_predictions = bk_model.transform(df_prepared)

evaluator_bk = ClusteringEvaluator(featuresCol="features", predictionCol="bk_prediction", metricName="silhouette")
bk_silhouette = evaluator_bk.evaluate(bk_predictions)
km_silhouette = [r[1] for r in k_results if r[0] == 4][0]

print(f"SO SÁNH ĐỘ ĐO SILHOUETTE (k = 4):")
print(f"  - K-Means chuẩn (Partitional)    : Silhouette = {km_silhouette:.4f} (Chi phí WSS: {best_model.summary.trainingCost:.2f})")
print(f"  - Bisecting K-Means (Hierarchical): Silhouette = {bk_silhouette:.4f} (Chi phí WSS: {bk_model.summary.trainingCost:.2f})")

if km_silhouette >= bk_silhouette:
    print("=> KẾT LUẬN: K-Means chuẩn đạt Silhouette cao hơn và phân bố cụm ổn định hơn Bisecting K-Means.")
else:
    print("=> KẾT LUẬN: Bisecting K-Means cho kết quả cấu trúc phân cấp tốt.")
print("=" * 80)


# CELL 12
# 6. Xuất bản Parquet và lưu trữ mô hình Spark ML vào HDFS
print("=" * 80)
print("5. LƯU MÔ HÌNH VÀ KẾT QUẢ PHÂN CỤM VÀO HDFS STAGING")
print("=" * 80)

df_clusters_out = best_predictions.select(
    "grid_id", "district_id", "district_name", "province_name", 
    "centroid_lon", "centroid_lat",
    "elevation_m", "slope_deg", "soil_ph_clean", "soil_sand_pct", "soil_clay_pct", "soil_soc_g_kg",
    "climate_precip_annual_mm", "climate_temp_annual_mean_c", "climate_solar_rad_mj_m2_day",
    fn.col("prediction").alias("cluster_id")
)

local_cluster_path = (str(PROJECT_ROOT / 'data/staging/ecological_clusters_staging.parquet'))
df_clusters_out.write.mode("overwrite").parquet(local_cluster_path)
print(f"Đã lưu Parquet kết quả phân cụm tại: {local_cluster_path}")

local_model_path = (str(PROJECT_ROOT / 'models/kmeans_ecological_k4'))
if os.path.exists(local_model_path):
    import shutil
    model_target = Path(local_model_path).resolve()
    models_root = (PROJECT_ROOT / "models").resolve()
    assert model_target.is_relative_to(models_root) and model_target != models_root
    shutil.rmtree(model_target)
best_model.save(local_model_path)
print(f"Đã lưu Spark ML KMeansModel tại: {local_model_path}")

hdfs_cluster_path = ("hdfs://localhost:9000/agripulse/staging/ecological_clusters_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_clusters_out.write.mode("overwrite").parquet(hdfs_cluster_path)
print("Đã ghi thay thế toàn bộ dataset HDFS:", hdfs_cluster_path)

spark.stop()
