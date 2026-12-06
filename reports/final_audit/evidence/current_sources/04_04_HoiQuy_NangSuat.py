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

# 1. Khởi tạo SparkSession và Nạp Ma trận Đặc trưng từ HDFS
import os, sys, time
from datetime import datetime
from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml import Pipeline

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_04_04_HoiQuy_NangSuat") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

# Đọc Ma trận đặc trưng từ HDFS Processed Layer
hdfs_matrix_path = ("hdfs://localhost:9000/agripulse/processed/agripulse_feature_matrix_1km.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
local_matrix_path = (str(PROJECT_ROOT / 'data/processed/agripulse_feature_matrix_1km.parquet'))

df_raw = spark.read.parquet(hdfs_matrix_path)
print("Nguồn huấn luyện:", hdfs_matrix_path)

print(f"Quy mô ma trận: {df_raw.count():,} ô lưới x {len(df_raw.columns)} thuộc tính")

# CELL 4
# 2. Xây dựng Pipeline tiền xử lý và chia tập Train/Test
# Missing labels are not zero yields. Keep all rows for inference, exclude unlabeled rows from evaluation.
df_clean = df_raw

feature_cols = [
    "elevation_m", "slope_deg", "soil_ph_clean", 
    "soil_sand_pct", "soil_clay_pct", "soil_soc_g_kg", 
    "climate_precip_annual_mm", "climate_temp_annual_mean_c", "climate_solar_rad_mj_m2_day"
]

assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features")
scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)

df_assembled = assembler.transform(df_clean)
df_labeled = df_assembled.filter(fn.col("maize_potential_yield_kgha").isNotNull() & fn.col("peanut_potential_yield_kgha").isNotNull())
print("Excluded unlabeled rows from Train/Test:", df_assembled.count() - df_labeled.count())
train_raw, test_raw = df_labeled.randomSplit([0.8, 0.2], seed=42)
assert train_raw.select("grid_id").intersect(test_raw.select("grid_id")).count() == 0
scaler_model = scaler.fit(train_raw)
train_df, test_df = scaler_model.transform(train_raw), scaler_model.transform(test_raw)
df_features = scaler_model.transform(df_assembled)
print(f"Train: {train_df.count():,} | Test: {test_df.count():,}")

# CELL 6
# 3. Huấn luyện mô hình hồi quy Ngô (Linear Regression vs Random Forest)
eval_rmse = RegressionEvaluator(labelCol="maize_potential_yield_kgha", predictionCol="prediction", metricName="rmse")
eval_mae = RegressionEvaluator(labelCol="maize_potential_yield_kgha", predictionCol="prediction", metricName="mae")
eval_r2 = RegressionEvaluator(labelCol="maize_potential_yield_kgha", predictionCol="prediction", metricName="r2")

# Linear Regression
lr_maize = LinearRegression(featuresCol="features", labelCol="maize_potential_yield_kgha", maxIter=50, regParam=0.1, elasticNetParam=0.2)
lr_model_maize = lr_maize.fit(train_df)
pred_test_lr = lr_model_maize.transform(test_df)

# Random Forest
rf_maize = RandomForestRegressor(featuresCol="features", labelCol="maize_potential_yield_kgha", numTrees=50, maxDepth=8, seed=42)
rf_model_maize = rf_maize.fit(train_df)
pred_test_rf = rf_model_maize.transform(test_df)

print(f"Linear Regression R2       : {eval_r2.evaluate(pred_test_lr):.4f} | RMSE: {eval_rmse.evaluate(pred_test_lr):,.1f} kg/ha")
print(f"Random Forest Regressor R2 : {eval_r2.evaluate(pred_test_rf):.4f} | RMSE: {eval_rmse.evaluate(pred_test_rf):,.1f} kg/ha")

# CELL 8
# 4. Huấn luyện mô hình hồi quy Lạc
eval_rmse_p = RegressionEvaluator(labelCol="peanut_potential_yield_kgha", predictionCol="prediction", metricName="rmse")
eval_r2_p = RegressionEvaluator(labelCol="peanut_potential_yield_kgha", predictionCol="prediction", metricName="r2")

lr_peanut = LinearRegression(featuresCol="features", labelCol="peanut_potential_yield_kgha", maxIter=50, regParam=0.1, elasticNetParam=0.2)
lr_model_peanut = lr_peanut.fit(train_df)
pred_test_lr_p = lr_model_peanut.transform(test_df)

rf_peanut = RandomForestRegressor(featuresCol="features", labelCol="peanut_potential_yield_kgha", numTrees=50, maxDepth=8, seed=42)
rf_model_peanut = rf_peanut.fit(train_df)
pred_test_rf_p = rf_model_peanut.transform(test_df)

print(f"Linear Regression Lạc R2   : {eval_r2_p.evaluate(pred_test_lr_p):.4f} | RMSE: {eval_rmse_p.evaluate(pred_test_lr_p):,.1f} kg/ha")
print(f"Random Forest Lạc R2       : {eval_r2_p.evaluate(pred_test_rf_p):.4f} | RMSE: {eval_rmse_p.evaluate(pred_test_rf_p):,.1f} kg/ha")

# CELL 10
# 5. Đánh giá sai số không gian giữa Tây Gia Lai và Đông Gia Lai (Bình Định)
pred_all_maize = rf_model_maize.transform(df_features).select(
    "grid_id", "district_name", "province_name", 
    "maize_potential_yield_kgha", fn.round("prediction", 1).alias("pred_maize_rf_kgha")
)
pred_all_peanut = rf_model_peanut.transform(df_features).select(
    "grid_id", 
    "peanut_potential_yield_kgha", fn.round("prediction", 1).alias("pred_peanut_rf_kgha")
)

df_all_pred = pred_all_maize.join(pred_all_peanut, on="grid_id", how="inner") \
    .withColumn("maize_residual", fn.round(fn.col("pred_maize_rf_kgha") - fn.col("maize_potential_yield_kgha"), 1)) \
    .withColumn("peanut_residual", fn.round(fn.col("pred_peanut_rf_kgha") - fn.col("peanut_potential_yield_kgha"), 1))

df_all_pred.groupBy("province_name") \
    .agg(
        fn.count("grid_id").alias("cell_count"),
        fn.round(fn.avg("maize_potential_yield_kgha"), 1).alias("actual_maize_avg"),
        fn.round(fn.avg("pred_maize_rf_kgha"), 1).alias("pred_maize_avg"),
        fn.round(fn.avg("peanut_potential_yield_kgha"), 1).alias("actual_peanut_avg"),
        fn.round(fn.avg("pred_peanut_rf_kgha"), 1).alias("pred_peanut_avg")
    ).show(truncate=False)

# CELL 12
# 6. Lưu mô hình và xuất bản tệp Parquet
models_dir = (str(PROJECT_ROOT / 'models'))
rf_model_maize.write().overwrite().save(os.path.join(models_dir, "rf_regressor_maize"))
rf_model_peanut.write().overwrite().save(os.path.join(models_dir, "rf_regressor_peanut"))

out_pred_path = (str(PROJECT_ROOT / 'data/staging/crop_yield_predictions_staging.parquet'))
df_all_pred.write.mode("overwrite").parquet(out_pred_path)
print(f"Đã lưu thành công tệp dự báo năng suất tại: {out_pred_path}")

spark.stop()