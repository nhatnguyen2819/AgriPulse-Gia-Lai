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

# 1. Khởi tạo SparkSession và nạp dữ liệu từ HDFS Staging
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
from pyspark.sql.functions import skewness, kurtosis
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_03_02_KhamPha_TuongQuan_PhanPhoi") \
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
df_soil = spark.read.parquet(f"{hdfs_base}/soilgrids_1km_staging.parquet")
df_gaez = spark.read.parquet(f"{hdfs_base}/gaez_1km_staging.parquet")

# Hợp nhất DataFrame phục vụ EDA
df_full = df_grid.select("grid_id", "district_name", "province_name", "centroid_lat", "centroid_lon") \
                 .join(df_terrain.select("grid_id", "elevation_mean_m", "slope_mean_deg"), "grid_id") \
                 .join(df_soil.select("grid_id", "phh2o_0_15cm_pH", "sand_0_15cm_pct", "clay_0_15cm_pct", "soc_0_15cm_g_kg", "cec_0_15cm_cmolc_kg"), "grid_id") \
                 .join(df_gaez.select("grid_id", "mze_yield_rainfed_kgha", "peanut_yield_rainfed_kgha"), "grid_id")

assert df_grid.count() == df_grid.select("grid_id").distinct().count()
assert df_full.count() == df_grid.count(), "Join EDA làm nhân hoặc mất hàng"
assert df_full.select("grid_id").distinct().count() == df_grid.count()

print(f"Hợp nhất thành công DataFrame EDA: {df_full.count():,} ô lưới x {len(df_full.columns)} thuộc tính")
print("=" * 80)


# CELL 4
# 2. Thống kê mô tả tổng quan với describe() (Bài 6, Trang 26)
print("=" * 80)
print("1. THỐNG KÊ MÔ TẢ TỔNG QUAN (DESCRIPTIVE STATISTICS) - BÀI 6 (TRANG 21-26)")
print("=" * 80)

eda_numeric_cols = [
    "elevation_mean_m", "slope_mean_deg", 
    "phh2o_0_15cm_pH", "sand_0_15cm_pct", "clay_0_15cm_pct", "soc_0_15cm_g_kg",
    "mze_yield_rainfed_kgha", "peanut_yield_rainfed_kgha"
]

print("BẢNG THỐNG KÊ MÔ TẢ ĐỊA HÌNH VÀ THỔ NHƯỠNG (describe):")
df_full.select(eda_numeric_cols[:4]).describe().show(truncate=False)

print("BẢNG THỐNG KÊ MÔ TẢ ĐẤT ĐAI VÀ NĂNG SUẤT TIỀM NĂNG GAEZ (describe):")
df_full.select(eda_numeric_cols[4:]).describe().show(truncate=False)


# CELL 6
# 3. Tính độ lệch và độ nhọn bằng hàm chuẩn của giảng viên (BTH9, Trang 24)
print("=" * 80)
print("2. TÍNH ĐỘ LỆCH (SKEWNESS) VÀ ĐỘ NHỌN (KURTOSIS) - BÀI 6 (TRANG 27-32) & BTH9 (TRANG 24)")
print("=" * 80)

skew_dict = {c: "skewness" for c in eda_numeric_cols}
df_skewness = df_full.agg(skew_dict)

print("ĐỘ LỆCH (SKEWNESS) CỦA CÁC BIẾN NÔNG HỌC:")
print("(Skew > 0: Lệch phải / Đuôi dài bên phải; Skew < 0: Lệch trái; Skew ≈ 0: Đối xứng chuẩn)")
print("-" * 80)
df_skewness.show(vertical=True, truncate=False)

kurt_exprs = [kurtosis(c).alias(c + "_kurtosis") for c in eda_numeric_cols]
df_kurtosis = df_full.select(*kurt_exprs)

print("ĐỘ NHỌN (KURTOSIS) CỦA CÁC BIẾN NÔNG HỌC:")
print("(Kurtosis > 3: Phân phối nhọn nhọn hơn chuẩn Leptokurtic; Kurtosis < 3: Phân phối dẹt Platykurtic)")
print("-" * 80)
df_kurtosis.show(vertical=True, truncate=False)


# CELL 8
# 4. Xây dựng ma trận tương quan đa chiều (Bài 6, Trang 34 & BTH9, Trang 28)
print("=" * 80)
print("3. MA TRẬN HỆ SỐ TƯƠNG QUAN PEARSON (CORRELATION MATRIX) - BÀI 6 (TRANG 33-34) & BTH9 (TRANG 28)")
print("=" * 80)

target_cols = [
    ("elevation_mean_m", "Độ cao (m)"),
    ("slope_mean_deg", "Độ dốc (deg)"),
    ("phh2o_0_15cm_pH", "pH đất"),
    ("soc_0_15cm_g_kg", "Hữu cơ SOC"),
    ("clay_0_15cm_pct", "Tỷ lệ sét (%)"),
    ("mze_yield_rainfed_kgha", "Năng suất ngô"),
    ("peanut_yield_rainfed_kgha", "Năng suất lạc")
]

print("MA TRẬN TƯƠNG QUAN PEARSON GIỮA CÁC YẾU TỐ SINH THÁI VÀ NĂNG SUẤT CÂY TRỒNG:")
header_row = f"{'Biến số':<22} | " + " | ".join([f"{col[1][:10]:<10}" for col in target_cols])
print("-" * len(header_row))
print(header_row)
print("-" * len(header_row))

for c1, label1 in target_cols:
    row_vals = []
    for c2, label2 in target_cols:
        r = df_full.stat.corr(c1, c2)
        row_vals.append(f"{r:>10.3f}")
    print(f"{label1:<22} | " + " | ".join(row_vals))

print("-" * len(header_row))
print("\nNHẬN XÉT QUAN HỆ NÔNG HỌC TỪ HỆ SỐ TƯƠNG QUAN:")

for left, right in [("elevation_mean_m", "mze_yield_rainfed_kgha"), ("slope_mean_deg", "mze_yield_rainfed_kgha"), ("phh2o_0_15cm_pH", "mze_yield_rainfed_kgha")]:
    print(left, "vs", right, "Pearson r =", df_full.stat.corr(left, right))
print("Tương quan không chứng minh quan hệ nhân quả; nhãn năng suất là GAEZ mô phỏng.")


# CELL 10
# 5. So sánh tương quan giữa tiểu vùng Tây Nguyên và Duyên hải (BTH9, Trang 23)
print("=" * 80)
print("4. SO SÁNH TƯƠNG QUAN NÔNG HỌC GIỮA HAI TIỂU VÙNG ĐÔNG - TÂY GIA LAI (BÀI 6, TRANG 34)")
print("=" * 80)

df_tay = df_full.filter(fn.col("province_name") == "Gia Lai")
df_dong = df_full.filter(fn.col("province_name") == "Bình Định")

print(f"Số lượng ô lưới Tiểu vùng Tây (Tây Nguyên): {df_tay.count():,} ô")
print(f"Số lượng ô lưới Tiểu vùng Đông (Duyên hải) : {df_dong.count():,} ô")

corr_tay_elev_yield = df_tay.stat.corr("elevation_mean_m", "mze_yield_rainfed_kgha")
corr_dong_elev_yield = df_dong.stat.corr("elevation_mean_m", "mze_yield_rainfed_kgha")

corr_tay_slope_yield = df_tay.stat.corr("slope_mean_deg", "mze_yield_rainfed_kgha")
corr_dong_slope_yield = df_dong.stat.corr("slope_mean_deg", "mze_yield_rainfed_kgha")

corr_tay_ph_yield = df_tay.stat.corr("phh2o_0_15cm_pH", "mze_yield_rainfed_kgha")
corr_dong_ph_yield = df_dong.stat.corr("phh2o_0_15cm_pH", "mze_yield_rainfed_kgha")

print("\nSO SÁNH HỆ SỐ TƯƠNG QUAN GIỮA HAI VÙNG ĐỊA LÝ:")
print("-" * 75)
print(f"{'Mối quan hệ tương quan':<35} | {'Tây Gia Lai (Tây Nguyên)':<22} | {'Đông Gia Lai (Bình Định)':<22}")
print("-" * 75)
print(f"{'Độ cao vs Năng suất ngô':<35} | {corr_tay_elev_yield:>22.3f} | {corr_dong_elev_yield:>22.3f}")
print(f"{'Độ dốc vs Năng suất ngô':<35} | {corr_tay_slope_yield:>22.3f} | {corr_dong_slope_yield:>22.3f}")
print(f"{'pH đất vs Năng suất ngô':<35} | {corr_tay_ph_yield:>22.3f} | {corr_dong_ph_yield:>22.3f}")
print("-" * 75)


# CELL 12
# 6. Biểu đồ tần suất Histogram trong PySpark (Bài 6, Trang 39 & BTH9, Trang 25)
print("=" * 80)
print("5. PHÂN TÍCH BIỂU ĐỒ TẦN SUẤT (HISTOGRAM) PYSPARK - BÀI 6 (TRANG 37-41) & BTH9 (TRANG 25)")
print("=" * 80)

# 1. Histogram độ cao địa hình (10 bins)
rdd_elev = df_full.select("elevation_mean_m").filter(fn.col("elevation_mean_m").isNotNull()) \
                  .rdd.map(lambda row: float(row[0]))
hist_elev = rdd_elev.histogram(10)

bins_elev, counts_elev = hist_elev
print("PHÂN PHỐI TẦN SUẤT ĐỘ CAO ĐỊA HÌNH (ELEVATION HISTOGRAM - 10 BINS):")
print("-" * 70)
print(f"{'Khoảng độ cao (m)':<25} | {'Số ô lưới':<12} | {'Tỷ lệ %':<10} | {'Biểu đồ thanh ASCII':<20}")
print("-" * 70)
max_c = max(counts_elev) if counts_elev else 1
for i in range(len(counts_elev)):
    range_str = f"[{bins_elev[i]:.0f} - {bins_elev[i+1]:.0f} m)"
    cnt = counts_elev[i]
    pct = cnt * 100.0 / 22160.0
    bar = "█" * int((cnt / max_c) * 20)
    print(f"{range_str:<25} | {cnt:<12,} | {pct:<9.2f}% | {bar}")
print("-" * 70)

# 2. Histogram pH đất (10 bins)
rdd_ph = df_full.select("phh2o_0_15cm_pH").filter(fn.col("phh2o_0_15cm_pH").isNotNull()) \
                .rdd.map(lambda row: float(row[0]))
hist_ph = rdd_ph.histogram(10)

bins_ph, counts_ph = hist_ph
print("\nPHÂN PHỐI TẦN SUẤT ĐỘ CHUA ĐẤT (SOIL pH HISTOGRAM - 10 BINS):")
print("-" * 70)
print(f"{'Khoảng pH':<25} | {'Số ô lưới':<12} | {'Tỷ lệ %':<10} | {'Biểu đồ thanh ASCII':<20}")
print("-" * 70)
max_c_ph = max(counts_ph) if counts_ph else 1
for i in range(len(counts_ph)):
    range_str = f"[{bins_ph[i]:.2f} - {bins_ph[i+1]:.2f})"
    cnt = counts_ph[i]
    pct = cnt * 100.0 / 22160.0
    bar = "█" * int((cnt / max_c_ph) * 20)
    print(f"{range_str:<25} | {cnt:<12,} | {pct:<9.2f}% | {bar}")
print("-" * 70)


# Verify the plotted frequencies against the actual non-null populations.
assert sum(counts_elev) == rdd_elev.count()
assert sum(counts_ph) == rdd_ph.count()
import matplotlib.pyplot as plt
figure, axes = plt.subplots(1, 2, figsize=(11, 4))
for ax, edges, counts, label in [(axes[0], bins_elev, counts_elev, "Elevation (m)"), (axes[1], bins_ph, counts_ph, "Soil pH")]:
    widths = [edges[i+1]-edges[i] for i in range(len(counts))]
    ax.bar(edges[:-1], counts, width=widths, align="edge", edgecolor="white")
    ax.set_xlabel(label)
    ax.set_ylabel("Grid cells")
figure.tight_layout()
plot_dir = PROJECT_ROOT / "reports/notebook_audit_figures"
plot_dir.mkdir(parents=True, exist_ok=True)
figure.savefig(plot_dir / "eda_histograms.png", dpi=150)
plt.show()
plt.close(figure)

spark.stop()
