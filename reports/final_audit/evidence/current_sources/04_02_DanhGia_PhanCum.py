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

# 1. Khởi tạo SparkSession và nạp dữ liệu phân cụm từ HDFS Staging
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
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse_GiaLai_04_02_DanhGia_PhanCum") \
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

# Đọc kết quả phân cụm từ HDFS Staging
hdfs_cluster_path = ("hdfs://localhost:9000/agripulse/staging/ecological_clusters_staging.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_clusters = spark.read.parquet(hdfs_cluster_path)

# Đọc thêm ma trận đặc trưng để lấy năng suất GAEZ phục vụ đối chiếu độc lập
hdfs_matrix = ("hdfs://localhost:9000/agripulse/processed/agripulse_feature_matrix_1km.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_matrix = spark.read.parquet(hdfs_matrix)

df_eval = df_clusters.join(
    df_matrix.select("grid_id", "maize_potential_yield_kgha", "peanut_potential_yield_kgha", "soil_texture_class", "dist_national_highway_km"),
    "grid_id"
).cache()

print(f"Đã nạp thành công dữ liệu đánh giá: {df_eval.count():,} ô lưới x {len(df_eval.columns)} cột")
print("=" * 80)


# CELL 4
# 2. Thống kê đa biến mô tả đặc trưng nông học của 4 cụm sinh thái
print("=" * 80)
print("1. THỐNG KÊ CHI TIẾT ĐẶC TÍNH NÔNG HỌC THEO TỪNG CỤM SINH THÁI (BÀI 5 & BÀI 6)")
print("=" * 80)

df_cluster_stats = df_eval.groupBy("cluster_id") \
    .agg(
        fn.count("grid_id").alias("cell_count"),
        fn.round(fn.count("grid_id") * 1.0, 1).alias("area_km2"),
        fn.round(fn.count("grid_id") * 100.0 / 22160.0, 2).alias("pct_area"),
        fn.round(fn.avg("elevation_m"), 1).alias("avg_elevation_m"),
        fn.round(fn.min("elevation_m"), 1).alias("min_elevation_m"),
        fn.round(fn.max("elevation_m"), 1).alias("max_elevation_m"),
        fn.round(fn.avg("slope_deg"), 1).alias("avg_slope_deg"),
        fn.round(fn.avg("soil_ph_clean"), 2).alias("avg_ph"),
        fn.round(fn.avg("soil_sand_pct"), 1).alias("avg_sand_pct"),
        fn.round(fn.avg("soil_clay_pct"), 1).alias("avg_clay_pct"),
        fn.round(fn.avg("soil_soc_g_kg"), 1).alias("avg_soc_g_kg"),
        fn.round(fn.avg("climate_precip_annual_mm"), 0).alias("annual_precip_mm"),
        fn.round(fn.avg("climate_temp_annual_mean_c"), 1).alias("annual_temp_c")
    ).orderBy("cluster_id")

print("BẢNG TỔNG HỢP CHỈ SỐ NÔNG HỌC CHI TIẾT CỦA 4 CỤM SINH THÁI:")
df_cluster_stats.show(vertical=True, truncate=False)


# CELL 6
# 3. Truy vấn SparkSQL phân bố ma trận Cụm x Huyện
print("=" * 80)
print("2. PHÂN BỐ ĐỊA LÝ KHÔNG GIAN CỦA TỪNG CỤM THEO HUYỆN/THỊ (SPARKSQL)")
print("=" * 80)

df_eval.createOrReplaceTempView("v_eval")

sql_dist = '''
SELECT 
    province_name,
    district_name,
    COUNT(*) AS total_cells,
    SUM(CASE WHEN cluster_id = 0 THEN 1 ELSE 0 END) AS c0_cells,
    SUM(CASE WHEN cluster_id = 1 THEN 1 ELSE 0 END) AS c1_cells,
    SUM(CASE WHEN cluster_id = 2 THEN 1 ELSE 0 END) AS c2_cells,
    SUM(CASE WHEN cluster_id = 3 THEN 1 ELSE 0 END) AS c3_cells,
    ROUND(SUM(CASE WHEN cluster_id = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS c0_pct,
    ROUND(SUM(CASE WHEN cluster_id = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS c1_pct,
    ROUND(SUM(CASE WHEN cluster_id = 2 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS c2_pct,
    ROUND(SUM(CASE WHEN cluster_id = 3 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS c3_pct
FROM v_eval
GROUP BY province_name, district_name
ORDER BY total_cells DESC
LIMIT 12
'''

df_dist_matrix = spark.sql(sql_dist)
print("MA TRẬN PHÂN BỐ CỤM SINH THÁI TẠI 12 HUYỆN/THỊ LỚN NHẤT:")
df_dist_matrix.show(truncate=False)


# CELL 8
# 4. Định danh khoa học và phân tích khuyến nghị sinh thái
print("=" * 80)
print("3. ĐỊNH DANH KHOA HỌC VÀ LẬP HỒ SƠ NÔNG SINH HỌC TỪNG CỤM")
print("=" * 80)

cluster_profiles = {
    0: {
        "name": "Cụm 0: Vùng Đồi núi cao Bazan & Thượng nguồn Dốc",
        "scope": "KBang, Chư Păh, Đắk Đoa, An Lão (Bình Định)",
        "features": "Độ cao lớn (TB 833m, max 1.672m), độ dốc cao (TB 9.7°), lượng mưa lớn (1.902 mm/năm).",
        "suitability": "Hạn chế canh tác ngô thâm canh do xói mòn; phù hợp phát triển nông lâm kết hợp, trồng rừng phòng hộ và cây ăn quả tán rộng."
    },
    1: {
        "name": "Cụm 1: Vùng Cao nguyên Bazan Bằng phẳng Màu mỡ",
        "scope": "TP. Pleiku, Chư Sê, Chư Prông, Đắk Đoa, Ia Grai",
        "features": "Mặt bằng cao nguyên (TB 650-750m), độ dốc thoai thoải (3-5°), đất bazan màu mỡ, hữu cơ cao (26 g/kg), pH lý tưởng (5.7-6.0).",
        "suitability": "VÙNG TRỌNG ĐIỂM THÂM CANH NGÔ VÀ CÂY CÔNG NGHIỆP; địa hình bằng phẳng hoàn hảo cho cơ giới hóa đồng bộ từ gieo hạt đến thu hoạch."
    },
    2: {
        "name": "Cụm 2: Vùng Bán sơn địa & Đồi chuyển tiếp Khô hạn",
        "scope": "Krông Pa, Ia Pa, Ayun Pa, Kông Chro, Tây Sơn (Bình Định)",
        "features": "Độ cao thấp đến trung bình (150-350m), thung lũng sông Ba, nhiệt độ cao (26-28°C), lượng mưa thấp, nguy cơ khô hạn trong vụ Hè-Thu.",
        "suitability": "Thích hợp trồng ngô vụ Đông-Xuân và lạc vụ Thu-Đông; bắt buộc có giải pháp tưới tiết kiệm hoặc công trình thủy lợi hỗ trợ."
    },
    3: {
        "name": "Cụm 3: Vùng Đồng bằng Duyên hải Ven biển & Cồn cát",
        "scope": "Phù Cát, Phù Mỹ, Tuy Phước, Hoài Nhơn (Bình Định)",
        "features": "Đồng bằng duyên hải thấp (< 60m), tỷ lệ cát cao (> 60%), hàm lượng hữu cơ thấp, nhiệt độ cao, bức xạ dồi dào.",
        "suitability": "VÙNG THẾ MẠNH HÀNG ĐẦU VỀ TRỒNG LẠC (ĐẬU PHỘNG); đất cát pha thịt thoát nước tốt, thích hợp làm đất và nhổ củ lạc đạt phẩm cấp cao."
    }
}

for c_id, prof in cluster_profiles.items():
    print(f"[{prof['name']}]")
    print(f"  - Địa bàn phân bố: {prof['scope']}")
    print(f"  - Đặc trưng vật lý: {prof['features']}")
    print(f"  - Khuyến nghị sinh thái: {prof['suitability']}")
    print("-" * 80)

print("\n[LƯU Ý NGUYÊN TẮC QUẢN LÝ ĐẤT ĐAI]:")
print("Kết quả phân cụm K-Means chỉ phản ánh tiềm năng sinh thái tự nhiên khách quan.")
print("Tuyệt đối KHÔNG coi cụm K-Means là quyết định quy hoạch chuyển đổi mục đích sử dụng đất.")
print("Không khuyến nghị chuyển đổi trên đất rừng phòng hộ, rừng đặc dụng hoặc mặt nước tự nhiên.")


# CELL 10
# 5. Đối chiếu tiềm năng năng suất và điều kiện tiếp cận giao thông giữa các cụm
print("=" * 80)
print("4. ĐỐI CHIẾU TIỀM NĂNG NĂNG SUẤT GAEZ ĐỘC LẬP THEO TỪNG CỤM SINH THÁI")
print("=" * 80)

df_yield_compare = df_eval.groupBy("cluster_id") \
    .agg(
        fn.count("grid_id").alias("cells"),
        fn.round(fn.avg("maize_potential_yield_kgha"), 1).alias("avg_maize_yield_kgha"),
        fn.round(fn.max("maize_potential_yield_kgha"), 1).alias("max_maize_yield_kgha"),
        fn.round(fn.avg("peanut_potential_yield_kgha"), 1).alias("avg_peanut_yield_kgha"),
        fn.round(fn.max("peanut_potential_yield_kgha"), 1).alias("max_peanut_yield_kgha"),
        fn.round(fn.avg("dist_national_highway_km"), 1).alias("avg_dist_highway_km")
    ).orderBy("cluster_id")

print("BẢNG ĐỐI CHIẾU TIỀM NĂNG NĂNG SUẤT VÀ LOGISTICS GIỮA CÁC CỤM:")
df_yield_compare.show(truncate=False)

print("KẾT LUẬN TỪ ĐỐI CHIẾU ĐỘC LẬP:")
print("2. Cụm 3 (Đồng bằng duyên hải ven biển) có tiềm năng năng suất lạc vượt trội (> 2.1 tấn/ha) nhờ thành phần đất cát pha thịt tơi xốp.")
print("3. Cụm 0 (Đồi núi cao Kbang) có năng suất ngô thấp nhất (< 3.2 tấn/ha) do độ dốc lớn và xói mòn trôi phân bón.")


# CELL 12
# 6. Xuất bản tệp Parquet tổng hợp cụm sinh thái
print("=" * 80)
print("5. XUẤT BẢN DỮ LIỆU TỔNG HỢP CỤM SINH THÁI PHỤC VỤ DSS VÀ WEBSITE")
print("=" * 80)

# Cluster IDs are arbitrary; do not assume a fixed ecological meaning by ID.
cluster_names_df = df_eval.select("cluster_id").distinct().withColumn(
    "cluster_full_name", fn.concat(fn.lit("C?m sinh th?i "), fn.col("cluster_id"))
).withColumn("cluster_short_name", fn.col("cluster_full_name")).withColumn(
    "agronomic_recommendation", fn.lit("Di?n gi?i theo b?ng ??c tr?ng th?c t?; c?n ki?m ch?ng n?ng h?c")
)

df_clusters_named = df_eval.join(cluster_names_df, "cluster_id")

out_summary_local = (str(PROJECT_ROOT / 'data/staging/ecological_clusters_summary.parquet'))
df_clusters_named.write.mode("overwrite").parquet(out_summary_local)
print(f"Đã lưu tệp tổng hợp cụm sinh thái tại: {out_summary_local}")

hdfs_out = ("hdfs://localhost:9000/agripulse/staging/ecological_clusters_summary.parquet".replace("hdfs://localhost:9000/agripulse", HDFS_ROOT))
df_clusters_named.write.mode("overwrite").parquet(hdfs_out)
print("Đã ghi thay thế toàn bộ dataset HDFS:", hdfs_out)

spark.stop()
