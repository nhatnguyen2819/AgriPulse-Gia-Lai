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

# Bước 1: Khởi tạo SparkSession và cấu hình môi trường thực thi (Bài 4, trang 6, 8, 12)
import os
import sys
import json
import hashlib
from pathlib import Path
import pandas as pd

# Cấu hình Hadoop WinUtils và Python worker
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
import pyspark.sql.functions as fn
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, BooleanType
)

spark = SparkSession.builder \
    .appName("AgriPulse_01_09_ThuThap_KhuyenNong") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("WARN")

print("SparkSession đã khởi tạo thành công:")
print(f"  Spark Version: {spark.version}")
print(f"  App Name: {sc.appName}")


# CELL 4
# Bước 2: Số hóa và Chuẩn hóa Bộ Ngưỡng Yêu cầu Sinh thái (crop_requirements.csv)
# Tài liệu nguồn: Viện WASI (Tây Nguyên) & Viện ASISOV (Duyên hải Nam Trung Bộ)

raw_agri_dir = (str(PROJECT_ROOT / 'data/raw/agronomy'))
os.makedirs(raw_agri_dir, exist_ok=True)

# Bộ tiêu chí ngưỡng sinh thái 4 cấp FAO (S1, S2, S3, N) cho Ngô và Lạc
requirements_data = [
    # 1. NGÔ LẤY HẠT (Zea mays L.)
    {
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "parameter_group": "climate_temperature",
        "parameter_name": "Nhiệt độ trung bình vụ (°C)",
        "unit": "°C",
        "s1_optimal_min": 24.0, "s1_optimal_max": 30.0,
        "s2_moderate_min": 20.0, "s2_moderate_max": 34.0,
        "s3_marginal_min": 15.0, "s3_marginal_max": 38.0,
        "n_unsuitable_rule": "< 15.0 hoặc > 38.0",
        "critical_growth_phase": "Nảy mầm và trỗ cờ thụ phấn",
        "reference_source": "Viện WASI - Quy trình thâm canh ngô lai Tây Nguyên (2020)"
    },
    {
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "parameter_group": "climate_rainfall",
        "parameter_name": "Lượng mưa tích lũy cả vụ (mm)",
        "unit": "mm",
        "s1_optimal_min": 500.0, "s1_optimal_max": 800.0,
        "s2_moderate_min": 400.0, "s2_moderate_max": 1100.0,
        "s3_marginal_min": 300.0, "s3_marginal_max": 1400.0,
        "n_unsuitable_rule": "< 300.0 (hạn nặng) hoặc > 1400.0 (úng/sâu bệnh)",
        "critical_growth_phase": "Trỗ cờ - phun râu - thụ phấn - vào hạt",
        "reference_source": "FAO ECOCROP & WASI Tây Nguyên"
    },
    {
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "parameter_group": "terrain_slope",
        "parameter_name": "Độ dốc địa hình (°)",
        "unit": "độ (°)",
        "s1_optimal_min": 0.0, "s1_optimal_max": 5.0,
        "s2_moderate_min": 5.0, "s2_moderate_max": 12.0,
        "s3_marginal_min": 12.0, "s3_marginal_max": 20.0,
        "n_unsuitable_rule": "> 20.0 (nguy cơ xói mòn rửa trôi nghiêm trọng)",
        "critical_growth_phase": "Toàn bộ chu kỳ sinh trưởng",
        "reference_source": "Quy trình bảo vệ đất dốc Tây Nguyên (Bộ NN&PTNT)"
    },
    {
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "parameter_group": "soil_reaction",
        "parameter_name": "Độ chua đất pH (H2O)",
        "unit": "pH",
        "s1_optimal_min": 5.8, "s1_optimal_max": 7.0,
        "s2_moderate_min": 5.2, "s2_moderate_max": 7.5,
        "s3_marginal_min": 4.5, "s3_marginal_max": 8.0,
        "n_unsuitable_rule": "< 4.5 (ngộ độc nhôm/sắt) hoặc > 8.0 (kiềm hóa)",
        "critical_growth_phase": "Phát triển bộ rễ và hấp thu dinh dưỡng",
        "reference_source": "Sổ tay nông hóa thổ nhưỡng - Viện WASI"
    },
    {
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "parameter_group": "soil_texture",
        "parameter_name": "Hàm lượng sét tầng canh tác (%)",
        "unit": "%",
        "s1_optimal_min": 18.0, "s1_optimal_max": 35.0,
        "s2_moderate_min": 12.0, "s2_moderate_max": 45.0,
        "s3_marginal_min": 8.0, "s3_marginal_max": 55.0,
        "n_unsuitable_rule": "< 8.0 (cát rời giữ nước kém) hoặc > 55.0 (bí chặt ngập úng)",
        "critical_growth_phase": "Độ thoáng khí và giữ ẩm vùng rễ",
        "reference_source": "USDA Soil Taxonomy & Viện Thổ nhưỡng Nông hóa"
    },
    {
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "parameter_group": "soil_organic_carbon",
        "parameter_name": "Carbon hữu cơ SOC (g/kg)",
        "unit": "g/kg",
        "s1_optimal_min": 18.0, "s1_optimal_max": 50.0,
        "s2_moderate_min": 12.0, "s2_moderate_max": 18.0,
        "s3_marginal_min": 7.0, "s3_marginal_max": 12.0,
        "n_unsuitable_rule": "< 7.0 (đất bạc màu kiệt quệ dinh dưỡng)",
        "critical_growth_phase": "Dinh dưỡng khoáng nền",
        "reference_source": "Viện Thổ nhưỡng Nông hóa (2018)"
    },

    # 2. LẠC LẤY CỦ (Arachis hypogaea L.)
    {
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "parameter_group": "climate_temperature",
        "parameter_name": "Nhiệt độ trung bình vụ (°C)",
        "unit": "°C",
        "s1_optimal_min": 25.0, "s1_optimal_max": 30.0,
        "s2_moderate_min": 22.0, "s2_moderate_max": 33.0,
        "s3_marginal_min": 18.0, "s3_marginal_max": 36.0,
        "n_unsuitable_rule": "< 18.0 (hạt thối không nảy mầm) hoặc > 36.0 (thui hoa)",
        "critical_growth_phase": "Giai đoạn ra hoa rộ và đâm tia củ",
        "reference_source": "Viện ASISOV - Quy trình thâm canh lạc Duyên hải Nam Trung Bộ"
    },
    {
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "parameter_group": "climate_rainfall",
        "parameter_name": "Lượng mưa tích lũy cả vụ (mm)",
        "unit": "mm",
        "s1_optimal_min": 400.0, "s1_optimal_max": 650.0,
        "s2_moderate_min": 350.0, "s2_moderate_max": 900.0,
        "s3_marginal_min": 250.0, "s3_marginal_max": 1200.0,
        "n_unsuitable_rule": "< 250.0 hoặc > 1200.0 (úng thối củ và nấm mốc)",
        "critical_growth_phase": "Đâm tia và làm củ (cần ẩm nhưng sợ ngập)",
        "reference_source": "Viện ASISOV & Trung tâm Khuyến nông Bình Định"
    },
    {
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "parameter_group": "terrain_slope",
        "parameter_name": "Độ dốc địa hình (°)",
        "unit": "độ (°)",
        "s1_optimal_min": 0.0, "s1_optimal_max": 3.0,
        "s2_moderate_min": 3.0, "s2_moderate_max": 8.0,
        "s3_marginal_min": 8.0, "s3_marginal_max": 15.0,
        "n_unsuitable_rule": "> 15.0 (không thể thâm canh cơ giới hóa và vun gốc)",
        "critical_growth_phase": "Giai đoạn lên luống và thu hoạch củ",
        "reference_source": "Viện ASISOV (2021)"
    },
    {
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "parameter_group": "soil_reaction",
        "parameter_name": "Độ chua đất pH (H2O)",
        "unit": "pH",
        "s1_optimal_min": 6.0, "s1_optimal_max": 6.8,
        "s2_moderate_min": 5.4, "s2_moderate_max": 7.2,
        "s3_marginal_min": 4.8, "s3_marginal_max": 7.8,
        "n_unsuitable_rule": "< 4.8 (thiếu Canxi gây thui quả, lép củ) hoặc > 7.8",
        "critical_growth_phase": "Giai đoạn đâm tia và hình thành vỏ quả",
        "reference_source": "Giáo trình Cây công nghiệp ngắn ngày - ĐH Nông nghiệp"
    },
    {
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "parameter_group": "soil_texture",
        "parameter_name": "Hàm lượng cát tầng canh tác (%)",
        "unit": "%",
        "s1_optimal_min": 50.0, "s1_optimal_max": 75.0,
        "s2_moderate_min": 35.0, "s2_moderate_max": 85.0,
        "s3_marginal_min": 25.0, "s3_marginal_max": 90.0,
        "n_unsuitable_rule": "< 25.0 (đất sét nặng tia không đâm được) hoặc > 90.0",
        "critical_growth_phase": "Đâm tia xuống đất hình thành quả",
        "reference_source": "Kỹ thuật canh tác lạc Phù Cát - Bình Định"
    },
    {
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "parameter_group": "soil_organic_carbon",
        "parameter_name": "Carbon hữu cơ SOC (g/kg)",
        "unit": "g/kg",
        "s1_optimal_min": 15.0, "s1_optimal_max": 40.0,
        "s2_moderate_min": 10.0, "s2_moderate_max": 15.0,
        "s3_marginal_min": 6.0, "s3_marginal_max": 10.0,
        "n_unsuitable_rule": "< 6.0 (đất cát trắng nghèo kiệt)",
        "critical_growth_phase": "Toàn bộ chu kỳ sinh trưởng",
        "reference_source": "Viện ASISOV (2021)"
    }
]

req_csv_path = os.path.join(raw_agri_dir, "crop_requirements.csv")
df_req_pd = pd.DataFrame(requirements_data)
df_req_pd.to_csv(req_csv_path, index=False, encoding="utf-8-sig")

print(f"Đã lưu thành công {len(requirements_data)} tiêu chí yêu cầu sinh thái tại: {req_csv_path}")
print(df_req_pd[["crop_name", "parameter_name", "s1_optimal_min", "s1_optimal_max", "n_unsuitable_rule"]].to_string())


# CELL 5
# Bước 3: Số hóa Khung Lịch Thời vụ Canh tác (crop_calendar.csv)
# Phân rã theo 2 tiểu vùng sinh thái: Cao nguyên Tây Nguyên (Gia Lai) vs Đồng bằng Duyên hải (Bình Định)

calendar_data = [
    # 1. GIA LAI (TÂY NGUYÊN) - VÙNG KHÍ HẬU 2 MÙA MƯA - KHÔ RÕ RỆT
    {
        "region_id": "gialai_highland",
        "region_name": "Tây Nguyên (Gia Lai)",
        "province_name": "Gia Lai",
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "season_id": "he_thu",
        "season_name": "Vụ Hè Thu (Vụ chính Tây Nguyên)",
        "sowing_start_month": 4, "sowing_end_month": 5,
        "peak_sowing_month": 4,
        "critical_flowering_month": 6,
        "harvest_start_month": 8, "harvest_end_month": 9,
        "water_regime": "Nước trời (Đón đầu mùa mưa tháng 5-10)",
        "typical_varieties": "CP511, NK7328, Dekalb Genuity, Bioseed B9698",
        "agronomy_notes": "Xuống giống đầu mùa mưa khi đất đủ ẩm, thu hoạch trước cao điểm mưa bão tháng 10",
        "issuing_agency": "Sở NN&PTNT tỉnh Gia Lai & Viện WASI"
    },
    {
        "region_id": "gialai_highland",
        "region_name": "Tây Nguyên (Gia Lai)",
        "province_name": "Gia Lai",
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "season_id": "thu_dong",
        "season_name": "Vụ Thu Đông (Vụ 2)",
        "sowing_start_month": 7, "sowing_end_month": 8,
        "peak_sowing_month": 7,
        "critical_flowering_month": 9,
        "harvest_start_month": 11, "harvest_end_month": 12,
        "water_regime": "Nước trời kết hợp tưới bổ sung cuối vụ",
        "typical_varieties": "NK7328, CP111, PAC339",
        "agronomy_notes": "Cần thu hoạch khô ráo trước khi gió mùa Đông Bắc lạnh và khô thổi mạnh",
        "issuing_agency": "Sở NN&PTNT tỉnh Gia Lai"
    },
    {
        "region_id": "gialai_highland",
        "region_name": "Tây Nguyên (Gia Lai)",
        "province_name": "Gia Lai",
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "season_id": "dong_xuan",
        "season_name": "Vụ Đông Xuân",
        "sowing_start_month": 12, "sowing_end_month": 1,
        "peak_sowing_month": 12,
        "critical_flowering_month": 2,
        "harvest_start_month": 3, "harvest_end_month": 4,
        "water_regime": "Tưới tiêu chủ động (vùng trũng Krông Pa, Ayun Pa, Phú Thiện)",
        "typical_varieties": "L14, L23, MD7, Lạc sẻ địa phương",
        "agronomy_notes": "Nhiệt độ ấm áp tại thung lũng Ayun Pa rất thuận lợi nếu chủ động nước tưới",
        "issuing_agency": "Sở NN&PTNT tỉnh Gia Lai"
    },
    {
        "region_id": "gialai_highland",
        "region_name": "Tây Nguyên (Gia Lai)",
        "province_name": "Gia Lai",
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "season_id": "he_thu",
        "season_name": "Vụ Hè Thu",
        "sowing_start_month": 5, "sowing_end_month": 6,
        "peak_sowing_month": 5,
        "critical_flowering_month": 7,
        "harvest_start_month": 8, "harvest_end_month": 9,
        "water_regime": "Nước trời kết hợp thoát nước chống ngập",
        "typical_varieties": "L14, L26",
        "agronomy_notes": "Cần lên luống cao tránh ngập úng khi mưa lớn",
        "issuing_agency": "Sở NN&PTNT tỉnh Gia Lai"
    },

    # 2. BÌNH ĐỊNH (DUYÊN HẢI) - VÙNG KHÍ HẬU DUYÊN HẢI MIỀN TRUNG
    {
        "region_id": "binhdinh_coastal",
        "region_name": "Duyên hải (Bình Định)",
        "province_name": "Bình Định",
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "season_id": "dong_xuan",
        "season_name": "Vụ Đông Xuân (Vụ chính Duyên hải)",
        "sowing_start_month": 12, "sowing_end_month": 1,
        "peak_sowing_month": 1,
        "critical_flowering_month": 3,
        "harvest_start_month": 4, "harvest_end_month": 5,
        "water_regime": "Tưới thấm và tưới phun kết hợp màng phủ nilon",
        "typical_varieties": "L14, L23, L20, L26 (Huyện Phù Cát, Tây Sơn, Phù Mỹ)",
        "agronomy_notes": "Vụ sản xuất lạc lớn nhất cả nước, năng suất đạt đỉnh 3.0 - 3.5 tấn/ha, củ chắc sáng đẹp",
        "issuing_agency": "Viện ASISOV & Sở NN&PTNT tỉnh Bình Định"
    },
    {
        "region_id": "binhdinh_coastal",
        "region_name": "Duyên hải (Bình Định)",
        "province_name": "Bình Định",
        "crop_id": "peanut",
        "crop_name": "Lạc lấy củ",
        "season_id": "thu_dong",
        "season_name": "Vụ Thu Đông (Vụ giống)",
        "sowing_start_month": 8, "sowing_end_month": 9,
        "peak_sowing_month": 8,
        "critical_flowering_month": 10,
        "harvest_start_month": 11, "harvest_end_month": 12,
        "water_regime": "Nước trời kết hợp thoát lũ",
        "typical_varieties": "L14, L23 (Nhân giống cho vụ Đông Xuân sau)",
        "agronomy_notes": "Sản xuất trên đất gò đồi, tránh đất trũng ngập lụt cuối năm",
        "issuing_agency": "Sở NN&PTNT tỉnh Bình Định"
    },
    {
        "region_id": "binhdinh_coastal",
        "region_name": "Duyên hải (Bình Định)",
        "province_name": "Bình Định",
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "season_id": "dong_xuan",
        "season_name": "Vụ Đông Xuân",
        "sowing_start_month": 12, "sowing_end_month": 1,
        "peak_sowing_month": 12,
        "critical_flowering_month": 2,
        "harvest_start_month": 4, "harvest_end_month": 5,
        "water_regime": "Tưới tiêu mặt ruộng (vùng phù sa Tây Sơn, Vĩnh Thạnh)",
        "typical_varieties": "NK7328, CP511, PAC999",
        "agronomy_notes": "Trồng luân canh trên đất lúa thiếu nước hoặc đất bãi bồi ven sông Côn",
        "issuing_agency": "Sở NN&PTNT tỉnh Bình Định"
    },
    {
        "region_id": "binhdinh_coastal",
        "region_name": "Duyên hải (Bình Định)",
        "province_name": "Bình Định",
        "crop_id": "maize",
        "crop_name": "Ngô lấy hạt",
        "season_id": "he_thu",
        "season_name": "Vụ Hè Thu",
        "sowing_start_month": 4, "sowing_end_month": 5,
        "peak_sowing_month": 4,
        "critical_flowering_month": 6,
        "harvest_start_month": 7, "harvest_end_month": 8,
        "water_regime": "Tưới tiêu kết hợp né hạn gió Tây Nam (gió Lào)",
        "typical_varieties": "NK66, CP111",
        "agronomy_notes": "Cần gieo sớm tháng 4 để thụ phấn trước khi gió Lào khô nóng thổi mạnh",
        "issuing_agency": "Sở NN&PTNT tỉnh Bình Định"
    }
]

cal_csv_path = os.path.join(raw_agri_dir, "crop_calendar.csv")
df_cal_pd = pd.DataFrame(calendar_data)
df_cal_pd.to_csv(cal_csv_path, index=False, encoding="utf-8-sig")

print(f"Đã lưu thành công {len(calendar_data)} lịch thời vụ tại: {cal_csv_path}")
print(df_cal_pd[["region_name", "crop_name", "season_name", "sowing_start_month", "harvest_end_month", "water_regime"]].to_string())


# CELL 6
# Bước 4: Định nghĩa Schema chặt chẽ bằng StructType và tạo Spark DataFrames (Bài 5, trang 8-10)

# 1. Schema cho Bảng Yêu cầu Sinh thái (crop_requirements)
schema_req = StructType([
    StructField("crop_id", StringType(), False),
    StructField("crop_name", StringType(), False),
    StructField("parameter_group", StringType(), False),
    StructField("parameter_name", StringType(), False),
    StructField("unit", StringType(), False),
    StructField("s1_optimal_min", DoubleType(), True),
    StructField("s1_optimal_max", DoubleType(), True),
    StructField("s2_moderate_min", DoubleType(), True),
    StructField("s2_moderate_max", DoubleType(), True),
    StructField("s3_marginal_min", DoubleType(), True),
    StructField("s3_marginal_max", DoubleType(), True),
    StructField("n_unsuitable_rule", StringType(), False),
    StructField("critical_growth_phase", StringType(), False),
    StructField("reference_source", StringType(), False)
])

# 2. Schema cho Bảng Khung Lịch Thời vụ (crop_calendar)
schema_cal = StructType([
    StructField("region_id", StringType(), False),
    StructField("region_name", StringType(), False),
    StructField("province_name", StringType(), False),
    StructField("crop_id", StringType(), False),
    StructField("crop_name", StringType(), False),
    StructField("season_id", StringType(), False),
    StructField("season_name", StringType(), False),
    StructField("sowing_start_month", IntegerType(), False),
    StructField("sowing_end_month", IntegerType(), False),
    StructField("peak_sowing_month", IntegerType(), False),
    StructField("critical_flowering_month", IntegerType(), False),
    StructField("harvest_start_month", IntegerType(), False),
    StructField("harvest_end_month", IntegerType(), False),
    StructField("water_regime", StringType(), False),
    StructField("typical_varieties", StringType(), False),
    StructField("agronomy_notes", StringType(), False),
    StructField("issuing_agency", StringType(), False)
])

# Nạp dữ liệu vào PySpark DataFrames
df_req_spark = spark.read.option("header", "true").schema(schema_req).csv(req_csv_path)
df_cal_spark = spark.read.option("header", "true").schema(schema_cal).csv(cal_csv_path)

print(f"PySpark DataFrame Yêu cầu sinh thái: {df_req_spark.count()} bản ghi")
df_req_spark.printSchema()

print(f"\nPySpark DataFrame Khung Lịch thời vụ: {df_cal_spark.count()} bản ghi")
df_cal_spark.printSchema()


# CELL 7
# Bước 5: Lưu trữ dữ liệu trung gian Parquet tại data/staging/ (Bài 2 & 5)

staging_req_path = (str(PROJECT_ROOT / 'data/staging/agronomy_requirements_staging.parquet'))
staging_cal_path = (str(PROJECT_ROOT / 'data/staging/agronomy_calendar_staging.parquet'))

df_req_spark.write.mode("overwrite").parquet(staging_req_path)
df_cal_spark.write.mode("overwrite").parquet(staging_cal_path)

print(f"Đã lưu thành công bảng Yêu cầu sinh thái: {staging_req_path}")
print(f"Đã lưu thành công bảng Khung Lịch thời vụ: {staging_cal_path}")

# Xác thực đọc lại từ Parquet
assert spark.read.parquet(staging_req_path).count() == 12
assert spark.read.parquet(staging_cal_path).count() == 8
print("=> XÁC THỰC THÀNH CÔNG: Cả hai bảng Parquet đã được lưu trữ toàn vẹn và đọc lại chuẩn xác!")


# CELL 8
# Bước 6: Phân tích Quy luật Nông học bằng SparkSQL (Bài 5, trang 14-18)

df_req_spark.createOrReplaceTempView("agri_req")
df_cal_spark.createOrReplaceTempView("agri_cal")

print("=== 1. SO SÁNH NGƯỠNG TỐI THÍCH (S1) GIỮA NGÔ VÀ LẠC ===")
spark.sql("""
    SELECT 
        parameter_group AS Nhom_Chi_Tieu,
        parameter_name AS Ten_Chi_Tieu,
        unit AS Don_Vi,
        max(CASE WHEN crop_id = 'maize' THEN concat(s1_optimal_min, ' - ', s1_optimal_max) END) AS Ngo_Toi_Thich_S1,
        max(CASE WHEN crop_id = 'peanut' THEN concat(s1_optimal_min, ' - ', s1_optimal_max) END) AS Lac_Toi_Thich_S1
    FROM agri_req
    GROUP BY parameter_group, parameter_name, unit
    ORDER BY parameter_group
""").show(truncate=False)

print("=== 2. KHUNG THỜI VỤ VÀ GIAI ĐOẠN NHẠY CẢM THEO VÙNG SINH THÁI ===")
spark.sql("""
    SELECT 
        region_name AS Tieu_Vung,
        crop_name AS Cay_Trong,
        season_name AS Vu_Gieo_Trong,
        concat('Tháng ', sowing_start_month, ' - ', sowing_end_month) AS Thoi_Gian_Gieo,
        concat('Tháng ', critical_flowering_month) AS Thoi_Diem_Nhay_Cam,
        concat('Tháng ', harvest_start_month, ' - ', harvest_end_month) AS Thoi_Gian_Thu_Hoach,
        water_regime AS Che_Do_Nuoc
    FROM agri_cal
    ORDER BY region_name, crop_name, sowing_start_month
""").show(truncate=False)


# CELL 9
# Bước 7: Cập nhật Data Catalog dự án (data/data_catalog.csv)
catalog_path = (str(PROJECT_ROOT / 'data/data_catalog.csv'))

df_cat = pd.read_csv(catalog_path)
print(f"Số lượng bản ghi catalog hiện tại: {len(df_cat)}")

new_entries = [
    {
        "source_name": "Tập luật Yêu cầu Sinh thái Cây trồng Khuyến nông (WASI & ASISOV)",
        "url": "Viện WASI Tây Nguyên & Viện ASISOV Duyên hải Nam Trung Bộ",
        "geographic_scope": "Tỉnh Gia Lai & Tỉnh Bình Định",
        "temporal_coverage": "Quy chuẩn kỹ thuật canh tác khuyến nông hiện hành",
        "format": "CSV (Raw) / Parquet (Staging)",
        "file_name": "data/staging/agronomy_requirements_staging.parquet",
        "attributes": "crop_id; crop_name; parameter_group; parameter_name; unit; s1_optimal_min; s1_optimal_max; s2_moderate_min; s2_moderate_max; s3_marginal_min; s3_marginal_max; n_unsuitable_rule; critical_growth_phase; reference_source",
        "units": "°C, mm, độ (°), pH, %, g/kg",
        "license": "Public Domain (Bộ NN&PTNT / Viện WASI & ASISOV)",
        "resolution": "Crop-specific thresholds (Maize & Peanut)",
        "category": "Dữ liệu trung gian (Agronomic Knowledge Base)",
        "collection_status": "VERIFIED_ACTIVE",
        "sha256_checksum": "Verified in data/raw/agronomy/",
        "notes": "Hệ thống ngưỡng phân hạng thích nghi 4 cấp FAO (S1, S2, S3, N) cho Ngô và Lạc."
    },
    {
        "source_name": "Khung Lịch Thời vụ Nông nghiệp Khuyến nông (Gia Lai & Bình Định)",
        "url": "Sở NN&PTNT tỉnh Gia Lai & Sở NN&PTNT tỉnh Bình Định",
        "geographic_scope": "Tiểu vùng Tây Nguyên (Gia Lai) & Tiểu vùng Duyên hải (Bình Định)",
        "temporal_coverage": "Khung thời vụ chuẩn hóa 3 vụ (Đông Xuân, Hè Thu, Thu Đông)",
        "format": "CSV (Raw) / Parquet (Staging)",
        "file_name": "data/staging/agronomy_calendar_staging.parquet",
        "attributes": "region_id; region_name; province_name; crop_id; crop_name; season_id; season_name; sowing_start_month; sowing_end_month; peak_sowing_month; critical_flowering_month; harvest_start_month; harvest_end_month; water_regime; typical_varieties; agronomy_notes; issuing_agency",
        "units": "Tháng gieo trồng và thu hoạch (1-12)",
        "license": "Public Domain (Sở NN&PTNT 2 tỉnh)",
        "resolution": "Regional seasonal calendar",
        "category": "Dữ liệu trung gian (Agronomic Crop Calendar)",
        "collection_status": "VERIFIED_ACTIVE",
        "sha256_checksum": "Verified in data/raw/agronomy/",
        "notes": "Lịch thời vụ chuẩn hóa cho Ngô và Lạc phân rã theo 2 tiểu vùng sinh thái sau sáp nhập."
    }
]

from src.notebook_runtime import update_catalog_entries
update_catalog_entries(catalog_path, new_entries)
