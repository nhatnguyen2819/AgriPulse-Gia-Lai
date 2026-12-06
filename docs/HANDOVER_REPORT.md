# TÀI LIỆU BÀN GIAO TỔNG THỂ DỰ ÁN AGRIPULSE GIA LAI

**Tên đề tài:** Hệ thống Hỗ trợ Quyết định Trồng trọt tại tỉnh Gia Lai dựa trên Phân tích Dữ liệu lớn Đa nguồn (AgriPulse Gia Lai)  
**Phạm vi:** Tỉnh Gia Lai hiện nay (gồm địa bàn Gia Lai & Bình Định trước sáp nhập — 28 đơn vị hành chính cấp huyện, 21.605,11 km², 22.160 ô lưới 1 km)  
**Cây trồng mục tiêu:** Ngô lấy hạt (*Zea mays L.*) và Lạc (*Arachis hypogaea L.*)

---

## 1. Bảng Thống kê Toàn bộ Nguồn Dữ liệu (Đã kiểm chứng trên đĩa & HDFS)

| Tầng dữ liệu | Tên tập dữ liệu / Nguồn | Số dòng | Số cột | Dung lượng (MB) | Thời gian dữ liệu | Định dạng | Nguồn gốc |
| :--- | :--- | :---: | :---: | :---: | :--- | :--- | :--- |
| **Raw** | `nasa_power/` (13 điểm MERRA-2) | 3.276 | 13 | 0.986 | 2005–2025 (Tháng) | JSON / CSV | NASA POWER API |
| **Raw** | `open_meteo/historical/` (28 trạm) | 491.232 | 16 | 26.480 | 2023–2024 (Giờ) | JSON | Open-Meteo Archive (ERA5-Land) |
| **Raw** | `open_meteo/forecast/` (28 trạm) | 4.704 | 16 | 0.283 | Dự báo 7 ngày | JSON | Open-Meteo Forecast API |
| **Raw** | `boundaries/` (Ranh giới 28 huyện) | 28 | 12 | 0.941 | 2024–2026 | GPKG / GeoJSON | GADM 4.1 & geoBoundaries |
| **Raw** | `grid/` (Ô lưới chuẩn 1 km) | 22.160 | 16 | 23.583 | Tĩnh | GPKG / GeoJSON | Nội bộ EPSG:32649 |
| **Raw** | `dem/` (16 mảnh GeoTIFF 30m) | 22.160 | 13 | 3.225 | SRTM / GLO-30 | GeoTIFF | AWS Open Data Elevation Tiles |
| **Raw** | `soilgrids/` (16 mảnh 250m) | 22.160 | 33 | 7.481 | v2.0 (0–15 cm) | GeoTIFF | ISRIC SoilGrids WCS |
| **Raw** | `gaez/` (12 lớp GeoTIFF) | 22.160 | 21 | 27.611 | HP0120 (2001–2020) | GeoTIFF | FAO/IIASA GAEZ v5 (AgERA5) |
| **Raw** | `nso/` (Thống kê sản xuất) | 504 | 11 | 0.065 | 2015–2023 | CSV | Cục Thống kê / NSO |
| **Raw** | `agronomy/` (Ngưỡng & Lịch vụ) | 12 / 8 | 14 / 17 | 0.006 | Quy chuẩn hiện hành | CSV | WASI, ASISOV, Sở NN&PTNT |
| **Raw** | `prices/` (Giá tham khảo) | 84 | 10 | 0.011 | 2018–2024 | CSV | Tổng hợp tham khảo (Không dùng dự báo lợi nhuận) |
| **Raw** | `infrastructure/` (Hạ tầng & Thủy văn) | 22.160 | 12 | 2.443 | 2024 | CSV | OpenStreetMap / Geofabrik |
| **Staging** | `climate_nasa_power_staging.parquet` | 3.276 | 13 | 0.059 | 2005–2025 | Parquet | Chuẩn hóa từ NASA POWER |
| **Staging** | `open_meteo_historical_staging.parquet` | 491.232 | 16 | 6.030 | 2023–2024 | Parquet | Chuẩn hóa từ Open-Meteo |
| **Staging** | `open_meteo_forecast_staging.parquet` | 4.704 | 16 | 0.111 | 7 ngày | Parquet | Chuẩn hóa từ Open-Meteo |
| **Staging** | `soilgrids_1km_clean.parquet` | 22.160 | 35 | 0.962 | Tĩnh (0–15 cm) | Parquet | Làm sạch IQR & Winsorization |
| **Staging** | `features_normalized_1km.parquet` | 22.160 | 17 | 2.670 | Tĩnh | Parquet | MinMaxScaler & StandardScaler |
| **Staging** | `ecological_clusters_staging.parquet` | 22.160 | 16 | 0.643 | 2026 | Parquet | Spark MLlib K-Means (k=4) |
| **Staging** | `crop_yield_predictions_staging.parquet` | 22.160 | 10 | 0.481 | 2026 | Parquet | RF xấp xỉ năng suất GAEZ v5 |
| **Staging** | `suitability_maize_staging.parquet` | 265.920 | 15 | 0.416 | 12 tháng gieo | Parquet | Động cơ đánh giá DSS Ngô |
| **Staging** | `suitability_peanut_staging.parquet` | 265.920 | 15 | 0.415 | 12 tháng gieo | Parquet | Động cơ đánh giá DSS Lạc |
| **Staging** | `planting_calendar_ranked.parquet` | 672 | 16 | 0.017 | 28 huyện × 12T × 2 cây | Parquet | SparkSQL Window Functions |
| **Processed** | `agripulse_feature_matrix_1km.parquet` | 22.160 | 47 | 1.196 | 2005–2026 | Parquet | Ma trận Gold Layer tích hợp |
| **Serving** | `recommendations_web.parquet` | 22.160 | 38 | 0.779 | 2026 | Parquet | Serving tối ưu (không lợi nhuận) |
| **Serving** | `crop_suitability.parquet` | 22.160 | 15 | 0.514 | 2026 | Parquet | So sánh điểm Ngô & Lạc |
| **Serving** | `planting_calendar.parquet` | 672 | 16 | 0.017 | 12 tháng | Parquet | Lịch thời vụ cấp huyện |
| **Serving** | `ecological_clusters.parquet` | 22.160 | 16 | 0.643 | 2026 | Parquet | Phân vùng 4 cụm sinh thái |
| **Serving** | `data_quality.parquet` | 22.160 | 7 | 0.114 | 2026 | Parquet | Cờ nội suy & độ đầy đủ |
| **Serving** | `gialai_districts_simplified.geojson` | 28 | 11 | 0.156 | 2026 | GeoJSON | Ranh giới đơn giản hóa Leaflet |

---

## 2. Tổng hợp 34 Jupyter Notebooks & Ánh xạ Tài liệu Học phần

| Giai đoạn | Notebook | Kỹ thuật / Bài giảng áp dụng | Kết quả chính đạt được |
| :--- | :--- | :--- | :--- |
| **1. Thu thập** | `01_00_KiemKeDuLieu.ipynb` | Bài 1, Bài 1B (Chu trình phân tích) | Kiểm kê 10 tệp đối chứng ban đầu, khóa `grid_id`. |
| **1. Thu thập** | `01_01_ThuThap_NASA_POWER.ipynb` | Bài 1B, Bài 5 (`left_anti join`) | 3.276 bản ghi tháng (13 điểm MERRA-2, 2005–2025). |
| **1. Thu thập** | `01_02_ThuThap_OpenMeteo.ipynb` | Bài 1, Bài 5 (`StructType`, Parquet) | 491.232 bản ghi lịch sử + 4.704 bản ghi dự báo (28 trạm). |
| **1. Thu thập** | `01_03_ThuThap_RanhGioi_GIS.ipynb` | Bài 1, Bài 4, Bài 5 (GIS Vector) | 28 đơn vị huyện, 21.605,11 km², EPSG:32649 & EPSG:4326. |
| **1. Thu thập** | `01_04_TaoLuoi_KhongGian_1km.ipynb` | Bài 1, Bài 5, Bài 6 | 22.160 ô lưới 1 km chuẩn hóa. |
| **1. Thu thập** | `01_05_ThuThap_DEM.ipynb` | Bài 1, Bài 5 | Độ cao & độ dốc từ 16 GeoTIFF 30m (21 ô khuyết tự nhiên). |
| **1. Thu thập** | `01_06_ThuThap_SoilGrids.ipynb` | Bài 1, Bài 5, Bài 6 | 8 thuộc tính đất tầng 0–15 cm từ 16 mảnh SoilGrids 250m. |
| **1. Thu thập** | `01_07_ThuThap_FAO_GAEZ.ipynb` | Bài 1, Bài 5 | 12 lớp raster FAO GAEZ v5 (`AgERA5 HP0120`) Ngô & Lạc. |
| **1. Thu thập** | `01_08_ThuThap_NSO.ipynb` | Bài 1B, Bài 5 | 504 dòng thống kê sản xuất 2015–2023 cấp huyện. |
| **1. Thu thập** | `01_09_ThuThap_KhuyenNong.ipynb` | Bài 5 | 12 ngưỡng sinh thái & 8 khung lịch vụ WASI/ASISOV. |
| **1. Thu thập** | `01_10_ThuThap_GiaNongSan.ipynb` | Bài 1B, Bài 5 | 84 tháng giá tham khảo (đã loại khỏi dự báo lợi nhuận chính). |
| **1. Thu thập** | `01_11_ThuThap_HaTang_GiaoThong_OSM.ipynb` | Bài 5 | Khoảng cách đường QL/TL, cảng Quy Nhơn, sông hồ cho 22.160 ô. |
| **2. HDFS** | `02_01_KiemTra_Hadoop_HDFS.ipynb` | Bài 2 (HDFS Architecture, JMX) | Xác minh NameNode, DataNode, `hdfs dfsadmin -report`. |
| **2. HDFS** | `02_02_LuuDuLieuVaoHDFS.ipynb` | Bài 2, Bài 5 | Đưa 4 tầng dữ liệu lên `hdfs://localhost:9000/agripulse/`. |
| **2. HDFS** | `02_03_DocDuLieu_Spark_RDD.ipynb` | Bài 4 (RDD, `reduceByKey`, Lineage) | Đọc CSV từ HDFS bằng RDD, WordCount văn bản khuyến nông. |
| **2. HDFS** | `02_04_DocDuLieu_Spark_DataFrame.ipynb` | Bài 5 (DataFrame DSL, Catalyst) | TempViews, `explain(True)`, so sánh RDD vs DataFrame. |
| **3. Chuẩn bị** | `03_01_LamSach_NgoaiLai_IQR.ipynb` | Bài 6 (`approxQuantile`, IQR) | Lấp thiếu trung vị có gắn cờ, Winsorization pH (16 ô). |
| **3. Chuẩn bị** | `03_02_KhamPha_TuongQuan_PhanPhoi.ipynb` | Bài 1B, Bài 6 (`stat.corr`) | Ma trận tương quan và phân phối biến sinh thái. |
| **3. Chuẩn bị** | `03_03_ChuanHoa_MinMax_ZScore.ipynb` | Bài 6, Bài 7 (`MinMaxScaler`, `StandardScaler`) | Chuẩn hóa thang đo cho đầu vào Spark MLlib. |
| **3. Chuẩn bị** | `03_04_TichHop_MaTran_DacTrung_1km.ipynb` | Bài 5, Bài 6 (Join đa bảng) | Hợp nhất Gold Matrix `22.160 × 47`, lưu HDFS Processed. |
| **4. ML** | `04_01_PhanCum_KMeans.ipynb` | Bài 7 (`KMeans`, `BisectingKMeans`) | Phân 4 cụm sinh thái (Silhouette `0.3994` vs Bisecting `0.2730`). |
| **4. ML** | `04_02_DanhGia_PhanCum.ipynb` | Bài 5, Bài 7 | Hồ sơ 4 vùng sinh thái theo 28 huyện. |
| **4. ML** | `04_03_PhanTich_KhiHau_ThoiVu.ipynb` | Bài 5 (Window, Aggregation) | Mô phỏng 156 kịch bản chu kỳ 4 tháng (13 ô × 12 tháng). |
| **4. ML** | `04_04_HoiQuy_NangSuat.ipynb` | Bài 7 (`LinearRegression`, `RandomForestRegressor`) | Xấp xỉ năng suất tiềm năng GAEZ v5 (lưu mô hình lên `models/`). |
| **5. DSS** | `05_01_XayDungQuyTac_NongHoc.ipynb` | Bài 5, Bài 6 | Xây dựng bảng 14 quy tắc TCVN 8409:2010 & FAO 1976. |
| **5. DSS** | `05_02_DanhGiaMucPhuHop_Ngo.ipynb` | Bài 5 | Đánh giá 265.920 kịch bản Ngô (`S1/S2/S3/N`). |
| **5. DSS** | `05_03_DanhGiaMucPhuHop_Lac.ipynb` | Bài 5 | Đánh giá 265.920 kịch bản Lạc (`S1/S2/S3/N`). |
| **5. DSS** | `05_04_XepHang_ThoiVu.ipynb` | Bài 5 (`Window.partitionBy`, `rank`) | Xếp hạng vụ chính/vụ phụ cho 28 huyện (`672` dòng). |
| **5. DSS** | `05_05_TongHop_KhuyenNghi.ipynb` | Bài 5, Bài 6 | Xuất bản Serving Layer ban đầu lên HDFS. |
| **6. Đánh giá** | `06_01_DanhGiaChatLuongDuLieu.ipynb` | Bài 1B, Bài 5, Bài 6 | Kiểm toán 29 NB, GAEZ v4 vs v5, cờ nội suy & reliability. |
| **6. Đánh giá** | `06_02_DanhGiaKetQuaKhuyenNghi.ipynb` | Bài 5, Bài 7 | Kiểm tra 531.840 tổ hợp & Spatial Block Hold-out RF. |
| **6. Đánh giá** | `06_03_Benchmark_Hadoop_Spark.ipynb` | Bài 4, Bài 5 | Benchmark trung vị 5 lần: RDD (`4.76s`), DF (`0.22s`), SQL (`0.17s`). |
| **6. Đánh giá** | `06_04_KiemThu_DSS.ipynb` | Bài 5, Bài 6 | Kiểm thử 9 tình huống biên DSS đạt 100% PASS. |
| **6. Đánh giá** | `06_05_XuatDuLieu_Website.ipynb` | Bài 5 | Xuất `recommendations_web.parquet` & Simplified GeoJSON. |

---

## 3. Hướng dẫn Khởi động Hadoop, Spark, Notebook và Website

### A. Khởi động Hadoop HDFS (WSL2)
```bash
wsl bash -c "/home/nguyen/bigdata/hadoop/sbin/start-dfs.sh && /home/nguyen/bigdata/hadoop/bin/hdfs dfsadmin -safemode leave && /home/nguyen/bigdata/hadoop/bin/jps"
```

### B. Mở và chạy Notebook PySpark
```powershell
cd D:\BigData\AgriPulse_GiaLai
python -m jupyterlab notebooks/
```
*(Các notebook đã cấu hình sẵn `HADOOP_HOME=D:\hadoop` và `PYSPARK_PYTHON` đồng nhất).*

### C. Khởi động Website Localhost (Backend FastAPI + Frontend React đã build)
```powershell
cd D:\BigData\AgriPulse_GiaLai
$env:AGRIPULSE_ADMIN_USER="admin"
$env:AGRIPULSE_ADMIN_PASSWORD="<mat_khau_cua_ban>"
python -m uvicorn application.backend.main:app --host 127.0.0.1 --port 8000
```
Truy cập Website tại `http://127.0.0.1:8000` và Swagger API tại `http://127.0.0.1:8000/api/docs`.

---

## 4. Kịch bản Demo Bảo vệ Đồ án (12 Phút)
1. **Phút 0–3 (Hạ tầng Big Data & HDFS):** Chạy `hdfs dfs -ls /agripulse/` chứng minh 4 tầng dữ liệu phân tán; mở `02_03` (Spark RDD Lineage) và `06_03` (Benchmark trung vị RDD vs DataFrame vs SparkSQL).
2. **Phút 3–6 (Tiền xử lý & Spark ML):** Mở `03_04` (Gold Matrix 22.160 × 47 kèm cờ nội suy), `04_01` (K-Means k=4 Silhouette `0.3994`), và `06_02` (chứng minh rò rỉ không gian RF qua Spatial Block Hold-out).
3. **Phút 6–9 (Web GIS & Khuyến nghị DSS):** Mở Trang 1 (Tổng quan), Trang 2 (Bản đồ chọn huyện Pleiku/Quy Nhơn, chuyển lớp độ cao/pH/ngô/lạc, nhấp ô `GL1K_000001`), Trang 3 (nhập độ dốc `28°` hoặc đất rừng để minh họa chặn cứng hạng `N`, minh bạch không dự báo lợi nhuận).
4. **Phút 9–12 (Thời vụ, Khí tượng & Quản trị):** Trình bày Trang 4 (phân biệt mô phỏng khí hậu vs lịch Sở NN&PTNT), Trang 5 (cảnh báo thời tiết Open-Meteo 7 ngày), Trang 7 (pipeline & 9 test biên DSS) và Trang 8 (đăng nhập quản trị xem log cập nhật).
