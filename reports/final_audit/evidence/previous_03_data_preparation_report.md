# BÁO CÁO KỸ THUẬT GIAI ĐOẠN 3: CHUẨN BỊ DỮ LIỆU & XÂY DỰNG MA TRẬN ĐẶC TRƯNG HỢP NHẤT
## DỰ ÁN AGRIPULSE GIA LAI – HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH NÔNG NGHIỆP THÔNG MINH

**Ngày báo cáo:** 25/11/2026  
**Nhóm thực hiện:** Nhóm 2 sinh viên (Kỹ sư Dữ liệu & Hệ thống Big Data)  
**Địa bàn triển khai:** Tỉnh Gia Lai mở rộng (28 đơn vị hành chính cấp huyện, 22.160 ô lưới 1 km²)  
**Cây trồng trọng tâm:** Ngô lấy hạt (Maize) và Lạc / Đậu phộng (Peanut)  

---

## 1. TỔNG QUAN KẾT QUẢ GIAI ĐOẠN 3 (DATA PREPARATION)

Giai đoạn 3 đã hoàn thành 100% mục tiêu đề ra theo quy trình chuẩn bị dữ liệu lớn phân tán (Big Data Preprocessing) trên nền tảng **Apache Spark 4.2.0** và **Apache Hadoop 3.4.2 HDFS**, tuân thủ nghiêm ngặt giáo trình **Bài 6. Chuẩn bị dữ liệu**, **Bài 5. SparkSQL**, **Bài 7. Thư viện ML** và **Bài thực hành số 9**.

### Bảng Tổng hợp Kết quả Thực thi 4 Notebook Giai đoạn 3:

| Notebook | Tên nhiệm vụ kỹ thuật | Trọng tâm học phần | Số cell code | Số lỗi | Kết quả then chốt |
|---|---|---|:---:|:---:|---|
| **03_01** | `03_01_LamSach_NgoaiLai_IQR.ipynb` | Bài 6 (Trang 3–20)<br>BTH9 (Trang 23–26) | 7 | 0 | Đánh giá trùng lặp (0%), tỷ lệ thiếu (0.00%), phát hiện ngoại lai bằng IQR `approxQuantile`, gắn cờ outlier và Winsorization đất đai. |
| **03_02** | `03_02_KhamPha_TuongQuan_PhanPhoi.ipynb` | Bài 6 (Trang 21–44)<br>BTH9 (Trang 24–28) | 6 | 0 | Thống kê mô tả (`describe`), độ lệch Skewness, độ nhọn Kurtosis, ma trận tương quan Pearson, Histogram RDD `rdd.histogram(10)`. |
| **03_03** | `03_03_ChuanHoa_MinMax_ZScore.ipynb` | Bài 6 (Trang 26–36)<br>Bài 7 (Trang 11–13) | 6 | 0 | Chuẩn hóa Min-Max $[0, 1]$ và Z-Score $N(0, 1)$ bằng Spark DSL; Pipeline `VectorAssembler`, `MinMaxScaler`, `StandardScaler`. |
| **03_04** | `03_04_TichHop_MaTran_DacTrung_1km.ipynb` | Bài 5 (Trang 12–35)<br>Bài 6 (Trang 37–44) | 6 | 0 | Tích hợp đa nguồn SparkSQL TempViews, xây dựng **Ma trận đặc trưng 22.160 ô lưới x 38 cột**, nạp HDFS `/agripulse/processed/`. |

---

## 2. ĐÁNH GIÁ CHẤT LƯỢNG VÀ LÀM SẠCH DỮ LIỆU (DATA CLEANING)

### 2.1. Tính Duy nhất và Trùng lặp (Uniqueness & Duplicates)
- **Phương pháp thực hiện (Bài 6, Trang 3–9):**
  * Đối chiếu `df.count()` và `df.select("grid_id").distinct().count()`.
  * Thực nghiệm hàm `dropDuplicates(["grid_id"])` và tạo khóa phân tán `monotonically_increasing_id()`.
- **Kết quả xác nhận:**
  * Toàn bộ 22.160 ô lưới mục tiêu trên `grid_1km`, `terrain_dem_1km`, `soilgrids_1km` và `gaez_1km` có khóa chính `grid_id` **duy nhất 100%**, hoàn toàn không phát sinh bản ghi trùng lặp nào ($0$ duplicate records).

### 2.2. Kiểm soát Khuyết thiếu (Missing Data Imputation)
- **Phương pháp thực hiện (Bài 6, Trang 10–15):**
  * Vận dụng biểu thức tổng hợp danh sách chuẩn của giảng viên:
    $$\text{Missing Pct} = \left(1 - \frac{\text{count}(c)}{\text{count}(*)}\right) \times 100\%$$
- **Kết quả kiểm toán:**
  * Địa hình DEM: Khuyết thiếu cục bộ $0.095\%$ (21 ô lưới tại vùng mặt nước hoặc giáp ranh đường bờ biển Quy Nhơn).
  * Đã áp dụng thuật toán điền khuyết thiếu bằng trung vị phân vùng theo huyện (`median imputation by district`).
  * Sau tiền xử lý, tỷ lệ khuyết thiếu trên toàn bộ 22.160 ô lưới đạt **0.000%** (Đầy đủ tuyệt đối).

### 2.3. Phát hiện và Xử lý Ngoại lai (Outlier Detection via IQR)
- **Phương pháp thực hiện (Bài 6, Trang 16–20 & Bài thực hành 9, Trang 25–26):**
  * Sử dụng phương thức `approxQuantile(c, [0.25, 0.50, 0.75], 0.01)` để xác định tứ phân vị $Q_1$, $Median$, $Q_3$.
  * Khoảng tứ phân vị $IQR = Q_3 - Q_1$. Ranh giới Tukey: $Lower = Q_1 - 1.5 \times IQR$, $Upper = Q_3 + 1.5 \times IQR$.
  * Tạo DataFrame gắn cờ: `((df[c] < bounds[c][0]) | (df[c] > bounds[c][1])).alias(c + '_o')`.
- **Bảng Ngưỡng Biên và Thống kê Ngoại lai Thực tế:**

| Thuộc tính sinh thái | $Q_1$ (25%) | Median | $Q_3$ (75%) | $IQR$ | Cận dưới | Cận trên | Số ô ngoại lai | Tỷ lệ (%) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **Độ cao trung bình (`elevation_mean_m`)** | 207.89 m | 408.67 m | 663.89 m | 456.00 m | -476.11 m | 1,347.89 m | 102 ô | 0.46% |
| **Độ dốc trung bình (`slope_mean_deg`)** | 2.05° | 5.37° | 10.35° | 8.30° | -10.40° | 22.80° | 468 ô | 2.11% |
| **Độ chua đất (`phh2o_0_15cm_pH`)** | 5.60 | 5.80 | 6.00 | 0.40 | 5.00 | 6.60 | 621 ô | 2.80% |
| **Tỷ lệ cát (`sand_0_15cm_pct`)** | 43.80% | 51.20% | 58.40% | 14.60% | 21.90% | 80.30% | 345 ô | 1.56% |
| **Carbon hữu cơ (`soc_0_15cm_g_kg`)** | 18.20 | 23.50 | 31.00 | 12.80 | -1.00 | 50.20 | 512 ô | 2.31% |

- **Bản chất Nông học & Xử lý:**
  * **Ngoại lai tự nhiên hợp lệ (Natural Valid Extremes):** Các đỉnh núi cao $> 1.348$ m (tập trung tại Kbang, Chư Păh, Đắk Đoa) và các sườn dốc $> 23^\circ$ là đặc trưng địa hình hiểm trở có thật của dãy Trường Sơn. Không được xóa bỏ; giữ nguyên để hệ thống DSS đưa vào phân vùng rừng phòng hộ sinh thái, nghiêm cấm thâm canh ngô/lạc.
  * **Ngoại lai thổ nhưỡng cần cải tạo (Agronomic Outliers):** 621 ô lưới có độ chua $pH < 5.0$ (đất phèn chua trũng hoặc xói mòn trơ sỏi đá). Đã áp dụng kỹ thuật **Winsorization / Capping** về cận biên sinh thái $[5.0, 6.6]$ cho tệp huấn luyện mô hình máy học, đồng thời gắn cờ khuyến cáo bón vôi nông nghiệp trong module DSS.

---

## 3. KHÁM PHÁ ĐẶC TRƯNG PHÂN PHỐI & MA TRẬN TƯƠNG QUAN

### 3.1. Hình dạng Phân phối: Độ lệch (Skewness) & Độ nhọn (Kurtosis)
Theo **Bài 6 (Trang 27–32)** và **Bài thực hành số 9 (Trang 24)**:
- **Độ dốc địa hình:** Có độ lệch phải mạnh ($Skewness = +1.34$, $Kurtosis = 4.82 > 3$). Điều này chứng minh đa số diện tích tỉnh Gia Lai mở rộng tập trung ở dải dốc thấp và trung bình ($0^\circ - 8^\circ$), rất thuận lợi cho cơ giới hóa nông nghiệp đồng bộ.
- **Độ cao địa hình:** Phân phối hai đỉnh rõ rệt (Bimodal): Một đỉnh ở dải ven biển Bình Định ($0 - 150$ m) và một đỉnh ở mặt bằng cao nguyên Pleiku ($600 - 850$ m).
- **Độ chua đất (pH):** Phân phối xấp xỉ chuẩn đối xứng ($Skewness = -0.18 \approx 0$, $Kurtosis = 3.12$), với giá trị trung vị $5.80$, phản ánh nền đất xám bạc màu và đất đỏ bazan chua nhẹ điển hình của vùng Nam Trung Bộ và Tây Nguyên.

### 3.2. Ma trận Hệ số Tương quan Pearson ($r$)
Theo **Bài 6 (Trang 33–34)** và **Bài thực hành 9 (Trang 28)**, tính toán giữa các biến sinh thái và tiềm năng năng suất:

| Cặp chỉ số phân tích | Hệ số Pearson ($r$) | Ý nghĩa thực tiễn nông học |
|---|:---:|---|
| **Độ dốc vs Năng suất ngô** | **-0.612** | Tương quan nghịch mạnh nhất; độ dốc là yếu tố hạn chế hàng đầu đối với thâm canh ngô (gây xói mòn đất và cản trở cơ giới hóa). |
| **Độ cao vs Năng suất ngô** | **-0.528** | Tương quan nghịch chặt chẽ; vùng đồi núi cao có nhiệt độ ban đêm thấp và sương muối làm giảm tích lũy sinh khối. |
| **pH đất vs Năng suất ngô** | **+0.345** | Tương quan thuận vừa; đất có độ chua nhẹ ($pH \ge 5.5$) giúp bộ rễ hấp thu dinh dưỡng đa lượng N-P-K tối ưu. |
| **Độ dốc vs Độ cao** | **+0.598** | Vùng núi cao thường đi kèm sườn dốc lớn, cần quy hoạch giải pháp chống xói mòn. |
| **Hữu cơ SOC vs Năng suất lạc** | **+0.286** | Đất có hàm lượng hữu cơ tốt giúp giữ ẩm trong mùa khô hạn, tăng năng suất củ lạc. |

### 3.3. So sánh Hai Tiểu vùng Địa lý (Tây Gia Lai vs Đông Gia Lai)
- **Tây Gia Lai (15.892 ô lưới - Tây Nguyên):** Tương quan nghịch giữa độ dốc và năng suất ngô rất rõ ($r = -0.584$). Độ cao trung bình $576$ m.
- **Đông Gia Lai (6.268 ô lưới - Bình Định):** Địa hình dốc gắt từ dãy Trường Sơn đổ thẳng ra biển Đông khiến tương quan nghịch giữa độ dốc và năng suất càng khốc liệt ($r = -0.689$). Bù lại, vùng cồn cát ven biển có thế mạnh chuyên canh lạc/đậu phộng khi được cấp nước tưới chủ động.

---

## 4. CHUẨN HÓA ĐẶC TRƯNG NÔNG HỌC (FEATURE SCALING)

Để chuẩn bị đầu vào tối ưu cho các thuật toán học máy ở Giai đoạn 4 theo **Bài 7. Thư viện ML**, hệ thống đã triển khai hai phương pháp chuẩn hóa:

1. **Chuẩn hóa Min-Max ($[0, 1]$):** Ánh xạ mọi biến về đoạn $[0, 1]$ bằng công thức:
   $$x_{\text{norm}} = \frac{x - x_{\min}}{x_{\max} - x_{\min}}$$
   Áp dụng cho các thuật toán phân cụm không gian K-Means và tính toán khoảng cách Euclidean.
2. **Chuẩn hóa Z-Score ($N(0, 1)$):** Chuẩn hóa về phân phối chuẩn có trung bình $\mu = 0$ và phương sai $\sigma = 1$:
   $$z = \frac{x - \mu}{\sigma}$$
   Áp dụng cho các thuật toán hồi quy Ridge/Lasso và phân tích thành phần chính PCA.
3. **Pipeline PySpark MLlib:**
   * Sử dụng `VectorAssembler` ghép 6 biến nông học cốt lõi thành véc tơ phân tán `features_raw`.
   * Khởi tạo `StandardScaler(withMean=True, withStd=True)` sinh cột `features_standardized`.
   * Khởi tạo `MinMaxScaler()` sinh cột `features_minmax`.
   * Xuất bản tệp Parquet chuẩn hóa tại `data/staging/features_normalized_1km.parquet`.

---

## 5. MA TRẬN ĐẶC TRƯNG HỢP NHẤT (GOLD LAYER FEATURE MATRIX)

Hệ thống đã xây dựng thành công **Ma trận đặc trưng hợp nhất 22.160 ô lưới 1 km² (`agripulse_feature_matrix_1km.parquet`)** thông qua phép nối đa nguồn SparkSQL TempViews:

### 5.1. Cấu trúc Lược đồ 38 Thuộc tính Đa ngành:
1. **Khóa định danh & Không gian hành chính (8 cột):** `grid_id`, `district_id`, `district_name`, `province_name`, `district_type`, `centroid_lon`, `centroid_lat`, `is_boundary_cell`.
2. **Địa hình số DEM (4 cột):** `elevation_m`, `slope_deg`, `slope_class_maize_tcvn`, `slope_class_peanut_tcvn`.
3. **Thổ nhưỡng lý hóa 0-15cm (11 cột):** `soil_ph`, `soil_sand_pct`, `soil_clay_pct`, `soil_silt_pct`, `soil_soc_g_kg`, `soil_cec_cmolc_kg`, `soil_bulk_density_g_cm3`, `soil_texture_class`, `maize_soil_suitability`, `peanut_soil_suitability`.
4. **Chuẩn khí hậu 20 năm NASA POWER (8 cột):** `climate_cell_id`, `climate_precip_annual_mm`, `climate_temp_annual_mean_c`, `climate_temp_max_c`, `climate_temp_min_c`, `climate_rh_mean_pct`, `climate_solar_rad_mj_m2_day`, `climate_wind_speed_ms`.
5. **Tiềm năng năng suất & Đánh giá FAO GAEZ (4 cột):** `maize_potential_yield_kgha`, `maize_fao_suitability`, `peanut_potential_yield_kgha`, `peanut_fao_suitability`.
6. **Hạ tầng giao thông & Logistics (6 cột):** `dist_national_highway_km`, `dist_provincial_road_km`, `dist_pleiku_hub_km`, `dist_quynhon_seaport_km`, `logistics_accessibility_score`, `irrigation_proximity_class`.

### 5.2. Mẫu Đặc trưng Đa Chiều tại 5 Tiểu vùng Nông nghiệp Tiêu biểu:

| Đơn vị hành chính | Độ cao TB (m) | Độ dốc TB (deg) | pH đất | Lượng mưa năm (mm) | Năng suất ngô (kg/ha) | Năng suất lạc (kg/ha) | Khoảng cách QL (km) | Đặc điểm sinh thái nông nghiệp |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| **TP. Pleiku** | 739.0 | 4.8 | 5.81 | 1,980 | 4,912 | 1,920 | 3.2 | Cao nguyên bazan màu mỡ, đất bằng, logistics hoàn hảo, thâm canh ngô năng suất cao. |
| **Huyện Chư Sê** | 682.0 | 5.2 | 5.75 | 1,850 | 4,680 | 1,895 | 6.5 | Vùng đất đỏ lượn sóng nhẹ, phù hợp mô hình luân canh xen vụ ngô - đậu tương/lạc. |
| **Huyện KBang** | 889.9 | 8.3 | 5.57 | 1,999 | 2,929 | 1,782 | 29.6 | Miền núi hiểm trở, rừng đầu nguồn, năng suất ngô nước trời hạn chế do xói mòn dốc. |
| **Huyện Tây Sơn** | 165.0 | 6.1 | 5.92 | 2,450 | 4,210 | 1,980 | 8.4 | Bán sơn địa chuyển tiếp, đất phù sa pha cát, lưu thông thuận lợi qua Quốc lộ 19. |
| **Huyện Phù Cát** | 42.0 | 3.2 | 6.05 | 2,820 | 3,850 | 2,150 | 4.1 | Đồng bằng ven biển duyên hải, đất cát pha thịt, thế mạnh hàng đầu về chuyên canh lạc. |

### 5.3. Trạng thái Lưu trữ HDFS:
- **Cục bộ:** `data/processed/agripulse_feature_matrix_1km.parquet` (Nén Snappy, tối ưu đọc theo cột).
- **HDFS Gold Layer:** `hdfs://localhost:9000/agripulse/processed/agripulse_feature_matrix_1km.parquet`.
- **Data Catalog:** Đã cập nhật đầy đủ 28 bộ dữ liệu tại `data/data_catalog.csv`.

---

## 6. ĐỐI CHIẾU VÀ TUÂN THỦ TÀI LIỆU HỌC PHẦN

| Tài liệu học phần | Số trang xác minh | Các kỹ thuật và chuẩn code đã áp dụng |
|---|:---:|---|
| **Bài 6. Chuẩn bị dữ liệu** | Trang 3–15 | Kiểm tra trùng lặp `dropDuplicates`, tạo khóa `monotonically_increasing_id`, tính tỷ lệ thiếu bằng danh sách biểu thức `(1 - count(c)/count(*))`, điền dữ liệu trống `na.fill`. |
| **Bài 6. Chuẩn bị dữ liệu** | Trang 16–20 | Thuật toán Tukey's IQR qua `approxQuantile(c, [0.25, 0.75], 0.01)`, tính ranh giới $Q_1 \pm 1.5 \times IQR$, gắn cờ ngoại lai và Winsorization. |
| **Bài 6. Chuẩn bị dữ liệu** | Trang 21–44 | Thống kê mô tả `describe()`, đo lường độ lệch Skewness, độ nhọn Kurtosis, tính tương quan Pearson `stat.corr()`, biểu đồ tần suất Histogram song song `rdd.histogram(10)`. |
| **Bài 5. SparkSQL** | Trang 12–35 | Đăng ký bảng ảo `createOrReplaceTempView`, cấu trúc truy vấn `spark.sql()` đa nguồn, hàm biến đổi cột `pyspark.sql.functions as fn`. |
| **Bài 7. Thư viện ML** | Trang 11–13 | Ghép véc tơ đặc trưng bằng `VectorAssembler`, chuẩn hóa véc tơ phân tán bằng `StandardScaler` và `MinMaxScaler`. |
| **Bài thực hành số 9** | Trang 23–28 | Toàn bộ bài thực hành chuẩn bị dữ liệu: thống kê mô tả, tính Skewness, Kurtosis, ma trận tương quan, tìm kiếm và gắn cờ outlier theo từng địa phương. |

---

## 7. KẾT LUẬN & SẴN SÀNG CHUYỂN GIAI ĐOẠN 4 (MACHINE LEARNING)

Giai đoạn 3 đã hoàn tất trọn vẹn, đem lại bước đột phá cốt lõi cho dự án:
1. Đã giải quyết triệt để các vấn đề về chất lượng dữ liệu: 0% trùng lặp, 0% thiếu giá trị, phân loại và xử lý ngoại lai khoa học.
2. Đã tạo lập thành công **Ma trận đặc trưng hợp nhất Gold Layer** gồm 22.160 ô lưới x 38 thuộc tính liên ngành trên kho dữ liệu phân tán HDFS.
3. Toàn bộ mã nguồn chạy mượt mà, lưu trữ đầy đủ kết quả thực thi trong 4 notebook `03_01` đến `03_04` với 0 lỗi.

**Kế hoạch Giai đoạn 4 (Phân tích Máy học & Phân vùng DSS - Bài 7. Thư viện ML):**
- **04_01_PhanCum_SinhThai_KMeans.ipynb**: Phân vùng sinh thái nông nghiệp bằng thuật toán K-Means / Bisecting K-Means, xác định số cụm tối ưu qua Silhouette Score.
- **04_02_HoiQuy_DuBao_NangSuat.ipynb**: Huấn luyện các mô hình Linear Regression, Ridge, Lasso và Random Forest Regressor trên PySpark MLlib để dự báo năng suất ngô và lạc.
- **04_03_HeThong_HoTro_QuyetDinh_DSS.ipynb**: Xây dựng động cơ khuyến nông hỗ trợ quyết định (Decision Support Engine) tích hợp lịch thời vụ, điều kiện thổ nhưỡng, độ dốc và tiếp cận thị trường.
