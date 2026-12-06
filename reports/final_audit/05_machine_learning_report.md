# Báo cáo Giai đoạn 4 (5.3–5.4): Phân cụm Sinh thái & Hồi quy Năng suất (`04_01` – `04_04`)

**Ngày kiểm chứng:** 02/12/2026  
**Đối chiếu giáo trình:** *Bài 7 (Thư viện ML, trang 11–14, 42–51)* — `VectorAssembler`, `StandardScaler`, `KMeans`, `BisectingKMeans`, `ClusteringEvaluator`, `LinearRegression`, `RandomForestRegressor`, `RegressionEvaluator`.  
**Trạng thái thực thi Giai đoạn 4:** **4/4 notebooks PASS** (`04_01` đến `04_04`), sau khi khắc phục treo kernel Spark 4.2.0 ở `04_01` (`_ = df_prepared.count()`) và loại bỏ 1 ô thiếu nhãn trước khi chia Train/Test ở `04_04`.

---

## 5.3. Phân cụm Sinh thái Tự nhiên (`04_01` & `04_02`)

### Thiết lập Đặc trưng & Chuẩn hóa
- **Tập 9 đặc trưng đầu vào:** `elevation_m`, `slope_deg`, `soil_ph_clean`, `soil_sand_pct`, `soil_clay_pct`, `soil_soc_g_kg`, `climate_precip_annual_mm`, `climate_temp_annual_mean_c`, `climate_solar_rad_mj_m2_day` trên toàn bộ **22,160 ô lưới**.
- **Chuẩn hóa:** `VectorAssembler` -> `StandardScaler(withMean=True, withStd=True)` đưa về không gian Z-Score ($\mu=0, \sigma=1$).
- **Bộ đánh giá:** `ClusteringEvaluator(metricName="silhouette", distanceMeasure="squaredEuclidean")`, cùng chỉ số chi phí nội cụm `trainingCost` (WSSSE).

### Thử nghiệm Tham số $k = 3 \dots 7$ và So sánh K-Means vs Bisecting K-Means

| Thuật toán | Số cụm $k$ | Silhouette Score | Training Cost (WSSSE) | Đánh giá & Quyết định |
|---|---:|---:|---:|---|
| `KMeans` (`seed=42, maxIter=30`) | 3 | 0.4264 | 113,077.78 | Quá thô, gộp các tiểu vùng chuyển tiếp đông–tây. |
| **`KMeans` (`seed=42, maxIter=30`)** | **4** | **0.4678** | **85,456.01** | **Được chọn**: Đỉnh điểm uốn khuỷu tay (Elbow), phân tách rõ ranh giới địa hình–khí hậu–đất đai và tương hợp khả năng diễn giải nông học. |
| `KMeans` | 5 | 0.4652 | 71,393.35 | Silhouette giảm nhẹ so với $k=4$. |
| `KMeans` | 6 | 0.5002 | 58,863.65 | Silhouette cao hơn nhưng xé lẻ các vùng chuyển tiếp gây khó lập chính sách cấp tỉnh. |
| `KMeans` | 7 | 0.4996 | 51,615.05 | Không cải thiện độ tách biệt so với $k=6$. |
| `BisectingKMeans` | **4** | **0.3790** | **108,370.18** | Kém hơn `KMeans` chuẩn cả về Silhouette (`-0.0888`) lẫn WSSSE (`+22,914`). |

![So sánh Silhouette, Elbow WSSSE và phân bố kích thước 4 cụm K-Means](figures/04_01_kmeans_silhouette_elbow.png)

### Hồ sơ Thực tế 4 Cụm Sinh thái ($K = 4$) & Cảnh báo Dữ liệu Cụm 3 (`04_02`)

| Cụm (`cluster_id`) | Số ô lưới | Tỷ lệ (%) | Độ cao TB (m) | Độ dốc TB (°) | pH TB | Cát (%) | Sét (%) | SOC (g/kg) | Mưa TB (mm/năm) | Nhiệt TB (°C) | GAEZ Ngô TB (kg/ha) | GAEZ Lạc TB (kg/ha) | Đặc điểm & địa bàn thực tế |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **Cụm 0** | 8,304 | 37.47% | 697.4 (max 1672.3) | **12.0** | 5.63 | 35.3 | 33.4 | **41.6** | **1,837** | 24.3 | 3,109.9 | 1,725.0 | Đồi núi cao, dốc, mưa nhiều, giàu mùn rừng (*KBang 88.8%, Mang Yang 60.4%, Vân Canh 58.1%*). |
| **Cụm 1** | 4,436 | 20.02% | 388.8 | 3.5 | 5.80 | 35.6 | 31.2 | 25.4 | **1,285** | **26.5** | **5,191.9** | **2,240.2** | Vùng đồng bằng/bán bình nguyên Tây Nam khô nóng hơn (*Chư Prông 99.9%, Đức Cơ 99.6%, Ia Grai 64.2%*); tiềm năng GAEZ cao nhất. |
| **Cụm 2** | 8,924 | 40.27% | 270.1 | 4.4 | **6.01** | 34.6 | **33.7** | 29.4 | 1,718 | 24.3 | 5,084.3 | 2,048.3 | Thung lũng – chuyển tiếp – duyên hải đất thịt/sét nhẹ trung tính (*Krông Pa 65.1%, Kông Chro 54.8%, Hoài Ân 57.8%*). |
| **Cụm 3** | **496** | 2.24% | 144.8 (min -32.6) | 3.0 | 5.80 | **0.0** | **0.0** | **1.2** | 1,731 | 24.4 | 4,049.7 | 1,805.0 | **Cụm dị biệt NoData SoilGrids**: Đúng **496 ô mặt nước/đô thị** bị `01_06` gán `sand=0.0, clay=0.0`, `03_01` Winsorize `soc=1.20` và `03_04` điền `pH=5.80`! |

> **Phản biện trung thực về `04_02`:** Đoạn mô tả văn bản in tĩnh trong `04_02` trước đây gán nhãn cố định cho Cụm 1/2/3 theo lần chạy cũ trước khi sửa lượng mưa NASA; khi kiểm tra bảng số liệu thực tế ở trên, **Cụm 3 thực chất là 496 ô NoData SoilGrids (`sand=0, clay=0, soc=1.2`) bị tách thành một cụm riêng** (do đó không nên diễn giải Cụm 3 hoàn toàn là "đồng bằng cát ven biển" mà là cụm mask mặt nước/đô thị/khuyết thiếu đất). Bất chấp nhãn mô tả văn bản tĩnh cũ, chỉ số thuật toán **K-Means k=4 (`0.4678` vs `0.3790`)** là hoàn toàn chính xác từ dữ liệu đo mới.

---

## 5.4. Mô hình Hồi quy Dự báo Năng suất Tiềm năng (`04_04` & `06_02`)

### Phân biệt Bắt buộc: Năng suất Tiềm năng FAO GAEZ v5 vs Năng suất Thu hoạch Thực tế
- Nhãn mục tiêu huấn luyện (`maize_potential_yield_kgha`, `peanut_potential_yield_kgha`) là **năng suất tiềm năng nước trời sinh thái (Agro-ecological Potential Yield)** mô phỏng bởi **FAO/IIASA GAEZ v5 (AgERA5 2001–2020)** ở lưới thô ~9 km.
- Do đó, `RandomForestRegressor` và `LinearRegression` đóng vai trò **mô hình thay thế xấp xỉ (Surrogate Model)** học ánh xạ từ địa hình–đất–khí hậu 1 km tới tiềm năng GAEZ v5, **KHÔNG PHẢI mô hình dự báo năng suất thu hoạch thực tế tại nông hộ** (vốn phụ thuộc thêm giống lai F1, tưới bổ sung, phân bón và canh tác).

### Bảng So sánh Toàn diện: Linear Regression vs Random Forest (Random Split vs Spatial Block Split)

| Cây trồng (Target) | Thuật toán & Siêu tham số | Phương pháp chia | Tập đánh giá ($n$) | $R^2$ | RMSE (kg/ha) | MAE (kg/ha) | Minh chứng |
|---|---|---|---|---:|---:|---:|---|
| **Ngô** (`maize_potential_yield_kgha`) | `LinearRegression` (`maxIter=50, regParam=0.1, elasticNetParam=0.2`) | Random 80/20 (`seed=42`) | Train (`17,855`) | 0.3616 | 1,938.7 | 1,567.4 | `AuditMLInspect` |
| **Ngô** | `LinearRegression` | Random 80/20 | **Test (`4,304`)** | **0.3623** | **1,922.9** | **1,550.6** | `04_04` |
| **Ngô** | `LinearRegression` | Spatial Block (6 huyện holdout) | Train (`18,461`) | 0.3829 | 1,948.7 | 1,583.4 | `AuditMLInspect` |
| **Ngô** | `LinearRegression` | Spatial Block (6 huyện holdout) | **Test (`3,698`)** | **0.1828** | **1,903.0** | **1,518.9** | `AuditMLInspect` |
| **Ngô** | `RandomForestRegressor` (`numTrees=50, maxDepth=8, seed=42`) | Random 80/20 | Train (`17,855`) | 0.6880 | 1,355.4 | 1,013.3 | `AuditMLInspect` |
| **Ngô** | **`RandomForestRegressor`** | Random 80/20 | **Test (`4,304`)** | **0.6603** | **1,403.5** | **1,041.7** | `04_04` + `06_02` |
| **Ngô** | `RandomForestRegressor` | Spatial Block (6 huyện holdout) | Train (`18,461`) | 0.6968 | 1,365.9 | 1,029.4 | `AuditMLInspect` |
| **Ngô** | **`RandomForestRegressor`** | Spatial Block (6 huyện holdout) | **Test (`3,698`)** | **0.5298** | **1,443.6** | **1,093.7** | `06_02` |
| **Lạc** (`peanut_potential_yield_kgha`) | `LinearRegression` (`maxIter=50, regParam=0.1, elasticNetParam=0.2`) | Random 80/20 | Train (`17,855`) | 0.1429 | 612.9 | 531.0 | `AuditMLInspect` |
| **Lạc** | `LinearRegression` | Random 80/20 | **Test (`4,304`)** | **0.1385** | **613.7** | **532.7** | `04_04` |
| **Lạc** | `LinearRegression` | Spatial Block (6 huyện holdout) | Train (`18,461`) | 0.1786 | 591.6 | 501.2 | `AuditMLInspect` |
| **Lạc** | `LinearRegression` | Spatial Block (6 huyện holdout) | **Test (`3,698`)** | **-0.1218** | **737.1** | **667.3** | `AuditMLInspect` |
| **Lạc** | `RandomForestRegressor` (`numTrees=50, maxDepth=8, seed=42`) | Random 80/20 | Train (`17,855`) | 0.5228 | 457.3 | 341.9 | `AuditMLInspect` |
| **Lạc** | **`RandomForestRegressor`** | Random 80/20 | **Test (`4,304`)** | **0.4900** | **472.2** | **349.0** | `04_04` + `06_02` |
| **Lạc** | `RandomForestRegressor` | Spatial Block (6 huyện holdout) | Train (`18,461`) | 0.5032 | 460.1 | 351.9 | `AuditMLInspect` |
| **Lạc** | **`RandomForestRegressor`** | Spatial Block (6 huyện holdout) | **Test (`3,698`)** | **0.4420** | **519.9** | **393.3** | `06_02` |

![Biểu đồ giá trị dự đoán vs thực tế GAEZ, Feature Importance và So sánh Random vs Spatial Block](figures/04_04_rf_pred_vs_actual_importance.png)

### Phân tích Sai số & Khả năng Tổng quát hóa
1. **Phi tuyến tính vượt trội tuyến tính:** Trên Random Split, RF đạt $R^2 = 0.6603$ (Ngô) và $0.4900$ (Lạc), bỏ xa Linear Regression ($0.3623$ và $0.1385$). Đặc biệt ở **Spatial Block Holdout**, Linear Regression cho Lạc sụp đổ xuống $R^2 = -0.1218$ (kém hơn cả dự đoán trung bình hằng số!), trong khi RF giữ được $R^2 = 0.5298$ (Ngô) và $0.4420$ (Lạc).
2. **Suy giảm khi loại bỏ rò rỉ lân cận (`Random` -> `Spatial Block`):**
   - Ngô giảm $\Delta R^2 = -0.1305$ (`0.6603 -> 0.5298`, RMSE tăng từ `1,403.5` lên `1,443.6 kg/ha`).
   - Lạc giảm $\Delta R^2 = -0.0480$ (`0.4900 -> 0.4420`, RMSE tăng từ `472.2` lên `519.9 kg/ha`).
   - Điều này chứng minh `Random Split` đã hưởng lợi từ việc các ô 1 km lân cận chia sẻ cùng pixel GAEZ ~9 km; con số trung thực về khả năng tổng quát hóa sang huyện mới phải là **Spatial Block Split**.
3. **Cân bằng theo hai tiểu vùng (`04_04`):** Sai số trung bình vùng cho thấy mô hình không thiên lệch nặng về phía Đông hay Tây: Tây Gia Lai (`15,892` ô: actual `4,600.6` vs pred `4,586.8 kg/ha` ngô; actual `1,987.0` vs pred `1,980.1 kg/ha` lạc); Bình Định (`6,268` ô: actual `3,689.2` vs pred `3,722.3 kg/ha` ngô; actual `1,892.0` vs pred `1,910.6 kg/ha` lạc).
4. **Hạn chế tự nhiên không vượt quá $R^2 \approx 0.66$:** Độ phân giải khí hậu chỉ có 13 điểm MERRA-2 (tạo các dải đứng trên đồ thị phân tán) và nhãn GAEZ thô ~9 km (tạo các dải ngang), làm giảm lượng biến thiên cục bộ có thể giải thích được từ 9 biến đầu vào.

---

## Chi tiết Từng Notebook Giai đoạn 4 (Tóm tắt 10 điểm)

| Notebook | Mục tiêu & Thao tác chính | Công cụ & Cơ sở lý thuyết | Đầu vào -> Đầu ra | Kết quả đo & Minh chứng |
|---|---|---|---|---|
| `04_01_PhanCum_KMeans.ipynb` (`78.229s`, PASS) | Huấn luyện `KMeans` (`k=3..7`) và `BisectingKMeans` (`k=4`), lưu model & phân cụm; sửa lỗi treo cache Spark 4.2.0 (`_ = df_prepared.count()`). | Spark MLlib `Pipeline`, `VectorAssembler`, `StandardScaler`, `KMeans`, `BisectingKMeans` (*Bài 7, tr.11–13, 45–51*). | `agripulse_feature_matrix_1km.parquet` -> `ecological_clusters_staging.parquet` + `models/kmeans_ecological_k4` | **K=4 Silhouette `0.4678`** (`WSS=85,456.01`) > Bisecting `0.3790`. [04_01](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/04_01_PhanCum_KMeans.txt) |
| `04_02_DanhGia_PhanCum.ipynb` (`40.655s`, PASS) | Tính thống kê 14 chỉ số nông học theo 4 cụm, ma trận phân bố theo 12 huyện lớn, đối chiếu độc lập với năng suất GAEZ & khoảng cách quốc lộ. | PySpark DataFrame `groupBy`/`agg`, SparkSQL (*Bài 5 & 6*). | `ecological_clusters_staging.parquet` -> `ecological_clusters_summary.parquet` | Xác nhận Cụm 1 năng suất GAEZ cao nhất (`5,191.9` kg/ha ngô); phát hiện Cụm 3 gồm 496 ô khuyết SoilGrids. [04_02](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/04_02_DanhGia_PhanCum.txt) |
| `04_03_PhanTich_KhiHau_ThoiVu.ipynb` (`63.563s`, PASS) | Tính lượng mưa chuẩn theo **số ngày thực từng tháng**, hệ số biến động $CV$, cửa sổ trượt 4 tháng (`13 trạm × 12 tháng = 156 chu kỳ`) và rủi ro 7 ngày Open-Meteo. | PySpark Window Functions, `dayofmonth(last_day(...))` (*Bài 5, tr.12–25*). | `climate_nasa_power_staging`, `open_meteo_*` -> `climate_crop_calendar.parquet` (**156 × 10**) | Tách rõ Tây Gia Lai (gieo T5 đón mưa 900–1,200mm) vs Đông Bình Định (gieo T12–T1 né lũ); phân tách rạch ròi dự báo 7 ngày với chuẩn vụ 21 năm. [04_03](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/04_03_PhanTich_KhiHau_ThoiVu.txt) |
| `04_04_HoiQuy_NangSuat.ipynb` (`68.614s`, PASS) | Loại 1 ô thiếu nhãn trước `randomSplit([0.8, 0.2], seed=42)`, fit `StandardScaler` chỉ trên Train, huấn luyện `LinearRegression` & `RandomForestRegressor` cho Ngô & Lạc, xuất mô hình & dự báo. | Spark MLlib Regression, `RegressionEvaluator` (*Bài 7, tr.42–44*). | `agripulse_feature_matrix_1km.parquet` -> `crop_yield_predictions_staging.parquet` (**22,160 × 9**) + `models/rf_regressor_{maize,peanut}` | Ngô RF Test `R²=0.6603` (`RMSE=1403.5`); Lạc RF Test `R²=0.4900` (`RMSE=472.2`). [04_04](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/04_04_HoiQuy_NangSuat.txt) |

---

## Đối chiếu với Báo cáo Trước (`04_machine_learning_report.md`)
- **K-Means:** Báo cáo cũ ghi `k=4 Silhouette = 0.3994` (Bisecting `0.2730`). Sau khi sửa lượng mưa NASA theo ngày lịch thực ở `03_04`, **Silhouette tăng lên `0.4678` (Bisecting `0.3790`)**, độ tách cụm rõ rệt hơn.
- **Random Forest:** Báo cáo cũ ghi Ngô `R² = 0.6171` (`RMSE 1,491.3`), Lạc `R² = 0.4251` (`RMSE 502.3`), đồng thời mô tả cũ từng phát hiện lỗi điền `0.0` cho ô thiếu và fit scaler toàn bộ. Ở mã hiện tại đã sửa chuẩn (`train=17,855`, `test=4,304`, fit scaler chỉ trên Train) và đo kết quả mới Ngô `R² = 0.6603` (`RMSE 1,403.5`), Lạc `R² = 0.4900` (`RMSE 472.2`).
