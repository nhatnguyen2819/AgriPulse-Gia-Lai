# Báo cáo Nghiệm thu Nền tảng Big Data & Giai đoạn 6 (Evaluation & Verification)

**Dự án:** Hệ thống Hỗ trợ Quyết định Trồng trọt tỉnh Gia Lai (AgriPulse Gia Lai)  
**Phạm vi kiểm tra:** 29 Notebook (GĐ 1–5), 5 Notebook mới (GĐ 6), HDFS (`/agripulse/`), Mô hình Spark MLlib, Serving Layer.

---

## 1. Kết quả Nghiệm thu Nền tảng Dữ liệu & Mô hình (Nhiệm vụ 1)

| Hạng mục kiểm định | Kết quả thực tế đo được | Ghi chú & Hành động chuẩn hóa |
| :--- | :--- | :--- |
| **29 Notebook (GĐ 1–5)** | 193/193 Code Cell có output, **0 lỗi** | Đã xác minh chạy độc lập và khớp với Serving Layer. |
| **Gold Matrix (HDFS & Local)** | **22.160 ô lưới** × **47 thuộc tính** | Khóa `grid_id` duy nhất 100%, không trùng lặp. |
| **Tổ hợp DSS (531.840 kịch bản)** | **531.840 dòng** (`22.160 × 2 cây × 12 tháng`) | `left_anti join` kiểm tra 0 khóa thiếu, 0 trùng lặp. |
| **FAO GAEZ v4 vs v5** | Phát hiện `sources.json` ghi v4, dữ liệu thực tải là **GAEZ v5** (`AgERA5 2001-2020`) | Đã cập nhật ghi chú kiểm toán trong `config/sources.json` và hiển thị minh bạch trên Website. |
| **Dữ liệu gốc vs Nội suy** | `is_elev_imputed`: **21 ô**, `is_soil_imputed`: **496 ô**, `is_ph_winsorized`: **16 ô** | Khẳng định rõ giá trị nội suy KHÔNG phải quan trắc thực địa. |
| **Ý nghĩa `data_reliability_score`** | Dao động `[0.80, 1.00]`, TB `0.9954` | Chỉ phản ánh độ đầy đủ và khoảng cách tới trạm khí tượng (TB `23.16 km`), KHÔNG phải xác suất dự báo chính xác. |
| **Random Forest & Rò rỉ không gian** | **Ngô**: Random Split $R^2=0.6171$ (RMSE `1513.0`) vs Spatial Block Hold-out 6 huyện $R^2=0.4316$ (RMSE `1587.1`). **Lạc**: Random $R^2=0.4251$ (RMSE `502.3`) vs Spatial Block $R^2=0.3471$ (RMSE `562.4`). | Random Split làm phồng $R^2$ do tự tương quan không gian giữa các ô 1 km lân cận. Chuẩn hóa tên gọi RF là **Mô hình xấp xỉ năng suất tiềm năng FAO GAEZ v5**. |
| **Quy tắc nông học & Đất chua** | `soil_ph_clean` lưới 1 km từ `5.2`–`6.6` nên quy tắc `pH < 5.0` không kích hoạt ở mức trung bình ô. Phát hiện lỗi thiếu chặn cứng `N` khi người dùng nhập `pH < 4.5`. | Đã sửa trực tiếp trong `src/decision_engine/dss_engine.py`: áp dụng chặn cứng hạng `N` (≤ 39 điểm) khi `pH < 4.5` (ngô) hoặc `< 4.8` (lạc) và yêu cầu xét nghiệm đất thực địa. |
| **Đất rừng, Mặt nước & Lợi nhuận** | Phát hiện **38 ô** `elevation < 0`, **48 ô** GAEZ NoData/Nước, **157 ô** `slope > 25°`. `cost_per_ha_vnd` trong bản nháp là hằng số giả định (`20/23/26 triệu`). | **Loại bỏ dự báo lợi nhuận** khỏi phạm vi chính DSS (`profit_forecast_included = False`). Chặn canh tác mặt nước/đất rừng/dốc cực đoan và luôn cảnh báo xác minh hiện trạng đất thực địa. |

---

## 2. Benchmark Hiệu năng Spark (06_03_Benchmark_Hadoop_Spark.ipynb)

Thực hiện trên **cùng dữ liệu (531.840 kịch bản đánh giá)**, **cùng tác vụ lọc `suitability_score >= 65` & gom nhóm theo `(district_name, crop_id)`**, **cùng cấu hình (`local[*]`, 4g driver memory, 8 partitions)**, qua **5 lần đo lặp lại** sau warm-up:

| Công cụ xử lý | Trung vị (Median) | Trung bình | Min | Max | Độ lệch chuẩn |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Spark RDD** (`filter/map/reduceByKey`) | **4.7577 s** | 4.8545 s | 4.7377 s | 5.0549 s | 0.1490 s |
| **Spark DataFrame DSL** | **0.2183 s** | 0.2067 s | 0.1685 s | 0.2424 s | 0.0298 s |
| **SparkSQL** (Catalyst Optimizer) | **0.1739 s** | 0.1731 s | 0.1403 s | 0.1976 s | 0.0227 s |

*Đọc Parquet Local (22.160 ô lưới, 5 lần): Trung vị `0.1805 s`.*

---

## 3. Kết quả Kiểm thử Biên DSS (06_04_KiemThu_DSS.ipynb)

Toàn bộ **9/9 kịch bản kiểm thử biên** (8 nhóm tình huống theo yêu cầu, tách riêng mặt nước & chưa xác định hiện trạng sử dụng đất) đều đạt **PASS**:
1. `TC01_DatChua` (`pH = 4.2`) $\rightarrow$ `N` (chặn cứng độ chua cực đoan, hướng dẫn xét nghiệm đất & bón vôi).
2. `TC02_DiaHinhDoc` (`slope = 28.5°`) $\rightarrow$ `N` (`suitability_score = 0.0`).
3. `TC03_ThieuDuLieuDat` (`soil_ph = None`) $\rightarrow$ `INSUFFICIENT_DATA` (`Không đủ dữ liệu`).
4. `TC04_KhongNuocTuoi` (Tháng 12, `irrigation = False`) $\rightarrow$ `S2` (`s_clim = 55.0`, cảnh báo thiếu nước).
5. `TC05_MuaLonGieoTrong` (`forecast_7d = 185 mm`) $\rightarrow$ Trừ điểm phạt mưa ngắn hạn và phát cảnh báo thối hạt.
6. `TC06_DuBaoHetHan` (Tuổi dự báo `126h > 24h`) $\rightarrow$ `forecast_status = EXPIRED`, bỏ qua mưa quá hạn, dùng khí hậu lịch sử, không sinh dữ liệu giả.
7. `TC07_NgoaiPhamViGiaLai` (Hà Nội `21.03, 105.85`) $\rightarrow$ `OUT_OF_BOUNDS`.
8. `TC08a_MatNuoc` (`elevation = -6.0 m`) $\rightarrow$ `RESTRICTED_LAND_USE` (`N`, `0.0`).
9. `TC08b_ChuaXacDinhSuDungDat` (`land_use = unknown`) $\rightarrow$ Hiển thị mức phù hợp sinh thái kèm cảnh báo bắt buộc xác minh thực địa và `profit_forecast_included = False`.
