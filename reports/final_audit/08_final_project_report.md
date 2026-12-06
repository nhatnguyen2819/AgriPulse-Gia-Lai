# Báo cáo Tổng hợp Bảo vệ Đồ án: AgriPulse Gia Lai

**Ngày hoàn tất kiểm chứng:** 02/12/2026  
**Phạm vi:** Rà soát, khắc phục lỗi tối thiểu, thực thi tuần tự lại 100% pipeline 34 notebooks, kiểm chứng HDFS/PySpark, đánh giá ML/DSS, kiểm thử tự động & E2E website trên bản sao cô lập `.runtime/notebook_audit_workspace` (bảo toàn 100% SHA-256 dữ liệu gốc `data/raw` & `data/reference` trên 146/146 tệp).

---

## 1. Tổng quan Kết quả Thực thi Toàn Pipeline (`34/34 PASS`)

| Giai đoạn | Số Notebook | Kết quả lượt mới | Tổng thời gian (s) | Báo cáo chuyên đề chi tiết |
|---|---:|---|---:|---|
| 1. Kiểm kê & Thu thập dữ liệu (`01_00`–`01_11`) | 12 | **12/12 PASS** | 778.8s | [01_data_collection_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/01_data_collection_report.md) |
| 2. Lưu trữ HDFS & Xử lý Spark (`02_01`–`02_04`) | 4 | **4/4 PASS** | 242.1s | [02_hadoop_spark_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/02_hadoop_spark_report.md) |
| 3. Tiền xử lý & Khám phá EDA (`03_01`–`03_04`) | 4 | **4/4 PASS** | 270.7s | [03_data_preprocessing_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/03_data_preprocessing_report.md) |
| 4. Học máy Phân cụm & Hồi quy (`04_01`–`04_04`) | 4 | **4/4 PASS** | 251.1s | [04_feature_selection_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/04_feature_selection_report.md), [05_machine_learning_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/05_machine_learning_report.md) |
| 5. Hệ thống Hỗ trợ Quyết định DSS (`05_01`–`05_05`) | 5 | **5/5 PASS** | 181.9s | [06_decision_support_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/06_decision_support_report.md) |
| 6. Nghiệm thu Chất lượng & Website (`06_01`–`06_05`) | 5 | **5/5 PASS** | 474.7s | [07_website_testing_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/07_website_testing_report.md) |
| **Toàn bộ Hệ thống (`01` – `06`) + Web/API** | **34** | **34/34 PASS** + `11/11 pytest` + `15/15 API` + `5/5 routes` | **~2,199.3s (~36.7 phút)** | [notebook_execution_report.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/notebook_execution_report.csv) |

---

## 2. Các Lỗi Đã Khắc phục trong Đợt Kiểm chứng (Giữ nguyên Kiến trúc & Thuật toán)

1. **Khởi động & kết nối HDFS WSL2 Ubuntu:** Khởi chạy `NameNode`, `DataNode`, `SecondaryNameNode` (`172.27.81.146:9000`) không format lại metadata; cấu hình `NO_PROXY=localhost,127.0.0.1` vượt qua proxy Windows `127.0.0.1:56992` để truy cập NameNode UI (`9870`).
2. **Sửa lỗi treo Spark 4.2.0 `AdaptiveSparkPlanExec` ở `04_01_PhanCum_KMeans.ipynb` (Cell 4):** Thêm `_ = df_prepared.count()` ngay sau `.cache()` để hiện thực hóa cache trước khi `KMeans.preferBlockSolver -> Dataset.first()` kích hoạt bế tắc con trỏ kế hoạch thích nghi.
3. **Sửa rò rỉ dữ liệu & xử lý nhãn thiếu ở `04_04_HoiQuy_NangSuat.ipynb` (Cell 4):** Loại bỏ 1 ô thiếu nhãn GAEZ khỏi tập Train/Test trước `randomSplit([0.8, 0.2], seed=42)` (thay vì điền `0.0`), và chuyển `scaler.fit()` vào riêng tập `train_raw` (`17,855` ô) trước khi biến đổi `test_raw` (`4,304` ô), vẫn giữ đủ `22,160` ô ở `df_features` cho bước suy luận.
4. **Sửa lỗi thiếu cột khi chạy tuần tự trong Giai đoạn 5:** Sửa `best_sowing_month` alias từ `sowing_month` ở Cell 8 của `05_02` và `05_03`; khôi phục cột `primary_limiting_factor` ở Cell 6 của `05_05` để tương thích với `06_05`.
5. **Sửa công thức quy đổi mưa NASA POWER (`mm/day` -> `mm/tháng`, `mm/năm`):** Áp dụng số ngày lịch thực tế từng tháng kể cả năm nhuận trên toàn bộ 21 năm (2005–2025) thay cho hệ số ước lượng cũ (`30.4`/`365.25`).

---

## 3. Bảng Đối chiếu Số liệu: Báo cáo Cũ (`reports/02..07`) vs Kết quả Kiểm chứng Mới

| Chỉ số / Kết quả | Báo cáo trước (`reports/02..07`) | Kết quả kiểm chứng mới (02/12/2026) | Nguyên nhân thay đổi & giải thích minh bạch |
|---|---|---|---|
| Trạng thái chạy toàn bộ 34 notebooks | `04_01` RUNNING, `04_02`..`06_01` FAIL (`24 PASS / 1 RUNNING / 9 FAIL`) | **34/34 PASS** | Sửa triệt để deadlock cache Spark 4.2.0 (`04_01`), lọc nhãn thiếu trước chia tập (`04_04`), và sửa tên cột (`05_02`, `05_03`, `05_05`). |
| Số ô ngoại lai pH & số ô Winsorized | `03` cũ ghi **621** (<5.0 hoặc >6.6); `04` cũ ghi **16** | **77 ô** (chỉ ở cận trên `> 6.555`, **`0` ô < 5.0**, raw min = `5.20`) | Kiểm chứng trực tiếp từ `03_01` `approxQuantile(0.01)` và `gold_checks.json` xác nhận `ph_value_changed == is_ph_winsorized == 77`; không có ô pH cực chua nào bị cắt. |
| Tương quan Pearson `r(pH, Clay)` & `r(pH, Elev)` | `03_02` raw output ghi `+0.857` và `-0.065` | `dropna` / Gold: **`+0.061..+0.104`** và **`-0.799..-0.815`** | **Phát hiện bẫy Spark `stat.corr()`:** quy `496` giá trị `NULL` của `pH` thành `0.0` (trùng với `clay=0.0` tại mặt nước), tạo tương quan giả `+0.857`. |
| K-Means $k=4$ Silhouette vs Bisecting | `0.3994` vs `0.2730` | **`0.4678` vs `0.3790`** (`WSS=85,456` vs `108,370`) | Ảnh hưởng trực tiếp sau khi chuẩn hóa lượng mưa NASA theo ngày lịch thực (`03_04`); lưu ý **Cụm 3 (`496` ô)** gom nhóm các ô NoData SoilGrids (`sand=0, clay=0`). |
| Random Forest Ngô (Random / Spatial Block) | Random `R² = 0.6171` (`RMSE 1491.3`) | Random **`R² = 0.6603` (`RMSE 1403.5`)**, Spatial **`R² = 0.5298` (`RMSE 1443.6`)** | Kết hợp mưa lịch thực, loại 1 ô thiếu nhãn thay vì điền `0`, và fit `StandardScaler` chỉ trên Train. |
| Random Forest Lạc (Random / Spatial Block) | Random `R² = 0.4251` (`RMSE 502.3`) | Random **`R² = 0.4900` (`RMSE 472.2`)**, Spatial **`R² = 0.4420` (`RMSE 519.9`)** | Như trên; Linear Regression Lạc sụp đổ trên Spatial Block (`R² = -0.1218`), khẳng định ưu thế mô hình cây phi tuyến. |
| Spark Benchmark (531,840 dòng, median 5 runs) | RDD `4.7577s`, DF `0.2183s`, SQL `0.1739s` | **RDD `28.9775s`, DF `0.2520s`, SQL `0.2502s`** (**~115x**) | Đo chuẩn Spark 4.2.0 trên 531,840 kịch bản đầy đủ với `worker.reuse=false`; DataFrame/SQL ổn định ~0.25s. |
| Kiểm thử Tự động & Live Web E2E | `11/11 pytest`, API cũ chưa đo đủ POST | **`11/11 pytest`**, **`15/15 API`** (gồm `POST /recommendations` `14.16ms`, `POST /analyze-polygon` `14.38ms`), **5/5 routes + mobile**, **phát hiện 1 bug chữ cứng ở `BigDataPage.tsx` L101** | `BigDataPage.tsx` dòng 101 vẫn in text tĩnh `0.3994 / 0.2730` dù biểu đồ bên dưới đã cập nhật động `0.4678`. |

---

## 4. Tổng kết Tình trạng Hoàn thiện Các Thành phần (Trung thực & Rõ ràng)

### Đã hoàn thành đầy đủ (Verified)
- Thu thập, chuẩn hóa và đồng bộ 11+ nhóm nguồn dữ liệu vào lưới chuẩn **22,160 ô 1 km (`EPSG:32649`)** với `0` khóa trùng hoặc thiếu.
- Vận hành thực tế hệ sinh thái **WSL2 HDFS (`NameNode/DataNode/SecondaryNameNode`) + Apache Spark `4.2.0`** theo 4 tầng Raw/Staging/Processed/Serving; chứng minh Catalyst/Tungsten tăng tốc ~115x so với RDD.
- Triển khai đầy đủ **K-Means (`k=4`)**, **Linear Regression** & **Random Forest Surrogate (`531,840` kịch bản DSS 12 tháng)**, kiểm soát rò rỉ dữ liệu (`StandardScaler` trên Train, loại biến GAEZ khỏi predictors, đối chiếu Spatial Block Split).
- Xây dựng **DSS Engine (`05_01–05_05` + `dss_engine.py`)** đạt `9/9` ca kiểm thử biên và **Website GIS FastAPI + React/MapLibre (`11/11 pytest`, `15/15 API <87ms`, `5/5 routes Chrome 0 errors`)**.

### Hoàn thành một phần / Có giới hạn cần công bố khi bảo vệ
- **Cụm 3 K-Means (`496` ô):** Gom nhóm các ô khuyết SoilGrids (`sand=0, clay=0`) do mã hóa NoData thành `0.0` từ Giai đoạn 1.
- **Imputation ở Gold (`03_04`):** `03_01` minh họa trung bình cấp huyện nhưng `03_04` sử dụng fallback cố định toàn vùng (`450.0 m`, `7.0°`, `5.8 pH`).
- **Tách dữ liệu:** Chỉ chia 2 tập Train/Test (80/20 & Spatial Block 6 huyện); **chưa tách tập Validation độc lập** và **chưa kiểm thử hold-out theo pixel nguồn GAEZ (~9 km) hoặc theo thời gian**.
- **Nhãn `"Luân canh Ngô - Lạc"`:** Hiện chỉ là phân loại tĩnh dựa trên độ lệch điểm thích nghi `|score_maize - score_peanut| <= 5.0`.
- **Chữ cứng trên UI:** [BigDataPage.tsx](file:///D:/BigData/AgriPulse_GiaLai/application/frontend/src/pages/BigDataPage.tsx#L101) hiển thị text tĩnh `0.3994 / 0.2730` chưa đồng bộ với số mới `0.4678`.
- **Nguồn NSO, Giá nông sản & Hạ tầng OSM:** Được giữ lại để kiểm tra kỹ thuật nhưng đã gắn cờ `UNVERIFIED_LEGACY_SYNTHETIC` / `APPROXIMATE_HAND_ENTERED_NODES` và loại khỏi mô hình ML & dự báo tài chính.

### Chưa triển khai (Not Implemented)
- **PCA (`fit`/`transform`)**: Không có bước giảm chiều PCA trong mã thực thi (chỉ nhắc lý thuyết *Bài 7*).
- **Dự báo lợi nhuận nông hộ (`net_profit_vnd_ha`)**: Đã loại bỏ khỏi phạm vi DSS chính (`profit_forecast_included=False`) vì thiếu dữ liệu chi phí thực địa.
- **Tối ưu hóa luân canh đa vụ động & kiểm kê hiện trạng sử dụng đất (LULC/rừng đặc dụng) thực địa**.
- **Dự báo năng suất thu hoạch thực tế cấp nông hộ** (hiện tại RF chỉ xấp xỉ *năng suất tiềm năng FAO GAEZ v5*).

---

## 5. Tài liệu & Quy trình Tái lập

Toàn bộ kết quả kiểm chứng, bảng CSV chuẩn hóa (`data_inventory.csv`, `data_dictionary.csv`, `missing_values_report.csv`, `outlier_analysis_report.csv`, `model_comparison.csv`, `agronomic_rules.csv`, `dss_class_distribution.csv`, `notebook_execution_report.csv`, `previous_comparison.csv`), 8 biểu đồ khoa học tại `reports/final_audit/figures/` và 8 ảnh chụp Chrome tại `reports/final_audit/screenshots/` có thể tái lập bằng chuỗi lệnh:
1. Khởi động HDFS WSL2 (`/home/nguyen/bigdata/hadoop/sbin/start-dfs.sh`)
2. `python -X utf8 scripts/audit_notebooks.py`
3. `python -X utf8 scripts/notebook_data_inventory.py`
4. `pytest tests/ -v` (trên workspace đã đồng bộ Serving)
5. `python -X utf8 scripts/final_audit_web.py`
