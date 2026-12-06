# BÁO CÁO HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH ĐA CÂY TRỒNG, THỜI VỤ VÀ LUÂN CANH (GIAI ĐOẠN 05)

## 1. Kiến trúc & Phương pháp Hybrid DSS 3 Tầng (`05_06` – `05_09`)
Hệ thống DSS mở rộng cho **6 cây trồng (`MZE` Ngô, `GRD` Lạc, `GRM` Đậu xanh, `SES` Mè, `SPO` Khoai lang, `SOY` Đậu tương) × 2 chế độ nước (`rainfed`, `irrigated`)** được triển khai trực tiếp bằng **PySpark DataFrame / Spark SQL** qua 4 notebook kế tiếp (`05_06`–`05_09`), đồng bộ vào `data/serving/multicrop/` và **HDFS `/agripulse/multicrop/dss/`**, bảo toàn `100%` mô hình legacy (`kmeans_ecological_k4`, `rf_regressor_*`), `data/serving/`, `/agripulse/serving/` và website hiện tại.

1. **Nhóm 1 – Kiểm soát Dữ liệu, Loại trừ & Rào cản Lớp phủ (`05_06`):**
   - Bảo toàn nguyên trạng **`459` ô ngoài miền mô hình hóa** (`341` `VERIFIED_WATER_BODY`, `98` `VERIFIED_BUILTUP_URBAN`, `20` `UNDETERMINED_OR_EDGE`), **`48` ô `GAEZ NoData`** và **`157` ô dốc cực đoan `> 25°`** (TCVN 8409:2010 Cấp V -> `dss_fao_class = 'N'`). Các ô bị loại trừ (`616` ô) hoàn toàn **không được gán điểm hành động hay khuyến nghị cây trồng**.
   - Tách riêng **`14.581` ô có rào cản sử dụng đất** theo `ESA WorldCover 2021` (`14.353` ô phủ cây gỗ `Tree cover >= 50%`, `154` ô xây dựng, `74` ô mặt nước) thành trạng thái `RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION`: hệ thống vẫn lưu điểm tiềm năng sinh lý (`dss_biophysical_score`) để nghiên cứu nhưng **tuyệt đối không khuyến nghị chuyển đổi rừng/đô thị sang canh tác cây hàng năm** và gắn `lc_legal_caveat` nhắc không đồng nhất WorldCover với bản đồ địa chính pháp lý.
   - Chỉ **`6.963` ô thuộc `ELIGIBLE_AGRICULTURAL_CONTEXT`** (nông nghiệp/đồng cỏ/đất trống hợp lệ, gồm `66` ô điền khuyết hợp lệ gắn cờ `MODERATE_IMPUTED_ENV`) tham gia xếp hạng canh tác.
2. **Nhóm 2 – Công thức Quy tắc Nông học & Nguồn Tiêu chuẩn:**
   - Kế thừa cấu trúc chấm điểm `05_01`–`05_03`:
     $$\text{SI}_{\text{raw}} = 0,25 \times S_{\text{topo}} + 0,35 \times S_{\text{soil}} + 0,40 \times S_{\text{clim}} - P_{\text{risk}}$$
     *(Cấu hình nghiên cứu `RESEARCH_CONFIG_WEIGHTS`, **không giả mạo trọng số chuyên gia AHP**; kiểm tra độ nhạy chứng minh tính ổn định Rank-1 đạt `96,9%` khi đổi sang trọng số đồng đều `0,333/0,333/0,334` và `99,7%` với `0,20/0,30/0,50`).*
   - Kết hợp **Định luật tối thiểu Liebig (FAO 1976)**: nếu trụ cột yếu nhất `< 50` điểm thì $\text{SI}$ bị chặn trần ở `64,0` (`S3`), nếu `< 65` chặn trần ở `79,0` (`S2`), và vi phạm giới hạn cứng (`MZE slope > 25°`, `GRD slope > 15°`, `pH` ngoài khoảng tuyệt đối) buộc về `N`.
   - **Nguồn ngưỡng:** `MZE/GRD` kế thừa `05_02–05_03` (`WASI/ASISOV/TCVN 8409:2010`); `GRM/SES/SPO/SOY` dùng chính xác biên `pH`, `Tmean`, `P_annual/P_cycle` từ `crop_requirements_multicrop.parquet` (`FAO EcoCrop` IDs 2150, 1937, 1265, 1150; `IASVN 2024`; `ASISOV 2022`), kết hợp thang dốc chung **TCVN 8409:2010** (do `crop_requirements_multicrop.parquet` để `NULL` ngưỡng dốc riêng cho 4 cây mới).
3. **Nhóm 3 – Tích hợp Machine Learning Có Kiểm Soát & Đánh giá Độ tin cậy:**
   - Kiểm chứng lại toàn bộ metrics từ [multicrop_model_metrics.parquet](file:///D:/BigData/AgriPulse_GiaLai/models/multicrop/multicrop_model_metrics.parquet) và [multicrop_model_registry.json](file:///D:/BigData/AgriPulse_GiaLai/models/multicrop/multicrop_model_registry.json) trên **`GroupSplit_Test_Locked`** (không huấn luyện lại, không chỉnh trọng số theo Test):
     - **`SES` (Mè):** `rainfed R² = 0,6521` (`RMSE = 376,3`), `irrigated R² = 0,6167` (`Hurdle = 0,6227`) → `AUXILIARY_VERIFIED_HIGH`.
     - **`MZE` (`0,3558 / 0,3560`), `SOY` (`0,2001 / 0,1672`), `GRM` (`0,1591 / 0,1958`):** `AUXILIARY_MODERATE_CAUTION` (chỉ tham khảo phụ, đơn vị `kg DW/ha` tiềm năng GAEZ).
     - **`GRD` (`-0,0990 / -0,0617`) & `SPO` (`-0,0321 / 0,0417`):** `EXCLUDED_FROM_RANKING_LOW_R2` (**`0%` ảnh hưởng đến xếp hạng cây trồng**).
   - **Phân lớp thích nghi & lớp `N`:** Đối chiếu trực tiếp Confusion Matrix thực tế (`model_comparison.csv`) xác nhận `0/48` ô `N` Test của 5 cây (`MZE/GRD/GRM/SPO/SOY`) bị phân nhầm sang `S2/S3`, trái với `SES` (`602/800` ở `rainfed`, `504/719` ở `irrigated`). Do đó DSS không cho phép nhãn phân lớp ML ghi đè quy tắc nông học hoặc `GAEZ Class 8`.
   - **Cảnh báo vùng ven biển Bình Định (`coastal_ml_risk_flag`):** Gắn `LOW_COASTAL_GAEZ_EDGE_CAUTION` (`994` dòng kịch bản; gồm `696` dòng tại pixel `r0907_c3469`, kết hợp đất cát `>= 60%` và `GAEZ Class 8`) thay vì quy chụp toàn bộ Cụm 2.
   - **Độ tin cậy định tính:** Dùng các mức có căn cứ (`HIGH_DIRECT_ENV_AND_RULE_VERIFIED`, `MODERATE_IMPUTED_ENV`, `MODERATE_RULE_BASED_ML_LOW_R2`, `LOW_COASTAL_GAEZ_EDGE_CAUTION`, `RESTRICTED_LAND_COVER_CAVEAT`, `INSUFFICIENT_OR_EXCLUDED`) — **không dùng tỷ lệ `%` chưa hiệu chuẩn**.

---

## 2. Kết quả Chính trên Tập Dữ liệu `22.160` Ô × `6` Cây × `2` Chế độ Nước

### 2.1. Phân bố Quyết định Tổng thể (`dss_final_recommendations_6crops.parquet`, `22.160` ô)
- `RECOMMENDED_WITH_EVIDENCE`: **`6.908` ô** (đủ điều kiện đất đai, nông học & thời vụ).
- `RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION`: **`14.581` ô** (`14.353` cây gỗ `Tree cover`, `154` đô thị `Built-up`, `74` mặt nước `WorldCover`).
- `EXCLUDED_NO_CROPPING_DATA_OR_SLOPE`: **`616` ô** (`459` ô ngoài miền mô hình hóa + `157` ô dốc `> 25°`).
- `NO_SUITABLE_CROP_BELOW_THRESHOLD`: **`55` ô** (toàn bộ 6 cây đạt `< 45` điểm hoặc `GAEZ Class 8` -> không ép chọn top-1).

### 2.2. Thích nghi Sinh lý & Khuyến nghị Top-1 (`6.908` ô canh tác mở)
- **Phân lớp DSS toàn miền (`21.701` ô hợp lệ × `2` nước, [dss_crop_suitability_6crops.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/serving/multicrop/dss_crop_suitability_6crops.parquet)):** `GRD` thể hiện sự phân tầng khắt khe nhất (`2.848` `N` do độ dốc `> 15°`, `736–1.264` `S3`, `6.803–9.785` `S2`, `7.804–11.314` `S1`), `SES` (`900` `S3`, `4.258–7.278` `S2`, `13.366–16.386` `S1`), `GRM` (`688–692` `S3`), `MZE` (`105` `S3`).
- **Top-1 theo chế độ `rainfed` (`6.908` ô):** `SPO` (`4.720`: `3.868` Gia Lai, `852` Bình Định), `GRM` (`1.375`), `MZE` (`470`), `SES` (`314` vùng bán khô hạn Gia Lai), `SOY` (`29`).
- **Top-1 theo kịch bản `irrigated` giả định (`6.908` ô):** **`MZE` (`3.237`: `3.236` Gia Lai + `1` Bình Định)**, `GRM` (`1.938`), `SPO` (`1.189`), **`SOY` (`544`: `514` Bình Định + `30` Gia Lai)**.

### 2.3. Phân tích Thời vụ (`05_07`) & Luân canh (`05_08`)
- **Lịch thời vụ `2005–2020` ([dss_planting_calendar_6crops.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/serving/multicrop/dss_planting_calendar_6crops.parquet), `4.032` dòng):**
  - Tính chuẩn xác chu kỳ vắt qua năm mới (`896` dòng lịch có `crosses_year_end = True`, ví dụ `GRD` Đông-Xuân Phù Cát gieo `T12 -> T3`, `SPO` Đông-Xuân Phù Cát `T11 -> T3`).
  - Đối chiếu vùng rõ rệt: **Pleiku (Tây Nguyên)** tối ưu vụ **Hè-Thu (`T5–T6 -> T8–T9`, `rainfed score = 95,0`)**; **Phù Cát (Duyên hải)** tối ưu **Đông-Xuân giả định tưới** (`GRD T12->T3`, `GRM T2->T4`, `SPO T11->T3`) và **Hè-Thu chịu hạn (`SES T6->T8 rainfed = 88,0`)**, đồng thời tách riêng `SOY Đông-Xuân Bình Định` ở trạng thái `PROPOSED_RESEARCH_WINDOW`.
- **Luân canh 2 vụ không chồng lấn ([dss_rotation_plans_6crops.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/serving/multicrop/dss_rotation_plans_6crops.parquet), `41.414` phương án Top-3 phủ `6.908` ô):**
  - `rainfed_full_year`: `SPO -> GRD` (`3.282`), `SPO -> GRM` (`3.202`), `SPO -> SOY` (`416`), `MZE -> SOY` (`8`).
  - `irrigated_dry_season_needed`: `SPO -> GRM` (`5.132`), `SPO -> SOY` (`1.153`), `MZE -> SOY` (`623`).
  - Giữ `ROT_06` (chuyển đổi đất lúa) đúng ngữ cảnh và `ROT_07` (3 vụ) ở trạng thái tham khảo `PROPOSED_RESEARCH`.

---

## 3. Kiểm chứng, Đồng bộ HDFS & Giới hạn Phương pháp
- **Kiểm chứng toàn diện trong [05_09_TongHopKhuyenNghi_Va_KiemChungDSS.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/05_decision_support/05_09_TongHopKhuyenNghi_Va_KiemChungDSS.ipynb) (`PASSED`):** Kiểm tra trọn vẹn `459` ô loại trừ (`0` gán nhãn), `14.353` ô rừng không khuyến nghị phá rừng, `576` dòng `GAEZ NoData`, `1.884` dòng `slope > 25°`, `696` dòng rủi ro `r0907_c3469`, `896` dòng lịch vắt qua năm mới, `0` cặp luân canh trùng cây/chồng lấn lịch, kiểm chứng **HDFS Readback** (`dss_final_recommendations=22,160`, `dss_crop_suitability=265,920`) và nguyên vẹn `100%` tài sản legacy.
- **Giới hạn đã nhận diện:**
  1. `crop_requirements_multicrop.parquet` mới có ngưỡng số độ dốc riêng cho `MZE`/`GRD`, nên `GRM/SES/SPO/SOY` dùng chuẩn TCVN 8409:2010 chung; riêng `SPO` có biên EcoCrop khá rộng nên thường chiếm Top-1 `rainfed` khi chưa có giá trị kinh tế/chi phí công lao động thực chứng.
  2. Chuỗi khí hậu NASA POWER `0,5° × 0,625°` phản ánh điều kiện trung bình 13 ô lớn chứ chưa phân giải vi khí hậu cấp xã.
  3. Thiếu hệ số `Kc` địa phương chuẩn cho cả 6 cây nên cân bằng ẩm tính qua `P_total − ET0_Hargreaves` thay cho lượng mưa hữu hiệu hay `ETc`.
  4. Chưa kết nối bảng dự báo 7 ngày Open-Meteo hoặc bản đồ quy hoạch đất đai cấp huyện thực tế; do đó cần giữ tầng giải thích caveats khi tích hợp vào Website/Serving API ở giai đoạn sau.

---

## 4. Kết quả Kiểm toán Toàn diện Hệ thống (Dữ liệu → ML → DSS → API/Website)

### 4.1. Các lỗi `P1` Phát hiện & Đã Khắc phục Trực tiếp
1. **Lỗi nhất quán mô hình cây Mè (`SES`) giữa `04_11` và Model Registry (`P1` -> `FIXED & VERIFIED`):** Trong `04_11`, `multicrop_model_predictions.parquet` trước đó ghi `pred_yield_final_kgha` của `SES` bằng mô hình `TwoStage_RFclf_GBTreg_SoftProb` thay vì `RandomForest_PixelWeighted` đã được chọn trước Test trên Validation (`0,6472 / 0,6770`) và ghi trong `multicrop_model_registry.json`. Đã sửa trực tiếp tại `04_11`: giữ `pred_yield_final_kgha = pred_yield_single_kgha` (`RandomForest_PixelWeighted`), tách dự đoán 2 giai đoạn sang cột phụ trợ **`pred_yield_hurdle_aux_kgha`** (`43.402` dòng hợp lệ của `SES`), đồng bộ lại HDFS và chạy lại toàn bộ chuỗi `04_11 -> 05_06 -> 05_08 -> 05_09` (`0` lỗi).
2. **Lỗi phạm vi địa lý quy tắc luân canh `ROT_03` (`Lạc – Mè`) trong `05_08` (`P1` -> `FIXED & VERIFIED`):** Theo `crop_rotation_rules.parquet`, `ROT_03` áp dụng cho *Duyên hải Bình Định & Đông Nam Gia Lai (Krông Pa, Ayun Pa)* nhưng trước đây `05_08` còn sinh phương án `ROT_03` tại `Chư Prông (263)`, `Chư Pưh (263)`, `Chư Sê (99)`. Đã giới hạn chặt phạm vi vùng của `ROT_03` và `ROT_04` trong `05_08`, xác nhận lại **`ROT_03` sau sửa chỉ còn `846` phương án tại Bình Định (`0` tại cao nguyên Tây Nguyên)** mà vẫn bảo toàn đủ `41.414` phương án Top-3 trên `6.908` ô mở.

### 4.2. Phân tích Nguyên nhân Khoai lang (`SPO`) Đạt Top-1 Nước trời tại `4.720 / 6.908` Ô (`68,3%`)
- Kiểm chứng trên toàn bộ `6.908` ô canh tác mở cho thấy **không phải lỗi hòa điểm hay điền khuyết**: `SPO` thắng tuyệt đối (`strictly higher`) ở **`4.717 / 6.908` ô** với biên độ vượt trung bình **`+4,44` điểm** so với cây đứng thứ 2 (`SPO` chỉ thắng `3` ô trong số `1.073` ô đồng điểm Top-1).
- Nguyên nhân thực chất gồm 4 yếu tố cộng hưởng từ dữ liệu & quy chuẩn nguồn:
  1. **Biên sinh thái FAO EcoCrop (ID 1265) rộng:** Ngưỡng tối ưu `18–28°C` bao trùm cả cao nguyên Gia Lai (`21–24°C`) lẫn Đông-Xuân Duyên hải (`22–26°C`), đồng thời chịu pH đất bazan hơi chua `5,0–7,0` tốt hơn `MZE/GRD/SES/SOY`.
  2. **Điểm khí hậu & thời vụ vượt trội:** `s_clim` nước trời đạt TB **`99,12`** và `seasonal_climate_score` đạt TB **`96,37`** (cao nhất trong 6 cây).
  3. **Đối chứng độc lập ngay trên FAO GAEZ v5 `HP0120`:** Trên chính `6.908` ô này, chỉ số tham chiếu GAEZ của `SPO` đạt TB **`4.058`** — cao nhất trong 6 cây (vượt xa `GRM 3.561`, `SOY 2.718`, `GRD 2.677`, `MZE 2.584`, `SES 1.722`).
  4. **Chưa có tham số kìm hãm kinh tế/độ dốc riêng:** `crop_requirements_multicrop.parquet` để `NULL` ngưỡng dốc riêng và thiếu phạt ngập úng thu hoạch riêng cho `SPO` (nên dùng chung TCVN 8409:2010), trái ngược với kịch bản `irrigated` nơi **`MZE` vươn lên đứng đầu (`3.237` ô)** so với `SPO` (`1.189` ô).

### 4.3. Tình trạng Tích hợp Từ Dữ liệu → Backend API → Frontend Website (`WARNING`)
- **Backend (`application/backend/data_loader.py`, `main.py`) và Frontend (`application/frontend/src/pages/`):** Đang đọc và phục vụ **tầng Serving 2 cây legacy (`data/serving/recommendations_web.parquet`, `suitability_maize_staging.parquet`, `suitability_peanut_staging.parquet`, `531.840` kịch bản Ngô & Lạc, `src/decision_engine/dss_engine.py`)** theo đúng phạm vi dừng của Giai đoạn 05 (*chưa mở rộng Backend/Frontend*).
- **Hệ quả đối chiếu:** Kết quả kiểm toán trên 4 ô đại diện cho thấy hệ thống 6 cây mới (`data/serving/multicrop/`) xử lý chặt chẽ hơn hẳn (ví dụ ô `GL1K_019476` ở Phù Mỹ, Bình Định thuộc pixel rủi ro `r0907_c3469` & độ phủ cây gỗ `51%`: DSS mới khóa `RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION`, còn Serving 2 cây legacy cũ vẫn trả về `Luân canh Ngô - Lạc | 91,8 | S1`). Do đó website hiện hành **chưa phản ánh bộ mô hình `models/multicrop/` và DSS 6 cây mới** cho tới giai đoạn nâng cấp API/Frontend tiếp theo.
