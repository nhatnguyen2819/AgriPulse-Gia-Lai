# 03. BÁO CÁO MÔ HÌNH HỒI QUY BASELINE & XỬ LÝ NHÃN 0 (`Class 8`)

## 1. Thiết lập Thực nghiệm (`04_07`)
Thực thi tại [04_07_HoiQuy_Baseline_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/04_machine_learning/04_07_HoiQuy_Baseline_DaCayTrong.ipynb) trên tập **Validation của `GroupSplit_SourcePixel_312`** (`3.264` ô, `47` pixel nguồn; tập Test được khóa hoàn toàn). Biến mục tiêu là năng suất tiềm năng **GAEZ v5 `HP0120` (`kg DW/ha`)**, không phải năng suất thu hoạch thực tế. Mỗi cây-chế độ được đánh giá ở **cả 2 cấp**: ô lưới 1 km (`3.264` ô) và trung bình theo pixel nguồn 5' (`47` pixel).

## 2. Kết quả So sánh Các Thuật toán Baseline Trên Validation (`regression_val_baseline.csv`)

| Cây | Chế độ | Mô hình tốt nhất trên Validation | Val Grid $R^2$ | Val Grid RMSE (`kg DW/ha`) | Val Grid MAE | Val Pixel $R^2$ (`N=47`) | Val Pixel RMSE | Unified Model tốt nhất (Grid $R^2$ / RMSE) |
|---|---|---|---:|---:|---:|---:|---:|---|
| `MZE` | `rainfed` | `RandomForest_PixelWeighted` | **0,5612** | 1.759,1 | — | 0,5495 | 1.783,4 | Unified RF (0,5411 / 1.798,8) |
| `MZE` | `irrigated` | `RandomForest` | **0,5704** | 1.877,7 | — | 0,5266 | 1.998,0 | Unified RF (0,5659 / 1.887,5) |
| `GRD` | `rainfed` | `RandomForest_PixelWeighted` | **0,3799** | 537,0 | — | 0,2987 | 588,9 | Unified GBT (0,3551 / 547,7) |
| `GRD` | `irrigated` | `RandomForest_PixelWeighted` | **0,3519** | 619,7 | — | 0,2693 | 673,9 | Unified RF (0,3271 / 631,4) |
| `GRM` | `rainfed` | `RandomForest_PixelWeighted` | **0,4763** | 393,0 | — | 0,4226 | 425,9 | Unified GBT (0,4385 / 406,9) |
| `GRM` | `irrigated` | `RandomForest_PixelWeighted` | **0,4921** | 410,7 | — | 0,4356 | 447,4 | Unified RF (0,4824 / 414,6) |
| **`SES`** | **`rainfed`** | **`TwoStage_RFclf_GBTreg_SoftProb`** | **0,5841** | **411,1** | 291,8 | 0,6148 | 406,2 | Unified RF (0,5044 / 448,7) |
| **`SES`** | **`irrigated`** | **`TwoStage_RFclf_RFreg_SoftProb`** | **0,6286** | **504,5** | 381,6 | 0,6903 | 463,4 | Unified GBT (0,5544 / 552,6) |
| `SPO` | `rainfed` | `RandomForest_PixelWeighted` | **0,4648** | 992,2 | — | 0,4388 | 1.138,6 | Unified RF (0,4057 / 1.045,7) |
| `SPO` | `irrigated` | `RandomForest` | **0,5764** | 917,8 | — | 0,4634 | 1.191,4 | Unified RF (0,5660 / 929,0) |
| `SOY` | `rainfed` | `RandomForest_PixelWeighted` | **0,4089** | 598,2 | — | 0,3563 | 655,0 | Unified GBT (0,3812 / 612,0) |
| `SOY` | `irrigated` | `Unified_RandomForest` / `RF_Weighted` | 0,5320 / 0,5244 | 650,6 / 655,9 | — | 0,4593 | 726,5 | Unified RF (0,5320 / 650,6) |

*(Ghi chú: Toàn bộ mô hình `Naive_TrainMean` và `Naive_TrainMedian` đạt $R^2 \le 0$; `LinearRegression` đạt khoảng $0,18–0,42$ trên Validation).*

## 3. Ba Phát hiện Khoa học Quan trọng từ Thực nghiệm Baseline
1. **Hiệu quả của trọng số nghịch đảo pixel (`weightCol = pixel_inverse_weight`):** Việc giảm trọng số các pixel 5' lớn (~70–90 ô lưới) và cân bằng pixel ven biển (~15–30 ô) giúp `RandomForest_PixelWeighted` vượt trội `RandomForest` tiêu chuẩn trên **10/12 cặp (cây, chế độ nước)** ở Validation.
2. **Mô hình Riêng từng cây vượt trội Mô hình Dùng chung (`Unified Multi-Crop`):** Trên **11/12 cặp**, mô hình huấn luyện riêng cho từng cây trồng đạt $R^2$ cao hơn và RMSE thấp hơn mô hình dùng chung `183.048` dòng, rõ rệt nhất ở Mè (`0,5647` vs `0,5044`) và Khoai lang nước trời (`0,4648` vs `0,4057`), do phản ứng phi tuyến và biên độ năng suất giữa 6 cây khác nhau hoàn toàn.
3. **Mô hình 2 Giai đoạn (`Hurdle`) cho trường hợp Năng suất bằng 0 (`Class 8` của Mè `SES`):**
   - Trong GAEZ v5, Mè có **`4.798` ô `Class 8` (`0 kg DW/ha`)** ở nước trời và **`4.370` ô** ở tưới tiêu (trên `21.701` ô hợp lệ).
   - Khi đánh giá công bằng trên **toàn bộ 3.264 ô Validation bao gồm cả nhãn 0**, `TwoStage_SoftProb` nâng `Val Grid R²` của `SES rainfed` từ `0,5565` (RF 1 giai đoạn) lên **`0,5841`** (`RMSE` giảm `424,5 -> 411,1`), và `SES irrigated` từ `0,6145` lên **`0,6286`** (ở chế độ `HardThresh05` cấp pixel đạt tới **`Pixel R² = 0,7602, RMSE = 407,8`**!).
   - Ngược lại ở `MZE rainfed` (chỉ có `170` ô `Class 8`, `< 0,8%`), mô hình 1 giai đoạn (`0,5460`) ổn định hơn mô hình 2 giai đoạn (`0,5452`).
