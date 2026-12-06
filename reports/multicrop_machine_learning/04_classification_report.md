# 04. BÁO CÁO MÔ HÌNH PHÂN LỚP MỨC THÍCH NGHI FAO GAEZ (6 CÂY × 2 CHẾ ĐỘ NƯỚC)

## 1. Xác minh Nhãn Chuẩn FAO GAEZ & Tình trạng Mất cân bằng Lớp
Thực thi tại [04_08_PhanLopMucThichNghi.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/04_machine_learning/04_08_PhanLopMucThichNghi.ipynb):
- Nhãn mục tiêu là **`fao_class_4level`** (`S1`: Class 1–3, `S2`: Class 4–5, `S3`: Class 6–7, `N`: Class 8) lấy trực tiếp từ **FAO GAEZ v5**, **không tự gộp lớp tùy tiện** và **không dùng nhãn công thức DSS nội bộ**.
- **Mất cân bằng lớp nghiêm trọng trên cả Train (`15.254`) và Validation (`3.264`):**
  - `MZE`, `GRD`, `SES` có **`0` ô `S1`** ở cả Gia Lai & Bình Định -> bài toán thực tế chỉ gồm 3 lớp (`S2`, `S3`, `N`).
  - `SOY rainfed` chỉ có `96` ô `S1` trong Train và **`0` ô `S1` trên Validation**.
  - `MZE`, `GRD`, `GRM`, `SOY`, `SPO` chỉ có **`96` ô `N`** (`0,63%`) trong Train và **`26` ô `N`** (`0,80%`) trên Validation, khiến `Macro F1` bị kéo giảm mạnh dù `Accuracy` và `Weighted F1` đạt cao. Riêng **`SES`** có tỷ lệ lớp cân bằng hơn nhiều (`N`: `3.417` Train / `581` Val ở rainfed; `3.070` Train / `581` Val ở irrigated).

## 2. Kết quả Validation (`04_08`) & Đánh giá Locked Test (`04_10`)

| Cây | Chế độ | Mô hình tốt nhất (Val `04_08`) | Val Acc | Val Macro F1 | **Test Acc** | **Test Macro F1** | **Test Weighted F1** | **Weighted Precision / Recall** | **Macro Precision / Recall** | **Test Pixel Acc** |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `MZE` | `rainfed` | `DecisionTree` / `RandomForest` | 0,7264 | 0,4346 | **0,7606** | 0,4282 | 0,7386 | 0,7446 / 0,7606 | 0,4721 / 0,4163 | 0,7778 |
| `MZE` | `irrigated` | `DecisionTree` / `RandomForest` | 0,7307 | 0,4504 | **0,7587** | 0,4291 | 0,7385 | 0,7425 / 0,7587 | 0,4686 / 0,4174 | 0,8000 |
| `GRD` | `rainfed` | `RandomForestClassifier` | 0,7932 | 0,5262 | **0,7330** | 0,4613 | 0,7321 | 0,7324 / 0,7330 | 0,4669 / 0,4567 | 0,7333 |
| **`GRD`** | **`irrigated`** | **`RandomForestClassifier`** | **0,8594** | **0,5749** | **0,7496** | **0,4787** | 0,7524 | 0,7552 / 0,7496 | 0,4818 / 0,4757 | **0,8222** |
| `GRM` | `rainfed` | `RandomForestClassifier` | 0,7233 | 0,3896 | **0,7063** | 0,3608 | 0,6964 | 0,6889 / 0,7063 | 0,3584 / 0,3645 | 0,7778 |
| `GRM` | `irrigated` | `RandomForestClassifier` | 0,7019 | 0,3833 | **0,7242** | 0,3706 | 0,7145 | 0,7057 / 0,7242 | 0,3668 / 0,3748 | **0,8444** |
| **`SES`** | **`rainfed`** | **`RandomForestClassifier`** | 0,7491 | 0,6292 | **0,7936** | **0,6196** | **0,7834** | **0,7783 / 0,7936** | **0,6538 / 0,6064** | **0,8000** |
| **`SES`** | **`irrigated`** | **`DecisionTree` / Tuned RF** | 0,7368 | **0,6888** | **0,7433** | **0,6297** | 0,7347 | 0,7305 / 0,7433 | **0,6522 / 0,6149** | 0,7778 |
| `SPO` | `rainfed` | `RandomForestClassifier` | 0,6682 | 0,4360 | **0,7339** | **0,5954** | 0,7333 | 0,7371 / 0,7339 | 0,5896 / 0,6042 | **0,8000** |
| `SPO` | `irrigated` | `RandomForestClassifier` | 0,6100 | 0,4414 | 0,6352 | 0,4363 | 0,6255 | 0,6266 / 0,6352 | 0,4525 / 0,4326 | 0,7333 |
| `SOY` | `rainfed` | `DecisionTree` / `RandomForest` | 0,7987 | 0,3942 | **0,7883** | 0,4597 | 0,7787 | 0,7759 / 0,7883 | 0,4787 / 0,4489 | 0,7778 |
| `SOY` | `irrigated` | `RandomForestClassifier` | 0,7886 | 0,4091 | **0,7367** | 0,3748 | 0,7310 | 0,7257 / 0,7367 | 0,3708 / 0,3790 | **0,8667** |

## 3. Phân tích Chẩn đoán Ma trận Nhầm lẫn (`Confusion Matrix`) trên Validation & Locked Test
- **Tài liệu lưu trữ chi tiết:** Toàn bộ ma trận nhầm lẫn `4×4` theo thứ tự lớp `[S1, S2, S3, N]` trên Locked Test (`3.183` ô) và `SpatialBlock_Clean` được xuất tại cột `confusion_matrix_4x4` trong [model_comparison.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/multicrop_machine_learning/model_comparison.csv).
- **Nhận diện lớp hiếm `N` (`Class 8`) trên Locked Test:**
  - **`SES` (Mè)** tách lớp `N` chính xác nhất: `rainfed` nhận đúng **`602 / 800` ô `N`** (`75,3%` recall; chỉ `198` ô nhầm sang `S3`) cùng `1.880` ô `S3 -> S3`; `irrigated` nhận đúng **`504 / 719` ô `N`** (`70,1%` recall), giúp `Macro Precision` đạt `0,6522–0,6538` và `Macro Recall` đạt `0,6064–0,6149`.
  - Ở `MZE, GRD, GRM, SOY, SPO`, toàn bộ **`48` ô `N` thực tế** trong `Test` đều bị nhầm hoàn toàn (`0/48`) sang `S3` (`28–48` ô) hoặc `S2` (`4–19` ô) do tỷ lệ lớp `N` quá hiếm (`< 0,8%` Train).
- **Nhận diện lớp cực đại `S1` trên Locked Test:**
  - **`SPO rainfed`** nhận đúng **`162 / 170` ô `S1`** (`95,3%` recall); `SPO irrigated` nhận đúng **`190 / 618` ô `S1`** (`335` ô nhầm sang `S2`).
  - Trái lại, `GRM` (`0/89`) và `SOY irrigated` (`0/89`) gán toàn bộ `89` ô `S1` thực tế sang `S2`, khiến `Accuracy` cao (`71–79%`) nhưng `Macro F1` dừng ở `0,36–0,46`. Ở cấp **pixel nguồn 5' (`N = 45` pixel Test hợp lệ)**, độ chính xác đa số đạt **`73,3% – 86,7%`** trên cả 12 cặp.

![Ma trận nhầm lẫn phân lớp thích nghi FAO 4 cấp trên Validation](figures/fig04_classification_confusion_matrices.png)
