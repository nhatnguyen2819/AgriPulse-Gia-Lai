# 01. BÁO CÁO KIỂM ĐỊNH ĐẦU VÀO, CHỐNG RÒ RỈ & LỰA CHỌN ĐẶC TRƯNG ĐA CÂY TRỒNG

## 1. Kiểm chứng Dữ liệu Đầu vào & Thời kỳ Đồng bộ (GAEZ `HP0120` 2001–2020)
Thực thi tại [04_05_LuaChonDacTrung_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/04_machine_learning/04_05_LuaChonDacTrung_DaCayTrong.ipynb):
- **Xác minh bảng đầu vào:** `env_feature_matrix_1km.parquet` (`22.160 × 82`, `22.160` `grid_id`), `multicrop_modeling_panel.parquet` (`265.920 × 119`, `0` trùng khóa `(grid_id, crop_id, water_regime)`), `ml_split_assignments.parquet` (`22.160 × 11`), `gaez_multicrop_1km_staging.parquet` (`265.920 × 18`), `crop_requirements_multicrop.parquet` (`68 × 24`).
- **Miền hợp lệ:** Chính xác **`21.701` ô đủ điều kiện mô hình hóa** (`21.546` `VALID_SOIL_DATA` + `155` `IMPUTABLE_MISSING_SOIL`) và **`260.412` bản ghi panel hợp lệ** (`21.701 × 12`); loại trừ `341` `VERIFIED_WATER_BODY`, `98` `VERIFIED_BUILTUP_URBAN` và `20` `UNDETERMINED_OR_EDGE`.
- **Đồng bộ thời kỳ nhãn (`GAEZ 2001–2020`):** Đối chiếu phát hiện lượng mưa TB NASA POWER giai đoạn `2005–2025` đạt **`1.676,4 mm/năm`** — cao hơn **`+21,0%`** so với giai đoạn **`2005–2020`** (**`1.402,0 mm/năm`**) do các năm La Niña hậu-2020. Do đó, toàn bộ biến khí hậu năm và chu kỳ cây trồng (`ml_input_cycle_0520.parquet`) được **tái tạo thuần giai đoạn `2005–2020`** và dùng `ET0` Hargreaves không nhân hệ số hiệu chuẩn `Open-Meteo 2023–2024`, đồng thời tách 4 biến lớp phủ `ESA WorldCover 2021` (`POST_2020_CONTEXT`) ra khỏi tập chuẩn để **không sử dụng thông tin phát sinh sau thời kỳ nhãn 2001–2020**.

## 2. Kiểm soát Rò rỉ Dữ liệu (`dataset_split_report.csv`)
1. **Khôi phục trường gốc chưa điền khuyết (`*_raw_valid`):** Trả lại `NULL` trên `142` ô đất và `13` ô DEM trong miền `21.701` ô (`ml_input_env.parquet`) để mọi bước `Imputer(median)`, `StandardScaler`, `MinMaxScaler`, `PCA` và Feature Selection chỉ `.fit()` trên `Train` hoặc bên trong từng fold CV.
2. **Đánh giá 2 chiến lược chia tách & kiểm tra 73 pixel giao cắt biên huyện:**

| Chiến lược chia tập | Tập (`fold`) | Tổng ô | Ô đủ ĐK | Pixel nguồn (`source_pixel_id`) | Số huyện | Trùng pixel chéo tập | Trùng huyện chéo tập |
|---|---|---:|---:|---:|---:|---:|---:|
| `GroupSplit_SourcePixel_312` | `train` | 15.597 | 15.254 | 218 | 28 | **0** | 28 |
| `GroupSplit_SourcePixel_312` | `val` | 3.331 | 3.264 | 47 | 27 | **0** | 27 |
| `GroupSplit_SourcePixel_312` | `test` | 3.232 | 3.183 | 47 | 23 | **0** | 23 |
| `SpatialBlock_District_28_Full` | `train / val / test` | 14.969 / 4.055 / 3.136 | 14.569 / 4.043 / 3.089 | 247 / 76 / 67 | 21 / 4 / 3 | 66 / 54 / 31 (**73 pixel giao biên**) | **0** |
| `SpatialBlock_District_Clean_NoPixelLeak` | `train / val / test` | 14.969 / 1.767 / 2.097 | 14.569 / 1.758 / 2.070 | 247 / 22 / 36 | 21 / 4 / 3 | **0** | **0** |

- Ngoài ra đã tạo cột **`cv_group_fold`** (5-fold tách theo 218 `source_pixel_id` trong Train) và **`cv_group_3fold`** phục vụ Cross-Validation chống rò rỉ.

## 3. Phân tích 25 Đặc trưng & So sánh 3 Nhóm A / B / C (Bài 7)
Toàn bộ bảng phân tích từng thuộc tính (nguồn, kiểu, đơn vị, ý nghĩa nông học, khuyết thiếu, đa cộng tuyến `max |r|`, tương quan với nhãn, RF importance trên Train và lý do giữ/loại) được xuất tại `reports/multicrop_machine_learning/feature_selection.csv`. Lưu ý: **không dùng `ChiSqSelector`** vì toàn bộ đặc trưng đều là biến liên tục và nhãn hồi quy liên tục.

**Kết quả thực nghiệm trên Validation (`feature_group_ablation_val.csv`, RF `50` cây, `maxDepth=8`):**

| Nhóm đặc trưng & Chuẩn hóa | `MZE` Val $R^2$ | `MZE` Val RMSE | `SES` Val $R^2$ | `SES` Val RMSE | `SPO` Val $R^2$ | `SPO` Val RMSE |
|---|---:|---:|---:|---:|---:|---:|
| **`Group_A_All21_Std`** (21 biến `<=2020`, StandardScaler) | **0,5623** | **1.756,8** | 0,5978 | 404,2 | 0,4515 | 1.004,5 |
| `Group_A_All21_MinMax` (21 biến `<=2020`, MinMaxScaler) | 0,5574 | 1.766,6 | 0,6033 | 401,5 | 0,4517 | 1.004,3 |
| **`Group_B_Selected14_Std`** (14 biến lọc đa cộng tuyến) | 0,5454 | 1.790,5 | 0,5610 | 422,3 | **0,4625** | **994,4** |
| `Group_A_WithLC2021_25_Std` (thêm 4 biến WorldCover 2021) | 0,5450 | 1.791,3 | 0,6094 | 398,4 | 0,4561 | 1.000,3 |
| `Group_C_PCA_k8` (95,39% phương sai) | 0,4685 | 1.935,9 | 0,5123 | 445,1 | 0,3578 | 1.086,9 |
| `Group_C_PCA_k10` (97,54% phương sai) | 0,4827 | 1.909,9 | 0,5123 | 445,1 | 0,3599 | 1.085,1 |
| `Group_C_PCA_k12` (98,91% phương sai) | 0,4803 | 1.914,3 | 0,5192 | 442,0 | 0,3519 | 1.091,9 |

**Kết luận lựa chọn đặc trưng:**
1. **PCA (`Group C`) tuy giữ 95,4%–98,9% phương sai nhưng làm giảm $R^2$ tới `0,07–0,10`** trên mọi cây trồng do làm mờ các ngưỡng chia trực giao tự nhiên của Random Forest -> **loại PCA khỏi hồi quy/phân lớp**, chỉ dùng đối chiếu phân cụm.
2. Thêm WorldCover `2021` làm giảm `MZE` (`0,5450` vs `0,5623`) và vi phạm thời kỳ `<=2020` -> **loại khỏi mô hình chính**.
3. Chọn **`Group_B_14`** cho mô hình tuyến tính (`LinearRegression`), phân cụm và **`SPO` (Khoai lang)**; chọn **`Group_A_21`** cho mô hình cây ở 5 cây còn lại (`nitrogen` và `et0_harg` giữ vai trò phân nhánh phi tuyến quan trọng với tầm quan trọng TB `0,087` và `0,072`).

![Phương sai tích lũy PCA và Tầm quan trọng đặc trưng Train trên 6 cây](figures/fig01_pca_variance_and_importance.png)
