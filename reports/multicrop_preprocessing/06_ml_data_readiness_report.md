# 06. BÁO CÁO CHUẨN BỊ DỮ LIỆU HUẤN LUYỆN MACHINE LEARNING ĐA CÂY TRỒNG (CHỐNG RÒ RỈ KHÔNG GIAN)

## 1. Xác định Bài toán & Tập Dữ liệu Hợp lệ
Thực thi tại [03_08_ChuanBi_DuLieu_HuanLuyen_ML.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_08_ChuanBi_DuLieu_HuanLuyen_ML.ipynb) trên bảng `multicrop_modeling_panel.parquet` (`265.920` dòng):
- **Miền đủ điều kiện (`is_eligible_for_crop_modeling = True` & `is_nodata = False`):** **`21.701` ô/cặp cây-nước** (`260.412` dòng toàn panel), loại trừ hoàn toàn `341` ô mặt nước, `98` ô đô thị xây dựng và `20` ô rìa chưa xác định.
- **Đặc điểm nhãn mục tiêu `attainable_yield` & `suitability_class`:**
  - `MZE`, `GRD`, `GRM`, `SOY`, `SPO` (cả rainfed & irrigated): có `21.531` ô có năng suất (`> 0`) và chỉ `170` ô `Class 8` (`yield = 0 kg DW/ha`).
  - `SES` (Mè): có **`4.798` ô `Class 8` (`yield = 0`) ở rainfed** (còn `16.903` ô `> 0`) và **`4.370` ô `Class 8` ở irrigated** (`17.331` ô `> 0`) -> cần thiết kế mô hình **hai giai đoạn (Hurdle / Classifier + Regressor)** hoặc phân lớp nhị phân `Class 8` riêng cho Mè bên cạnh hồi quy năng suất.

## 2. Phân tách Biến Dự báo Độc lập vs Biến Rò rỉ Bị loại trừ
- **25 biến dự báo sinh lý độc lập (`INDEPENDENT_PREDICTORS`):**
  - *Địa hình (4):* `elevation_mean_m`, `elevation_std_m`, `slope_mean_deg`, `slope_max_deg`.
  - *Thổ nhưỡng 0–15 cm sạch (8):* `phh2o_0_15cm_pH`, `sand_0_15cm_pct`, `clay_0_15cm_pct`, `silt_0_15cm_pct`, `soc_0_15cm_g_kg`, `bdod_0_15cm_g_cm3`, `cec_0_15cm_cmolc_kg`, `nitrogen_0_15cm_g_kg`.
  - *Lớp phủ ESA WorldCover 10m (4):* `lc_tree_pct`, `lc_cropland_pct`, `lc_natural_veg_pct`, `lc_water_pct`.
  - *Khí hậu 21 năm & Chu kỳ cây trồng (9):* `clim_temp_annual_mean_c`, `clim_precip_annual_mm`, `clim_precip_cv_interannual_pct`, `clim_et0_fao_cal_annual_mm`, `clim_water_deficit_annual_mm`, `crop_cycle_temp_mean_c`, `crop_cycle_precip_mm`, `crop_cycle_et0_mm`, `crop_cycle_water_deficit_mm`.
- **8 cột bị loại trừ để chống rò rỉ nhãn / phụ thuộc mục tiêu (`EXCLUDED_LEAKAGE_COLS`):**
  `suitability_index`, `suitability_class`, `fao_class_4level`, `maize_soil_suitability`, `peanut_soil_suitability`, `source_pixel_id`, `source_file`, `nso_provincial_yield`.

## 3. Chiến lược Chia tập Chống Rò rỉ Không gian (`dataset_split_report.csv`)
Vì GAEZ v5 có độ phân giải thô 5 arc-minute (**312 `source_pixel_id`** phủ trên `22.160` ô 1 km, trung bình ~71 ô/pixel), việc chia ngẫu nhiên theo dòng sẽ làm rò rỉ các ô cùng pixel giữa Train và Test. Dự án xây dựng đồng thời 2 chiến lược chia tách lưu tại `ml_split_assignments.parquet` và `source_pixel_groups.csv`:

| Chiến lược chia tập | Tập (`fold`) | Tổng ô | % Tổng ô | Ô đủ ĐK | % Ô đủ ĐK | Số nhóm duy nhất | Ô Gia Lai | Ô Bình Định | Chồng lấn nhóm giữa các tập |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `GroupSplit_SourcePixel_312` | `train` | 15.597 | 70,38% | 15.254 | 70,29% | 218 (`source_pixel_id`) | 11.191 | 4.406 | **0** |
| `GroupSplit_SourcePixel_312` | `val` | 3.331 | 15,03% | 3.264 | 15,04% | 47 (`source_pixel_id`) | 2.350 | 981 | **0** |
| `GroupSplit_SourcePixel_312` | `test` | 3.232 | 14,58% | 3.183 | 14,67% | 47 (`source_pixel_id`) | 2.351 | 881 | **0** |
| `SpatialBlock_District_28` | `train` | 14.969 | 67,55% | 14.569 | 67,14% | 21 (`district_name`) | 11.606 | 3.363 | **0** |
| `SpatialBlock_District_28` | `val` | 4.055 | 18,30% | 4.043 | 18,63% | 4 (`district_name`: Kông Chro, Mang Yang, Vĩnh Thạnh, Hoài Ân) | 2.580 | 1.475 | **0** |
| `SpatialBlock_District_28` | `test` | 3.136 | 14,15% | 3.089 | 14,23% | 3 (`district_name`: Krông Pa, Phù Cát, An Lão) | 1.706 | 1.430 | **0** |

## 4. Kiểm chứng Pipeline `Imputer -> VectorAssembler -> StandardScaler -> PCA` Chống Rò rỉ
Khớp pipeline `pyspark.ml.Pipeline` **duy nhất trên `group_split_fold = 'train'` (`N = 15.254` ô đủ điều kiện cho tổ hợp đại diện `MZE` rainfed)** rồi `.transform()` sang Validation (`3.264`) và Test (`3.183`):
- **Kiểm chứng chống rò rỉ chuẩn hóa (`z = (x - μ_train) / σ_train`):**
  - `Train (n=15.254)`: `z_elev mean = +0,0000, std = 1,0000` | `z_ph mean = -0,0000, std = 1,0000`
  - `Val   (n=3.264)`: `z_elev mean = +0,0671, std = 1,0899` | `z_ph mean = +0,0374, std = 1,1208`
  - `Test  (n=3.183)`: `z_elev mean = +0,0179, std = 1,0210` | `z_ph mean = -0,0166, std = 1,0126`
  -> Mean và std trên Val/Test giữ sai lệch tự nhiên khác 0 và 1, xác nhận **không hề rò rỉ thống kê phân phối từ tập đánh giá vào bộ chuẩn hóa**.
- **Phương sai giải thích PCA (`k = 10`, `.fit()` thuần Train):** 10 thành phần chính đầu tiên giải thích **`94,86%`** tổng phương sai không gian đặc trưng (`PC1 = 37,37%`, `PC2 = 20,78%`, `PC3 = 9,81%`, `PC4 = 6,08%`, `PC5 = 4,70%` ... `PC10 = 1,96%`).

![Bản đồ 2 chiến lược chia tập không gian chống rò rỉ cho ML đa cây trồng](figures/fig6_ml_splits_spatial_leakage.png)
