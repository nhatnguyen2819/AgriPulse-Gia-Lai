# 02. BÁO CÁO XỬ LÝ GIÁ TRỊ THIẾU & TRÙNG LẶP DỮ LIỆU ĐA CÂY TRỒNG

## 1. Kiểm tra dữ liệu trùng lặp bằng PySpark (Bài 5 & Bài 6)
Thực thi trực tiếp trong [03_05_KiemDinh_LopPhuDat_Va_LamSach_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_05_KiemDinh_LopPhuDat_Va_LamSach_DaCayTrong.ipynb) bằng `count()`, `distinct()`, `dropDuplicates(keys)` và `groupBy(keys).count().filter("count > 1")`:

| Bảng dữ liệu | Khóa định danh / nghiệp vụ | Tổng số dòng | `distinct()` | `dropDuplicates(keys)` | Nhóm khóa trùng |
|---|---|---:|---:|---:|---:|
| `grid_1km_staging` | `grid_id` | 22.160 | 22.160 | 22.160 | 0 |
| `soilgrids_1km_staging` | `grid_id` | 22.160 | 22.160 | 22.160 | 0 |
| `terrain_dem_1km_staging` | `grid_id` | 22.160 | 22.160 | 22.160 | 0 |
| `landcover_worldcover_1km` | `grid_id` | 22.160 | 22.160 | 22.160 | 0 |
| `gaez_multicrop_1km_staging` | `(grid_id, crop_id, water_regime)` | 265.920 | 265.920 | 265.920 | 0 |
| `climate_nasa_power_staging` | `(climate_cell_id, year_month)` | 3.276 | 3.276 | 3.276 | 0 |
| `open_meteo_historical_staging` | `(station_id, time_iso)` | 491.232 | 491.232 | 491.232 | 0 |

## 2. Phát hiện nguyên nhân gốc giá trị ẩn `0.0` trong SoilGrids (Bài 6)
- Trong tệp staging cũ `soilgrids_1km_staging.parquet`, chỉ `phh2o_*` và `bdod_*` thể hiện `496` giá trị `NULL`.
- Kiểm tra trên GeoTIFF gốc (`int16, nodata=None`) xác nhận các thuộc tính **`sand`, `clay`, `silt`, `soc`, `cec`, `nitrogen`** ở cả 3 tầng độ sâu (`0–5cm`, `5–15cm`, `0–15cm`) đều mang giá trị mặt nạ **`0.0` ở đúng 496 ô `soil_data_complete = False`** (0 giá trị `0.0` trên các ô hợp lệ), đồng thời cột chuỗi `usda_texture_0_15cm` bị gán mặc định sai thành `'Thịt (Loam)'`.
- Nếu không chuẩn hóa nhóm `0.0` giả này về `NULL`, các phép thống kê thiếu sẽ báo nhầm `0%` thiếu và kéo giá trị cực tiểu của SOC về `0,0 g/kg`, phá hỏng phân tích IQR và ma trận tương quan.

## 3. Chính sách Điền khuyết Phân tầng Có điều kiện
Thay thế phương pháp điền số cố định toàn cục của baseline `03_04` (`450,0 m / 7,0° / pH 5,8 / SOC 24,0`) bằng **quy tắc 3 tầng bảo toàn bản chất vật lý**:
1. **Giải mã giá trị thiếu thật:** Đổi toàn bộ 496 ô `soil_data_complete = False` ở các cột đất bị mã hóa `0.0` và chuỗi `usda_texture_*` về `NULL`.
2. **Chỉ điền khuyết cho 155 ô đất liền đủ căn cứ (`IMPUTABLE_MISSING_SOIL`):** Tính trung vị (`percentile_approx(..., 0.5)`) từ tập `VALID_SOIL_DATA` theo **cấp Huyện (`district_id`)**, dự phòng theo **cấp Tỉnh (`province_name`)** nếu cần; áp dụng điền `142` ô thiếu SoilGrids (`SOIL_ONLY`) và `13` ô thiếu DEM (`DEM_ONLY`). Chuẩn hóa lại tỷ lệ `sand + clay + silt = 100%` trên 142 ô được điền.
3. **Tuyệt đối KHÔNG điền khuyết cho vùng loại trừ & nhãn GAEZ:** Giữ nguyên `NULL` cho `354` ô đất không đủ điều kiện (`266` ô `VERIFIED_WATER_BODY` thiếu đất + `63` ô `VERIFIED_BUILTUP_URBAN` + `20` ô `UNDETERMINED_OR_EDGE` — cộng dồn 349 đất? Thực tế: `228 + 35 + 5 + 3 = 271` ô Water thiếu SoilGrids + `63` ô Built-up + `20` ô Undetermined = **354 ô**), `8` ô DEM trên mặt nước (`5 + 3 = 8`), và **tất cả 576 dòng GAEZ `is_nodata = True`**.

## 4. Bảng thống kê Giá trị thiếu Trước và Sau Làm sạch (từ `missing_values_report.csv`)

| Thuộc tính | Nguồn | Đơn vị | Thiếu thực trước làm sạch | Tỷ lệ thiếu (%) | Số ô điền có điều kiện | Còn thiếu (toàn lưới 22.160) | Còn thiếu trong miền hợp lệ (21.701) |
|---|---|---|---:|---:|---:|---:|---:|
| `phh2o_0_15cm_pH` | `soilgrids_1km_staging` | pH | 496 | 2,24% | 142 | 354 (1,60%) | **0** |
| `sand_0_15cm_pct` | `soilgrids_1km_staging` | % | 496 | 2,24% | 142 | 354 (1,60%) | **0** |
| `clay_0_15cm_pct` | `soilgrids_1km_staging` | % | 496 | 2,24% | 142 | 354 (1,60%) | **0** |
| `silt_0_15cm_pct` | `soilgrids_1km_staging` | % | 496 | 2,24% | 142 | 354 (1,60%) | **0** |
| `soc_0_15cm_g_kg` | `soilgrids_1km_staging` | g/kg | 496 | 2,24% | 142 | 354 (1,60%) | **0** |
| `bdod_0_15cm_g_cm3` | `soilgrids_1km_staging` | g/cm³ | 496 | 2,24% | 142 | 354 (1,60%) | **0** |
| `cec_0_15cm_cmolc_kg` | `soilgrids_1km_staging` | cmol_c/kg | 496 | 2,24% | 142 | 354 (1,60%) | **0** |
| `nitrogen_0_15cm_g_kg` | `soilgrids_1km_staging` | g/kg | 496 | 2,24% | 142 | 354 (1,60%) | **0** |
| `elevation_mean_m` | `terrain_dem_1km_staging` | m | 21 | 0,09% | 13 | 8 (0,04%) | **0** |
| `slope_mean_deg` | `terrain_dem_1km_staging` | độ | 21 | 0,09% | 13 | 8 (0,04%) | **0** |
| `lc_cropland_pct` | `landcover_worldcover_1km` | % | 0 | 0,00% | 0 | 0 (0,00%) | **0** |

> Lưu ý: Các giá trị thực trước điền khuyết vẫn được bảo toàn song song trong `env_cleaned_1km.parquet` qua cặp cột `*_raw_valid`, cùng các cờ `is_soil_imputed`, `is_dem_imputed` và trường `imputation_method`.
