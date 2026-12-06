# 05. BÁO CÁO TÍCH HỢP MA TRẬN ĐẶC TRƯNG ĐA CÂY TRỒNG & LƯU TRỮ HADOOP HDFS

## 1. Kiến trúc Sản phẩm Đầu ra (Tách biệt hoàn toàn khỏi Baseline & Serving)
Thực thi tại [03_07_TichHop_MaTran_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_07_TichHop_MaTran_DaCayTrong.ipynb):

| Bảng dữ liệu | Đường dẫn cục bộ | Số dòng | Số cột | Dung lượng (bytes) | Khóa chính / Khóa nghiệp vụ |
|---|---|---:|---:|---:|---|
| `landcover_worldcover_1km.parquet` | `data/staging/multicrop/` | 22.160 | 18 | 501.118 | `grid_id` |
| `env_cleaned_1km.parquet` | `data/staging/multicrop/` | 22.160 | 96 | 3.007.168 | `grid_id` |
| `climate_annual_1km_multicrop.parquet` | `data/staging/multicrop/` | 22.160 | 18 | 381.255 | `grid_id` |
| `climate_crop_cycle_1km.parquet` | `data/staging/multicrop/` | 132.960 | 20 | 406.225 | `(grid_id, crop_id)` |
| **`env_feature_matrix_1km.parquet`** | **`data/processed/multicrop/`** | **22.160** | **82** | **2.373.836** | **`grid_id`** |
| **`multicrop_modeling_panel.parquet`** | **`data/processed/multicrop/`** | **265.920** | **119** | **3.584.967** | **`(grid_id, crop_id, water_regime)`** |
| **`ml_split_assignments.parquet`** | **`data/processed/multicrop/`** | **22.160** | **9** | **611.041** | **`grid_id`** |

Chi tiết từng cột (kiểu dữ liệu, đơn vị, vai trò ML, số lượng NULL) được lưu tại `reports/multicrop_preprocessing/data_dictionary.csv` (`212` mô tả cột).

## 2. Kiểm chứng Tính Toàn vẹn Quan hệ & Chống Rò rỉ
1. **Phép nối `left_anti` bằng `0` tuyệt đối:** Kiểm tra hai chiều (`left_only = 0`, `right_only = 0`) giữa `env_cleaned_1km` với `climate_annual_1km_multicrop`, `infrastructure_osm_staging` và tập `grid_id` của `gaez_multicrop_1km_staging`.
2. **Không nhân bản dòng khi ghép tri thức khuyến nông – luân canh:** Bảng `crop_requirements_multicrop` (68 dòng) và `crop_rotation_rules` (7 dòng) được tóm tắt về **đúng 1 dòng / `crop_id`** trước khi nối, giữ chính xác `265.920` dòng (`265.920` khóa duy nhất, `0` trùng lặp).
3. **Không thiếu giá trị trên miền đủ điều kiện:** Toàn bộ `260.412` dòng hợp lệ (`is_eligible_for_crop_modeling = True & is_nodata = False`) có **`0` NULL** trên các biến lõi địa hình, pH, SOC, lượng mưa năm, lượng mưa chu kỳ và nhãn GAEZ (`attainable_yield`, `suitability_index`, `suitability_class`).
4. **Cách ly rò rỉ & minh bạch giới hạn:**
   - **Không đưa vào** các cột chấm điểm nội suy cũ (`maize_soil_suitability`, `peanut_soil_suitability`) hay số liệu NSO cấp tỉnh.
   - Ghi kèm trường `lc_legal_caveat` (ESA WorldCover 10m 2021 không thay thế hồ sơ quyền sử dụng đất) và `infrastructure_data_caveat` (`infrastructure_osm_staging` xuất phát từ nút đại diện `APPROXIMATE_HAND_ENTERED_NODES`, dùng mang tính tham khảo).

## 3. Đồng bộ Hadoop HDFS (`/agripulse/multicrop/`) & Đọc ngược bằng Spark
Toàn bộ ảnh gốc WorldCover 10m và 7 bảng Parquet đa cây trồng đã được đồng bộ lên NameNode `hdfs://172.27.81.146:9000` dưới thư mục tách biệt `/agripulse/multicrop/`:
- `/agripulse/multicrop/raw_landcover/`: `ESA_WorldCover_10m_2021_v200_N12E105_Map.tif` (`89.6 M` HDFS), `N12E108_Map.tif` (`42.4 M` HDFS), `worldcover_manifest.json` (`1.3 K`).
- `/agripulse/multicrop/staging/`: `climate_annual_1km_multicrop.parquet` (`372.3 K`), `climate_crop_cycle_1km.parquet` (`396.7 K`), `env_cleaned_1km.parquet` (`2.9 M`), `landcover_worldcover_1km.parquet` (`489.4 K`).
- `/agripulse/multicrop/processed/`: `env_feature_matrix_1km.parquet` (`2.3 M`), `multicrop_modeling_panel.parquet` (`3.4 M`), `ml_split_assignments.parquet` (`596.7 K`).
- **Xác minh đọc ngược từ HDFS bằng Apache Spark:** `spark.read.parquet("hdfs://172.27.81.146:9000/agripulse/multicrop/processed/env_feature_matrix_1km.parquet").count() == 22.160` và `.../multicrop_modeling_panel.parquet == 265.920`.
- **Vùng `/agripulse/serving/` trên HDFS và `data/serving/` cục bộ giữ nguyên 100%, không bị chỉnh sửa.**
