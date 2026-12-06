# Báo cáo Chuyên đề 5.1–5.2: Lựa chọn Đặc trưng, Phân chia Dữ liệu & Kiểm soát Rò rỉ

**Ngày kiểm chứng:** 02/12/2026  
**Nguồn kiểm chứng:** [04_01_PhanCum_KMeans.py](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/current_sources/04_01_PhanCum_KMeans.py), [04_04_HoiQuy_NangSuat.py](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/current_sources/04_04_HoiQuy_NangSuat.py), [06_02_DanhGiaKetQuaKhuyenNghi.py](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/current_sources/06_02_DanhGiaKetQuaKhuyenNghi.py) và `data/processed/agripulse_feature_matrix_1km.parquet`.

---

## 5.1. Lựa chọn Đặc trưng & Kiểm tra Rò rỉ Nhãn

### Biến Đầu vào và Biến Mục tiêu của Từng Mô hình
- **Mô hình Phân cụm Sinh thái (`04_01` — K-Means & Bisecting K-Means):** Học không giám sát trên **9 đặc trưng tự nhiên (không dùng nhãn)**.
- **Mô hình Hồi quy Năng suất Tiềm năng (`04_04` & `06_02` — Linear Regression ElasticNet & Random Forest Regressor):** Học có giám sát trên cùng **9 đặc trưng sinh thái tự nhiên** để xấp xỉ:
  - Mục tiêu Ngô: `maize_potential_yield_kgha` (FAO GAEZ v5 *potential rainfed yield*, kg/ha).
  - Mục tiêu Lạc: `peanut_potential_yield_kgha` (FAO GAEZ v5 *potential rainfed yield*, kg/ha).

### Danh sách Toàn bộ 9 Đặc trưng được Chọn & Độ Quan trọng Thực tế (Random Forest `numTrees=50, maxDepth=8`)

| STT | Tên đặc trưng (`feature_cols`) | Đơn vị | Nguồn gốc | Vai trò & Lý do chọn (nông học / phân ly không gian) | Importance Ngô (RF) | Importance Lạc (RF) |
|---:|---|---|---|---|---:|---:|
| 1 | `elevation_m` | m | DEM SRTM | Yếu tố phân tầng nhiệt–ẩm Tây Nguyên vs Duyên hải; biến chi phối số 1 trên cả 2 cây. | **0.3195** | **0.2389** |
| 2 | `climate_solar_rad_mj_m2_day` | MJ/m²/ngày | NASA POWER | Năng lượng quang hợp tích lũy sinh khối (đặc biệt quan trọng với cây C4 như Ngô). | **0.1497** | 0.0786 |
| 3 | `soil_ph_clean` | pH | SoilGrids + Winsorize | Độ chua đất quyết định khả năng hòa tan dinh dưỡng và nốt sần cố định đạm cây lạc. | **0.1145** | 0.0810 |
| 4 | `climate_precip_annual_mm` | mm/năm | NASA POWER (21 năm) | Nguồn ẩm chủ đạo cho canh tác nước trời tại Gia Lai. | **0.1117** | **0.2063** |
| 5 | `soil_soc_g_kg` | g/kg | SoilGrids + Winsorize | Phản ánh độ phì hữu cơ và khả năng giữ ẩm/dinh dưỡng đất. | 0.1014 | 0.0937 |
| 6 | `soil_clay_pct` | % | SoilGrids | Thành phần sét quyết định độ giữ nước và độ chặt đất (đất bazan vs đất pha). | 0.0735 | 0.0559 |
| 7 | `climate_temp_annual_mean_c` | °C | NASA POWER | Ngưỡng nhiệt sinh trưởng, phân biệt tiểu vùng mát núi cao với thung lũng nóng. | 0.0718 | **0.1346** |
| 8 | `soil_sand_pct` | % | SoilGrids | Tỷ lệ cát ảnh hưởng thoát nước và khả năng đâm tia làm củ của cây Lạc. | 0.0322 | 0.0624 |
| 9 | `slope_deg` | ° | DEM SRTM | Ảnh hưởng xói mòn bề mặt, thoát nước và mức độ giữ phân bón. | 0.0256 | 0.0486 |

### Danh sách Các Thuộc tính bị Loại bỏ (36 cột còn lại trong 47 cột Gold Matrix) & Lý do Loại
1. **Nhóm định danh & tọa độ (`grid_id`, `district_id`, `district_name`, `province_name`, `district_type`, `centroid_lon`, `centroid_lat`, `is_boundary_cell`, `climate_cell_id`, `climate_source_distance_km`):** Loại hoàn toàn để ngăn mô hình "học vẹt" mã ô lưới hoặc tọa độ hành chính thay vì quy luật nông–sinh thái tự nhiên.
2. **Nhóm nhãn GAEZ & hậu nghiệm (`maize_fao_suitability`, `peanut_fao_suitability`, `maize_soil_suitability`, `peanut_soil_suitability`, `slope_class_*`):** **Loại triệt để nhằm chống rò rỉ nhãn (Label Leakage)** vì `fao_suitability` được tính trực tiếp từ cùng hệ thống mô phỏng với `potential_yield`.
3. **Nhóm dư thừa đa cộng tuyến (`soil_silt_pct`, `soil_bulk_density_g_cm3`, `soil_cec_cmolc_kg`, `soil_texture_class`):** Vì $\text{Sand} + \text{Clay} + \text{Silt} \approx 100\%$, đưa cả 3 vào gây dư thừa tuyến tính hoàn hảo; `soil_bulk_density_g_cm3` còn 496 NULL gốc nên không dùng trực tiếp làm biến đầu vào.
4. **Nhóm biến khí hậu tương quan nội tại hoặc dư thừa (`climate_temp_max_c`, `climate_temp_min_c`, `climate_rh_mean_pct`, `climate_wind_speed_ms`):** Đã đại diện bởi bộ `precip`, `temp_mean`, `solar_rad`; các cực trị nhiệt độ được chuyển sang xử lý rủi ro ở động cơ DSS.
5. **Nhóm biến thô, cờ kiểm toán & hạ tầng chưa xác minh (`elevation_m_raw`, `soil_ph_raw`, `is_elev_imputed`, `is_soil_imputed`, `is_ph_winsorized`, `data_reliability_score`, `dist_*`, `logistics_accessibility_score`, `irrigation_proximity_class`):** Khoảng cách hạ tầng xuất phát từ nút nhập tay (`APPROXIMATE_HAND_ENTERED_NODES`) và không quyết định tiềm năng sinh học của đất/khí hậu nên bị loại khỏi ML.

### Kiểm tra PCA (Giảm chiều Dữ liệu)
- Đối chiếu mã nguồn thực tế trong toàn bộ 34 notebooks cho thấy từ khóa `PCA` chỉ xuất hiện ở phần văn bản giới thiệu lý thuyết tham khảo *Bài 7 (trang 61–64)* trong `03_02`/`03_03`; **PCA CHƯA ĐƯỢC TRIỂN KHAI** (`fit`/`transform`) trong bất kỳ notebook nào do số chiều đặc trưng đầu vào đã tinh gọn còn 9 biến có ý nghĩa nông học trực tiếp.

---

## 5.2. Phân chia Dữ liệu & Kiểm soát Rò rỉ Không gian / Thời gian

| Phương pháp phân chia | Phạm vi dữ liệu | Tập Train | Tập Validation độc lập | Tập Test | Giao nhau (`intersect`) | Mục đích & Đánh giá rủi ro rò rỉ |
|---|---|---:|---:|---:|---:|---|
| **Random Split (80/20)** (`04_04`, `seed=42`) | `22,159` ô có nhãn (loại 1 ô thiếu nhãn) | **17,855** (80.58%) | **Không có** | **4,304** (19.42%) | `0` ô (`grid_id`) | Kiểm tra nội suy thông thường. **Rủi ro rò rỉ không gian cao:** các ô 1 km kề nhau chia sẻ cùng pixel GAEZ ~9 km và cùng trạm khí hậu MERRA-2 ~55 km nên Test R² bị nâng cao giả tạo. |
| **Spatial Block Split** (`06_02`, Hold-out 6 huyện) | `22,159` ô có nhãn (giữ riêng 6 huyện: *An Khê, Chư Sê, Krông Pa, Quy Nhơn, Hoài Nhơn, Tây Sơn*) | **18,461** (83.31%) | **Không có** | **3,698** (16.69%) | `0` huyện (`district_name`) | Hạn chế đáng kể rò rỉ nội vùng ô lân cận. Tuy nhiên ở ranh giới giáp huyện vẫn có thể chung pixel GAEZ/SoilGrids hoặc điểm NASA, do đó **chưa phải hold-out độc lập hoàn toàn theo pixel nguồn**. |

- **Kiểm soát rò rỉ tiền xử lý (`StandardScaler`):** Đã xác minh ở [04_04_HoiQuy_NangSuat.py](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/current_sources/04_04_HoiQuy_NangSuat.py) (dòng 68–70) và [06_02_DanhGiaKetQuaKhuyenNghi.py](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/current_sources/06_02_DanhGiaKetQuaKhuyenNghi.py) (dòng 102–105): **`scaler.fit()` chỉ chạy trên `train_raw`**, sau đó mới biến đổi `test_raw`.
- **Tập Validation & Hyperparameter Tuning:** Pipeline hiện tại **chưa tách tập Validation độc lập** (Train/Val/Test); các siêu tham số (`numTrees=50, maxDepth=8`, `regParam=0.1, elasticNetParam=0.2`) được cố định trước theo cấu hình thiết kế và **không sử dụng tập Test để tinh chỉnh tham số hay chọn đặc trưng**.
- **Rò rỉ thời gian:** Do các mô hình ML sử dụng **chuẩn khí hậu tổng hợp toàn kỳ 2005–2025** và **mặt bằng tĩnh GAEZ 2001–2020** (không phải dự báo chuỗi thời gian từng năm), **chưa thực hiện kiểm thử phân chia theo thời gian (Temporal Holdout)**.
