# Báo cáo Kiểm kê Tài nguyên, Lớp dùng chung và Xác thực Hadoop HDFS

**Ngày hoàn thành:** 03/12/2026  
**Notebook thực thi:** [01_16_KiemKeDuLieu_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/01_data_collection/01_16_KiemKeDuLieu_DaCayTrong.ipynb) (`PASS`, 4/4 code cells)  
**Bảng kiểm kê máy xuất:** [crop_data_availability.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/crop_data_availability.csv) | [data_inventory.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/data_inventory.csv) | [data_dictionary.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/data_dictionary.csv)

---

## 1. Kiểm chứng Khả năng Dùng chung Các Lớp Nền (`Shared Baseline Layers`)

Toàn bộ các lớp dữ liệu nền dùng chung (địa hình, thổ nhưỡng, khí hậu lịch sử/dự báo, lưới 1 km và ranh giới) đều còn nguyên vẹn và khớp `100%` qua phép kiểm tra **`left_anti` join hai chiều** với bảng GAEZ đa cây trồng (`265,920` dòng, `22,160` `grid_id` duy nhất):

| Lớp dữ liệu nền | Đường dẫn | Số dòng × Số cột | `left_anti` vs `gaez_multicrop` (Thiếu / Dư) |
|---|---|---|---|
| Lưới chuẩn 1 km | `data/staging/grid_1km_staging.parquet` | `22,160 × 16` | `0 / 0` |
| Ranh giới 28 huyện | `data/staging/boundaries_districts_staging.parquet` | `28 × 12` | Tham chiếu qua `district_id` |
| Địa hình DEM | `data/staging/terrain_dem_1km_staging.parquet` | `22,160 × 13` | `0 / 0` |
| Thổ nhưỡng gốc & sạch | `soilgrids_1km_staging.parquet` / `soilgrids_1km_clean.parquet` | `22,160 × 33` / `22,160 × 35` | `0 / 0` |
| Ánh xạ khí hậu 1 km | `data/staging/grid_climate_assignment_staging.parquet` | `22,160 × 3` | `0 / 0` |
| NASA POWER & Open-Meteo | `climate_nasa_power`, `open_meteo_historical`, `open_meteo_forecast` | `3,276`, `491,232`, `4,704` | Dùng chung cho cả 6 cây |
| GAEZ cũ (Ngô/Lạc) | `data/staging/gaez_1km_staging.parquet` | `22,160 × 21` | **Không bị ghi đè** (`24/11/2026`) |

---

## 2. Xác nhận Nguyên vẹn Lớp Serving & Website (`Untouched Serving`)

Kiểm tra toàn bộ 18 tệp/thư mục trong `data/serving/` xác nhận mốc thời gian **`25/11/2026`** vẫn được giữ nguyên tuyệt đối (`recommendations.parquet`: `22,160` dòng; `crop_suitability.parquet`: `22,160` dòng; `planting_calendar.parquet`: `672` dòng; `ecological_clusters.parquet`: `22,160` dòng; `data_quality.parquet`: `22,160` dòng; `grid_1km_web.geojson.gz`: `538,717 B`; `details_12m.json.gz`: `1,532,611 B`).

---

## 3. Kết quả Đồng bộ & Đọc ngược Kiểm chứng Trên Hadoop HDFS

Hệ thống Hadoop HDFS WSL2 (`hdfs://172.27.81.146:9000/agripulse`, `1` Live DataNode, `0` Dead Nodes) đã được đồng bộ bổ sung các nhánh Raw mở rộng và **5 bảng Staging đa cây trồng mới**, sau đó đọc ngược trực tiếp bằng Apache Spark `4.2.0`:

| Nhánh HDFS | Nội dung đồng bộ | Số lượng tệp (`-count`) | Dung lượng trên HDFS (Bytes) | Khớp bản ghi Spark đọc ngược từ HDFS |
|---|---|---|---|---|
| `/agripulse/raw/gaez` | 36 raster GeoTIFF + manifest + log + docs | `57` tệp | `87,458,238 B` (`~83.4 MB`) | Đọc mẫu & xác thực `36/36` |
| `/agripulse/raw/agronomy` | CSV cũ/mới + FAO EcoCrop/IAS/ASISOV | `35` tệp | `4,624,497 B` (`~4.4 MB`) | Đầy đủ |
| `/agripulse/raw/nso` | 5 NGTK PDF + HTML KTXH 2026 + CSV + legacy | `20` tệp | `76,382,992 B` (`~72.8 MB`) | Đầy đủ |
| `/agripulse/staging/gaez_multicrop_1km_staging.parquet` | 6 cây × 2 chế độ × 22.160 ô | `1` tệp | `883,604 B` | **`265,920`** dòng (`100%`) |
| `/agripulse/staging/crop_requirements_multicrop.parquet` | Ngưỡng sinh thái có trích dẫn | `1` tệp | `23,937 B` | **`68`** dòng (`100%`) |
| `/agripulse/staging/crop_calendar_multicrop.parquet` | Thời vụ 2 tiểu vùng × 6 cây | `3` đối tượng | `24,220 B` | **`18`** dòng (`100%`) |
| `/agripulse/staging/crop_rotation_rules.parquet` | 7 mô hình luân canh | `3` đối tượng | `19,028 B` | **`7`** dòng (`100%`) |
| `/agripulse/staging/nso_statistics_official_multicrop.parquet` | Thống kê chính thức 2015–2026 | `1` tệp | `14,748 B` | **`99`** dòng (`100%`) |

- **Tổng dung lượng theo tầng trên HDFS sau đồng bộ (`hdfs dfs -du -s -h`):**
  - `/agripulse/raw`: **`163.4 MB`**
  - `/agripulse/staging`: **`14.3 MB`**
  - `/agripulse/serving`: **`5.7 MB`** *(bảo toàn nguyên vẹn)*

---

## 4. Ma trận Tính sẵn sàng Dữ liệu Theo 6 Cây trồng (`crop_data_availability.csv`)

| `crop_id` | Cây trồng | Lớp GAEZ v5 | Dòng GAEZ (`nodata`) | Tham số sinh thái | Dòng thời vụ | Mô hình luân canh | NSO QG (`2015–2025`) | NSO Tỉnh Diện tích / SL | Trạng thái tổng thể |
|---|---|---|---|---|---|---|---|---|---|
| `MZE` | Ngô (*Zea mays*) | `6/6` | `44,320` (`96`) | `14` | `4` | `4` | `11` | `23` (22 NS + 22 SL) | `COMPLETE_ALL_LAYERS` |
| `GRD` | Lạc (*Arachis hypogaea*) | `6/6` | `44,320` (`96`) | `15` | `4` | `4` | `11` | `15` (14 SL) | `COMPLETE_ALL_LAYERS` |
| `GRM` | Đậu xanh (*Vigna radiata*) | `6/6` | `44,320` (`96`) | `9` | `3` | `3` | `0` | `0` (`NULL` bảo toàn) | `NO_OFFICIAL_PROVINCIAL_NSO_GAP_PRESERVED_NULL` |
| `SES` | Mè (*Sesamum indicum*) | `6/6` | `44,320` (`96`) | `10` | `2` | `2` | `0` | `0` (`NULL` bảo toàn) | `NO_OFFICIAL_PROVINCIAL_NSO_GAP_PRESERVED_NULL` |
| `SPO` | Khoai lang (*Ipomoea batatas*) | `6/6` | `44,320` (`96`) | `9` | `3` | `2` | `11` | `23` (22 SL) | `COMPLETE_ALL_LAYERS` |
| `SOY` | Đậu tương (*Glycine max*) | `6/6` | `44,320` (`96`) | `11` | `2` | `3` | `0` | `1` (Gia Lai 2026) | `PARTIAL_OFFICIAL_NSO_GAP` |
