# 01. BÁO CÁO KIỂM ĐỊNH CHẤT LƯỢNG DỮ LIỆU ĐA CÂY TRỒNG & LỚP PHỦ ĐẤT (ESA WORLDCOVER 10M)

## 1. Bảo toàn hiện trạng & Cách ly tác động
Toàn bộ quá trình tiền xử lý mở rộng 6 cây trồng (`03_05`–`03_08`) được triển khai theo cơ chế **song song và cách ly hoàn toàn**:
- **Không ghi đè** các notebook nền `01_01`–`01_11`, `03_01`–`03_04`, `data/processed/agripulse_feature_matrix_1km.parquet`, các mô hình RF/KMeans cũ, website hay thư mục `data/serving/` (kiểm tra mtime các tệp trong `data/serving/` đều giữ nguyên dấu thời gian `2026-11-25`).
- Bản sao lưu trước khi sửa đổi đã được lưu tại `.runtime/backups/pre_multicrop_preprocessing_20261203/`.
- Toàn bộ sản phẩm trung gian và tích hợp mới được tách riêng tại `data/staging/multicrop/`, `data/processed/multicrop/` và đồng bộ trên HDFS `/agripulse/multicrop/`.

## 2. Xác minh nguồn dữ liệu GAEZ v5, NSO và Tài liệu Sinh thái – Luân canh

### 2.1 FAO/IIASA GAEZ v5 (6 cây trồng × 2 chế độ nước)
Kiểm định từ notebook [03_05_KiemDinh_LopPhuDat_Va_LamSach_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_05_KiemDinh_LopPhuDat_Va_LamSach_DaCayTrong.ipynb):
- **Quy mô:** `265.920` dòng (`22.160` ô × `6` cây × `2` chế độ nước), phân bổ đều trên **`312` `source_pixel_id`** duy nhất ở độ phân giải gốc 5 arc-minute (`~9,2 km × 9,2 km`).
- **6 mã cây & cấu hình nhất quán:** `MZE` (Maize), `GRD` (Groundnut), `GRM` (Green gram / *Vigna radiata*), `SES` (Sesame / *Sesamum indicum*), `SPO` (Sweet potato / *Ipomoea batatas*), `SOY` (Soybean / *Glycine max*); đều dùng chu kỳ lịch sử `HP0120` (`2001–2020`, `AgERA5`), đầu vào cao `HRLM` (nước trời) & `HILM` (có tưới).
- **Đơn vị & Tính toàn vẹn NoData:** Toàn bộ `attainable_yield` thống nhất đơn vị `kg_dw_per_ha` (`kg DW/ha`). Có `576` dòng `is_nodata = True` (`48` ô × 12 kịch bản) trùng khớp `is_water_body = True`, với **0 giá trị bị thay thế nhầm thành `0.0`** (`Non-null on nodata: 0`). Trên `265.344` dòng hợp lệ, mối quan hệ `suitability_class` (1–8) đơn điệu chặt chẽ với `suitability_index (SIX)` và `Class 8` luôn có năng suất bằng `0.0 kg DW/ha`.

### 2.2 Thống kê Nông nghiệp NSO & Tài liệu Khuyến nông
- Bảng cũ `nso_statistics_staging.parquet` (`504` dòng) được cách ly hoàn toàn, **không sử dụng** trong pipeline nghiệp vụ đa cây trồng.
- Bảng `nso_statistics_official_multicrop.parquet` (`99` dòng) tách bạch số liệu `FINAL` (2015–2024), `PRELIMINARY` (2025), `ESTIMATE_11M_2026` (sau sáp nhập `PROVINCIAL_MERGED`), giữ `NULL` cho `GRM`/`SES`/`SOY` tại các cấp chưa công bố riêng và **tuyệt đối không nội suy ngược năng suất cấp tỉnh thành nhãn ô lưới 1 km**.
- Tài liệu khuyến nông và EcoCrop đã được xác minh nội dung thực tế (không chỉ kiểm tra URL) trước khi đưa siêu dữ liệu chu kỳ vào `03_06` & `03_07`.

## 3. Thu thập & Trích xuất Lớp phủ Đất ESA WorldCover 10m 2021 (`v200`)
Để xử lý khoa học 496 ô `soil_data_complete = False` (SoilGrids) và 48 ô cờ `is_water_body` (GAEZ), dự án đã thu thập 2 mảnh GeoTIFF gốc **ESA WorldCover 10m 2021 (`v200`, giấy phép `CC BY 4.0`)**:
- `ESA_WorldCover_10m_2021_v200_N12E105_Map.tif`: `93.949.064` bytes (`36.000 × 36.000` pixel, `105°–108°E, 12°–15°N`).
- `ESA_WorldCover_10m_2021_v200_N12E108_Map.tif`: `44.490.334` bytes (`36.000 × 36.000` pixel, `108°–111°E, 12°–15°N`).
- Chi tiết checksum SHA-256 và thông số raster lưu tại `data/raw/landcover/worldcover_manifest.json`.
- Trích xuất phần trăm che phủ từng mã lớp (`10` Tree, `20` Shrub, `30` Grass, `40` Cropland, `50` Built-up, `60` Bare, `80` Water, `90` Wetland, `95` Mangrove, `100` Moss) trên khung `1 km × 1 km` chính xác của hệ `EPSG:32649` cho toàn bộ `22.160` ô (`13,01 giây`), lưu tại `data/staging/multicrop/landcover_worldcover_1km.parquet`.

## 4. Phân loại Miền Canh tác Hợp lệ & Giải phẫu 496 Ô SoilGrids NoData

| Nhóm phân loại (`cultivability_status`) | Mức độ đầy đủ (`data_completeness_tier`) | Đủ điều kiện mô hình hóa | Số ô lưới | Tỷ lệ (%) | SoilGrids thiếu | DEM thiếu | GAEZ NoData | TB Mặt nước (%) | TB Xây dựng (%) | TB Đất trồng (%) | TB Thảm TV tự nhiên (%) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `VALID_SOIL_DATA` | `HIGH_DIRECT_OBS` | `True` | 21.546 | 97,23% | 0 | 0 | 0 | 0,7% | 1,6% | 17,0% | 80,4% |
| `IMPUTABLE_MISSING_SOIL` | `MEDIUM_SPATIAL_IMPUTED` | `True` | 155 | 0,70% | 142 | 13 | 0 | 20,0% | 4,2% | 22,3% | 48,3% |
| `VERIFIED_WATER_BODY` | `EXCLUDED_WATER_OR_BUILTUP` | `False` | 341 | 1,54% | 271 | 8 | 48 | 77,6% | 1,9% | 2,3% | 14,6% |
| `VERIFIED_BUILTUP_URBAN` | `EXCLUDED_WATER_OR_BUILTUP` | `False` | 98 | 0,44% | 63 | 0 | 0 | 2,8% | 59,7% | 8,2% | 27,1% |
| `UNDETERMINED_OR_EDGE` | `LOW_UNDETERMINED` | `False` | 20 | 0,09% | 20 | 0 | 0 | 44,1% | 18,4% | 8,6% | 18,2% |
| **Tổng cộng** | | | **22.160** | **100,00%** | **496** | **21** | **48** | | | | |

**Kết luận kiểm chứng quan trọng:**
1. **Không mặc định toàn bộ 496 ô thiếu SoilGrids là mặt nước hay đô thị:** Nhờ đối chiếu ảnh 10m, trong 496 ô `soil_data_complete = False` có `266` ô thực sự là mặt nước (`228` `gaez_water=False` với TB 81,4% mặt nước + `35` `gaez_water=True` + `3` & `5` thiếu cả DEM), `63` ô là đất đô thị xây dựng (TB 59,7% Built-up), `20` ô ven bờ chuyển tiếp chưa xác định rõ, và **`142` ô là đất liền nông nghiệp/thực vật bị thiếu dữ liệu SoilGrids** (`24,3%` Cropland + `43,7%` thảm thực vật tự nhiên). Cộng thêm `13` ô chỉ thiếu DEM trên rừng núi (`99,1%` thảm thực vật) tạo thành **`155` ô `IMPUTABLE_MISSING_SOIL`**.
2. **Giới hạn pháp lý bắt buộc:** Nhãn lớp phủ **ESA WorldCover 10m (năm tham chiếu 2021)** chỉ phản ánh hiện trạng vật lý bề mặt từ ảnh vệ tinh, **tuyệt đối không được coi là bằng chứng pháp lý về quyền sử dụng đất, quy hoạch lâm nghiệp hay ranh giới địa chính**.

![Phân loại 496 ô SoilGrids NoData bằng ESA WorldCover 10m](figures/fig1_landcover_audit_496.png)
