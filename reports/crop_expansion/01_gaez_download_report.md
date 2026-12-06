# Báo cáo Thu thập và Trích xuất Dữ liệu FAO GAEZ v5 Mở rộng (6 Cây trồng)

**Ngày hoàn thành:** 03/12/2026  
**Notebook thực thi:** [01_12_ThuThap_GAEZ_MoRong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/01_data_collection/01_12_ThuThap_GAEZ_MoRong.ipynb) (`PASS`, 5/5 code cells)  
**Tệp cấu hình / kiểm kê nguồn:** [gaez_download_manifest.json](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/gaez_download_manifest.json) | [data/raw/gaez/gaez_multicrop_download.log](file:///D:/BigData/AgriPulse_GiaLai/data/raw/gaez/gaez_multicrop_download.log)

---

## 1. Kiểm chứng Danh mục Chính thức FAO GAEZ v5 & Xác định Mã Cây trồng

Toàn bộ danh mục gốc FAO GAEZ v5 (Module V / `RES05`) đã được tải và lưu kiểm chứng tại [data/raw/gaez/docs/](file:///D:/BigData/AgriPulse_GiaLai/data/raw/gaez/docs/):
- `_readme_RES05.xlsx` (`4,338,219 bytes`), `GAEZv5_Themes_Sub-themes_Variables.xlsx` (`16,138 bytes`), `Appendix_4-1_List_of_Crops.xlsx` (`26,016 bytes`), `Appendix_4-2_Water_Limited_Yield_Parameters.pdf` (`540,135 bytes`), `Appendix.4-3.Temperature.profile.constraint.parameters.xlsx` (`49,475 bytes`), `Appendix.4-6.Biomass.and.yield.parameters.xlsx` (`55,761 bytes`), `GAEZ_v5_User_Guide.md` và tài liệu Module II/IV/V từ `github.com/un-fao/gaezv5`.

### Đối chiếu xác thực mã `GRM` (*Gram*) với Đậu xanh (*Vigna radiata*):
- Trong `Appendix_4-1_List_of_Crops.xlsx` (sheet `Module V`) và `_readme_RES05.xlsx` (sheet `CODES_CROP`), các cây họ đậu khác gồm `CHK` (Chickpea), `COW` (Cowpea), `PEA` (Dry pea), `PHB` (Phaseolus bean), `PIG` (Pigeonpea) được tách mã riêng; còn `MNG` là **Mango** (Xoài).
- Đối chiếu sang `Appendix_4-2_Water_Limited_Yield_Parameters.pdf` (Bảng `A4-2.2`, tr. 3), `Appendix.4-3` và `Appendix.4-6.Biomass.and.yield.parameters.xlsx` (Bảng `A4-6.1`, các LUTs `192–194`: chu kỳ `60 / 80 / 100 ngày`, `Minimum temperature = 10°C`, `HI = 0.25`, `Legume = 1`, thích nghi `Tropical lowland/highland`): tài liệu phương pháp luận GAEZ định danh trực tiếp LUT của mã `GRM` (*Gram*) là **`Green gram`** — tức **Đậu xanh (*Vigna radiata*)** (tham chiếu FAO WSRR 71/3 *"Green Gram"*).
- *Quy ước minh bạch:* Mã lớp bản đồ đầu ra giữ nguyên theo GAEZ (`GRM` / nhãn catalog `Gram`), kèm giải thích định danh sinh học là *Vigna radiata*.

### Tham số đồng nhất giữa 2 cây nền và 4 cây mở rộng:
| Thuộc tính | Giá trị chuẩn áp dụng cho cả 6 cây |
|---|---|
| Phiên bản & Module | `GAEZ v5` / `Module V` (`RES05`) |
| Thời kỳ khí hậu (`PERIOD`) | `HP0120` (`2001–2020`) |
| Nguồn khí hậu & kịch bản | `AGERA5` / `HIST` (Historical) |
| Chế độ nước & Mức đầu tư | `HRLM` (Rain-fed, High Input) & `HILM` (Irrigated, High Input) |
| Biến số (`3 × 2 = 6` lớp/cây) | `RES05-SXX` (Int16, 0–10.000, NoData `-9`), `RES05-SIX` (UInt8, 1–8 & 9=Water, NoData `0`), `RES05-YXX` (Float32, `kg DW/ha`, NoData `-9`) |
| Hệ tọa độ & Độ phân giải nguồn | `EPSG:4326` (WGS 84), `2160 × 4320`, `0.08333333°` (`5 arc-min`), Bounds `[-180, -90, 180, 90]` |

---

## 2. Kết quả Thu thập 36 Lớp Raster GeoTIFF (`12` hiện có + `24` mới)

Tất cả **36/36 tệp GeoTIFF** được lưu tại [data/raw/gaez/](file:///D:/BigData/AgriPulse_GiaLai/data/raw/gaez/), **giữ nguyên toàn vẹn 12 tệp gốc** của Ngô (`MZE`) và Lạc (`GRD`), tải bổ sung hợp lệ **24 tệp mới** cho 4 cây (`GRM`, `SES`, `SPO`, `SOY`) từ Google Cloud Storage chính thức (`https://storage.googleapis.com/fao-gismgr-gaez-v5-data/DATA/GAEZ-V5/MAPSET/...`) với HTTP `200`, kiểm tra dung lượng, tính mã `SHA-256` và đọc xác thực bằng `rasterio 1.5.2`.

- **Tổng số tệp raster:** `36` GeoTIFF (`12` cũ + `24` mới).
- **Tổng dung lượng 36 raster:** `77,930,925 bytes` (`74.32 MB`).
- **Tỷ lệ thành công:** `36/36` (`100%`), không có lớp thiếu. Toàn bộ 24 tệp mới đều khả dụng trực tiếp trong GAEZ v5 (bao gồm `SES` – cây mới bổ sung ở GAEZ v5).

### Kiểm chứng chuẩn đơn vị năng suất (`YXX`):
Theo `04.-Module-II-_Biomass-and-yield-calculation_.md` và `07.-Module-V`, ngoại trừ nhóm cây dầu chuyên biệt (`Oil palm`, `Olive` tính bằng kg oil/ha), cây đường (`Sugar cane`, `Sugar beet` tính bằng kg sugar/ha) và bông (`Cotton` tính bằng kg lint/ha), **cả 6 cây trong nghiên cứu này** (gồm ngũ cốc `MZE`, đậu đỗ `GRD`, `GRM`, `SOY`, lấy củ `SPO` và cây hạt dầu ngắn ngày `SES`) đều có giá trị `RES05-YXX` biểu thị bằng **kilôgam chất khô trên hecta (`kg DW/ha`)** (phản ánh rõ qua miền giá trị thực đo tại Gia Lai: `GRD` max `3,265`, `SES` max `3,227`, `SOY` max `4,569`, `SPO` max `9,225 kg DW/ha`).

---

## 3. Trích xuất theo Lưới 1 km (`22.160` ô) & Bảng Staging Chuẩn hóa

Notebook `01_12` đọc trực tiếp 36 raster bằng **Rasterio (`1.5.2`)**, xác minh hình học (`EPSG:4326`, `Affine(0.083333..., 0, -180, 0, -0.083333..., 90)`), ánh xạ từng trọng tâm ô lưới từ [grid_1km_staging.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/grid_1km_staging.parquet) bằng `rasterio.transform.rowcol` (lưu `source_pixel_id = r{row:04d}_c{col:04d}`), **không nội suy liên tục lớp phân loại `SIX`**, giữ `NULL` cho các ô mặt nước/thiếu dữ liệu kèm cờ `is_nodata` và `is_water_body`.

- **Tệp đầu ra Staging mới (Long Format):** [gaez_multicrop_1km_staging.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/gaez_multicrop_1km_staging.parquet) (`883,604 bytes`, `18` cột).
- **Tổng số bản ghi:** **`265,920`** = `22,160 ô × 6 cây × 2 chế độ nước` (`265,920` khóa duy nhất `(grid_id, crop_id, water_regime)`).
- **Toàn vẹn `left_anti` join với `grid_1km_staging.parquet`:** Thiếu `0`, Dư/lạc `0`.
- **Số pixel GAEZ 5-arcmin duy nhất phủ toàn tỉnh:** **`312`** pixel (trung bình ~71.03 ô lưới 1 km mỗi pixel 5-arcmin).
- **Bảng cũ [gaez_1km_staging.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/gaez_1km_staging.parquet):** Được giữ **nguyên vẹn** (`22,160` dòng × `21` cột, timestamp gốc `24/11/2026`).

### Thống kê Thực tế Theo Cây trồng và Chế độ Nước (`22,160` ô/cấu hình):

| `crop_id` | Cây trồng | Chế độ nước | `n_cells` | `n_nodata` (`is_water`) | `avg_sxx` (0–10.000) | `avg_yxx` (`kg DW/ha`) | `max_yxx` (`kg DW/ha`) | `S1` | `S2` | `S3` | `N` |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `MZE` | Maize (Ngô) | `rainfed` | 22,160 | 48 | 1,756.82 | 4,352.06 | 10,098.0 | 0 | 5,033 | 16,852 | 227 |
| `MZE` | Maize (Ngô) | `irrigated` | 22,160 | 48 | 1,782.72 | 4,781.15 | 11,106.0 | 0 | 5,277 | 16,608 | 227 |
| `GRD` | Groundnut (Lạc) | `rainfed` | 22,160 | 48 | 1,966.09 | 1,964.28 | 3,012.0 | 0 | 7,936 | 13,949 | 227 |
| `GRD` | Groundnut (Lạc) | `irrigated` | 22,160 | 48 | 2,058.17 | 2,135.53 | 3,265.0 | 0 | 8,624 | 13,261 | 227 |
| `GRM` | Mung bean (Đậu xanh) | `rainfed` | 22,160 | 48 | 2,540.70 | 1,467.79 | 2,356.0 | 818 | 10,401 | 10,666 | 227 |
| `GRM` | Mung bean (Đậu xanh) | `irrigated` | 22,160 | 48 | 2,615.85 | 1,588.52 | 2,563.0 | 1,122 | 10,259 | 10,504 | 227 |
| `SES` | Sesame (Mè) | `rainfed` | 22,160 | 48 | 1,086.91 | 675.24 | 2,451.0 | 0 | 1,831 | 15,324 | 4,957 |
| `SES` | Sesame (Mè) | `irrigated` | 22,160 | 48 | 1,273.45 | 947.09 | 3,227.0 | 0 | 3,123 | 14,519 | 4,470 |
| `SPO` | Sweet potato (Khoai lang) | `rainfed` | 22,160 | 48 | 2,955.48 | 6,376.83 | 8,518.0 | 2,021 | 10,316 | 9,548 | 227 |
| `SPO` | Sweet potato (Khoai lang) | `irrigated` | 22,160 | 48 | 3,343.02 | 7,323.54 | 9,225.0 | 4,542 | 8,717 | 8,626 | 227 |
| `SOY` | Soybean (Đậu tương) | `rainfed` | 22,160 | 48 | 2,036.21 | 2,012.30 | 3,769.0 | 96 | 7,976 | 13,813 | 227 |
| `SOY` | Soybean (Đậu tương) | `irrigated` | 22,160 | 48 | 2,533.45 | 2,641.20 | 4,569.0 | 670 | 10,289 | 10,926 | 227 |

### Phân hóa Không gian Sơ bộ (Gia Lai Tây Nguyên vs Bình Định Duyên hải):
- **Khoai lang (`SPO`)** và **Đậu xanh (`GRM`)** có diện tích phân lớp `S1–S2` cao nhất trong mô hình GAEZ v5 tại khu vực nghiên cứu (đặc biệt tại Gia Lai: `SPO irrigated avg_sxx = 3,626.05`, `GRM rainfed avg_sxx = 2,871.60`).
- **Đậu tương (`SOY`)** phản ứng rõ rệt với tưới tiêu (`avg_sxx` tăng từ `2,036.21` lên `2,533.45`, năng suất trung bình tăng từ `2,012` lên `2,641 kg DW/ha`).
- **Mè (`SES`)** có tỷ lệ phân lớp `N` cao hơn rõ rệt trong mô hình GAEZ toàn cầu (`4,957` ô rainfed; `3,470/6,268` ô tại Bình Định), phản ánh sự khắt khe về tầng đất/ẩm độ của lưới HWSD thô 5-arcmin so với mô hình thực địa quy mô đồng ruộng tại các chân đất cát pha Phù Cát/Phù Mỹ.
