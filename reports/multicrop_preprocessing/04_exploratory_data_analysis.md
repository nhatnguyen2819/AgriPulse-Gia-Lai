# 04. BÁO CÁO ĐẶC TRƯNG KHÍ HẬU CHU KỲ & PHÂN TÍCH KHÁM PHÁ ĐA CÂY TRỒNG (EDA)

## 1. Chuẩn hóa Khí hậu 21 Năm & Bốc thoát hơi Tiềm năng FAO-56 (`03_06`)
Thực hiện tại [03_06_DacTrungKhiHau_Va_EDA_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_06_DacTrungKhiHau_Va_EDA_DaCayTrong.ipynb):
1. **Lượng mưa tháng chính xác theo ngày lịch thực:** Nhân NASA POWER `PRECTOTCORR (mm/ngày)` với hàm Spark `dayofmonth(last_day(make_date(year, month, 1)))` trên toàn chuỗi `3.276` dòng (`2005–2025`, tính đúng các năm nhuận 2008, 2012, 2016, 2020, 2024).
2. **Hiệu chuẩn chéo `ET0` FAO-56 Hargreaves vs Open-Meteo Historical (2023–2024):**
   - Đối chiếu `28` trạm Open-Meteo (`491.232` bản ghi giờ gộp tháng, `n = 672` cặp tháng-trạm năm 2023–2024) với ô lưới NASA POWER `0,5° × 0,625°` gần nhất.
   - Kết quả: tương quan `ET0` đạt **$r = 0,7676$** (`Open-Meteo mean = 125,20 mm/tháng`, `NASA Hargreaves mean = 158,45 mm/tháng`, bias `+33,25 mm/tháng`, RMSE `39,23 mm/tháng`), tương quan lượng mưa tháng đạt **$r = 0,7721$**. Áp dụng hệ số hiệu chuẩn thực nghiệm **`ratio = 0,7901`** quy đổi `et0_hargreaves` sang `et0_fao_cal` tương đương Penman–Monteith cho toàn bộ chuỗi 21 năm.
   - **Loại bỏ hoàn toàn Open-Meteo Forecast 7 ngày (`4.704` dòng)** khỏi cơ sở dữ liệu khí hậu mùa vụ dài hạn.

## 2. Khí hậu Riêng theo Chu kỳ Sinh trưởng 6 Cây × 2 Vùng Sinh thái
Thay thế cửa sổ 4 tháng đồng loạt bằng khung mùa vụ chính của từng cây từ `crop_calendar_multicrop.parquet` (xuất tại `climate_crop_cycle_1km.parquet`, `132.960` dòng):

| Cây trồng | Vùng / Tỉnh | Vụ chính | Các tháng trong chu kỳ | Lượng mưa TB (mm) | ET0 hiệu chuẩn TB (mm) | Cân bằng ẩm $\Delta W$ (mm) | Nhiệt độ TB (°C) |
|---|---|---|---|---:|---:|---:|---:|
| `GRD` (Lạc) | Bình Định | `dong_xuan` | `12,1,2,3,4` | 338,3 | 602,2 | -263,9 | 22,3 |
| `GRD` (Lạc) | Gia Lai | `he_thu` | `5,6,7,8` | 573,6 | 576,0 | -2,4 | 26,8 |
| `GRM` (Đậu xanh) | Bình Định | `dong_xuan` | `2,3,4` | 95,9 | 413,6 | -317,7 | 23,4 |
| `GRM` (Đậu xanh) | Gia Lai | `he_thu` | `5,6,7` | 396,4 | 436,9 | -40,5 | 27,0 |
| `MZE` (Ngô) | Bình Định | `dong_xuan` | `12,1,2,3,4` | 338,3 | 602,2 | -263,9 | 22,3 |
| `MZE` (Ngô) | Gia Lai | `he_thu` | `4,5,6,7,8` | 607,6 | 739,8 | -132,2 | 26,8 |
| `SES` (Mè) | Bình Định | `he_thu` | `4,5,6,7` | 382,0 | 592,5 | -210,5 | 26,5 |
| `SES` (Mè) | Gia Lai | `he_thu` | `4,5,6,7` | 430,4 | 600,6 | -170,3 | 27,0 |
| `SOY` (Đậu tương) | Bình Định | `dong_xuan` | `12,1,2,3` | 298,0 | 446,9 | -149,0 | 21,4 |
| `SOY` (Đậu tương) | Gia Lai | `he_thu` | `4,5,6,7,8` | 607,6 | 739,8 | -132,2 | 26,8 |
| `SPO` (Khoai lang) | Bình Định | `dong_xuan` | `11,12,1,2,3` | 664,2 | 543,4 | +120,8 | 21,8 |
| `SPO` (Khoai lang) | Gia Lai | `he_thu` | `4,5,6,7,8,9` | 852,0 | 869,7 | -17,7 | 26,7 |

![Đối chiếu ET0 Hargreaves–Open-Meteo và cân bằng nước chu kỳ 6 cây](figures/fig3_climate_et0_water_balance.png)

## 3. Phân bố Năng suất & Chỉ số Thích nghi GAEZ v5 (6 Cây × 2 Chế độ nước, `N = 21.701` ô hợp lệ)

| Cây | Chế độ nước | Ô hợp lệ | Ô `Class 8` (yield=0) | TB Năng suất (`kg DW/ha`) | Độ lệch chuẩn | Trung vị | Max | Skewness | Kurtosis | TB `SIX` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `GRD` | `irrigated` | 21.701 | 170 | 2.134,4 | 736,7 | 2.444 | 3.265 | -0,494 | -0,657 | 2.045,6 |
| `GRD` | `rainfed` | 21.701 | 170 | 1.964,5 | 651,0 | 2.201 | 3.012 | -0,446 | -0,541 | 1.957,1 |
| `GRM` | `irrigated` | 21.701 | 170 | 1.589,0 | 568,2 | 1.625 | 2.563 | -0,474 | -0,223 | 2.602,9 |
| `GRM` | `rainfed` | 21.701 | 170 | 1.468,3 | 527,9 | 1.456 | 2.356 | -0,459 | -0,189 | 2.530,2 |
| `MZE` | `irrigated` | 21.701 | 170 | 4.782,9 | 2.635,7 | 5.136 | 11.106 | 0,225 | -0,276 | 1.777,9 |
| `MZE` | `rainfed` | 21.701 | 170 | 4.352,8 | 2.416,3 | 4.714 | 10.098 | 0,210 | -0,290 | 1.751,9 |
| **`SES`** | **`irrigated`** | **21.701** | **4.370** | **951,4** | **844,1** | **934** | **3.227** | **0,630** | **-0,364** | **1.274,5** |
| **`SES`** | **`rainfed`** | **21.701** | **4.798** | **679,6** | **620,9** | **751** | **2.451** | **0,643** | **-0,390** | **1.090,1** |
| `SOY` | `irrigated` | 21.701 | 170 | 2.641,7 | 974,9 | 2.684 | 4.569 | -0,162 | -0,154 | 2.521,2 |
| `SOY` | `rainfed` | 21.701 | 170 | 2.013,0 | 753,0 | 1.862 | 3.769 | 0,145 | -0,102 | 2.024,6 |
| `SPO` | `irrigated` | 21.701 | 170 | 7.334,6 | 1.425,9 | 7.701 | 9.225 | -1,588 | 4,556 | 3.327,0 |
| `SPO` | `rainfed` | 21.701 | 170 | 6.384,7 | 1.219,5 | 6.380 | 8.518 | -1,332 | 4,635 | 2.940,7 |

- **Điểm nhấn sinh thái học (`Sesame / Mè`):** Trong khi 5 cây còn lại chỉ có `170` ô `Class 8` (`0 kg DW/ha`, ~0,78% vùng núi quá dốc/lạnh), riêng **Mè (`SES`) có tới `4.798` ô (rainfed) và `4.370` ô (irrigated) rơi vào `Class 8` (`~20–22%` toàn vùng)** do yêu cầu nhiệt độ cao và giới hạn nhiệt độ vùng cao nguyên Gia Lai — tạo ra phân bố lệch phải rõ (`skew = +0,643`) với khối zero lớn (*zero-inflated*).
- **Khoai lang (`SPO`):** Có độ nhọn `kurtosis = 4,635` (rainfed) và lệch trái (`skew = -1,332`) vì đại đa số vùng đất Tây Nguyên – Duyên hải đạt mức thích nghi rất ổn định (`median = 6.380 kg DW/ha`), chỉ sụt mạnh tại các dải núi rất dốc/lạnh (`Class 8`).

![Phân phối năng suất tiềm năng 6 cây trồng x 2 chế độ nước](figures/fig4_multicrop_yield_boxplot_6crops.png)

## 4. Khắc phục lỗi `NULL -> 0.0` & So sánh Tương quan Cấp Ô lưới vs Cấp Pixel Nguồn
1. **Khôi phục tương quan đất–địa hình sạch:** Sau khi loại bỏ 459 ô bị mask mặt nước/đô thị và không dùng bẫy ép `NULL -> 0.0` của `03_02`, hệ số tương quan giữa **`elevation_mean_m` và `phh2o_0_15cm_pH`** trên `N = 21.701` ô hợp lệ đạt **`r = -0,8142`** (thay vì giá trị sai lệch `-0,065` trước đây), và `r(elevation, soc) = +0,2646`.
2. **Đối chiếu cấp ô lưới (`N = 21.701`) vs cấp pixel nguồn (`N = 304` pixel 5' có ô hợp lệ)** (chi tiết tại `correlation_report.csv`):
   - Xu hướng vĩ mô giữ ổn định ở cả 2 cấp: năng suất nước trời tương quan âm rõ rệt với **độ cao**, **độ dốc**, **SOC** và **lượng mưa năm quá lớn**, đồng thời tương quan dương với **nhiệt độ** và **pH đất trung tính** ở vùng đồng bằng/thung lũng (ví dụ `MZE` rainfed `r(elev) = -0,431` ở cấp ô và `-0,438` ở cấp pixel; `SPO` rainfed `r(annual precip) = -0,530` ở cấp ô và `-0,516` ở cấp pixel).
   - Lưu ý đặc biệt với **độ dốc (`slope_mean_deg`)**: hệ số tương quan mạnh hơn đáng kể khi gộp trung bình theo pixel nguồn (`r_pixel = -0,388` so với `r_grid = -0,258` ở Ngô; `-0,461` so với `-0,306` ở Mè) do độ dốc biến thiên mạnh ở thang 1 km trong khi năng suất mục tiêu GAEZ là bình quân ô 5 arc-minute (`~9,2 km`).

![So sánh tương quan Pearson cấp ô lưới 1 km vs cấp pixel nguồn 5 arc-minute](figures/fig5_multicrop_corr_heatmap_grid_vs_pixel.png)
