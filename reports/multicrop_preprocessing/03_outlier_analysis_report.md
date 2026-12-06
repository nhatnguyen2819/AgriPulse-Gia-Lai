# 03. BÁO CÁO PHÂN TÍCH GIÁ TRỊ NGOẠI LAI (PYSPARK IQR & BẢO TOÀN CỰC TRỊ TỰ NHIÊN)

## 1. Phương pháp kiểm định (Bài 6 & Bài 7)
- Thực thi bằng `DataFrame.stat.approxQuantile(col, [0.25, 0.50, 0.75], 0.001)` trên Spark 4.2.0.
- **Khác biệt phương pháp so với baseline `03_01`:** Việc tính tứ phân vị được thực hiện **duy nhất trên `21.701` ô đất canh tác hợp lệ (`is_eligible_for_crop_modeling = True`) sau khi loại bỏ hoàn toàn 496 giá trị ẩn `0.0`**. Nhờ vậy, các ngưỡng $Q_1, Q_3$ và cận dưới không bị nhiễu mặt nước/đô thị kéo tụt về `0`.

## 2. Kết quả phân tích IQR chi tiết (từ `outlier_analysis_report.csv`)

| Thuộc tính | N hợp lệ | Q1 | Trung vị | Q3 | IQR | Cận dưới | Cận trên | Min thực | Max thực | < Cận dưới | > Cận trên | Tổng ngoại lai (%) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `elevation_mean_m` | 21.701 | 215,56 | 416,00 | 673,89 | 458,33 | -471,94 | 1361,39 | -1,22 | 1672,33 | 0 | 101 | 101 (0,47%) |
| `slope_mean_deg` | 21.701 | 2,15 | 4,88 | 11,15 | 9,00 | -11,34 | 24,64 | 0,05 | 32,78 | 0 | 186 | 186 (0,86%) |
| `phh2o_0_15cm_pH` | 21.701 | 5,63 | 5,80 | 6,00 | 0,37 | 5,075 | 6,555 | 5,20 | 6,70 | 0 | 77 | 77 (0,35%) |
| `sand_0_15cm_pct` | 21.701 | 33,50 | 35,07 | 36,60 | 3,10 | 28,85 | 41,25 | 27,03 | 42,23 | 26 | 21 | 47 (0,22%) |
| `clay_0_15cm_pct` | 21.701 | 31,27 | 33,23 | 34,93 | 3,66 | 25,78 | 40,42 | 23,80 | 42,17 | 54 | 41 | 95 (0,44%) |
| `silt_0_15cm_pct` | 21.701 | 29,87 | 31,90 | 33,80 | 3,93 | 23,98 | 39,70 | 23,10 | 41,50 | 2 | 11 | 13 (0,06%) |
| `soc_0_15cm_g_kg` | 21.701 | 24,67 | 30,67 | 40,33 | 15,66 | 1,18 | 63,82 | 14,57 | 92,63 | 0 | 208 | 208 (0,96%) |
| `bdod_0_15cm_g_cm3` | 21.701 | 1,16 | 1,23 | 1,28 | 0,12 | 0,98 | 1,46 | 0,75 | 1,44 | 24 | 0 | 24 (0,11%) |
| `cec_0_15cm_cmolc_kg` | 21.701 | 18,97 | 20,10 | 21,50 | 2,53 | 15,18 | 25,30 | 14,17 | 32,77 | 17 | 299 | 316 (1,46%) |
| `nitrogen_0_15cm_g_kg` | 21.701 | 2,03 | 2,44 | 3,02 | 0,99 | 0,545 | 4,505 | 1,28 | 9,09 | 0 | 117 | 117 (0,54%) |

## 3. Thẩm định các nhóm ngoại lai trọng tâm & Quyết định xử lý

### 3.1 Nhóm 496 ô SOC cận dưới trong `03_01` đã biến mất hoàn toàn
Ở baseline `03_01`, hàm `soc_0_15cm_g_kg` ghi nhận `742` ô ngoại lai vì bao gồm **496 ô có giá trị giả `0.0`** bị Winsorize ép thành `1,20 g/kg`. Sau khi giải mã mặt nạ `0.0` và chỉ kiểm định trên 21.701 ô hợp lệ, **`min_val = 14,57 g/kg`** và **0 ô vi phạm cận dưới `1,18 g/kg`**, chỉ còn `208` ô rừng núi/bazan giàu mùn vượt cận trên (`63,82–92,63 g/kg`).

### 3.2 Phân bố chi tiết 77 ô pH > 6,555 (trước đây bị cắt về 6,555)
Truy vấn kiểm chứng trong `03_05` chứng minh 100% nhóm 77 ô này nằm tại **đồng bằng ven biển Bình Định**:

| Tỉnh | Huyện | Số ô | pH min | pH max | Cát TB (%) | Độ cao TB (m) |
|---|---|---:|---:|---:|---:|---:|
| Bình Định | Tuy Phước | 36 | 6,57 | 6,70 | 31,2% | 4,4 m |
| Bình Định | An Nhơn | 13 | 6,57 | 6,70 | 30,7% | 8,2 m |
| Bình Định | Phù Mỹ | 9 | 6,57 | 6,60 | 32,3% | 9,0 m |
| Bình Định | Phù Cát | 7 | 6,57 | 6,60 | 31,4% | 7,9 m |
| Bình Định | Tây Sơn | 4 | 6,60 | 6,60 | 30,6% | 15,2 m |
| Bình Định | Qui Nhơn | 4 | 6,57 | 6,60 | 33,0% | 45,1 m |
| Bình Định | Hoài Nhơn | 3 | 6,60 | 6,60 | 31,8% | 11,0 m |
| Bình Định | Hoài Ân | 1 | 6,60 | 6,60 | 34,2% | 16,9 m |

Đây là **đất phù sa/cát ven biển trung tính thật sự** (`pH 6,57–6,70`, độ cao 4–17 m), **không phải lỗi đo lường**. Việc cắt ngưỡng về `6,555` như cũ sẽ xóa dấu hiệu đặc trưng của vùng đồng bằng duyên hải thuận lợi cho lạc, đậu tương và mè.

### 3.3 Chính sách xử lý
- **Không Winsorize mặc định** đối với các biến vật lý địa hình và thổ nhưỡng hợp lệ; giữ nguyên giá trị thực sạch trong `env_cleaned_1km.parquet` & `env_feature_matrix_1km.parquet`.
- Bổ sung 4 cờ boolean minh bạch (`is_extreme_ph_high`, `is_extreme_soc_high`, `is_extreme_slope_high`, `is_extreme_elev_high`) để các bước phân tích hoặc mô hình tuyến tính nhạy ngoại lai có thể lựa chọn xử lý tùy bài toán mà không làm sai lệch đặc trưng vật lý gốc.

![Phân bố pH đất giữa Gia Lai và Bình Định & tương quan sạch với độ cao](figures/fig2_soil_ph_elev_clean.png)
