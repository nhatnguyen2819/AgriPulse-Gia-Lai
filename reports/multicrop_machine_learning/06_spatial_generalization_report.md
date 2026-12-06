# 06. BÁO CÁO ĐÁNH GIÁ TỔNG QUÁT HÓA KHÔNG GIAN & CHẨN ĐOÁN SAI SỐ VÙNG

## 1. Thiết kế Đánh giá Độc lập (`04_10`)
Thực thi tại [04_10_DanhGia_TongQuatHoa_KhongGian.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/04_machine_learning/04_10_DanhGia_TongQuatHoa_KhongGian.ipynb):
- Mỗi mô hình cuối cùng của `12` bài toán hồi quy và `12` bài toán phân lớp được đánh giá trên **`6` khung kiểm chứng** (lưu đầy đủ `104` dòng tại [model_comparison.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/multicrop_machine_learning/model_comparison.csv)):
  1. `GroupSplit_Train` (`15.254` ô, `218` pixel tổng thể / `213` pixel hợp lệ có diện tích lớn).
  2. `GroupSplit_Val` (`3.264` ô, `46` pixel nguồn).
  3. **`GroupSplit_Test_Locked`** (`3.183` ô, `45` pixel nguồn hợp lệ) — khóa chặt, chỉ dùng 1 lần sau khi chốt siêu tham số.
  4. **`SpatialBlock_Full_ValTest`** (`7.132` ô, `129` pixel) — giữ toàn bộ huyện thuộc khối kiểm định/kiểm thử không gian (`73` pixel xuyên ranh vẫn nằm trong tập).
  5. **`SpatialBlock_Clean_ValTest`** (`3.828` ô, `56` pixel) — **loại bỏ 100% các pixel giao cắt ranh giới huyện** (0 rò rỉ pixel giữa Train và Val/Test).
  6. **`SpatialBlock_Clean_TestOnly`** (`2.070` ô, `34` pixel) — tập kiểm thử không gian sạch thuần túy.

## 2. Bảng Tổng hợp Hồi quy Đa chế độ Đánh giá (`Grid` & `Source-Pixel` Metrics)
| Cây | Nước | Mô hình | Train R² | Val R² | **Locked Test R² (Grid)** | **Locked Test RMSE** | **Locked Test MAE** | **Locked Test Bias** | **Test Pixel R²** | **SpatialBlock Full R²** | **SpatialBlock Clean R²** | **Clean TestOnly R²** | Gap (Train−Test) |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `MZE` | `rainfed` | `RF_PixelWeighted` | 0,7498 | 0,5649 | **0,3558** | 1.996,7 | 1.461,6 | +243,0 | **0,4409** | 0,6801 | **0,6955** | 0,7699 | 0,3940 |
| `MZE` | `irrigated` | `RF_PixelWeighted` | 0,7661 | 0,5842 | **0,3560** | 2.158,4 | 1.576,0 | +290,7 | **0,4401** | 0,6928 | **0,6993** | 0,7736 | 0,4101 |
| `GRD` | `rainfed` | `RF_PixelWeighted` | 0,5363 | 0,3803 | **-0,0990** | 681,6 | 498,1 | +113,4 | -0,0125 | 0,5502 | **0,6816** | 0,7209 | 0,6353 |
| `GRD` | `irrigated` | `RF_PixelWeighted` | 0,5633 | 0,3551 | **-0,0617** | 793,5 | 574,2 | +166,6 | -0,0017 | 0,5411 | **0,6494** | 0,6595 | 0,6250 |
| `GRM` | `rainfed` | `RF_PixelWeighted` | 0,7038 | 0,4670 | **0,1591** | 463,0 | 328,5 | +100,6 | 0,2259 | 0,6319 | **0,6829** | 0,8249 | 0,5447 |
| `GRM` | `irrigated` | `RF_PixelWeighted` | 0,7225 | 0,4825 | **0,1958** | 493,7 | 353,6 | +106,1 | 0,2682 | 0,6490 | **0,6893** | 0,8233 | 0,5267 |
| **`SES`** | **`rainfed`** | `RF_PixelWeighted` | 0,7998 | 0,6472 | **0,6521** | **376,3** | 256,1 | +22,2 | **0,7659** | 0,7384 | **0,7443** | 0,7973 | **0,1477** |
| `SES` | `rainfed` | `TwoStage_Hurdle` | 0,7644 | 0,6053 | 0,6401 | 382,8 | 265,2 | +38,5 | 0,7601 | — | 0,7189 | — | 0,1243 |
| **`SES`** | **`irrigated`** | `RF_PixelWeighted` | 0,8224 | 0,6770 | **0,6167** | 534,4 | 380,8 | +72,9 | **0,7246** | 0,7535 | **0,7250** | 0,7963 | **0,2057** |
| `SES` | `irrigated` | **`TwoStage_Hurdle`** | 0,7919 | 0,6714 | **0,6227** | **530,2** | 380,3 | +78,3 | **0,7380** | — | 0,7121 | — | 0,1692 |
| `SPO` | `rainfed` | `RF_PixelWeighted` | 0,7145 | 0,4737 | **-0,0321** | 1.295,5 | 788,2 | +85,0 | 0,0734 | 0,5066 | 0,4422 | 0,5594 | 0,7466 |
| `SPO` | `irrigated` | `RandomForest` | 0,7553 | 0,5963 | **0,0417** | 1.469,8 | 826,5 | -20,1 | 0,1293 | 0,6901 | **0,6811** | 0,6866 | 0,7136 |
| `SOY` | `rainfed` | `RF_PixelWeighted` | 0,7158 | 0,4143 | **0,2001** | 649,6 | 480,1 | +27,6 | **0,3109** | 0,5613 | **0,6269** | 0,8025 | 0,5157 |
| `SOY` | `irrigated` | `RF_PixelWeighted` | 0,7211 | 0,5127 | **0,1672** | 854,7 | 632,6 | +134,5 | 0,2795 | 0,6801 | **0,7026** | 0,8023 | 0,5539 |

![Đánh giá Test Pred vs Ref và Phân bố Phần dư](figures/fig05_test_pred_vs_ref_and_residuals.png)

## 3. Phân tích Chênh lệch vùng Gia Lai vs Bình Định & Chẩn đoán `R²` Âm trên Locked Test
Qua phân tách địa phương trên tập `GroupSplit_Test_Locked` (`2.330` ô tại **Gia Lai** vs `853` ô tại **Bình Định**, chi tiết tại [test_regional_errors.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/multicrop_machine_learning/test_regional_errors.csv)):

| Cây | Chế độ | Gia Lai Test (`2.330` ô) $R^2$ | Gia Lai RMSE | Bình Định Test (`853` ô) $R^2$ | Bình Định RMSE | Chênh lệch $\Delta R^2$ (GL − BĐ) |
|---|---|---:|---:|---:|---:|---:|
| `MZE` | `rainfed` | **0,4055** | 1.952,4 | 0,0228 | 2.113,1 | +0,3827 |
| `MZE` | `irrigated` | **0,4050** | 2.115,4 | -0,0594 | 2.271,8 | +0,4644 |
| `GRD` | `rainfed` | 0,1606 | 545,6 | **-0,5789** | 959,2 | +0,7395 |
| `GRD` | `irrigated` | 0,1269 | 666,4 | **-0,3883** | 1.066,2 | +0,5152 |
| `GRM` | `rainfed` | 0,1320 | 385,1 | -0,0195 | 628,6 | +0,1515 |
| `GRM` | `irrigated` | 0,1507 | 418,6 | 0,0710 | 656,4 | +0,0797 |
| **`SES`** | **`rainfed`** | **0,6165** | 399,7 | 0,1231 | 303,6 | +0,4934 |
| **`SES`** | **`irrigated`** | **0,5317** | 591,1 | 0,0251 | 333,8 | +0,5066 |
| `SPO` | `rainfed` | **0,4815** | 743,8 | **-0,8529** | 2.179,7 | **+1,3344** |
| `SPO` | `irrigated` | **0,5508** | 675,7 | **-0,5363** | 2.610,5 | **+1,0871** |
| `SOY` | `rainfed` | 0,2671 | 568,7 | 0,0900 | 831,5 | +0,1771 |
| `SOY` | `irrigated` | 0,2891 | 718,8 | -0,0505 | 1.146,5 | +0,3396 |

- **Chẩn đoán nguyên nhân gốc rễ hiện tượng `Test R²` âm ở Bình Định (`SPO -0,8529`, `GRD -0,5789`):**
  1. Kiểm tra trực tiếp trên `multicrop_model_predictions.parquet` cho thấy **`100%` toàn bộ `170` ô `FAO Class 8` (năng suất tham chiếu = `0 kg DW/ha`) của 5 cây `SPO/MZE/GRD/GRM/SOY` nằm hoàn toàn tại dải cát/đầm ven biển Bình Định** (`96` Train, `26` Val, **`48` Test = `5,6%` tổng số ô Test Bình Định**).
  2. Riêng trong `GroupSplit_Test_Locked`, toàn bộ `48` ô không thích nghi đó tập trung trong **duy nhất `1` pixel GAEZ ven biển (`source_pixel_id = r0907_c3469`, vùng Hoài Nhơn / Phù Mỹ)** nơi có `ref_yield = 0,0 kg DW/ha` nhưng đặc trưng khí hậu–độ cao ở quy mô 1 km khiến mô hình dự báo **`pred = 6.057 kg DW/ha`** cho `SPO rainfed`, kèm thêm pixel lân cận `r0905_c3468` bị dự báo dư (`ref = 1.375` vs `pred = 6.111`). Chỉ riêng sai số bình phương của 1–2 pixel rìa biển cực đoan này đã vượt tổng phương sai thực (`SST`) của Bình Định (`R² = -0,8529`), kéo $R^2$ toàn vùng Test của `SPO` và `GRD` xuống âm (`-0,0321` và `-0,0990`) dù trên cao nguyên **Gia Lai** `SPO` đạt **`R² = 0,4815 – 0,5508`** (`RMSE = 676–744`).
  3. **Xác nhận chéo bằng `SpatialBlock_Clean_ValTest`:** Khi đánh giá theo khối huyện sạch không chứa pixel ven biển `r0907_c3469`, `R²` tổng quát hóa phục hồi mạnh mẽ lên **`0,68–0,74` ở mức lưới** và **`0,63–0,81` ở mức source-pixel** trên `MZE, GRD, GRM, SES, SOY, SPO irrigated`.
  4. **Ý nghĩa khoa học của `Overfit_Gap` (`Train R² − Locked Test R²`):** Ngoại trừ `SES` (`0,1477–0,2057`), 5 cây còn lại có khoảng cách `0,39–0,75` chủ yếu do hai nguyên nhân cấu trúc: (i) Gán cùng giá trị pixel 5' (`~10 km`) cho 50–100 ô 1 km lân cận khiến `Train` chứa các nhóm rất đồng nhất; (ii) Vùng ven biển Bình Định chỉ có `1–2` pixel mỗi dải sinh thái hẹp trong Test nhưng lại mang hành vi Class 8 / dốc ven biển khác hẳn nội địa Gia Lai.

## 4. Phân tích Sai số Hồi quy Theo 4 Vùng Sinh thái (`cluster_id` trên Locked Test)
Thống kê trực tiếp từ `GroupSplit_Test_Locked` theo 4 cụm sinh thái độc lập (`test_regional_errors.csv`, cột `region_type="ecological_cluster"`):

| Cây | Nước | **Cụm 0** (`1.158` ô) $R^2$ / RMSE | **Cụm 1** (`557` ô) $R^2$ / RMSE | **Cụm 2** (`1.046` ô) $R^2$ / RMSE | **Cụm 3** (`422` ô) $R^2$ / RMSE | Đặc điểm phân bố sai số |
|---|---|---:|---:|---:|---:|---|
| `MZE` | `rainfed` | 0,2615 / 2.009,2 | 0,2821 / 1.467,7 | 0,1393 / 2.342,6 | **0,3943 / 1.596,6** | Cụm 1 thiên dương (`Bias +706,4`), Cụm 3 chuẩn nhất |
| `MZE` | `irrigated` | 0,2750 / 2.131,8 | 0,2506 / 1.645,7 | 0,1243 / 2.554,7 | **0,3639 / 1.707,8** | Cụm 2 có phương sai rìa lớn nhất (`RMSE 2.554,7`) |
| `GRD` | `rainfed` | **0,1143 / 545,7** | 0,0028 / 558,2 | **-0,5616 / 829,9** | 0,0031 / 753,7 | Toàn bộ $R^2$ âm tập trung ở Cụm 2 (chứa dải cát `r0907_c3469`) |
| `GRD` | `irrigated` | 0,0713 / 676,4 | -0,0910 / 613,6 | **-0,4840 / 963,3** | **0,2263 / 835,0** | Cụm 3 (sườn ẩm Bình Định) đạt `0,2263` |
| `GRM` | `rainfed` | 0,2886 / 359,9 | -0,0033 / 340,3 | -0,3965 / 575,0 | **0,3424 / 537,8** | Cao nguyên (Cụm 0) & sườn núi (Cụm 3) giữ $R^2$ dương |
| `GRM` | `irrigated` | 0,3162 / 408,3 | -0,1875 / 366,8 | -0,3656 / 595,5 | **0,3915 / 569,6** | Cụm 1 có độ lệch dương (`Bias +186,9`) |
| **`SES`** | **`rainfed`** | 0,4269 / 392,7 | **0,6664 / 244,5** | **0,6450 / 424,3** | 0,3138 / 346,5 | Mạnh nhất ở vùng bán khô hạn Cụm 1 (`244,5`) & Cụm 2 (`0,6450`) |
| **`SES`** | **`irrigated`** | 0,4088 / 558,2 | 0,3280 / 386,3 | **0,6172 / 626,8** | 0,3429 / 358,9 | Cả 4 cụm đều dương rõ rệt (`0,33–0,62`) |
| `SPO` | `rainfed` | **0,3814 / 729,1** | 0,0504 / 676,8 | **-1,0661 / 1.681,3** | -0,3692 / 1.894,2 | Cụm 0 ổn định (`729,1`); Cụm 2 sụp vì `Class 8` ven biển |
| `SPO` | `irrigated` | **0,5545 / 732,2** | -0,0453 / 621,5 | **-0,8610 / 1.916,7** | -0,2234 / 2.282,2 | Cụm 0 đạt `R² = 0,5545`, đối lập hoàn toàn với Cụm 2 |
| `SOY` | `rainfed` | 0,2482 / 455,2 | **0,2985 / 582,4** | -0,2605 / 773,1 | 0,1355 / 827,7 | Cụm 0 & Cụm 1 ổn định; Cụm 3 thiên âm (`Bias -228,8`) |
| `SOY` | `irrigated` | **0,3118 / 613,3** | 0,1344 / 620,4 | -0,4686 / 1.093,4 | 0,2194 / 1.003,0 | Cụm 0 có RMSE thấp nhất (`613,3`) |

![Tổng hợp so sánh R2 và RMSE qua 6 chế độ đánh giá](figures/fig07_regression_model_comparison.png)
![Kiểm toán sai số vùng và Overfitting Gap](figures/fig08_regional_error_overfitting_audit.png)
![Top tầm quan trọng đặc trưng cho 6 cây trồng](figures/fig06_feature_importance_6crops.png)
