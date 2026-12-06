# 07. BÁO CÁO LỰA CHỌN MÔ HÌNH CUỐI CÙNG (6 CÂY × 2 CHẾ ĐỘ NƯỚC)

## 1. Quy tắc Lựa chọn Mô hình Phục vụ Đóng gói
Các mô hình thắng cuộc được chốt theo tiêu chuẩn: **(1) Không rò rỉ (`GroupSplit_Train` 5-fold / 3-fold CV & chọn trên `GroupSplit_Val`)**, **(2) Cân bằng sai số mức lưới và mức pixel nguồn (`RandomForest_PixelWeighted`)**, **(3) Loại bỏ biến rò rỉ hoặc không nhất quán chu kỳ (`SPO` dùng `Group_B_14` để không bị ảnh hưởng độ dài chu kỳ suy diễn; `MZE/GRD/GRM/SES/SOY` dùng `Group_A_21`)**, và **(4) Giữ tách biệt hoàn toàn khỏi 3 mô hình legacy** (`models/kmeans_ecological_k4`, `models/rf_regressor_maize`, `models/rf_regressor_peanut`).

## 2. Danh mục Mô hình Cuối cùng theo Từng Bài toán

### 2.1. Phân vùng Sinh thái Không giám sát (`04_06`)
| Hạng mục | Lựa chọn cuối cùng | Đặc trưng đầu vào | Kết quả kiểm chứng | Đường dẫn lưu trữ |
|---|---|---|---|---|
| Phân vùng sinh thái đa cây trồng | **`KMeans (k = 4)`** (`PipelineModel`) | **`Std9_IndepEnv_2005_2020`** (`9` biến đất–địa hình–khí hậu độc lập $\le 2020$) | `Silhouette = 0,4329` (`Std9`), ổn định đa seed `mean ARI = 0,5178`; ánh xạ `21.701` ô hợp lệ thành 4 tiểu vùng sinh thái (`Cụm 0..3`, ngoại lệ `459` ô = `-1`) | [clustering_kmeans_k4_pipeline](file:///D:/BigData/AgriPulse_GiaLai/models/multicrop/clustering_kmeans_k4_pipeline) |

### 2.2. Dự báo Năng suất Tiềm năng `FAO GAEZ HP0120` (`Regression`, `12` cặp chính + `2` Hurdle `SES`)
| Cây | Nước | Mô hình cuối cùng | Tập đặc trưng | Siêu tham số chốt | Val R² / RMSE | Test R² / RMSE | Clean Spatial R² | Lý do lựa chọn & Ghi chú giới hạn |
|---|---|---|---|---|---:|---:|---:|---|
| `MZE` | `rainfed` | `RandomForest_PixelWeighted` | `Group_A_21` | `trees=60, d=10, minN=15` | 0,5649 / 1.751,6 | 0,3558 / 1.996,7 | 0,6955 | Vượt LR (`+0,14` $R^2$) & GBT (`+0,023`); Pixel Test $R^2=0,4409$ |
| `MZE` | `irrigated` | `RandomForest_PixelWeighted` | `Group_A_21` | `trees=60, d=10, minN=15` | 0,5842 / 1.847,3 | 0,3560 / 2.158,4 | 0,6993 | Tối ưu RMSE ở vùng có tưới (`+0,0138` so với baseline) |
| `GRD` | `rainfed` | `RandomForest_PixelWeighted` | `Group_A_21` | `trees=60, d=7, minN=5` | 0,3803 / 536,9 | -0,0990 / 681,6 | 0,6816 | Độ sâu `d=7` giảm overfit ở nội địa (`SpatialClean = 0,6816`), yếu ở rìa ven biển Bình Định |
| `GRD` | `irrigated` | `RandomForest_PixelWeighted` | `Group_A_21` | `trees=60, d=7, minN=5` | 0,3551 / 618,1 | -0,0617 / 793,5 | 0,6494 | Tương tự `GRD rainfed`: tốt ở Gia Lai (`SpatialClean = 0,6494`), cần cảnh báo tin cậy thấp tại ven biển BĐ |
| `GRM` | `rainfed` | `RandomForest_PixelWeighted` | `Group_A_21` | `trees=60, d=10, minN=15` | 0,4670 / 396,5 | 0,1591 / 463,0 | 0,6829 | Chọn theo CV RMSE ổn định; `SpatialClean TestOnly = 0,8249` |
| `GRM` | `irrigated` | `RandomForest_PixelWeighted` | `Group_A_21` | `trees=60, d=10, minN=15` | 0,4825 / 414,6 | 0,1958 / 493,7 | 0,6893 | Top biến ổn định (`độ cao`, `N đất`, `ET0`, `lượng mưa`) |
| **`SES`** | **`rainfed`** | **`RandomForest_PixelWeighted`** | `Group_A_21` | `trees=60, d=10, minN=15` | **0,6472 / 378,6** | **0,6521 / 376,3** | **0,7443** | Xuất sắc nhất trong 6 cây (`Pixel Test R² = 0,7659`, gap chỉ `0,1477`); vượt Hurdle ở `rainfed` |
| **`SES`** | **`irrigated`** | **`RF_PixelWeighted` (chính) / `TwoStage_Hurdle` (bổ trợ)** | `Group_A_21` | `trees=60, d=10, minN=15` | **0,6770 / 470,5** | 0,6167 / 534,4 (**Hurdle 0,6227**) | **0,7250** | Chọn `RF_PixelWeighted` làm mô hình đồng nhất; lưu kèm `TwoStage_Hurdle` do nhỉnh hơn nhẹ trên Test (`+0,006` $R^2$, Pixel $R^2=0,7380$) |
| `SPO` | `rainfed` | `RandomForest_PixelWeighted` | **`Group_B_14`** | `trees=60, d=10, minN=15` | 0,4737 / 984,0 | -0,0321 / 1.295,5 | 0,4422 | `Group_B_14` loại nhiễu chu kỳ cho cây lấy củ; mạnh ở Gia Lai (`0,4815`), yếu tại pixel Class 8 ven biển |
| `SPO` | `irrigated` | **`RandomForestRegressor` (unweighted)** | **`Group_B_14`** | `trees=60, d=10, minN=15` | **0,5963 / 896,0** | 0,0417 / 1.469,8 | **0,6811** | Bản không trọng số thắng bản có trọng số cả CV (`898,6` vs `932,5`) và Val (`+0,013` $R^2$) |
| `SOY` | `rainfed` | `RandomForest_PixelWeighted` | `Group_A_21` | `trees=60, d=10, minN=15` | 0,4143 / 595,4 | 0,2001 / 649,6 | 0,6269 | Cân bằng tốt giữa đặc trưng khí hậu năm (`temp_mean`, `ET0`) và độ cao |
| `SOY` | `irrigated` | `RandomForest_PixelWeighted` | `Group_A_21` | `trees=60, d=10, minN=15` | 0,5127 / 663,9 | 0,1672 / 854,7 | 0,7026 | Tận dụng mạnh đặc trưng đất (`SOC`, `Nitrogen`, `BDOD`) cùng cân bằng nước |

### 2.3. Phân lớp Mức thích nghi 4 cấp (`Classification_FAO4`, `S1/S2/S3/N`)
- Cả **12 cặp** đều chọn **`RandomForestClassifier`** trên **`Group_A_21`** (`numTrees=60`, `maxDepth=7` cho 8 cặp và `maxDepth=10` cho `GRD_ir, SES_rf, SES_ir, SPO_ir`; `minInstancesPerNode=5`):
  - **Độ chính xác mức lưới trên Locked Test (`3.183` ô):** dao động **`63,52%` (`SPO irrigated`) – `79,36%` (`SES rainfed`)**, và ở cấp **Pixel nguồn 5' (`45` pixel Test)** đạt **`73,33%` – `86,67%` (`SOY irrigated`)**.
  - **Trên khối không gian sạch (`SpatialBlock_Clean_ValTest`):** Accuracy đạt **`72,94% – 87,07%`**, Pixel Accuracy **`85,71% – 98,21%`** (`GRD irrigated`).
  - **Giới hạn đã nhận diện:** Do `S1` gần như bằng `0` và `N` chỉ chiếm `<0,8%` ở 5 cây ngoài Mè, lớp phân loại chỉ nên dùng để **sàng lọc sơ bộ nhóm thích nghi trung bình/kém (`S2` vs `S3`)**, trong đó riêng **`SES`** đạt `Macro F1 = 0,620–0,630` đủ mạnh để nhận diện vùng không thích nghi (`N`).

## 3. Hạn chế Khoa học & Phạm vi Khuyến cáo cho Giai đoạn Hệ hỗ trợ quyết định (DSS)
1. **Không đánh đồng nhãn GAEZ với năng suất nông hộ:** Giá trị dự báo là **năng suất tiềm năng đạt được FAO GAEZ v5 `HP0120` (`kg DW/ha`)** ở mức đầu tư cao/trung gian (`HILM/HRLM`), không phải năng suất thu hoạch thực tế cấp hộ hay dữ liệu NSO hành chính.
2. **Độ tin cậy không đồng đều theo tiểu vùng:** Các mô hình đạt độ tin cậy cao trên vùng cao nguyên **Gia Lai** (`SpatialClean R²` phổ biến `0,63–0,74`), nhưng **cần gắn cờ cảnh báo tin cậy thấp ở dải ven biển Bình Định** (`pixel r0907_c3469`, Class 8 bị dự báo quá cao cho `SPO/GRD/MZE`).
3. **Tính toán bổ sung nếu chuyển sang DSS đa mùa vụ:** Mọi khuyến nghị luân canh hay thời vụ ở bước tiếp theo cần phối hợp thêm `crop_requirements_multicrop.parquet`, lịch thời vụ thực tế và quy tắc luân canh từ `data/processed/multicrop/`, không dùng đơn lẻ đầu ra ML.
