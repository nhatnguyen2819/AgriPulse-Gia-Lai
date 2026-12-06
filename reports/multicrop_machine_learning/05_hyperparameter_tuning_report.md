# 05. BÁO CÁO TỐI ƯU SIÊU THAM SỐ THEO PIXEL-GROUP CROSS-VALIDATION (6 CÂY × 2 CHẾ ĐỘ NƯỚC)

## 1. Kiến trúc Cross-Validation Không Rò Rỉ & Chiến lược Tối ưu
Thực thi tại [04_09_ToiUuSieuThamSo.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/04_machine_learning/04_09_ToiUuSieuThamSo.ipynb):
- **Chiến lược chống rò rỉ tuyệt đối:** Mọi thử nghiệm Cross-Validation chỉ chạy trong phạm vi **`GroupSplit_Train` (`15.254` ô lưới, `218` `source_pixel_id`)**, chia làm các fold nguyên pixel qua cột **`cv_group_fold`** (`5` fold cho neo phương pháp LR/RF; `3` fold cho GBT và toàn bộ 12 cặp `RandomForest` / `RandomForestClassifier`). Tuyệt đối **không chạm vào `GroupSplit_Test_Locked`**.
- **Tối ưu tốc độ chuẩn hóa (`Pre-cached Fold Strategy`):** Trong Spark `CrossValidator`, `Imputer` + `StandardScaler` được fit độc lập trên từng tập train-fold đúng `1` lần và cache vào bộ nhớ (`3Fold_SourcePixel_CachedFold` / `5Fold_SourcePixel_cv_group_fold`) thay vì tính lại percentile qua 200 partition mỗi cấu hình; bảo toàn **0,000% rò rỉ dữ liệu giữa các fold**.
- Tổng cộng **`38` nhóm cấu hình (`hyperparameter_trials.csv`)** đã được huấn luyện và kiểm chứng gồm:
  1. `LinearRegression` 5-fold CV (`4` cây `rainfed`, `6` cấu hình `regParam` × `elasticNetParam` trên `Group_B_14`).
  2. `RandomForestRegressor` 5-fold Deep CV trên neo `MZE rainfed` (`4` cấu hình trên `Group_A_21`) + `2` cấu hình thăm dò `featureSubsetStrategy` & `subsamplingRate`.
  3. `GBTRegressor` 3-fold Deep CV trên neo `MZE rainfed` (`4` cấu hình `maxIter × maxDepth × stepSize`) + `2` cấu hình kiểm tra `maxIter=25` trên `MZE` & `SES`.
  4. So sánh có trọng số `RandomForest_PixelWeighted` (`weightCol="pixel_inverse_weight"`) vs không trọng số trên toàn bộ **`12` cặp cây trồng × chế độ nước** (`3` cấu hình/cặp cho hồi quy, `2` cấu hình/cặp cho `RandomForestClassifier`).
  5. Mô hình **2 giai đoạn `TwoStage_RFclf_GBTreg_SoftProb`** cho `SES` (`rainfed` & `irrigated`, `4` cấu hình `s1_maxDepth × s2_maxDepth` với xác suất mềm `1 - P(Class=N)`).

## 2. Kết quả Neo Phương pháp (LR vs RF vs GBT trên `MZE rainfed` & 4 cây đại diện)
- **`LinearRegression` 5-Fold CV (`Group_B_14`):**
  - `MZE rainfed`: tốt nhất `regParam=10.0, elasticNetParam=1.0` → `CV RMSE=1.917,45`, `Val RMSE=2.025,3`, `Val R²=0,4183`.
  - `GRD rainfed`: tốt nhất `regParam=0.1, elasticNetParam=0.5` → `CV RMSE=584,66`, `Val RMSE=616,1`, `Val R²=0,1840`.
  - `SES rainfed`: tốt nhất `regParam=0.1, elasticNetParam=0.0` → `CV RMSE=472,09`, `Val RMSE=492,6`, `Val R²=0,4028`.
  - `SPO rainfed`: tốt nhất `regParam=10.0, elasticNetParam=1.0` → `CV RMSE=933,07`, `Val RMSE=1.132,5`, `Val R²=0,3029`.
- **`RandomForest` 5-Fold CV vs `GBT` 3-Fold CV (`MZE rainfed`, `Group_A_21`):**
  - `RandomForestRegressor` (`numTrees=50, maxDepth=10, minInstancesPerNode=15, featureSubsetStrategy="0.5", subsamplingRate=0.85`): `CV RMSE=1.650,07`, `Val RMSE=1.759,7`, `Val R²=0,5609` (`148,48s`).
  - `GBTRegressor` tốt nhất (`maxIter=15, maxDepth=5, stepSize=0.08`): `CV RMSE=1.774,69`, `Val RMSE=1.840,7`, `Val R²=0,5195` (`125,17s`); tăng `maxIter=25, stepSize=0.1` giúp Val lên `R²=0,5355` (`RMSE=1.809,9`) nhưng vẫn kém `RandomForest` `~50 kg DW/ha` RMSE và dễ overfit trên độ phân giải 5' lặp nhãn.

## 3. So sánh Trước và Sau Tối ưu (`04_07` Baseline vs `04_09` Tuned Winners trên Validation)
| Cây | Chế độ | Baseline tốt nhất (`04_07`) | Baseline Val RMSE | Baseline Val R² | Sau tối ưu (`04_09`, CV tốt nhất) | Bộ biến | Tuned Val RMSE | Tuned Val R² | Chênh lệch $\Delta R^2$ | Chênh lệch $\Delta$RMSE |
|---|---|---|---:|---:|---|---|---:|---:|---:|---:|
| `MZE` | `rainfed` | `RF_PixelWeighted` | 1.759,1 | 0,5612 | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_A_21` | **1.751,6** | **0,5649** | +0,0037 | -7,5 |
| `MZE` | `irrigated` | `RandomForest` | 1.877,7 | 0,5704 | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_A_21` | **1.847,3** | **0,5842** | **+0,0138** | **-30,4** |
| `GRD` | `rainfed` | `RF_PixelWeighted` | 537,0 | 0,3799 | `RF_PixelWeighted` (`d=7, minN=5`) | `Group_A_21` | **536,9** | **0,3803** | +0,0004 | -0,1 |
| `GRD` | `irrigated` | `RF_PixelWeighted` | 619,7 | 0,3519 | `RF_PixelWeighted` (`d=7, minN=5`) | `Group_A_21` | **618,1** | **0,3551** | +0,0032 | -1,6 |
| `GRM` | `rainfed` | `RF_PixelWeighted` | 393,0 | **0,4763** | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_A_21` | 396,5 | 0,4670 | -0,0093 | +3,5 |
| `GRM` | `irrigated` | `RF_PixelWeighted` | 410,7 | **0,4921** | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_A_21` | 414,6 | 0,4825 | -0,0096 | +3,9 |
| **`SES`** | **`rainfed`** | `RF_PixelWeighted` | 420,5 | 0,5647 | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_A_21` | **378,6** | **0,6472** | **+0,0825** | **-41,9** |
| **`SES`** | **`irrigated`** | `RF_PixelWeighted` | 510,6 | 0,6195 | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_A_21` | **470,5** | **0,6770** | **+0,0575** | **-40,1** |
| `SPO` | `rainfed` | `RF_PixelWeighted` | 992,2 | 0,4648 | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_B_14` | **984,0** | **0,4737** | +0,0089 | -8,2 |
| `SPO` | `irrigated` | `RandomForest` | 917,8 | 0,5764 | `RandomForest` (`d=10, minN=15`, unweighted) | `Group_B_14` | **896,0** | **0,5963** | **+0,0199** | **-21,8** |
| `SOY` | `rainfed` | `RF_PixelWeighted` | 598,2 | 0,4089 | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_A_21` | **595,4** | **0,4143** | +0,0054 | -2,8 |
| `SOY` | `irrigated` | `RF_PixelWeighted` | 655,9 | **0,5244** | `RF_PixelWeighted` (`d=10, minN=15`) | `Group_A_21` | 663,9 | 0,5127 | -0,0117 | +8,0 |

- **Đánh giá trung thực mức cải thiện sau tuning:**
  - `SES` cải thiện rất rõ (**`+0,0575` đến `+0,0825` $R^2$**, giảm **`40–42 kg DW/ha` RMSE**) nhờ `minInstancesPerNode=15`, `numTrees=60`, `featureSubsetStrategy="0.5"`, `subsamplingRate=0.85` ổn định tốt các phân vùng không khí hậu 0-năng suất.
  - `SPO irrigated` (`+0,0199` $R^2$) và `MZE irrigated` (`+0,0138` $R^2$) cũng cải thiện đáng kể.
  - Ngược lại, trên **`GRD`** cải thiện gần như đi ngang (`+0,0004` đến `+0,0032` $R^2$), còn ở **`GRM`** và **`SOY irrigated`**, cấu hình `minInstancesPerNode=15` (chọn theo trung bình 3-fold pixel CV RMSE) lại cho Val đơn lẻ thấp hơn một chút (`-0,009` đến `-0,012` $R^2$) so với baseline `04_07` (`minInstancesPerNode=10`). Hiện tượng này phản ánh giới hạn nội tại của dữ liệu mục tiêu `312` pixel 5' chứ không phải lỗi tối ưu; giữ cấu hình thắng trên 3-fold CV giúp tăng tính ổn định tổng quát thay vì khớp quá mức lên `46` pixel Validation.
- **Kết quả tối ưu Mô hình Hurdle 2 giai đoạn cho Mè (`SES`):**
  - `TwoStage_RFclf_GBTreg_SoftProb` đạt Val RMSE `400,5` / $R^2=0,6053$ (`rainfed`) và RMSE `474,5` / $R^2=0,6714$ (`irrigated`), thấp hơn nhẹ so với `RandomForest_PixelWeighted` 1 giai đoạn trên Validation (`378,6` / `470,5`), nhưng sẽ được kiểm chứng lại trên Locked Test & SpatialBlock ở Báo cáo `06`.
- **Chi tiết thử nghiệm đầy đủ:** lưu tại [hyperparameter_trials.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/multicrop_machine_learning/hyperparameter_trials.csv) và danh sách 12 regressor thắng CV tại [selected_regressors_val.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/multicrop_machine_learning/selected_regressors_val.csv).
