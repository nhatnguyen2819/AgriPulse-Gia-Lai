# Báo cáo Giai đoạn 3 (Trọng tâm): Tiền xử lý & Khám phá Dữ liệu Đa nguồn (`03_01` – `03_04`)

**Ngày kiểm chứng:** 02/12/2026  
**Đối chiếu giáo trình giảng viên:** *Bài 5 (SparkSQL)*, *Bài 6 (Chuẩn bị dữ liệu, trang 4–44)*, *Bài 7 (Thư viện ML, trang 11–13)*. *(Lưu ý: tệp BTH9 không có trong thư mục khóa học hiện tại nên chỉ đối chiếu trực tiếp các trang PDF có trong `Bài 4, 5, 6, 7`; xem bảng mapping tại [course_material_crosswalk.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/course_material_crosswalk.csv)).*  
**Trạng thái thực thi Giai đoạn 3:** **4/4 notebooks PASS** (`03_01` đến `03_04`).

---

## 4.1. Kiểm tra Cấu trúc Dữ liệu & Khóa Định danh

Kiểm tra schema và tính toàn vẹn khóa trên toàn bộ các bảng Staging đầu vào và Gold Matrix (`agripulse_feature_matrix_1km.parquet`; chi tiết toàn bộ 45 tập dữ liệu xem [key_schema_report.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/key_schema_report.csv)):

| Tập dữ liệu (Parquet / CSV) | Số dòng | Số cột | Khóa định danh | Số khóa duy nhất | Khóa thiếu (`NULL`) | Khóa trùng lặp |
|---|---:|---:|---|---:|---:|---:|
| `grid_1km_staging.parquet` | 22,160 | 16 | `grid_id` | 22,160 | 0 | 0 |
| `terrain_dem_1km_staging.parquet` | 22,160 | 13 | `grid_id` | 22,160 | 0 | 0 |
| `soilgrids_1km_staging.parquet` | 22,160 | 33 | `grid_id` | 22,160 | 0 | 0 |
| `gaez_1km_staging.parquet` | 22,160 | 21 | `grid_id` | 22,160 | 0 | 0 |
| `infrastructure_osm_staging.parquet` | 22,160 | 12 | `grid_id` | 22,160 | 0 | 0 |
| `grid_climate_assignment_staging.parquet` | 22,160 | 3 | `grid_id` | 22,160 | 0 | 0 |
| `climate_nasa_power_staging.parquet` | 3,276 | 13 | `(climate_cell_id, year_month)` | 3,276 | 0 | 0 |
| `agripulse_feature_matrix_1km.parquet` (**Gold**) | **22,160** | **47** | `grid_id` | **22,160** | **0** | **0** |

Kiểm tra hai chiều bằng `left_anti` join trên Spark trong `01_04`–`01_11` và `03_01`/`03_04` xác nhận **0 bản ghi mồ côi hoặc lệch khóa** giữa các nguồn.

---

## 4.2. Xử lý Dữ liệu Trùng lặp

- **Cơ sở lý thuyết (*Bài 6, trang 4–8*):** Phân biệt rõ **trùng hoàn toàn (Full-row duplicate)** kiểm tra qua `df.distinct().count()` với **trùng khóa nghiệp vụ (Business-key duplicate)** kiểm tra qua `df.dropDuplicates(['grid_id']).count()` và `fn.countDistinct('grid_id')`.
- **Thao tác & kết quả đo trong `03_01`:**
  - `df_grid.count() = 22,160`; `df_grid.select("grid_id").distinct().count() = 22,160`.
  - `dup_terrain = 0`, `dup_soil = 0`.
  - Sau `df_grid.dropDuplicates(["grid_id"])`: giữ nguyên **22,160 dòng** (`0` dòng bị loại vì khóa đã sạch 100% từ quá trình cắt lưới `01_04`).
  - Minh họa đánh số định danh tuần tự phân tán bằng `fn.monotonically_increasing_id()` (`spark_seq_id`: `0, 1, 2...`).
- **Kiểm tra hậu xử lý tại `03_04` & `06_02`:** Khóa đơn `grid_id` ở Gold Matrix đạt `22,160 / 22,160` (`assert`), và khóa tổng hợp 3 chiều `(grid_id, crop_id, sowing_month)` của 531,840 kịch bản DSS có **0 khóa trùng** và **0 tổ hợp thiếu**.

---

## 4.3. Xử lý Dữ liệu Khuyết thiếu

- **Công thức tính tỷ lệ thiếu (*Bài 6, trang 14–16*):**
$$\text{MissingRate}(c) = \left(1 - \frac{\text{count}(c)}{\text{count}(*)}\right) \times 100\%$$
*(Trong PySpark: `fn.round((1 - (fn.count(c) / fn.count("*"))) * 100.0, 3)`, do `fn.count(c)` chỉ đếm các giá trị khác `NULL`)*.

- **Thống kê khuyết thiếu thực tế trước xử lý & nguyên nhân:**

| Thuộc tính | Số lượng thiếu | Tỷ lệ thiếu (%) | Nguyên nhân kỹ thuật & tự nhiên |
|---|---:|---:|---|
| `elevation_mean_m`, `slope_mean_deg` (`terrain_dem`) | **21** | **0.095%** | Các ô lưới biên siêu nhỏ hoặc ven biển Bình Định nằm ngoài vùng phủ hiệu dụng của 16 mảnh SRTM khi lấy mẫu tâm ô. |
| `phh2o_0_15cm_pH`, `bdod_0_15cm_g_cm3` (`soilgrids`) | **496** | **2.238%** | Các ô thuộc mặt nước nội địa (Hồ Biển Hồ, Sông Ba, hồ Định Bình), mặt nước ven biển hoặc lõi đô thị không có hồ sơ đất trên hệ thống ISRIC SoilGrids 250m. |
| `mze_yield_rainfed_kgha`, `peanut_yield_rainfed_kgha` (`gaez`) | **1** | **0.0045%** | 1 ô biên/nước không có giá trị năng suất GAEZ (`NULL`), ngoài 48 ô mặt nước có giá trị `0.0` hoặc mã mặt nước. |

- **Phương pháp điền khuyết thiếu & đối chiếu trung thực cơ chế thực thi:**
  1. **Tại `03_01`:** Tính và minh họa giá trị trung bình địa hình cấp huyện theo vùng (*VD: KBang = `890.4 m`, Mang Yang = `742.7 m`, Chư Păh = `721.7 m`, Phù Mỹ = `66.8 m`, Phù Cát = `139.0 m`*). Tuy nhiên, bảng xuất bản `soilgrids_1km_clean.parquet` của `03_01` chỉ ghi cột `phh2o_0_15cm_pH_clean` và `soc_0_15cm_g_kg_clean` (vẫn giữ `496` giá trị `NULL` của pH).
  2. **Tại `03_03` và `03_04` (Integration Pipeline):** Thực hiện điền các ô thiếu bằng `COALESCE` / `.na.fill()` với các giá trị đại diện vùng nền (`elevation_m`: `450.0 m` cho `21` ô; `slope_deg`: `7.0°` cho `21` ô; `soil_ph_clean`: `5.80` cho `496` ô; `soil_soc_g_kg`: `24.0 g/kg`). **Hạn chế cần báo cáo trung thực:** Pipeline `03_04` dùng giá trị đại diện cố định toàn tỉnh (`450.0 / 7.0 / 5.80`) thay vì nối động theo trung vị từng huyện.
  3. **Kiểm tra cờ dữ liệu & so sánh trước/sau:**
     - `is_elev_imputed == True`: **21 ô** (`elevation_m_raw` vẫn giữ 21 NULL, `elevation_m` sạch = `0` NULL).
     - `is_soil_imputed == True`: **496 ô** (`soil_ph_raw` giữ 496 NULL, `soil_ph_clean` sạch = `0` NULL).
     - `data_reliability_score`: trung bình đạt **`0.9939`** (thấp nhất `0.25` ở vùng thiếu đồng thời địa hình & đất).
  4. **Nguyên tắc bảo toàn nhãn huấn luyện:** Tuyệt đối **không điền giá trị giả định (`0.0`) cho 1 ô bị thiếu nhãn GAEZ** (`maize_potential_yield_kgha`, `peanut_potential_yield_kgha`). Tại `04_04` và `06_02`, ô thiếu nhãn này được loại bỏ khỏi tập Train/Test (`Excluded unlabeled rows from Train/Test: 1`, còn `22,159` ô có nhãn) trong khi vẫn giữ đủ `22,160` ô ở Gold Matrix để suy luận.

---

## 4.4. Phát hiện và Xử lý Ngoại lai bằng Phương pháp IQR

Áp dụng quy tắc **Tukey Fences / IQR** (*Bài 6, trang 16–18*):
$$\text{IQR} = Q_3 - Q_1, \quad \text{Cận dưới} = Q_1 - 1.5 \times \text{IQR}, \quad \text{Cận trên} = Q_3 + 1.5 \times \text{IQR}$$

Trong `03_01_LamSach_NgoaiLai_IQR.ipynb`, phân vị được tính phân tán bằng `df.approxQuantile(col, [0.25, 0.50, 0.75], 0.01)` *(chi tiết đối chiếu giữa `approxQuantile(0.01)` và phân vị chính xác Arrow có đầy đủ trong [outlier_analysis_report.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/outlier_analysis_report.csv))*:

| Thuộc tính số (`03_01`) | $Q_1$ | Median | $Q_3$ | $\text{IQR}$ | Cận dưới | Cận trên | Số ngoại lai | Tỷ lệ (%) | Giữ lại | Điều chỉnh (Winsorize) | Lý do nông học & kỹ thuật |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `elevation_mean_m` | 207.89 | 408.67 | 663.89 | 456.00 | -476.11 | 1347.89 | 102 | 0.46% | **102** | **0** | **Bảo toàn hoàn toàn**: Đây là các đỉnh núi cao tự nhiên tại KBang, Kon Ka Kinh, An Lão (max `1,672.3 m`), phản ánh phân tầng sinh thái thực. |
| `slope_mean_deg` | 2.09 | 4.70 | 10.82 | 8.73 | -11.01 | 23.92 | 239 | 1.08% | **239** | **0** | **Bảo toàn hoàn toàn**: Độ dốc lớn (max `32.78°`) là điều kiện đầu vào bắt buộc cho **ràng buộc cứng N (`slope > 25°` ngô, `> 15°` lạc)** trong DSS. |
| `phh2o_0_15cm_pH` | 5.63 | 5.80 | 6.00 | 0.37 | **5.07** | **6.555** | **77** | **0.35%** | **0** | **77** | **Winsorize cận trên**: Giá trị pH thô thấp nhất toàn vùng là `5.20 > 5.07`, nên **0 ô pH thấp bị cắt**. Toàn bộ **77 ô ngoại lai nằm ở cận trên (> 6.555)** tại các huyện ven biển Bình Định (Phù Mỹ, Phù Cát, Tuy Phước: `6.57–6.70`), được cắt ngưỡng về `6.555` (làm tròn `6.56` ở Gold Matrix). |
| `sand_0_15cm_pct` | 33.33 | 35.00 | 36.53 | 3.20 | 28.53 | 41.33 | 529 | 2.39% | **529** | **0** | **Bảo toàn**: Bao gồm 496 ô mã hóa `0.0%` (vùng nước/đô thị) và đất cát ven biển đặc thù. |
| `clay_0_15cm_pct` | 31.03 | 33.10 | 34.83 | 3.80 | 25.33 | 40.53 | 551 | 2.49% | **551** | **0** | **Bảo toàn**: Phản ánh đất đỏ bazan giàu sét tự nhiên (max `42.17%`) cùng 496 ô `0.0%`. |
| `soc_0_15cm_g_kg` | 24.30 | 30.20 | 39.70 | 15.40 | **1.20** | **62.80** | **742** | **3.35%** | **0** | **742** | **Winsorize 2 đầu**: Nâng 496 ô `0.0 g/kg` lên cận dưới `1.20` và cắt 246 ô cực trị rừng rậm (`> 62.80`, max `92.63`) về `62.80` để tránh kéo lệch mô hình chuẩn hóa Z-Score. |

### Giải thích Sự Khác Biệt về Số Ô pH Thấp và Số Ô Winsorization so với Các Báo cáo Trước
- **Báo cáo cũ `03_data_preparation_report.md` (sai lệch trước đây)** từng viết nhầm có *"621 ô ngoại lai pH (< 5.0 hoặc > 6.6) đã Winsorize"*, trong khi báo cáo cũ `04_machine_learning_report.md` lại ghi *"16 ô pH ngoại lai"*.
- **Kiểm chứng thực tế trên dữ liệu thô & Gold Matrix (`gold_checks.json` + `03_01`):**
  1. `ph_raw_min = 5.20` (`ph_below_5 = 0`; số ô có `pH < 5.5` là `1,101` ô — đây là đất chua nhẹ–trung bình đặc trưng đất đỏ bazan Tây Nguyên, **không có ô nào dưới cận dưới IQR `5.07`**).
  2. Vì `approxQuantile(tol=0.01)` trả về `[5.63, 5.80, 6.00]`, cận trên IQR là `6.00 + 1.5 * 0.37 = 6.555` (chứ không phải `6.6`). Khi kiểm tra từng ô, có **đúng 77 ô** tại Bình Định có `soil_ph_raw > 6.555` (ví dụ `GL1K_016615` ở Phù Mỹ: `6.57 -> 6.56`, `GL1K_017771`: `6.60 -> 6.56`).
  3. Kiểm tra trực tiếp trên Gold Matrix xác nhận: `ph_value_changed == 77` và `is_ph_winsorized == True == 77` — khớp tuyệt đối 100%.

---

## 4.5. Thống nhất Đơn vị Đo & Sửa Lỗi Lượng mưa NASA POWER

| Nhóm biến | Nguồn gốc | Đơn vị gốc | Công thức / Hệ số quy đổi thực tế | Đơn vị sau chuyển đổi |
|---|---|---|---|---|
| **Lượng mưa NASA POWER** (`PRECTOTCORR`) | MERRA-2 Monthly | `mm/day` (TB ngày trong tháng) | **Sửa lỗi quy đổi (`03_04`, `04_03`):** Thay vì nhân cố định `30.4` hay `365.25`, nhân đúng với **số ngày lịch thực tế từng tháng kể cả năm nhuận** (`fn.dayofmonth(fn.last_day(fn.make_date(year, month, 1)))`), rồi cộng tổng đủ **12 tháng/năm** qua **21 năm (2005–2025)** và lấy trung bình năm (`climate_precip_annual_mm`). | `mm/tháng`, `mm/năm` |
| **Nhiệt độ (`T2M`, `T2M_MAX`, `T2M_MIN`)** | NASA POWER | `°C` | Giữ nguyên (`°C`), không cộng 273.15 vì API NASA POWER đã trả Celsius. | `°C` |
| **Tốc độ gió (`WS10M`) & Bức xạ (`SW_DWN`)** | NASA POWER | `m/s` và `MJ/m²/day` | Giữ nguyên (`m/s`, `MJ/m²/ngày`). | `m/s`, `MJ/m²/ngày` |
| **Độ cao & Độ dốc (`DEM`)** | SRTM / AWS Terrain | mét (`m`) & độ cao pixel | Mosaic `2048×2048`, tính gradient có hiệu chỉnh vĩ độ (`dx=148.43m, dy=152.87m`) chuyển từ radian sang độ (`0–90°`). | `m`, `độ (°)` |
| **Độ chua pH (`phh2o`) & SOC (`soc`)** | ISRIC SoilGrids | `pH × 10` và `dg/kg` | Nhân `0.1` (`pH`), nhân `0.1` (`g/kg` cho SOC), gia quyền tầng `0-5cm` (`1/3`) + `5-15cm` (`2/3`). | `pH`, `g/kg` |
| **Cơ giới đất (`sand/clay/silt`) & CEC & BDOD & N** | ISRIC SoilGrids | `g/kg`, `mmol(c)/kg`, `cg/cm³`, `cg/kg` | Nhân `0.1` (`%`), nhân `0.1` (`cmol(+)/kg`), nhân `0.01` (`g/cm³`), nhân `0.01` (`g/kg`). | `%`, `cmol(+)/kg`, `g/cm³`, `g/kg` |
| **Năng suất GAEZ v5** | FAO GAEZ v5 (`YXX`) | `kg DW/ha` | Giữ nguyên giá trị năng suất tiềm năng chất khô/thương phẩm theo chuẩn GAEZ v5. | `kg/ha` |

---

## 4.6. Thống kê Mô tả & Khám phá Dữ liệu (EDA) bằng PySpark

### Bảng Thống kê Mô tả, Độ lệch (Skewness) & Độ nhọn (Kurtosis) (`03_02`)

| Thuộc tính | Count | Mean | Median (03_01/Gold) | StdDev | Min | Max | Skewness | Kurtosis | Đặc điểm phân phối |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `elevation_mean_m` | 22,139 | 451.19 | 408.67 | 302.79 | -32.56 | 1672.33 | **+0.592** | -0.081 | Lệch phải nhẹ, hai đỉnh phản ánh vùng thấp duyên hải (0–300m) & cao nguyên Pleiku/KBang (500–900m). |
| `slope_mean_deg` | 22,139 | 7.01 | 4.70 | 6.10 | 0.00 | 32.78 | **+1.023** | +0.301 | Lệch phải rõ rệt: ~35% ô bằng phẳng (<3°), đuôi dài vùng đồi núi dốc Trường Sơn. |
| `phh2o_0_15cm_pH` | 21,664 | 5.82 | 5.80 | 0.24 | 5.20 | 6.70 | **+0.479** | +0.036 | Gần chuẩn, tập trung quanh pH 5.6–6.0 (chua nhẹ–trung tính). |
| `sand_0_15cm_pct` | 22,160 | 34.26 | 35.00 | 5.63 | 0.00 | 42.23 | **-4.992** | **+27.86** | Lệch trái cực mạnh & siêu nhọn (*Leptokurtic*) do 496 ô mặt nước/đô thị bị mã hóa `0.0%`. |
| `clay_0_15cm_pct` | 22,160 | 32.32 | 33.10 | 5.58 | 0.00 | 42.17 | **-4.269** | **+22.33** | Lệch trái mạnh & siêu nhọn do cùng nhóm 496 ô `0.0%`. |
| `soc_0_15cm_g_kg` | 22,160 | 32.58 | 30.20 | 11.78 | 0.00 | 92.63 | **+0.343** | +0.779 | Phân phối rộng phản ánh giàu mùn dưới rừng tự nhiên Tây Nguyên. |
| `mze_yield_rainfed_kgha` | 22,159 | 4342.83 | 4714.0 | 2422.90 | 0.00 | 10098.0 | **+0.202** | -0.287 | Phân tán đa đỉnh theo bậc thang giải ~9 km của GAEZ v5. |
| `peanut_yield_rainfed_kgha` | 22,159 | 1960.12 | 2140.0* | 661.88 | 0.00 | 3012.0 | **-0.512** | -0.384 | Lệch trái nhẹ, tập trung mức 1,500–2,800 kg/ha. |

![Biểu đồ phân phối Histogram và Boxplot các đặc trưng chính (22,160 ô)](figures/03_02_eda_distributions_boxplots.png)

### Phân tích Ma trận Tương quan Pearson & Phát hiện Kỹ thuật Quan trọng về `df.stat.corr()`
So sánh trực tiếp kết quả chạy `df_full.stat.corr()` trong `03_02` (trên dữ liệu Staging còn 496 `NULL` ở `pH`) với tương quan trên tập `dropna` và **Gold Feature Matrix** cho thấy một phát hiện cực kỳ giá trị cho hội đồng bảo vệ:

| Cặp biến tương quan Pearson $r$ | Kết quả trong `03_02` (`df.stat.corr` có 496 NULL ở pH) | Kết quả thực khi lọc `dropna` (21,664 ô) | Kết quả trên **Gold Matrix** (`soil_ph_clean`, 22,160 ô) | Giải thích bản chất kỹ thuật & nông học |
|---|---:|---:|---:|---|
| `elevation` vs `soil_ph` | `-0.065` | **`-0.815`** | **`-0.799`** | **Phát hiện lỗi Spark `stat.corr`:** Khi cột có `NULL`, `df.stat.corr()` trong PySpark nội bộ quy `NULL -> 0.0`. Vì 496 ô nước có `pH=0.0` và `clay=0.0`, tương quan thực bị bóp méo. Thực tế **cao độ càng lớn, mưa nhiều rửa trôi kiềm càng mạnh -> đất đỏ bazan cao nguyên càng chua hơn** (`r = -0.799`). |
| `soil_ph` vs `soil_clay` | `+0.857` | **`+0.104`** | **`+0.061`** | Giá trị `+0.857` trong `03_02` là **tương quan giả (spurious correlation)** do cả `pH` và `clay` cùng bằng `0.0` tại 496 ô mặt nước/đô thị; khi bỏ NULL hoặc điền pH sạch, quan hệ thực chỉ còn `+0.061..+0.104`. |
| `elevation` vs `maize_yield` | `-0.413` | `-0.415` | **`-0.415`** | Khớp nhất quán (Tây Gia Lai `-0.586`, Đông Gia Lai `-0.355`): vùng núi cao rét/dốc làm giảm tiềm năng GAEZ ngô. |
| `slope` vs `soil_soc` | `+0.593` | `+0.596` | **`+0.596`** | Vùng sườn dốc chủ yếu còn thảm rừng tự nhiên nên hàm lượng hữu cơ SOC cao hơn đất canh tác lâu năm vùng bằng. |
| `maize_yield` vs `peanut_yield` | `+0.821` | `+0.821` | **`+0.821`** | Tương quan thuận rất chặt: các khu vực địa hình bằng, nhiệt ẩm thuận lợi đều cho tiềm năng sinh khối cao ở cả 2 cây (nhưng RF và DSS phải tách biệt để tối ưu cơ cấu từng cây). |

![Ma trận tương quan Pearson Gold Feature Matrix](figures/03_02_pearson_correlation_heatmap.png)
![Biểu đồ phân tán năng suất tiềm năng theo địa hình và lượng mưa Đông - Tây Gia Lai](figures/03_04_scatter_yield_vs_terrain.png)

**Ý nghĩa hỗ trợ lựa chọn đặc trưng từ EDA & Biểu đồ:**
1. Phân phối bậc thang và rời rạc trên đồ thị Scatter (`03_04_scatter_yield_vs_terrain.png`, nhất là ở 13 mức `precip` và bậc thang độ phân giải ~9 km của GAEZ) giải thích lý do **mô hình tuyến tính (`LinearRegression`) đạt R² thấp** và cần mô hình phi tuyến dạng cây (**`RandomForestRegressor`**).
2. Độ lệch mạnh của `slope_deg` (+1.023) và chênh lệch thang đo giữa `elevation` (`-32..1672 m`) vs `soil_ph` (`5.2..6.56`) buộc phải áp dụng `StandardScaler` trước **K-Means** (`04_01`), trong khi cây quyết định Random Forest bất biến với phép co giãn đơn điệu.
3. Khác biệt sâu sắc giữa Tây Gia Lai (`r(elev, maize) = -0.586`) và Đông Gia Lai (`-0.355`) khẳng định cần giữ `elevation_m`, `climate_precip_annual_mm` và dùng **Spatial Block Split** theo huyện để kiểm chứng tổng quát hóa vùng.

---

## 4.7. Chuẩn hóa Đặc trưng (`03_03` & `04_01`/`04_04`)

- **Công thức (*Bài 6, trang 26–36; Bài 7, trang 11–13*):**
  - **Min-Max Normalization:** $x_{\text{norm}} = \frac{x - x_{\min}}{x_{\max} - x_{\min}} \in [0, 1]$ (`MinMaxScaler`).
  - **Z-Score Standardization:** $z = \frac{x - \mu}{\sigma}$ (`StandardScaler(withMean=True, withStd=True)`).
- **Kết quả thực tế từ `03_03` (`features_normalized_1km.parquet`, 22,160 ô):**

| Thuộc tính | Min ($x_{\min}$) | Max ($x_{\max}$) | Mean ($\mu$) | StdDev ($\sigma$) | Kết quả sau chuẩn hóa Z-Score (đo thực tế) |
|---|---:|---:|---:|---:|---|
| `elevation_mean_m` | -32.56 | 1672.33 | 451.19 | 302.65 | `mean = -1.44e-7`, `stddev = 1.0000`, `[ -1.5984, +4.0348 ]` |
| `slope_mean_deg` | 0.00 | 32.78 | 7.01 | 6.10 | `mean = +2.62e-7`, `stddev = 1.0000`, `[ -1.1500, +4.2272 ]` |
| `phh2o_0_15cm_pH` | 5.20 | 6.70 | 5.82 | 0.24 | `mean = +4.14e-6`, `stddev = 1.0000`, `[ -2.5719, +3.6511 ]` |
| `sand_0_15cm_pct` | 0.00 | 42.23 | 34.26 | 5.63 | Đưa về $\mu \approx 0, \sigma = 1$ trong `StandardScaler` |
| `clay_0_15cm_pct` | 0.00 | 42.17 | 32.32 | 5.58 | Đưa về $\mu \approx 0, \sigma = 1$ trong `StandardScaler` |
| `soc_0_15cm_g_kg` | 0.00 | 92.63 | 32.58 | 11.78 | Đưa về $\mu \approx 0, \sigma = 1$ trong `StandardScaler` |

- **Mô hình cần vs không cần chuẩn hóa:** K-Means (dùng khoảng cách Euclid) và Linear Regression có điều chuẩn ElasticNet **bắt buộc chuẩn hóa** để biến có biên độ lớn (`elevation` hay `precip` hàng nghìn) không lấn át `pH` hay `slope`. Random Forest bất biến với thang đo đơn điệu nên giữ nguyên bản chất phân chia ngưỡng.
- **Kiểm soát rò rỉ dữ liệu (Data Leakage):**
  - Trong `03_03`, chuẩn hóa được trình diễn mô tả trên toàn bộ 22,160 ô (phục vụ kiểm định thống kê & học phần).
  - Trong huấn luyện ML có giám sát (`04_04` và `06_02`), sau đợt kiểm định sửa lỗi này, **`scaler.fit(train_raw)` chỉ được gọi trên tập Train**, sau đó mới `transform(test_raw)`, đảm bảo Test không rò rỉ mean/std vào quá trình chuẩn hóa.

---

## 4.8. Tích hợp Dữ liệu Đa nguồn Thành Ma trận Đặc trưng 1 km (`03_04`)

- **Phương pháp tạo lưới & ánh xạ khí hậu:**
  - Lưới 22,160 ô 1 km (`EPSG:32649`) được liên kết với 13 trạm NASA MERRA-2 qua bảng `grid_climate_assignment_staging.parquet` (nạp sẵn từ tầng Staging và đồng bộ qua HDFS ở `02_02`), chọn trạm gần nhất theo khoảng cách không gian (Haversine/geodesic trên cầu Trái Đất).
  - **Thống kê khoảng cách thực tế đến trạm khí tượng gần nhất (`climate_source_distance_km`):** Min = **`0.32 km`**, $Q_1$ = **`16.86 km`**, Median = **`23.88 km`**, Mean = **`23.14 km`**, $Q_3$ = **`29.71 km`**, P95 = **`36.75 km`**, Max = **`43.59 km`**.
- **Chuỗi phép Join SparkSQL (`03_04`):** Hợp nhất 6 Temporary Views (`v_grid`, `v_terrain`, `v_soil`, `v_climate`, `v_gaez`, `v_infra`) bằng **Inner Join** trên khóa chính `grid_id`.
- **Số bản ghi trước & sau mỗi phép join:** Tất cả 6 bảng đầu vào đều có đúng **22,160 bản ghi duy nhất theo `grid_id`** (`df_climate_raw` 3,276 dòng đã được tổng hợp chuẩn 21 năm thành 13 trạm rồi join thành 22,160 ô). Tổng sau toàn bộ phép join: **22,160 ô lưới × 47 cột**, `assert` không rớt hàng và không nhân bản hàng (`22,160 == 22,160`).
- **Từ điển dữ liệu đầy đủ 47 cột:** Toàn bộ tên trường, kiểu dữ liệu, đơn vị đo, nguồn gốc, ý nghĩa nông học và vai trò mô hình được xuất đầy đủ tại [data_dictionary.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/data_dictionary.csv).

---

## So sánh Kết quả Hiện tại với Báo cáo Trước (`03_data_preparation_report.md`)

1. **Giải oan sai lệch pH:** Báo cáo cũ ghi `621` ô pH ngoại lai và bị Winsorize pH thấp; thực tế kiểm chứng là **`0` ô pH `< 5.0`**, min raw pH = `5.20`, chỉ có **77 ô pH cao (> 6.555)** ở Bình Định bị Winsorize.
2. **Sửa công thức quy đổi mưa NASA POWER:** Từ nhân ước lượng `30.4`/`365.25` sang nhân theo số ngày thực từng tháng (kể cả năm nhuận) trên 21 năm (2005–2025).
3. **Phát hiện bẫy `NULL -> 0.0` trong PySpark `stat.corr()`:** Giải thích minh bạch nguyên nhân khác biệt `r(pH, Clay) = +0.857` (trong output thô `03_02`) so với tương quan thực trên Gold Matrix (`+0.061`) và `r(pH, Elev) = -0.799`.
4. **Hạn chế còn tồn tại cần lưu ý:** Imputation fallback trong `03_04` dùng giá trị đại diện cố định (`450.0 m`, `7.0°`, `5.8 pH`) thay vì nối động trung vị từng huyện; 496 ô mặt nước/đô thị có `sand=0, clay=0` trong bảng SoilGrids tạo độ lệch cực mạnh cho thành phần cơ giới.
