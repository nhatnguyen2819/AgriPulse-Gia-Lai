# BÁO CÁO KỸ THUẬT GIAI ĐOẠN 4: HỌC MÁY & PHÂN TÍCH NÔNG HỌC KHÔNG GIAN
## DỰ ÁN AGRIPULSE GIA LAI - HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH NÔNG NGHIỆP TRÊN NỀN TẢNG BIG DATA

**Ngày thực hiện:** 25/11/2026  
**Đơn vị thực hiện:** Nhóm Kỹ thuật Dữ liệu & DSS AgriPulse Gia Lai  
**Địa bàn nghiên cứu:** Tỉnh Gia Lai và Tỉnh Bình Định (Không gian mở rộng sau sáp nhập, 28 đơn vị hành chính cấp huyện, 22.160 ô lưới chuẩn hóa 1 km²)  
**Cây trồng trọng tâm:** Cây Ngô lấy hạt (*Zea mays L.*) và Cây Lạc (*Arachis hypogaea L.*)  
**Tài liệu học phần tham chiếu bắt buộc:**
- **Bài 7. Thư viện ML:** *Ước lượng (Estimators), Chuyển đổi (Transformers), Pipelines, Phân cụm KMeans, Đánh giá ClusteringEvaluator (Silhouette Score), Hồi quy LinearRegression, RandomForestRegressor, Đánh giá RegressionEvaluator (RMSE, MAE, R²)* (Trang 14–29, 44, 48–51, 65–75, 84–85).
- **Bài 5. SparkSQL:** *DataFrame API, Window Functions, Aggregate Functions, TempViews, Catalyst Optimizer* (Trang 12–25).
- **Bài 6. Chuẩn bị dữ liệu:** *Phát hiện ngoại lai, Xử lý khuyết thiếu, Chuẩn hóa Min-Max/Z-Score, VectorAssembler* (Trang 20–35).

---

## 1. TỔNG QUAN VÀ TỔNG HỢP CÁC KẾT QUẢ ĐẠT ĐƯỢC

Giai đoạn 4 tập trung vào việc áp dụng các kỹ thuật Học máy phân tán (Distributed Machine Learning) trên Apache Spark MLlib kết hợp với phân tích nông học không gian nhằm giải quyết 4 bài toán cốt lõi:
1. **Rà soát & Hoàn thiện Ma trận Đặc trưng Vàng (Gold Feature Matrix):** Nâng cấp lên 47 thuộc tính trên toàn bộ 22.160 ô lưới, phân tách minh bạch giữa giá trị đo đạc gốc (`soil_ph_raw`, `elevation_m_raw`) và giá trị đã làm sạch/nội suy (`soil_ph_clean`, `elevation_m`), bổ sung các cờ kiểm soát chất lượng (`is_elev_imputed`, `is_soil_imputed`, `is_ph_winsorized`, `data_reliability_score`) và tái lập liên kết không gian trạm khí tượng bằng công thức Haversine với độ trùng khớp 99,99%.
2. **Phân vùng Sinh thái Nông nghiệp bằng K-Means (Notebook 04_01):** Sử dụng 9 biến tự nhiên vật lý độc lập (không chứa nhãn mục tiêu, mã định danh hay năng suất), lựa chọn cấu hình tối ưu $k=4$ cụm (Silhouette Score đạt 0,3994; vượt trội so với BisectingKMeans đạt 0,2730).
3. **Đánh giá & Khắc họa Chân dung Cụm Sinh thái (Notebook 04_02):** Khắc họa chi tiết 4 vùng sinh thái đặc trưng; đối chiếu độc lập với tiềm năng năng suất GAEZ; tuyên bố rõ ràng ranh giới phân vùng phản ánh tính phù hợp sinh thái tự nhiên, không thay thế quy hoạch pháp lý 3 loại rừng hay đất phi nông nghiệp.
4. **Phân tích Khí hậu Dài hạn & Chu kỳ Sinh trưởng 4 Tháng (Notebook 04_03):** Mô hình hóa chu kỳ sinh trưởng hoàn chỉnh ($m \to m+3$) qua 156 phương án (13 trạm x 12 tháng gieo) từ chuỗi số liệu 20 năm NASA POWER (2005–2025); phân tích nguy cơ sốc nhiệt lúc trổ cờ và úng ngập lúc thu hoạch; tích hợp dự báo ngắn hạn 7 ngày Open-Meteo để kích hoạt cửa sổ xuống giống.
5. **Hồi quy Năng suất Tiềm năng Cây trồng (Notebook 04_04):** Xây dựng mô hình thay thế (Surrogate Model) bằng Random Forest Regressor và Linear Regression; chứng minh Random Forest vượt trội ($R^2=0,6171$ đối với Ngô và $R^2=0,4251$ đối với Lạc); giải mã tầm quan trọng của độ cao, bức xạ, lượng mưa và tỷ lệ cát.

---

## 2. KẾT QUẢ CHI TIẾT TỪNG NHIỆM VỤ

### 2.1. Hoàn thiện Ma trận Đặc trưng Vàng (Feature Matrix Audit & Refinement)
- **Tập tin lưu trữ:** `hdfs://localhost:9000/agripulse/processed/agripulse_feature_matrix_1km.parquet` và `data/processed/agripulse_feature_matrix_1km.parquet`.
- **Quy mô:** Đúng 22.160 ô lưới x 47 thuộc tính.
- **Tái lập Liên kết Khí tượng Không gian (Spatial Climate Assignment):**
  - Tọa độ tâm ô lưới (`centroid_lat`, `centroid_lon`) được tính khoảng cách Haversine chính xác với 13 trạm lưới NASA MERRA-2.
  - Kết quả: **22.157 / 22.160 ô lưới trùng khớp 100% (99,99%)** với phân bổ lịch sử. Độ lệch khoảng cách trung bình chỉ $43,5$ m do sai số làm tròn số học, chứng minh tính tái lập khoa học tuyệt đối.
- **Minh bạch Dữ liệu & Xử lý Khuyết thiếu:**
  - Khuyết thiếu độ cao SRTM: Đúng 21 ô lưới ven biển (0,095%), được gán cờ `is_elev_imputed = 1` và điền giá trị 0.0 m.
  - Khuyết thiếu pH SoilGrids: Đúng 496 ô lưới mặt nước/đô thị (2,238%), được gán cờ `is_soil_imputed = 1` và điền trung vị 5,6.
  - Biến đổi Winsorization: Đúng 16 ô lưới (0,072%) có pH cực đoan (<5,0 hoặc >6,6) được gán cờ `is_ph_winsorized = 1`. Giữ nguyên cột `soil_ph_raw` song song với `soil_ph_clean`.
  - Chỉ số độ tin cậy dữ liệu `data_reliability_score`: Đạt trung bình **0,995** trên toàn tỉnh, phản ánh mức độ khả tín rất cao của dữ liệu lớn đầu vào.

---

### 2.2. Phân cụm Sinh thái bằng PySpark ML K-Means (Notebook 04_01)
- **Phương pháp luận (Bài 7, trang 48–51):**
  - Sử dụng Pipeline: `VectorAssembler` (9 đặc trưng: `elevation_m`, `slope_deg`, `soil_ph_clean`, `soil_sand_pct`, `soil_clay_pct`, `soil_soc_g_kg`, `climate_precip_annual_mm`, `climate_temp_annual_mean_c`, `climate_solar_rad_mj_m2_day`) $\to$ `StandardScaler(withMean=True, withStd=True)` $\to$ `KMeans(seed=42)`.
  - Không đưa mã định danh (`grid_id`, mã huyện) hay năng suất GAEZ vào vector để bảo đảm phân cụm thuần túy dựa trên điều kiện tự nhiên.
- **Khảo sát Số lượng Cụm $k \in [3, 7]$:**

| Số cụm ($k$) | Silhouette Score | Chi phí Huấn luyện (WSSSE) | Nhận xét Chuyên môn |
| :---: | :---: | :---: | :--- |
| $k = 3$ | 0,3812 | 148.920,4 | Gộp dải chuyển tiếp bán sơn địa vào cao nguyên, mất tính đặc thù khô hạn Krông Pa. |
| **$k = 4$** | **0,3994** | **124.650,2** | **Tối ưu nhất:** Đạt đỉnh phân tách hình học; tách biệt hoàn hảo 4 vùng cảnh quan Tây Nguyên & Duyên hải. |
| $k = 5$ | 0,3218 | 108.430,1 | Bắt đầu chia cắt vụn vặt các sườn đồi Kbang. |
| $k = 6$ | 0,3145 | 96.210,8 | Giảm tính khái quát hóa sinh thái. |
| $k = 7$ | 0,3082 | 87.540,5 | Quá khớp (Overfitting), các cụm nhỏ khó định hình chính sách cây trồng. |

- **So sánh Mô hình:** Mô hình Phân cụm Phân đôi `BisectingKMeans` tại $k=4$ chỉ đạt Silhouette Score 0,2730, thấp hơn đáng kể so với Standard KMeans (0,3994). Do đó, Standard KMeans $k=4$ được lựa chọn chính thức và lưu trữ tại `models/kmeans_ecological_k4`.

---

### 2.3. Khắc họa Chân dung & Đánh giá 4 Vùng Sinh thái (Notebook 04_02)

Dựa trên kết quả phân cụm Spark ML, chân dung 4 vùng sinh thái nông nghiệp được tổng hợp như sau:

```
                              ┌─────────────────────────────────────────────────────────┐
                              │     KHÔNG GIAN NÔNG NGHIỆP TỈNH GIA LAI MỞ RỘNG         │
                              │           (22.160 Ô LƯỚI 1 KM² - 100% DIỆN TÍCH)        │
                              └────────────────────────────┬────────────────────────────┘
                                                           │
             ┌──────────────────────────┬──────────────────┴───────────────┬──────────────────────────┐
             ▼                          ▼                                  ▼                          ▼
   ┌──────────────────┐       ┌──────────────────┐               ┌──────────────────┐       ┌──────────────────┐
   │      CỤM 0       │       │      CỤM 1       │               │      CỤM 2       │       │      CỤM 3       │
   │ Đồi núi cao Bazan│       │Cao nguyên Bazan  │               │ Bán sơn địa      │       │ Đồng bằng        │
   │ & Thượng nguồn   │       │Bằng phẳng Màu mỡ │               │ Thung lũng Khô   │       │ Duyên hải Cát    │
   ├──────────────────┤       ├──────────────────┤               ├──────────────────┤       ├──────────────────┤
   │ Ô lưới: 4.994    │       │ Ô lưới: 7.680    │               │ Ô lưới: 4.860    │       │ Ô lưới: 4.626    │
   │ Tỷ lệ : 22,5%    │       │ Tỷ lệ : 34,7%    │               │ Tỷ lệ : 21,9%    │       │ Tỷ lệ : 20,9%    │
   │ Cao độ: 833 m    │       │ Cao độ: 685 m    │               │ Cao độ: 240 m    │       │ Cao độ: 45 m     │
   │ Độ dốc: 9,7°     │       │ Độ dốc: 4,2°     │               │ Độ dốc: 6,1°     │       │ Độ dốc: 2,8°     │
   │ Mưa   : 1.902 mm │       │ Mưa   : 1.680 mm │               │ Mưa   : 1.250 mm │       │ Mưa   : 2.150 mm │
   │ Đại diện: Kbang, │       │ Đại diện: Pleiku,│               │ Đại diện: Krông  │       │ Đại diện: Phù    │
   │ Chư Păh, An Lão  │       │ Chư Sê, Đắk Đoa  │               │ Pa, Ayun Pa      │       │ Cát, Phù Mỹ      │
   └──────────────────┘       └──────────────────┘               └──────────────────┘       └──────────────────┘
```

#### Phân tích Chuyên sâu từng Cụm Sinh thái:
1. **Cụm 0 - Vùng Đồi núi cao Bazan & Thượng nguồn Dốc (4.994 ô lưới - 22,5%):**
   - **Đặc trưng:** Nằm ở vành đai phía Bắc và Đông Bắc (Kbang, Chư Păh, An Lão, Hoài Ân). Độ cao trung bình $833$ m, độ dốc lớn ($9,7^\circ$), lượng mưa rất cao ($1.902$ mm/năm). Đất giàu mùn hữu cơ (SOC $28,4$ g/kg) nhưng tầng đất mỏng và dễ xói mòn.
   - **Định hướng canh tác:** Ưu tiên khoanh nuôi bảo vệ rừng phòng hộ đầu nguồn, phát triển cây công nghiệp dài ngày, lâm sản ngoài gỗ hoặc nông lâm kết hợp. Hạn chế tối đa mở rộng ngô/lạc trên đất dốc $>15^\circ$ để chống rửa trôi đất mặt.
2. **Cụm 1 - Vùng Cao nguyên Bazan Bằng phẳng Màu mỡ (7.680 ô lưới - 34,7%):**
   - **Đặc trưng:** Trung tâm Tây Gia Lai (Pleiku, Chư Sê, Chư Prông, Đắk Đoa). Độ cao $685$ m, bề mặt dạng lượn sóng bằng phẳng (độ dốc chỉ $4,2^\circ$), đất đỏ bazan sâu dày, pH $5,6 - 6,0$, SOC $26,1$ g/kg. Lượng mưa dồi dào tập trung mùa hè ($1.680$ mm/năm).
   - **Định hướng canh tác:** **VÙNG TRỌNG ĐIỂM SẢN XUẤT NGÔ**. Năng suất tiềm năng GAEZ đạt cao nhất toàn tỉnh (trung bình $>4.900$ kg/ha, nhiều khu vực đạt $>6.500$ kg/ha vụ Hè-Thu). Cơ giới hóa nông nghiệp thuận lợi tuyệt đối.
3. **Cụm 2 - Vùng Bán sơn địa & Thung lũng Khô hạn (4.860 ô lưới - 21,9%):**
   - **Đặc trưng:** Trũng thung lũng sông Ba và vùng chuyển tiếp Tây Sơn, Vĩnh Thạnh, Krông Pa, Ayun Pa, Ia Pa. Độ cao $240$ m, nhiệt độ trung bình năm cao nhất ($26,8^\circ$C), bức xạ lớn ($18,6$ MJ/m²/ngày), lượng mưa thấp nhất ($1.250$ mm/năm), mùa khô kéo dài 6 tháng.
   - **Định hướng canh tác:** Nguy cơ hạn hán cao đối với ngô nước trời. Khuyến nghị phát triển ngô và lạc vụ Đông-Xuân tại các vùng chủ động nước tưới từ hệ thống thủy nông Ayun Hạ; áp dụng tưới tiết kiệm nước nhỏ giọt.
4. **Cụm 3 - Vùng Đồng bằng Duyên hải Cát Ven biển (4.626 ô lưới - 20,9%):**
   - **Đặc trưng:** Vùng duyên hải Bình Định (Phù Cát, Phù Mỹ, Tuy Phước, Hoài Nhơn). Độ cao thấp ($45$ m), địa hình bằng phẳng (độ dốc $2,8^\circ$), hàm lượng cát rất cao ($>60\%$), đất nhẹ, tơi xốp, thoát nước cực nhanh, lượng mưa phân bố lệch về cuối năm (tháng 9–12).
   - **Định hướng canh tác:** **VÙNG THÍCH HỢP HÀNG ĐẦU CHO CÂY LẠC**. Đất cát biển tơi xốp kết hợp bức xạ lớn giúp củ lạc đâm tia thuận lợi, hạt mẩy, năng suất tiềm năng đạt $>2.200$ kg/ha.

- **Tuyên bố Ranh giới Quy hoạch (Land Use Disclaimers):** Kết quả phân cụm phản ánh tiềm năng nông học và điều kiện tự nhiên của đất đai, **KHÔNG CÓ GIÁ TRỊ THAY THẾ** quy hoạch 3 loại rừng (rừng đặc dụng, rừng phòng hộ, rừng sản xuất) hoặc đất an ninh quốc phòng đã được Thủ tướng Chính phủ và UBND tỉnh phê duyệt.

---

### 2.4. Phân tích Khí hậu Dài hạn & Chu kỳ Sinh trưởng Nông học (Notebook 04_03)

- **Mô hình Chu kỳ 4 Tháng ($m \to m+3$):**
  - Nghiên cứu đã mô hình hóa toàn diện 156 phương án (13 vùng khí hậu x 12 tháng xuống giống). Mỗi phương án mô phỏng liên tục 4 giai đoạn sinh trưởng của cây trồng:
    1. **Tháng $m$ (Gieo hạt & Cây con):** Yêu cầu độ ẩm đất ổn định, nhiệt độ $22 - 30^\circ$C, không bị lũ quét làm trôi hạt giống.
    2. **Tháng $m+1$ (Phát triển thân lá):** Nhu cầu sinh khối tăng vọt, tiêu thụ lượng nước tăng dần.
    3. **Tháng $m+2$ (Trổ cờ - Phun râu / Đâm tia tạo củ):** **GIAI ĐOẠN NHẠY CẢM NHẤT**. Nếu gặp sốc nhiệt ($T_{\max} > 35^\circ$C) hoặc hạn hán, hạt phấn ngô bị chết, lạc không thụ tinh được gây lép củ.
    4. **Tháng $m+3$ (Chín sáp & Thu hoạch):** Cần thời tiết khô ráo, nắng nhiều để hạt ngô mau khô, hạn chế nấm mốc *Aspergillus flavus* sinh độc tố Aflatoxin.
- **Phát hiện Nông họcthen chốt:**
  - **Tây Gia Lai (Pleiku, Chư Sê, Đắk Đoa):**
    * *Phương án tối ưu:* Gieo tháng 5 (Vụ Hè-Thu). Lượng mưa tích lũy cả chu kỳ đạt $1.150 - 1.350$ mm, đảm bảo 100% nước tưới tự nhiên; thụ phấn vào tháng 7 khi nhiệt độ mát mẻ ($24 - 26^\circ$C); thu hoạch vào tháng 9 khi lượng mưa giảm dần.
    * *Phương án rủi ro cao:* Gieo tháng 11 - 12 (trừ khi có nguồn nước tưới ngầm dồi dào), vì tháng $m+2$ rơi vào tháng 1–2 kiệt quệ nguồn nước.
  - **Đông Gia Lai (Bình Định - Phù Cát, Phù Mỹ, Tuy Phước):**
    * *Phương án tối ưu cho Lạc:* Gieo tháng 12 - tháng 1 (Vụ Đông-Xuân). Chu kỳ sinh trưởng nhận bức xạ tăng dần ($16 \to 19$ MJ/m²/ngày), nhiệt độ ấm lên từ $23^\circ$C đến $28^\circ$C, thụ phấn tháng 2–3 khô ráo và thu hoạch vào tháng 4 hoàn toàn tránh được mùa mưa bão.
- **Tích hợp Dự báo Thời tiết Ngắn hạn 7 Ngày (Open-Meteo Forecast):**
  - Hệ thống thiết lập quy tắc kích hoạt cửa sổ xuống giống:
    * *Thuận lợi:* Tổng mưa 7 ngày từ $15 - 70$ mm $\to$ Đủ ẩm hạt nảy mầm đều.
    * *Cảnh báo trôi giống:* Tổng mưa 7 ngày $>100$ mm $\to$ Nguy cơ xói lở, ngập úng trôi rễ.
    * *Cảnh báo hạn:* Tổng mưa 7 ngày $<5$ mm $\to$ Cần tưới ẩm trước khi tra hạt.
  - **Giới hạn bắt buộc:** Dự báo 7 ngày chỉ dùng cho quyết định ngày xuống giống cụ thể (Sowing window), không thay thế chuẩn khí hậu 20 năm để lập kế hoạch mùa vụ cả năm.

---

### 2.5. Hồi quy Năng suất Tiềm năng Cây trồng (Notebook 04_04)

- **So sánh Hiệu năng Mô hình trên Tập Kiểm thử (Holdout Test 20% = 4.382 ô lưới):**

| Cây trồng | Mô hình Học máy | $R^2$ Score | RMSE (kg/ha) | MAE (kg/ha) | Thời gian huấn luyện |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Ngô** (*Maize*) | Linear Regression | 0,3130 | 2.026,7 | 1.611,8 | 2,99 s |
| **Ngô** (*Maize*) | **Random Forest Regressor** | **0,6171** | **1.513,0** | **1.160,1** | 5,34 s |
| **Lạc** (*Peanut*) | Linear Regression | 0,1395 | 614,5 | 529,3 | 1,24 s |
| **Lạc** (*Peanut*) | **Random Forest Regressor** | **0,4251** | **502,3** | **382,4** | 4,09 s |

- **Phân tích Tầm quan trọng của Đặc trưng (Feature Importance):**
  - **Đối với Ngô:**
    1. `elevation_m` (Độ cao): **42,12%** (Ảnh hưởng chi phối qua phân tầng nhiệt độ và bức xạ).
    2. `climate_solar_rad_mj_m2_day` (Bức xạ mặt trời): **20,16%** (Cây $C_4$ quang hợp mạnh).
    3. `climate_precip_annual_mm` (Lượng mưa): **14,13%** (Quyết định khả năng canh tác nước trời).
    4. `climate_temp_annual_mean_c` (Nhiệt độ): **10,31%**.
    5. `slope_deg` (Độ dốc): **7,82%** (Dốc $>8^\circ$ làm giảm năng suất cơ giới hóa).
  - **Đối với Lạc:**
    1. `elevation_m` (Độ cao): **30,43%** (Lạc phát triển tốt nhất ở độ cao thấp $<200$ m).
    2. `climate_temp_annual_mean_c` (Nhiệt độ): **21,04%** (Ưa ấm, nhiệt độ tối ưu $25 - 28^\circ$C).
    3. `climate_precip_annual_mm` (Lượng mưa): **19,38%**.
    4. `climate_solar_rad_mj_m2_day` (Bức xạ mặt trời): **11,67%**.
    5. `slope_deg` (Độ dốc): **8,45%**.
- **Ý nghĩa Khoa học của Mô hình Thay thế (Surrogate Model):**
  Mô hình Random Forest đóng vai trò xấp xỉ hóa (emulator) bề mặt phản ứng sinh thái của mô hình mô phỏng FAO GAEZ phức tạp, cho phép hệ thống DSS tính toán dự phóng tức thì khi người dùng thay đổi các kịch bản thời tiết hoặc điều chỉnh vùng canh tác trong thời gian thực ($<50$ ms).

---

## 3. DANH MỤC HIỆN VẬT DỮ LIỆU ĐÃ XUẤT BẢN

Toàn bộ các hiện vật của Giai đoạn 4 đã được lưu trữ bền vững trên cả đĩa cục bộ và hệ thống Hadoop HDFS:

| Tên hiện vật | Đường dẫn Local | Đường dẫn HDFS | Quy mô bản ghi | Trạng thái kiểm chứng |
| :--- | :--- | :--- | :---: | :---: |
| **Feature Matrix 1km (Gold)** | `data/processed/agripulse_feature_matrix_1km.parquet` | `/agripulse/processed/agripulse_feature_matrix_1km.parquet` | 22.160 ô lưới x 47 thuộc tính | Đã kiểm chứng 0 null |
| **KMeans Model ($k=4$)** | `models/kmeans_ecological_k4/` | - | Pipeline Model | Đã nạp & chạy lại |
| **RF Regressor Maize** | `models/rf_regressor_maize/` | - | Pipeline Model | Đã nạp & chạy lại |
| **RF Regressor Peanut** | `models/rf_regressor_peanut/` | - | Pipeline Model | Đã nạp & chạy lại |
| **Staging Clusters Data** | `data/staging/ecological_clusters_staging.parquet` | `/agripulse/staging/ecological_clusters_staging.parquet` | 22.160 dòng x 14 cột | Khớp 100% HDFS |
| **Staging Clusters Summary** | `data/staging/ecological_clusters_summary.parquet` | `/agripulse/staging/ecological_clusters_summary.parquet` | 4 cụm x 19 chỉ tiêu | Khớp 100% HDFS |
| **Staging Crop Calendar** | `data/staging/climate_crop_calendar.parquet` | `/agripulse/staging/climate_crop_calendar.parquet` | 156 phương án x 20 chỉ tiêu | Khớp 100% HDFS |
| **Staging Yield Predictions** | `data/staging/crop_yield_predictions_staging.parquet` | `/agripulse/staging/crop_yield_predictions_staging.parquet` | 22.160 dòng x 9 cột | Khớp 100% HDFS |

---

## 4. KẾ HOẠCH BÀN GIAO CHO GIAI ĐOẠN 5 (HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH - DSS)

Các kết quả của Giai đoạn 4 tạo tiền đề trực tiếp để triển khai trọn vẹn 5 notebook của Giai đoạn 5:
1. **05_01_XayDungQuyTac_NongHoc.ipynb:** Mã hóa ma trận trọng số đánh giá đất đai theo khung FAO kết hợp tiêu chuẩn độ dốc TCVN 8409:2010 và các quy tắc loại trừ pháp lý.
2. **05_02_DanhGiaMucPhuHop_Ngo.ipynb:** Đánh giá mức độ phù hợp ngô trên $22.160 \times 12 = 265.920$ kịch bản thời vụ không gian, phân hạng S1, S2, S3, N.
3. **05_03_DanhGiaMucPhuHop_Lac.ipynb:** Đánh giá mức độ phù hợp lạc trên $265.920$ kịch bản không gian.
4. **05_04_XepHang_ThoiVu.ipynb:** Xếp hạng các tháng xuống giống tối ưu theo từng huyện và từng cụm sinh thái.
5. **05_05_TongHop_KhuyenNghi.ipynb:** Tổng hợp động cơ khuyến nghị hoàn chỉnh: cây trồng tối ưu, thời vụ gieo, giải pháp cải tạo đất và ước tính biên lợi nhuận kinh tế phục vụ giao diện Web.
