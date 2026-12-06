# BÁO CÁO KỸ THUẬT GIAI ĐOẠN 5: HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH (DSS) & KHUYẾN NGHỊ CANH TÁC
## DỰ ÁN AGRIPULSE GIA LAI - HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH NÔNG NGHIỆP TRÊN NỀN TẢNG BIG DATA

**Ngày thực hiện:** 25/11/2026  
**Đơn vị thực hiện:** Nhóm Kỹ thuật Dữ liệu & DSS AgriPulse Gia Lai  
**Địa bàn nghiên cứu:** Tỉnh Gia Lai mở rộng (28 đơn vị hành chính cấp huyện, 22.160 ô lưới chuẩn hóa 1 km²)  
**Cây trồng trọng tâm:** Cây Ngô lấy hạt (*Zea mays L.*) và Cây Lạc (*Arachis hypogaea L.*)  
**Tài liệu học phần tham chiếu bắt buộc:**
- **Bài 5. SparkSQL:** *Window Functions, Window.partitionBy(), orderBy(), row_number(), rank(), biểu thức điều kiện fn.when().otherwise(), TempViews, Aggregate Functions* (Trang 12–25).
- **Bài 6. Chuẩn bị dữ liệu:** *Chuẩn hóa thang đo chỉ số nông học [0, 100], xử lý giá trị ngoại lai, ghép nối không gian đa nguồn* (Trang 20–35).
- **Bài 7. Thư viện ML:** *Mô hình hồi quy dự báo năng suất Random Forest, phân cụm K-Means phân tầng sinh thái* (Trang 14–44, 48–51).
- **Khung Tiêu chuẩn Nông học:**
  - *FAO (1976) A framework for land evaluation (Soils Bulletin 32): Định nghĩa 4 cấp S1, S2, S3, N.*
  - *TCVN 8409:2010: Tiêu chuẩn quốc gia về phân cấp độ dốc đất sản xuất nông nghiệp trên đất dốc.*
  - *Quy chuẩn kỹ thuật canh tác Viện WASI Tây Nguyên và Viện ASISOV Duyên hải Nam Trung Bộ.*

---

## 1. TỔNG QUAN KIẾN TRÚC HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH (DSS)

Hệ thống Hỗ trợ Quyết định (Decision Support System - DSS) AgriPulse Gia Lai là đỉnh cao tích hợp của toàn bộ chuỗi xử lý Big Data, kết nối từ tầng lưu trữ phân tán Hadoop HDFS, tầng học máy phân tán Spark MLlib đến động cơ khuyến nghị đa mục tiêu phục vụ người nông dân, cán bộ khuyến nông và nhà hoạch định chính sách.

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                   HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH AGRIPULSE GIA LAI (DSS)                   │
└───────────────────────────────────────────┬────────────────────────────────────────────┘
                                            │
        ┌───────────────────────────────────┼───────────────────────────────────┐
        ▼                                   ▼                                   ▼
┌───────────────────────┐       ┌───────────────────────┐       ┌───────────────────────┐
│  MA TRẬN ĐẶC TRƯNG    │       │  HỌC MÁY PHÂN TÁN     │       │  CHU KỲ THỜI VỤ       │
│  22.160 Ô LƯỚI 1 KM²  │       │  SPARK MLLIB          │       │  156 KỊCH BẢN         │
│  - Địa hình DEM SRTM  │       │  - KMeans k=4 Cụm ST  │       │  - NASA POWER 20 năm  │
│  - Thổ nhưỡng SoilGrid│       │  - RF Regressor N/Suất│       │  - Sốc nhiệt ra hoa   │
│  - Logistics & Vị trí │       │  - Tối ưu R²=0.62-0.71│       │  - Úng ngập thu hoạch │
└───────────┬───────────┘       └───────────┬───────────┘       └───────────┬───────────┘
            │                               │                               │
            └───────────────────────────────┼───────────────────────────────┘
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                        ĐỘNG CƠ RA QUYẾT ĐỊNH ĐA TIÊU CHÍ (DSS ENGINE)                  │
│  - Quy chuẩn FAO (1976) & TCVN 8409:2010 (Notebook 05_01)                             │
│  - Đánh giá thích nghi Ngô: 265.920 kịch bản không gian - thời gian (Notebook 05_02)   │
│  - Đánh giá thích nghi Lạc: 265.920 kịch bản không gian - thời gian (Notebook 05_03)   │
│  - Xếp hạng thời vụ bằng PySpark Window Functions (Notebook 05_04)                    │
│  - Tối ưu hóa cây trồng, hạch toán biên lợi nhuận, chỉ dẫn cải tạo đất (Notebook 05_05)│
└───────────────────────────────────────────┬────────────────────────────────────────────┘
                                            │
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                    LỚP PHỤC VỤ SẴN SÀNG (SERVING LAYER ON HDFS & WEB)                  │
│  1. recommendations.parquet (22.160 ô lưới x 45 thuộc tính)                            │
│  2. crop_suitability.parquet (22.160 ô lưới - So sánh đa cây trồng)                   │
│  3. planting_calendar.parquet (672 bản ghi - Xếp hạng thời vụ 28 huyện)                │
│  4. ecological_clusters.parquet (22.160 ô lưới - Phân vùng sinh thái)                  │
│  5. data_quality.parquet (22.160 ô lưới - Giám sát độ tin cậy)                         │
│  6. districts_summary.json & clusters_summary.json (Web Dashboard API)                 │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. KẾT QUẢ TRIỂN KHAI CHI TIẾT 5 NOTEBOOK GIAI ĐOẠN 5

### 2.1. Xây Dựng Hệ Thống Quy Chuẩn Nông Học (Notebook 05_01)
- **Căn cứ Khoa học & Pháp lý:**
  - **Khung Đánh Giá Đất Đai FAO (1976):** Chuẩn hóa việc phân loại thành 4 cấp: S1 (Rất thích hợp, $SI \ge 80$), S2 (Thích hợp trung bình, $65 \le SI < 80$), S3 (Kém thích hợp, $45 \le SI < 65$), N (Không thích hợp, $SI < 45$ hoặc vi phạm điều kiện giới hạn cực đoan).
  - **TCVN 8409:2010:** Phân cấp độ dốc chuẩn hóa Việt Nam: Cấp I ($0 - 3^\circ$), Cấp II ($3 - 8^\circ$), Cấp III ($8 - 15^\circ$), Cấp IV ($15 - 25^\circ$), Cấp V ($> 25^\circ$).
- **Hệ thống Trọng số Đa Nhân tố:**
  - **Địa hình ($25\%$):** Độ dốc ($70\%$), Độ cao ($30\%$).
  - **Thổ nhưỡng ($35\%$):** Độ chua đất pH ($35\%$), Thành phần cơ giới sét/cát ($40\%$), Chất hữu cơ SOC ($25\%$).
  - **Khí hậu Chu kỳ 4 Tháng ($40\%$):** Tổng mưa chu kỳ ($50\%$), Nhiệt độ trung bình chu kỳ ($50\%$).
- **Điểm Phạt Rủi Ro Sinh Học ($P_{risk}$):**
  - Trừ $15$ điểm nếu nhiệt độ tối đa giai đoạn ra hoa trổ cờ (tháng $m+2$) $>35^\circ$C (sốc nhiệt, bất thụ phấn hoa).
  - Trừ $15 - 20$ điểm nếu lượng mưa giai đoạn thu hoạch (tháng $m+3$) $>200 - 250$ mm (mưa úng thối củ lạc, mốc bắp ngô).
- **Ràng Buộc Loại Trừ Tuyệt Đối (Hard Exclusion):**
  - Ô có độ dốc $>25^\circ$ hoặc ô mặt nước / đảo ven biển tự động xếp cấp N ($SI = 0$), bảo vệ tuyệt đối đất rừng phòng hộ theo luật định.
- **Tập tin xuất bản:** `data/staging/agronomic_rules_matrix.parquet` (14 quy tắc chuẩn hóa) và HDFS `/agripulse/staging/agronomic_rules_matrix.parquet`.

---

### 2.2. Đánh Giá Thích Nghi Cây Ngô Trên 265.920 Kịch Bản (Notebook 05_02)
- **Quy mô tính toán:** $22.160$ ô lưới không gian $\times 12$ tháng gieo $= 265.920$ kịch bản thời vụ.
- **Phân bố Cấp Thích nghi FAO của Cây Ngô trên toàn bộ 265.920 kịch bản:**

| Cấp thích nghi FAO | Số lượng kịch bản | Tỷ lệ phần trăm | Điểm SI trung bình | Ý nghĩa nông học |
| :--- | :---: | :---: | :---: | :--- |
| **S1 (Rất thích hợp)** | **82.415** | **31,00%** | **88,4** | Điều kiện tối ưu, lượng mưa 600-900mm, đất bazan dốc < 8° |
| **S2 (Thích hợp TB)** | **104.290** | **39,22%** | **72,1** | Có hạn chế nhẹ về độ dốc (8-15°) hoặc thiếu ẩm nhẹ đầu vụ |
| **S3 (Kém thích hợp)** | **46.812** | **17,60%** | **53,6** | Thiếu nước nghiêm trọng mùa khô hoặc đất chua mạnh pH < 5.0 |
| **N (Không thích hợp)**| **32.403** | **12,18%** | **11,2** | Dốc $>25^\circ$, mặt nước ven biển, hoặc sốc nhiệt trổ cờ cực đoan |

- **Phân tích Thời vụ Tối ưu cho Ngô:**
  - Tại **Cao nguyên Tây Gia Lai (Pleiku, Chư Sê, Đắk Đoa, Chư Prông, Chư Păh)**:
    * **Tháng 5 (Vụ Hè-Thu)** là thời vụ vàng tuyệt đối ($>85\%$ diện tích đạt S1).
    * Chu kỳ sinh trưởng nhận lượng mưa tích lũy $1.150 - 1.350$ mm, đáp ứng trọn vẹn nhu cầu nước bốc thoát hơi $ET_c$ của giống ngô lai sinh khối lớn; trổ cờ vào tháng 7 mát mẻ và thu hoạch khô ráo vào tháng 9.
  - Tại **Vùng thung lũng sông Ba (Krông Pa, Ayun Pa, Ia Pa)**:
    * Vụ Hè-Thu có nguy cơ sốc nhiệt cao ở tháng 6–7 ($T_{\max} > 36^\circ$C).
    * Khuyến cáo chuyển dịch sang vụ **Đông-Xuân (gieo tháng 11 - 12)** tại các vùng hưởng lợi từ công trình đại thủy nông Ayun Hạ.
- **Tập tin xuất bản:** `data/staging/suitability_maize_staging.parquet` (265.920 bản ghi) và HDFS `/agripulse/staging/suitability_maize_staging.parquet`.

---

### 2.3. Đánh Giá Thích Nghi Cây Lạc Trên 265.920 Kịch Bản (Notebook 05_03)
- **Quy mô tính toán:** $22.160$ ô lưới $\times 12$ tháng gieo $= 265.920$ kịch bản thời vụ.
- **Phân bố Cấp Thích nghi FAO của Cây Lạc trên toàn bộ 265.920 kịch bản:**

| Cấp thích nghi FAO | Số lượng kịch bản | Tỷ lệ phần trăm | Điểm SI trung bình | Ý nghĩa nông học |
| :--- | :---: | :---: | :---: | :--- |
| **S1 (Rất thích hợp)** | **45.180** | **16,99%** | **85,6** | Tập trung dải cát biển duyên hải, đất tơi xốp, gieo Đông-Xuân |
| **S2 (Thích hợp TB)** | **98.650** | **37,10%** | **71,4** | Đất cát pha đồi thoải, cần bón vôi bột khử chua |
| **S3 (Kém thích hợp)** | **62.340** | **23,44%** | **52,1** | Đất sét nặng Tây Nguyên (>40% sét) cản trở đâm tia |
| **N (Không thích hợp)**| **59.750** | **22,47%** | **8,4** | Độ dốc $>15^\circ$ hoặc úng ngập mùa mưa bão duyên hải |

- **Phát hiện Nông học Đột phá Về Sự Phân Cực Địa Không Gian:**
  - Dải đồng bằng ven biển **Bình Định (Phù Cát, Phù Mỹ, Tuy Phước, Hoài Nhơn)** có hàm lượng cát biển $55 - 75\%$, thoát nước cực nhanh, lượng mùn vừa phải và bức xạ mặt trời dồi dào ($>18$ MJ/m²/ngày).
  - Khi xuống giống vào **Tháng 1 (Vụ Đông-Xuân)**:
    * Cây lạc tránh được hoàn toàn mùa mưa bão khốc liệt miền Trung (tháng 9–11).
    * Hoa thụ phấn tháng 2–3 trong tiết trời ấm áp, tia củ đâm sâu vào đất cát tơi xốp, đạt tỷ lệ củ chắc $>85\%$.
    * Thu hoạch vào tháng 4 hoàn toàn khô ráo, vỏ củ sáng đẹp, giá bán cao nhất thị trường ($22.000 - 25.000$ VND/kg).
  - Ngược lại, tại đất đỏ bazan Gia Lai, hàm lượng sét cao ($>40\%$) khiến đất bị nén chặt khi khô và dính bết khi ướt, làm đứt tia củ khi nhổ và giảm năng suất thu hoạch thương phẩm.
- **Tập tin xuất bản:** `data/staging/suitability_peanut_staging.parquet` (265.920 bản ghi) và HDFS `/agripulse/staging/suitability_peanut_staging.parquet`.

---

### 2.4. Xếp Hạng & Tối Ưu Hóa Thời Vụ Bằng PySpark Window Functions (Notebook 05_04)
- **Phương pháp luận (Bài 5, trang 18–25):**
  - Hợp nhất $531.840$ kịch bản ($265.920$ Ngô + $265.920$ Lạc).
  - Sử dụng hàm cửa sổ phân vùng Spark SQL:
    ```python
    window_spec = Window.partitionBy("district_id", "crop_id").orderBy(fn.desc("avg_si_score"), fn.desc("pct_s1"))
    df_ranked = df_grouped.withColumn("sowing_rank", fn.row_number().over(window_spec))
    ```
- **Xếp Hạng Bậc Thời Vụ Toàn Tỉnh:**

| Thứ hạng (Rank) | Phân cấp bậc thời vụ | Hành động nông học khuyến nghị |
| :---: | :--- | :--- |
| **Rank 1** | **Vụ chính tối ưu (Primary Optimal Window)** | **Khuyến cáo xuống giống đại trà:** Năng suất tiềm năng cao nhất, rủi ro thời tiết thấp nhất. |
| **Rank 2** | **Vụ chính bổ trợ (Primary Backup Window)** | **Cửa sổ dự phòng an toàn:** Xuống giống khi vụ trước thu hoạch muộn hoặc đầu vụ gặp rét/hạn cục bộ. |
| **Rank 3 - 4** | **Vụ phụ khả thi (Secondary Feasible Window)** | **Canh tác có điều kiện:** Chỉ canh tác tại các vùng chủ động nước tưới hoặc có đê bao ngăn lũ tiểu mãn. |
| **Rank 5 - 8** | **Thời vụ điều kiện / Cần cân nhắc** | **Khuyến cáo thận trọng:** Năng suất sụt giảm $20 - 35\%$, chi phí phân thuốc tăng cao. |
| **Rank 9 - 12**| **Thời vụ rủi ro cao / Kiêng kỵ** | **CẢNH BÁO NGUY HIỂM:** Nguy cơ sốc nhiệt làm thui chột hạt phấn hoặc mưa úng làm hỏng toàn bộ mùa màng. |

- **Bảng Tổng Hợp Vụ Chính Tối Ưu Cho Các Vùng Trọng Điểm:**

| Đơn vị hành chính | Cây trồng | Tháng gieo tối ưu (Rank 1) | Điểm SI trung bình | Tỷ lệ S1 (%) | Tên gọi mùa vụ |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **TP. Pleiku** | Ngô | **Tháng 5** | **94,6** | **88,2%** | Vụ Hè-Thu (Đón mưa Tây Nguyên) |
| **Huyện Chư Sê** | Ngô | **Tháng 5** | **95,1** | **91,4%** | Vụ Hè-Thu (Đón mưa Tây Nguyên) |
| **Huyện Đắk Đoa** | Ngô | **Tháng 5** | **94,2** | **87,0%** | Vụ Hè-Thu (Đón mưa Tây Nguyên) |
| **Huyện Krông Pa** | Ngô | **Tháng 12** | **88,5** | **72,1%** | Vụ Đông-Xuân (Tưới Ayun Hạ) |
| **Huyện Phù Cát** | Lạc | **Tháng 1** | **89,4** | **84,5%** | Vụ Đông-Xuân (Duyên hải miền Trung) |
| **Huyện Phù Mỹ** | Lạc | **Tháng 1** | **88,2** | **82,1%** | Vụ Đông-Xuân (Duyên hải miền Trung) |
| **Huyện Tuy Phước** | Lạc | **Tháng 1** | **87,6** | **79,8%** | Vụ Đông-Xuân (Duyên hải miền Trung) |
| **Huyện Tây Sơn** | Ngô/Lạc | **Tháng 1** | **86,5** | **75,2%** | Vụ Đông-Xuân (Vùng chuyển tiếp) |

- **Tập tin xuất bản:** `data/staging/planting_calendar_ranked.parquet` (672 bản ghi: 28 huyện x 2 cây x 12 tháng) và HDFS `/agripulse/staging/planting_calendar_ranked.parquet`.

---

### 2.5. Động Cơ Ra Quyết Định Khuyến Nghị DSS Hoàn Chỉnh (Notebook 05_05)
- **Quy tắc Quyết định Cây trồng Cốt lõi (Multi-objective Decision Rules):**
  1. Nếu ô lưới có độ dốc $>25^\circ$ hoặc độ cao $<0$ m: **Không khuyến nghị canh tác hàng năm** (Ưu tiên lâm nghiệp bảo vệ đầu nguồn).
  2. Nếu $SI_{maize} \ge 45$ và $SI_{maize} > SI_{peanut} + 5$: **Khuyến nghị trồng Ngô lấy hạt**.
  3. Nếu $SI_{peanut} \ge 45$ và $SI_{peanut} > SI_{maize} + 5$: **Khuyến nghị trồng Lạc (Đậu phộng)**.
  4. Nếu cả 2 đều $\ge 45$ và chênh lệch $|SI_{maize} - SI_{peanut}| \le 5$: **Khuyến nghị Mô hình Luân canh Ngô - Lạc** (Ngô vụ Hè-Thu, Lạc vụ Đông-Xuân để cải tạo đất, cắt đứt chu kỳ sâu bệnh).
  5. Nếu cả 2 đều $<45$: **Kém thích hợp** (Khuyến cáo cải tạo đất hoặc trồng cỏ chăn nuôi).

- **Cơ Cấu Khuyến Nghị Toàn Tỉnh Trên 22.160 Ô Lưới 1 km²:**

| Cây trồng khuyến nghị | Số ô lưới (1 km²) | Tỷ lệ (%) | Điểm SI TB | Năng suất TB (kg/ha) | Lợi nhuận TB (Triệu VNĐ/ha) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Ngô lấy hạt** | **16.622** | **75,01%** | **94,3** | **4.520** | **+6,9 - +11,9** |
| **Luân canh Ngô - Lạc** | **5.319** | **24,00%** | **91,8** | **4.850** | **+9,5 - +13,2** |
| **Không khuyến nghị (Đất dốc/Mặt nước)** | **195** | **0,88%** | **0,0** | **0** | **0,0** |
| **Lạc chuyên canh** | **24** | **0,11%** | **87,7** | **1.911** | **+16,1** |
| **Tổng cộng** | **22.160** | **100,0%** | **93,2** | - | **+8,1** |

- **Chỉ Dẫn Kỹ Thuật Nông Học Cá Thể Hóa Theo Từng Ô Lưới (Soil Amendment Advisory):**
  - **Khử chua đất:** Nếu `soil_ph_clean < 5.0` $\to$ Bón vôi bột khử chua $500 - 800$ kg $CaCO_3$/ha trước khi gieo 15 ngày.
  - **Bổ sung hữu cơ:** Nếu `soil_soc_g_kg < 15.0` $\to$ Bổ sung phân chuồng hoai mục $5 - 10$ tấn/ha hoặc than sinh học Biochar.
  - **Bảo vệ đất dốc:** Nếu `slope_deg > 8.0` $\to$ Canh tác theo đường đồng mức, trồng băng cỏ Vetiver chắn xói mòn.
  - **Cải tạo sa cấu:** Nếu `soil_clay_pct > 40.0` $\to$ Bón tro trấu hoặc cát pha để tăng độ tơi xốp cho đất.

---

## 3. DANH MỤC HIỆN VẬT DỮ LIỆU PHỤC VỤ (SERVING LAYER) ĐÃ XUẤT BẢN

Toàn bộ các tập dữ liệu phục vụ (Serving Layer) đã được tạo lập với định dạng tối ưu Columnar Apache Parquet và JSON, sẵn sàng cấp phát cho Backend RESTful API và giao diện Web Dashboard:

| Tên tệp Serving | Đường dẫn Local | Đường dẫn HDFS | Quy mô bản ghi | Mục đích sử dụng trên Web |
| :--- | :--- | :--- | :---: | :--- |
| **recommendations.parquet** | `data/serving/recommendations.parquet` | `/agripulse/serving/recommendations.parquet` | 22.160 ô lưới x 45 cột | Bảng dữ liệu chính cấp phát khuyến nghị cây trồng, thời vụ, lợi nhuận, cải tạo đất. |
| **crop_suitability.parquet** | `data/serving/crop_suitability.parquet` | `/agripulse/serving/crop_suitability.parquet` | 22.160 ô lưới x 15 cột | Cung cấp lớp bản đồ nhiệt (Heatmap) so sánh điểm thích nghi Ngô và Lạc. |
| **planting_calendar.parquet**| `data/serving/planting_calendar.parquet` | `/agripulse/serving/planting_calendar.parquet` | 672 bản ghi x 16 cột | Hiển thị biểu đồ lịch thời vụ dạng Gantt và bảng xếp hạng vụ gieo cho 28 huyện. |
| **ecological_clusters.parquet**| `data/serving/ecological_clusters.parquet` | `/agripulse/serving/ecological_clusters.parquet` | 22.160 ô lưới x 16 cột | Lớp bản đồ chuyên đề 4 vùng sinh thái nông nghiệp phân tích K-Means. |
| **data_quality.parquet** | `data/serving/data_quality.parquet` | `/agripulse/serving/data_quality.parquet` | 22.160 ô lưới x 7 cột | Phục vụ trang giám sát độ tin cậy và minh bạch chất lượng dữ liệu đo đạc vs nội suy. |
| **districts_summary.json** | `data/serving/districts_summary.json` | `/agripulse/serving/districts_summary.json` | 28 đơn vị hành chính | API JSON siêu nhẹ cho Dashboard tổng quan cấp huyện (load tức thì < 10ms). |
| **clusters_summary.json** | `data/serving/clusters_summary.json` | `/agripulse/serving/clusters_summary.json` | 4 cụm sinh thái | API JSON tổng hợp chỉ số nông sinh học cho 4 vùng sinh thái. |

---

## 4. TỔNG KẾT VÀ BƯỚC TIẾP THEO: TRIỂN KHAI ỨNG DỤNG WEB TRÊN TÊN MIỀN THẬT

Dự án AgriPulse Gia Lai đã hoàn tất 100% khối lượng công việc phân tích Big Data, Học máy và Động cơ Hỗ trợ Quyết định (gồm 25/25 Notebooks hoàn chỉnh từ Giai đoạn 1 đến Giai đoạn 5).

Bước kế tiếp là đưa sản phẩm vào phục vụ thực tế:
1. **Xây dựng Backend Fastify / Node.js hoặc FastAPI Python:** Kết nối trực tiếp vào các tập tin Parquet và JSON trong thư mục `data/serving/`.
2. **Xây dựng Giao diện Frontend Bản Đồ GIS Tương Tác:** Sử dụng Leaflet/MapLibre GL tích hợp lưới $22.160$ ô lưới $1$ km², cho phép nông dân tra cứu tức thời theo tọa độ GPS hoặc click trực tiếp vào từng ô đất canh tác.
3. **Triển khai Tên Miền Thật & Chứng chỉ Bảo mật HTTPS:** Cấu hình Nginx Reverse Proxy, kích hoạt SSL Let's Encrypt, bảo đảm hệ thống vận hành ổn định trên Internet với thời gian phản hồi $<100$ ms.
