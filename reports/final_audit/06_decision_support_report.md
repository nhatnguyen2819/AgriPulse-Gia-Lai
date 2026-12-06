# Báo cáo Giai đoạn 5: Hệ thống Hỗ trợ Quyết định Nông học (DSS) (`05_01` – `05_05` & `dss_engine.py`)

**Ngày kiểm chứng:** 02/12/2026  
**Nguồn kiểm chứng:** Notebooks [05_01–05_05](file:///D:/BigData/AgriPulse_GiaLai/notebooks/05_decision_support), [src/decision_engine/dss_engine.py](file:///D:/BigData/AgriPulse_GiaLai/src/decision_engine/dss_engine.py), [agronomic_rules.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/agronomic_rules.csv), [dss_class_distribution.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/dss_class_distribution.csv), [06_04_KiemThu_DSS.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/06_04_KiemThu_DSS.txt).  
**Trạng thái thực thi Giai đoạn 5:** **5/5 notebooks PASS** (`05_01`–`05_05`) + **9/9 ca kiểm thử biên DSS PASS** (`06_04`).

---

## 1. Danh mục Cây trồng Hỗ trợ & Quy tắc Nông học Thực tế

Hệ thống hiện hỗ trợ **2 cây trồng cạn chủ lực** của tỉnh Gia Lai hợp nhất:
1. **Ngô lấy hạt (`maize` — *Zea mays* L.)**
2. **Lạc / Đậu phộng (`peanut` — *Arachis hypogaea* L.)**

Bảng **14 quy tắc nông học** (7 quy tắc/cây) được chuẩn hóa trong `05_01` từ [crop_requirements.csv](file:///D:/BigData/AgriPulse_GiaLai/data/raw/agronomy/crop_requirements.csv), TCVN 8409:2010, FAO/ICRISAT và khuyến nông địa phương (chi tiết xem [agronomic_rules.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/agronomic_rules.csv)):

| Cây trồng | Nhóm tiêu chí & Trọng số | Tham số | Tối ưu (S1) | Trung bình (S2) | Hạn chế (S3) | Không phù hợp (N - Ràng buộc cứng) | Trọng số thành phần |
|---|---|---|---|---|---|---|---|
| **Ngô** (`maize`) | Địa hình (**0.25**) | Độ dốc (`slope`) | 0 – 8° | 8 – 15° | 15 – 25° | **> 25°** | 17.5% |
| Ngô | Địa hình | Độ cao (`elev`) | 200 – 800 m | 50–200; 800–1000 m | 1000 – 1200 m | > 1200 m | 7.5% |
| Ngô | Thổ nhưỡng (**0.35**) | pH đất (`0-15cm`) | 5.5 – 7.0 | 5.0–5.5; 7.0–7.5 | 4.5 – 5.0 | **< 4.5** hoặc > 8.0 | 12.25% |
| Ngô | Thổ nhưỡng | Cơ giới (Sét & Cát) | Sét 20–35%, Cát 20–50% | Sét 35–45%, Cát 50–65% | Sét >45%, Cát >65% | Cát biển >80% | 14.0% |
| Ngô | Thổ nhưỡng | Hữu cơ SOC | > 20 g/kg | 12 – 20 g/kg | 8 – 12 g/kg | < 8 g/kg | 8.75% |
| Ngô | Khí hậu (**0.40**) | Tổng mưa vụ 4 tháng | 550 – 850 mm | 400–550; 850–1100 mm | 300–400; 1100–1400 mm | < 300 hoặc > 1400 mm | 20.0% |
| Ngô | Khí hậu | Nhiệt độ TB vụ | 23 – 28 °C | 20–23; 28–31 °C | 18–20; 31–33 °C | < 18 hoặc > 33 °C | 20.0% |
| **Lạc** (`peanut`) | Địa hình (**0.25**) | Độ dốc (`slope`) | 0 – 5° | 5 – 10° | 10 – 15° | **> 15°** | 17.5% |
| Lạc | Địa hình | Độ cao (`elev`) | 0 – 300 m | 300 – 600 m | 600 – 800 m | > 800 m | 7.5% |
| Lạc | Thổ nhưỡng (**0.35**) | pH đất (`0-15cm`) | 5.8 – 6.8 | 5.2–5.8; 6.8–7.5 | 4.8 – 5.2 | **< 4.8** hoặc > 7.8 | 12.25% |
| Lạc | Thổ nhưỡng | Cơ giới (Cát pha) | Cát 45–75%, Sét <20% | Cát 30–45%, Sét 20–30% | Cát <30%, Sét 30–40% | Sét nặng >40% | 14.0% |
| Lạc | Thổ nhưỡng | Hữu cơ SOC | > 15 g/kg | 10 – 15 g/kg | 6 – 10 g/kg | < 6 g/kg | 8.75% |
| Lạc | Khí hậu (**0.40**) | Tổng mưa vụ 4 tháng | 450 – 700 mm | 350–450; 700–900 mm | 250–350; 900–1100 mm | < 250 hoặc > 1100 mm | 20.0% |
| Lạc | Khí hậu | Nhiệt độ TB vụ | 24 – 30 °C | 21–24; 30–32 °C | 19–21; 32–34 °C | < 19 hoặc > 34 °C | 20.0% |

---

## 2. Công thức Tính Điểm Thích nghi (SI), Phân lớp FAO & Cảnh báo Rủi ro

- **Công thức tổng hợp tại `05_01`–`05_03` và `src/decision_engine/dss_engine.py`:**
$$\text{SI}_{\text{total}} = \max\Big(0,\; (0.25 \cdot S_{\text{topography}} + 0.35 \cdot S_{\text{soil}} + 0.40 \cdot S_{\text{climate}}) - \text{Risk\_Penalty}\Big)$$
  Trong đó:
  - $S_{\text{topography}} = 0.70 \cdot S_{\text{slope}} + 0.30 \cdot S_{\text{elev}}$ (`17.5%` và `7.5%` trên tổng thể).
  - $S_{\text{soil}} = 0.35 \cdot S_{\text{pH}} + 0.40 \cdot S_{\text{texture}} + 0.25 \cdot S_{\text{SOC}}$ (`12.25%`, `14.0%`, `8.75%`).
  - $S_{\text{climate}} = 0.50 \cdot S_{\text{precip}} + 0.50 \cdot S_{\text{temp}}$ (`20.0%` và `20.0%`).
  - **Hiệu chỉnh tưới tiêu (`has_irrigation`):** Trong `dss_engine.py`, khi người dùng chọn có tưới (`irrigation=True`) và lượng mưa chu kỳ < ngưỡng tối ưu, điểm thành phần mưa được nâng lên tối thiểu `90.0` (ngô) hoặc `92.0` (lạc) do đã có nước tưới chủ động.
- **Ràng buộc cứng (Hard Constraints — Ép phân hạng `N` hoặc trạng thái đặc biệt):**
  - Ngoài phạm vi tỉnh: `OUT_OF_BOUNDS` (test case Hà Nội `21.03, 105.85` -> `N/A`).
  - Thiếu dữ liệu đất/khí hậu thiết yếu: `INSUFFICIENT_DATA` (`Không đủ dữ liệu`).
  - Mặt nước / rừng cấm / vùng trũng `elevation < 0 m` hoặc `land_use` bị hạn chế: `RESTRICTED_LAND_USE` (`fao_class = N`). *(Ghi chú: nếu `land_use="unknown"`, DSS vẫn chấm `OK` kèm khuyến cáo đối chiếu quy hoạch lâm nghiệp/đất đai thực địa).*
  - Vi phạm giới hạn sinh lý cực đoan: `slope > 25°` (ngô) hoặc `> 15°` (lạc); `pH < 4.5` (ngô) hoặc `< 4.8` (lạc) -> `fao_class = N`, `SI = 0.0`.
- **Phân hạng thích nghi FAO (trên ô hợp lệ):**
  - **S1** (Rất thích nghi): $\text{SI} \ge 80.0$
  - **S2** (Thích nghi trung bình): $65.0 \le \text{SI} < 80.0$
  - **S3** (Ít thích nghi / biên): $45.0 \le \text{SI} < 65.0$
  - **N** (Không thích nghi): $\text{SI} < 45.0$ hoặc vi phạm ràng buộc cứng.
- **Cảnh báo rủi ro ngắn hạn 7 ngày (`Risk_Penalty` trong `dss_engine.py` & `04_03`/`05_02`/`05_03`):**
  - Rủi ro **mưa lớn trôi hạt/ngập úng**: khi tổng mưa dự báo 7 ngày `> 100 mm` hoặc `> 120 mm` (kiểm thử TC05 `185 mm` trừ penalty -> hạ hạng S1 xuống `S2`).
  - Rủi ro **nắng nóng cực đoan** hoặc **hạn đầu vụ** khi nhiệt độ tối đa vượt ngưỡng sinh lý hoặc mưa 7 ngày quá thấp không tưới.
  - **Cơ chế quá hạn dữ liệu dự báo (`stale forecast`):** Kiểm thử TC06 (`age = 126h > 24h`) cho thấy DSS không sập mà vẫn chạy bằng khí hậu 21 năm kèm cảnh báo độ tin cậy dự báo ngắn hạn đã hết hạn.

---

## 3. Phân bố Kết quả Thực tế trên 531,840 Kịch bản & 22,160 Ô lưới

### Thống kê 531,840 Kịch bản Không gian × Thời vụ (`05_02` + `05_03` + `06_02`)

| Cây trồng | Tổng kịch bản (22,160 × 12) | **S1** (Rất thích nghi) | **S2** (Trung bình) | **S3** (Ít thích nghi) | **N** (Không thích nghi) |
|---|---:|---:|---:|---:|---:|
| **Ngô lấy hạt** (`maize`) | **265,920** | **119,916** (45.09%, SI TB `89.6`) | **125,348** (47.14%, SI TB `72.1`) | **18,316** (6.89%, SI TB `62.2`) | **2,340** (0.88%, SI TB `0.0`) |
| **Lạc / Đậu phộng** (`peanut`) | **265,920** | **51,448** (19.35%, SI TB `86.7`) | **114,718** (43.14%, SI TB `71.7`) | **64,801** (24.37%, SI TB `58.9`) | **34,953** (13.14%, SI TB `0.4`) |
| **Tổng cộng (`06_02`)** | **531,840** | **171,364** (32.22%) | **240,066** (45.14%) | **83,117** (15.63%) | **37,293** (7.01%) |

### Xếp hạng Thời vụ (`05_04_XepHang_ThoiVu.ipynb` — `672` dòng = 28 huyện × 2 cây × 12 tháng)
- **Tây Gia Lai (Cao nguyên):** Cửa sổ tối ưu cho Ngô là **tháng 5–8** (Vụ Hè-Thu, điểm SI TB vùng thuận lợi đạt `96.3–98.7`, S1 gần 100%) đón đầu mùa mưa Tây Nguyên; Lạc tối ưu tháng 7–9 hoặc Đông-Xuân có tưới.
- **Đông Gia Lai (Duyên hải Bình Định):** Cửa sổ tối ưu cho Ngô & Lạc chuyển về **tháng 11–1** (Vụ Đông-Xuân, VD An Nhơn Ngô T9=`91.5`, Lạc T11=`80.7`; Hoài Nhơn T11=`89.0`/`77.3`), né mưa lũ lớn tháng 10–11 ven biển.

### Tổng hợp Khuyến nghị Cuối cùng trên 22,160 Ô lưới (`05_05_TongHop_KhuyenNghi.ipynb`)

| Nhóm khuyến nghị (`recommended_crop`) | Số ô lưới | Tỷ lệ (%) | Điểm SI TB | Quy tắc phân loại thực tế trong `05_05` |
|---|---:|---:|---:|---|
| **Ngô lấy hạt** | **15,575** | **70.28%** | **94.2** | `score_maize >= 45` và `score_maize > score_peanut + 5.0` |
| **Luân canh Ngô - Lạc** *(nhãn cân bằng tĩnh)* | **6,283** | **28.35%** | **92.4** | `score_maize >= 45`, `score_peanut >= 45` và `|score_maize - score_peanut| <= 5.0` |
| **Không khuyến nghị canh tác (Đất dốc/Mặt nước)** | **195** | **0.88%** | **0.0** | `slope_deg > 25.0°` (`157` ô) hoặc `elevation_m < 0.0 m` (`38` ô) |
| **Lạc (Đậu phộng)** | **107** | **0.48%** | **87.8** | `score_peanut >= 45` và `score_peanut > score_maize + 5.0` |

![Phân phối phân lớp FAO, đường cong SI 12 tháng và cơ cấu khuyến nghị 22,160 ô lưới](figures/05_dss_suitability_distributions.png)

---

## 4. Đánh giá Trung thực Trạng thái Hoàn thiện của Hệ thống DSS

| Nhóm chức năng | Trạng thái | Ghi chú kiểm chứng thực tế |
|---|---|---|
| Đánh giá thích nghi 2 cây (Ngô, Lạc) theo 7 tham số & trọng số `0.25/0.35/0.40` | **Đã hoàn thành** | Khớp giữa `05_01..05_05` và `dss_engine.py`, đạt 9/9 test biên `06_04`. |
| Xếp hạng 12 tháng gieo trồng & tách 2 vùng Tây Nguyên / Duyên hải | **Đã hoàn thành** | Xuất `planting_calendar_ranked.parquet` (`672` dòng) và phục vụ API `/api/calendar/{grid_id}`. |
| Cảnh báo rủi ro thời tiết 7 ngày & độ tin cậy dữ liệu | **Đã hoàn thành** | Xử lý phạt mưa lớn/nóng/hạn, stale forecast (>24h), `OUT_OF_BOUNDS`, `INSUFFICIENT_DATA`. |
| Nhãn `"Luân canh Ngô - Lạc"` | **Chỉ là phân loại tĩnh (Hoàn thành một phần)** | Chỉ gán khi hiệu điểm SI giữa Ngô và Lạc `<= 5.0`; **CHƯA triển khai thuật toán tối ưu hóa luân canh đa vụ theo chu kỳ năm, cân bằng dinh dưỡng đất hay ràng buộc tưới liên vụ**. |
| Quy tắc cải tạo đất bón vôi `soil_ph_clean < 5.0` | **Hoạt động kỹ thuật nhưng không kích hoạt** | Trong Gold Matrix `min(soil_ph_clean) = 5.20`, nên `0` ô kích hoạt dòng khuyên bón vôi `< 5.0` (chỉ có tư vấn hữu cơ SOC `< 15 g/kg` và băng cỏ Vetiver khi `slope > 8°`). |
| Dự báo chi phí & lợi nhuận (`net_profit_vnd_ha`) | **Đã loại bỏ khỏi phạm vi chính** | `06_02` xác nhận `cost_per_ha_vnd` là hằng số ước lượng (`20/23/26 triệu/ha`) và giá nông sản chưa có quan sát thực địa; API/DSS đặt `profit_forecast_included = False`. |
| Kiểm tra lớp hiện trạng sử dụng đất / rừng đặc dụng (LULC) | **Chưa triển khai đầy đủ** | Chưa tích hợp bản đồ kiểm kê đất lâm nghiệp/đất ở thực địa; API phải gắn nhãn `UNVERIFIED_LULC_REQUIRES_FIELD_CHECK`. |

---

## Chi tiết Từng Notebook Giai đoạn 5

- **`05_01_XayDungQuyTac_NongHoc.ipynb` (`39.427s`, PASS):** Xây dựng `agronomic_rules_matrix.parquet` (`14 × 10`), kiểm tra công thức SI mẫu trên 10 bản ghi. Minh chứng: [05_01](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/05_01_XayDungQuyTac_NongHoc.txt).
- **`05_02_DanhGiaMucPhuHop_Ngo.ipynb` (`30.627s`, PASS — đã sửa alias `sowing_month` ở Cell 8):** Chấm điểm `265,920` kịch bản Ngô (`S1: 45.09%`, `S2: 47.14%`, `S3: 6.89%`, `N: 0.88%`), xuất `suitability_maize_staging.parquet`. Minh chứng: [05_02](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/05_02_DanhGiaMucPhuHop_Ngo.txt).
- **`05_03_DanhGiaMucPhuHop_Lac.ipynb` (`30.401s`, PASS — đã sửa alias `sowing_month` ở Cell 8):** Chấm điểm `265,920` kịch bản Lạc (`S1: 19.35%`, `S2: 43.14%`, `S3: 24.37%`, `N: 13.14%`), xuất `suitability_peanut_staging.parquet`. Minh chứng: [05_03](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/05_03_DanhGiaMucPhuHop_Lac.txt).
- **`05_04_XepHang_ThoiVu.ipynb` (`37.336s`, PASS):** Xếp hạng 12 tháng gieo trên `531,840` kịch bản bằng PySpark Window `rank()`, xuất `planting_calendar_ranked.parquet` (`672` dòng). Minh chứng: [05_04](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/05_04_XepHang_ThoiVu.txt).
- **`05_05_TongHop_KhuyenNghi.ipynb` (`44.068s`, PASS — đã khôi phục cột `primary_limiting_factor` ở Cell 6):** Tổng hợp kết quả Gold + ML + Suitability -> `recommendations.parquet` (`22,160 × 72`), `crop_suitability.parquet`, `ecological_clusters.parquet`, `data_quality.parquet`. Minh chứng: [05_05](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/05_05_TongHop_KhuyenNghi.txt).
