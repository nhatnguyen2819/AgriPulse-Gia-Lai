# Báo cáo Thu thập Tham số Sinh thái Nông học 6 Cây trồng Có Trích dẫn

**Ngày hoàn thành:** 03/12/2026  
**Notebook thực thi:** [01_13_ThuThap_YeuCauSinhThai_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/01_data_collection/01_13_ThuThap_YeuCauSinhThai_DaCayTrong.ipynb) (`PASS`, 3/3 code cells)  
**Dữ liệu đầu ra:** [crop_requirements_multicrop.csv](file:///D:/BigData/AgriPulse_GiaLai/data/raw/agronomy/crop_requirements_multicrop.csv) | [crop_requirements_multicrop.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/crop_requirements_multicrop.parquet) (`68` dòng × `24` cột, `0` dòng thiếu trích dẫn)

---

## 1. Hệ thống Nguồn Kiểm chứng (Primary Sources)

Mọi tham số sinh thái được tổng hợp từ dữ liệu gốc đã tải/đối chiếu cục bộ tại [data/raw/agronomy/sources/](file:///D:/BigData/AgriPulse_GiaLai/data/raw/agronomy/sources/):
1. **FAO EcoCrop Database** (`EcoCrop_DB.csv` & 6 trang dữ liệu HTML trực tiếp `https://ecocrop.apps.fao.org/ecocrop/srv/en/dataSheet?id=...`):
   - `MZE` (*Zea mays*, ID `2175`), `GRD` (*Arachis hypogaea*, ID `2199`), `GRM` (*Vigna radiata*, ID `2150`), `SES` (*Sesamum indicum*, ID `1937`), `SPO` (*Ipomoea batatas*, ID `1265`), `SOY` (*Glycine max*, ID `1150`).
2. **FAO/IIASA GAEZ v5 Appendices (`4-2`, `4-6`, Module IV)** ([data/raw/gaez/docs/](file:///D:/BigData/AgriPulse_GiaLai/data/raw/gaez/docs/)).
3. **Viện KHKT Nông nghiệp Miền Nam (IAS):** [Trồng Đậu Nành – Mục 9 Điều kiện sinh thái](https://iasvn.org/trong-dau-nanh/?slug=9-dieu-kien-sinh-thai).
4. **Viện KHKT Nông nghiệp Duyên hải Nam Trung Bộ (ASISOV):**
   - [Quy trình nhân giống lạc vụ Thu Đông (2011)](https://asisov.org.vn/khoa-hoc-cong-nghe/quy-trinh-nhan-giong-lac-vu-thu-dong-287.html).
   - [Mô hình canh tác vừng trên chân đất lúa thiếu nước vụ Hè Thu (2022)](https://asisov.org.vn/khoa-hoc-cong-nghe/quang-nam-mo-hinh-canh-tac-vung-tren-chan-dat-lua-thieu-nuoc-o-vu-he-thu-1004.html).
5. **Viện WASI & Tài liệu nền AgriPulse:** Kế thừa các ngưỡng địa phương đã hiệu chỉnh cho Ngô và Lạc tại [crop_requirements.csv](file:///D:/BigData/AgriPulse_GiaLai/data/raw/agronomy/crop_requirements.csv).

---

## 2. Tổng hợp Ngưỡng Sinh thái Định lượng Gốc (FAO EcoCrop & GAEZ Appendix 4-6)

| Cây trồng (`crop_id`) | Chu kỳ EcoCrop (ngày) | Chu kỳ LUT nhiệt đới GAEZ v5 (ngày) | Tối thiểu tuyệt đối / Tối ưu `T` (°C) | Mưa năm Tối ưu / Tuyệt đối (mm/năm) | Đất pH Tối ưu / Tuyệt đối | Độ sâu tầng đất & Thoát nước (EcoCrop) | Quang chu kỳ & Ánh sáng |
|---|---|---|---|---|---|---|---|
| **Ngô** (`MZE`) | `65–365` | `90, 105, 120, 135` | `10–47` / Tối ưu `18–33` | `600–1,200` / `400–1,800` | `5.0–7.0` / `4.5–8.5` | Trung bình `50–150 cm` (tối thiểu `20–50 cm`) | Rất sáng (*very bright*) |
| **Lạc** (`GRD`) | `90–150` | `90, 105, 120` | `10–45` / Tối ưu `22–32` | `600–1,500` / `400–4,000` | `5.5–6.5` / `4.5–8.5` | Trung bình `50–150 cm`; Thoát nước tốt (`well`) | Ngày ngắn/trung/dài; Rất sáng |
| **Đậu xanh** (`GRM`) | `50–120` | `60, 80, 100` | `8–40` / Tối ưu `21–36` | `650–900` / `500–1,250` | `5.5–6.2` / `4.3–8.3` | Trung bình `50–150 cm` (cạn `20–50 cm`); Thoát nước tốt/khô | Ngày ngắn/trung; Rất sáng |
| **Mè** (`SES`) | `40–180` | *(Module V mới, không tách bảng A4-6 cũ)* | `10–40` / Tối ưu `20–30` | `500–1,000` / `300–1,500` | `5.5–7.5` / `4.5–8.0` | **Sâu (`>150 cm`)** (tối thiểu `50–150 cm`); Thoát nước tốt/khô | Ngày ngắn/trung/dài; Rất sáng |
| **Khoai lang** (`SPO`) | `80–170` | `120, 135, 150, 165` | `10–38` / Tối ưu `18–28` | `750–2,000` / `350–5,000` | `5.0–7.0` / `4.0–8.7` | Trung bình `50–150 cm` (cạn `20–50 cm`); Sợ sương giá `<5°C` | Rất sáng (*very bright*) |
| **Đậu tương** (`SOY`) | `75–180` | `105, 120, 135` | `10–38` / Tối ưu `20–33` | `600–1,500` / `450–1,800` | `5.5–6.5` / `4.5–8.4` | Trung bình `50–150 cm`; Thoát nước tốt (chịu ẩm ngắn) | **Ngày ngắn (`<12h`)**; Rất sáng |

---

## 3. Đặc trưng Sinh thái Vùng Việt Nam & Xử lý Minh bạch Thiếu hụt Ngưỡng

- **Đậu tương (Viện IAS):** Độ ẩm đất nảy mầm tối thiểu `50%` (cao hơn Ngô `32%` và Đậu xanh `26%`), cần `408–444 kg nước / kg chất khô`. Nhiệt độ ra hoa tối ưu `22–28°C` (liên tục `<24°C` làm chậm ra hoa 5–7 ngày), nhạy cảm nhất với thiếu nước sau gieo 30 ngày (`<40%` ẩm độ) và giai đoạn tạo quả.
- **Lạc & Mè vùng Nam Trung Bộ (Viện ASISOV):**
  - Lạc yêu cầu đất thịt nhẹ, cát pha, tơi xốp, **pH `5.5–7.0`** (ASISOV 2011; nền cũ WASI/ASISOV cho Bình Định S1 `6.0–6.8`), ẩm độ gieo ~`75%`, cần lên luống theo đường đồng mức trên đất hơi dốc.
  - Mè đen trên chân đất lúa thiếu nước vụ Hè Thu (ASISOV 2020–2022) chịu hạn tốt hơn lúa (`8.1–10.0 tạ/ha`), nhưng cực kỳ nhạy cảm ngập úng cây con nên đòi hỏi hệ thống rãnh tiêu thoát nước tốt.
- **Chính sách Trung thực đối với Giới hạn Độ dốc & % Cơ giới cho 4 cây mới:**
  - `MZE` và `GRD` giữ nguyên ngưỡng `% sét/cát` và `độ dốc` định lượng (`0–5°/20°` cho Ngô, `0–3°/15°` cho Lạc) đã kiểm chứng từ tài liệu WASI/ASISOV/Bộ NN&PTNT.
  - Đối với `GRM`, `SES`, `SPO`, `SOY`, tài liệu FAO EcoCrop chỉ quy định phân nhóm cơ giới định tính (`heavy / medium / light / organic`), và FAO GAEZ v5 Module IV đánh giá độ dốc theo phân lớp rủi ro xói mòn kết hợp cường độ mưa chứ **không ban hành một ngưỡng độ dốc số chung tách biệt**. Do đó bảng chuẩn hóa **giữ `NULL` ở cột số `s1..s3`** cho các chỉ tiêu này và lưu quy tắc định tính kèm nguồn `GAEZ Module IV / EcoCrop`, tuyệt đối không tự bịa con số phần trăm sét hay góc dốc.
