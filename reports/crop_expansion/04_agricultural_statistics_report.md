# Báo cáo Thu thập và Kiểm chứng Thống kê Nông nghiệp Chính thức (2015–2026)

**Ngày hoàn thành:** 03/12/2026  
**Notebook thực thi:** [01_15_ThuThap_ThongKeNongNghiep_MoRong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/01_data_collection/01_15_ThuThap_ThongKeNongNghiep_MoRong.ipynb) (`PASS`, 3/3 code cells)  
**Dữ liệu đầu ra:** [official_nso_crop_stats_2015_2026.csv](file:///D:/BigData/AgriPulse_GiaLai/data/raw/nso/official_nso_crop_stats_2015_2026.csv) | [nso_statistics_official_multicrop.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/nso_statistics_official_multicrop.parquet) (`99` dòng × `16` cột)

---

## 1. Nguồn Dữ liệu Chính thức Đã Kiểm chứng & Lưu trữ Cục bộ

Toàn bộ ấn phẩm gốc đã được tải về và kiểm băm `SHA-256` tại [data/raw/nso/official/](file:///D:/BigData/AgriPulse_GiaLai/data/raw/nso/official/):
1. **Niên giám Thống kê Toàn quốc 2025** (`NSO_NienGiamThongKe_ToanQuoc_2025.pdf`, `15,799,990 bytes`, `sha256:b79ac7e05d2815d3...`) — chuỗi `2020–2025 (Prel.)` cấp tỉnh & `2015–2025` toàn quốc (`p.560–611`).
2. **Niên giám Thống kê Toàn quốc 2024** (`NSO_NienGiamThongKe_ToanQuoc_2024.pdf`, `10,547,856 bytes`, `sha256:ab73742e1feab560...`) — bổ sung năm `2021` cấp tỉnh (`p.619–638`).
3. **Niên giám Thống kê Toàn quốc 2023** (`NSO_NienGiamThongKe_ToanQuoc_2023.pdf`, `15,864,236 bytes`, `sha256:a49817d93d81b431...`) — bổ sung năm `2019` cấp tỉnh (`p.619–638`).
4. **Niên giám Thống kê Toàn quốc 2019** (`NSO_NienGiamThongKe_ToanQuoc_2019.pdf`, `16,840,733 bytes`, `sha256:477f7bf94118645a...`) — bổ sung giai đoạn `2015–2018` cấp tỉnh cho Ngô và Khoai lang (`p.539–548`). *(Tệp `2021` / bản in 2020 `16,587,405 bytes` được tải kiểm tra chéo).*
5. **Báo cáo KTXH tháng 11 và 11 tháng năm 2026 – Thống kê tỉnh Gia Lai** (`thongkegialai_ktxh_25.html`, `135,757 bytes`, URL: `https://thongkegialai.nso.gov.vn/tinh-hinh-kinh-te-xa-hoi/25`) — số liệu ước tính diện tích tỉnh Gia Lai hợp nhất đến ngày 20/11/2026.

---

## 2. Kết quả Trích xuất Chính thức Theo Cây trồng & Cấp Hành chính

| Cây trồng | Cấp Quốc gia (`2015–2025`) | Cấp Tỉnh (Gia Lai & Bình Định) | Năm `2026` (Gia Lai hợp nhất, 11M) | Cấp Huyện (Chính thức) | Khoảng trống & Xử lý `NULL` |
|---|---|---|---|---|---|
| **Ngô (`MZE`)** | Có đủ Diện tích, Năng suất, Sản lượng (11 năm) | `2015–2025 Prel.` đủ cả **Diện tích, Năng suất, Sản lượng** (22 dòng) | Diện tích: **`46,354.0 ha`** (`-0.8%`) | `NULL` | Không công bố tách huyện trong NGTK Toàn quốc |
| **Khoai lang (`SPO`)** | Có đủ 3 chỉ tiêu (11 năm) | `2015–2025 Prel.` đủ **Diện tích & Sản lượng** (22 dòng; NGTK 2019 tròn `0.1 nghìn ha/tấn`) | Diện tích: **`5,511.9 ha`** (`+0.3%`) | `NULL` | NSO không in bảng Năng suất khoai lang cấp tỉnh -> `yield_quintal_ha = NULL` |
| **Lạc (`GRD`)** | Có đủ 3 chỉ tiêu (11 năm) | `2019–2025 Prel.` đủ **Diện tích & Sản lượng** (14 dòng) | Diện tích: **`15,477.8 ha`** (`+9.9%`) | `NULL` | NGTK 2019 không tách bảng tỉnh Lạc (`2015–2018` = chưa có); không in Năng suất tỉnh -> `NULL` |
| **Đậu tương (`SOY`)** | Không có trong biểu `Một số cây hàng năm` NGTK 2025 | Không có biểu tỉnh trong NGTK 2019–2025 | Diện tích: **`41.2 ha`** (`-44.5%` do chuyển sang Lạc, Đậu xanh, Hoa) | `NULL` | Giữ dòng `MISSING_OFFICIAL_PUBLICATION` cho `2015–2025` cấp tỉnh |
| **Đậu xanh (`GRM`)** | Không tách riêng | Không tách riêng | Chỉ có nhóm tổng **`Cây đậu các loại`: `22,261.4 ha`** (`AGGREGATE_PULSES`) | `NULL` | **Không** gán nhóm tổng thay cho `GRM`; `GRM` giữ `NULL` |
| **Mè (`SES`)** | Không tách riêng | Không tách riêng | Chưa tách trong báo cáo KTXH 11M/2026 | `NULL` | Giữ `NULL` kèm trạng thái `MISSING_OFFICIAL_PUBLICATION` |

### Điểm nhấn Số liệu Thực tế (2022–2025 Prel.):
- **Ngô:** Năm `2025 (Prel.)`, Gia Lai đạt **`38,100 ha`**, năng suất `55.9 tạ/ha`, sản lượng `212,600 tấn`; Bình Định đạt **`8,600 ha`**, `63.0 tạ/ha`, `54,500 tấn` (tổng cộng trước sáp nhập `46,700 ha` — khớp sát với ước tính `46,354 ha` giảm `-0.8%` năm 2026!).
- **Lạc:** Bình Định duy trì vùng trọng điểm lớn gấp ~5 lần Gia Lai cũ: năm `2025 (Prel.)`, Bình Định đạt **`11,689 ha` / `48,460 tấn`** (tương đương ~`41.5 tạ/ha` nhờ thâm canh màng phủ & tưới), còn Gia Lai cũ đạt **`2,399 ha` / `4,056 tấn`**. Sau hợp nhất, năm 2026 toàn tỉnh Gia Lai mới đạt **`15,477.8 ha`**.
- **Khoai lang:** Gia Lai cũ giữ quy mô lớn hơn nhiều so với Bình Định: đạt đỉnh **`7,705 ha` / `133,347 tấn`** năm `2024` và **`5,330 ha` / `86,085 tấn`** năm `2025 (Prel.)`, trong khi Bình Định chỉ đạt `168 ha` / `1,045 tấn` năm `2025`.

---

## 3. Cô lập Dữ liệu Tổng hợp Cũ (`UNVERIFIED_LEGACY_SYNTHETIC`)

- Tệp [GiaLai_BinhDinh_Agri_Statistics_2015_2023.csv](file:///D:/BigData/AgriPulse_GiaLai/data/raw/nso/GiaLai_BinhDinh_Agri_Statistics_2015_2023.csv) (`504` dòng, `28` huyện × `9` năm × `2` cây) và bảng [nso_statistics_staging.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/nso_statistics_staging.parquet) được giữ **nguyên vẹn** nhưng gắn nhãn kiểm soát **`UNVERIFIED_LEGACY_SYNTHETIC`** trong [data_catalog.csv](file:///D:/BigData/AgriPulse_GiaLai/data/data_catalog.csv).
- Hai bộ dữ liệu **không trộn lẫn**: bảng mới [nso_statistics_official_multicrop.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/nso_statistics_official_multicrop.parquet) tuân thủ tuyệt đối quy tắc không nội suy ngược cấp tỉnh về cấp huyện.
