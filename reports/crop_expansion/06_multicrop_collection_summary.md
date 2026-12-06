# Báo cáo Tổng kết Giai đoạn Thu thập & Tổ chức Dữ liệu Mở rộng 6 Cây trồng – AgriPulse Gia Lai

**Ngày hoàn thành:** 03/12/2026  
**Phạm vi:** Mở rộng tầng thu thập và chuẩn hóa dữ liệu thô/trung gian (`Raw` & `Staging`) cho **6 cây trồng** (`MZE`, `GRD`, `GRM`, `SES`, `SPO`, `SOY`); không chạy lại ML, không chạy DSS 12 tháng mới và không thay đổi tầng `Serving`/Website.

---

## 1. Tóm tắt Kết quả Đạt được

1. **Sao lưu an toàn trước khi thay đổi:** Lưu trữ đầy đủ metadata trước khi chỉnh sửa tại `.runtime/backups/pre_multicrop_20261203/`.
2. **Xác thực danh mục FAO GAEZ v5 & Thu thập đủ 36 raster GeoTIFF (`100%`):**
   - Kiểm chứng trực tiếp từ `_readme_RES05.xlsx` và các Phụ lục 4-1/4-2/4-3/4-6 rằng mã `GRM` (*Gram*) trong Module V tương ứng chính xác với **Green gram (*Vigna radiata* – Đậu xanh)**.
   - Tải mới **24 raster GAEZ v5** cho `GRM`, `SES`, `SPO`, `SOY` (HTTP `200`, xác thực SHA-256 & đọc bằng `rasterio 1.5.2`) kết hợp 12 raster gốc của `MZE`, `GRD` -> **36 raster (`74.32 MB`)**.
   - Trích xuất 22.160 ô lưới 1 km bằng `rasterio` thành bảng [gaez_multicrop_1km_staging.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/gaez_multicrop_1km_staging.parquet) (**`265,920` dòng × `18` cột**, `0` khóa trùng, `left_anti = 0` với lưới 1 km, `312` pixel GAEZ 5-arcmin duy nhất, giữ nguyên `NULL` & `is_nodata` cho `48` ô mặt nước/cấu hình).
3. **Xây dựng Tri thức Sinh thái – Thời vụ – Luân canh có Nguồn trích dẫn:**
   - [crop_requirements_multicrop.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/crop_requirements_multicrop.parquet): **`68` dòng** cho 6 cây từ FAO EcoCrop (`2,568` loài CSV & 6 trang HTML trực tiếp), GAEZ Appendix 4-6, IAS, ASISOV, WASI (`0` dòng thiếu trích dẫn, `NULL` cho các ngưỡng % cơ giới/độ dốc chưa công bố tách riêng).
   - [crop_calendar_multicrop.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/crop_calendar_multicrop.parquet): **`18` dòng** phủ đều 2 tiểu vùng `gialai_highland` (Tây Nguyên) và `binhdinh_coastal` (Duyên hải).
   - [crop_rotation_rules.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/crop_rotation_rules.parquet): **`7` mô hình luân canh** (6 `VERIFIED_LOCAL` gồm `Ngô–Lạc`, `Ngô–Đậu xanh`, `Lạc–Mè`, `Ngô–Đậu tương`, `Khoai lang–Họ đậu`, `Lúa thiếu nước–Mè/Đậu xanh` và 1 `PROPOSED_RESEARCH` 3 vụ).
4. **Thu thập & Kiểm chứng Thống kê Chính thức NSO (2015–2026):**
   - Tải và lưu trực tiếp 5 Niên giám Thống kê Toàn quốc PDF (`2019`, `2021/2020`, `2023`, `2024`, `2025`) và Báo cáo KTXH Gia Lai 11M 2026 HTML -> trích xuất [nso_statistics_official_multicrop.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/nso_statistics_official_multicrop.parquet) (**`99` dòng**).
   - Cô lập tệp tổng hợp cũ [GiaLai_BinhDinh_Agri_Statistics_2015_2023.csv](file:///D:/BigData/AgriPulse_GiaLai/data/raw/nso/GiaLai_BinhDinh_Agri_Statistics_2015_2023.csv) (`UNVERIFIED_LEGACY_SYNTHETIC`), không phân bổ bịa cấp huyện và không lấy tổng nhóm `Cây đậu các loại` (`22,261.4 ha`) gán cho Đậu xanh.
5. **Thực thi Notebook & Đồng bộ HDFS:**
   - Thực thi hoàn chỉnh **5/5 notebook** ([01_12](file:///D:/BigData/AgriPulse_GiaLai/notebooks/01_data_collection/01_12_ThuThap_GAEZ_MoRong.ipynb) đến [01_16](file:///D:/BigData/AgriPulse_GiaLai/notebooks/01_data_collection/01_16_KiemKeDuLieu_DaCayTrong.ipynb)) với **`0` lỗi**.
   - Đồng bộ Raw (`163.4 MB`) và 5 bảng Staging mới lên Hadoop HDFS (`/agripulse/raw`, `/agripulse/staging` = `14.3 MB`), đọc ngược bằng Spark khớp `100%` số dòng; bảo toàn `/agripulse/serving` (`5.7 MB`) và toàn bộ [data/serving/](file:///D:/BigData/AgriPulse_GiaLai/data/serving/).
   - Cập nhật đồng bộ [config/sources.json](file:///D:/BigData/AgriPulse_GiaLai/config/sources.json) và [data/data_catalog.csv](file:///D:/BigData/AgriPulse_GiaLai/data/data_catalog.csv) (`48` mục).

---

## 2. Danh mục 12 Sản phẩm Báo cáo Đã Bàn giao tại `reports/crop_expansion/`

1. [01_gaez_download_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/01_gaez_download_report.md)
2. [02_crop_requirements_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/02_crop_requirements_report.md)
3. [03_crop_calendar_rotation_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/03_crop_calendar_rotation_report.md)
4. [04_agricultural_statistics_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/04_agricultural_statistics_report.md)
5. [05_data_quality_inventory_report.md](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/05_data_quality_inventory_report.md)
6. [06_multicrop_collection_summary.md](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/06_multicrop_collection_summary.md)
7. [gaez_download_manifest.json](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/gaez_download_manifest.json)
8. [crop_data_availability.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/crop_data_availability.csv)
9. [data_inventory.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/data_inventory.csv)
10. [data_dictionary.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/data_dictionary.csv)
11. [source_registry.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/source_registry.csv)
12. [notebook_execution_report.csv](file:///D:/BigData/AgriPulse_GiaLai/reports/crop_expansion/notebook_execution_report.csv)

---

## 3. Khoảng trống Cần Lưu ý Khi Mở rộng Mô hình Ở Giai đoạn Tiếp theo

- **Thống kê đối chứng cấp huyện & 3 cây mới:** Để hiệu chỉnh hay kiểm chứng sản xuất thực địa cho Đậu xanh (`GRM`), Mè (`SES`), Đậu tương (`SOY`) ở cấp huyện sau sáp nhập, cần xin trích lục biểu số liệu nội bộ từ Chi cục Trồng trọt & Bảo vệ thực vật hoặc Niên giám Thống kê riêng của từng tỉnh trước sáp nhập.
- **Ngưỡng cơ giới/độ dốc chi tiết cho DSS 4 cây mới:** Khi mở rộng công cụ DSS chấm điểm 12 tháng sang `GRM`, `SES`, `SPO`, `SOY`, cần chuyên gia nông học địa phương hiệu chuẩn thêm bảng trọng số % sét/cát và độ dốc tối đa từ khung định tính FAO EcoCrop/GAEZ Module IV sang thang điểm `S1/S2/S3/N`.
