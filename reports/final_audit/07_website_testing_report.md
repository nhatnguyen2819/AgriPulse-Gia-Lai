# Báo cáo Giai đoạn 6 & 7: Kiểm thử Tự động, Đánh giá Serving Layer & Triển khai Website (`06_01` – `06_05` + Web E2E)

**Ngày kiểm chứng:** 02/12/2026  
**Kiến trúc triển khai:** FastAPI + Uvicorn Backend (`application/backend/main.py`, đọc sẵn Serving Layer từ RAM, `spark_per_request: false`) phục vụ React/Vite/MapLibre/Recharts SPA (`application/frontend/dist`).  
**Trạng thái kiểm chứng:** **5/5 notebooks Giai đoạn 6 PASS**, **`11/11` `pytest` PASS** (`39.60s`), **`15/15` API benchmarks PASS**, **5/5 route trình duyệt Chrome E2E không lỗi console/page**.

---

## Phần A. Tóm tắt 10 Điểm Các Notebook Nghiệm thu Giai đoạn 6 (`06_01` – `06_05`)

| Notebook | Mục tiêu & Thao tác thực hiện | Công cụ / Lý thuyết | Kết quả thực tế & Minh chứng |
|---|---|---|---|
| `06_01_DanhGiaChatLuongDuLieu.ipynb` (`29.614s`, PASS) | Kiểm toán 29 notebook đầu, đọc Gold Matrix `22,160 × 47` trên HDFS, đối soát GAEZ v4 vs v5, thống kê missing/winsorized/nước/dốc. | PySpark 4.2.0 (`groupBy`, `min`, `max`, `avg`) | Xác nhận `FAO GAEZ v5` (`N=275, S2=5033, S3=16852`); `elev_imputed=21`, `soil_imputed=496`, `ph_winsorized=77`, `ph_raw_min=5.20`, `reliability_mean=0.9939`, `elev<0=38`, `slope>25=157`. [06_01](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/06_01_DanhGiaChatLuongDuLieu.txt) |
| `06_02_DanhGiaKetQuaKhuyenNghi.ipynb` (`157.848s`, PASS) | Kiểm tra khóa 3 chiều `(grid_id, crop_id, sowing_month)` trên `531,840` kịch bản, chạy kiểm thử rò rỉ không gian RF (`Spatial Block 6 huyện`), loại bỏ dự báo lợi nhuận. | PySpark `unionByName`, `left_anti`, `RandomForestRegressor` (*Bài 7*) | `dup_keys=0`, `missing_combos=0`; Spatial Block RF Ngô `R²=0.5298`, Lạc `R²=0.4420`; `soil_ph < 5.0 = 0`; loại bỏ `cost_per_ha_vnd` giả định. [06_02](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/06_02_DanhGiaKetQuaKhuyenNghi.txt) |
| `06_03_Benchmark_Hadoop_Spark.ipynb` (`231.177s`, PASS) | Benchmark 5 lần chạy `Spark RDD` vs `DataFrame DSL` vs `Spark SQL` trên `531,840` kịch bản cache; đo đọc Parquet HDFS vs Local. | PySpark 4.2.0 Catalyst + Tungsten | Median: `RDD = 28.9775s`, `DataFrame = 0.2520s` (~115x), `SQL = 0.2502s` (~116x); `HDFS = 0.3053s` (lần 1 JIT `10.94s`), `Local = 0.2044s`. [06_03](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/06_03_Benchmark_Hadoop_Spark.txt) |
| `06_04_KiemThu_DSS.ipynb` (`1.582s`, PASS) | Chạy 9 kịch bản biên thực tế trên `dss_engine.py`: pH=4.2 (`N`), slope=28.5° (`N`), thiếu pH (`INSUFFICIENT_DATA`), tháng 12 không tưới, mưa 7 ngày 185mm (`S2`), forecast quá hạn 126h, tọa độ Hà Nội (`OUT_OF_BOUNDS`), mặt nước -6m (`RESTRICTED_LAND_USE`), `land_use=unknown`. | `src/decision_engine/dss_engine.py` | **Đạt 9/9 ca kiểm thử biên DSS (`True`)**. [06_04](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/06_04_KiemThu_DSS.txt) |
| `06_05_XuatDuLieu_Website.ipynb` (`54.445s`, PASS) | Làm gọn GeoJSON huyện (`458.1 KB -> 160.0 KB`, giảm `65.1%`), xuất `recommendations_web.parquet` (`799.8 KB`), `grid_1km_web.geojson.gz` (`0.51 MB`), `details_12m.json.gz` (`1.45 MB`), `clusters_summary.json`, `districts_summary_clean.json` và đồng bộ lên HDFS Serving. | `src/decision_engine/export_serving.py`, `src/notebook_runtime.py` | Xuất đủ `22,160` ô lưới, `28` huyện, `4` cụm sinh thái, `2,058` dòng tổng hợp vùng lên Local + HDFS Serving. [06_05](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/06_05_XuatDuLieu_Website.txt) |

---

## Phần B. Kết quả Chạy Bộ Kiểm thử Tự động (`pytest`) & Build Frontend

### 1. Bộ Kiểm thử Tự động (`pytest tests/ -v`)
Chạy trên bản sao kiểm chứng `.runtime/notebook_audit_workspace` ([website-tests.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/website-tests.txt)):
- **Kết quả:** **`11 passed, 3 warnings in 39.60s`** (0 failed, 0 skipped).
- Danh sách 11 test cases đạt chuẩn:
  1. `test_health_and_summary` — xác nhận `22,160` ô lưới, `/api/health`, `/api/summary`.
  2. `test_regions_and_grid_cross_check` — đối chiếu 28 đơn vị cấp huyện & chi tiết ô lưới.
  3. `test_detail_climate_suitability_calendar_endpoints` — xác thực khí hậu 21 năm, chấm điểm 12 tháng & lịch vụ.
  4. `test_clusters_quality_sources_endpoints` — xác nhận cụm K-Means, chất lượng dữ liệu & metadata 11 nguồn.
  5. `test_dss_recommendations_and_edge_cases` — kiểm tra các biên DSS (`OUT_OF_BOUNDS`, `RESTRICTED_LAND_USE`, tưới/không tưới).
  6. `test_admin_auth_protection` — xác thực bảo vệ endpoint quản trị (401 khi thiếu token, đăng nhập & cập nhật ngưỡng).
  7. `test_spa_deep_link_serving` — phục vụ các route SPA `/map`, `/calendar-climate`, `/bigdata`, `/admin`.
  8. `test_security_blocks_internal_paths` — chặn truy cập file nhạy cảm/đường dẫn nội bộ.
  9. `test_map_geojson_and_12m_details` — kiểm tra `grid_1km_web.geojson.gz` & `details_12m.json.gz`.
  10. `test_polygon_intersection_inside_outside_partial` — kiểm tra giao cắt đa giác người dùng vẽ trên bản đồ (trong tỉnh, ngoài tỉnh, giao một phần).
  11. `test_weather_updater_fallback_when_api_fails` — xác nhận cơ chế dự phòng không sập khi Open-Meteo API lỗi.

### 2. Build Frontend (`npm run build`)
Xác thực độc lập quy trình đóng gói TypeScript + Vite (`tsc` + `vite build`) — xem [frontend-build.log](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/frontend-build.log).

---

## Phần C. Đo Thời gian Phản hồi API Thực tế (15 Endpoints × 5 Lần Gọi)

Backend khởi động trực tiếp qua `uvicorn application.backend.main:app --host 127.0.0.1 --port 8010` ([backend.log](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/backend.log), tải sẵn `22,160` ô vào RAM, trạng thái forecast `EXPIRED` do dữ liệu dự báo lưu cache từ `2026-11-24T23:11:27+00:00` — đúng kịch bản fallback):

| Endpoint API | Expected | Status Codes (5 runs) | Pass | Median (ms) | Min (ms) | Max (ms) | Chức năng kiểm tra |
|---|---:|---|---|---:|---:|---:|---|
| `GET /api/health` | 200 | `[200, 200, 200, 200, 200]` | True | **2.27** | 1.86 | 3.04 | Trạng thái Backend, RAM `22,160` ô |
| `GET /api/summary` | 200 | `[200, 200, 200, 200, 200]` | True | **4.69** | 4.08 | 5.60 | Thống kê toàn tỉnh & phân bố DSS |
| `GET /api/regions` | 200 | `[200, 200, 200, 200, 200]` | True | **2.54** | 1.96 | 2.90 | 28 đơn vị cấp huyện & chỉ số |
| `GET /api/grid?stride=10` | 200 | `[200, 200, 200, 200, 200]` | True | **86.67** | 84.43 | 95.30 | Trả mẫu lớp lưới bản đồ GIS |
| `GET /api/grid/GL1K_000001` | 200 | `[200, 200, 200, 200, 200]` | True | **1.57** | 1.26 | 2.84 | Hồ sơ chi tiết 1 ô lưới |
| `GET /api/climate/GL1K_000001` | 200 | `[200, 200, 200, 200, 200]` | True | **23.98** | 23.25 | 39.42 | Chuẩn khí hậu 12 tháng + forecast 7 ngày |
| `GET /api/calendar/GL1K_000001` | 200 | `[200, 200, 200, 200, 200]` | True | **6.51** | 5.38 | 7.03 | Xếp hạng 12 tháng xuống giống |
| `GET /api/suitability/GL1K_000001` | 200 | `[200, 200, 200, 200, 200]` | True | **1.57** | 1.23 | 1.93 | Điểm thích nghi Ngô & Lạc 12 tháng |
| `GET /api/clusters` | 200 | `[200, 200, 200, 200, 200]` | True | **23.18** | 22.19 | 26.31 | 4 cụm sinh thái & đường Silhouette |
| `GET /api/data-quality` | 200 | `[200, 200, 200, 200, 200]` | True | **2.30** | 2.02 | 4.04 | Chỉ số chất lượng dữ liệu & imputation |
| `GET /api/data-sources` | 200 | `[200, 200, 200, 200, 200]` | True | **1.79** | 1.64 | 2.60 | Provenance 11 nguồn & cảnh báo |
| `GET /api/map/monthly-summary` | 200 | `[200, 200, 200, 200, 200]` | True | **1.33** | 1.16 | 1.43 | Thống kê bản đồ theo tháng |
| `GET /api/admin/status` (không auth) | **401** | `[401, 401, 401, 401, 401]` | True | **1.48** | 1.32 | 1.94 | Bảo vệ xác thực vùng quản trị |
| `POST /api/recommendations` | 200 | `[200, 200, 200, 200, 200]` | True | **14.16** | 13.39 | 16.61 | Đánh giá DSS theo tọa độ thời gian thực |
| `POST /api/analyze-polygon` | 200 | `[200, 200, 200, 200, 200]` | True | **14.38** | 12.45 | 16.46 | Giao cắt đa giác GIS & thống kê vùng |

*(Tất cả 15 endpoint phản hồi dưới **87 ms** ở trung vị; `POST /api/recommendations` và `POST /api/analyze-polygon` chỉ mất ~**14.2–14.4 ms** do dữ liệu Serving được nạp sẵn vào bộ nhớ không chạy lại Spark mỗi request).*

---

## Phần D. Kiểm thử Giao diện Trình duyệt Chrome Thực tế (E2E + Screenshots)

Thực hiện bằng Playwright Chrome trên toàn bộ 5 route + tương tác thực tế ([website-live.json](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/website-live.json)):

| Route / Kịch bản | HTTP | Thời gian tải (s) | SVG / Canvas | Page/Console Errors | Kết quả kiểm chứng trực quan |
|---|---:|---:|---|---|---|
| `/` & `/map` (Desktop) | 200 | 2.71s / 2.23s | 16 SVG, **1 Canvas** (MapLibre WebGL) | `[]` (0 lỗi) | Bản đồ 22,160 ô lưới, thanh lọc cây/tháng, bộ chọn tọa độ & vẽ đa giác hiển thị sắc nét. |
| Tra cứu DSS tọa độ (`13.98, 108.00`) | 200 | — | — | `[]` | Trả đúng mã ô `GL1K_*` trên giao diện (`interactive_dss_body_has_gl1k: true`), hiển thị điểm SI, cảnh báo & yếu tố giới hạn. |
| `/calendar-climate` | 200 | 2.00s | 20 SVG | `[]` | Biểu đồ nhiệt độ/lượng mưa 12 tháng, phân vùng lịch vụ & cảnh báo forecast 7 ngày hoạt động đầy đủ. |
| `/bigdata` | 200 | 2.01s | 30 SVG | `[]` | Đồ thị Spark Benchmark, K-Means Silhouette, RF Feature Importance & Rò rỉ không gian hiển thị chuẩn. **Phát hiện 1 lỗi chữ cứng (xem mục dưới).** |
| `/admin` + Đăng nhập Quản trị | 200 | 1.87s | 8 SVG | `[]` | Form đăng nhập khóa chặt khi chưa có token; đăng nhập thực tế thành công (`admin_login_ok: true`), hiển thị bảng ngưỡng DSS & log hệ thống. |
| Mobile `390×844` (`/`) | 200 | — | — | `[]` | Bố cục co giãn tốt, **không tràn khung ngang (`mobile_overflow: false`)**. |

### Lỗi / Sai lệch Phát hiện trên Frontend Cần Ghi nhận Trung thực
- Tại tệp [BigDataPage.tsx](file:///D:/BigData/AgriPulse_GiaLai/application/frontend/src/pages/BigDataPage.tsx#L101) (dòng `100–102`): phần chú thích văn bản đang viết cứng giá trị của đợt chạy cũ:
  > `K=4 đạt đỉnh Silhouette 0.3994 (vượt trội Bisecting K-Means: 0.2730).`
  trong khi biểu đồ `LineChart` ngay bên dưới lấy dữ liệu động từ API `/api/clusters` đã hiển thị đỉnh mới **`0.4678`** tại `k=4` (và `0.5002` tại `k=6`). Cần cập nhật chuỗi text tĩnh này ở [BigDataPage.tsx](file:///D:/BigData/AgriPulse_GiaLai/application/frontend/src/pages/BigDataPage.tsx#L101) thành đọc động từ `clusters.kmeans_evaluation` trong bản sửa tiếp theo.

### Ảnh chụp Màn hình Thực tế

| Trang chủ & Bản đồ GIS (`/`) | Kết quả tra cứu DSS (`13.98, 108.00`) |
|---|---|
| ![Home Map](screenshots/home.png) | ![DSS Lookup](screenshots/home_dss_lookup.png) |

| Lịch Thời vụ & Khí hậu (`/calendar-climate`) | Tổng quan Big Data & ML (`/bigdata`) |
|---|---|
| ![Calendar Climate](screenshots/calendar-climate.png) | ![BigData](screenshots/bigdata.png) |

| Trang Quản trị đã đăng nhập (`/admin`) | Giao diện Mobile `390×844` |
|---|---|
| ![Admin Logged In](screenshots/admin_logged_in.png) | ![Mobile Home](screenshots/mobile_home.png) |
