# Báo cáo Kiểm thử Website & API (Nhiệm vụ 7 & 8)

**Ngày kiểm thử:** 2026-11-25  
**Môi trường kiểm thử:** Windows 11 Localhost (`http://127.0.0.1:8000`), Python 3.13, FastAPI, Node v24.21 / Vite 5.4 / React 18.

---

## 1. Kiểm thử Tự động Backend, GIS Polygon & Bảo mật (`pytest tests/ -v`)
Toàn bộ **11/11 test case** trong `tests/test_api_and_dss.py` đều **PASSED** (`46.25 s`) trên dữ liệu Serving Layer thật (`22.160` ô lưới & `531.840` kịch bản):
- `test_health_and_summary`: Xác nhận 22.160 ô lưới, `spark_per_request=False`, `profit_forecast_included=False`.
- `test_regions_and_grid_cross_check`: Đối soát khớp 100% điểm Ngô/Lạc giữa API `/api/grid` và `data/serving/recommendations.parquet`.
- `test_detail_climate_suitability_calendar_endpoints`: Kiểm tra 12 tháng kịch bản Ngô/Lạc, lịch thời vụ, trả về HTTP 404 khi mã ô lưới không tồn tại.
- `test_clusters_quality_sources_endpoints`: Xác nhận danh mục `data_catalog.csv`, kết quả audit chất lượng và benchmark.
- `test_dss_recommendations_and_edge_cases`: Kiểm tra `POST /api/recommendations` cho đất chua/dốc cực đoan, ngoài phạm vi Gia Lai (`OUT_OF_BOUNDS`), đất rừng (`RESTRICTED_LAND_USE`), chưa xác minh sử dụng đất (`land_use_verified=False`).
- `test_admin_auth_protection`: Xác nhận `/api/admin/status` trả về HTTP 401 khi chưa xác thực hoặc sai mật khẩu, trả về HTTP 200 khi đăng nhập hợp lệ.
- `test_spa_deep_link_serving`: Xác nhận tải trực tiếp các route con (`/`, `/calendar-climate`, `/bigdata`, `/admin`, `/map`, `/decision`) trả về HTTP 200.
- `test_security_blocks_internal_paths`: Xác nhận chặn HTTP 404 đối với `/.git/HEAD`, `/.git/config`, `/.env`, `/config/settings.json`, `/src/decision_engine/dss_engine.py`, `/data/raw/prices/...`.
- `test_map_geojson_and_12m_details`: Xác nhận `GET /api/map/grid.geojson` (22.160 polygon 1 km), `GET /api/map/details.json` (22.160 × 12 tháng × 2 cây), và `GET /api/map/monthly-summary` (24 dòng).
- `test_polygon_intersection_inside_outside_partial`: Kiểm thử giao cắt Polygon (Shapely UTM 49N `STRtree`) cho cả 3 trường hợp: **nằm trong tỉnh** (`OK`, `coverage >= 99%`, tổng tỷ lệ S1–N ~100%), **ngoài tỉnh** (`OUT_OF_BOUNDS`), và **giao cắt một phần ranh giới** (`PARTIAL_COVERAGE`).
- `test_weather_updater_fallback_when_api_fails`: Xác nhận khi Open-Meteo không kết nối được, script chuyển sang `STALE_FALLBACK`, giữ nguyên 28 file hợp lệ gần nhất và không tạo dữ liệu giả.

---

## 2. Kiểm thử Thời gian Phản hồi API Thực tế (Đo trung vị 5 lần qua FastAPI TestClient)

| Endpoint | HTTP | Dung lượng | Trung vị (ms) |
| :--- | :---: | :---: | :---: |
| `GET /api/health` | 200 | 0.2 KB | **6.08 ms** |
| `GET /api/summary` | 200 | 12.0 KB | **13.06 ms** |
| `GET /api/regions` (Simplified GeoJSON 28 huyện) | 200 | 149.1 KB | **6.64 ms** |
| `GET /api/grid?stride=3&limit=8000` (Toàn tỉnh) | 200 | 3,016.2 KB | **549.77 ms** |
| `GET /api/grid?district_name=Pleiku&stride=1` | 200 | 106.5 KB | **40.53 ms** |
| `GET /api/grid/GL1K_000001` | 200 | 2.1 KB | **5.36 ms** |
| `GET /api/climate/GL1K_000001` | 200 | 7.4 KB | **67.79 ms** |
| `GET /api/suitability/GL1K_000001` | 200 | 9.9 KB | **4.85 ms** |
| `GET /api/calendar/GL1K_000001` | 200 | 14.1 KB | **17.33 ms** |
| `GET /api/clusters` | 200 | 7.6 KB | **55.42 ms** |
| `GET /api/data-quality` | 200 | 8.2 KB | **7.87 ms** |
| `GET /api/data-sources` | 200 | 47.3 KB | **4.55 ms** |
| `POST /api/recommendations` | 200 | 3.3 KB | **44.49 ms** |

---

## 3. Kiểm thử Bộ cập nhật Dự báo Open-Meteo (Live Run)
- Thực thi `python scripts/update_open_meteo_forecast.py`: cập nhật thành công **28/28 trạm** (`FRESH | Version: v2`), lưu SHA256 và timestamp vào `data/raw/open_meteo/forecast_status.json` và `logs/weather_updater.log`.

---

## 4. Kiểm thử Giao diện Thực tế bằng Trình duyệt Chrome (Playwright E2E — Desktop & Mobile)
Thực thi kiểm thử trực tiếp trên trình duyệt Google Chrome thật (`1440×900` Desktop và `390×844` Mobile) đối với giao diện GIS hợp nhất mới tại `http://127.0.0.1:8000` (kết quả lưu tại `reports/07_browser_e2e_results.json`):
- **Trang trung tâm GIS (`/`)**: Tải toàn bộ 22.160 đa giác ô lưới 1 km + 531.840 kịch bản 12 tháng trong **3.66 s**; chuyển đổi mượt mà cây trồng (`maize`/`peanut`), tháng gieo (`1–12`), lớp bản đồ (`suitability`/`ph`/`slope`/`cluster`); **0 lỗi console**, **0 lỗi JS runtime (`page_errors: []`)**, **0 lỗi API**.
- **Tra cứu tọa độ & Ngoài phạm vi**: Nhập `13.98, 108.00` hiển thị đúng kết luận thích nghi & biểu đồ 12 tháng; nhập `21.03, 105.85` (Hà Nội) báo đúng ngoài phạm vi Gia Lai.
- **Vẽ Polygon Leaflet Draw + Phân tích giao cắt**: Vẽ polygon trực tiếp trên bản đồ kích hoạt đúng `POST /api/analyze-polygon`, hiển thị diện tích (`ha`), số ô lưới giao cắt, giá trị trung bình có trọng số diện tích và biểu đồ 12 tháng. (Đã khắc phục triệt để lỗi strict-mode `type is not defined` trong `leaflet-draw` 1.0.4).
- **Trang Lịch Thời vụ & Khí tượng (`/calendar-climate`), Big Data & ML (`/bigdata`), Quản trị (`/admin`)**: Hiển thị đầy đủ biểu đồ Recharts (`18–29` SVG), bảng tổng hợp 531.840 kịch bản, giấy phép GIS và đăng nhập quản trị thành công (`logged_in_ok = true`).
- **Responsive Mobile (`390×844`)**: Không tràn ngang (`horizontal_overflow = false`) và menu điều hướng di động hoạt động ổn định.

---

## 5. Hạng mục Triển khai Tên miền Thật ngoài Localhost
- **Frontend Build**: `tsc && vite build` biên dịch thành công 2.186 module trong **13.65 s** (`dist/index.html`, CSS 20.76 KB, JS 811.85 KB).
- **Docker Compose Config**: Đã kiểm tra cú pháp chuẩn xác với `docker compose config -q` (gồm dịch vụ `agripulse-web`, `weather-updater` chạy chu kỳ 6 giờ, và `caddy` reverse proxy HTTPS). Docker Desktop daemon trên máy trạm hiện đang tắt nên chưa chạy build container tại chỗ.
- **Triển khai VPS & Tên miền Internet thực tế**: Đã hoàn thiện trọn bộ `deployment/Dockerfile`, `deployment/docker-compose.yml`, `deployment/Caddyfile`, `deployment/.env.example`, `.dockerignore` và `deployment/VPS_DEPLOYMENT_GUIDE.md`. Do chưa được cung cấp VPS Ubuntu, tên miền thật và DNS trỏ IP, sản phẩm hiện đang vận hành và kiểm thử ở mức **localhost** (`http://127.0.0.1:8000`), chưa công bố ra Internet.
