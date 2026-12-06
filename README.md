# AgriPulse Gia Lai — Hệ thống Hỗ trợ Quyết định Trồng trọt Đa nguồn

> **Đề tài:** Hệ thống hỗ trợ quyết định trồng trọt tại tỉnh Gia Lai dựa trên phân tích dữ liệu lớn đa nguồn (AgriPulse Gia Lai)  
> **Phạm vi địa lý:** Tỉnh Gia Lai mở rộng (bao gồm địa bàn Gia Lai & Bình Định trước sáp nhập, 28 đơn vị hành chính cấp huyện, 21.605,11 km², 22.160 ô lưới 1 km).  
> **Backend DSS hiện hành:** MZE, GRD, GRM, SES, SPO, SOY; rainfed/irrigated. Nghiên cứu và giao diện Ngô–Lạc legacy bên dưới được giữ để tái lập, chưa phải giao diện sáu cây.

---

## 1. Kiến trúc 4 Tầng & Công nghệ Sử dụng
- **Big Data Batch & Lakehouse:** Hadoop HDFS (`/agripulse/raw`, `/staging`, `/processed`, `/serving`) + Apache Spark (RDD, DataFrame DSL, SparkSQL, Spark MLlib). Tài liệu học phần trong `documents/course_materials/` chỉ là tài liệu local và không được phân phối trong repository.
- **Serving Layer:** Parquet tối ưu (`recommendations_web.parquet`, `crop_suitability.parquet`, `planting_calendar.parquet`, `data_quality.parquet`), Simplified GeoJSON (`gialai_districts_simplified.geojson`) và JSON thống kê kiểm chứng.
- **Backend API (`application/backend/`):** FastAPI + Pydantic + OpenAPI (`/api/docs`), nạp Serving Layer vào bộ nhớ lúc khởi động (không chạy Spark Job cho từng HTTP request).
- **Frontend Web GIS (`application/frontend/`):** React 18 + TypeScript + Tailwind CSS + Leaflet Canvas GIS + Recharts (8 trang chức năng đầy đủ).
- **Triển khai Internet (`deployment/`):** Docker multi-stage, Docker Compose, Caddy reverse proxy (HTTPS TLS tự động), `.env.example` và hướng dẫn VPS Ubuntu.

---

## 2. Danh mục 34 Jupyter Notebooks (6 Giai đoạn)
1. **Giai đoạn 1 — Thu thập & Kiểm kê (`notebooks/01_data_collection/`):** `01_00` → `01_11` (12 notebooks: NASA POWER MERRA-2, Open-Meteo Historical/Forecast, GADM/geoBoundaries, Lưới 1km UTM49N, DEM 30m, SoilGrids 250m, FAO GAEZ v5, NSO, Khuyến nông WASI/ASISOV, Giá nông sản tham khảo, Hạ tầng OSM).
2. **Giai đoạn 2 — Lưu trữ Hadoop HDFS (`notebooks/02_hadoop_storage/`):** `02_01` → `02_04` (4 notebooks: HDFS check, ingest đa tầng, Spark RDD, Spark DataFrame/Catalyst).
3. **Giai đoạn 3 — Chuẩn bị Dữ liệu (`notebooks/03_data_preparation/`):** `03_01` → `03_04` (4 notebooks: Làm sạch IQR/Winsorization, Khám phá tương quan, Chuẩn hóa MinMax/Z-Score, Tích hợp Gold Matrix 22.160 × 47).
4. **Giai đoạn 4 — Machine Learning (`notebooks/04_machine_learning/`):** `04_01` → `04_04` (4 notebooks: K-Means k=4, Đánh giá cụm, Chu kỳ khí hậu 4 tháng, Random Forest xấp xỉ năng suất tiềm năng GAEZ v5).
5. **Giai đoạn 5 — Hỗ trợ Quyết định (`notebooks/05_decision_support/`):** `05_01` → `05_05` (5 notebooks: Quy tắc nông học FAO/TCVN, Đánh giá 265.920 kịch bản Ngô, 265.920 kịch bản Lạc, Xếp hạng lịch thời vụ, Tổng hợp DSS).
6. **Giai đoạn 6 — Nghiệm thu, Kiểm thử & Xuất bản Web (`notebooks/06_evaluation/`):** `06_01` → `06_05` (5 notebooks: Đánh giá chất lượng & GAEZ v4/v5, Kiểm tra rò rỉ không gian RF & 531.840 tổ hợp, Benchmark trung vị 5 lần chạy, Kiểm thử 9 tình huống biên DSS, Xuất Simplified GeoJSON & Serving Web).

---

## 3. Khởi chạy Nhanh trên Localhost & Kiểm thử

```powershell
# 1. Chạy kiểm thử tự động (API, DSS edge cases, SPA, Weather fallback)
cd D:\BigData\AgriPulse_GiaLai
python -m pytest tests/ -v

# 2. Build Frontend (nếu chỉnh sửa mã nguồn React)
cd application\frontend
npm install
npm run build

# 3. Khởi động Website (FastAPI + React Static)
cd D:\BigData\AgriPulse_GiaLai
# Configure MONGODB_URI securely; use an active MongoDB ADMIN account.
# Controlled first-admin bootstrap is documented in docs/API_GUIDE.md.
python -m uvicorn application.backend.main:app --host 127.0.0.1 --port 8000
```
Truy cập Website tại `http://127.0.0.1:8000` và tài liệu Swagger API tại `http://127.0.0.1:8000/api/docs`.

---

## 4. Checkout công khai: cài đặt, cấu hình và dữ liệu

### Công nghệ và cấu trúc chính

AgriPulse Gia Lai là đề tài hỗ trợ quyết định trồng trọt đa nguồn: Hadoop HDFS lưu trữ các tầng dữ liệu; Apache Spark xử lý batch và Machine Learning; GIS quản lý lưới không gian; DSS tạo khuyến nghị; FastAPI cung cấp API; React, TypeScript, Vite và Tailwind CSS tạo giao diện; MongoDB lưu tài khoản và nghiệp vụ. Hệ thống có hai vai trò `USER` và `ADMIN`; quyền `ADMIN` không được tự cấp cho tài khoản đăng ký.

- `application/backend/`: API FastAPI, xác thực và nghiệp vụ.
- `application/frontend/`: giao diện React/TypeScript.
- `config/`: metadata nguồn và mẫu cài đặt không chứa thông tin máy cá nhân.
- `data/`, `models/`: dữ liệu nghiên cứu, sản phẩm trung gian và artifact ML.
- `notebooks/`: quy trình thu thập, HDFS/Spark, phân tích, ML, DSS và đánh giá.
- `reports/`, `docs/`: báo cáo và tài liệu kỹ thuật.
- `scripts/`, `src/`, `tests/`: công cụ, runtime notebook và kiểm thử.
- `deployment/`: Docker, Caddy và hướng dẫn triển khai.

Yêu cầu môi trường: Python 3.11 trở lên, OpenJDK 17 cho Spark/Hadoop, Node.js 20 cho frontend, và một MongoDB được quản trị riêng. Tạo virtual environment và cài dependencies:

```powershell
cd D:\BigData\AgriPulse_GiaLai
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r application\backend\requirements.txt
```

Chạy backend trong một terminal sau khi chuẩn bị dữ liệu/model và cấu hình MongoDB:

```powershell
cd D:\BigData\AgriPulse_GiaLai
Copy-Item deployment\.env.example deployment\.env
# Điền cấu hình cần thiết trong deployment\.env cục bộ; không commit file này.
python -m uvicorn application.backend.main:app --host 127.0.0.1 --port 8000
```

Chạy frontend trong terminal khác:

```powershell
cd D:\BigData\AgriPulse_GiaLai\application\frontend
npm install
npm run dev -- --host 127.0.0.1
```

Để backend phục vụ bản frontend đã build, chạy `npm run build` trong `application\frontend`, rồi khởi động lại backend. Cấu hình MongoDB bằng `MONGODB_URI` trong biến môi trường hoặc tệp local `deployment\.env`. Chỉ bật bootstrap ADMIN khi chủ sở hữu chủ động cấu hình các biến `AGRIPULSE_BOOTSTRAP_ADMIN_*`; tắt bootstrap sau khi tạo tài khoản. Không ghi URI, mật khẩu, token hoặc dữ liệu tài khoản vào README, notebook, log hay ảnh chụp.

### Dữ liệu và model được lưu trữ

Repository lưu các source, notebook và output hiện có, báo cáo, model registry/artifact, cùng các file dữ liệu trong `data/raw/`, `data/reference/`, `data/staging/`, `data/cleaned/`, `data/processed/` và `data/serving/` khi nội dung được phép phân phối. File `data/reference/AgriPulse_Maize_Demo_1km_v2.csv` vượt 100 MiB và được lưu bằng Git LFS; cần Git LFS để tải nội dung đầy đủ. LFS sử dụng hạn mức lưu trữ/băng thông của chủ repository.

Không phân phối credentials, file `.env` thật, dữ liệu cá nhân, runtime/cache hoặc tài liệu chưa có quyền phân phối. Bản chụp HTML/PDF nguồn bên ngoài và tài liệu nguồn không có điều khoản tái phân phối rõ ràng bị loại khỏi Git. Dữ liệu ranh giới/lưới GADM và các file hình học phát sinh trực tiếp bị loại vì giấy phép GADM không cho tái phân phối nếu chưa được cho phép. Tham khảo `config/sources.json` và `data/data_catalog.csv` để biết nguồn; tải lại các thành phần bị loại trực tiếp từ nhà cung cấp và tuân thủ điều khoản hiện hành. Không xóa hay sửa dữ liệu local khi tạo bản sao lưu repository.

`atlas-credentials.env`, `.env` thật, log, cache/runtime, `config/settings.json` chứa đường dẫn máy local và PDFs trong `documents/course_materials/` đều không được đưa lên GitHub. Nếu cần metadata cài đặt, sao chép `config/settings.example.json` thành `config/settings.json` và điều chỉnh trên máy local. Tự lấy tài liệu học phần từ nguồn được cấp phép; repository không phân phối các tài liệu đó.

### Trạng thái phát triển và giới hạn

Đây là đề tài/prototype đang phát triển, **không tuyên bố production-ready**. Tài liệu dự án ghi nhận backend đã được kiểm thử theo từng đợt và Docker build/run đã được thực hiện, nhưng điều đó không thay thế nghiệm thu triển khai cho môi trường mới. Frontend hiện vẫn là giao diện legacy Ngô–Lạc, chưa được chuyển đổi/nghiệm thu cho DSS sáu cây và News Feed. Chưa xác nhận tải 100 người dùng đã xác thực; HDFS không có HA và yêu cầu phục hồi dữ liệu/runtime riêng. Tuân thủ giấy phép nguồn tin/dữ liệu và xác minh cấu hình bảo mật trước mọi triển khai.

## 5. Tài liệu Chi tiết & Báo cáo
- [Tài liệu bàn giao tổng thể (Bảng dữ liệu, 34 Notebook & Kịch bản Demo)](docs/HANDOVER_REPORT.md)
- [Kiến trúc hệ thống](docs/ARCHITECTURE.md)
- [Tài liệu API](docs/API_GUIDE.md)
- [Hướng dẫn cài đặt & Kịch bản Demo](docs/INSTALLATION_AND_DEMO.md)
- [Hướng dẫn triển khai VPS Ubuntu + Tên miền HTTPS](deployment/VPS_DEPLOYMENT_GUIDE.md)
- [Báo cáo nghiệm thu Giai đoạn 6](reports/06_evaluation_report.md)
- [Báo cáo kiểm thử Website & API](reports/07_website_testing_report.md)

## Backend đợt 02

Đã bổ sung multicrop Serving và nghiệp vụ cá nhân trong application/backend:
vùng canh tác, snapshot phân tích, kế hoạch có bằng chứng, phản hồi và quản trị.
Database agripulse gồm bảy collection nghiệp vụ; phiên độc lập và quyền USER/ADMIN.
Không lưu tin tức, không sửa Hadoop/Spark/mô hình hoặc notebook nghiên cứu.

API chính: /api/recommendations, /api/analyze-polygon, /api/calendar/{grid_id},
/api/rotations/{grid_id}, /api/metrics, /api/farm-areas, /api/analysis-history,
/api/cultivation-plans, /api/feedbacks. Hợp đồng và giới hạn: docs/API_GUIDE.md.
Swagger tại /api/docs. Không fallback sang DSS hai cây nếu thiếu bảng multicrop.
Serving được nạp khi khởi động; muốn kích hoạt bộ Serving mới phải khởi động lại
backend có kiểm soát. Snapshot cũ vẫn bất biến.

Giao diện hiện tại và kịch bản demo legacy chưa được chuyển sang API sáu cây.
Đợt này chỉ nghiệm thu backend, không nghiệm thu frontend hoặc phân hệ tin tức.

## Backend đợt 03 — News Feed

RSS Trồng trọt chính thức của Báo Nông nghiệp và Môi trường → chuẩn hóa metadata
→ cache RAM tối đa 15 bài → /api/news. Cập nhật nền mỗi 60 phút và endpoint
ADMIN /api/admin/news/refresh dùng chung khóa/cooldown. /api/news/status cho
biết lần thử, lần thành công, lần kế tiếp và trạng thái FRESH/STALE/UNAVAILABLE.
Không cào toàn văn, không lưu bài viết vào MongoDB hoặc file cache.
Ảnh trả null vì chưa xác nhận quyền sử dụng riêng.

Cấu hình mẫu: NEWS_REFRESH_INTERVAL_MINUTES=60, NEWS_MAX_ARTICLES=15.
Chạy một worker (Dockerfile đã chỉnh về 1); không nhân bản tác vụ RSS bằng nhiều
worker/replica. Điều khoản nguồn chỉ cho cá nhân/tổ chức phi lợi nhuận, có ghi
nguồn; xem docs/API_GUIDE.md trước khi dùng thương mại.
Không có giao diện tin tức mới trong đợt này. HDFS vẫn là giới hạn đợt 04.

## Đợt 04 — Kiểm toán backend

HDFS đã khởi động lại không format; dữ liệu multicrop DSS/staging/processed,
landcover và hai lớp hình học đã đối chiếu hash thật. Kho HDFS còn thiếu 523
file pipeline model so với Local; không tự ghi đè dữ liệu nghiên cứu.
Backend đã bổ sung success schema cho các operation còn thiếu, sửa grid ID sai
gây 500, giới hạn pagination, cache Serving có giới hạn và bảo vệ tác vụ polygon
lớn. Kết quả nghiên cứu và dữ liệu nguồn giữ nguyên.

Đã đo public HTTP local ở 10/25/50/100 client ảo, tách khỏi tải đăng nhập/ghi
Atlas. Mức 50/100 chưa đạt toàn bộ mục tiêu p95 500 ms; không tuyên bố đáp ứng
100 người dùng đăng nhập. Giữ một worker; số đo và hợp đồng Frontend tại
docs/API_GUIDE.md. Docker còn cần daemon/build/run thực tế để nghiệm thu.
Token chỉ giữ RAM ở frontend hiện có; reload cần đăng nhập lại, không chuyển
token sang localStorage. Chưa phát triển Frontend trong đợt này.

## Đợt 04B — kết quả bổ sung

Đã đồng bộ 523 file pipeline còn thiếu lên HDFS (528/528 khớp SHA-256) và
nạp 25/25 pipeline được registry tham chiếu, không huấn luyện lại.
Dockerfile chính thức đã build/run thực tế: health, DSS, auth, news và OpenAPI
59 operation hoạt động. ADMIN HDFS monitor hỗ trợ base URL NameNode nội bộ
qua AGRIPULSE_HDFS_WEB_URL; xem deployment/.env.example và docs/API_GUIDE.md.

Hồi quy 30 PASS, 0 FAIL, 1 SKIP, 1 deselected. Kịch bản Atlas được phép đã kiểm
tra hai USER đồng thời, owner scope, snapshot/replay và session độc lập; chưa
kiểm chứng 100 người dùng xác thực. Không phát triển Frontend trong đợt này.

Đã khoanh vùng chính xác ba notebook khác baseline đầu đợt 04, bao gồm code
tương quan được thay bằng số in sẵn trong 03_02 cell 8. Notebook không bị sửa
hoặc khôi phục trong đợt 04B; cần chủ dự án rà soát phần minh chứng học thuật.
Chi tiết, số liệu và giới hạn nghiệm thu được giữ trong docs/API_GUIDE.md.
