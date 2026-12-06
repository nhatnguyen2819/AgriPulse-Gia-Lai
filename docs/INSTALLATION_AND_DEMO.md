# Hướng dẫn Cài đặt, Vận hành Localhost & Kịch bản Demo Bảo vệ Đồ án

## 1. Khởi chạy trên Localhost (Phục vụ Demo & Kiểm thử)

### Bước 1: Cài đặt thư viện Backend & Frontend
```powershell
cd D:\BigData\AgriPulse_GiaLai
python -m pip install -r application\backend\requirements.txt
cd application\frontend
npm install
npm run build
```

### Bước 2: Chạy Kiểm thử Tự động (Pytest)
```powershell
cd D:\BigData\AgriPulse_GiaLai
python -m pytest tests/ -v
```

### Bước 3: Khởi động Website (FastAPI phục vụ cả API + React Frontend đã build)
```powershell
cd D:\BigData\AgriPulse_GiaLai
# Configure MONGODB_URI securely; bootstrap instructions are in API_GUIDE.md.
# Admin login now requires an active MongoDB ADMIN account.
python -m uvicorn application.backend.main:app --host 127.0.0.1 --port 8000
```
Mở trình duyệt tại: `http://127.0.0.1:8000` (hoặc `http://127.0.0.1:8000/api/docs` cho Swagger API).

---

## 2. Kịch bản demo legacy hai cây (giữ để tham khảo, chưa phải nghiệm thu backend đợt 02)

1. **Phần 1 — Nền tảng Hadoop HDFS & Spark Notebooks (3 phút)**:
   - Mở terminal WSL kiểm tra `hdfs dfs -ls /agripulse/` (4 tầng: `raw`, `staging`, `processed`, `serving`).
   - Trình chiếu các notebook chuẩn bài giảng: `02_03_DocDuLieu_Spark_RDD.ipynb` (Lineage Graph), `03_04_TichHop_MaTran_DacTrung_1km.ipynb` (22.160 ô × 47 cột), `04_01_PhanCum_KMeans.ipynb`, và bộ notebook nghiệm thu `06_01` → `06_05` (nhấn mạnh kiểm chứng rò rỉ không gian RF và benchmark trung vị 5 lần chạy).
2. **Phần 2 — Khám phá Website & Bản đồ GIS (4 phút)**:
   - **Trang 1 (Tổng quan)**: Chỉ ra 22.160 ô lưới 1 km, 531.840 kịch bản, chú ý phân biệt độ phân giải hiển thị với độ phân giải nguồn gốc.
   - **Trang 2 (Bản đồ Nông nghiệp)**: Lọc huyện (vd: Chư Sê, Quy Nhơn), chuyển đổi lớp Độ cao / Độ dốc / pH / Cụm sinh thái / Mức phù hợp Ngô-Lạc, nhấp một ô lưới xem bảng thuộc tính và cờ nội suy.
3. **Phần 3 — Thử nghiệm Hệ thống Hỗ trợ Quyết định & Minh bạch Dữ liệu (3 phút)**:
   - **Trang 3 (DSS)**: Nhập ô lưới, thử thay đổi chế độ tưới (`Có tưới` vs `Nhờ nước trời`), thử nhập `pH = 4.2` hoặc `slope = 28°` hoặc `Hiện trạng = Đất rừng` để minh họa cơ chế bảo vệ ràng buộc cứng và từ chối dự báo lợi nhuận chưa kiểm chứng.
   - **Trang 4, 5, 6, 7**: Trình bày lịch thời vụ (phân biệt mô phỏng khí hậu vs lịch Sở NN&PTNT), cảnh báo thời tiết Open-Meteo, kết quả kiểm thử 9 tình huống biên DSS và benchmark Spark.
   - **Trang 8 (Quản trị)**: Đăng nhập xác thực quản trị, kiểm tra log cập nhật Open-Meteo.

## 3. Nghiệm thu backend đợt 02 bằng Swagger

Khởi động uvicorn theo bước 3; cấu hình MONGODB_URI riêng, không in URI.
Không bật bootstrap khi không cần tạo ADMIN. Không có seed/crawler tin tức.
Mở /api/docs, kiểm tra /api/health có dss_data_version riêng forecast_data_version.

POST /api/recommendations, ví dụ dữ liệu Serving thực:
{"grid_id":"GL1K_010778","crop_code":"all","water_regime":"rainfed","sowing_month":1}
Response phải có sáu lựa chọn cây, trạng thái quyết định và bằng chứng nguồn;
không dùng soil override hoặc crop_code=both của API legacy.
GL1K_019476 là ví dụ đất hạn chế: không diễn giải thành khuyến nghị mở rộng.

Đăng ký/đăng nhập tài khoản của mình, Authorize Bearer token trong Swagger.
Tạo vùng bằng GeoJSON nằm trong nghiên cứu; POST /api/analysis-history với
request_id UUID và area_id để lưu snapshot backend. Lập kế hoạch bằng đúng
crop_code, water_regime, sowing_month có bằng chứng trong snapshot đó.
Chỉ chuyển PLANNED khi calendar đã VERIFIED và vùng đủ điều kiện.
Đối chiếu quyền tài khoản, replay request_id và expected_version theo API_GUIDE.md.

Bộ kiểm thử có ghi Atlas chỉ chạy khi được chủ sở hữu cho phép rõ ràng:
AGRIPULSE_AUTH_WRITE_TEST_APPROVED=true; AGRIPULSE_BOOTSTRAP_ADMIN=false.
Dùng py -3.13 -B -m pytest tests/test_api_and_dss.py -p no:cacheprovider -v
và -k "not weather_refresh_endpoint_real_provider" nếu không cho phép cập nhật
thời tiết thật trong lượt đó. Không bật quyền ghi mặc định trong môi trường chung.
Không đưa dữ liệu kiểm thử hoặc credentials vào tài liệu/screenshot.

## 4. Backend đợt 04 — kiểm tra trước demo

Khởi động HDFS hiện có trong WSL, không format:
wsl -d Ubuntu -- /home/nguyen/bigdata/hadoop/sbin/start-dfs.sh
Giữ một phiên WSL hoạt động. Kiểm tra jps, hdfs dfsadmin -report, safemode get
và hdfs dfs -test -e /agripulse/multicrop/dss. Đợi block report/safe mode tự
ổn định; không dùng format hoặc xóa storage để chữa lỗi. Nếu truy cập từ
Windows, lấy IP WSL hiện tại; không cố định IP từ phiên trước.

Chạy backend một worker, bind 127.0.0.1 theo phần khởi động; xem Swagger.
Kiểm tra /api/health (Serving/liveness), /api/news/status và ADMIN overview.
Sai grid ID phải trả 422, ID đúng mẫu nhưng không có trả 404.
Pagination tối đa page 10.000; polygon trên 100 km² chỉ hai job đồng thời,
429 LARGE_POLYGON_BUSY yêu cầu chờ thay vì gửi lại hàng loạt.

Dockerfile đã bổ sung ba metadata artifact cần cho startup. Cần bật Docker
daemon và kiểm chứng build/run riêng; docker compose config --quiet chỉ kiểm
tra cấu hình, không chứng minh image chạy. Không chạy đồng thời cron thời tiết
và service weather-updater. Không dùng cấu hình ADMIN/password RAM legacy.

Để chạy bộ test đã được chủ sở hữu cho phép:
AGRIPULSE_AUTH_WRITE_TEST_APPROVED=true (tài khoản/nghiệp vụ tạm agripulse);
AGRIPULSE_HDFS_READ_TEST_APPROVED=true (probe HDFS thật);
AGRIPULSE_NEWS_LIVE_TEST_APPROVED=false (không gọi RSS trong regression).
Không bật weather live nếu không cần cập nhật 28 điểm.
Không stress Atlas dùng chung; benchmark public và kiểm thử A/B là hai phạm vi
khác nhau. Tài khoản thử phải được dọn đúng ID, không động tới dữ liệu có trước.

## 5. Cập nhật vận hành đợt 04B

Docker build/run đã được kiểm chứng trên Docker Desktop; không còn chỉ là kiểm
tra Dockerfile tĩnh. Image kiểm thử dùng Python 3.11.18, PyMongo 4.20.2 và một
worker. Không COPY .runtime, credentials hoặc .env. Truyền MONGODB_URI chỉ bằng
môi trường runtime hoặc secret của hạ tầng; không đặt URI trực tiếp vào lệnh,
ảnh chụp, log hay image. Không bật bootstrap ADMIN khi đã có tài khoản hợp lệ.

Để ADMIN overview kiểm tra HDFS từ Linux container, cấu hình tùy chọn
AGRIPULSE_HDFS_WEB_URL là base URL NameNode HTTP nội bộ, không có path/userinfo.
Docker Desktop: http://host.docker.internal:9870. Linux/VPS: hostname nội bộ
phù hợp với hạ tầng; không dùng hostname Desktop nếu chưa kiểm tra.
Không public port NameNode, không đưa URL từ người dùng vào cấu hình này.
Không cấu hình thì Windows tiếp tục dùng CLI WSL. Một worker là bắt buộc với
cache/scheduler/rate limit hiện tại; không tự nhân bản container backend.

HDFS đã có đủ 528 file model không ẩn, khớp Local, nạp 25 pipeline registry.
Tiếp tục giữ phiên WSL hoạt động, không format storage. Một DataNode không cung
cấp HA và có under-replicated blocks; không diễn giải path readable là HA PASS.

Khi kiểm thử Atlas, chỉ dùng tài khoản/vùng/snapshot/kế hoạch tạm đã được chủ
sở hữu cho phép; dọn đúng ID đã tạo, tuyệt đối không clear collection.
Kết quả đợt 04B và giới hạn tải ở docs/API_GUIDE.md. Không dùng notebook sửa
tương quan thành số in sẵn làm minh chứng tính toán khi chưa được rà soát.
