# Tài liệu API Hệ thống AgriPulse Gia Lai (OpenAPI / FastAPI)

Sau khi khởi chạy Backend (`uvicorn application.backend.main:app --port 8000`), tài liệu tương tác chuẩn Swagger/OpenAPI khả dụng tại:
- Swagger UI: `/api/docs`
- OpenAPI JSON: `/api/openapi.json`

## Danh mục Endpoint chính

| Method | Endpoint | Mô tả |
| :---: | :--- | :--- |
| `GET` | `/api/health` | Kiểm tra trạng thái hệ thống, số ô Serving, độ tươi dự báo Open-Meteo |
| `GET` | `/api/summary` | KPI tổng quan, phân bố hạng FAO, tóm tắt cụm sinh thái & kiểm toán dữ liệu |
| `GET` | `/api/regions` | GeoJSON ranh giới 28 huyện đã đơn giản hóa + thống kê cấp huyện |
| `GET` | `/api/grid` | Truy vấn ô lưới có phân trang, bbox, huyện, cụm, pH và độ dốc |
| `GET` | `/api/grid/{grid_id}` | Chi tiết địa hình, đất (gốc vs nội suy), khí hậu, GAEZ v5, hạ tầng ô lưới |
| `GET` | `/api/climate/{grid_id}` | Chuẩn khí hậu 12 tháng NASA POWER + dự báo 7 ngày Open-Meteo + cảnh báo |
| `GET` | `/api/suitability/{grid_id}` | Kết quả sáu cây từ multicrop Serving, theo water_regime và crop_code |
| `GET` | `/api/calendar/{grid_id}` | Lịch thời vụ mô phỏng khí hậu vs Lịch khuyến nông chính thức địa phương |
| `GET` | `/api/clusters` | Thống kê mô tả, tương quan, Histogram, K-Means, kiểm chứng RF & Benchmark |
| `GET` | `/api/data-quality` | Báo cáo nghiệm thu chất lượng dữ liệu, quy tắc nông học & kết quả kiểm thử DSS |
| `GET` | `/api/data-sources` | Metadata 11 nguồn dữ liệu, Data Catalog và sơ đồ pipeline 6 giai đoạn |
| `POST` | `/api/recommendations` | Đọc DSS sáu cây đã tính trước theo tọa độ/ô lưới, chế độ nước và tháng gieo |
| `POST` | `/api/admin/login` | Đăng nhập quản trị nhận Bearer Token |
| `GET` | `/api/admin/status` | (Yêu cầu Auth) Giám sát trạng thái pipeline và log cập nhật thời tiết |
| `POST` | `/api/admin/refresh-weather` | (Yêu cầu Auth) Kích hoạt cập nhật dự báo Open-Meteo thủ công |

## Đợt 01 — MongoDB, Authentication và Authorization

Backend sử dụng database cố định `agripulse`, không lấy database mặc định từ URI.
Biến `MONGODB_URI` được lấy từ môi trường hoặc tệp cục bộ `atlas-credentials.env`.
Không đưa tệp credentials vào Git, Docker image hoặc phản hồi API.
Python backend cần dependency `pymongo>=4.11,<5` đã khai báo trong requirements.
PyMongo là dependency bắt buộc của backend; không có cơ chế xác thực RAM thay thế.

Bảy collection: users, sessions, farm_areas, analysis_history, cultivation_plans, feedbacks, audit_logs.
Không lưu tin tức trong MongoDB. Không có crawler hoặc tác vụ tin tức được khởi động ở đợt này.
Schema và index được khởi tạo bởi `mongodb.initialize_database()`; không chèn dữ liệu mẫu.
Collection đã tồn tại với validator khác sẽ dừng khởi tạo để được rà soát, không tự ghi đè schema.

| Method | Endpoint | Quyền |
| :---: | :--- | :--- |
| POST | /api/auth/register | Công khai; chỉ tạo USER |
| POST | /api/auth/login | Công khai; username hoặc email |
| GET | /api/auth/me | Phiên hợp lệ, chỉ hồ sơ của mình |
| PATCH | /api/auth/me | Phiên hợp lệ; chỉ display_name, phone, district |
| POST | /api/auth/logout | Thu hồi đúng phiên hiện tại |
| GET | /api/auth/sessions | Chỉ các phiên chưa hết hạn của mình |
| DELETE | /api/auth/sessions/{session_id} | Chỉ thu hồi phiên của mình |
| POST | /api/admin/login | Tài khoản MongoDB đang hoạt động, role ADMIN |
| GET | /api/admin/status | ADMIN |
| POST | /api/admin/refresh-weather | ADMIN; giữ nguyên nghiệp vụ hiện có |

Đăng ký: email, username, password tối thiểu 12 ký tự, display_name tùy chọn.
Client không được truyền role hoặc active. Mật khẩu được băm scrypt với salt riêng.
Đăng nhập trả access_token, token_type, username, expires_in_sec; gửi Bearer token qua HTTPS.
MongoDB chỉ lưu SHA-256 của token; không lưu Bearer token thuần.
Mỗi đăng nhập tạo phiên độc lập có hạn 7 ngày; TTL dọn phiên và backend kiểm tra hạn ở mỗi request.
Role và trạng thái tài khoản được đọc lại từ MongoDB; không tin role hoặc user_id do client cung cấp.
Giới hạn đăng nhập/đăng ký: 10 yêu cầu/phút/IP/tiến trình; chưa phải rate limit phân tán nhiều worker.

Không tự tạo admin, không tự nâng người đăng ký đầu tiên lên ADMIN.
Admin đầu tiên được bootstrap có kiểm soát theo cấu hình bên dưới; không nâng người đăng ký đầu tiên.
AGRIPULSE_ADMIN_PASSWORD và token RAM cũ không còn cấp quyền truy cập.
Frontend hiện có chỉ có trang đăng nhập admin; chưa bổ sung giao diện đăng ký/hồ sơ người dùng.
Nghiệm thu backend ngày 04/12/2026: 12 test PASS, 0 FAIL; một test cập nhật thời tiết được loại khỏi đợt này. Các kịch bản tài khoản tạm chạy trên MongoDB Atlas thật, không dùng database mock; dữ liệu tạo bởi test đã được dọn theo user_id. Đây không phải kiểm thử tải 100 người dùng.


### Hoàn tất cơ chế xác thực đợt 01

- POST /api/auth/change-password: current_password, new_password; bắt buộc Bearer token.
  Mật khẩu mới tối thiểu 12 và tối đa 128 ký tự, phải khác mật khẩu cũ.
  Sau khi đổi, mọi phiên cũ bị vô hiệu hóa; cần đăng nhập lại.
- POST /api/auth/logout-all: vô hiệu hóa mọi phiên của chính tài khoản đang đăng nhập.
- auth_version trên tài khoản và session chặn phiên cũ ngay cả khi có đăng nhập đồng thời với thu hồi.
- Scrypt mới: N=32768, r=8, p=3, salt ngẫu nhiên 16 byte; giới hạn hai tác vụ băm đồng thời.
  Bộ xác minh giữ tương thích hash scrypt cũ, không lưu hoặc log mật khẩu/token thuần.
- OpenAPI dùng HTTPBearer cho các endpoint bảo vệ.
- Frontend tương lai giữ Bearer token trong bộ nhớ của phiên trang, không đưa vào URL,
  localStorage, log hoặc cookie không bảo vệ. Tải lại trang cần đăng nhập lại.
  HTTPS bắt buộc ngoài localhost. Cookie/CSRF chưa áp dụng vì hiện không dùng cookie xác thực.
- Rate limit hiện theo IP/tiến trình, chưa phải giới hạn phân tán nhiều worker.
- Bootstrap: chủ sở hữu tự cấu hình AGRIPULSE_BOOTSTRAP_ADMIN=true cùng ba biến
  AGRIPULSE_BOOTSTRAP_ADMIN_EMAIL, AGRIPULSE_BOOTSTRAP_ADMIN_USERNAME,
  AGRIPULSE_BOOTSTRAP_ADMIN_PASSWORD trong môi trường hoặc .env được bảo vệ.
  Không dùng giá trị mặc định. Khi đã có ADMIN, không tạo thêm hoặc ghi đè tài khoản.
  Sau lần đầu thành công, bỏ mật khẩu bootstrap khỏi môi trường và tắt cờ bootstrap.
- Nghiệm thu Atlas có ghi tài khoản tạm chỉ chạy khi
  AGRIPULSE_AUTH_WRITE_TEST_APPROVED=true và được chủ sở hữu cho phép;
  test trong tests/test_api_and_dss.py dọn đúng user_id đã tạo.
  Không chạy test cập nhật thời tiết trong phạm vi xác thực.


### Kết quả nghiệm thu đợt 01 (04/12/2026)

Python 3.13.15, PyMongo 4.20.2; kết nối đúng agripulse, giữ bảy collection và 18 index.
Đăng ký/đăng nhập, hồ sơ, role USER/ADMIN, phiên độc lập, thu hồi phiên,
đổi mật khẩu và logout-all đã qua kiểm thử MongoDB thật.
Unique email/username đã được kiểm tra bằng hai request đăng ký đồng thời.
Phiên hết hạn bị backend từ chối ngay; TTL index được xác nhận tồn tại,
chưa đo thời điểm xóa vật lý của TTL monitor.
Không giữ tài khoản ADMIN kiểm thử; chủ sở hữu cần cấu hình bootstrap cho ADMIN chính thức.
Rate limit hiện theo IP/tiến trình; chưa nghiệm thu nhiều worker hay tải 100 người dùng.
Frontend người dùng chưa phát triển trong đợt 01.

## Đợt 02 — Backend nghiệp vụ và DSS sáu cây

Đường phục vụ chính thức sử dụng MZE, GRD, GRM, SES, SPO, SOY và hai chế độ
rainfed/irrigated. Bốn bảng trong data/serving/multicrop được nạp một lần khi
khởi động: suitability (265.920 dòng), calendar (4.032), rotations (41.414),
final recommendations (22.160). Không đọc Parquet, chạy Spark hoặc huấn luyện
mô hình cho từng request; không fallback sang DSS Ngô–Lạc cũ. Bộ nghiên cứu
legacy vẫn được giữ nguyên. API nhận crop_code; cột nguồn là crop_id.

### Truy vấn công khai

| Method | Endpoint | Hợp đồng chính |
| --- | --- | --- |
| POST | /api/recommendations | grid_id hoặc lat/lon; crop_code (sáu mã hoặc all), water_regime, sowing_month |
| POST | /api/analyze-polygon | GeoJSON Polygon/MultiPolygon và bộ lọc DSS; không nhận kết quả do client tự tính |
| GET | /api/grid, /api/map/details.json | Phân trang; không trả toàn bộ chi tiết hai cây kiểu legacy |
| GET | /api/grid/{grid_id}, /api/suitability/{grid_id} | Kết quả DSS và bằng chứng/rủi ro |
| GET | /api/calendar/{grid_id}, /api/rotations/{grid_id} | Lịch nguồn và luân canh nguồn |
| GET | /api/environment, /api/climate/{grid_id} | Đặc trưng môi trường, khí hậu dài hạn và dự báo có trạng thái độ tươi |
| GET | /api/metrics, /api/clusters | Registry/metrics thực tế; bốn cụm, bucket -1 được báo riêng là loại trừ |
| GET | /api/health | dss_data_version và forecast_data_version độc lập |

Tọa độ phải nằm trong hình học ô nghiên cứu, không chọn ô gần nhất ngoài vùng.
Polygon được kiểm tra tính hợp lệ, tối đa 2.000 đỉnh, JSON hình học 100 kB,
diện tích 2.500 km²; thân request tối đa 256 KiB. Tính giao diện tích trong
EPSG:32649, không lấy trung bình đất bị loại trừ vào phần đất được khuyến nghị.
Kết quả giữ riêng bốn nhóm diện tích quyết định và phần ngoài vùng. Danh sách
ô xem trước tối đa 200; thống kê vẫn sử dụng toàn bộ phần giao.

Bốn trạng thái nguồn được bảo toàn:
RECOMMENDED_WITH_EVIDENCE; RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION;
EXCLUDED_NO_CROPPING_DATA_OR_SLOPE; NO_SUITABLE_CROP_BELOW_THRESHOLD.
Không coi giá trị coastal_ml_risk_flag null là false. Tưới là giả định kịch bản,
không chứng minh đã có nguồn nước. Polygon giao nhiều trạng thái không được
biến thành một khuyến nghị canh tác cho toàn vùng.

Calendar sử dụng ô khí hậu đại diện cấp huyện trong bảng nguồn; response ghi
rõ khi khác ô khí hậu của grid. Lịch đề xuất chưa xác minh không được coi là lịch
địa phương đã xác nhận. Lịch qua năm giữ đúng năm thu hoạch. ROT_03 chỉ Bình
Định, ROT_04 chỉ Gia Lai; không đưa ROT_07 hoặc lịch chồng lấn vào kết quả chính thức.
SES dùng mô hình single-stage đã chọn; ML không thêm trọng số vào thứ hạng DSS.
R² mô hình năng suất không phải Accuracy tư vấn canh tác.

### Nghiệp vụ cá nhân — yêu cầu Bearer token

| Nhóm | Endpoint | Quy tắc |
| --- | --- | --- |
| Vùng canh tác | POST/GET /api/farm-areas; GET/PATCH/DELETE /api/farm-areas/{id} | Quyền sở hữu; Point/Polygon/MultiPolygon; cập nhật có expected_version |
| Lịch sử | POST/GET /api/analysis-history; GET/DELETE /api/analysis-history/{id} | Lưu rõ ràng; request_id UUID; backend tự tính; snapshot bất biến |
| Phân tích lại | POST /api/analysis-history/{id}/reanalyze | request_id mới, tạo bản ghi mới; không ghi đè kết quả cũ |
| Kế hoạch | POST/GET /api/cultivation-plans; GET/PATCH/DELETE /api/cultivation-plans/{id} | Vùng và lịch sử phải cùng chủ; đối chiếu bằng chứng snapshot |
| Trạng thái kế hoạch | PATCH /api/cultivation-plans/{id}/status | expected_version, trạng thái hợp lệ; không nhảy bước |
| Phản hồi | POST/GET /api/feedbacks; GET /api/feedbacks/{id} | Văn bản thuần; chỉ tài khoản hiện tại |

Cùng user/request_id và cùng nội dung chỉ có một lịch sử; nội dung khác trả 409.
Không chấp nhận user_id hoặc result do frontend gửi. Snapshot chứa phiên bản dữ
liệu, tham số, kết quả và vùng tại thời điểm lưu; thay đổi vùng không sửa lịch sử.
Các quan hệ được bảo vệ bằng transaction và kiểm tra phiên bản. Xóa vùng/lịch sử
có tham chiếu kế hoạch bị chặn; không xóa dây chuyền dữ liệu người dùng.

Kế hoạch: DRAFT → PLANNED → IN_PROGRESS → COMPLETED; các bước chưa hoàn tất
có thể chuyển CANCELLED theo bảng chuyển trạng thái trong API. Chỉ DRAFT được sửa
lựa chọn cây/lịch; PLANNED chỉ sửa ghi chú. Xóa chỉ DRAFT/CANCELLED.
Muốn xác nhận PLANNED cần cây đủ điều kiện, lịch VERIFIED từ nguồn; polygon phải
đủ điều kiện trên mọi ô và có cửa sổ lịch chung. Nguồn đề xuất hoặc đất hạn chế
chỉ cho bản nháp, không xác nhận kế hoạch. Ngày là lịch tham khảo khí hậu, không
phải bảo đảm thời tiết hoặc sản lượng năm thực hiện.

### Quản trị — yêu cầu ADMIN

GET /api/admin/users; PATCH /api/admin/users/{id}/status;
GET /api/admin/feedbacks; PATCH /api/admin/feedbacks/{id};
GET /api/admin/overview; GET /api/admin/audit-logs.
Khóa tài khoản thu hồi phiên; bảo vệ ADMIN hoạt động cuối cùng bằng transaction,
kể cả hai thao tác đồng thời. Phản hồi NEW → REVIEWING → RESOLVED; cập nhật
có expected_version và audit. Danh sách quản trị không trả password hash/token.
Overview báo trạng thái MongoDB, phép kiểm tra đọc HDFS, serving và chất lượng.

Bảy collection vẫn giữ nguyên; 18 index kể cả _id. Validator feedbacks dùng
NEW/REVIEWING/RESOLVED; chuyển đổi có kiểm soát khi collection đang rỗng.
Không lưu tin tức vào MongoDB, không tạo crawler ở đợt này.

Dự báo Open-Meteo độc lập điểm DSS chiến lược. Dữ liệu quá hạn được đánh dấu
EXPIRED_OR_UNAVAILABLE và không trình bày như dự báo mới. Refresh ADMIN có khóa
đồng thời, cooldown 300 giây và audit; không chạy mỗi lần người dùng truy vấn.
Đợt nghiệm thu đã cập nhật thành công 28/28 điểm, forecast_data_version=3.

### Kiểm thử đợt 02

Chỉ dùng quyền ghi kiểm thử đã được chủ sở hữu cho phép trên agripulse:
AGRIPULSE_AUTH_WRITE_TEST_APPROVED=true cho kiểm thử tài khoản/nghiệp vụ thật.
Mặc định không chạy ghi thử khi thiếu phê duyệt. Tài khoản A/B/ADMIN, session,
vùng, lịch sử, kế hoạch, phản hồi và audit tạm được dọn đúng user_id của lượt test;
đối chiếu ID trước/sau, không xóa bản ghi có sẵn.
AGRIPULSE_WEATHER_WRITE_TEST_APPROVED=true chỉ dành cho lượt cập nhật thời tiết
thật được phê duyệt riêng; không cần gọi lại 28 nguồn khi chạy regression.
Kiểm thử mở rộng trong tests/test_api_and_dss.py, không tạo script/test phụ.

Frontend chưa được chuyển đổi ở đợt 02. Không dùng các màn hình Ngô–Lạc legacy
để tuyên bố đã nghiệm thu giao diện sáu cây. Không triển khai phân hệ tin tức.

Kết quả chạy nghiệm thu đợt 02: 17 PASS, 1 bài cập nhật thời tiết thật được
deselect để không gọi lặp; sau hai chỉnh sửa an toàn polygon, 2 bài liên quan
được chạy lại và PASS. Bài cập nhật thật đã thực hiện ở lượt trước: 28/28 điểm.
Các lượt này không được gộp thành một lần chạy 18/18. Cảnh báo còn lại là
deprecation của FastAPI on_event và httpx TestClient.
Đối chiếu cuối: bảy collection trở về 0 bản ghi như trước kiểm thử; 18 index
còn nguyên. HDFS hiện báo CONNECTION_REFUSED khi dùng CLI đọc; overview trả
trạng thái không khả dụng. Chưa xác nhận HDFS online trong môi trường này,
không khởi động hay sửa Hadoop để che trạng thái đó.

## Đợt 03 — News Feed Service

Nguồn chính: Báo Nông nghiệp và Môi trường, RSS Trồng trọt:
https://nongnghiepmoitruong.vn/trong-trot.rss
Danh mục RSS và điều khoản: https://nongnghiepmoitruong.vn/main-rss.html
Nguồn ưu tiên khuyennongvn.gov.vn đã được kiểm tra: chưa tìm thấy RSS công khai;
API nội bộ ở /services/ bị robots.txt cấm, không dùng các endpoint đó.

Điều khoản RSS hiện cho phép cá nhân/tổ chức phi lợi nhuận sử dụng miễn phí,
phải ghi rõ nguồn; nhà cung cấp có thể yêu cầu dừng. Dự án nghiên cứu sử dụng
tiêu đề, tóm tắt trong RSS và liên kết bài gốc, không cào toàn văn. Chưa xác nhận
quyền tái sử dụng ảnh độc lập nên image_url=null; không tải hoặc lưu ảnh.
Muốn dùng thương mại cần rà soát/xin phép lại. Không có SLA hoặc quota cụ thể
được công bố trên trang RSS đã kiểm tra; chu kỳ 60 phút là giới hạn bảo thủ
của ứng dụng, không phải cam kết từ nhà cung cấp.

### Hợp đồng API

| Method | Endpoint | Quyền và chức năng |
| --- | --- | --- |
| GET | /api/news | Công khai; q, category, page (từ 1), limit (1–15) |
| GET | /api/news/status | Công khai; trạng thái nguồn/cache và thời gian cập nhật |
| POST | /api/admin/news/refresh | ADMIN theo session Bearer hiện có; body rỗng hoặc {}; không nhận URL |

GET /api/news trả articles, total sau bộ lọc, page, limit, categories, status.
Mỗi bài gồm id SHA-256 URL chuẩn hóa, title, summary, source_name, source_url,
image_url, category, published_at. published_at là ngày RSS gốc đổi sang UTC;
thiếu/sai ngày thì null, không thay bằng thời gian thu thập. Thiếu summary
hoặc ảnh trả null. Category là Trồng trọt của nguồn, không tự gán là tin Gia Lai.
Tin nổi bật có thể dùng phần tử đầu danh sách mới nhất, không có điểm xếp hạng
tin hoặc nhãn biên tập do hệ thống tự bịa.

Status gồm source_name, feed_url, terms_url, source_status, article_count,
last_attempt_at, last_success_at, next_attempt_at, last_error, updating,
refresh_interval_minutes, max_articles, cache_scope, source_latest_published_at.
Các timestamp API dùng UTC. FRESH nghĩa lần lấy RSS còn trong chu kỳ cập nhật;
không khẳng định bài mới được đăng hôm nay. Ngày bài mới nhất báo riêng.
Khi lọc không khớp, trả HTTP 200 với articles=[] và total=0, không coi là lỗi nguồn.

Chưa có cache: HTTP 503, source_status=UNAVAILABLE hoặc UPDATING.
Có cache nhưng lần cập nhật lỗi hoặc cache quá một chu kỳ: HTTP 200, STALE,
vẫn giữ articles, last_success_at; last_attempt_at/last_error thể hiện lần thất bại.
API status luôn đọc RAM và không truy cập mạng. Các lỗi công khai chỉ có mã
an toàn, không có response HTML, credentials, đường dẫn máy hoặc traceback.

Refresh trả result UPDATED, COOLDOWN hoặc FAILED cùng status; không báo thành
công khi dữ liệu sai/rỗng. Đang cập nhật thì HTTP 409 NEWS_REFRESH_IN_PROGRESS.
Chưa đăng nhập trả 401, USER trả 403, body chứa URL hoặc trường lạ trả 422.
Không có endpoint thêm/sửa/xóa bài hoặc lưu tin yêu thích.

### Cache, cập nhật và bảo mật

NEWS_REFRESH_INTERVAL_MINUTES=60; NEWS_MAX_ARTICLES=15 trong cấu hình mẫu.
Ứng dụng không cho chu kỳ thấp hơn 60 phút hoặc cache vượt 15 bài.
Lần đầu lấy RSS trong thread nền khi startup, không chờ nguồn tin trong request
DSS/MongoDB. Shutdown đánh thức và join tác vụ. Cập nhật nền và ADMIN dùng
chung khóa và lịch next_attempt_at; request đọc không bao giờ fetch RSS.
Không retry ngay; đợi chu kỳ sau. HTTP 429 tôn trọng Retry-After trong giới hạn
backoff tối đa 24 giờ, tối thiểu chu kỳ cập nhật.

HTTP client requests hiện có, connect/read timeout 3/8 giây, ngân sách đọc body
15 giây, không redirect, không cookie/Bearer/credentials hoặc proxy môi trường.
Giới hạn RSS 2 MiB. Chỉ URL feed cố định; URL bài phải thuộc domain nguồn.
Link bài chỉ để người dùng đọc, backend không truy cập URL từ item.
Chặn DTD/entity, làm sạch HTML/script ở title/summary, giới hạn chuỗi.
Không lấy hoặc trả HTML bài báo. Cache chỉ thay nguyên snapshot sau validate.

Cache có phạm vi một process, không chia sẻ RAM giữa worker. Dockerfile mẫu
chạy đúng một worker; lệnh local giữ mặc định một worker. Không tăng workers
hoặc replicas khi chưa có thiết kế điều phối nguồn/cache được phê duyệt.
Restart xóa cache và tạo lần lấy ban đầu; không có file cache hoặc collection tin.
Không triển khai Redis/Kafka, không thay bảy collection và 18 index.

### Kiểm chứng

Các bài kiểm thử News Feed nằm trong tests/test_api_and_dss.py hiện có.
Fixture regression chặn mạng RSS startup; kiểm thử định kỳ dùng nguồn giả lập,
rút ngắn chu kỳ chỉ bằng monkeypatch trong process test, không sửa cấu hình thật.
Kiểm thử ADMIN dùng tài khoản/session Atlas tạm theo quyền đã cấp, dọn đúng ID.

AGRIPULSE_NEWS_LIVE_TEST_APPROVED=true chỉ bật khi cho phép một lượt fetch RSS
thật. Lượt nghiệm thu đã trả HTTP 200, lấy 99 mục hợp lệ, giữ 15 bài; metadata
cache khớp RSS, 24 request đọc đồng thời không truy cập nguồn.
Bài mới nhất trong RSS tại lúc kiểm tra: “Hộ chiếu xanh” vượt ải EUDR:
[Bài 3] Gỡ nút thắt truy xuất vườn cà phê; 02/12/2026 19:13:42 +07:00.
Đây là kết quả nguồn tại lúc kiểm tra, không phải dữ liệu seed cho hệ thống.

Không gọi cập nhật thời tiết, Spark hoặc huấn luyện ML khi kiểm thử đợt 03.
HDFS CONNECTION_REFUSED đã biết được giữ nguyên để xử lý ở đợt 04.
Chưa phát triển Frontend.

Nghiệm thu ngày 05/12/2026: regression 22 PASS, 0 FAIL, 1 SKIP (live RSS opt-in),
1 deselected (cập nhật thời tiết thật ngoài phạm vi). Kiểm thử live RSS chạy
riêng PASS; sau gia cố HTML mã hóa, 4 bài liên quan chạy lại PASS và live RSS
tiếp tục PASS. Không cộng các lượt này thành một lần chạy chung.
Tác vụ định kỳ đã chạy hai lần với chu kỳ rút ngắn chỉ trong test, dùng nguồn
giả lập; cấu hình runtime vẫn 60 phút. Chưa chạy soak test liên tục nhiều giờ.
MongoDB cuối nghiệm thu: đúng 7 collection, 18 index, 0 document như ban đầu;
tài khoản/session kiểm thử đã được dọn, không có collection hoặc file cache tin.
Checksum auth, MongoDB schema, DSS/business, model, notebook, Serving Layer,
frontend và credentials khớp trước triển khai. Không cài thêm dependency.

## Đợt 04 — Hợp đồng backend và giới hạn nghiệm thu

### HDFS thực tế

WSL Ubuntu đã dừng nên NameNode/DataNode không chạy: đó là nguyên nhân
CONNECTION_REFUSED. Khởi động bằng start-dfs.sh có sẵn, không format NameNode.
fs.defaultFS bên trong WSL là hdfs://localhost:9000; Windows phải lấy IP WSL
hiện tại, không lưu lại IP cũ. Không nhầm TCP localhost:9000 với NameNode;
cổng này trên Windows có thể thuộc tiến trình chuyển tiếp hoặc ứng dụng khác.
Giữ phiên WSL hoạt động khi sử dụng Hadoop.

Sau khởi động: safe mode OFF, một DataNode sống, không có missing/corrupt block.
Có 81 block under-replicated: cụm một DataNode không chứng minh HA/dự phòng.
API /api/admin/overview đã được kiểm thử thực tế trả DSS_PATH_READABLE.

| Dữ liệu Local ↔ HDFS | Kết quả đọc và SHA-256 |
| --- | --- |
| data/serving/multicrop ↔ /agripulse/multicrop/dss | 12 file khớp, không thiếu/thừa |
| data/processed/multicrop ↔ /agripulse/multicrop/processed | 5 file khớp |
| data/staging/multicrop ↔ /agripulse/multicrop/staging | 4 file khớp |
| data/raw/landcover ↔ /agripulse/multicrop/raw_landcover | 3 file khớp, tổng 138.440.727 byte |
| models/multicrop ↔ /agripulse/multicrop/models | 5 file hiện có khớp; HDFS thiếu 523 file pipeline không ẩn |
| Hai lớp GeoJSON phục vụ API ↔ /agripulse/serving | Grid và ranh huyện khớp raw bytes |

Bốn bảng DSS có schema/số dòng giống nhau vì từng file Parquet khớp raw bytes:
suitability 265.920 × 72; calendar 4.032 × 30; rotations 41.414 × 43;
final recommendations 22.160 × 62. Không chạy lại Spark hoặc ghi đè dataset.
Các pipeline Local vẫn nguyên vẹn; chưa tự sao chép phần thiếu lên HDFS hoặc
công nhận kho model HDFS đã đầy đủ.

### API cho Frontend

OpenAPI hiện có 59 operation, tất cả có success schema. Đã bổ sung response model
cho nhóm trước đây chưa mô tả: auth, session, action, quản trị tổng quan, grid
page, GeoJSON, môi trường và luân canh. Các bảng nghiên cứu và trường snapshot
mở rộng vẫn là object theo dữ liệu nguồn; không cố định mọi cột vào UI.

| Nhóm | API/định dạng chính |
| --- | --- |
| Authentication | register, login, me GET/PATCH, logout, sessions GET/DELETE, change-password, logout-all |
| DSS/GIS công khai | recommendations, grid, suitability, environment, regions, map, analyze-polygon |
| Nghiên cứu công khai | calendar, rotations, climate, summary, metrics, clusters, data-quality, data-sources |
| Cá nhân | farm-areas, analysis-history/reanalyze, cultivation-plans/status, feedbacks |
| ADMIN | login, status, overview, users/status, feedbacks, audit-logs, refresh-weather, news/refresh |
| Tin tức công khai | news, news/status |

- Grid ID: GL1K_ và đúng sáu chữ số. Sai định dạng trả 422; đúng định dạng nhưng
  không tồn tại trả 404. Đã sửa hai đường grid/suitability từng gây 500 khi
  tạo RecommendationRequest bên trong handler với ID sai.
- ID nghiệp vụ là UUID, không phải MongoDB ObjectId. Auth user trả id; bản ghi
  nghiệp vụ trả _id. Audit ObjectId được chuyển thành chuỗi trước trả JSON.
  ADMIN hệ thống bootstrap-admin là ID đặc biệt, không suy ra tất cả user ID là UUID.
- Pagination page 1–10.000. Limit grid/map-details tối đa 5.000, nghiệp vụ tối đa
  100, news tối đa 15. Sessions trả tối đa 100 phiên hiện hành, không có page.
  Giới hạn page ngăn tràn số khi mã hóa skip BSON.
- Request có trường thừa ở các payload nghiệp vụ bị từ chối. Không nhận user_id,
  role hoặc kết quả DSS tự tính để thay dữ liệu được backend xác minh.
- GeoJSON dùng EPSG:4326, thứ tự longitude/latitude. Tọa độ ngoài nghiên cứu
  trả 422, không fallback sang ô gần nhất.
- Các điểm bị loại/hạn chế có recommendation=null; score null không đồng nghĩa
  0 và coastal_ml_risk_flag=null không đồng nghĩa không có rủi ro.
- Dictionary nguồn/snapshot giữ giá trị JSON null; một số trường tùy chọn ở
  record ngoài cùng có thể vắng mặt do response_model_exclude_none.
- Timestamp ISO 8601 UTC, có thể dùng Z hoặc +00:00. Không lấy ngày tải tin
  làm ngày công bố. Không trộn phiên bản dự báo với dss_data_version.
- HTTP error dùng detail: chuỗi hoặc danh sách lỗi validation gồm loc/type/msg.
  Không dựa vào trường message không tồn tại. Không hiển thị error input thô.
  Lỗi ngoài dự kiến phải được UI xử lý bằng thông báo an toàn, kể cả body không phải JSON.

| HTTP | Ý nghĩa/hành động |
| --- | --- |
| 401 | Thiếu/không hợp lệ/hết hạn/thu hồi phiên; yêu cầu đăng nhập |
| 403 | Đã đăng nhập nhưng thiếu ADMIN |
| 404 | Không tồn tại hoặc không thuộc tài khoản; không tiết lộ chủ khác |
| 409 | Trùng định danh, request_id khác nội dung, version/state conflict, đang refresh hoặc còn tham chiếu |
| 413 | Request trên 256 KiB hoặc snapshot vượt giới hạn |
| 422 | Schema, enum, tọa độ, ID, page, hình học hoặc điều kiện nghiệp vụ không hợp lệ |
| 429 | AUTH_BUSY, rate limit; hoặc LARGE_POLYGON_BUSY, đọc Retry-After |
| 503 | MongoDB không khả dụng; news chưa có cache hợp lệ |

Lưu history là POST rõ ràng, request_id UUID riêng mỗi hành động. Replay cùng
nội dung trả snapshot cũ; khác nội dung trả 409. Không ghi đè lịch sử.
Cập nhật vùng/kế hoạch/phản hồi phải truyền expected_version. Kế hoạch chuyển
trạng thái đúng graph DRAFT → PLANNED → IN_PROGRESS → COMPLETED; CANCELLED
chỉ từ trạng thái chưa hoàn tất. Bản nháp chưa có bằng chứng không được xác nhận.
Frontend xem lại lịch sử phải dùng result/data_version đã lưu, không tự tính lại.

Bearer token chỉ gửi trong Authorization, không đặt trong URL hoặc localStorage.
Backend hiện không có refresh token/cookie đăng nhập. Frontend cũ chỉ giữ token
trong state RAM: tải lại trang sẽ mất token phía client và cần đăng nhập lại,
dù session phía server còn hạn tối đa bảy ngày. Không tự thêm persistence kém
an toàn để tránh đăng nhập lại. Thiết kế cookie/refresh nếu cần là công việc
riêng phải được phê duyệt. Các phiên/thiết bị độc lập, logout-all/đổi mật khẩu/
khóa tài khoản thu hồi bằng auth_version và xóa session.

Các lời gọi frontend legacy dùng crop_code=both, irrigation hoặc soil override
không thuộc hợp đồng sáu cây; sẽ nhận 422. Chưa sửa UI, không âm thầm khôi phục
thuật toán legacy để làm màn hình cũ chạy. Không xóa route frontend cũ.
api/health là liveness và trạng thái Serving/dự báo, không phải bằng chứng mọi
thành phần MongoDB/HDFS đều sẵn sàng; xem admin/overview và trạng thái 503.

### Tối ưu đã đo và bảo vệ tài nguyên

Profiling analyze tại ô mẫu: khoảng 82% thời gian nằm trong crop_rows/Pandas
Arrow take lặp lại. Đã cache JSON tĩnh hữu hạn cho crop/calendar/rotation,
mỗi cache tối đa 128 entry. Khóa reentrant tránh nhiều lượt tạo cache trùng;
mỗi caller nhận object mới qua JSON decode, không sửa cache hoặc snapshot khác.
Không đọc Parquet mỗi request, không chạy Spark/ML, không thay điểm DSS.

So sánh inline cùng process/dữ liệu, 20 lượt mỗi chế độ, hash kết quả bằng nhau:
không cache median 429,99 ms/p95 506,79 ms; có cache median 3,06 ms/p95 5,22 ms.
Đây là đo hàm, không phải throughput HTTP hoặc tải Atlas.

Máy đo: Core i5-1135G7, 8 logical CPU, RAM 15,73 GiB, Python 3.13.15, một worker.
Lúc đầu RAM khả dụng chỉ khoảng 0,5 GiB nên đã dừng tăng tải; sau đó hồi phục
trên 3 GiB mới chạy các mức cao hơn. Kết quả trên máy dùng chung là smoke test,
không phải phép đo môi trường production được kiểm soát hoàn toàn.

Năm luồng public: news từ RAM, DSS theo tọa độ, so sánh sáu cây, calendar và
polygon nhỏ. Mỗi client ảo gửi hai vòng; không có tài khoản/Atlas workload.
Percentile dùng nearest-rank. Tất cả request đo dưới đây HTTP 200, không timeout.

| Client ảo | Request | req/s | News p95 ms | DSS point p95 ms | So sánh p95 ms | Calendar p95 ms | Polygon nhỏ p95 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10 | 100 | 211,03 | 38,74 | 64,49 | 66,33 | 51,57 | 71,78 |
| 25 | 250 | 205,75 | 184,19 | 167,27 | 163,70 | 170,11 | 177,92 |
| 50 | 500 | 209,75 | 509,45 | 275,21 | 303,73 | 287,77 | 314,09 |
| 100 | 1.000 | 161,89 | 2.204,96 | 678,15 | 668,08 | 669,52 | 763,01 |

Ở 100 client, p99 lần lượt 2.402,45 / 754,86 / 755,25 / 755,11 / 778,76 ms.
CPU process peak khoảng 104–118% (xấp xỉ 13–15% tổng tám logical CPU);
RSS peak khoảng 997 MiB ở mức 10, 928 MiB ở lượt 100 (working set Windows
có thể co lại). Không coi con số CPU dưới toàn máy là còn khả năng tăng worker.

Đối chứng riêng 100 kết nối đã warm-up: 100 request mở kết nối không nằm trong
1.000 request đo; throughput 175,12 req/s, news p95 633,41 ms, DSS 797,21 ms,
calendar 660,16 ms. Chi phí kết nối/client góp phần vào burst đầu nhưng không
giải thích hết vi phạm mục tiêu 500 ms. Không bỏ số đo burst để tuyên bố đạt SLA.
Mức 50/100 chưa đạt toàn bộ mục tiêu đọc thông thường; không nghiệm thu 100 user.

Mười vị trí khác nhau, 100 request bắt đầu cache lạnh: DSS p95 713,05 ms,
polygon nhỏ 637,39 ms, throughput 54,63 req/s. Lặp cùng workload đã cache:
DSS p95 77,39 ms, throughput 206,27 req/s. RSS peak lượt lạnh 1.087 MiB.
Không suy diễn chỉ từ một ô đã cache sang mọi vùng địa lý.

Polygon đơn lẻ: 1 km² 8,64 ms; 25 km² 72,87 ms; 100 km² 472,17 ms;
400 km² 1.676,29 ms; 1.600 km² 9.563,57 ms. Đây không phải p95 nhiều mẫu.
Vùng 3.600 km² bị từ chối 422; hai polygon 25 km² đồng thời đều 200.
Vì tác vụ lớn có thể giữ thread lâu, polygon trên 100 km² giới hạn hai tác vụ
đồng thời trong một process; hết slot trả 429 LARGE_POLYGON_BUSY, Retry-After=2.
Giới hạn áp dụng cả khi lưu vùng/lịch sử gọi cùng bộ phân tích. Slot được trả
lại khi thành công hoặc exception. Không đổi công thức, ngưỡng đất hoặc xếp hạng.

Đăng nhập Atlas trong tám lượt thành công của kịch bản đã có, tối đa ba login
đồng thời: một lượt hồi quy đo median 686,44 ms, p95/p99 1.136,85 ms.
Không tạo tải 10/25/50/100 tài khoản trên Atlas. Client được tái sử dụng, pool
max 30, min 0. ServerStatus đo được current=10, available=490, totalCreated=136;
đây là counter phía server dùng chung, không phải số connection pool ứng dụng
đang checkout. Tier Atlas chưa xác minh được bằng quyền data-plane, không suy
đoán M0 từ giới hạn kết nối.

### Triển khai và giới hạn

Dockerfile trước đó không COPY ba metadata artifact mà multicrop startup cần,
đồng thời .dockerignore loại toàn bộ models. Đã chỉ cho phép và COPY đúng
multicrop_model_registry.json, multicrop_model_metrics.parquet, multicrop_feature_importance.parquet từ
models/multicrop; không đưa pipeline nặng hoặc credentials vào build context.
Docker Compose config --quiet hợp lệ. Docker daemon hiện không chạy, chưa
build/run image; không coi kiểm tra source là Docker live PASS. Python image
3.11 cũng chưa được đối chiếu thực thi với môi trường local 3.13.15.

Giữ một worker. Không tự tăng worker/replica vì cache, rate limit, scheduler
đều theo process. Rate limit login/register 10/phút/IP/process, tối đa hai
scrypt đang tính; không giảm n/r/p. News có khóa/cooldown chung nền/thủ công.
HDFS probe hiện dựa trên CLI WSL ở Windows; deployment Linux cần kiểm chứng
cách truy cập HDFS riêng, không coi CLI WSL là khả dụng trong image Linux.

Với số liệu hiện có chỉ khuyến nghị nghiệm thu smoke workload public đến mức
25 client ở cache đã nạp; không cam kết tải bền vững, 100 user đăng nhập hoặc
100 polygon lớn. Cần môi trường riêng được phép ghi/tạo tải Atlas để kiểm tra
toàn luồng nhiều tài khoản. Không đổi schema, bảy collection hoặc index.

Bản đồ toàn vùng có 22.160 feature, khoảng 15.066.824 byte JSON. Trước tối ưu,
một HTTP GET mất 12.292,43 ms; phần tạo dữ liệu dùng Series 72 cột cho từng ô
dù chỉ cần ba giá trị. Đã chuyển sang projection/bảng tra ba cột, giữ nguyên
geometry và property. Hash JSON canonical cũ/mới khớp:
0972f10d79a361174dcc3df2ca19af50157c9b59738c6487174776c40f251744.
Trong phép đo hàm riêng, cold build 1.615,83 ms, warm lookup 0,0316 ms;
warm lookup không phải latency gửi 15 MB qua HTTP.

Cache bản đồ chỉ giữ tối đa hai cặp crop/water, là bytes bất biến đã validate
MapResponse. API trả ETag SHA-256 nội dung, Cache-Control public,max-age=60;
If-None-Match khớp trả HTTP 304 không body. Đổi cây/chế độ nước phải dùng đúng
cache key, không tái sử dụng ETag khác. CORS chỉ bổ sung expose ETag, không mở
thêm Origin. GET bản đồ đầu tiên hoặc cache miss vẫn có chi phí lớn; ưu tiên
tải geometry một lần, sử dụng 304 và dữ liệu phân trang, không gọi lại toàn
vùng theo từng thao tác nhỏ. Các schema/grid ID/điểm nghiên cứu giữ nguyên.

Trường recommendation dùng top1_rank_score, không có top1_score. Các trường
top1_sow_month/top1_harv_month là số tháng từ Parquet nullable, có thể serialize
11.0/3.0; không suy ra đây là ngày hoặc thời gian dự báo hiện tại. Giữ phân
biệt top1_si, rank_score và ml_aux_yield. Phù Cát có lịch qua năm 11 → 3,
không tự sắp xếp thành cùng năm khi lập kế hoạch.

Nghiệm thu HTTP bằng process mới đọc code cuối: 59 success schema, các ID sai
và page quá lớn trả 422; năm checksum kết quả DSS giống trước tối ưu.
GeoJSON lạnh 1.644,71 ms, tải lại HTTP 200 từ cache 65,77 ms, HTTP 304 2,13 ms;
không đồng nhất các số này với warm lookup trong hàm. Hai polygon 400 km²
thực sự đang chạy trả 200/200, request lớn thứ ba trả 429 đúng lúc hết slot.
Shutdown process mới xác nhận server dừng, News thread dừng và cache client
MongoDB được clear.

Đối chiếu đầu vào Docker còn phát hiện sáu CSV experiment bị loại cùng reports:
đã whitelist/COPY feature_selection, feature_group_ablation_val, clustering_k_sweep,
hyperparameter_trials, dataset_split_report, model_comparison. Không đưa các
report khác vào image. Loại .runtime (các bản sao audit/backup đã có), .git,
credentials/.env mọi cấp và raster landcover không dùng khỏi build context.
Không xóa hoặc chỉnh sửa các thư mục đó trên máy. Kiểm thử whitelist tĩnh
được chạy riêng, không thay cho Docker build/run thật.

Trước triển khai Caddy cần kiểm chứng trusted proxy/IP thực tế cho rate limit;
không tự đặt forwarded-allow-ips=* hoặc tin X-Forwarded-For từ client bất kỳ.
Các số đo hiện tại là đường localhost một worker, không chứng minh proxy
production hoặc Atlas nhiều tài khoản đã được kiểm thử tải.

Final acceptance note (2026-12-05): regression recorded 28 PASS, 0 FAIL, 1 SKIP and 1 deselected. Separate Docker static-input test: 1 PASS, 30 deselected. Do not combine these runs. The previous terminal session ended before its final 60-minute RSS observation could be recovered; the test server is no longer reachable. Therefore the full 60-minute soak remains UNVERIFIED, despite earlier healthy observations. Docker image execution also remains unverified.
Final read-only MongoDB verification: ping successful, seven collections, eighteen indexes, zero documents. Source/model/Serving/processed/staging/frontend checksums match the initial audit. The notebook directory checksum changed after the earlier verification (initial 226b803309a99f31624685fa7a3d933ce1f4002ff066974194041c59b2283fff; final c7dcd1a53c6dbad06ca6c900938e42c91bcf6398f0717a6001514f923a355225). This task issued no notebook edits; the origin of that later difference has not been established. No notebook restore or overwrite was attempted. Acceptance is LIMITED; no production or 100-authenticated-user claim is made.

## Đợt 04B — nghiệm thu bổ sung (06/12/2026)

Phần này cập nhật các giới hạn của đợt 04 ở trên; không thay thế lịch sử đo.

### Toàn vẹn notebook và mô hình

Đã tái tạo đúng checksum notebook ban đầu 226b803309a99f31624685fa7a3d933ce1f4002ff066974194041c59b2283fff
hoàn toàn trong bộ nhớ bằng cách thay đúng ba file bằng bản đã kiểm toán trong
.runtime/notebook_audit_workspace. Các file còn lại giữ bytes hiện tại. Vì vậy
đã khoanh vùng chính xác ba file khác baseline; không phải chỉ thay metadata:
- 01_data_collection/01_00_KiemKeDuLieu.ipynb: code cell 3 thay bootstrap Spark;
  outputs và execution_count đổi, metadata cấp notebook không đổi.
- 03_data_preparation/03_01_LamSach_NgoaiLai_IQR.ipynb: code cell 1/2 hiện tại
  bỏ cấu hình native DLL và assertion kiểm tra trùng; bỏ hai Markdown cell.
  Outputs/execution_count đổi, metadata cấp notebook không đổi.
- 03_data_preparation/03_02_KhamPha_TuongQuan_PhanPhoi.ipynb: code cell 2, 8, 12
  và Markdown cell 5 đổi; outputs/metadata đổi, execution_count không đổi.
  Cell 8 thay phép tính df_full.stat.corr bằng bốn giá trị in sẵn. Cell 12
  bỏ assertion histogram và phần dựng/lưu biểu đồ. Các nhận xét định lượng
  này cần chủ dự án rà soát; chưa chạy lại để xác nhận các số in sẵn.

Không xác định được tác giả/tiến trình ghi từ mtime; ba file sửa lúc 20:30:53–55
ngày 05/12/2026 UTC+7. Không restore, chạy hoặc sửa notebook. Checksum hiện tại
c7dcd1a53c6dbad06ca6c900938e42c91bcf6398f0717a6001514f923a355225
khớp cuối đợt 04 và đầu đợt 04B. Không tuyên bố giữ nguyên baseline đầu đợt 04.

Kho model HDFS thiếu đúng 523 file không ẩn; năm file đã có đều khớp Local.
Đã bổ sung bằng CREATE overwrite=false, không xóa/ghi đè. Kết quả 528/528 file
khớp SHA-256 Local, không thừa/khác. Local models/multicrop là nguồn đối chiếu
registry chính thức; HDFS /agripulse/multicrop/models giữ cùng cấu trúc.
Registry có 12 cấu hình crop/water, mỗi cấu hình trỏ hai pipeline và thêm một
pipeline clustering: 25 pipeline hoạt động, không phải 523 mô hình.
Đã PipelineModel.load 25/25 từ HDFS bằng Spark 4.2.0; UID và bốn stage khớp
metadata Local. Không fit, dự đoán mới hay thay trọng số. Bốn pipeline hurdle
lưu trữ còn lại không được báo là pipeline hoạt động của registry.
Model, src, Serving, processed, staging và frontend/source giữ checksum.

### Docker và giám sát HDFS

Đã build/run Dockerfile chính thức, image agripulse-04b-acceptance:local,
Docker 29.8.2, Python trong image 3.11.18, PyMongo 4.20.2. CMD một worker.
Health, DSS sáu cây, Authentication, News và 59 operation OpenAPI hoạt động.
Kiểm tra image không có .runtime hoặc credentials/.env; MONGODB_URI chỉ truyền
qua môi trường runtime, không đưa giá trị vào command/log hoặc image.
Chỉ bind 127.0.0.1; container kiểm thử đã được dọn đúng tên do lượt này tạo.

Lỗi thực tế: ADMIN overview dùng lệnh wsl không tồn tại trong Linux container.
Đã thêm AGRIPULSE_HDFS_WEB_URL tùy chọn là base URL NameNode HTTP nội bộ.
Docker Desktop dùng http://host.docker.internal:9870; Linux dùng hostname nội
bộ đã được vận hành xác nhận. Không hardcode IP WSL. Không công khai NameNode.
Probe GETFILESTATUS đường dẫn DSS cố định, không theo redirect, timeout connect
và read mỗi pha hai giây, không nhận URL từ client. Khi không cấu hình vẫn dùng
probe WSL cũ trên Windows. Đây là kiểm tra path, không chứng minh HA/đọc mọi block.
Container đã trả DSS_PATH_READABLE; HDFS một DataNode còn under-replicated block,
không missing/corrupt block tại kiểm tra. Không format hoặc đổi replication.

### Phiên xác thực và hiệu năng

Kịch bản Docker dùng Atlas thật được cho phép: hai USER đồng thời, thêm ADMIN
điều khiển và các session độc lập. Có đăng ký/đăng nhập, hồ sơ, news, DSS sáu cây,
calendar, vùng, snapshot, kế hoạch DRAFT; replay request_id không tăng snapshot;
A không xem/sửa dữ liệu B (404); USER bị chặn ADMIN (403); logout một session
không làm mất session khác, đăng nhập lại đọc được lịch sử.
Chỉ xóa ID test của chính lượt này; tập ID dữ liệu có trước được đối chiếu giữ nguyên.

Một lượt đo 29 HTTP request / 8,354 giây: 3,47 req/s theo kịch bản hỗn hợp;
median 290,47 ms, p95 731,08 ms, p99 784,40 ms. HTTP 200:16, 201:10,
403:1 và 404:2 đều đúng dự kiến; không timeout/5xx/4xx ngoài dự kiến.
Đây không phải phép đo tải tối đa hoặc p95 riêng từng endpoint.
Các mẫu Docker stats: CPU tối đa quan sát 74,11%, RAM khoảng 1,104–1,135 GiB
trong limit 2 GiB / 2 vCPU. Không suy ra peak tuyệt đối từ lấy mẫu.
Chưa kiểm chứng 10/25/50/100 người dùng xác thực; không stress Atlas dùng chung.

Giữ số liệu public baseline đợt 04. News p95 tại 50/100 client là 509,45/2.204,96 ms,
vượt mục tiêu 500 ms; không khẳng định mọi endpoint đạt mục tiêu ở mức tải đó.
Không có tối ưu hot path DSS mới trong 04B để gán các số trước/sau không tương đương.
ETag/304, cache hữu hạn, giới hạn polygon và scrypt giữ nguyên.

### Hồi quy và hợp đồng

Bộ test hiện có (lượt hồi quy cuối 06/12/2026): 21 PASS, 0 FAIL, 11 SKIP,
0 deselected (32 tổng); 46 giây. Các kiểm thử cần opt-in ghi Atlas, cập nhật
weather, RSS live hoặc HDFS read không được bật. Chạy trên MongoDB cô lập
mongo:7.0 tại loopback, không kết nối Atlas. Database kiểm thử có 7 collection,
18 index, 0 document; container được dừng và tự xóa sau khi xác nhận.
Snapshot SHA-256 trước/sau không đổi cho data, models, reports, notebooks,
tests, source, backend và các tệp credentials.
Bổ sung test WebHDFS monitor ngay file test hiện có, không tạo script/test phụ.
Không thêm endpoint: 59 operation, giữ Bearer token, owner scope, NULL dữ liệu
thiếu, 401/403, 422 validation, 429/Retry-After và 503 nguồn/phụ thuộc lỗi.
Frontend giữ token RAM theo thiết kế hiện có, reload cần đăng nhập lại; logout
thu hồi đúng session, không ghi token vào URL hoặc localStorage.

Các phân hệ dữ liệu nền/tra cứu, DSS, bản đồ-vùng, thời vụ-luân canh, lịch sử,
kế hoạch, tài khoản-quản trị/phản hồi và tin tức có hợp đồng backend hiện có;
không triển khai UI mới. Proxy production, nhiều worker, HA và sustained load
Atlas vẫn cần nghiệm thu riêng trước triển khai công khai.

### Chốt bổ sung Đợt 04B (06/12/2026)

- Đối chiếu read-only cuối: 528/528 file dữ liệu trong `models/multicrop`
  khớp SHA-256 Local/HDFS; 0 thiếu, khác nội dung hoặc dư. Loại 523 file
  `.crc` cục bộ khỏi phép đếm vì đó là sidecar checksum, không phải model.
  Registry có 12 cấu hình crop/water và 25 pipeline path hoạt động; 451 file
  nằm trong 25 pipeline. Registry `created_at=2026-12-04T15:39:57.797087+07:00`,
  seed 42. `PipelineModel.load()` thành công 25/25 với Spark
  4.2.0; UID, stage class, stage count và tham số được lưu tường minh khớp.
  Không fit, predict, ghi HDFS hoặc thay đổi dữ liệu Local/DSS.
- HDFS NameNode/DataNode ban đầu không chạy. Thư mục dữ liệu đã định dạng;
  dùng `start-dfs.sh` chuẩn để đọc kiểm chứng rồi `stop-dfs.sh` sau đó.
  Không format HDFS. Dịch vụ được để ở trạng thái dừng như trước phép thử.
- Sửa đúng một lỗi runtime được phát hiện khi nạp model trên Windows:
  `src/notebook_runtime.py` nay truyền `java.library.path` bằng dấu `/`.
  Kiểm chứng JVM nhận `D:/hadoop/bin` và `NativeCodeLoader.isNativeCodeLoaded()`
  trả true. Không đổi pipeline, model hay nội dung notebook.
- Đối chiếu notebook còn giới hạn: Git metadata không có; snapshot audit có
  34/54 notebook nên không đủ chứng minh toàn bộ file thêm/xóa hoặc tái tạo
  checksum cả thư mục. Hai notebook có mtime 06/12/2026 00:58:13 được so
  source, Markdown, output, execution_count và metadata với snapshot sẵn có;
  đã xác định khác biệt code ở cell liên quan nhưng không xác định được tác
  giả/tiến trình. Không chạy, restore hoặc ghi đè notebook.
- Manifest SHA-256 cũ của `data/raw`/`data/reference` lệch 30/146 file:
  manifest GAEZ, trạng thái Open-Meteo và 28 forecast JSON. Mtime đều trước
  phiên kiểm tra; `state.json` PASS có trước các thay đổi. Không suy diễn
  nguyên nhân. Snapshot trước/sau hồi quy cuối không có thay đổi data.
- RSS nguồn cố định giữ cache RAM tối đa 15 bài, lịch 60 phút; lần thành công
  tiếp theo cách nhau 60 phút 0,146 giây (2026-12-05 18:12:36.894205Z →
  19:12:37.040464Z), một lần gọi theo lịch mỗi chu kỳ. Cache FRESH/15 bài;
  feed mới nhất lúc đo được xuất bản 02/12. RAM dao động 1,091–1,127 GiB
  trong khoảng 60,2 phút, không có xu hướng tăng. API vẫn phản hồi sau lần
  cập nhật; không quan sát được `updating=true` trong lần fetch 0,48 giây nên
  không khẳng định đã bắt chính xác overlap Auth/DSS với cửa sổ fetch.
- Phép thử Docker thực tế, một worker, 59 operation, cache RSS, health, DSS,
  Authentication và OpenAPI được nghiệm thu ở lượt Docker đã ghi phía trên.
  Mixed workflow đã kiểm tra hai USER với cách ly owner/session; đây không
  phải authenticated-user load test. Mức 100 public client không chứng minh
  100 người dùng xác thực. Không có tối ưu hiệu năng mới trong lượt chốt này;
  giữ nguyên baseline public đợt 04 và không gán kết quả trước/sau giả tạo.
- Backend có đủ hợp đồng cho tám phân hệ để bắt đầu phát triển Frontend nội
  bộ. Chưa nghiệm thu production, HA, nhiều worker, sustained Atlas load hoặc
  100 người dùng xác thực đồng thời.

## 05B.1 ? Public-place geocoding (one worker)

GET /api/geocoding/search?q=...&public_place_only=true adds one OpenAPI operation (60 total). Public place names only; never submit private addresses, GPS coordinates, account information or secrets. No autocomplete. Nominatim policy: https://operations.osmfoundation.org/policies/nominatim/ . Enable only after operator approval with AGRIPULSE_GEOCODING_ENABLED=true and AGRIPULSE_GEOCODING_CONTACT set to a public operator email or HTTPS contact URL. AGRIPULSE_GEOCODING_URL defaults to https://nominatim.openstreetmap.org/search and can be changed/disabled without frontend edits.

One upstream request at a time, starts spaced at least 1.05 seconds; concurrent distinct queries receive 429/Retry-After, identical queries share the in-flight result. RAM cache TTL 24 hours, max 256 query entries; no MongoDB or disk persistence. Maximum 5 results; countrycodes=vn and study viewbox bias, with actual study geometry membership returned. No retries or redirects. Connect/read budgets 3/7 seconds, bounded response 256 KiB and streamed elapsed deadline 10 seconds. Failures: 422 public-place declaration/validation, 429 provider/process cooldown, 503 disabled/unavailable, 504 timeout. HTTP access-log query strings for this endpoint are redacted; operators must also disable/sanitize proxy access logs and avoid external analytics of search URLs. Do not deploy multiple workers without a shared limiter/cache.

OpenStreetMap attribution must be visible. Query cache necessarily retains public place names in RAM for 24 hours; no search history is persisted. Validation is not a complete PII classifier: the user must explicitly confirm the query is a public place name. GPS bypasses geocoding entirely.
