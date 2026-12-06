# Hướng dẫn Triển khai Thực tế trên VPS Ubuntu & Tên miền HTTPS (Caddy + Docker)

## 1. Kiến trúc bảo mật mạng khi triển khai Internet
- **Chỉ mở cổng Web cần thiết**: Chỉ mở `80/tcp` (HTTP redirect sang HTTPS) và `443/tcp` (HTTPS TLS tự động từ Let's Encrypt qua Caddy).
- **Không mở cổng nội bộ ra Internet**: Các cổng quản trị Hadoop NameNode (`9000`, `9870`), Spark UI (`4040`, `7077`, `8080`), hay uvicorn trực tiếp (`8000`) chỉ lắng nghe nội bộ Docker network / localhost, tuyệt đối không expose ra ngoài.

## 2. Yêu cầu hạ tầng VPS & Tên miền (Thông tin cần người dùng cung cấp)
Do hệ thống chưa được cấp quyền VPS/tên miền thực tế, nhóm phát triển đã chuẩn bị trọn bộ cấu hình Docker & Caddy sẵn sàng. Khi triển khai thật, cần chuẩn bị:
1. **VPS Ubuntu 22.04 / 24.04 LTS** (tối thiểu 2 vCPU, 4 GB RAM, 20 GB SSD).
2. **Tên miền thật** đã trỏ bản ghi DNS `A` về địa chỉ IPv4 public của VPS.
3. **File môi trường `.env`** sao chép từ `deployment/.env.example` với mật khẩu quản trị mạnh.

## 3. Các bước cài đặt trên VPS Ubuntu

```bash
# Bước 1: Cài đặt Docker & Docker Compose
sudo apt update && sudo apt install -y ca-certificates curl ufw
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER

# Bước 2: Cấu hình tường lửa UFW (Chỉ mở 22/SSH, 80/HTTP, 443/HTTPS)
sudo ufw allow OpenSSH
sudo ufw allow 80/tcp
sudo ufw allow 443/tcp
sudo ufw --force enable

# Bước 3: Nạp mã nguồn, Serving Layer và file .env
cd /opt/AgriPulse_GiaLai
cp deployment/.env.example deployment/.env
nano deployment/.env   # Điền DOMAIN_NAME, MONGODB_URI, CORS_ORIGINS; không công khai credentials.

# Bước 4: Khởi chạy Docker Compose (FastAPI + React Static + Caddy HTTPS)
cd deployment
docker compose up -d --build
```

## 4. Cập nhật thời tiết: chỉ chọn một tác vụ
Docker Compose đã chạy service weather-updater mỗi 6 giờ. Không thêm cron dưới đây khi service này còn bật. Cron chỉ là phương án thay thế sau khi đã tắt service:
```bash
0 */6 * * * docker exec agripulse-web python /app/scripts/update_open_meteo_forecast.py >> /opt/AgriPulse_GiaLai/logs/cron_weather.log 2>&1
```

## 5. Sao lưu dữ liệu (Backup Checklist)
- `data/serving/` (Toàn bộ bảng Parquet, GeoJSON đơn giản hóa và JSON tóm tắt).
- `data/processed/agripulse_feature_matrix_1km.parquet` & `models/` (Mô hình Spark MLlib).
- `config/` & `deployment/.env` (Cấu hình nguồn và biến môi trường bảo mật).

Backend dùng tài khoản MongoDB, không dùng AGRIPULSE_ADMIN_PASSWORD hoặc AGRIPULSE_TOKEN_SECRET. Quy trình bootstrap ADMIN có kiểm soát, News Feed một worker, Bearer token và giới hạn nghiệm thu nằm trong docs/API_GUIDE.md và docs/INSTALLATION_AND_DEMO.md. Cần Docker daemon đang chạy để nghiệm thu image thực tế; cấu hình nguồn hợp lệ chưa chứng minh đã triển khai thành công.

### Bổ sung kiểm chứng đợt 04B

Dockerfile đã build/run thực tế trên Docker Desktop với một worker; điều này
không thay cho nghiệm thu Caddy/TLS/trusted proxy trên VPS.
Nếu cần ADMIN overview giám sát HDFS từ container Linux, đặt
AGRIPULSE_HDFS_WEB_URL thành base URL NameNode HTTP trên mạng nội bộ tin cậy.
host.docker.internal chỉ đã được kiểm chứng trên Docker Desktop; VPS phải
dùng hostname/network phù hợp và kiểm tra riêng. Không public cổng HDFS hoặc
tin X-Forwarded-For từ nguồn tùy ý. Không tăng worker/replica vì sẽ nhân bản
scheduler RSS và phân tách cache/rate limit theo process.
