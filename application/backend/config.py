# -*- coding: utf-8 -*-
"""
Cấu hình tập trung qua biến môi trường cho FastAPI Backend.
Không lưu mật khẩu hay token cứng trong mã nguồn công khai.
"""
import os
from pathlib import Path
from dotenv import dotenv_values, load_dotenv

BACKEND_DIR = Path(__file__).resolve().parent
APP_DIR = BACKEND_DIR.parent
PROJECT_ROOT = Path(os.getenv("AGRIPULSE_ROOT", str(APP_DIR.parent))).resolve()

# Nạp .env nếu có (tìm ở root hoặc deployment/)
for env_candidate in [PROJECT_ROOT / ".env", PROJECT_ROOT / "deployment" / ".env"]:
    if env_candidate.exists():
        load_dotenv(env_candidate)
        break

# Tệp credentials chỉ đọc cục bộ; không đưa URI vào phản hồi hoặc log.
_credentials_path = PROJECT_ROOT / "atlas-credentials.env"
_credentials = dotenv_values(_credentials_path) if _credentials_path.exists() else {}
MONGODB_URI = os.getenv("MONGODB_URI", _credentials.get("MONGODB_URI", ""))

API_TITLE = "AgriPulse Gia Lai DSS API"
API_VERSION = "1.0.0"
API_DESCRIPTION = (
    "API Hệ thống Hỗ trợ Quyết định Trồng trọt tỉnh Gia Lai (gồm Gia Lai & Bình Định cũ) "
    "dựa trên dữ liệu Serving Layer từ Hadoop HDFS & Apache Spark."
)

DATA_DIR = PROJECT_ROOT / "data"
SERVING_DIR = DATA_DIR / "serving"
STAGING_DIR = DATA_DIR / "staging"
PROCESSED_DIR = DATA_DIR / "processed"
RAW_DIR = DATA_DIR / "raw"
REPORTS_DIR = PROJECT_ROOT / "reports"
LOGS_DIR = PROJECT_ROOT / "logs"
CONFIG_DIR = PROJECT_ROOT / "config"

FORECAST_EXPIRE_HOURS = float(os.getenv("FORECAST_EXPIRE_HOURS", "24.0"))
CORS_ORIGINS = [
    o.strip() for o in os.getenv(
        "CORS_ORIGINS",
        "http://localhost:5173,http://127.0.0.1:5173,http://localhost:3000,http://localhost:8000"
    ).split(",") if o.strip()
]

# Thông tin xác thực quản trị đọc từ biến môi trường (nếu chưa cấu hình, vô hiệu hóa đăng nhập mặc định hoặc dùng secret dev cục bộ)
# ADMIN bootstrap được cấu hình bằng AGRIPULSE_BOOTSTRAP_ADMIN_* khi cần.

# Cache tin tức RAM; không tăng tần suất hoặc vượt 15 bài trên mỗi tiến trình.
NEWS_REFRESH_INTERVAL_MINUTES = max(60, int(os.getenv("NEWS_REFRESH_INTERVAL_MINUTES", "60")))
NEWS_MAX_ARTICLES = max(1, min(15, int(os.getenv("NEWS_MAX_ARTICLES", "15"))))

# Optional NameNode HTTP base URL for container/Linux monitoring.
HDFS_WEB_URL = os.getenv("AGRIPULSE_HDFS_WEB_URL", "").rstrip("/")
