# Kiến trúc Hệ thống AgriPulse Gia Lai

## 1. Phân tách 4 tầng rõ ràng (Decoupled Architecture)
1. **Tầng Thu thập & Lưu trữ Big Data (Offline Batch Pipeline)**:
   - Hadoop HDFS (`hdfs://localhost:9000/agripulse/raw`, `/staging`, `/processed`, `/serving`).
   - Apache Spark (RDD, DataFrame DSL, SparkSQL, Spark MLlib) xử lý 11 nguồn dữ liệu đa tầng trên 22.160 ô lưới 1 km và 531.840 kịch bản đánh giá.
2. **Tầng Phục vụ Đã Xử lý (Serving Layer)**:
   - Parquet tối ưu hóa (`recommendations_web.parquet`, `crop_suitability.parquet`, `planting_calendar.parquet`, `data_quality.parquet`) + Simplified GeoJSON + JSON kiểm chứng.
   - Bộ cập nhật định kỳ `scripts/update_open_meteo_forecast.py` lưu giữ JSON gốc kèm cơ chế fallback an toàn.
3. **Tầng Nghiệp vụ & API (Backend FastAPI)**:
   - `application/backend/` đọc trực tiếp Serving Layer vào bộ nhớ RAM khi khởi động.
   - **Không khởi chạy SparkSession hay Spark Job trên mỗi HTTP request**, đảm bảo độ trễ phản hồi mili-giây.
   - Chia sẻ chung module `src/decision_engine/dss_engine.py` với bộ kiểm thử Giai đoạn 6.
4. **Tầng Giao diện Người dùng (Frontend React + TypeScript + Tailwind CSS)**:
   - `application/frontend/` gồm 8 trang chức năng với Leaflet Canvas GIS và biểu đồ Recharts, đáp ứng cả máy tính và điện thoại.

## 2. Nguyên tắc Khoa học & Ranh giới Diễn giải
- Phân biệt rõ **ô lưới hiển thị 1 km** với độ phân giải gốc của từng nguồn (30m DEM, 250m SoilGrids, ~9km FAO GAEZ v5, ~50km NASA POWER).
- Random Forest được định danh chính xác là **mô hình xấp xỉ năng suất tiềm năng FAO GAEZ v5 (Surrogate Model)**, kèm kiểm chứng rò rỉ không gian theo khối huyện.
- **Loại bỏ dự báo lợi nhuận** khỏi phạm vi chính do thiếu khảo sát chi phí sản xuất thực địa.
- **Yêu cầu xác minh hiện trạng sử dụng đất** trước khi canh tác hoặc chuyển đổi cây trồng do thiếu bản đồ đất rừng/mặt nước cấp thửa.
