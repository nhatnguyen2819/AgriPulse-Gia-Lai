# BÁO CÁO KẾT QUẢ THỰC HIỆN GIAI ĐOẠN 1: THU THẬP, KIỂM KÊ VÀ CHUẨN HÓA DỮ LIỆU ĐA NGUỒN
## DỰ ÁN AGRIPULSE GIA LAI

**Học phần**: Phân tích Dữ liệu Lớn (Big Data Analytics)  
**Thời gian thực hiện**: 24/11/2026  
**Môi trường thực thi**:
- Hệ điều hành: Windows 11 x64 kết hợp WSL2 (Ubuntu 24.04 LTS).
- Python: 3.13.0 (Driver & PySpark Worker).
- Apache Spark: 4.2.0 (chế độ local[*] đa luồng).
- Apache Hadoop: Hadoop 3.4.2 (Live Cluster HDFS trên WSL2) & Hadoop WinUtils 3.3.6 (Windows Native).
- Java JDK: OpenJDK 17 (Build 17.0.21.1+2).

---

### I. DANH MỤC CÁC NOTEBOOK ĐÃ XÂY DỰNG VÀ THỰC THI 100% THÀNH CÔNG

Tất cả 6 notebook thuộc Giai đoạn 1 đều đã được khởi tạo, viết code theo chuẩn bài giảng giảng viên, thực thi hoàn chỉnh và lưu kết quả đầu ra (Outputs) không có bất kỳ ô lỗi nào:

| STT | Tên Notebook | Mục tiêu & Kết quả chính | Số Cells | Trạng thái Thực thi |
| :---: | :--- | :--- | :---: | :---: |
| 1 | `01_00_KiemKeDuLieu.ipynb` | Kiểm kê toàn bộ 10 tệp đối chứng, đánh giá chất lượng và lập danh mục dữ liệu | 14 | Hoàn thành 100% (0 lỗi) |
| 2 | `01_01_ThuThap_NASA_POWER.ipynb` | Tái tạo chuỗi khí hậu 21 năm (3.276 bản ghi) từ 13 điểm lưới MERRA-2 qua API chính thức | 13 | Hoàn thành 100% (0 lỗi) |
| 3 | `01_02_ThuThap_OpenMeteo.ipynb` | Thu thập dữ liệu khí tượng giờ ERA5-Land (491.232 bản ghi) và dự báo 7 ngày (4.704 bản ghi) cho 28 điểm lưới | 13 | Hoàn thành 100% (0 lỗi) |
| 4 | `01_03_ThuThap_RanhGioi_GIS.ipynb` | Xác minh bản quyền (GADM 4.1 & geoBoundaries), hợp nhất 28 huyện Gia Lai & Bình Định (21.605,11 km²) | 13 | Hoàn thành 100% (0 lỗi) |
| 5 | `01_04_TaoLuoi_KhongGian_1km.ipynb` | Thiết lập lưới đều 1.000m x 1.000m (22.160 ô lưới) chuẩn EPSG:32649 UTM Zone 49N | 13 | Hoàn thành 100% (0 lỗi) |
| 6 | `01_05_ThuThap_DEM.ipynb` | Thu thập 16 mảnh GeoTIFF SRTM 30m, tính độ dốc, phân cấp TCVN cho Ngô/Lạc, bảo tồn 21 ô thiếu | 13 | Hoàn thành 100% (0 lỗi) |

---

### II. CHI TIẾT CÁC KẾT QUẢ KỸ THUẬT VÀ ĐỐI CHIẾU DỮ LIỆU

#### 1. Kiểm tra và Hoàn thiện Notebook 01_00 & 01_01 (NASA POWER)
- **Chuẩn hóa thuật ngữ**: Đã loại bỏ hoàn toàn cách gọi sai "trạm quan trắc thực địa". Thay thế bằng cách diễn đạt chính xác theo tài liệu khoa học: **"13 điểm lưới khí quyển tái phân tích MERRA-2 (độ phân giải 0.5° × 0.625°)"**.
- **Kiểm tra tính duy nhất**: Khóa tổng hợp `(climate_cell_id, year_month)` có đúng 0 khóa trùng lặp trên cả tập mới và tập đối chứng.
- **Kiểm tra hai chiều bằng `left_anti` join (Bài 5, trang 30–40)**:
  - Bản ghi có trong đối chứng nhưng thiếu trong tập mới: `0` bản ghi.
  - Bản ghi có trong tập mới nhưng thiếu trong đối chứng: `0` bản ghi.
  - Tổng số bản ghi khớp tuyệt đối: `3.276` dòng (13 điểm × 252 tháng).
- **Phân tích số học chênh lệch**:
  - Biến bức xạ mặt trời (`ALLSKY_SFC_SW_DWN`): Khớp tuyệt đối 100% (`max_diff = 0.0000`) trên toàn bộ 3.276 dòng.
  - 6 điểm lưới nội địa khớp tuyệt đối 0.0000; 7 điểm lưới biên ven biển/vùng núi có chênh lệch do NASA POWER API v2.10.1 cập nhật mô hình địa hình MERRA-2 so với bản kết xuất cũ.
  - Không có giá trị thiếu bất thường (`-999.0` = 0).

#### 2. Notebook 01_02: Thu thập Dữ liệu Open-Meteo Quy mô lớn
- **Mạng lưới 28 điểm đại diện**: Bao phủ toàn bộ 17 huyện của Gia Lai (từ cao nguyên Pleiku, Chư Sê, Đăk Đoa, Kbang, thung lũng Ayun Pa - Krông Pa đến biên giới Ia O) và 11 huyện của Bình Định (từ duyên hải Quy Nhơn, Hoài Nhơn, Phù Cát đến trung du Tây Sơn, Vân Canh).
- **Quy mô dữ liệu**:
  - Dữ liệu lịch sử (Historical 2023–2024 theo giờ): **491.232 bản ghi** (28 điểm × 17.544 giờ).
  - Dữ liệu dự báo (Forecast 7 ngày theo giờ): **4.704 bản ghi** (28 điểm × 168 giờ).
- **8 biến số nông nghiệp cốt lõi**:
  - Nhiệt độ 2m (`temperature_2m`), Độ ẩm tương đối (`relative_humidity_2m`), Lượng mưa (`precipitation`), Mưa lỏng (`rain`), Bức xạ sóng ngắn (`shortwave_radiation`), Tốc độ gió 10m (`wind_speed_10m`).
  - Đặc biệt trích xuất thành công 2 biến nông học then chốt: **Lượng bốc thoát hơi nước tham chiếu chuẩn FAO-56 (`et0_fao_evapotranspiration`)** và **Nhiệt độ đất tầng canh tác 0–7 cm (`soil_temperature_0_to_7cm`)**.
- **Kiểm soát chất lượng**: 100% tệp JSON lưu tại `data/raw/open_meteo/`, nhật ký thu thập lưu tại `retrieval_log.json` kèm mã băm SHA-256. Đã xuất 2 tập Parquet phân tán tại `data/staging/`.

#### 3. Notebook 01_03: Chuẩn hóa Ranh giới GIS Tỉnh Gia Lai (Mở rộng)
- **Cơ sở pháp lý**: Xác minh nguồn GADM v4.1 kết hợp nguồn mở quốc tế **geoBoundaries v6.0** (giấy phép Public Domain và CC BY 3.0 IGO) bảo đảm đủ điều kiện pháp lý để xuất bản website công khai.
- **Phạm vi không gian**: Hợp nhất địa giới 28 đơn vị cấp huyện (17 huyện Gia Lai và 11 huyện Bình Định trước sáp nhập).
- **Tổng diện tích**: **21.605,11 km²** (Gia Lai: 15.538,77 km²; Bình Định: 6.066,33 km²).
- **Chuẩn trắc địa**: Hệ tọa độ phẳng **EPSG:32649 (WGS 84 / UTM Zone 49N)**, bảo đảm độ biến dạng chiều dài $<0.04%$. Hình học đạt tính hợp lệ topo 100% (`is_valid = True`).
- **Đầu ra**: Đã lưu trữ `gialai_binhdinh_boundary_utm49n.gpkg`, `gialai_binhdinh_boundary_wgs84.geojson`, `gialai_binhdinh_districts_utm49n.gpkg` và xuất Parquet `boundaries_districts_staging.parquet`.

#### 4. Notebook 01_04: Thiết lập Ô Lưới Không gian 1 km × 1 km
- **Khung lưới không gian**: Kích thước 1.000 m × 1.000 m ($1.000.000\text{ m}^2 = 1.0\text{ km}^2$), bắt điểm nguyên chẵn 1.000m (Grid Snapping).
- **Cắt ranh giới**: Tái tạo chính xác **22.160 ô lưới** giao cắt với ranh giới tỉnh Gia Lai mở rộng.
- **Mã định danh duy nhất**: `GL1K_000001` đến `GL1K_022160`.
- **Đối chiếu chéo với 22.160 ô lưới đối chứng cũ**:
  - Số ô lưới: 22.160 vs 22.160 (Khớp tuyệt đối 100%).
  - Tổng diện tích tích lũy: $21.605,1064\text{ km}^2$ vs $21.605,1064\text{ km}^2$ (Chênh lệch: $0,000000\text{ km}^2$).
  - Kiểm tra `left_anti` join hai chiều bằng PySpark: `0` ô thiếu ở cả hai chiều. Số khóa trùng lặp: `0`.
- **Đầu ra**: Đã xuất bản `gialai_grid_1km_utm49n.gpkg`, `gialai_grid_1km_wgs84.geojson` và Staging Parquet `grid_1km_staging.parquet`.

#### 5. Notebook 01_05: Thu thập DEM, Tính Độ dốc và Phân cấp Nông học
- **Nguồn dữ liệu raster**: SRTM 1 Arc-Second (~30m) & AWS Open Data Global Elevation Tiles (Public Domain / CC-BY).
- **Tập hợp raster**: 16 mảnh GeoTIFF độ cao bao trùm toàn tỉnh Gia Lai và Bình Định, lưu tại `data/raw/dem/` kèm siêu dữ liệu `dem_tiles_metadata.json`.
- **Thống kê địa hình toàn tỉnh**:
  - Độ cao trung bình: **450,57 m** (Thấp nhất: -0,28 m ven biển; Cao nhất: 1.676,81 m vùng núi cao Chư Đang Ya / Kon Pne).
  - Độ dốc trung bình: **10,42°** (Cực đại trong ô: 61,04°).
- **Bảo tồn dữ liệu khuyết thiếu**: Có đúng **21 ô lưới khuyết thiếu tự nhiên** (hải đảo ven bờ và mép biên giới ngoài vùng phủ raster), được bảo tồn giá trị `NULL` tuyệt đối, không bịa đặt số liệu.
- **Phân cấp thích nghi độ dốc theo TCVN 8409:2010**:
  - **Cây Ngô**:
    * S1 ($<3^\circ$): 4.195 ô (18,93%) – vùng đất bằng, thuận lợi cơ giới hóa.
    * S2 ($3^\circ - 8^\circ$): 6.394 ô (28,85%) – đồi lượn sóng nhẹ.
    * S3 ($8^\circ - 15^\circ$): 4.756 ô (21,46%) – dốc trung bình, cần biện pháp chống xói mòn.
    * N ($>15^\circ$): 6.794 ô (30,66%) – quá dốc, nguy cơ rửa trôi cao.
    * NULL: 21 ô (0,09%).
  - **Cây Lạc**:
    * S1 ($<3^\circ$): 4.195 ô (18,93%) – rất thích hợp.
    * S2 ($3^\circ - 5^\circ$): 3.002 ô (13,55%) – thích hợp.
    * S3 ($5^\circ - 8^\circ$): 3.392 ô (15,31%) – ít thích hợp.
    * N ($>8^\circ$): 11.550 ô (52,12%) – không thích hợp cho cây có củ ngầm.
    * NULL: 21 ô (0,09%).
- **Kiểm tra `left_anti`**: Khớp tuyệt đối 1:1 với ma trận tham chiếu gốc (`0` ô thiếu).
- **Đầu ra**: Đã lưu trữ Staging Parquet `terrain_dem_1km_staging.parquet`.

#### 6. Kiểm thử Môi trường Apache Hadoop HDFS Thực tế
Đã tiến hành khởi động và kiểm thử cụm Hadoop HDFS 3.4.2 thực tế trên môi trường WSL2 Ubuntu. Kết quả kiểm tra ghi nhận trung thực từ hệ thống:
- **Tiến trình Java (JPS)**:
  - `557 NameNode`
  - `691 DataNode`
  - `938 SecondaryNameNode`
- **Lệnh kiểm thử HDFS CLI**:
  - `hdfs dfsadmin -safemode leave`: Safe mode is OFF.
  - `hdfs dfs -mkdir -p /agripulse/data/staging`: Tạo thư mục thành công.
  - `hdfs dfs -put -f /home/nguyen/bigdata/test.txt /agripulse/data/staging/test.txt`: Đẩy tệp lên HDFS thành công.
  - `hdfs dfs -ls -R /agripulse`: Xác nhận tệp nằm trên HDFS với quyền `drwxr-xr-x nguyen supergroup`.
  - `hdfs dfs -cat /agripulse/data/staging/test.txt`: Đọc nội dung tệp trực tiếp từ block HDFS: `"Hello Big Data Hadoop"`.
- **Báo cáo cụm (hdfs dfsadmin -report)**:
  - Configured Capacity: **1.006,85 GB** (1 TB).
  - DFS Remaining: **943,96 GB** (93,75%).
  - Live datanodes: **1 node** (`127.0.0.1:9866`, hostname: `NhatNguyen.localdomain`, Decommission Status: Normal).

---

### III. BẢNG ĐỐI CHIẾU SỐ TRANG TÀI LIỆU HỌC PHẦN ĐÃ XÁC MINH

| Tài liệu Học phần | Các Trang Trích dẫn Đã Xác minh | Nội dung Vận dụng Thực tế trong Code & Pipeline |
| :--- | :--- | :--- |
| **Bài 1. Giới thiệu về Big Data** | Trang 5–6 (5V: Volume, Variety, Veracity)<br>Trang 14–16 (Kiến trúc phân tầng Big Data) | - Xử lý khối lượng lớn (Volume): 491.232 dòng giờ Open-Meteo, 22.160 ô lưới.<br>- Phân tầng kiến trúc: Ingestion (API/GIS) -> Raw Lake -> Staging Parquet. |
| **Bài 1B. Cơ bản về Phân tích dữ liệu** | Trang 3–4 (Dữ liệu thô và cấu trúc dữ liệu)<br>Trang 12–14 (Quy trình phân tích 5 bước) | - Bảo tồn dữ liệu thô nguyên bản (Raw JSON, Raw GPKG, Raw GeoTIFF).<br>- Tuân thủ quy trình: Thu thập -> Tiền xử lý -> Phân tích -> Đánh giá. |
| **Bài 2. Hadoop** | Trang 10–15 (Kiến trúc HDFS, NameNode, DataNode) | - Kiểm thử cụm HDFS thực tế với NameNode, DataNode và SecondaryNameNode.<br>- Tích hợp Hadoop WinUtils 3.3.6 trên Windows để Spark ghi Parquet. |
| **Bài 4. Cơ bản về Apache Spark** | Trang 12–16 (SparkSession local[*], SparkContext)<br>Trang 23–28 (RDD & DataFrame cơ bản)<br>Trang 30–36 (Transformation & Action) | - Khởi tạo `SparkSession` đồng nhất với cấu hình bộ nhớ Driver 4GB.<br>- Quản lý thực thi song song, tối ưu hóa qua PySpark Worker. |
| **Bài 5. SparkSQL** | Trang 7–15 (StructType, StructField)<br>Trang 16–22 (printSchema, show, count)<br>Trang 30–40 (select, filter, withColumn, groupBy, join) | - Định nghĩa Schema tường minh cho tất cả DataFrame.<br>- Sử dụng `left_anti` join hai chiều để kiểm định toàn vẹn khóa không gian và khí hậu.<br>- Đăng ký TempView và thực thi câu truy vấn SQL tổng hợp khí hậu và độ dốc. |
| **Bài 6. Chuẩn bị dữ liệu** | Trang 5–8 (Kiểm tra Schema & Casting kiểu dữ liệu)<br>Trang 14–16 (isNull, xử lý dữ liệu khuyết thiếu)<br>Trang 23–26 (Thống kê mô tả describe) | - Xử lý mã khuyết thiếu NASA POWER (`-999.0`).<br>- Thống kê mô tả bằng `describe()` cho 8 biến khí hậu và các chỉ số địa hình.<br>- Bảo toàn 21 ô thiếu tự nhiên của DEM bằng `isNull()`. |
| **Bài 7. Thư viện ML** | Trang 5–15 (MLlib Pipeline, VectorAssembler) | - Chuẩn bị cấu trúc dữ liệu Staging Parquet chuẩn mực cho bước Feature Engineering và Huấn luyện mô hình tiếp theo. |
| **HTTTK45 - Giới thiệu môn học** | Quy định môn học và tiêu chuẩn đầu ra | - Xây dựng dự án hoàn chỉnh, tuân thủ nghiêm ngặt kỹ thuật môn học. |
