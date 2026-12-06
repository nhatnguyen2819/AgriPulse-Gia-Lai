# Báo cáo Giai đoạn 1: Kiểm tra Môi trường & Thu thập Dữ liệu Đa nguồn (AgriPulse Gia Lai)

**Ngày kiểm chứng:** 02/12/2026  
**Môi trường thực thi:** Bản sao cô lập `.runtime/notebook_audit_workspace` (không sửa đổi dữ liệu gốc trong `data/raw/` và `data/reference/`, xác nhận 146/146 tệp giữ nguyên SHA-256).  
**Trạng thái thực thi Giai đoạn 1:** **12/12 notebooks PASS** (`01_00` đến `01_11`).

---

## Phần A. Kiểm tra Môi trường Thực thi & Hạ tầng GIS / Big Data

| Thành phần | Phiên bản / Kết quả kiểm tra thực tế | Ghi chú kỹ thuật & xử lý phát sinh |
|---|---|---|
| Python Interpreter & Kernel | Python `3.13.15` (64-bit AMD64) — `C:\Users\DELL\AppData\Local\Programs\Python\Python313\python.exe`, Jupyter kernel `python3` | Đồng nhất `PYSPARK_PYTHON` và `PYSPARK_DRIVER_PYTHON` qua [src/notebook_runtime.py](file:///D:/BigData/AgriPulse_GiaLai/src/notebook_runtime.py). |
| Java & Spark | OpenJDK `17.0.10`, Apache Spark `4.2.0` (`local[*]`), `HADOOP_HOME=D:\hadoop` | Cấu hình `-Djava.library.path=D:/hadoop/bin` và `spark.sql.execution.arrow.pyspark.enabled=true`. |
| Hadoop HDFS (WSL2 Ubuntu) | Daemon sống qua `start-dfs.sh`: `NameNode`, `DataNode`, `SecondaryNameNode` (`172.27.81.146:9000`), `Safe mode is OFF` | Web UI `localhost:9870` cần `NO_PROXY=localhost,127.0.0.1` do môi trường Windows có `http_proxy=http://127.0.0.1:56992`. |
| GIS Vector / GeoPandas / GDAL | GeoPandas `1.2.0`, Pyogrio `0.13.0` (`GDAL 3.12.4`), Shapely `2.2.0`, PyProj `3.8.0` | Không gặp lỗi GDAL DLL trên `.gpkg` và `.geojson`; driver đọc/ghi `raw` hoạt động ổn định. |
| GIS Raster (`rasterio`) | `rasterio` **không được cài đặt** (`ModuleNotFoundError: No module named 'rasterio'`) | Các notebook raster (`01_05`, `01_06`, `01_07`) đọc trực tiếp ma trận GeoTIFF qua `Pillow` (`PIL.Image`) + `numpy` kết hợp transform tọa độ chuẩn; **không dùng rasterio**. |
| Khoa học dữ liệu & Windows App Control | Pandas `3.0.6`, NumPy `2.5.4`, PyArrow `26.0.1`; `numpy.random` & `scipy.sparse._sparsetools` **PASS**; `sklearn.ensemble` **bị Windows Application Control chặn DLL** (`_argkmin_classmode`) | Không có notebook, module `src/`, hay `tests/` nào sử dụng `sklearn`; toàn bộ ML sử dụng PySpark MLlib. |

---

## Phần B. Bảng Kiểm kê Toàn diện Các Nguồn Dữ liệu (11+ Nhóm Nguồn)

| Mã nguồn | Tên nguồn & đường dẫn chính thức | Phương pháp thu thập | Công cụ / Thư viện | Phạm vi không gian & thời gian | Độ phân giải nguồn | Số tệp & dung lượng thực tế (raw) | Đầu ra Staging / Tham chiếu (số dòng x cột) | Mục đích & ghi chú kiểm chứng |
|---|---|---|---|---|---|---|---|---|
| **SRC_01** NASA POWER | NASA POWER Monthly API (`https://power.larc.nasa.gov/api/temporal/monthly/point`, MERRA-2) | REST API JSON (13 điểm lưới, lọc bỏ tháng 13) | `requests`, `json`, `PySpark` | Toàn vùng nghiên cứu (12.75–14.75°N, 107.188–109.062°E); **2005–2025** (21 năm × 12 tháng) | `0.5° × 0.625°` (~55 km) | 15 tệp (13 JSON trạm + 1 test JSON + 1 CSV); **1,033,431 bytes** (0.99 MB) | `climate_nasa_power_staging.parquet` (**3,276 × 13**) | Khí hậu chuẩn dài hạn 21 năm cho `03_04`, `04_01`, `04_03`, `04_04`, DSS 12 tháng. |
| **SRC_02a** Open-Meteo Historical | Open-Meteo Archive API (`https://archive-api.open-meteo.com/v1/archive`) | REST API JSON theo giờ (28 điểm huyện/trạm) | `requests`, `PySpark` | 28 điểm đại diện Tây Gia Lai (20) & Bình Định (8); **2 năm theo giờ** (17,544 giờ/trạm) | ~1–11 km (ECMWF/ERA5) | 28 tệp JSON trong `data/raw/open_meteo/historical/` (gồm trong 58 tệp / 26.76 MB) | `open_meteo_historical_staging.parquet` (**491,232 × 16**) | Phân tích dao động khí hậu ngắn/trung hạn, rủi ro ngập úng/hạn cục bộ theo tiểu vùng (`04_03`). |
| **SRC_02b** Open-Meteo Forecast | Open-Meteo Forecast API (`https://api.open-meteo.com/v1/forecast`) | REST API JSON theo giờ (28 điểm, 7 ngày = 168 giờ/trạm) | `requests`, `PySpark`, `backend/weather_updater.py` | 28 điểm toàn vùng; dự báo 7 ngày tới (168 giờ/trạm) | ~1–11 km (ECMWF IFS / ICON) | 28 tệp JSON forecast + 1 `forecast_status.json` + 1 `open_meteo_manifest.json` (tổng Open-Meteo **58 tệp, 28,063,126 bytes / 26.76 MB**) | `open_meteo_forecast_staging.parquet` (**4,704 × 16**) | Cảnh báo rủi ro xuống giống 7 ngày (mưa lớn trôi hạt, hạn/nắng nóng) trong DSS; tuyệt đối không dùng cho cả vụ 90–110 ngày. |
| **SRC_03a** GADM 4.1 | GADM 4.1 (`https://gadm.org/`) & ranh giới sáp nhập từ `GiaLai_GIS_1km.gpkg` | Đọc lớp Vector GPKG, `dissolve`/`unary_union`, chiếu UTM 49N | `geopandas`, `pyogrio`, `shapely`, `pyproj` | Tỉnh Gia Lai hợp nhất (17 ĐVHC Gia Lai cũ + 11 ĐVHC Bình Định cũ = **28 đơn vị**, **21,605.11 km²**) | Ranh giới vector ADM1/ADM2 (`EPSG:32649` & `EPSG:4326`) | 4 tệp trong `data/raw/boundaries/`; **986,423 bytes** (0.94 MB) + 2 tệp lưới trong `data/raw/grid/` (**24,728,487 bytes** / 23.58 MB) | `boundaries_districts_staging.parquet` (**28 × 12**); `grid_1km_staging.parquet` (**22,160 × 16**) | Khung không gian chuẩn `GL1K_000001..GL1K_022160` làm khóa chính toàn bộ hệ thống. |
| **SRC_03b** geoBoundaries | geoBoundaries API (`https://www.geoboundaries.org/api/current/gbOpen/VNM/ADM2/`) | Ghi nhận là **nguồn đối chiếu tùy chọn** trong `01_03` | `geopandas`, `requests` (tùy chọn) | Việt Nam ADM2 (đối chiếu) | Vector ADM2 | Không lưu tệp riêng trong raw audit | Tham chiếu kiểm chứng ranh giới trong `01_03` | Notebook `01_03` ghi rõ sử dụng GeoPackage đã thu thập, chưa gọi kiểm tra phiên bản API trực tiếp tại lần chạy này. |
| **SRC_04** DEM SRTM / AWS | AWS Open Data Terrain Tiles / SRTM (`elevation-tiles-prod`, `z=9`, `x=408..411`, `y=234..237`) | Tải 16 mảnh GeoTIFF `512×512`, ghép mosaic `2048×2048`, tính độ dốc bằng `numpy.gradient` hiệu chỉnh `cos(lat)` | `Pillow`, `numpy`, `geopandas`, `PySpark` | Khung `106.88–109.38°E`, `12.55–15.28°N`; tĩnh (địa hình) | Pixel `dx = 148.43 m`, `dy = 152.87 m` lấy mẫu về lưới 1 km | 17 tệp (16 `.tif` + 1 metadata JSON); **3,381,397 bytes** (3.22 MB) | `terrain_dem_1km_staging.parquet` (**22,160 × 13**) | Độ cao & độ dốc (ngưỡng TCVN 8409:2010), đặc trưng đầu vào K-Means & RF (`21` ô thiếu gốc). |
| **SRC_05** SoilGrids | ISRIC SoilGrids 250m v2.0 OGC WCS (`https://maps.isric.org/mapserv`, WCS 2.0.1) | OGC WCS tải 16 lớp GeoTIFF `720×854` (8 thuộc tính × 2 tầng `0-5cm`, `5-15cm`) | `Pillow`, `numpy`, `PySpark` | Lon `[107.45, 109.38]`, Lat `[12.99, 14.71]`; tĩnh | 250 m (~0.00208°), trung bình tầng 0–15 cm | 19 tệp (16 `.tif` + 3 JSON); **7,845,303 bytes** (7.48 MB) | `soilgrids_1km_staging.parquet` (**22,160 × 33**) | pH, cát, sét, thịt, SOC, CEC, dung trọng, đạm; **496 ô NULL** ở pH/dung trọng (đô thị/mặt nước). |
| **SRC_06** FAO GAEZ | FAO/IIASA GAEZ **v5** (`https://gaez.fao.org/`, tệp `GAEZ-V5.RES05-*.HP0120.AGERA5.HIST.{MZE,GRD}.{HRLM,HILM}.tif`) | Tải 12 lớp raster GeoTIFF toàn cầu `4320×2160`, cắt vùng Hàng `[903..924]`, Cột `[3449..3472]` | `Pillow`, `numpy`, `PySpark` | Toàn vùng Gia Lai; nền khí hậu lịch sử **AgERA5 2001–2020** (`HP0120`) | 5 arc-minute (~9 km) | 13 tệp (12 `.tif` + 1 manifest JSON); **28,952,122 bytes** (27.61 MB) | `gaez_1km_staging.parquet` (**22,160 × 21**) | **Lưu ý đối soát:** `sources.json` ban đầu ghi GAEZ v4 nhưng thực tế tải **GAEZ v5**. Dùng làm nhãn *năng suất tiềm năng* (không phải năng suất thu hoạch thực tế). |
| **SRC_07** NSO / Thống kê | `GiaLai_BinhDinh_Agri_Statistics_2015_2023.csv` (mô tả gắn NSO/NSO Cục Thống kê) | Đọc CSV tổng hợp cấp huyện 2015–2023 | `pandas`, `PySpark` | 28 huyện × 2 cây trồng × 9 năm (2015–2023) = **504 bản ghi** | Cấp huyện (ADM2), theo năm | 2 tệp (1 CSV + 1 manifest JSON); **68,567 bytes** (0.07 MB) | `nso_statistics_staging.parquet` (**504 × 11**) | Đối chiếu tham khảo xu hướng; **Bị gắn cờ `UNVERIFIED_LEGACY_SYNTHETIC`** trong `notebook_runtime.py` vì không có URL gốc NSO tải trực tiếp. |
| **SRC_08** Khuyến nông | Tổng hợp quy chuẩn địa phương & FAO/TCVN (`crop_calendar.csv`, `crop_requirements.csv`) | Tổng hợp tài liệu kỹ thuật thành bảng quy chuẩn CSV | `pandas`, `PySpark` | Tây Nguyên (Gia Lai) & Duyên hải (Bình Định); 2 cây trồng | Theo vùng sinh thái & ngưỡng vật lý/hóa học | 2 tệp CSV; **6,384 bytes** (0.01 MB) | `agronomy_calendar_staging.parquet` (**8 × 17**), `agronomy_requirements_staging.parquet` (**12 × 14**) | Quy tắc nông học & lịch thời vụ Hè-Thu, Đông-Xuân, Thu-Đông cho DSS (`05_01`–`05_05`). |
| **SRC_09** Giá nông sản | `agricultural_commodity_prices_2018_2024.csv` (mô tả Agro.gov.vn) | Đọc CSV chuỗi tháng 2018–2024 | `pandas`, `PySpark` | Tỉnh Gia Lai; **2018–2024** (84 tháng) | Theo tháng | 2 tệp (1 CSV + 1 manifest JSON); **11,383 bytes** (0.01 MB) | `agricultural_prices_staging.parquet` (**84 × 10**) | Tham khảo biến động giá ngô/lạc/ure; **Bị gắn cờ `UNVERIFIED_LEGACY_SYNTHETIC`** (`01_10` ghi rõ sinh từ hệ số giả định) -> **loại bỏ dự báo lợi nhuận khỏi DSS**. |
| **SRC_10** Hạ tầng (xấp xỉ OSM) | `infrastructure_features_1km.csv` (nút tọa độ Quốc lộ/Tỉnh lộ/Hồ/Pleiku/Cảng Quy Nhơn) | Tính khoảng cách Euclid không gian từ tọa độ các nút hạ tầng nhập tay | `numpy`, `PySpark` | 22,160 ô lưới 1 km | 1 km (tọa độ nút nhập tay) | 2 tệp (1 CSV + 1 manifest JSON); **2,562,164 bytes** (2.44 MB) | `infrastructure_osm_staging.parquet` (**22,160 × 12**) | **Bị gắn cờ `APPROXIMATE_HAND_ENTERED_NODES`** — không phải mạng đường OSM `.osm.pbf` tải thực từ Geofabrik; loại khỏi đầu vào mô hình sinh thái ML. |

---

## Phần C. Chi tiết Thực thi Từng Notebook Giai đoạn 1 (`01_00` – `01_11`)

### Notebook `01_00_KiemKeDuLieu.ipynb` (Thời gian chạy: 25.159s — PASS)
1. **Công việc thực hiện:** Kiểm kê toàn bộ dữ liệu hiện có (NASA POWER CSV, GIS `.gpkg` và `.geojson`, danh mục `data_catalog.csv`), xác minh Python interpreter, GDAL/Pyogrio, driver GeoPackage/GeoJSON và cấu trúc schema ban đầu.
2. **Công cụ / kỹ thuật:** Python 3.13.15, PySpark `4.2.0` (`local[*]`), `geopandas`, `pyogrio` (`GDAL 3.12.4`), `shapely`.
3. **Cơ sở lý thuyết & công thức:** Tham chiếu *Bài 1 & Bài 1B (Tổng quan Big Data & Hồ sơ dữ liệu)* — chuẩn hóa metadata, kiểm tra tính nhất quán hệ quy chiếu (CRS) giữa dữ liệu phẳng UTM 49N (`EPSG:32649`) và tọa độ địa lý WGS 84 (`EPSG:4326`).
4. **Thao tác thực hiện:** Đọc CSV khí hậu bằng PySpark, kiểm tra mã thiếu `-999.0`, đọc `GiaLai_GIS_1km.gpkg` kiểm tra 3 lớp vector (`GiaLai_Boundary_UTM49N`, `Grid_1km_UTM49N`, `DonViCu_ADM2_UTM49N`), đối chiếu GeoJSON `22,160` đa giác.
5. **Đoạn mã thực tế tiêu biểu:**
```python
df_nasa.select([fn.sum(fn.when(fn.col(c) == -999.0, 1).otherwise(0)).alias(c) for c in climate_cols])
layers = pyogrio.list_layers(gpkg_path)
```
6. **Dữ liệu đầu vào:** `Climate_Data_NASA_POWER.csv` (3,276 dòng), `GiaLai_GIS_1km.gpkg`, `gialai_grid_1km_wgs84.geojson`.
7. **Kết quả thực thi:** Khớp 13 điểm lưới MERRA-2 (2005–2025), `3,276 × 13`, `0` giá trị `-999.0` hay `NULL`; GeoJSON hợp lệ `22,160` đa giác (`MultiPolygon`/`Polygon`).
8. **Vấn đề giải quyết:** Xác nhận hoàn toàn không có lỗi GDAL DLL khi đọc/ghi GPKG/GeoJSON và đồng bộ trình thông dịch PySpark.
9. **Đánh giá & nhận xét:** Kiểm kê minh bạch dữ liệu khởi nguồn; phát hiện sớm thiếu thư viện `rasterio` để chuyển sang hướng đọc GeoTIFF bằng Pillow/NumPy ở các bước sau.
10. **Tệp minh chứng:** [01_00_KiemKeDuLieu.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_00_KiemKeDuLieu.txt)

---

### Notebook `01_01_ThuThap_NASA_POWER.ipynb` (Thời gian chạy: 109.484s — PASS)
1. **Công việc thực hiện:** Thu thập (hoặc tái sử dụng cache đã tải hợp lệ) 13 điểm lưới khí hậu NASA POWER MERRA-2 (2005–2025), bóc tách JSON, lọc bỏ bản ghi tháng 13 (trung bình năm của NASA), đối chiếu chéo 1:1 với bản đối chứng và lưu Parquet.
2. **Công cụ / kỹ thuật:** `requests`, `json`, `hashlib` (SHA-256), PySpark DataFrame & `StructType` tường minh, `left_anti` join.
3. **Cơ sở lý thuyết & công thức:** *Bài 5 (SparkSQL & Schema tường minh, trang 16–22)* — định nghĩa `StructType`, lọc bản ghi tổng hợp (`month > 12`), kiểm tra toàn vẹn khóa kép `(climate_cell_id, year_month)` bằng `left_anti` join.
4. **Thao tác thực hiện:** Quét 13 tọa độ MERRA-2 (`12.75..14.75°N, 107.188..109.062°E`), giữ cache JSON cục bộ (~50.9 KB/tệp), phân tích JSON tạo bảng phẳng 13 cột, kiểm tra `max_diff` và `missing == -999.0`, xuất CSV + Parquet.
5. **Đoạn mã thực tế tiêu biểu:**
```python
if month > 12:
    continue
missing_in_recon = df_reference.join(df_reconstructed, on=["climate_cell_id", "year_month"], how="left_anti")
```
6. **Dữ liệu đầu vào:** 13 tệp `NASA_MERRA2_*.json` + `data/reference/Climate_Data_NASA_POWER.csv`. **Thuộc tính & đơn vị:** `T2M`, `T2M_MAX`, `T2M_MIN` (`°C`), `PRECTOTCORR` (`mm/day`), `RH2M` (`%`), `WS10M` (`m/s`), `ALLSKY_SFC_SW_DWN` (`MJ/m²/day`).
7. **Kết quả thực thi:** `3,276` dòng × `13` cột (`13 × 21 năm × 12 tháng`), `0` khóa trùng, `0` bản ghi thiếu (`left_anti == 0`), `0` giá trị `-999.0`. Xuất `Climate_Data_NASA_POWER_Reconstructed.csv` (`320,176 bytes`) và `climate_nasa_power_staging.parquet`.
8. **Vấn đề giải quyết:** Tránh trùng lặp năm do bản ghi tháng 13 và đảm bảo tính tái lập chính xác tuyệt đối không làm biến dạng chuỗi thời gian khí hậu 21 năm.
9. **Đánh giá & nhận xét:** Độ phân giải gốc `0.5° × 0.625°` rất thô (~55 km), chỉ có 13 điểm lưới cho toàn vùng 21,605 km²; do đó khi gán về 22,160 ô lưới 1 km ở bước tích hợp, dữ liệu phản ánh vùng khí hậu nội suy gần nhất chứ không phải quan trắc vi khí hậu 1 km thực địa.
10. **Tệp minh chứng:** [01_01_ThuThap_NASA_POWER.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_01_ThuThap_NASA_POWER.txt)

---

### Notebook `01_02_ThuThap_OpenMeteo.ipynb` (Thời gian chạy: 85.534s — PASS)
1. **Công việc thực hiện:** Quản lý bộ dữ liệu lịch sử 2 năm theo giờ (`28` điểm × `17,544` giờ) và dự báo 7 ngày theo giờ (`28` điểm × `168` giờ) từ Open-Meteo Archive & Forecast APIs.
2. **Công cụ / kỹ thuật:** `requests`, `json`, PySpark DataFrame.
3. **Cơ sở lý thuyết & công thức:** *Bài 1 (Dữ liệu chuỗi thời gian)* và *Bài 5 (Phân tích đa chiều theo vùng)* — tách biệt rõ dữ liệu quan sát/tái phân tích ngắn hạn với dự báo tức thời 7 ngày.
4. **Thao tác thực hiện:** Nạp 28 tệp JSON historical (~988 KB/tệp) và 28 tệp JSON forecast (~11.3 KB/tệp) cho 20 trạm Gia Lai cũ và 8 trạm Bình Định cũ; chuẩn hóa bảng 16 cột, kiểm tra null và xuất Parquet Staging.
5. **Đoạn mã thực tế tiêu biểu:**
```python
df_stations_spark = spark.createDataFrame([(s["station_id"], s["name"], s["region"], float(s["lat"]), float(s["lon"])) for s in stations], ...)
```
6. **Dữ liệu đầu vào:** 56 tệp JSON trong `data/raw/open_meteo/{historical,forecast}/`. **Thuộc tính & đơn vị:** `temperature_2m` (`°C`), `precipitation` (`mm`), `relative_humidity_2m` (`%`), `wind_speed_10m` (`km/h` hoặc `m/s`), `soil_moisture_0_to_7cm` (`m³/m³`).
7. **Kết quả thực thi:** `open_meteo_historical_staging.parquet` (**491,232 dòng × 16 cột**) và `open_meteo_forecast_staging.parquet` (**4,704 dòng × 16 cột**), `0` khóa `(station_id, time_iso)` trùng lặp hoặc null.
8. **Vấn đề giải quyết:** Giữ nguyên dữ liệu cache để không phụ thuộc mạng hay ghi đè kết quả lịch sử trong lần audit, đồng thời kiểm chứng sự khác biệt khí hậu Tây Nguyên (Pleiku ~1,520 mm/2 năm mẫu) và Duyên hải.
9. **Đánh giá & nhận xét:** Rất hữu ích cho cảnh báo rủi ro xuống giống 7 ngày (thời điểm xuống giống), nhưng chỉ có 28 trạm đại diện và chuỗi 2 năm historical chưa đủ dài để thay thế chuẩn khí hậu 21 năm của NASA POWER.
10. **Tệp minh chứng:** [01_02_ThuThap_OpenMeteo.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_02_ThuThap_OpenMeteo.txt)

---

### Notebook `01_03_ThuThap_RanhGioi_GIS.ipynb` (Thời gian chạy: 70.943s — PASS)
1. **Công việc thực hiện:** Xử lý ranh giới hành chính hợp nhất 28 đơn vị cấp huyện (17 Gia Lai + 11 Bình Định) từ GeoPackage GADM 4.1, kiểm tra hợp lệ hình học (`is_valid`) và xuất các lớp ranh giới UTM 49N & WGS 84.
2. **Công cụ / kỹ thuật:** `geopandas`, `pyogrio`, `shapely`, PySpark DataFrame.
3. **Cơ sở lý thuyết & công thức:** Hệ quy chiếu chiếu phẳng UTM Zone 49N (`EPSG:32649`, đơn vị mét) để tính diện tích chính xác (`21,605.11 km²`) trước khi chuyển về `EPSG:4326` phục vụ Web GIS.
4. **Thao tác thực hiện:** Đọc `GiaLai_GIS_1km.gpkg`, kiểm tra `is_valid == True` trên toàn bộ 28 đa giác, thực hiện `unary_union` thành 1 đa giác tỉnh hợp nhất, kiểm tra Bounding Box `[116225.22, 1437891.83, 323744.84, 1626491.85]`, ghi 4 tệp vector vào `data/raw/boundaries/` và Parquet vào `staging/`.
5. **Đoạn mã thực tế tiêu biểu:**
```python
assert gdf_districts.geometry.is_valid.all()
total_area_km2 = gdf_boundary.geometry.area.sum() / 1e6
```
6. **Dữ liệu đầu vào:** `data/reference/GiaLai_GIS_1km.gpkg` (3 lớp).
7. **Kết quả thực thi:** `boundaries_districts_staging.parquet` (**28 dòng × 12 cột**), diện tích hợp nhất `21,605.11 km²`, `0` lỗi hình học. `geoBoundaries` không gọi trực tiếp qua API trong lần chạy này.
8. **Vấn đề giải quyết:** Thống nhất ranh giới tỉnh Gia Lai mới sau sáp nhập (bao gồm Tây Gia Lai và Đông Gia Lai/Bình Định) làm cơ sở không gian chung.
9. **Đánh giá & nhận xét:** Dữ liệu vector chuẩn xác và sạch; cần lưu ý ranh giới cấp huyện ở đây dùng đơn vị trước sáp nhập (`DonViCu_ADM2_UTM49N` gồm 28 ĐVHC) để giữ khả năng đối sánh lịch sử NSO.
10. **Tệp minh chứng:** [01_03_ThuThap_RanhGioi_GIS.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_03_ThuThap_RanhGioi_GIS.txt)

---

### Notebook `01_04_TaoLuoi_KhongGian_1km.ipynb` (Thời gian chạy: 70.661s — PASS)
1. **Công việc thực hiện:** Tạo lưới vuông chuẩn `1,000 m × 1,000 m` trên `EPSG:32649`, cắt giao với ranh giới hợp nhất, gán đơn vị hành chính cấp huyện (kể cả 22 ô biên), xuất GPKG, GeoJSON và Parquet.
2. **Công cụ / kỹ thuật:** `shapely.geometry.box`, `geopandas.overlay`/`sjoin`, PySpark (`left_anti` đối chứng).
3. **Cơ sở lý thuyết & công thức:** Khung lưới mở rộng `208 cột × 190 hàng = 39,520 ô` phủ kín `[116,000..324,000] × [1,437,000..1,627,000] m`, chỉ giữ các ô có giao cắt với ranh giới tỉnh và tính `coverage_ratio = intersect_area_km2 / 1.0`.
4. **Thao tác thực hiện:** Sinh hình học lưới, giao cắt trong `13.09s`, xử lý gán 22 ô biên bằng khoảng cách gần nhất, đối chứng chéo diện tích (`21,605.1064 km²`, chênh lệch `0.000000 km²`) và khóa `grid_id` với bộ đối chứng cũ (`left_anti == 0`).
5. **Đoạn mã thực tế tiêu biểu:**
```python
gdf_grid = gpd.overlay(gdf_fishnet, gdf_boundary, how="intersection")
```
6. **Dữ liệu đầu vào:** `gialai_binhdinh_boundary_utm49n.gpkg`, `gialai_binhdinh_districts_utm49n.gpkg`.
7. **Kết quả thực thi:** Đúng **22,160 ô lưới** (`GL1K_000001`–`GL1K_022160`), `gialai_grid_1km_utm49n.gpkg` (`7.38 MB`), `gialai_grid_1km_wgs84.geojson` (`16.20 MB`), `grid_1km_staging.parquet` (**22,160 × 16**). `is_boundary_cell` chiếm ~4.90% (`mean coverage_ratio = 0.9750`).
8. **Vấn đề giải quyết:** Đảm bảo tái tạo lưới 1 km khớp 1:1 (99.9999%) với hệ quy chiếu và khóa `grid_id` tham chiếu, giải quyết hoàn toàn các ô biên nhỏ.
9. **Đánh giá & nhận xét:** Nền tảng không gian vững chắc cho mọi phép join đa nguồn phía sau; lưu ý các ô biên siêu nhỏ (`min coverage_ratio = 4.4e-7`) vẫn được tính là 1 bản ghi ô lưới khi thống kê tỷ lệ ô.
10. **Tệp minh chứng:** [01_04_TaoLuoi_KhongGian_1km.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_04_TaoLuoi_KhongGian_1km.txt)

---

### Notebook `01_05_ThuThap_DEM.ipynb` (Thời gian chạy: 148.359s — PASS)
1. **Công việc thực hiện:** Đọc 16 mảnh raster DEM (AWS Terrain Tiles / SRTM `z=9`), ghép ma trận mosaic `2048 × 2048`, tính độ dốc địa hình có hiệu chỉnh vĩ độ, trích xuất thống kê vùng cho 22,160 ô lưới và phân hạng độ dốc theo TCVN 8409:2010.
2. **Công cụ / kỹ thuật:** `Pillow` (`Image`), `numpy.gradient`, `math.cos(radians(lat))`, PySpark.
3. **Cơ sở lý thuyết & công thức:** Đạo hàm bậc nhất mặt địa hình $\text{slope (deg)} = \arctan\left(\sqrt{(\partial z/\partial x)^2 + (\partial z/\partial y)^2}\right) \times \frac{180}{\pi}$ với khoảng cách pixel `dx = 148.43 m`, `dy = 152.87 m`.
4. **Thao tác thực hiện:** Ghép 16 GeoTIFF (`3.22 MB`) -> tính ma trận độ cao (`-1240m..2565m`) & độ dốc (`0°..81.54°`) -> trích `mean, median, min, max, std` cho 22,160 ô -> đối chiếu `left_anti == 0` -> phân loại `S1/S2/S3/N` cho Ngô và Lạc.
5. **Đoạn mã thực tế tiêu biểu:**
```python
dz_dy, dz_dx = np.gradient(mosaic, dy_m, dx_m)
slope_deg_arr = np.degrees(np.arctan(np.sqrt(dz_dx**2 + dz_dy**2)))
```
6. **Dữ liệu đầu vào:** 16 tệp `dem_z9_x*_y*.tif` + `grid_1km_staging.parquet`.
7. **Kết quả thực thi:** `terrain_dem_1km_staging.parquet` (**22,160 × 13**); phát hiện **21 ô khuyết thiếu tự nhiên (0.095%)** ở vùng biên/ven biển; độ cao trung bình `451.19 m` (min `-32.56 m`, max `1672.33 m`), độ dốc TB `7.01°` (max `32.78°`).
8. **Vấn đề giải quyết:** Vượt qua việc thiếu `rasterio` bằng đọc trực tiếp pixel GeoTIFF qua `Pillow + NumPy` và giữ nguyên giá trị `NULL` cho 21 ô thiếu để bước tiền xử lý xử lý minh bạch.
9. **Đánh giá & nhận xét:** Khớp hoàn toàn về giá trị trung bình địa hình; 38 ô có `elevation < 0 m` được nhận diện chính xác là vùng mặt nước/đầm phá ven biển Bình Định.
10. **Tệp minh chứng:** [01_05_ThuThap_DEM.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_05_ThuThap_DEM.txt)

---

### Notebook `01_06_ThuThap_SoilGrids.ipynb` (Thời gian chạy: 120.358s — PASS)
1. **Công việc thực hiện:** Nạp 16 lớp raster GeoTIFF SoilGrids 250m v2.0 (`8` chỉ tiêu × `2` tầng độ sâu `0–5 cm` và `5–15 cm`), lấy mẫu theo 22,160 tâm ô lưới, quy đổi đơn vị chuẩn nông học, tính trung bình gia quyền tầng mặt `0–15 cm` và phân loại cơ giới đất USDA.
2. **Công cụ / kỹ thuật:** `Pillow`, `numpy`, PySpark DataFrame, hệ số quy đổi ISRIC (`pH × 0.1`, `SOC × 0.1`, `sand/clay/silt × 0.1`, `bdod × 0.01`, `cec × 0.1`, `nitrogen × 0.01`).
3. **Cơ sở lý thuyết & công thức:** Trung bình tầng mặt `0–15 cm`: $X_{0-15} = \frac{1}{3} X_{0-5} + \frac{2}{3} X_{5-15}$ (gia quyền theo độ dày tầng `5 cm` và `10 cm`).
4. **Thao tác thực hiện:** Đọc 16 lớp `720 × 854` (`7.48 MB`) -> trích giá trị tại tọa độ 22,160 ô -> quy đổi đơn vị -> phân loại tam giác cơ giới USDA -> kiểm tra missing & `left_anti == 0`.
5. **Đoạn mã thực tế tiêu biểu:**
```python
ph_0_15 = (ph_0_5 * 5.0 + ph_5_15 * 10.0) / 15.0
```
6. **Dữ liệu đầu vào:** 16 tệp `.tif` SoilGrids (WCS cache) + `grid_1km_staging.parquet`.
7. **Kết quả thực thi:** `soilgrids_1km_staging.parquet` (**22,160 × 33**); phát hiện **496 ô NULL (2.238%)** ở `phh2o_0_15cm_pH` và `bdod_0_15cm_g_cm3` (vùng đô thị/mặt nước), `pH` thô dao động `5.20 – 6.70` (TB `5.82`), `sand = 0.0–42.23%`, `clay = 0.0–42.17%`, `soc = 0.0–92.63 g/kg`.
8. **Vấn đề giải quyết:** Phát hiện thực trạng các ô NoData trong lớp cơ giới/SOC/CEC được mã hóa thành `0.0` (đây là nguyên nhân trực tiếp dẫn đến việc Cụm 3 trong K-Means có `sand=0, clay=0` và PySpark `stat.corr` cần chú ý ở Giai đoạn 3).
9. **Đánh giá & nhận xét:** Cần phân biệt rõ 496 ô `0.0` là mặt nước/đô thị được SoilGrids mask chứ không phải đất cát/sét 0% ngoài thực địa; giữ nguyên thông số thực tế để đánh giá minh bạch.
10. **Tệp minh chứng:** [01_06_ThuThap_SoilGrids.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_06_ThuThap_SoilGrids.txt)

---

### Notebook `01_07_ThuThap_FAO_GAEZ.ipynb` (Thời gian chạy: 52.439s — PASS)
1. **Công việc thực hiện:** Đọc 12 lớp raster GeoTIFF toàn cầu FAO GAEZ v5 (`4320 × 2160`, độ phân giải `5 arc-minute` ~9 km) cho Ngô (`MZE`) và Lạc (`GRD`) ở 2 chế độ nước trời (`HRLM`) và có tưới (`HILM`), trích xuất chỉ số thích nghi (`SIX/SXX`) và năng suất tiềm năng (`YXX`, `kg/ha`) cho 22,160 ô lưới.
2. **Công cụ / kỹ thuật:** `Pillow`, `numpy`, PySpark DataFrame.
3. **Cơ sở lý thuyết & công thức:** Chuyển đổi tọa độ kinh/vĩ độ sang chỉ số hàng/cột toàn cầu (hàng `[903..924]`, cột `[3449..3472]`); tách rạch ròi khái niệm **năng suất tiềm năng mô hình sinh thái** với năng suất thu hoạch thực tế.
4. **Thao tác thực hiện:** Kiểm tra 12 tệp GeoTIFF GAEZ v5 (`27.61 MB`) -> lấy mẫu theo 22,160 tâm ô lưới -> đánh dấu 48 ô mặt nước (`0.22%`) -> ánh xạ phân hạng `S2/S3/N` -> lưu Staging.
5. **Đoạn mã thực tế tiêu biểu:**
```python
row = int((90.0 - lat) / (180.0 / 2160))
col = int((lon + 180.0) / (360.0 / 4320))
```
6. **Dữ liệu đầu vào:** 12 tệp `GAEZ-V5.RES05-*.tif` + `grid_1km_staging.parquet`.
7. **Kết quả thực thi:** `gaez_1km_staging.parquet` (**22,160 × 21**); Ngô nước trời: `S2=5,033` (22.71%, TB `6,153.8 kg/ha`), `S3=16,852` (76.05%, TB `3,872.6 kg/ha`), `N=275` (1.24%); Lạc nước trời: `S2=7,936` (35.81%, TB `2,229.9 kg/ha`), `S3=13,949` (62.95%, TB `1,845.1 kg/kg`), `N=275`.
8. **Vấn đề giải quyết:** Phát hiện sự lệch phiên bản metadata ban đầu (`config/sources.json` ghi v4 trong khi dữ liệu tải về là **FAO GAEZ v5 - AgERA5 2001–2020**).
9. **Đánh giá & nhận xét:** Độ phân giải gốc ~9 km khiến nhiều ô 1 km lân cận nhận cùng giá trị GAEZ (đặc trưng dạng bậc thang), giải thích trực tiếp hiện tượng tự tương quan không gian trong bài toán hồi quy `04_04` / `06_02`.
10. **Tệp minh chứng:** [01_07_ThuThap_FAO_GAEZ.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_07_ThuThap_FAO_GAEZ.txt)

---

### Notebook `01_08_ThuThap_NSO.ipynb` (Thời gian chạy: 20.698s — PASS)
1. **Công việc thực hiện:** Đọc và phân tích dữ liệu thống kê nông nghiệp cấp huyện 2015–2023 (`GiaLai_BinhDinh_Agri_Statistics_2015_2023.csv`), đối chiếu sản lượng/năng suất giữa hai tiểu vùng và so với GAEZ.
2. **Công cụ / kỹ thuật:** `pandas`, PySpark DataFrame, `notebook_runtime.update_catalog_entries`.
3. **Cơ sở lý thuyết & công thức:** Thống kê tổng hợp cấp huyện theo năm; nguyên tắc kiểm định nguồn dữ liệu trước khi sử dụng làm nhãn huấn luyện.
4. **Thao tác thực hiện:** Nạp 504 dòng (28 huyện × 2 cây × 9 năm), tính top 5 huyện ngô/lạc năm 2023 (VD: Chư Prông 54,912 tấn ngô; Phù Cát 13,013 tấn lạc), lưu Parquet và cập nhật cờ cảnh báo catalog.
5. **Đoạn mã thực tế tiêu biểu:**
```python
update_catalog_entries(..., status="UNVERIFIED_LEGACY_SYNTHETIC")
```
6. **Dữ liệu đầu vào:** `GiaLai_BinhDinh_Agri_Statistics_2015_2023.csv` (504 × 11, `68,178 bytes`).
7. **Kết quả thực thi:** `nso_statistics_staging.parquet` (**504 × 11**); năm 2023 năng suất TB ngô đạt `5.69 tấn/ha` (Gia Lai) và `6.25 tấn/ha` (Bình Định); Lạc đạt `2.50 tấn/ha` và `3.12 tấn/ha`.
8. **Vấn đề giải quyết:** Minh bạch hóa nguồn gốc dữ liệu — không coi bảng CSV lưu truyền là số liệu điều tra NSO chính thức nếu thiếu URL/tài liệu gốc xác thực.
9. **Đánh giá & nhận xét:** Đúng quy chuẩn liêm chính dữ liệu: gắn cờ `UNVERIFIED_LEGACY_SYNTHETIC`, chỉ dùng để đối chiếu xu hướng tham khảo, không đưa vào huấn luyện ML.
10. **Tệp minh chứng:** [01_08_ThuThap_NSO.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_08_ThuThap_NSO.txt)

---

### Notebook `01_09_ThuThap_KhuyenNong.ipynb` (Thời gian chạy: 16.077s — PASS)
1. **Công việc thực hiện:** Chuẩn hóa dữ liệu khuyến nông (`crop_calendar.csv` và `crop_requirements.csv`) thành 2 bảng Parquet phục vụ động cơ luật DSS.
2. **Công cụ / kỹ thuật:** `pandas`, PySpark DataFrame.
3. **Cơ sở lý thuyết & công thức:** Chuẩn đánh giá đất đai FAO (1976/2007) kết hợp TCVN 8409:2010 và khuyến cáo thời vụ Tây Nguyên / Duyên hải Nam Trung Bộ.
4. **Thao tác thực hiện:** Đọc 2 tệp CSV (`8 × 17` và `12 × 14`), kiểm tra không có null ở các trường quy tắc chính, ghi sang Staging layer.
5. **Đoạn mã thực tế tiêu biểu:**
```python
df_cal.write.mode("overwrite").parquet(str(PROJECT_ROOT / "data/staging/agronomy_calendar_staging.parquet"))
```
6. **Dữ liệu đầu vào:** `crop_calendar.csv` (8 × 17), `crop_requirements.csv` (12 × 14).
7. **Kết quả thực thi:** `agronomy_calendar_staging.parquet` (**8 × 17**) và `agronomy_requirements_staging.parquet` (**12 × 14**), lưu đầy đủ lịch vụ Hè-Thu (tháng 4–5), Thu-Đông (tháng 7–8), Đông-Xuân (tháng 12–1).
8. **Vấn đề giải quyết:** Số hóa các quy tắc khuyến nông dạng văn bản thành bảng chuẩn hóa có cấu trúc phục vụ nối bảng Spark ở Giai đoạn 5.
9. **Đánh giá & nhận xét:** Bảng quy chuẩn gọn, tường minh; tuy nhiên ngưỡng nông học cụ thể cần tiếp tục đối chiếu thực nghiệm đồng ruộng từng huyện trước khi áp dụng sản xuất đại trà.
10. **Tệp minh chứng:** [01_09_ThuThap_KhuyenNong.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_09_ThuThap_KhuyenNong.txt)

---

### Notebook `01_10_ThuThap_GiaNongSan.ipynb` (Thời gian chạy: 18.116s — PASS)
1. **Công việc thực hiện:** Nạp chuỗi giá nông sản và vật tư đầu vào giai đoạn 2018–2024 (`84` tháng) và minh họa tính toán kịch bản kinh tế 1 ha tham khảo.
2. **Công cụ / kỹ thuật:** `pandas`, PySpark DataFrame, `update_catalog_entries`.
3. **Cơ sở lý thuyết & công thức:** Phân tích chi phí–lợi ích tham khảo ($BCR = \text{Doanh thu} / \text{Chi phí}$), tách biệt khỏi mô hình nông học sinh thái.
4. **Thao tác thực hiện:** Đọc `agricultural_commodity_prices_2018_2024.csv` (84 × 10), ghi `agricultural_prices_staging.parquet`, in cảnh báo nguồn gốc giả định.
5. **Đoạn mã thực tế tiêu biểu:**
```python
print("GIỚI HẠN: mã collector trước đây tạo dữ liệu từ hệ số giả định...")
```
6. **Dữ liệu đầu vào:** `agricultural_commodity_prices_2018_2024.csv` (`84 × 10`, `11,021 bytes`).
7. **Kết quả thực thi:** `agricultural_prices_staging.parquet` (**84 × 10**); xác nhận chuỗi giá mô phỏng biến động 2018–2024 nhưng thiếu chứng từ quan sát thị trường chính thức.
8. **Vấn đề giải quyết:** Ghi nhận trung thực hạn chế nguồn giá/chi phí để `06_02` và `dss_engine.py` chính thức **loại bỏ dự báo lợi nhuận (`profit_forecast_included=False`)** khỏi phạm vi chính.
9. **Đánh giá & nhận xét:** Việc giữ tệp CSV để kiểm chứng kỹ thuật nhưng loại khỏi đầu ra quyết định tài chính thể hiện tính trung thực học thuật cao.
10. **Tệp minh chứng:** [01_10_ThuThap_GiaNongSan.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_10_ThuThap_GiaNongSan.txt)

---

### Notebook `01_11_ThuThap_HaTang_GiaoThong_OSM.ipynb` (Thời gian chạy: 20.970s — PASS)
1. **Công việc thực hiện:** Tính khoảng cách không gian từ 22,160 tâm ô lưới đến các nút giao thông, nguồn nước lớn, trung tâm Pleiku và cảng Quy Nhơn; chuẩn hóa bảng hạ tầng 1 km.
2. **Công cụ / kỹ thuật:** `numpy`, PySpark (`left_anti` join xác thực 100% khớp 22,160 ô).
3. **Cơ sở lý thuyết & công thức:** Khoảng cách Euclid không gian đến tập điểm đại diện hạ tầng (`APPROXIMATE_HAND_ENTERED_NODES`) và tổng hợp `logistics_accessibility_score` (`0–100`).
4. **Thao tác thực hiện:** Đọc `infrastructure_features_1km.csv` (22,160 × 12), kiểm tra trùng lặp = `0`, `left_anti = 0`, thống kê phân bố tiếp cận nước tưới và logistics theo huyện, xuất Parquet.
5. **Đoạn mã thực tế tiêu biểu:**
```python
missing_infra = df_grid.join(df_infra, on="grid_id", how="left_anti").count()
```
6. **Dữ liệu đầu vào:** `infrastructure_features_1km.csv` (`22,160 × 12`, `2,561,563 bytes`).
7. **Kết quả thực thi:** `infrastructure_osm_staging.parquet` (**22,160 × 12**); KC Quốc lộ TB `20.8 km` (`0–68.0 km`), KC nguồn nước TB `32.0 km` (`0–91.9 km`), điểm logistics TB `42.0` (cao nhất Tuy Phước `78.2`, An Nhơn `76.8`).
8. **Vấn đề giải quyết:** Khẳng định trung thực đây là dữ liệu từ danh sách nút tọa độ nhập tay xấp xỉ, **chưa phải dữ liệu mạng đường thực tải từ `.osm.pbf`**, và không đưa làm đặc trưng đầu vào cho các mô hình ML sinh thái.
9. **Đánh giá & nhận xét:** Khớp hoàn hảo 1:1 với 22,160 ô lưới, sẵn sàng cho tham khảo bối cảnh logistics trên Web DSS với cảnh báo nguồn gốc rõ ràng.
10. **Tệp minh chứng:** [01_11_ThuThap_HaTang_GiaoThong_OSM.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/01_11_ThuThap_HaTang_GiaoThong_OSM.txt)

---

## Đối chiếu Kết quả Hiện tại với Báo cáo Trước (`bao_cao_ket_qua_giai_doan_1.md`)

- **Số lượng notebook PASS:** Cả lượt trước và lượt kiểm chứng hiện tại đều đạt **12/12 PASS**, nhưng lần chạy này xác thực lại SHA-256 của 146 tệp nguồn không thay đổi (`unchanged: true`) và lưu toàn bộ log + inventory mới (`190` mục dữ liệu không lỗi).
- **Làm rõ tính xác thực 3 nguồn yếu:** Cờ cảnh báo cho `nso` (`UNVERIFIED_LEGACY_SYNTHETIC`), `prices` (`UNVERIFIED_LEGACY_SYNTHETIC`) và `infrastructure_osm` (`APPROXIMATE_HAND_ENTERED_NODES`), cùng lệch phiên bản `FAO GAEZ v5` so với metadata v4, đã được ghi nhận nhất quán từ Giai đoạn 1 xuyên suốt đến Giai đoạn 6 và API `/api/data-sources`.
- **Thư viện Raster:** Tài liệu cũ đôi khi nhắc tới `rasterio` theo thiết kế lý thuyết; kiểm chứng thực tế khẳng định môi trường hiện tại dùng **Pillow + NumPy** (`rasterio` không cài đặt).
