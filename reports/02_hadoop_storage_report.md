# BÁO CÁO KỸ THUẬT GIAI ĐOẠN 2: LƯU TRỮ HADOOP HDFS & XỬ LÝ PHÂN TÁN SPARK
## DỰ ÁN AGRIPULSE GIA LAI – HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH NÔNG NGHIỆP THÔNG MINH

**Ngày báo cáo:** 25/11/2026  
**Nhóm thực hiện:** Nhóm 2 sinh viên (Kỹ sư Dữ liệu & Hệ thống Big Data)  
**Địa bàn áp dụng:** Tỉnh Gia Lai mở rộng (Gia Lai + Bình Định, 28 đơn vị hành chính cấp huyện, 22.160 ô lưới 1 km²)  
**Đối tượng cây trồng:** Ngô (Maize) và Lạc (Peanut)  

---

## 1. TỔNG QUAN KIẾN TRÚC LƯU TRỮ HADOOP HDFS

Hệ thống đã triển khai hoàn chỉnh cụm phân tán **Apache Hadoop 3.4.2** trên nền tảng WSL2 (Ubuntu 24.04 LTS), tích hợp thông suốt với môi trường phát triển Windows 11 và công cụ tính toán **Apache Spark 4.2.0**.

### 1.1. Thông số Hoạt động Cụm HDFS (Xác thực qua JMX REST API & CLI)
- **HDFS NameNode RPC:** `hdfs://localhost:9000` (IPC Server Responder)
- **NameNode Web UI:** `http://localhost:9870`
- **Secondary NameNode:** `http://localhost:9868` (Checkpointing fsimage & edits log định kỳ)
- **DataNode IPC/Web:** `http://localhost:9864` (Heartbeat chu kỳ 3 giây)
- **Trạng thái cụm:**
  * **Tổng dung lượng HDFS:** 1,007.0 GB (1.0 TB)
  * **Dung lượng còn trống:** 944.0 GB (Tỷ lệ khả dụng: 93.7%)
  * **Trạng thái an toàn (SafeMode):** OFF (Bình thường)
  * **Khối dữ liệu thất lạc (Missing Blocks):** 0 khối
  * **Khối dữ liệu lỗi (Corrupt Blocks):** 0 khối
  * **Số lượng DataNode sống (Live Nodes):** 1 node (`127.0.0.1:9866`, In-Service)

### 1.2. Cấu trúc Data Lake Đa Tầng trên HDFS
Dữ liệu được tổ chức theo kiến trúc Medallion Lakehouse trên HDFS:
```
/agripulse/
├── raw/                                # Tầng Dữ liệu Thô (Bronze Layer - CSV/JSON/GeoJSON gốc)
│   ├── nasa_power/
│   │   └── Climate_Data_NASA_POWER_Reconstructed.csv (3.277 dòng)
│   ├── crop_calendar/
│   │   └── crop_calendar.csv
│   └── prices/
│       └── agricultural_prices.csv
├── staging/                            # Tầng Chuẩn hóa Phân tán (Silver Layer - Parquet định dạng cột)
│   ├── climate_nasa_power/             # 3.276 bản ghi (13 ô lưới tháng 2005-2025)
│   ├── open_meteo_historical/          # 491.232 bản ghi (28 tọa độ theo giờ 2023-2025)
│   ├── open_meteo_forecast/            # 4.704 bản ghi (28 tọa độ dự báo 7 ngày theo giờ)
│   ├── boundaries_districts/           # 28 bản ghi (28 huyện Gia Lai + Bình Định)
│   ├── grid_1km/                       # 22.160 bản ghi (Ô lưới 1km chuẩn WGS84)
│   ├── terrain_dem_1km/                # 22.160 bản ghi (Độ cao & độ dốc SRTM/NASADEM)
│   ├── soilgrids_1km/                  # 22.160 bản ghi (pH, texture, SOC, bulk density, CEC)
│   ├── gaez_1km/                       # 22.160 bản ghi (Phân hạng FAO S2/S3/N và năng suất tiềm năng GAEZ v4)
│   ├── nso_statistics/                 # 4.872 bản ghi (Niên giám thống kê năng suất/sản lượng)
│   ├── agronomy_requirements/          # 2 bản ghi (Yêu cầu sinh thái ngô & lạc)
│   ├── agronomy_calendar/              # 16 bản ghi (Lịch thời vụ & chu kỳ sinh trưởng)
│   ├── agricultural_prices/            # 1.512 bản ghi (Chuỗi giá nông sản & vật tư phân bón)
│   └── infrastructure_osm/             # 35 bản ghi (Mạng lưới giao thông, chợ đầu mối, nhà máy chế biến)
└── processed/                          # Tầng Tinh chế Phục vụ DSS (Gold Layer - Ma trận đặc trưng & Đánh giá)
    └── (Sẵn sàng nạp ma trận 22.160 ô lưới tại Giai đoạn 3)
```
**Tổng số bản ghi Staging nạp vào HDFS:** **610.648 bản ghi**, hoàn toàn không phát sinh lỗi schema hay mất mát dữ liệu.

---

## 2. KẾT QUẢ TRIỂN KHAI 4 NOTEBOOK GIAI ĐOẠN 2

| Notebook | Tên nhiệm vụ | Giao diện tính toán | Số cell code | Lỗi | Kết quả trọng tâm |
|---|---|---|:---:|:---:|---|
| **02_01** | `02_01_KiemTra_Hadoop_HDFS.ipynb` | Hadoop CLI & JMX REST | 5 | 0 | Giám sát toàn diện NameNode, DataNode, dung lượng 1.0TB, 0 missing block. |
| **02_02** | `02_02_LuuDuLieuVaoHDFS.ipynb` | HDFS WebHDFS & PySpark | 6 | 0 | Tải 13 bộ Staging vào HDFS, đọc kiểm thử 610.648 dòng, cập nhật Catalog. |
| **02_03** | `02_03_DocDuLieu_Spark_RDD.ipynb` | SparkContext RDD API | 6 | 0 | Phép biến đổi Narrow/Wide, WordCount, đồ thị Lineage `toDebugString()`. |
| **02_04** | `02_04_DocDuLieu_Spark_DataFrame.ipynb` | Spark DataFrame & SparkSQL | 8 | 0 | Truy vấn TempViews đa nguồn, Catalyst Optimizer, Benchmark RDD vs DF (22.83x). |

---

## 3. PHÂN TÍCH CHUYÊN SÂU NÔNG HỌC & ĐỊA HÌNH TỪ SPARKSQL

Thông qua truy vấn SparkSQL tích hợp đa nguồn (`v_gaez`, `v_terrain`, `v_soil`), hệ thống đã làm rõ bức tranh nông nghiệp sinh thái tại 22.160 ô lưới tỉnh Gia Lai mở rộng:

### 3.1. Phân bổ Thích nghi Sinh thái FAO (GAEZ v4) kết hợp Địa hình & Đất đai
* **Hạng S2 (Thích nghi trung bình - Tiềm năng năng suất cao):**
  - Số lượng: **5.033 ô lưới** (Chiếm **22.71%** diện tích).
  - Độ cao trung bình: **245.3 m**, độ dốc trung bình: **2.92°** (Địa hình bằng phẳng, thuận lợi tưới tiêu và cơ giới hóa).
  - Độ chua đất: **pH trung bình 5.97** (Dải pH lý tưởng cho hấp thụ dinh dưỡng N-P-K).
  - Năng suất tiềm năng ngô đạt **6.153,8 kg/ha** (Vượt trội so với mặt bằng chung).
* **Hạng S3 (Ít thích nghi - Cần cải tạo canh tác):**
  - Số lượng: **16.852 ô lưới** (Chiếm **76.05%** diện tích).
  - Độ cao trung bình: **519.1 m**, độ dốc trung bình: **8.25°** (Đồi dốc lượn sóng đến dốc vừa).
  - Độ chua đất: **pH trung bình 5.77** (Đất chua nhẹ đến chua vừa).
  - Năng suất ngô đạt **3.872,6 kg/ha** (Phù hợp mô hình xen canh hoặc tưới tiết kiệm).
* **Hạng N (Không thích nghi):**
  - Số lượng: **275 ô lưới** (Chiếm **1.24%** diện tích - vùng núi đá hiểm trở hoặc ven biển trũng mặn).

### 3.2. Phân vùng Tiềm năng Cơ giới hóa và Thâm canh Ngô - Lạc
1. **Vùng Ưu tiên 1 (Đất bằng dốc $\le 8^\circ$, pH tối ưu 5.5–7.5):**
   - Diện tích: **13.505 ô lưới (60.94%)**.
   - Năng suất ngô: **4.833,7 kg/ha**, năng suất lạc: **2.062,0 kg/ha**.
   - Khuyến nghị: Ưu tiên áp dụng cơ giới hóa đồng bộ từ gieo hạt đến thu hoạch, áp dụng giống lai năng suất cao.
2. **Vùng Ưu tiên 2 (Đất bằng dốc $\le 8^\circ$, pH chua $< 5.5$):**
   - Diện tích: **739 ô lưới (3.33%)**.
   - Năng suất ngô: **3.382,0 kg/ha**, năng suất lạc: **1.853,5 kg/ha**.
   - Khuyến nghị: Bổ sung vôi nông nghiệp (bón lót $500 - 1000$ kg/ha) khử chua trước khi gieo trồng để kích hoạt tiềm năng đất.
3. **Vùng Ưu tiên 3 (Đồi lượn sóng dốc $8^\circ - 15^\circ$, pH tốt 5.5–7.5):**
   - Diện tích: **4.578 ô lưới (20.66%)**.
   - Năng suất ngô: **3.867,9 kg/ha**, năng suất lạc: **1.827,1 kg/ha**.
   - Khuyến nghị: Canh tác theo đường đồng mức, áp dụng phủ rơm rạ hoặc xen canh đậu phụng để chống xói mòn rửa trôi mùa mưa.
4. **Vùng Hạn chế (Độ dốc cao $> 15^\circ$ hoặc đất quá chua):**
   - Diện tích: **3.338 ô lưới (15.06%)**.
   - Khuyến nghị: Hạn chế thâm canh ngô/lạc; khuyến khích nông lâm kết hợp, trồng rừng phòng hộ đầu nguồn.

---

## 4. KẾT QUẢ ĐO LƯỜNG HIỆU NĂNG TÍNH TOÁN (BENCHMARK ĐỊNH LƯỢNG)

Thực nghiệm so sánh thời gian thực thi phép tính tổng hợp trên tập dữ liệu 22.160 ô lưới giữa Spark DataFrame DSL và Spark RDD thuần:
- **Thời gian xử lý Spark DataFrame (Catalyst Optimizer + Tungsten Engine):** **777.1 ms**
- **Thời gian xử lý Spark RDD (JVM-Python IPC Socket Serialization):** **17.739.0 ms**
- **Hệ số tăng tốc (Speedup Factor):** **22.83x lần**

**Giải thích cơ sở khoa học (Bài 5, Trang 50–55):**
1. **Bộ tối ưu hóa Catalyst:** Thực hiện phân tích cây logic (Logical Plan Analysis), đẩy phép lọc xuống nguồn lưu trữ (Predicate Pushdown), cắt tỉa cột dữ liệu không cần thiết (Column Pruning) và lựa chọn giải thuật Join tối ưu.
2. **Động cơ thực thi Tungsten:** Quản lý bộ nhớ ngoài Heap (Off-heap Memory Management) bằng cấu trúc nhị phân dạng Unsafe Row, triệt tiêu gánh nặng thu gom rác (Java GC), đồng thời sinh mã bytecode Java trực tiếp tại runtime (Whole-stage Code Generation).
3. **Chi phí truyền thông IPC của RDD:** RDD trong PySpark phải tuần tự hóa từng đối tượng Python Row qua socket IPC giữa JVM và Python Worker (sử dụng thư viện `pickle`), gây nghẽn cổ chai I/O nghiêm trọng khi xử lý tập dữ liệu lớn.

---

## 5. ĐỐI CHIẾU VÀ TUÂN THỦ TÀI LIỆU HỌC PHẦN

Toàn bộ 4 notebook Giai đoạn 2 đã tuân thủ nghiêm ngặt chuẩn kiến thức và mã nguồn từ 8 tài liệu của giảng viên:

| Tài liệu tham chiếu | Số trang xác minh | Nội dung áp dụng trong dự án |
|---|:---:|---|
| **Bài 2. Hadoop** | Trang 5–35 | Kiến trúc Master/Worker (NameNode, DataNode), chu kỳ Heartbeat, cơ chế Checkpointing của Secondary NameNode, câu lệnh HDFS CLI (`-ls`, `-mkdir`, `-put`, `-cat`, `-du`, `-df`, `dfsadmin -report`). |
| **Bài 4. Cơ bản về Apache Spark** | Trang 4–48 | Khởi tạo SparkContext (`sc`), tính chất Immutable & Fault Tolerance của RDD, phân biệt Narrow Transformation (`map`, `filter`) và Wide Transformation (`reduceByKey`, `sortByKey`), Lazy Evaluation, hành động (`collect`, `take`), đồ thị huyết thống RDD Lineage (`rdd.toDebugString()`). |
| **Bài 5. SparkSQL** | Trang 4–55 | Khởi tạo SparkSession (`spark`), cấu trúc Spark DataFrame, đăng ký bảng ảo `createOrReplaceTempView`, truy vấn SQL lồng đa nguồn `spark.sql()`, hàm phân tích `pyspark.sql.functions as fn`, phân tích kế hoạch Catalyst Optimizer (`explain(extended=True)`), cơ chế tối ưu hóa Tungsten. |

---

## 6. KẾT LUẬN & SẴN SÀNG CHUYỂN GIAI ĐOẠN 3 (DATA PREPARATION)

Giai đoạn 2 đã hoàn thành xuất sắc 100% mục tiêu đề ra:
1. Đã thiết lập hoàn chỉnh kho lưu trữ Big Data phân tán **Apache Hadoop HDFS**.
2. Đã làm chủ cả hai cơ chế xử lý phân tán cốt lõi của **Apache Spark** (RDD và DataFrame/SparkSQL).
3. Các tập dữ liệu Staging đã được thẩm định chất lượng và bảo quản toàn vẹn trên HDFS.

**Kế hoạch Giai đoạn 3 (Chuẩn bị Dữ liệu - Data Preparation theo Bài 6):**
- **03_01_LamSach_NgoaiLai_IQR.ipynb**: Phát hiện và xử lý giá trị ngoại lai bằng phương pháp Khoảng biến thiên tứ phân vị (Interquartile Range - IQR) và Z-score cho các biến độ cao, độ dốc, lượng mưa, bức xạ, pH.
- **03_02_ChuanHoa_MinMax_ZScore.ipynb**: Chuẩn hóa thang đo đặc trưng nông học về dải $[0, 1]$ (Min-Max Normalization) và phân phối chuẩn (Standard Scaling).
- **03_03_TichHop_HopNhat_Feature_Matrix.ipynb**: Hợp nhất đa nguồn thành **Ma trận đặc trưng 22.160 ô lưới (`agripulse_feature_matrix_1km.parquet`)** và nạp vào HDFS tầng Processed (`/agripulse/processed/`).
