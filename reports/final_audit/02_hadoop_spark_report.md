# Báo cáo Giai đoạn 2: Lưu trữ Phân tán Hadoop HDFS & Xử lý Dữ liệu Lớn Apache Spark

**Ngày kiểm chứng:** 02/12/2026  
**Môi trường thực thi:** WSL2 Ubuntu HDFS (`hdfs://172.27.81.146:9000/agripulse_notebook_audit_20261201`) + PySpark `4.2.0` (`local[*]`, driver memory `4g`).  
**Trạng thái thực thi Giai đoạn 2:** **4/4 notebooks PASS** (`02_01` đến `02_04`) + Benchmark kiểm chứng tại `06_03` (**PASS**).

---

## 1. Kiến trúc Lưu trữ Hồ Dữ liệu 4 Tầng (4-Tier Data Lakehouse Architecture)

Hệ thống AgriPulse Gia Lai tổ chức dữ liệu phân tán trên HDFS theo 4 tầng rõ ràng (xác thực qua `hdfs dfs -du -h` sau khi toàn bộ 34 notebooks hoàn tất):

| Tầng dữ liệu | Đường dẫn HDFS (`/agripulse_notebook_audit_20261201/...`) | Vai trò kiến trúc | Dung lượng đo thực tế trên HDFS (`du -h`) | Số tập tin tiêu biểu |
|---|---|---|---|---|
| **1. Raw Layer** | `/raw/` (`nasa_power`, `open_meteo`, `boundaries`, `grid`, `dem`, `soilgrids`, `gaez`, `nso`, `agronomy`, `prices`, `infrastructure`) | Lưu trữ nguyên trạng dữ liệu thu thập ban đầu (CSV, JSON, GPKG, GeoJSON, GeoTIFF) làm nguồn kiểm chứng gốc | **2.8 MB** (CSV/JSON bản ghi chính đẩy lên HDFS từ `02_02`; toàn bộ Raw trên đĩa cục bộ gồm GeoTIFF & GeoJSON là `~91.6 MB`) | Đầy đủ thư mục theo 11 nhóm nguồn |
| **2. Staging Layer** | `/staging/` (`*_staging.parquet`, `suitability_*.parquet`, `ecological_clusters_*.parquet`, `climate_crop_calendar.parquet`, `planting_calendar_ranked.parquet`) | Chuẩn hóa kiểu dữ liệu, định dạng cột Apache Parquet nén Snappy, gán khóa `grid_id` và tính chỉ số trung gian | **17.0 MB** (sau khi cập nhật đầy đủ các bảng ML & DSS; lúc chạy `02_02` trước ML là `11.1 MB`) | 24 dataset Parquet Staging |
| **3. Processed (Gold) Layer** | `/processed/agripulse_feature_matrix_1km.parquet` | Ma trận đặc trưng tích hợp đa nguồn `22,160 × 47` làm đầu vào duy nhất cho MLlib & DSS | **1.5 MB** (`1,557,028 bytes` gồm 18 tệp phân mảnh Snappy Parquet) | 1 bảng Gold (18 tệp cục bộ/HDFS) |
| **4. Serving Layer** | `/serving/` (`recommendations.parquet`, `crop_suitability.parquet`, `ecological_clusters.parquet`, `data_quality.parquet`, `recommendations_web.parquet`, `suitability_summary_by_region.parquet`, JSON/CSV/GeoJSON.gz) | Dữ liệu đầu ra tối ưu cho FastAPI Backend đọc trực tiếp vào RAM (sub-100ms HTTP latency) và phục vụ Web GIS | **5.7 MB** | 18 dataset Serving |

> **Tổng dung lượng sử dụng cụm HDFS (gồm metadata & replication factor 1):** `54,594,198 bytes` (**52.07 MB** trên `1,006.85 GB` dung lượng định cấu hình; `943.89 GB` khả dụng; `0.01%` sử dụng; `0` missing/corrupt/under-replicated blocks; tổng **247 blocks** — số liệu từ [hdfs-current.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/hdfs-current.txt)).

---

## 2. Trạng thái NameNode, DataNode & Hạ tầng HDFS Thực tế

Kiểm tra trực tiếp bằng `jps`, `hdfs dfsadmin -report` và JMX `FSNamesystem` cho thấy:
- **Các tiến trình Java đang chạy trên WSL2 Ubuntu:** `NameNode` (Master Metadata), `DataNode` (1 Worker node cục bộ `127.0.0.1:9866`, Hostname `NhatNguyen.localdomain`), `SecondaryNameNode` (Checkpoint `FsImage`/`EditLog`).
- **Các cổng dịch vụ mở (`OPEN`):** NameNode RPC `172.27.81.146:9000`, NameNode Web UI `127.0.0.1:9870`, SecondaryNameNode Web UI `127.0.0.1:9868`, DataNode Web UI `127.0.0.1:9864`.
- **Trạng thái hệ thống tệp:** `FSState = Operational`, `Safe mode is OFF`, `Live Nodes = 1`, `Dead Nodes = 0`, `Missing Blocks = 0`, `Corrupt Blocks = 0`.
- **Giới hạn mô hình Single-Node:** Cụm chạy ở chế độ pseudo-distributed 1 DataNode (hệ số nhân bản `dfs.replication = 1`), phục vụ kiểm chứng giao thức HDFS + Spark thực tế ở quy mô phòng thí nghiệm/đồ án; **không mô phỏng cụm nhiều máy dự phòng chịu lỗi phần cứng (`replication >= 3`)**.

---

## 3. Chi tiết Thực thi Từng Notebook Giai đoạn 2 (`02_01` – `02_04`)

### Notebook `02_01_KiemTra_Hadoop_HDFS.ipynb` (Thời gian chạy: 44.116s — PASS)
1. **Công việc thực hiện:** Kiểm tra trạng thái hoạt động của các cổng dịch vụ HDFS, truy vấn telemetry JMX từ NameNode (`localhost:9870/jmx`), chạy `hdfs dfsadmin -report`, `hdfs dfs -df -h`, `hdfs dfs -du -h` và tạo bảng kiểm tra trên Spark đọc/ghi xác nhận kết nối HDFS RPC.
2. **Công cụ / kỹ thuật:** `subprocess` gọi CLI Hadoop qua WSL2, `urllib`/`requests` (JMX NameNode), PySpark `4.2.0`.
3. **Cơ sở lý thuyết & công thức:** *Bài 2 (Hệ thống tệp phân tán HDFS, trang 10–34)* — kiến trúc Master/Slave (`NameNode` quản lý namespace & block map; `DataNode` lưu block dữ liệu; `SecondaryNameNode` trộn `FsImage` + `EditLog`).
4. **Thao tác thực hiện:** Kiểm tra 4 socket dịch vụ (`9000, 9870, 9868, 9864`), đọc JSON JMX, chạy `dfsadmin -report`, ghi và đọc lại bảng Parquet kiểm tra tại HDFS.
5. **Đoạn mã thực tế tiêu biểu:**
```python
res = subprocess.run(["wsl", "bash", "-c", "/home/nguyen/bigdata/hadoop/bin/hdfs dfsadmin -report"], capture_output=True, text=True)
```
6. **Dữ liệu đầu vào:** Cụm HDFS đang vận hành và JMX API tại `127.0.0.1:9870`.
7. **Kết quả thực thi:** `Live Nodes: 1`, `Configured Capacity: 1006.85 GB`, `DFS Used: 52.07 MB`, `Num of Blocks: 247`, `Missing blocks: 0`, đọc/ghi Parquet qua giao thức `hdfs://172.27.81.146:9000/...` thành công.
8. **Vấn đề giải quyết:** Phát hiện và vượt qua cấu hình proxy Windows (`http_proxy=127.0.0.1:56992`) khi truy vấn Web UI local bằng `NO_PROXY`, đồng thời định giải địa chỉ IP động của WSL2 trong `src/notebook_runtime.py`.
9. **Đánh giá & nhận xét:** Kết nối Spark <-> HDFS ổn định, xác thực đủ điều kiện cho các pipeline phân tán phía sau.
10. **Tệp minh chứng:** [02_01_KiemTra_Hadoop_HDFS.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/02_01_KiemTra_Hadoop_HDFS.txt)

---

### Notebook `02_02_LuuDuLieuVaoHDFS.ipynb` (Thời gian chạy: 88.650s — PASS)
1. **Công việc thực hiện:** Đồng bộ toàn bộ dữ liệu Raw và Staging từ hệ thống tệp cục bộ lên HDFS, liệt kê cấu trúc thư mục phân cấp và kiểm kê số tệp/dung lượng từng bảng trên HDFS.
2. **Công cụ / kỹ thuật:** CLI `hdfs dfs -mkdir`, `hdfs dfs -put`, `hdfs dfs -ls -R`, `hdfs dfs -du -h`, PySpark `read.parquet`.
3. **Cơ sở lý thuyết & công thức:** *Bài 2 (Thao tác HDFS & tổ chức lưu trữ Parquet, trang 22–34)* — định dạng cột Snappy Parquet giảm I/O quét cột (Column Pruning) và hỗ trợ đẩy vị từ (Predicate Pushdown).
4. **Thao tác thực hiện:** Quét toàn bộ nhánh `HDFS_ROOT`, đếm tổng số thư mục và tập tin (`46` thư mục, `161` tệp ở thời điểm chạy `02_02`), đo `du -h` từng bảng Staging (ví dụ `open_meteo_historical_staging.parquet`: `491,232` dòng; `grid_1km_staging.parquet`: `22,160` dòng; `grid_climate_assignment_staging.parquet`: `22,160` dòng).
5. **Đoạn mã thực tế tiêu biểu:**
```python
cmd_ls = ["wsl", "bash", "-c", f"/home/nguyen/bigdata/hadoop/bin/hdfs dfs -ls -R {HDFS_PATH}"]
res_ls = subprocess.run(cmd_ls, capture_output=True, text=True, check=True)
```
6. **Dữ liệu đầu vào:** Toàn bộ tệp CSV/JSON trong `data/raw/` và các bảng Parquet trong `data/staging/` (bao gồm `grid_climate_assignment_staging.parquet` được tạo sẵn trong giai đoạn chuẩn bị ánh xạ khí hậu).
7. **Kết quả thực thi:** Đồng bộ thành công 100% các lớp dữ liệu lên HDFS; sau khi toàn bộ 34 notebook kết thúc, HDFS quản lý `2.8 MB` Raw, `17.0 MB` Staging, `1.5 MB` Processed và `5.7 MB` Serving.
8. **Vấn đề giải quyết:** Đảm bảo mọi notebook Giai đoạn 3–6 đọc ghi trực tiếp trên cùng không gian tên HDFS cô lập `/agripulse_notebook_audit_20261201`, không ghi đè dữ liệu production cũ.
9. **Đánh giá & nhận xét:** Đầy đủ minh chứng lưu trữ; dữ liệu định dạng cột Parquet hoạt động hiệu quả hơn hẳn CSV thô về tốc độ đọc lọc.
10. **Tệp minh chứng:** [02_02_LuuDuLieuVaoHDFS.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/02_02_LuuDuLieuVaoHDFS.txt), [hdfs-current.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/hdfs-current.txt)

---

### Notebook `02_03_DocDuLieu_Spark_RDD.ipynb` (Thời gian chạy: 52.691s — PASS)
1. **Công việc thực hiện:** Đọc dữ liệu thô từ HDFS bằng giao diện cấp thấp `SparkContext.textFile(...)` (RDD), thực hiện bài toán tổng hợp khí hậu 13 trạm (2015–2024) và bài toán đếm từ (`Word Count`) trên tài liệu lịch thời vụ khuyến nông, đồng thời kiểm tra đồ thị phả hệ (`toDebugString()`).
2. **Công cụ / kỹ thuật:** PySpark `SparkContext`, Resilient Distributed Datasets (RDD), Pair RDD `(key, value)`.
3. **Cơ sở lý thuyết & công thức:** *Bài 4 (Cơ bản về Apache Spark, trang 35–104)* — cơ chế **Lazy Evaluation** (biến đổi hẹp `map`, `filter`, `flatMap` vs biến đổi rộng gây Shuffle `reduceByKey`, `sortByKey`), kích hoạt bằng Action (`count`, `first`, `collect`), và **Lineage Graph (DAG)** phục hồi lỗi.
4. **Thao tác thực hiện:**
   - **Transformations đã dùng:** `.filter(...)` (lọc header & năm `2015–2024`, còn `1,716` dòng trên `2 partitions`), `.map(...)` (tách CSV thành Pair RDD `(cell_id, (precip_month, T2M, 1))`), `.reduceByKey(...)` (cộng dồn tại từng phân vùng trước khi shuffle — tối ưu hơn `groupByKey`), `.sortByKey(ascending=False)` (xếp hạng lượng mưa TB năm 13 trạm: cao nhất `14.7500_109.0620` = `3,805.0 mm/năm`), `.flatMap(...)` (tách từ cho Word Count `crop_calendar.csv`: top từ `"gia"=12, "bình"=12, "định"=12, "lai"=12, "tưới"=7`).
   - **Actions đã dùng:** `.count()` (`3,277` dòng), `.first()`, `.collect()`, `.getNumPartitions()` (`2`), `.toDebugString()`.
5. **Đoạn mã thực tế tiêu biểu:**
```python
rdd_raw = sc.textFile(f"{HDFS_ROOT}/raw/nasa_power/Climate_Data_NASA_POWER_Reconstructed.csv")
rdd2 = rdd_filtered.map(lambda line: ...).reduceByKey(lambda a, b: (a[0]+b[0], a[1]+b[1], a[2]+b[2]))
print(rdd_sorted.toDebugString().decode("utf-8"))
```
6. **Dữ liệu đầu vào:** `Climate_Data_NASA_POWER_Reconstructed.csv` (3,277 dòng kể cả header) và `crop_calendar.csv` trên HDFS.
7. **Kết quả thực thi:** Trích xuất thành công Lineage Graph đầy đủ (`HadoopRDD[0] -> MapPartitionsRDD[1] -> PythonRDD[6] -> PairwiseRDD[7] (reduceByKey) -> ShuffledRDD[8] -> ... -> PythonRDD[31]`).
8. **Vấn đề giải quyết:** Trực quan hóa đường đi dữ liệu và các điểm **Shuffle boundary** (`ShuffledRDD` tại `reduceByKey` và `sortByKey`) gây chi phí mạng/tuần tự hóa JVM–Python.
9. **Đánh giá & nhận xét:** Về mặt kỹ thuật, `reduceByKey` tốt hơn `groupByKey`, nhưng Python RDD vẫn chịu chi phí tuần tự hóa (Py4J / Pickle Serialization) lớn giữa JVM và Python Worker.
10. **Tệp minh chứng:** [02_03_DocDuLieu_Spark_RDD.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/02_03_DocDuLieu_Spark_RDD.txt)

---

### Notebook `02_04_DocDuLieu_Spark_DataFrame.ipynb` (Thời gian chạy: 56.649s — PASS)
1. **Công việc thực hiện:** Đọc trực tiếp các bảng Parquet từ HDFS Staging (`grid`, `terrain`, `soil`, `gaez`), xử lý bằng **DataFrame DSL** và **SparkSQL** (`createOrReplaceTempView`), phân tích kế hoạch thực thi vật lý (`explain(True)`), và đối chiếu tốc độ thực thi giữa DataFrame (Catalyst + Tungsten) với RDD trên cùng tác vụ trên HDFS.
2. **Công cụ / kỹ thuật:** PySpark `SparkSession`, Catalyst Optimizer, Project Tungsten (`BroadcastHashJoin`, `FileScan parquet` với `PushedFilters`), SparkSQL.
3. **Cơ sở lý thuyết & công thức:** *Bài 5 (SparkSQL, trang 3–76)* — kiến trúc tối ưu hóa câu truy vấn qua Catalyst (Logical Plan -> Analyzed -> Optimized Logical Plan với Projection/Predicate Pushdown -> Physical Plan chọn **BroadcastHashJoin** thay vì Shuffle Join khi bảng nhỏ đủ ngưỡng).
4. **Thao tác thực hiện:** Đăng ký Temporary Views, join 3 bảng `gaez + terrain + soil` trên `grid_id`, nhóm theo `mze_fao_class_rainfed`, in `explain(True)` xác nhận 2 nút `BroadcastHashJoin`, và đo benchmark đối chiếu RDD vs DataFrame.
5. **Đoạn mã thực tế tiêu biểu:**
```python
df_joined.explain(True)
# Physical Plan sử dụng: BroadcastHashJoin + BroadcastExchange HashedRelationBroadcastMode + PushedFilters: [IsNotNull(grid_id)]
```
6. **Dữ liệu đầu vào:** `gaez_1km_staging.parquet`, `terrain_dem_1km_staging.parquet`, `soilgrids_1km_staging.parquet` (22,160 ô lưới/bảng) trên HDFS.
7. **Kết quả thực thi:**
   - Trong `02_04`: DataFrame (Catalyst + Tungsten) = `677.4 ms` vs RDD (JVM–Python Serialization) = `15,121.8 ms` (**tăng tốc `22.32x`** trên 22,160 bản ghi).
8. **Vấn đề giải quyết:** Chứng minh trực tiếp lý do kiến trúc chính của AgriPulse Gia Lai phải chọn **DataFrame + SparkSQL + Parquet** thay vì viết pipeline ETL bằng RDD thuần.
9. **Đánh giá & nhận xét:** Kết hợp Benchmark 5 lần lặp chuẩn hơn ở `06_03` dưới đây giúp loại bỏ nhiễu chạy đơn lẻ (warm-up JIT).
10. **Tệp minh chứng:** [02_04_DocDuLieu_Spark_DataFrame.txt](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/02_04_DocDuLieu_Spark_DataFrame.txt)

---

## 4. So sánh Hiệu năng Chuẩn (5 Lần Chạy): RDD vs DataFrame DSL vs SparkSQL (`06_03`)

Tại [06_03_Benchmark_Hadoop_Spark.ipynb](file:///D:/BigData/AgriPulse_GiaLai/reports/final_audit/evidence/06_03_Benchmark_Hadoop_Spark.txt), ba engine được kiểm thử trên **cùng tập dữ liệu cache `531,840` kịch bản (22,160 ô × 2 cây × 12 tháng)**, **cùng điều kiện lọc (`suitability_score >= 65.0`)**, **cùng phép gom nhóm `(district_name, crop_id)` đếm & tính trung bình điểm**, **5 lần lặp độc lập** (`local[*]`, `4g`, `shuffle.partitions=8`):

| Động cơ / Nguồn lưu trữ | Trung vị (Median, s) | Trung bình (Mean, s) | Min (s) | Max (s) | Độ lệch chuẩn (Std, s) | So sánh & Giải thích kỹ thuật |
|---|---:|---:|---:|---:|---:|---|
| **Spark RDD** (`rdd.filter().map().reduceByKey().collect()`) | **28.9775** | 29.1342 | 28.7811 | 29.5823 | 0.3930 | Chậm nhất do mỗi bản ghi phải qua Pickle/JVM–Python Worker Serialization và không dùng được Tungsten/vectorization. |
| **Spark DataFrame DSL** (`.filter().groupBy().agg()`) | **0.2520** | 0.2625 | 0.2187 | 0.3299 | 0.0409 | **Nhanh hơn RDD `114.99x`** nhờ chạy hoàn toàn trong JVM qua Catalyst Optimizer & Tungsten off-heap binary memory. |
| **Spark SQL** (`SELECT ... WHERE ... GROUP BY`) | **0.2502** | 0.2592 | 0.2153 | 0.3584 | 0.0578 | **Nhanh hơn RDD `115.82x`**, tương đương DataFrame DSL vì biên dịch về cùng cây kế hoạch vật lý Catalyst. |
| **HDFS Parquet Read + Agg** | **0.3053** | — | 0.2645 | 10.9445 | — | Lần 1 khởi tạo kết nối RPC/JIT mất `10.9445s`; từ lần 2–5 ổn định `0.2645–0.3155s`. |
| **Local Parquet Read + Agg** | **0.2044** | — | 0.1902 | 0.2938 | — | Nhanh hơn HDFS warm-read khoảng `0.10s` trên 1 node do không qua giao thức mạng RPC tới WSL2. |

![Biểu đồ so sánh hiệu năng Spark RDD, DataFrame DSL, SparkSQL và HDFS/Local I/O](figures/06_03_spark_benchmark_comparison.png)

### So sánh với Báo cáo Trước (`02_hadoop_spark_report.md` & `06_evaluation_report.md`)
- Báo cáo trước ghi nhận Benchmark cũ là `4.7577s` (RDD) / `0.2183s` (DataFrame DSL) / `0.1739s` (SparkSQL) (~22–27x).
- Ở lượt chạy kiểm chứng toàn phần này trên PySpark `4.2.0` (`531,840` kịch bản với schema mới), **RDD tăng lên `28.9775s`** (chịu gánh nặng tuần tự hóa dữ liệu 531k dòng Python worker không tái sử dụng `worker.reuse=false`), trong khi **DataFrame DSL (`0.2520s`) và SparkSQL (`0.2502s`)** giữ tốc độ dưới `0.26s` (**vượt trội ~115 lần**). Kết quả thực tế khẳng định tuyệt đối giá trị của việc thiết kế pipeline dựa trên Parquet + SparkSQL/DataFrame.
