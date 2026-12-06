# Báo cáo rà soát và thực thi toàn bộ Jupyter Notebook

Cập nhật: 2026-12-02T11:24:36.825870+07:00

Tổng notebook: 34. Đã chạy xong: 34. Thành công: 34. Còn lỗi: 0. Chưa chạy/chưa xong: 0.

**Trạng thái:** Đã chạy đủ, cần xem các giới hạn kiểm chứng bên dưới.

## Môi trường và bảo vệ dữ liệu

Interpreter: `C:\Users\DELL\AppData\Local\Programs\Python\Python313\python.exe`; Python `3.13.15`. Mỗi notebook có kernel riêng, restart trước Run All. Không bỏ qua cell lỗi.
Dữ liệu thực được sao chép vào `D:\BigData\AgriPulse_GiaLai\.runtime\notebook_audit_workspace`; HDFS riêng: `/agripulse_notebook_audit_20261201`. Cấu hình root được truyền qua biến môi trường, không thay thuật toán hay giả lập backend. Không ghi vào raw/reference gốc.
Các output downstream có thể dùng baseline đã tồn tại nếu notebook upstream thất bại; không được coi đó là bằng chứng pipeline tái tạo hoàn chỉnh. Trạng thái PASS chỉ nói notebook đó Run All không lỗi.
Hash raw/reference: PASS: raw/reference không thay đổi.

## Bảng thực thi

| Notebook | Cell (code/tổng) | Trạng thái | Cell lỗi | Lỗi / sửa lỗi | Giây | Output thực thi |
|---|---:|---|---:|---|---:|---|
| 01_00_KiemKeDuLieu | 8/12 | PASS | None | — | 25.2 | [notebook](notebook_audit/01_00_KiemKeDuLieu.ipynb) |
| 01_01_ThuThap_NASA_POWER | 7/11 | PASS | None | — | 109.5 | [notebook](notebook_audit/01_01_ThuThap_NASA_POWER.ipynb) |
| 01_02_ThuThap_OpenMeteo | 7/10 | PASS | None | — | 85.5 | [notebook](notebook_audit/01_02_ThuThap_OpenMeteo.ipynb) |
| 01_03_ThuThap_RanhGioi_GIS | 7/10 | PASS | None | — | 70.9 | [notebook](notebook_audit/01_03_ThuThap_RanhGioi_GIS.ipynb) |
| 01_04_TaoLuoi_KhongGian_1km | 7/10 | PASS | None | — | 70.7 | [notebook](notebook_audit/01_04_TaoLuoi_KhongGian_1km.ipynb) |
| 01_05_ThuThap_DEM | 7/14 | PASS | None | — | 148.4 | [notebook](notebook_audit/01_05_ThuThap_DEM.ipynb) |
| 01_06_ThuThap_SoilGrids | 10/15 | PASS | None | — | 120.4 | [notebook](notebook_audit/01_06_ThuThap_SoilGrids.ipynb) |
| 01_07_ThuThap_FAO_GAEZ | 11/15 | PASS | None | — | 52.4 | [notebook](notebook_audit/01_07_ThuThap_FAO_GAEZ.ipynb) |
| 01_08_ThuThap_NSO | 8/13 | PASS | None | — | 20.7 | [notebook](notebook_audit/01_08_ThuThap_NSO.ipynb) |
| 01_09_ThuThap_KhuyenNong | 7/11 | PASS | None | — | 16.1 | [notebook](notebook_audit/01_09_ThuThap_KhuyenNong.ipynb) |
| 01_10_ThuThap_GiaNongSan | 7/12 | PASS | None | — | 18.1 | [notebook](notebook_audit/01_10_ThuThap_GiaNongSan.ipynb) |
| 01_11_ThuThap_HaTang_GiaoThong_OSM | 8/13 | PASS | None | — | 21.0 | [notebook](notebook_audit/01_11_ThuThap_HaTang_GiaoThong_OSM.ipynb) |
| 02_01_KiemTra_Hadoop_HDFS | 5/12 | PASS | None | — | 44.1 | [notebook](notebook_audit/02_01_KiemTra_Hadoop_HDFS.ipynb) |
| 02_02_LuuDuLieuVaoHDFS | 6/13 | PASS | None | — | 88.7 | [notebook](notebook_audit/02_02_LuuDuLieuVaoHDFS.ipynb) |
| 02_03_DocDuLieu_Spark_RDD | 6/14 | PASS | None | — | 52.7 | [notebook](notebook_audit/02_03_DocDuLieu_Spark_RDD.ipynb) |
| 02_04_DocDuLieu_Spark_DataFrame | 8/18 | PASS | None | — | 56.6 | [notebook](notebook_audit/02_04_DocDuLieu_Spark_DataFrame.ipynb) |
| 03_01_LamSach_NgoaiLai_IQR | 7/15 | PASS | None | — | 65.0 | [notebook](notebook_audit/03_01_LamSach_NgoaiLai_IQR.ipynb) |
| 03_02_KhamPha_TuongQuan_PhanPhoi | 6/14 | PASS | None | — | 128.8 | [notebook](notebook_audit/03_02_KhamPha_TuongQuan_PhanPhoi.ipynb) |
| 03_03_ChuanHoa_MinMax_ZScore | 6/14 | PASS | None | — | 36.5 | [notebook](notebook_audit/03_03_ChuanHoa_MinMax_ZScore.ipynb) |
| 03_04_TichHop_MaTran_DacTrung_1km | 6/15 | PASS | None | — | 40.4 | [notebook](notebook_audit/03_04_TichHop_MaTran_DacTrung_1km.ipynb) |
| 04_01_PhanCum_KMeans | 6/14 | PASS | None | — | 78.2 | [notebook](notebook_audit/04_01_PhanCum_KMeans.ipynb) |
| 04_02_DanhGia_PhanCum | 6/14 | PASS | None | — | 40.7 | [notebook](notebook_audit/04_02_DanhGia_PhanCum.ipynb) |
| 04_03_PhanTich_KhiHau_ThoiVu | 6/14 | PASS | None | — | 63.6 | [notebook](notebook_audit/04_03_PhanTich_KhiHau_ThoiVu.ipynb) |
| 04_04_HoiQuy_NangSuat | 6/15 | PASS | None | — | 68.6 | [notebook](notebook_audit/04_04_HoiQuy_NangSuat.ipynb) |
| 05_01_XayDungQuyTac_NongHoc | 5/12 | PASS | None | — | 39.4 | [notebook](notebook_audit/05_01_XayDungQuyTac_NongHoc.ipynb) |
| 05_02_DanhGiaMucPhuHop_Ngo | 5/12 | PASS | None | — | 30.6 | [notebook](notebook_audit/05_02_DanhGiaMucPhuHop_Ngo.ipynb) |
| 05_03_DanhGiaMucPhuHop_Lac | 5/12 | PASS | None | — | 30.4 | [notebook](notebook_audit/05_03_DanhGiaMucPhuHop_Lac.ipynb) |
| 05_04_XepHang_ThoiVu | 5/12 | PASS | None | — | 37.3 | [notebook](notebook_audit/05_04_XepHang_ThoiVu.ipynb) |
| 05_05_TongHop_KhuyenNghi | 5/12 | PASS | None | — | 44.1 | [notebook](notebook_audit/05_05_TongHop_KhuyenNghi.ipynb) |
| 06_01_DanhGiaChatLuongDuLieu | 5/8 | PASS | None | — | 29.6 | [notebook](notebook_audit/06_01_DanhGiaChatLuongDuLieu.ipynb) |
| 06_02_DanhGiaKetQuaKhuyenNghi | 4/8 | PASS | None | — | 157.8 | [notebook](notebook_audit/06_02_DanhGiaKetQuaKhuyenNghi.ipynb) |
| 06_03_Benchmark_Hadoop_Spark | 4/7 | PASS | None | — | 231.2 | [notebook](notebook_audit/06_03_Benchmark_Hadoop_Spark.ipynb) |
| 06_04_KiemThu_DSS | 2/5 | PASS | None | — | 1.6 | [notebook](notebook_audit/06_04_KiemThu_DSS.ipynb) |
| 06_05_XuatDuLieu_Website | 4/7 | PASS | None | — | 54.4 | [notebook](notebook_audit/06_05_XuatDuLieu_Website.ipynb) |

## Các sửa đổi và giới hạn cần đọc

- Root dữ liệu/HDFS được cấu hình rõ ràng; interpreter worker trùng kernel. Mã kiểm thử, trạng thái và log nằm trong `reports/notebook_audit/`.
- Đọc cache NASA/Open-Meteo, không gọi lại API để tạo kết quả HTTP giả. Đầu vào thiếu sẽ báo lỗi.
- Không sinh lại chuỗi NSO/giá từ hệ số. Tệp legacy được giữ nguyên, chưa xác minh là quan sát chính thức. Hạ tầng OSM hiện dùng tọa độ xấp xỉ nhập tay, chưa phải mạng đường tải trực tiếp.
- Sửa rò rỉ scaler: chia Train/Test trước, chỉ fit trên Train; giữ seed, đặc trưng, thuật toán và siêu tham số. Đánh giá không gian vẫn giữ holdout huyện riêng.
- Bảng HEALTHY HDFS phải lấy probe/JMX thật; lỗi đồng bộ phải raise, không chỉ in cảnh báo rồi xác nhận thành công.
- Bài 4: SparkContext/RDD, lazy transformations/actions; Bài 5: schema, DataFrame/SparkSQL, join và explain; Bài 6: missing/IQR/chuẩn hóa/tương quan; Bài 7: Spark ML, feature transformers, clustering/regression/evaluator. Đã đọc PDF gốc trong documents/course_materials; không mặc nhiên xác nhận các số trang cũ ghi trong notebook là đúng.
- Kết quả RF là xấp xỉ nhãn năng suất tiềm năng GAEZ, không phải năng suất hộ dân. Chia ngẫu nhiên vẫn có nguy cơ tương quan không gian; xem phép thử holdout ở 06_02.

## Kiểm kê và kiểm chứng dữ liệu

Xem `data_inventory.json`, `data_quality.json`, `environment.json`, `static_review.json`, `website-tests.txt` trong thư mục audit khi các bước tương ứng đã chạy. Không có file hoặc trạng thái còn lỗi nghĩa là chưa được kiểm chứng.
