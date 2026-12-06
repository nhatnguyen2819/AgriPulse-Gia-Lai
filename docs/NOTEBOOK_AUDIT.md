# Chạy kiểm thử toàn bộ notebook

Kết quả thực thi và các giới hạn của lần kiểm tra nằm trong [báo cáo](../reports/notebook_audit_report.md). Không suy ra notebook thành công từ output cũ hoặc từ việc một cell không phát sinh exception.

## Môi trường

- Interpreter đã dùng: `C:\Users\DELL\AppData\Local\Programs\Python\Python313\python.exe` (CPython 3.13 x64).
- Java 17; `D:\hadoop\bin\hadoop.dll` và `winutils.exe` đã được kiểm tra.
- Các phiên bản có thể tái lập được ghi trong `requirements.windows-py313.txt`; không chạy nâng cấp hàng loạt để sửa một package.
- Pyogrio wheel có GDAL đi kèm. Notebook raster hiện dùng Pillow/NumPy, không giả định Rasterio đã cài.

Trong Jupyter kiểm tra `sys.executable` trước khi dùng `%pip`. Sau khi cài lại package native, Restart Kernel. Các kernel kiểm thử của audit đều được start/restart thật bằng NotebookClient.

## HDFS và đường dẫn

`src/notebook_runtime.py` cung cấp:

- `AGRIPULSE_PROJECT_ROOT`: root dữ liệu/output notebook; mặc định root dự án.
- `AGRIPULSE_HDFS_ROOT`: URI namespace HDFS; khi không đặt, môi trường Windows truy vấn IP WSL Ubuntu thật để tránh cổng localhost bị tiến trình khác giữ.
- `AGRIPULSE_HDFS_USER`: người dùng của cụm Hadoop SIMPLE local; mặc định `nguyen`, đúng chủ sở hữu cụm đã kiểm tra. Đây không phải cấu hình thay thế Kerberos cho cụm có xác thực.

JVM nhận đường dẫn native bằng `spark.driver.extraJavaOptions`, giữ trong tiến trình notebook. Không sao chép DLL vào System32 và không đổi PATH toàn hệ thống.

Khởi động HDFS từ cấu hình hiện có, không format NameNode. Giữ phiên WSL hoạt động trong lúc chạy. Nếu IP WSL đổi, restart kernel để lấy endpoint mới. Khi chẩn đoán, phân biệt cổng TCP mở với một dịch vụ NameNode thực sự: cổng 9000 trên Windows đã từng thuộc tiến trình Python.

## Run All an toàn trên bản sao

```powershell
& 'C:\Users\DELL\AppData\Local\Programs\Python\Python313\python.exe' -X utf8 scripts/audit_notebooks.py
```

Script sao chép các dữ liệu thực hiện có vào `.runtime/notebook_audit_workspace`, dùng namespace `/agripulse_notebook_audit_20261201`, rồi thực thi các notebook theo thứ tự 6 giai đoạn. Tệp `data/raw` và `data/reference` gốc được kiểm tra SHA-256 trước/sau mỗi notebook. Output, traceback, trạng thái và thời gian được lưu trong `reports/notebook_audit/`; output notebook nguồn được cập nhật bằng kết quả thực thi thật.

Lưu ý đồng bộ Parquet: `hdfs dfs -put -f` vào thư mục đã tồn tại không bảo đảm loại bỏ part-file cũ. Audit chỉ thay thế các thư mục derived trong namespace audit; notebook ghi Parquet lên HDFS bằng `mode("overwrite")`. Kiểm tra số dòng, schema, nội dung và khóa để phát hiện dữ liệu bị nhân bản khi join.

Chạy lại các notebook lỗi:

```powershell
python -X utf8 scripts/audit_notebooks.py --retry
```

Hoặc chạy lại từ một bước sau khi sửa dependency:

```powershell
python -X utf8 scripts/audit_notebooks.py --from-notebook 02_01
```

Chỉ dùng `--retry` khi các output đầu vào vẫn hợp lệ. Nếu thay dữ liệu upstream, cần chạy lại downstream, không giữ trạng thái PASS cũ làm bằng chứng tái tạo đầy đủ.

Sau khi Run All kết thúc, kiểm kê và lập báo cáo:

```powershell
python -X utf8 scripts/notebook_data_inventory.py
python -X utf8 scripts/finalize_notebook_audit.py
```

Kiểm thử API/DSS phải trỏ vào output audit mới. Có thể chạy bộ `tests/` từ bản sao workspace để các fixture và bộ cập nhật thời tiết không ghi vào nguồn gốc. Không chạy bộ updater vào raw gốc trong lúc kiểm tra tính bất biến nguồn.

## Diễn giải kết quả

PASS nghĩa là Run All đã chạy hết không có cell lỗi. Nó không xác minh nguồn NSO/giá legacy là thống kê chính thức, không biến tọa độ hạ tầng nhập tay thành mạng OSM thật, và không xác nhận mô hình GAEZ là dự báo năng suất nông hộ. Xem các vấn đề dữ liệu/phương pháp chưa giải quyết trong báo cáo.
