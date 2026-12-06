# Sửa Pyogrio/GDAL — 01/12/2026

## Nguyên nhân và cách sửa

Interpreter và các kernel kiểm thử dùng `C:\Users\DELL\AppData\Local\Programs\Python\Python313\python.exe`: CPython 3.13.15, 64 bit. Kernelspec của dự án là `python3`, argv ban đầu chỉ ghi `python`; script kiểm chứng đặt đường dẫn interpreter tuyệt đối và xác nhận lại bằng `sys.executable` bên trong kernel.

Các DLL trong `site-packages/pyogrio.libs` có tồn tại, bao gồm GDAL. Nhật ký Windows Code Integrity ghi sự kiện 3077/3033 đối với `spatialite-d8c2d6ee9614ee788aabd66cd9557079.dll` và `geos_c-05968ceb6a9aade9961ca529050ada59.dll`: không đáp ứng chính sách ký mã. `pyogrio._env` bắt lỗi import `_io` và chuyển thành thông báo chung không tìm thấy GDAL DLL. Vì vậy thêm PATH không xử lý đúng nguyên nhân đã quan sát.

Đã tải wheel chính thức `pyogrio-0.13.0-cp311-abi3-win_amd64.whl` từ PyPI và cài lại đúng phiên bản bằng chính interpreter trên:

```text
python.exe -m pip install --force-reinstall --no-deps --no-index <đường-dẫn-wheel>
```

SHA-256 wheel: `1b91f6d6e6757a6ea84b9459d24f479dcb52bbf4ebcdb16baf39e49d2836a1cf`.

Sau cài lại, import Pyogrio và kiểm thử trong kernel Jupyter đã restart thành công. Không sửa chính sách Windows, PATH toàn hệ thống, GDAL_DATA, PROJ_DATA, cấu hình Hadoop/Spark hay package ML. Chưa xác định cơ chế khiến chính sách Windows chấp nhận file sau cài lại; không kết luận nguyên nhân là sai phiên bản hoặc thiếu DLL.

## Phiên bản trước và sau

| Thành phần | Trước | Sau |
|---|---|---|
| Python | 3.13.15 x64 | Giữ nguyên |
| Pyogrio | 0.13.0, import lỗi | 0.13.0, import thành công |
| GDAL đi kèm Pyogrio | Không đọc được qua import | 3.12.4 |
| GeoPandas | 1.2.0 | Giữ nguyên |
| NumPy | 2.5.4 | Giữ nguyên |
| Shapely | 2.2.0 | Giữ nguyên |
| PyProj | 3.8.0 | Giữ nguyên |
| Fiona / Rasterio / Python bindings GDAL | Chưa cài | Không cài thêm |
| Pandas | 3.0.6 | Giữ nguyên |
| PySpark | 4.2.0 | Giữ nguyên |
| scikit-learn | 1.9.1 | Giữ nguyên |

Metadata dependency không xung đột (`pip check`: `No broken requirements found`). Wheel ABI3 từ CPython 3.11 hỗ trợ CPython 3.13 x64, được kiểm chứng bằng import và đọc/ghi dữ liệu thật. GeoPandas/PyProj/Shapely/NumPy hoạt động cùng nhau trong các cell GIS; điều này không thay thế kiểm chứng toàn bộ package ML.

## Kết quả dữ liệu thật

Lượt kiểm chứng cuối **PASS**: 18 cell nguồn thuộc 5 notebook, cùng notebook chẩn đoán GIS, đã chạy trong các kernel Jupyter riêng có restart. Không có cell lỗi trong các artifact thực thi cuối. So sánh SHA-256 của 8 tệp đầu vào xác nhận dữ liệu nguồn không đổi; toàn bộ danh sách phiên bản package trước/sau cũng không đổi. Chi tiết máy đọc được tại [results.json](gis_environment_verification/results.json).

| Đầu vào/lớp | Dòng × cột GeoDataFrame | Hình học | CRS |
|---|---|---|---|
| GiaLai_Boundary_UTM49N | 1 × 5 | MultiPolygon | EPSG:32649 |
| Grid_1km_UTM49N | 22.160 × 13 | MultiPolygon | EPSG:32649 |
| DonViCu_ADM2_UTM49N | 28 × 14 | MultiPolygon | EPSG:32649 |
| grid.geojson | 22.160 × 6 | MultiPolygon | EPSG:4326 |

Tất cả hình học trong các bảng trên hợp lệ. `list_layers` trả đủ ba lớp. Driver GPKG và GeoJSON có quyền `raw`; thử ghi/đọc lại 5 hình học thật thành công với CRS và hình học khớp. `proj.db` tồn tại tại đường dẫn PyProj cung cấp; chuyển tọa độ EPSG:4326 → EPSG:32649 thành công. Thư mục `gdal_data` và `proj_data` trong Pyogrio tồn tại; không cần cấu hình thủ công.

Các output và danh sách cell thực thi được lưu tại [thư mục kiểm chứng](gis_environment_verification/). Xem `results.json` để xác nhận trạng thái cuối cùng của toàn bộ lượt chạy, danh sách cell, phiên bản và SHA-256 nguồn. Mỗi lượt notebook dùng kernel riêng đã start/restart, không dùng trạng thái biến lưu từ phiên cũ. Không restart các kernel giao diện đang mở của người dùng; cần chọn Restart Kernel tại giao diện để loại bỏ module lỗi cũ nếu phiên đó vẫn đang hoạt động.

Các cell đọc/xử lý GIS của `01_00`, `01_03`, `01_04`, `01_05` và cell xuất GeoJSON `06_05` nằm trong phạm vi kiểm chứng. Không chạy các cell tải API, ghi raw/staging hoặc đồng bộ HDFS. Đích ghi GeoJSON kiểm thử của `06_05` được chuyển sang thư mục báo cáo, dùng dữ liệu serving thật. Không chạy lại toàn bộ pipeline.

## Tệp thay đổi

- `notebooks/01_data_collection/01_00_KiemKeDuLieu.ipynb`: khôi phục đọc bằng Pyogrio trực tiếp, thêm thông tin interpreter/phiên bản/driver và kiểm tra số dòng/CRS; cập nhật output cell thực thi thành công. Không còn bộ đọc SQLite thay thế.
- `requirements.txt`: ghim riêng `pyogrio==0.13.0` để giữ phiên bản đã kiểm chứng, không nâng cấp bộ dependency.
- `scripts/verify_gis_environment.py`: kiểm thử các cell có liên quan trong kernel mới, lưu output thật, kiểm tra hash nguồn và phiên bản package.
- `docs/GIS_ENVIRONMENT.md`: hướng dẫn cài bằng interpreter đúng, restart kernel và phân biệt lỗi DLL với chính sách Windows.
- `reports/GIS_LIBRARY_REPAIR.md` và `reports/gis_environment_verification/`: báo cáo, output notebook, audit, hash và file GIS mẫu đọc/ghi lại.

## Lỗi độc lập được phát hiện

Kiểm tra import RandomForest trong kernel đầu tiên thất bại vì Windows chặn `scipy/sparse/_sparsetools.cp313-win_amd64.pyd`; Code Integrity ghi sự kiện tương ứng lúc 13:46 ngày 01/12/2026. Một kiểm tra subprocess tiếp theo timeout sau 90 giây. Chi tiết ở `ml_import_probe.txt` và `code-integrity-events.json`. Không cài lại hoặc đổi phiên bản SciPy/scikit-learn trong lần sửa GIS, nên không tuyên bố toàn bộ ML đã chạy được.

Pandas 3.0.6 cũng tạo cảnh báo tương thích đã có từ PySpark. Các cell Spark thuộc phạm vi kiểm chứng được chạy thực tế; không hạ/nâng Pandas chỉ để xóa cảnh báo.

Tham khảo: [Pyogrio installation](https://pyogrio.readthedocs.io/en/latest/install.html), [Rasterio installation](https://rasterio.readthedocs.io/en/stable/installation.html).
