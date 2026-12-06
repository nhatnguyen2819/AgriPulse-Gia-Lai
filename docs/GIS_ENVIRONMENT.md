# Môi trường GIS trên Windows / Python 3.13

Interpreter đã kiểm tra: `C:\Users\DELL\AppData\Local\Programs\Python\Python313\python.exe`, Python 3.13.15, Windows x64. Chọn đúng interpreter này trong VS Code/Jupyter. Tên kernel `Python 3` không đủ để xác nhận môi trường: kiểm tra trong cell bằng:

```python
import sys, struct
print(sys.executable)
print(sys.version)
print(struct.calcsize("P") * 8)
```

## Cài lại Pyogrio mà không đổi dependency

Trong notebook dùng `%pip` để cài vào chính interpreter của kernel:

```python
%pip install --force-reinstall --only-binary=:all: --no-deps pyogrio==0.13.0
```

Hoặc trong PowerShell:

```powershell
& 'C:\Users\DELL\AppData\Local\Programs\Python\Python313\python.exe' -m pip install --force-reinstall --only-binary=:all: --no-deps pyogrio==0.13.0
```

Nếu môi trường đặt `PIP_NO_INDEX=1`, pip sẽ không tìm PyPI. Trong phiên PowerShell dành cho việc tải wheel có thể đặt `$env:PIP_NO_INDEX='0'` và chỉ định `--index-url https://pypi.org/simple`. Không thay đổi biến môi trường toàn hệ thống. Trên mạng bị quản lý, dùng nguồn package được quản trị viên cho phép.

Wheel đã dùng: `pyogrio-0.13.0-cp311-abi3-win_amd64.whl`. ABI3 từ CPython 3.11 dùng được với CPython 3.13 x64; đây không phải wheel chỉ dành riêng cho Python 3.11. Wheel kèm GDAL 3.12.4. Không cần cài riêng package `GDAL`, Fiona hoặc Rasterio để đọc GPKG/GeoJSON.

Sau khi cài lại, chọn **Restart Kernel** trong notebook đang mở, chạy lại cell khởi tạo và các cell cung cấp biến đầu vào trước cell GIS. Không chạy tiếp với module cũ còn nằm trong bộ nhớ.

## Xác minh

```python
import pyogrio
import geopandas as gpd
from pathlib import Path

root = Path(r"D:\BigData\AgriPulse_GiaLai")
gpkg_file = root / "data/reference/GiaLai_GIS_1km.gpkg"
print(pyogrio.__version__, pyogrio.__gdal_version_string__)
drivers = pyogrio.list_drivers()
print({name: drivers[name] for name in ("GPKG", "GeoJSON")})
print(pyogrio.list_layers(gpkg_file))
grid = gpd.read_file(gpkg_file, layer="Grid_1km_UTM49N", engine="pyogrio")
geojson = gpd.read_file(root / "data/reference/grid.geojson", engine="pyogrio")
print(grid.shape, grid.geom_type.value_counts(), grid.crs)
print(geojson.shape, geojson.geom_type.value_counts(), geojson.crs)
assert len(grid) == len(geojson) == 22160
```

Chạy kiểm chứng các cell liên quan trong kernel Jupyter mới, có restart thật:

```powershell
& 'C:\Users\DELL\AppData\Local\Programs\Python\Python313\python.exe' -X utf8 scripts/verify_gis_environment.py
```

Script lưu output thực thi vào `reports/gis_environment_verification/`, kiểm tra SHA-256 nguồn trước/sau, không ghi lại dữ liệu `raw`, `staging`, `serving` hay HDFS. Riêng output hai cell khởi tạo/GIS trong notebook `01_00` được cập nhật khi thực thi thành công. Các cell xuất dữ liệu của pipeline không thuộc phạm vi kiểm thử; cell xuất GeoJSON của `06_05` được chuyển đích sang thư mục báo cáo.

## Phân biệt lỗi DLL và chính sách Windows

Trong lần chẩn đoán ngày 01/12/2026, DLL GDAL tồn tại, nhưng Windows Code Integrity ghi sự kiện 3077/3033 chặn các DLL `spatialite` và `geos_c` trong `pyogrio.libs`. Pyogrio bắt lỗi nạp `_io` rồi phát thông báo chung `GDAL DLL could not be found`, che mất nguyên nhân bên dưới. Cài lại wheel chính thức cùng phiên bản đã khôi phục import và đọc/ghi GIS trong các tiến trình kiểm thử; không thay đổi Smart App Control hay chính sách ký mã. Chưa có bằng chứng xác định vì sao Windows chấp nhận các file sau khi cài lại.

Nếu lỗi tái diễn, kiểm tra Event Viewer → Applications and Services Logs → Microsoft → Windows → CodeIntegrity → Operational. Với lỗi do chính sách ký mã, cung cấp đường dẫn và sự kiện cho quản trị viên để xử lý theo chính sách. Không tắt bảo vệ Windows và không thêm DLL tùy ý vào PATH.

Không cần đặt `GDAL_DATA`, `PROJ_DATA` hoặc thêm thư mục GDAL vào PATH trong cấu hình đã kiểm thử. `pyproj.datadir.get_data_dir()` trỏ tới thư mục có `proj.db`; phép chuyển EPSG:4326 → EPSG:32649 đã được kiểm tra. Các notebook giữ nguyên cấu hình Hadoop/PySpark riêng.

## Thư viện tùy chọn và giới hạn

Fiona, Rasterio và Python bindings `osgeo/GDAL` chưa cài trong môi trường đã kiểm tra. Rà soát mã các notebook hiện tại không thấy import các package này; notebook DEM đọc GeoTIFF bằng Pillow/NumPy. Không cài thêm chúng trong lần sửa Pyogrio này. Nếu sau này cần Rasterio, dùng binary wheel tương thích và kiểm thử import cùng Pyogrio trong kernel mới.

Kiểm tra thêm RandomForest phát hiện Windows chặn extension `_sparsetools` của SciPy. Đây là lỗi độc lập được ghi ở `reports/gis_environment_verification/ml_import_probe.txt`; lần sửa GIS không cài lại hoặc thay phiên bản SciPy/scikit-learn. Không suy diễn rằng pipeline ML đã được kiểm thử thành công từ việc GIS chạy được.

Cập nhật ở lần audit toàn bộ notebook: SciPy đã được cài lại bằng wheel **cùng phiên bản 1.18.1** và import `scipy.sparse`/Spark ML đã thành công. Kết quả pipeline mới nhất phải xem ở `reports/notebook_audit_report.md`; phần kiểm chứng GIS phía trên là lịch sử của lần sửa trước.

Nguồn chính thức: [Pyogrio installation](https://pyogrio.readthedocs.io/en/latest/install.html), [Rasterio installation](https://rasterio.readthedocs.io/en/stable/installation.html).
