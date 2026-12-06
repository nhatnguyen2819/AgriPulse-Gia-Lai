# BÁO CÁO KIỂM KÊ DỮ LIỆU THỰC TẾ (DATA INVENTORY REPORT)

**Dự án**: AgriPulse Gia Lai
**Ngày thực hiện**: 2026-11-24
**Nền tảng thực thi**: Apache Spark 4.2.0 & Python 3.13

## 1. Bảng kiểm kê chi tiết 10 tệp đối chứng

| Ten_Tep                                               | Phan_Loai               |   Dung_Luong_Bytes |   Dung_Luong_MB |   So_Dong |   So_Cot | Do_Phu_Thoi_Gian       | Do_Phan_Giai   | He_Toa_Do    | Checksum_SHA256                                                  |
|:------------------------------------------------------|:------------------------|-------------------:|----------------:|----------:|---------:|:-----------------------|:---------------|:-------------|:-----------------------------------------------------------------|
| Climate_Data_NASA_POWER.csv                           | Dữ liệu quan trắc gốc   |             316893 |            0.3  |      3276 |       13 | 2005-2025 (Hàng tháng) | 0.5° x 0.625°  | WGS 84       | bbc985c0d3b2122b5eb87807875224c450e03150fd4e482fb6bffe6c33053065 |
| Grid_Climate_Assignment .xlsx                         | Dữ liệu trung gian      |             763117 |            0.73 |     22160 |        3 | Tĩnh                   | 1 km           | UTM Zone 49N | 60439d8a7370d07b3b9bb7a9f24bd824f13210b5725e65bb15b392f144974745 |
| GiaLai_GIS_1km.gpkg                                   | Dữ liệu trung gian      |            7069696 |            6.74 |     22160 |        3 | 2024-2026              | 1 km           | EPSG:32649   | 0144c31322d9e47b1c9dce9cfc24141ba103eab2692781799b71e8667fabcd32 |
| grid.geojson                                          | Dữ liệu trung gian      |           10749175 |           10.25 |     22160 |        5 | 2026                   | 1 km           | EPSG:4326    | 2929bccaa030e09e7b5b1eb47b181ec1318727e54446b0175e9ebb4d142457d1 |
| AgriPulse_Grid_Features_Terrain_Climate_Soil_1km.xlsx | Dữ liệu trung gian      |           20152556 |           19.22 |     22160 |      174 | 2005-2025 + SoilGrids  | 1 km           | UTM Zone 49N | 7fec74db0ab990cb467b2df7c0c00e6991dadbea761bdb2e38ab6461f8772d03 |
| AgriPulse_Maize_Demo_1km_v2.csv                       | Dữ liệu kết quả mô hình |          129234879 |          123.25 |    265920 |       40 | 12 tháng mô phỏng      | 1 km           | EPSG:32649   | f31854ac08608fa627a17e998b588ce0623795e3456c7cb7c10a141cc8b38a74 |
| AgriPulse_Peanut_Demo_1km_v2.csv                      | Dữ liệu kết quả mô hình |           95130364 |           90.72 |    265920 |       47 | 12 tháng mô phỏng      | 1 km           | EPSG:32649   | 60e1a85127eefd36eec28faaa5892e61dba983ad395305c4521968e74726cc3f |
| Suitability_Summary.csv                               | Dữ liệu kết quả mô hình |               1092 |            0    |        24 |        8 | 12 tháng gieo          | Toàn tỉnh      | N/A          | a1997e54914f7b840dc2b5bc0b475948c0513085399e70e604fbd339ab7c7e22 |
| summary.json                                          | Dữ liệu kết quả mô hình |                295 |            0    |         1 |        9 | 2005-2025              | Toàn tỉnh      | N/A          | e53fd93b2a10e38393c1c557d6f92f4493ef61dd21a5ddcde0ff75fe55a805c3 |
| details.json.gz                                       | Dữ liệu kết quả mô hình |            1739949 |            1.66 |     22160 |        4 | 12 tháng gieo          | 1 km           | N/A          | fd25ae91468be03497bed1f0ed3e805d748bf6f81b0c6c88c29d0fca4840d682 |

## 2. Kết luận và Phân định nguồn gốc
- **Dữ liệu gốc quan trắc**: Tệp `Climate_Data_NASA_POWER.csv` chứa chuỗi quan trắc 21 năm thực tế cho 13 điểm lưới khí quyển MERRA-2.
- **Dữ liệu lưới và không gian**: Gồm 22.160 ô lưới 1km chuẩn hóa theo UTM Zone 49N (EPSG:32649) và WGS84 (EPSG:4326).
- **Cảnh báo học máy**: Hai tệp đánh giá ngô (129 MB) và lạc (95 MB) là kết quả suy diễn theo mô hình mờ / đa tiêu chí, không phải là dữ liệu khảo sát thực địa (ground-truth). Tuyệt đối không dùng làm nhãn huấn luyện cho bài toán học có giám sát.
- **Bảo toàn nguyên trạng**: Cả 10 tệp đều được lưu trữ nguyên bản trong `data/reference/` và kiểm tra checksum SHA-256 đối chứng.
