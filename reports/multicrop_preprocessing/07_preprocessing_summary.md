# 07. TỔNG HỢP HOÀN THIỆN TIỀN XỬ LÝ & CHUẨN BỊ DỮ LIỆU ĐA CÂY TRỒNG (BÀI 4–7)

## 1. Bảng Đối chiếu Thực thi Notebook & Sản phẩm Kiểm chứng
Tất cả 4 notebook mới đều được thực thi hoàn chỉnh bằng `nbconvert --execute` với **`0` lỗi thực thi** (`reports/multicrop_preprocessing/notebook_execution_report.csv`):

| Notebook | Nội dung chính & Bám sát Học phần | Cell Code (Pass/Total) | Lỗi | Sản phẩm chính |
|---|---|---:|---:|---|
| [03_05_KiemDinh_LopPhuDat_Va_LamSach_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_05_KiemDinh_LopPhuDat_Va_LamSach_DaCayTrong.ipynb) | Bài 5 & 6: WorldCover 10m, loại trùng lặp, giải mã 496 số 0 ẩn, điền khuyết phân tầng, IQR `approxQuantile` | 7 / 7 | 0 | `landcover_worldcover_1km.parquet`, `env_cleaned_1km.parquet`, `missing_values_report.csv`, `outlier_analysis_report.csv` |
| [03_06_DacTrungKhiHau_Va_EDA_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_06_DacTrungKhiHau_Va_EDA_DaCayTrong.ipynb) | Bài 6 & 7: Mưa ngày lịch, FAO-56 ET0 hiệu chuẩn Open-Meteo, chu kỳ 6 cây, EDA & tương quan sạch | 5 / 5 | 0 | `climate_annual_1km_multicrop.parquet`, `climate_crop_cycle_1km.parquet`, `correlation_report.csv`, 5 biểu đồ EDA |
| [03_07_TichHop_MaTran_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_07_TichHop_MaTran_DaCayTrong.ipynb) | Bài 4, 5 & 6: Tích hợp ma trận 22.160 & panel 265.920 dòng, kiểm tra `left_anti`, đồng bộ HDFS `/agripulse/multicrop/` | 4 / 4 | 0 | `env_feature_matrix_1km.parquet`, `multicrop_modeling_panel.parquet` + đọc ngược HDFS |
| [03_08_ChuanBi_DuLieu_HuanLuyen_ML.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/03_data_preparation/03_08_ChuanBi_DuLieu_HuanLuyen_ML.ipynb) | Bài 6 & 7: `GroupSplit` 312 pixel, `Spatial Block Holdout` 28 huyện, Train-only `Imputer -> StandardScaler -> PCA` | 4 / 4 | 0 | `ml_split_assignments.parquet`, `source_pixel_groups.csv`, `dataset_split_report.csv`, `fig6_ml_splits_spatial_leakage.png` |

## 2. Tổng hợp Các Sai sót Baseline Đã Khắc phục So với Giai đoạn Trước

| Vấn đề phát hiện trong `reports/final_audit/` | Cách xử lý cũ (`03_01`–`03_04`) | Kết quả khắc phục đa cây trồng (`03_05`–`03_08`) |
|---|---|---|
| **496 ô SoilGrids không rõ bản chất & giá trị `0.0` ẩn** | Ghi đè `0.0` cho `sand/clay/silt/soc/cec/nitrogen` khiến Winsorize SOC chạm `1,20`; điền chung toàn bộ 496 ô | Kết hợp **ESA WorldCover 10m 2021** phân tách `266` mặt nước, `63` đô thị, `20` rìa và **`142` đất liền thiếu đất** (`+13` thiếu DEM); giải mã toàn bộ 496 số `0.0` về `NULL`; **0 điền khuyết trên mặt nước/đô thị** |
| **Điền khuyết cứng toàn cục** | Điền `450 m / 7,0° / pH 5,8 / SOC 24,0` ở `03_04` | Điền bằng **trung vị huyện (`district_id`) -> tỉnh** duy nhất trên `155` ô `IMPUTABLE_MISSING_SOIL`; giữ nguyên bản gốc `*_raw_valid` |
| **Cắt ngưỡng Winsorize mù quáng 77 ô pH** | Cắt 77 ô `pH > 6,555` về `6,555` dù là đất cát đồng bằng thật | Xác minh 77 ô thuộc **8 huyện duyên hải Bình Định** (`pH 6,57–6,70`, cao độ 4–17 m), **bảo toàn giá trị thật** kèm cờ kiểm định |
| **Lỗi `stat.corr()` ép `NULL -> 0.0`** | Cho ra $r(\text{elev}, \text{pH}) = -0,065$ ở `03_02` | Lọc chặt `is_eligible_for_crop_modeling = True & IS NOT NULL`, khôi phục **$r(\text{elev}, \text{pH}) = -0,8142$ (`N = 21.701`)**, so sánh cả thang pixel nguồn (`N = 304`) |
| **Khí hậu 4 tháng đồng loạt & thiếu `ET0`** | Dùng cửa sổ 4 tháng chung và không hiệu chuẩn bốc hơi | Tính mưa theo **số ngày thực lịch**, `ET0` FAO-56 hiệu chuẩn Open-Meteo ($r = 0,7676$, hệ số `0,7901`), thiết lập **khung chu kỳ riêng cho 6 cây × 2 tỉnh** |
| **Nguy cơ rò rỉ không gian khi huấn luyện ML** | Chia ngẫu nhiên trên lưới 1 km (~71 ô/pixel GAEZ) | Thiết lập **`GroupSplit` 312 `source_pixel_id` (`0` overlap)**, **`Spatial Block Holdout` 28 huyện (`0` overlap)** và chuẩn hóa/PCA **`.fit()` thuần Train** |

## 3. Danh mục Tệp Báo cáo & Cấu hình Đã Hoàn thiện
- Báo cáo Markdown (`reports/multicrop_preprocessing/`): `01_data_quality_audit.md` → `07_preprocessing_summary.md`.
- Bảng CSV chuẩn hóa: `data_dictionary.csv`, `missing_values_report.csv`, `outlier_analysis_report.csv`, `correlation_report.csv`, `source_pixel_groups.csv`, `dataset_split_report.csv`, `notebook_execution_report.csv`.
- Siêu dữ liệu dự án: `config/sources.json` (`SRC_12: esa_worldcover_10m`), `data/data_catalog.csv` (`55` mục, gồm đầy đủ đường dẫn cục bộ & HDFS `/agripulse/multicrop/`).
- Hệ thống hiện tại (`data/serving/`, `agripulse_feature_matrix_1km.parquet`, `03_01`–`03_04`, Website Backend/Frontend) vẫn **bảo toàn nguyên vẹn 100%**, sẵn sàng chuyển sang giai đoạn huấn luyện mô hình học máy đa cây trồng tiếp theo.
