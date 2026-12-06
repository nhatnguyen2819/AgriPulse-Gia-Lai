# 02. BÁO CÁO PHÂN CỤM VÙNG SINH THÁI ĐỘC LẬP (`KMeans` & `BisectingKMeans`)

## 1. Thiết lập Thử nghiệm Chống Tạo Cụm Giả
Thực thi tại [04_06_PhanCumSinhThai_DaCayTrong.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/04_machine_learning/04_06_PhanCumSinhThai_DaCayTrong.ipynb):
- **Dữ liệu đầu vào:** Ma trận môi trường dùng chung `ml_input_env.parquet` (không nhân bản theo 6 cây trồng).
- **Chống rò rỉ nhãn & cụm giả:** Tuyệt đối **không dùng năng suất/thích nghi GAEZ**, **không đưa cờ khuyết dữ liệu** hay lớp mặt nước/đô thị vào huấn luyện. Mô hình được `.fit()` duy nhất trên **`21.546` ô `VALID_SOIL_DATA`** quan trắc trực tiếp bằng **9 biến môi trường phi dư thừa thời kỳ `<=2020` (`Std9`)**, sau đó gán cụm cho toàn bộ **`21.701` ô đủ điều kiện** (459 ô mặt nước/đô thị/rìa được tách riêng là `cluster_id = -1`).

## 2. So sánh `KMeans` vs `BisectingKMeans` & `Original_Std9` vs `PCA_5` (`k = 2..8`)

| Thuật toán & Không gian | `k=2` (Sil / WSS) | `k=3` (Sil / WSS) | **`k=4` (Sil / WSS)** | `k=5` (Sil / WSS) | `k=6` (Sil / WSS) | `k=8` (Sil / WSS) |
|---|---:|---:|---:|---:|---:|---:|
| **`KMeans (Original_Std9)`** | 0,4752 / 135.327 | 0,4573 / 102.169 | **0,3805 / 92.546** | **0,4138 / 81.018** | 0,4018 / 74.008 | 0,3871 / 64.452 |
| `BisectingKMeans (Original_Std9)` | 0,3859 / 142.550 | 0,2726 / 128.062 | 0,3226 / 97.443 | 0,2981 / 89.871 | 0,2558 / 82.974 | 0,2560 / 71.406 |
| `KMeans (PCA_5 — 91,11% var)` | 0,5086 / 118.201 | 0,4969 / 85.267 | 0,4221 / 75.918 | 0,4151 / 66.734 | 0,4417 / 58.675 | 0,3991 / 49.216 |
| `BisectingKMeans (PCA_5)` | 0,5085 / 118.201 | 0,4903 / 85.981 | 0,4281 / 78.602 | 0,3623 / 70.540 | 0,3459 / 62.477 | 0,3291 / 57.523 |

- **`KMeans` vượt trội toàn diện `BisectingKMeans`** trên cùng không gian `Std9` ở mọi giá trị `k` (Silhouette cao hơn `0,06–0,18` và WSSSE thấp hơn).
- **Kiểm tra độ ổn định đa seed `[42, 101, 202, 303, 404]` (`Adjusted Rand Index`):** `k=4` đạt `mean ARI = 0,5178` (`0,4918–0,5726`); `k=5` đạt `mean ARI = 0,6317` (`0,5086–0,9333`).
- **Lựa chọn `k=4` (`KMeans Original_Std9`) làm cấu hình chính thức** để bảo đảm đối xứng 4 vùng cảnh quan nông học chuẩn (không chọn `k=2` chỉ vì Silhouette cao nhất `0,4752`, vì `k=2` chỉ tách thô Gia Lai – Bình Định; đồng thời ghi nhận `k=5` là phương án mở rộng có độ ổn định cao hơn khi cần tách riêng thung lũng thấp Gia Lai và đồng bằng Bình Định).

![Đường cong Elbow WSSSE và Silhouette k=2..8](figures/fig02_clustering_elbow_silhouette.png)

## 3. Đặc điểm Nông học của 4 Cụm Sinh thái (`21.701` ô đủ điều kiện)

| Cụm | Số ô | Tỷ lệ Gia Lai | Độ cao TB (m) | Độ dốc TB (°) | pH đất | Cát / Sét (%) | SOC (g/kg) | Nhiệt độ (°C) | Mưa năm (mm) | Cân bằng ẩm (mm) | Ý nghĩa cảnh quan canh tác |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **`0`** | 6.891 | 84,8% | 747,3 | 10,67 | 5,60 | 35,8 / 33,2 | 38,80 | 24,42 | 1.519 | -453 | **Cao nguyên & Sườn dốc Ẩm mát:** Đất đỏ/mùn chua nhẹ, thích hợp khoai lang, ngô, đậu tương Hè-Thu; hạn chế mè vì mát. |
| **`1`** | 5.411 | 100,0% | 428,2 | 3,65 | 5,79 | 35,7 / 31,0 | 25,55 | 26,46 | 1.018 | **-1.141** | **Thung lũng & Bồn địa Bán khô hạn (Ayun Pa – Krông Pa):** Bằng phẳng, nóng, thâm hụt ẩm lớn -> cây chịu hạn (mè, lạc, đậu xanh, ngô cần tưới bổ sung). |
| **`2`** | 6.731 | 65,5% | 238,9 | 3,19 | **6,05** | 34,4 / 34,3 | 27,23 | 24,42 | 1.491 | -500 | **Đồng bằng & Thung lũng Đất thịt Trung tính:** Độ dốc thấp nhất, đất trung tính thuận lợi thâm canh luân canh đa cây Đông-Xuân / Hè-Thu. |
| **`3`** | 2.668 | 2,8% | 320,1 | **14,72** | 5,87 | 33,2 / 34,0 | **50,44** | 24,43 | **1.649** | -281 | **Sườn núi Dốc Ẩm Rừng Đông Bình Định:** Dốc lớn, mùn rất cao, cần ưu tiên chống xói mòn; chỉ canh tác nông lâm kết hợp ở chân dốc. |

![Bản đồ phân bố 4 cụm sinh thái độc lập](figures/fig03_ecological_clusters_map.png)
