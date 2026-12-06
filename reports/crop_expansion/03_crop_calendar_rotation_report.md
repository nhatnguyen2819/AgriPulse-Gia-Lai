# Báo cáo Thu thập Lịch Thời vụ (2 Tiểu vùng) và Quy tắc Luân canh 6 Cây trồng

**Ngày hoàn thành:** 03/12/2026  
**Notebook thực thi:** [01_14_ThuThap_ThoiVu_LuanCanh.ipynb](file:///D:/BigData/AgriPulse_GiaLai/notebooks/01_data_collection/01_14_ThuThap_ThoiVu_LuanCanh.ipynb) (`PASS`, 3/3 code cells)  
**Dữ liệu đầu ra:**
- Lịch thời vụ: [crop_calendar_multicrop.csv](file:///D:/BigData/AgriPulse_GiaLai/data/raw/agronomy/crop_calendar_multicrop.csv) | [crop_calendar_multicrop.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/crop_calendar_multicrop.parquet) (`18` dòng × `24` cột)
- Quy tắc luân canh: [crop_rotation_rules.csv](file:///D:/BigData/AgriPulse_GiaLai/data/raw/agronomy/crop_rotation_rules.csv) | [crop_rotation_rules.parquet](file:///D:/BigData/AgriPulse_GiaLai/data/staging/crop_rotation_rules.parquet) (`7` mô hình × `15` cột)

---

## 1. Cấu trúc Lịch Thời vụ Phân tách theo 2 Tiểu vùng Sinh thái (`18` bản ghi)

| Tiểu vùng (`region_id`) | Cây trồng | Vụ sản xuất (`season_id`) | Gieo trồng (Tháng) | Đỉnh gieo / Trổ hoa | Thu hoạch (Tháng) | Chế độ nước & Lưu ý | Trạng thái |
|---|---|---|---|---|---|---|---|
| `gialai_highland` (Tây Nguyên) | Ngô (`MZE`) | Hè Thu / Thu Đông | `4–5` / `7–8` | `4 / 6` ; `7 / 9` | `8–9` / `11–12` | Đón đầu mùa mưa; tránh gió mùa ĐB | `VERIFIED_LOCAL` |
| `gialai_highland` (Tây Nguyên) | Lạc (`GRD`) | Đông Xuân / Hè Thu | `12–1` / `5–6` | `12 / 2` ; `5 / 7` | `3–4` / `8–9` | Tưới vùng trũng Ayun Pa, Krông Pa | `VERIFIED_LOCAL` |
| `gialai_highland` (Tây Nguyên) | Đậu xanh (`GRM`) | Hè Thu (`he_thu`) | `5–6` | `5 / 6` | `7–8` | Nước trời 60–80 ngày, né mưa tháng 9–10 | `VERIFIED_LOCAL` |
| `gialai_highland` (Tây Nguyên) | Mè (`SES`) | Hè Thu (`he_thu`) | `4–6` | `5 / 6` | `7–9` | Vùng Đông Nam (Ayun Pa, Krông Pa) chịu hạn | `VERIFIED_LOCAL` |
| `gialai_highland` (Tây Nguyên) | Khoai lang (`SPO`) | Hè Thu / Đông Xuân | `4–6` / `11–1` | `5 / 7` ; `12 / 2` | `8–10` / `3–4` | Lên luống cao thoát nước; ĐX cần tưới | `VERIFIED_LOCAL` |
| `gialai_highland` (Tây Nguyên) | Đậu tương (`SOY`) | Hè Thu (`he_thu`) | `4–6` | `5 / 7` | `8–9` | Đất bazan tơi xốp; tránh úng lúc tạo quả | `VERIFIED_LOCAL` |
| `binhdinh_coastal` (Duyên hải) | Ngô (`MZE`) | Đông Xuân / Hè Thu | `12–1` / `4–5` | `12 / 2` ; `4 / 6` | `4–5` / `7–8` | Gieo sớm tháng 4 né gió Lào tháng 6 | `VERIFIED_LOCAL` |
| `binhdinh_coastal` (Duyên hải) | Lạc (`GRD`) | Đông Xuân / Thu Đông | `12–1` / `8–9` | `1 / 3` ; `8 / 10` | `4–5` / `11–12` | Màng phủ nilon ĐX; đất gò đồi nhân giống TĐ | `VERIFIED_LOCAL` |
| `binhdinh_coastal` (Duyên hải) | Đậu xanh (`GRM`) | Đông Xuân muộn / Hè Thu | `1–2` / `5–6` | `2 / 3` ; `5 / 6` | `4–5` / `7–8` | Chuyển đổi đất lúa thiếu nước né hạn | `VERIFIED_LOCAL` |
| `binhdinh_coastal` (Duyên hải) | Mè (`SES`) | Hè Thu (`he_thu`) | `4–6` | `5 / 6` | `7–8` | Phù Cát, Phù Mỹ, Tây Sơn; thu hoạch trước bão | `VERIFIED_LOCAL` |
| `binhdinh_coastal` (Duyên hải) | Khoai lang (`SPO`) | Đông Xuân (`dong_xuan`) | `11–1` | `12 / 2` | `3–4` | Trồng sau lũ tháng 10–11 trên đất cát pha/thịt nhẹ | `VERIFIED_LOCAL` |
| `binhdinh_coastal` (Duyên hải) | Đậu tương (`SOY`) | Đông Xuân (`dong_xuan`) | `12–1` | `12 / 2` | `3–4` | Diện tích thực tế rất hẹp (`41.2 ha` 2026); cần tưới | `PROPOSED_RESEARCH` |

> **Phạm vi giai đoạn này:** Bảng lịch thời vụ chỉ phục vụ chuẩn hóa khung thời vụ thực tế theo nguồn khuyến nông; hệ thống **chưa chạy** bước chấm điểm/tối ưu lịch 12 tháng mới trong giai đoạn thu thập dữ liệu.

---

## 2. Cơ sở Tri thức Quy tắc Luân canh (`7` công thức)

| Mã (`rule_id`) | Tên mô hình luân canh | Chuỗi mã cây | Họ thực vật | Lợi ích đạm & đất | Cắt đứt sâu bệnh & Lưu ý kiêng kỵ | Trạng thái |
|---|---|---|---|---|---|---|
| `ROT_01` | Ngô – Lạc | `MZE -> GRD -> MZE` | `Poaceae -> Fabaceae` | Cố định N₂ qua *Rhizobium*, giảm 20–30% đạm vô cơ vụ ngô sau | Cắt đục thân ngô, đốm lá; không trồng Lạc liên tiếp `>2` vụ tránh héo xanh *Ralstonia* | `VERIFIED_LOCAL` |
| `ROT_02` | Ngô – Đậu xanh | `MZE -> GRM -> MZE` | `Poaceae -> Fabaceae` | Cố định đạm nhanh (60–80 ngày), trả thân lá hữu cơ | Phá chu kỳ sâu keo mùa thu; tránh ngập úng | `VERIFIED_LOCAL` |
| `ROT_03` | Lạc – Mè | `GRD -> SES -> GRD` | `Fabaceae -> Pedaliaceae` | Lạc cấp đạm tự nhiên cho Mè trên đất cát pha | Khác họ thực vật hoàn toàn, giảm nấm bệnh đất; cần rãnh thoát nước | `VERIFIED_LOCAL` |
| `ROT_04` | Ngô – Đậu tương | `MZE -> SOY -> MZE` | `Poaceae -> Fabaceae` | Cố định N₂ sinh học cải thiện đất đỏ bazan | Tránh nối tiếp Đậu tương – Lạc liền nhau khi ruộng có bệnh gỉ sắt/lở cổ rễ | `VERIFIED_LOCAL` |
| `ROT_05` | Khoai lang – Cây họ đậu | `SPO -> GRD\|GRM\|SOY` | `Convolvulaceae -> Fabaceae` | Phục hồi đạm & hữu cơ sau vụ khoai ("khoai đất lạ") | **Bắt buộc luân canh** cắt vòng đời bọ hà / sùng hà (*Cylas formicarius*) và tuyến trùng | `VERIFIED_LOCAL` |
| `ROT_06` | Lúa thiếu nước – Mè / Đậu xanh | `RICE_SPRING -> SES\|GRM` | `Poaceae -> Pedaliaceae\|Fabaceae` | Giảm yếm khí đất lúa, tiết kiệm nước tưới vụ Hè Thu | Ngắt rầy nâu, đạo ôn; khơi rãnh thoát nước chống mưa tiểu mãn | `VERIFIED_LOCAL` |
| `ROT_07` | Đậu tương – Ngô/Lạc – Khoai lang | `SOY -> MZE\|GRD -> SPO` | 3 họ thực vật | Chuỗi thâm canh 3 vụ cân bằng dinh dưỡng | Đòi hỏi chủ động thủy lợi & cơ giới hóa thu hoạch nhanh để kịp gối vụ | `PROPOSED_RESEARCH` |
