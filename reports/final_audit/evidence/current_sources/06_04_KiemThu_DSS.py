# CELL 2
# Resolve project paths explicitly; an audit can use an isolated data copy.
import os
import sys
from pathlib import Path
_source_root = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src/notebook_runtime.py").is_file())
if str(_source_root) not in sys.path:
    sys.path.insert(0, str(_source_root))
from src.notebook_runtime import PROJECT_ROOT, HDFS_ROOT, HDFS_PATH, wsl_path
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("HADOOP_HOME", r"D:\hadoop")
os.environ.setdefault("hadoop.home.dir", os.environ["HADOOP_HOME"])
print("Interpreter:", sys.executable)
print("Project root:", PROJECT_ROOT, "| HDFS:", HDFS_ROOT)

# 1. Nạp module DSS Engine dùng chung (src/decision_engine/dss_engine.py) và dữ liệu thực tế
import os, sys, json
from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq

PROJECT_ROOT = Path((str(PROJECT_ROOT)))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.decision_engine.dss_engine import DSSRequest, evaluate_dss

df_rec = pq.read_table(PROJECT_ROOT / "data" / "serving" / "recommendations.parquet").to_pandas()
df_gold = pq.read_table(PROJECT_ROOT / "data" / "processed" / "agripulse_feature_matrix_1km.parquet").to_pandas()
df_clim_cal = pq.read_table(PROJECT_ROOT / "data" / "staging" / "climate_crop_calendar.parquet").to_pandas()

# Hợp nhất cờ chất lượng vào bảng tra cứu mẫu
df_merged = df_rec.merge(
    df_gold[["grid_id", "is_elev_imputed", "is_soil_imputed", "is_ph_winsorized", "maize_potential_yield_kgha", "peanut_potential_yield_kgha"]],
    on="grid_id", how="left"
)
sample_normal = df_merged[df_merged["elevation_m"] > 100].iloc[0].to_dict()
water_rows = df_merged[df_merged["elevation_m"] < 0]
sample_water = water_rows.iloc[0].to_dict() if len(water_rows) > 0 else {**sample_normal, "elevation_m": -5.0}

# Lấy dòng khí hậu cho tháng gieo
def get_clim(cid, month):
    sub = df_clim_cal[(df_clim_cal["climate_cell_id"] == cid) & (df_clim_cal["sowing_month"] == month)]
    return sub.iloc[0].to_dict() if len(sub) > 0 else None

print(f"Đã nạp {len(df_merged):,} ô lưới thực tế để kiểm thử DSS.")

# CELL 3
# 2. Thực thi kiểm thử 8 tình huống biên bắt buộc
test_cases = []

# Test 1: Đất chua (pH = 4.2)
res1 = evaluate_dss(
    DSSRequest(grid_id=sample_normal["grid_id"], crop="maize", sowing_month=6, soil_ph_override=4.2, land_use_type="agricultural"),
    sample_normal, get_clim(sample_normal["climate_cell_id"], 6)
)
ev1 = res1["evaluations"][0]
pass1 = (ev1["fao_class"] == "N") and any("chua" in f.lower() for f in ev1["limiting_factors"]) and any("vôi" in g.lower() or "ph" in g.lower() for g in ev1["soil_guidance"])
test_cases.append(("TC01_DatChua", "pH = 4.2", res1["status"], ev1["fao_class"], ev1["suitability_score"], "; ".join(ev1["limiting_factors"]), pass1))

# Test 2: Địa hình dốc (slope = 28.5 deg > 25)
res2 = evaluate_dss(
    DSSRequest(grid_id=sample_normal["grid_id"], crop="maize", sowing_month=6, slope_override=28.5, land_use_type="agricultural"),
    sample_normal, get_clim(sample_normal["climate_cell_id"], 6)
)
ev2 = res2["evaluations"][0]
pass2 = (ev2["fao_class"] == "N") and (ev2["suitability_score"] == 0.0)
test_cases.append(("TC02_DiaHinhDoc", "slope = 28.5°", res2["status"], ev2["fao_class"], ev2["suitability_score"], "; ".join(ev2["limiting_factors"]), pass2))

# Test 3: Thiếu dữ liệu đất
missing_soil_row = dict(sample_normal)
missing_soil_row["soil_ph_clean"] = None
res3 = evaluate_dss(
    DSSRequest(grid_id=sample_normal["grid_id"], crop="maize", sowing_month=6, land_use_type="agricultural"),
    missing_soil_row, get_clim(sample_normal["climate_cell_id"], 6)
)
pass3 = (res3["status"] == "INSUFFICIENT_DATA") and (res3["fao_class"] == "Không đủ dữ liệu")
test_cases.append(("TC03_ThieuDuLieuDat", "soil_ph = None", res3["status"], res3["fao_class"], res3["suitability_score"], res3["recommended_action"], pass3))

# Test 4: Không có nguồn nước tưới vào tháng mùa khô (tháng 12)
clim_dry = get_clim(sample_normal["climate_cell_id"], 12)
res4 = evaluate_dss(
    DSSRequest(grid_id=sample_normal["grid_id"], crop="maize", sowing_month=12, irrigation_available=False, land_use_type="agricultural"),
    sample_normal, clim_dry
)
ev4 = res4["evaluations"][0]
pass4 = (res4["irrigation_available"] is False) and (ev4["s_clim"] is not None)
test_cases.append(("TC04_KhongNuocTuoi", "Tháng 12, irrigation=False", res4["status"], ev4["fao_class"], ev4["suitability_score"], f"s_clim={ev4['s_clim']}", pass4))

# Test 5: Nguy cơ mưa lớn khi gieo trồng (185 mm trong 7 ngày tới)
res5 = evaluate_dss(
    DSSRequest(
        grid_id=sample_normal["grid_id"], crop="peanut", sowing_month=5,
        irrigation_available=True, land_use_type="agricultural",
        forecast_precip_7d_mm=185.0, forecast_max_daily_precip_mm=75.0,
        forecast_updated_at="2026-11-25T05:00:00+00:00", reference_now_iso="2026-11-25T06:00:00+00:00"
    ),
    sample_normal, get_clim(sample_normal["climate_cell_id"], 5)
)
ev5 = res5["evaluations"][0]
pass5 = (ev5["penalty_forecast_rain"] > 0) and any("mưa lớn" in w.lower() for w in ev5["risks_and_warnings"])
test_cases.append(("TC05_MuaLonGieoTrong", "forecast_7d = 185mm", res5["status"], ev5["fao_class"], ev5["suitability_score"], "; ".join(ev5["risks_and_warnings"])[:120], pass5))

# Test 6: Dữ liệu dự báo hết hạn (> 24 giờ)
res6 = evaluate_dss(
    DSSRequest(
        grid_id=sample_normal["grid_id"], crop="maize", sowing_month=6,
        land_use_type="agricultural",
        forecast_precip_7d_mm=185.0,
        forecast_updated_at="2026-11-20T00:00:00+00:00", reference_now_iso="2026-11-25T06:00:00+00:00"
    ),
    sample_normal, get_clim(sample_normal["climate_cell_id"], 6)
)
ev6 = res6["evaluations"][0]
pass6 = (res6["forecast_status"] == "EXPIRED") and (ev6["penalty_forecast_rain"] == 0.0) and any("quá hạn" in w.lower() or "cũ" in w.lower() for w in res6["system_warnings"])
test_cases.append(("TC06_DuBaoHetHan", "age = 126h (>24h)", res6["status"], ev6["fao_class"], ev6["suitability_score"], res6["system_warnings"][0][:120], pass6))

# Test 7: Vị trí ngoài phạm vi Gia Lai
res7 = evaluate_dss(DSSRequest(lat=21.0285, lon=105.8542, crop="both"), None, None)
pass7 = (res7["status"] == "OUT_OF_BOUNDS")
test_cases.append(("TC07_NgoaiPhamViGiaLai", "lat=21.03, lon=105.85 (Hà Nội)", res7["status"], "N/A", None, res7["message"][:120], pass7))

# Test 8a: Vị trí thuộc mặt nước (elevation < 0)
res8a = evaluate_dss(DSSRequest(grid_id=sample_water["grid_id"], crop="both"), sample_water, None)
pass8a = (res8a["status"] == "RESTRICTED_LAND_USE") and (res8a["fao_class"] == "N")
test_cases.append(("TC08a_MatNuoc", f"elevation={sample_water['elevation_m']}m", res8a["status"], res8a["fao_class"], res8a["suitability_score"], res8a["recommended_action"], pass8a))

# Test 8b: Vị trí chưa xác định hiện trạng sử dụng đất (land_use_type='unknown')
res8b = evaluate_dss(DSSRequest(grid_id=sample_normal["grid_id"], crop="both", sowing_month=6, land_use_type="unknown"), sample_normal, get_clim(sample_normal["climate_cell_id"], 6))
pass8b = (res8b["land_use_verified"] is False) and ("xác minh" in res8b["land_use_disclaimer"].lower()) and (res8b["profit_forecast_included"] is False)
test_cases.append(("TC08b_ChuaXacDinhSuDungDat", "land_use=unknown", res8b["status"], res8b["fao_class"], res8b["suitability_score"], res8b["land_use_disclaimer"][:120], pass8b))

df_test_res = pd.DataFrame(test_cases, columns=["test_case", "input_condition", "dss_status", "fao_class", "suitability_score", "explanation", "passed"])
print(df_test_res[["test_case", "input_condition", "dss_status", "fao_class", "passed"]].to_string(index=False))
assert df_test_res["passed"].all(), "Có ca kiểm thử DSS thất bại!"
print(f"\nTỔNG KẾT: ĐÃ ĐẠT {df_test_res['passed'].sum()}/{len(df_test_res)} CA KIỂM THỬ BIÊN DSS.")

df_test_res.to_csv(PROJECT_ROOT / "reports" / "06_dss_test_results.csv", index=False, encoding="utf-8-sig")
records_clean = json.loads(df_test_res.to_json(orient="records", force_ascii=False))
with open(PROJECT_ROOT / "data" / "serving" / "dss_test_summary.json", "w", encoding="utf-8") as f:
    json.dump(records_clean, f, ensure_ascii=False, indent=2)