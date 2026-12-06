# -*- coding: utf-8 -*-
"""
AgriPulse Gia Lai - Core Decision Support System (DSS) Engine
Module: src.decision_engine.dss_engine

Chức năng:
- Đánh giá mức độ phù hợp sinh thái (S1, S2, S3, N hoặc Không đủ dữ liệu) cho Ngô và Lạc.
- Tích hợp kiểm tra ràng buộc cứng: độ dốc cực đoan, đất chua, thiếu dữ liệu đất,
  không có nguồn tưới, nguy cơ mưa lớn khi gieo/thu hoạch, dữ liệu dự báo hết hạn,
  vị trí ngoài Gia Lai, mặt nước / chưa xác định hiện trạng sử dụng đất.
- Không dự báo lợi nhuận nếu chi phí và giá chưa được kiểm chứng thực tế.
- Chỉ hiển thị mức phù hợp sinh thái và yêu cầu xác minh hiện trạng sử dụng đất
  (đất rừng, mặt nước, quy hoạch hạn chế) tại thực địa.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


@dataclass
class DSSRequest:
    grid_id: Optional[str] = None
    lat: Optional[float] = None
    lon: Optional[float] = None
    crop: str = "both"  # "maize" | "peanut" | "both"
    sowing_month: Optional[int] = None  # 1..12
    irrigation_available: bool = False
    # Các thông số thực địa người dùng có thể nhập bổ sung (ghi đè giá trị lưới nếu có)
    soil_ph_override: Optional[float] = None
    soil_sand_override: Optional[float] = None
    soil_clay_override: Optional[float] = None
    soil_soc_override: Optional[float] = None
    slope_override: Optional[float] = None
    land_use_type: str = "unknown"  # "agricultural" | "forest" | "water" | "protected" | "unknown"
    # Thông số dự báo ngắn hạn & độ tươi dữ liệu
    forecast_precip_7d_mm: Optional[float] = None
    forecast_max_daily_precip_mm: Optional[float] = None
    forecast_updated_at: Optional[str] = None  # ISO timestamp
    forecast_expired: Optional[bool] = None
    reference_now_iso: Optional[str] = None


@dataclass
class CropEvaluation:
    crop_id: str
    crop_name: str
    sowing_month: int
    suitability_score: Optional[float]
    fao_class: str  # S1 | S2 | S3 | N | Không đủ dữ liệu
    s_topo: Optional[float] = None
    s_soil: Optional[float] = None
    s_clim: Optional[float] = None
    penalty_heat: float = 0.0
    penalty_waterlogging: float = 0.0
    penalty_forecast_rain: float = 0.0
    favorable_factors: List[str] = field(default_factory=list)
    limiting_factors: List[str] = field(default_factory=list)
    risks_and_warnings: List[str] = field(default_factory=list)
    soil_guidance: List[str] = field(default_factory=list)
    gaez_potential_yield_kgha: Optional[float] = None
    rf_surrogate_yield_kgha: Optional[float] = None


def _score_maize(
    elevation_m: float,
    slope_deg: float,
    ph: float,
    sand_pct: float,
    clay_pct: float,
    soc_g_kg: float,
    tot_cycle_precip_mm: float,
    avg_cycle_temp_c: float,
    flowering_max_temp_c: float,
    harvest_precip_mm: float,
    irrigation_available: bool,
    forecast_precip_7d_mm: Optional[float],
    forecast_max_daily_precip_mm: Optional[float],
) -> Dict[str, Any]:
    favorable: List[str] = []
    limiting: List[str] = []
    warnings: List[str] = []
    guidance: List[str] = []

    # 1. Địa hình
    if slope_deg <= 3.0:
        score_slope = 100.0
        favorable.append(f"Địa hình bằng phẳng ({slope_deg:.1f}° <= 3°), thuận lợi cơ giới hóa")
    elif slope_deg <= 8.0:
        score_slope = 95.0
        favorable.append(f"Độ dốc nhẹ ({slope_deg:.1f}° <= 8°), đạt cấp I-II TCVN 8409:2010")
    elif slope_deg <= 15.0:
        score_slope = 95.0 - (slope_deg - 8.0) * 3.5
        limiting.append(f"Độ dốc trung bình ({slope_deg:.1f}°), cần biện pháp chống xói mòn")
        guidance.append("Canh tác theo đường đồng mức, bố trí băng cỏ bảo vệ đất.")
    elif slope_deg <= 25.0:
        score_slope = 70.0 - (slope_deg - 15.0) * 3.5
        limiting.append(f"Độ dốc cao ({slope_deg:.1f}° > 15°), nguy cơ rửa trôi mạnh")
        guidance.append("Hạn chế làm đất sâu, bắt buộc trồng băng cỏ Vetiver theo đường đồng mức.")
    else:
        score_slope = 0.0
        limiting.append(f"Độ dốc cực đoan ({slope_deg:.1f}° > 25°), vượt ngưỡng an toàn TCVN 8409:2010")

    if 200.0 <= elevation_m <= 800.0:
        score_elev = 100.0
        favorable.append(f"Độ cao ({elevation_m:.0f}m) nằm trong đai sinh thái tối ưu cho ngô (200-800m)")
    elif 50.0 <= elevation_m < 200.0:
        score_elev = 85.0
    elif 800.0 < elevation_m <= 1000.0:
        score_elev = 80.0
    elif 1000.0 < elevation_m <= 1200.0:
        score_elev = 60.0
        limiting.append(f"Độ cao lớn ({elevation_m:.0f}m), nền nhiệt mát kéo dài chu kỳ sinh trưởng")
    else:
        score_elev = 30.0
        limiting.append(f"Độ cao ({elevation_m:.0f}m) ngoài vùng tối ưu sinh thái")

    s_topo = round(0.70 * score_slope + 0.30 * score_elev, 1)

    # 2. Thổ nhưỡng
    if 5.5 <= ph <= 7.0:
        score_ph = 100.0
        favorable.append(f"pH đất trung tính/hơi chua ({ph:.2f} trong khoảng 5.5-7.0)")
    elif 5.0 <= ph < 5.5:
        score_ph = 82.0
        limiting.append(f"Đất hơi chua (pH {ph:.2f})")
    elif 7.0 < ph <= 7.5:
        score_ph = 85.0
    elif 4.5 <= ph < 5.0:
        score_ph = 60.0
        limiting.append(f"Đất chua (pH {ph:.2f} < 5.0), giảm khả năng hấp thu lân")
        guidance.append("Cần kiểm tra mẫu đất thực địa; tham vấn cán bộ khuyến nông về bón vôi cải tạo độ chua trước gieo.")
    else:
        score_ph = 30.0
        limiting.append(f"Độ chua/kiềm đất khắc nghiệt (pH {ph:.2f})")
        guidance.append("Bắt buộc phân tích đất phòng thí nghiệm và cải tạo pH trước khi xem xét trồng trọt.")

    if 20.0 <= sand_pct <= 50.0 and 20.0 <= clay_pct <= 35.0:
        score_texture = 100.0
        favorable.append("Thành phần cơ giới đất thịt pha sét cân đối, giữ ẩm và thoát nước tốt")
    elif 35.0 < clay_pct <= 45.0:
        score_texture = 85.0
    elif sand_pct > 65.0:
        score_texture = 50.0
        limiting.append(f"Đất pha cát nhiều ({sand_pct:.1f}%), giữ nước và phân bón kém")
    elif clay_pct > 45.0:
        score_texture = 70.0
        limiting.append(f"Hàm lượng sét cao ({clay_pct:.1f}%), dễ bí chặt khi mưa kéo dài")
    else:
        score_texture = 75.0

    if soc_g_kg >= 20.0:
        score_soc = 100.0
        favorable.append(f"Hàm lượng hữu cơ đất giàu (SOC {soc_g_kg:.1f} g/kg >= 20 g/kg)")
    elif soc_g_kg >= 15.0:
        score_soc = 85.0
    elif soc_g_kg >= 10.0:
        score_soc = 70.0
        limiting.append(f"Hàm lượng hữu cơ trung bình thấp (SOC {soc_g_kg:.1f} g/kg)")
    else:
        score_soc = 50.0
        limiting.append(f"Đất nghèo hữu cơ (SOC {soc_g_kg:.1f} g/kg < 10 g/kg)")
        guidance.append("Tăng cường phân hữu cơ hoai mục hoặc tàn dư thực vật che phủ đất.")

    s_soil = round(0.35 * score_ph + 0.40 * score_texture + 0.25 * score_soc, 1)

    # 3. Khí hậu & Chế độ tưới
    effective_precip = tot_cycle_precip_mm
    if 550.0 <= effective_precip <= 850.0:
        score_precip = 100.0
        favorable.append(f"Tổng mưa chu kỳ 4 tháng ({effective_precip:.0f} mm) đáp ứng tốt nhu cầu nước của ngô")
    elif 450.0 <= effective_precip < 550.0:
        score_precip = 82.0
    elif 850.0 < effective_precip <= 1150.0:
        score_precip = 88.0
    elif 350.0 <= effective_precip < 450.0:
        score_precip = 60.0 if not irrigation_available else 80.0
        if not irrigation_available:
            limiting.append(f"Thiếu hụt mưa chu kỳ ({effective_precip:.0f} mm) và không có tưới bổ sung")
        else:
            favorable.append("Có nguồn nước tưới hỗ trợ bù đắp thiếu hụt mưa chu kỳ")
    elif 1150.0 < effective_precip <= 1400.0:
        score_precip = 65.0
        limiting.append(f"Mưa lớn kéo dài ({effective_precip:.0f} mm), tăng nguy cơ rửa trôi phân bón")
    else:
        if effective_precip < 350.0:
            if irrigation_available:
                score_precip = 78.0
                warnings.append(f"Lượng mưa tự nhiên rất thấp ({effective_precip:.0f} mm), phụ thuộc hoàn toàn vào hệ thống tưới chủ động.")
            else:
                score_precip = 25.0
                limiting.append(f"Thiếu nước nghiêm trọng ({effective_precip:.0f} mm < 350 mm) trong điều kiện không có nguồn tưới")
        else:
            score_precip = 30.0
            limiting.append(f"Mưa quá lớn ({effective_precip:.0f} mm > 1400 mm), dễ ngập úng cục bộ")

    if 23.0 <= avg_cycle_temp_c <= 28.0:
        score_temp = 100.0
        favorable.append(f"Nhiệt độ trung bình chu kỳ ({avg_cycle_temp_c:.1f}°C) tối ưu cho ngô C4")
    elif 21.0 <= avg_cycle_temp_c < 23.0 or 28.0 < avg_cycle_temp_c <= 30.5:
        score_temp = 85.0
    elif 19.0 <= avg_cycle_temp_c < 21.0 or 30.5 < avg_cycle_temp_c <= 32.5:
        score_temp = 60.0
        limiting.append(f"Nhiệt độ trung bình vụ ({avg_cycle_temp_c:.1f}°C) lệch vùng tối ưu")
    else:
        score_temp = 30.0
        limiting.append(f"Nhiệt độ ({avg_cycle_temp_c:.1f}°C) bất lợi cho sinh trưởng")

    s_clim = round(0.50 * score_precip + 0.50 * score_temp, 1)

    # Rủi ro khí hậu & dự báo ngắn hạn
    penalty_heat = 15.0 if flowering_max_temp_c > 35.0 else 0.0
    if penalty_heat > 0:
        warnings.append(f"Nguy cơ sốc nhiệt giai đoạn trổ cờ phun râu (Tmax lịch sử {flowering_max_temp_c:.1f}°C > 35°C).")

    penalty_waterlogging = 15.0 if harvest_precip_mm > 250.0 else 0.0
    if penalty_waterlogging > 0:
        warnings.append(f"Nguy cơ mưa ẩm cao tháng thu hoạch ({harvest_precip_mm:.0f} mm > 250 mm), dễ thối bắp/nấm mốc.")

    penalty_forecast_rain = 0.0
    if forecast_precip_7d_mm is not None:
        if forecast_precip_7d_mm > 150.0 or (forecast_max_daily_precip_mm is not None and forecast_max_daily_precip_mm > 60.0):
            penalty_forecast_rain = 15.0
            warnings.append(
                f"Cảnh báo mưa lớn ngắn hạn 7 ngày tới ({forecast_precip_7d_mm:.1f} mm): "
                "nguy cơ rửa trôi hạt giống mới gieo và ngập úng rễ non, cân nhắc lùi ngày xuống giống."
            )
        elif forecast_precip_7d_mm > 80.0:
            penalty_forecast_rain = 5.0
            warnings.append(f"Dự báo mưa khá nhiều 7 ngày tới ({forecast_precip_7d_mm:.1f} mm): cần khơi thông rãnh thoát nước trước khi gieo.")

    if slope_deg > 25.0:
        si = 0.0
        fao_cls = "N"
    elif ph < 4.5 or ph > 8.0:
        raw_si = 0.25 * s_topo + 0.35 * s_soil + 0.40 * s_clim - penalty_heat - penalty_waterlogging - penalty_forecast_rain
        si = round(min(39.0, max(0.0, raw_si)), 1)
        fao_cls = "N"
    else:
        raw_si = 0.25 * s_topo + 0.35 * s_soil + 0.40 * s_clim - penalty_heat - penalty_waterlogging - penalty_forecast_rain
        si = round(max(0.0, min(100.0, raw_si)), 1)
        if si >= 80.0:
            fao_cls = "S1"
        elif si >= 65.0:
            fao_cls = "S2"
        elif si >= 45.0:
            fao_cls = "S3"
        else:
            fao_cls = "N"

    if not guidance:
        guidance.append("Duy trì bón phân cân đối NPK theo khuyến cáo kỹ thuật địa phương và kiểm tra đất định kỳ.")

    return {
        "suitability_score": si,
        "fao_class": fao_cls,
        "s_topo": s_topo,
        "s_soil": s_soil,
        "s_clim": s_clim,
        "penalty_heat": penalty_heat,
        "penalty_waterlogging": penalty_waterlogging,
        "penalty_forecast_rain": penalty_forecast_rain,
        "favorable_factors": favorable,
        "limiting_factors": limiting,
        "risks_and_warnings": warnings,
        "soil_guidance": guidance,
    }


def _score_peanut(
    elevation_m: float,
    slope_deg: float,
    ph: float,
    sand_pct: float,
    clay_pct: float,
    soc_g_kg: float,
    tot_cycle_precip_mm: float,
    avg_cycle_temp_c: float,
    flowering_max_temp_c: float,
    harvest_precip_mm: float,
    irrigation_available: bool,
    forecast_precip_7d_mm: Optional[float],
    forecast_max_daily_precip_mm: Optional[float],
) -> Dict[str, Any]:
    favorable: List[str] = []
    limiting: List[str] = []
    warnings: List[str] = []
    guidance: List[str] = []

    # 1. Địa hình (Lạc nhạy cảm độ dốc hơn ngô: > 15° là N)
    if slope_deg <= 3.0:
        score_slope = 100.0
        favorable.append(f"Địa hình bằng phẳng ({slope_deg:.1f}° <= 3°), rất thuận lợi cho lạc đâm tia tạo củ")
    elif slope_deg <= 5.0:
        score_slope = 95.0
        favorable.append(f"Độ dốc nhẹ ({slope_deg:.1f}° <= 5°), đạt chuẩn cấp I TCVN 8409:2010")
    elif slope_deg <= 10.0:
        score_slope = 95.0 - (slope_deg - 5.0) * 4.5
        limiting.append(f"Độ dốc hơi nghiêng ({slope_deg:.1f}°), cần lên luống chống xói mòn")
    elif slope_deg <= 15.0:
        score_slope = 72.5 - (slope_deg - 10.0) * 6.5
        limiting.append(f"Độ dốc cao đối với cây lạc ({slope_deg:.1f}° từ 10-15°)")
    else:
        score_slope = 0.0
        limiting.append(f"Độ dốc quá lớn đối với cây lạc ({slope_deg:.1f}° > 15°), vượt ngưỡng canh tác an toàn")

    if elevation_m <= 300.0:
        score_elev = 100.0
        favorable.append(f"Độ cao thấp ({elevation_m:.0f}m <= 300m), rất phù hợp sinh thái cây lạc")
    elif elevation_m <= 600.0:
        score_elev = 80.0
    elif elevation_m <= 800.0:
        score_elev = 50.0
        limiting.append(f"Độ cao trung bình cao ({elevation_m:.0f}m), nhiệt độ ban đêm giảm ảnh hưởng tích lũy dầu")
    else:
        score_elev = 20.0
        limiting.append(f"Độ cao lớn ({elevation_m:.0f}m > 800m), không thích hợp cho lạc")

    s_topo = round(0.70 * score_slope + 0.30 * score_elev, 1)

    # 2. Thổ nhưỡng
    if 5.8 <= ph <= 6.8:
        score_ph = 100.0
        favorable.append(f"pH đất lý tưởng ({ph:.2f} trong khoảng 5.8-6.8) cho vi khuẩn nốt sần Rhizobium")
    elif 5.2 <= ph < 5.8 or 6.8 < ph <= 7.5:
        score_ph = 85.0
    elif 4.8 <= ph < 5.2:
        score_ph = 60.0
        limiting.append(f"Đất hơi chua (pH {ph:.2f} < 5.2), hạn chế hoạt động nốt sần cố định đạm")
        guidance.append("Kiểm tra pH thực địa; cân nhắc bổ sung vôi/canxi (thạch cao nông nghiệp) trong giai đoạn ra hoa đâm tia nếu đất thiếu Ca.")
    else:
        score_ph = 30.0
        limiting.append(f"Độ chua/kiềm khắc nghiệt (pH {ph:.2f}), ức chế mạnh nốt sần lạc")
        guidance.append("Cần xét nghiệm đất thực địa và cải tạo pH đạt ngưỡng 5.5-6.8 trước khi trồng lạc.")

    if 45.0 <= sand_pct <= 75.0 and clay_pct <= 20.0:
        score_texture = 100.0
        favorable.append(f"Đất cát pha tơi xốp (Cát {sand_pct:.1f}%, Sét {clay_pct:.1f}%), tối ưu cho lạc đâm tia và thu hoạch củ sạch")
    elif 30.0 <= sand_pct < 45.0 and clay_pct <= 30.0:
        score_texture = 80.0
    elif clay_pct > 40.0:
        score_texture = 25.0
        limiting.append(f"Đất sét nặng (Sét {clay_pct:.1f}% > 40%), đóng váng cản trở lạc đâm tia và dễ thối củ")
        guidance.append("Đất nhiều sét không thuận lợi trồng lạc; nếu trồng cần lên luống cao và cải tạo độ tơi xốp.")
    elif sand_pct < 30.0:
        score_texture = 55.0
        limiting.append(f"Tỷ lệ cát thấp ({sand_pct:.1f}% < 30%), đất hơi bí cho phát triển củ")
    else:
        score_texture = 70.0

    if soc_g_kg >= 15.0:
        score_soc = 100.0
        favorable.append(f"Hàm lượng hữu cơ tốt (SOC {soc_g_kg:.1f} g/kg >= 15 g/kg)")
    elif soc_g_kg >= 10.0:
        score_soc = 85.0
    elif soc_g_kg >= 6.0:
        score_soc = 70.0
    else:
        score_soc = 50.0
        limiting.append(f"Đất nghèo mùn (SOC {soc_g_kg:.1f} g/kg < 6 g/kg)")

    s_soil = round(0.35 * score_ph + 0.40 * score_texture + 0.25 * score_soc, 1)

    # 3. Khí hậu & Chế độ tưới
    if 450.0 <= tot_cycle_precip_mm <= 700.0:
        score_precip = 100.0
        favorable.append(f"Lượng mưa chu kỳ ({tot_cycle_precip_mm:.0f} mm) phù hợp cho cây lạc")
    elif 350.0 <= tot_cycle_precip_mm < 450.0:
        score_precip = 80.0 if not irrigation_available else 90.0
    elif 700.0 < tot_cycle_precip_mm <= 900.0:
        score_precip = 85.0
    elif 250.0 <= tot_cycle_precip_mm < 350.0:
        score_precip = 60.0 if not irrigation_available else 82.0
        if not irrigation_available:
            limiting.append(f"Thiếu ẩm giai đoạn ra hoa-đâm tia ({tot_cycle_precip_mm:.0f} mm) khi không có tưới")
    elif 900.0 < tot_cycle_precip_mm <= 1100.0:
        score_precip = 60.0
        limiting.append(f"Mưa nhiều ({tot_cycle_precip_mm:.0f} mm), tăng nguy cơ bệnh đốm lá và thối cổ rễ")
    else:
        if tot_cycle_precip_mm < 250.0:
            if irrigation_available:
                score_precip = 75.0
                warnings.append(f"Lượng mưa tự nhiên rất thấp ({tot_cycle_precip_mm:.0f} mm), cần tưới ẩm định kỳ giữ đất tơi cho tia củ đâm xuống đất.")
            else:
                score_precip = 25.0
                limiting.append(f"Khô hạn nghiêm trọng ({tot_cycle_precip_mm:.0f} mm < 250 mm) và không có nước tưới")
        else:
            score_precip = 30.0
            limiting.append(f"Lượng mưa quá cao ({tot_cycle_precip_mm:.0f} mm > 1100 mm), dễ úng thối củ")

    if 24.0 <= avg_cycle_temp_c <= 30.0:
        score_temp = 100.0
        favorable.append(f"Nhiệt độ chu kỳ ({avg_cycle_temp_c:.1f}°C) ấm áp, thuận lợi tích lũy chất béo hạt lạc")
    elif 21.0 <= avg_cycle_temp_c < 24.0 or 30.0 < avg_cycle_temp_c <= 32.0:
        score_temp = 80.0
    elif 19.0 <= avg_cycle_temp_c < 21.0 or 32.0 < avg_cycle_temp_c <= 34.0:
        score_temp = 55.0
        limiting.append(f"Nhiệt độ chu kỳ ({avg_cycle_temp_c:.1f}°C) chưa tối ưu")
    else:
        score_temp = 25.0
        limiting.append(f"Nhiệt độ ({avg_cycle_temp_c:.1f}°C) bất lợi cho lạc")

    s_clim = round(0.50 * score_precip + 0.50 * score_temp, 1)

    penalty_heat = 15.0 if flowering_max_temp_c > 35.0 else 0.0
    if penalty_heat > 0:
        warnings.append(f"Sốc nhiệt giai đoạn ra hoa đâm tia (Tmax lịch sử {flowering_max_temp_c:.1f}°C > 35°C).")

    penalty_waterlogging = 20.0 if harvest_precip_mm > 200.0 else 0.0
    if penalty_waterlogging > 0:
        warnings.append(f"Nguy cơ mưa lớn lúc thu hoạch ({harvest_precip_mm:.0f} mm > 200 mm): dễ thối củ và nảy mầm trên đồng, tăng nguy cơ độc tố Aflatoxin.")

    penalty_forecast_rain = 0.0
    if forecast_precip_7d_mm is not None:
        if forecast_precip_7d_mm > 120.0 or (forecast_max_daily_precip_mm is not None and forecast_max_daily_precip_mm > 50.0):
            penalty_forecast_rain = 15.0
            warnings.append(
                f"Cảnh báo mưa lớn ngắn hạn 7 ngày tới ({forecast_precip_7d_mm:.1f} mm): "
                "hạt lạc giàu dầu rất dễ bị thối nếu đất bí ngập sau gieo, nên chờ tạnh ráo trước khi xuống giống."
            )
        elif forecast_precip_7d_mm > 70.0:
            penalty_forecast_rain = 5.0
            warnings.append(f"Dự báo mưa khá nhiều 7 ngày tới ({forecast_precip_7d_mm:.1f} mm): cần làm rãnh thoát nước tốt.")

    if slope_deg > 15.0:
        si = 0.0
        fao_cls = "N"
    elif ph < 4.8 or ph > 7.8:
        raw_si = 0.25 * s_topo + 0.35 * s_soil + 0.40 * s_clim - penalty_heat - penalty_waterlogging - penalty_forecast_rain
        si = round(min(39.0, max(0.0, raw_si)), 1)
        fao_cls = "N"
    else:
        raw_si = 0.25 * s_topo + 0.35 * s_soil + 0.40 * s_clim - penalty_heat - penalty_waterlogging - penalty_forecast_rain
        si = round(max(0.0, min(100.0, raw_si)), 1)
        if si >= 80.0:
            fao_cls = "S1"
        elif si >= 65.0:
            fao_cls = "S2"
        elif si >= 45.0:
            fao_cls = "S3"
        else:
            fao_cls = "N"

    if not guidance:
        guidance.append("Làm đất tơi xốp, lên luống thoát nước và bổ sung lân/canxi cân đối theo hướng dẫn khuyến nông.")

    return {
        "suitability_score": si,
        "fao_class": fao_cls,
        "s_topo": s_topo,
        "s_soil": s_soil,
        "s_clim": s_clim,
        "penalty_heat": penalty_heat,
        "penalty_waterlogging": penalty_waterlogging,
        "penalty_forecast_rain": penalty_forecast_rain,
        "favorable_factors": favorable,
        "limiting_factors": limiting,
        "risks_and_warnings": warnings,
        "soil_guidance": guidance,
    }


def evaluate_dss(
    req: DSSRequest,
    cell_row: Optional[Dict[str, Any]],
    climate_month_row: Optional[Dict[str, Any]],
    gaez_water_masked: bool = False,
    dist_to_water_km: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Hàm đánh giá DSS chuẩn hóa dùng chung cho kiểm thử (06_04) và Backend API.
    """
    # 1. Kiểm tra vị trí ngoài phạm vi Gia Lai
    if cell_row is None:
        return {
            "status": "OUT_OF_BOUNDS",
            "message": "Vị trí yêu cầu nằm ngoài phạm vi không gian tỉnh Gia Lai (bao gồm địa bàn Gia Lai & Bình Định cũ, 22.160 ô lưới 1km).",
            "grid_id": req.grid_id,
            "recommended_action": "Ngoài phạm vi phục vụ của hệ thống AgriPulse Gia Lai.",
            "evaluations": [],
            "profit_forecast_included": False,
        }

    grid_id = cell_row.get("grid_id")
    elev = float(cell_row.get("elevation_m", 0.0)) if cell_row.get("elevation_m") is not None else None
    slope = float(req.slope_override) if req.slope_override is not None else (
        float(cell_row.get("slope_deg")) if cell_row.get("slope_deg") is not None else None
    )

    ph = float(req.soil_ph_override) if req.soil_ph_override is not None else cell_row.get("soil_ph_clean")
    sand = float(req.soil_sand_override) if req.soil_sand_override is not None else cell_row.get("soil_sand_pct")
    clay = float(req.soil_clay_override) if req.soil_clay_override is not None else cell_row.get("soil_clay_pct")
    soc = float(req.soil_soc_override) if req.soil_soc_override is not None else cell_row.get("soil_soc_g_kg")

    system_warnings: List[str] = []

    # 2. Kiểm tra dữ liệu dự báo thời tiết hết hạn
    forecast_status = "VALID"
    if req.forecast_expired is True:
        forecast_status = "EXPIRED"
        system_warnings.append(
            "Dữ liệu dự báo thời tiết ngắn hạn đã quá hạn (>24 giờ). Hệ thống giữ nguyên dữ liệu hợp lệ gần nhất và sử dụng khí hậu lịch sử dài hạn NASA POWER để đánh giá, KHÔNG tự tạo dữ liệu giả."
        )
    elif req.forecast_updated_at:
        try:
            ts = datetime.fromisoformat(req.forecast_updated_at.replace("Z", "+00:00"))
            now = datetime.fromisoformat(req.reference_now_iso.replace("Z", "+00:00")) if req.reference_now_iso else datetime.now(timezone.utc)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if now.tzinfo is None:
                now = now.replace(tzinfo=timezone.utc)
            age_hours = (now - ts).total_seconds() / 3600.0
            if age_hours > 24.0:
                forecast_status = "EXPIRED"
                system_warnings.append(
                    f"Dữ liệu dự báo Open-Meteo đã cũ ({age_hours:.1f} giờ > 24 giờ). Đánh giá mùa vụ dựa trên khí hậu lịch sử dài hạn; không dùng dữ liệu giả."
                )
        except Exception:
            forecast_status = "UNKNOWN"
    else:
        forecast_status = "UNAVAILABLE"

    # 3. Kiểm tra mặt nước / đất rừng / hiện trạng sử dụng đất hạn chế
    is_water_cell = (
        (elev is not None and elev < 0.0)
        or gaez_water_masked
        or (dist_to_water_km is not None and dist_to_water_km <= 0.0)
        or req.land_use_type == "water"
    )
    if is_water_cell:
        return {
            "status": "RESTRICTED_LAND_USE",
            "grid_id": grid_id,
            "district_name": cell_row.get("district_name"),
            "province_name": cell_row.get("province_name"),
            "recommended_action": "Không khuyến nghị canh tác (Mặt nước / Sông hồ / Hải đảo)",
            "fao_class": "N",
            "suitability_score": 0.0,
            "land_use_verified": True,
            "land_use_disclaimer": "Ô lưới thuộc vùng mặt nước, sông hồ hoặc dưới mực nước biển. Nghiêm cấm khuyến nghị canh tác nông nghiệp.",
            "forecast_status": forecast_status,
            "system_warnings": system_warnings + ["Phát hiện vùng mặt nước / vùng trũng ngập nước (elevation < 0 hoặc GAEZ/OSM water mask)."],
            "evaluations": [],
            "profit_forecast_included": False,
        }

    if req.land_use_type in ("forest", "protected"):
        return {
            "status": "RESTRICTED_LAND_USE",
            "grid_id": grid_id,
            "district_name": cell_row.get("district_name"),
            "province_name": cell_row.get("province_name"),
            "recommended_action": "Không khuyến nghị canh tác (Đất rừng / Khu vực bảo vệ nghiêm ngặt)",
            "fao_class": "N",
            "suitability_score": 0.0,
            "land_use_verified": True,
            "land_use_disclaimer": "Khu vực thuộc đất rừng hoặc khu vực hạn chế sử dụng đất theo quy định bảo vệ rừng.",
            "forecast_status": forecast_status,
            "system_warnings": system_warnings + ["Khu vực thuộc đất rừng hoặc hành lang bảo vệ; không đề xuất canh tác nông nghiệp."],
            "evaluations": [],
            "profit_forecast_included": False,
        }

    # 4. Kiểm tra thiếu dữ liệu đất hoặc địa hình
    missing_soil = any(v is None or (isinstance(v, float) and math.isnan(v)) for v in [ph, sand, clay, soc])
    missing_topo = any(v is None or (isinstance(v, float) and math.isnan(v)) for v in [elev, slope])
    if missing_soil or missing_topo:
        return {
            "status": "INSUFFICIENT_DATA",
            "grid_id": grid_id,
            "district_name": cell_row.get("district_name"),
            "province_name": cell_row.get("province_name"),
            "recommended_action": "Không đủ dữ liệu để đánh giá",
            "fao_class": "Không đủ dữ liệu",
            "suitability_score": None,
            "land_use_verified": req.land_use_type == "agricultural",
            "land_use_disclaimer": "Thiếu dữ liệu thổ nhưỡng hoặc địa hình tại điểm truy vấn. Vui lòng nhập thông số đo đạc thực địa để hệ thống tính toán.",
            "forecast_status": forecast_status,
            "system_warnings": system_warnings + ["Thiếu dữ liệu thổ nhưỡng/địa hình gốc và chưa có thông số thực địa bổ sung."],
            "evaluations": [],
            "profit_forecast_included": False,
        }

    # Kiểm tra cờ nội suy từ dữ liệu gốc
    if cell_row.get("is_soil_imputed") and req.soil_ph_override is None:
        system_warnings.append(
            "Lưu ý chất lượng dữ liệu: Thuộc tính đất tại ô lưới này được nội suy từ lưới lân cận (is_soil_imputed=True), KHÔNG phải mẫu quan trắc thực địa."
        )
    if cell_row.get("is_elev_imputed"):
        system_warnings.append(
            "Lưu ý chất lượng dữ liệu: Độ cao/độ dốc tại ô lưới này được điền thiếu (is_elev_imputed=True), cần đối chiếu địa hình thực tế."
        )
    if cell_row.get("is_ph_winsorized") and req.soil_ph_override is None:
        system_warnings.append(
            "Lưu ý chất lượng dữ liệu: Giá trị pH gốc đã qua xử lý Winsorization (is_ph_winsorized=True)."
        )

    # Cảnh báo hiện trạng sử dụng đất chưa xác minh
    if req.land_use_type == "unknown":
        land_use_disclaimer = (
            "CHÚ Ý QUAN TRỌNG: Hệ thống chưa tích hợp bản đồ hiện trạng sử dụng đất/đất rừng chi tiết cấp thửa. "
            "Kết quả dưới đây chỉ phản ánh mức độ PHÙ HỢP SINH THÁI TỰ NHIÊN; người dùng KHÔNG nên tự ý mở rộng canh tác "
            "hoặc chuyển đổi cây trồng khi chưa xác minh thực địa (đảm bảo không thuộc đất rừng, đất bảo tồn, mặt nước)."
        )
    else:
        land_use_disclaimer = "Người dùng đã xác nhận hiện trạng đất sản xuất nông nghiệp."

    # 5. Thông số khí hậu chu kỳ 4 tháng
    sowing_month = req.sowing_month or int(cell_row.get("optimal_sowing_month") or 6)
    if climate_month_row is not None:
        tot_precip = float(climate_month_row.get("tot_cycle_precip_mm", 650.0))
        avg_temp = float(climate_month_row.get("avg_cycle_temp_c", 25.0))
        flw_tmax = float(climate_month_row.get("flowering_max_temp_c", 31.0))
        harv_precip = float(climate_month_row.get("harvest_precip_mm", 120.0))
    else:
        # Fallback tối thiểu từ trung bình năm nếu không có bảng tháng
        tot_precip = float(cell_row.get("climate_precip_annual_mm", 1500.0)) / 3.0
        avg_temp = float(cell_row.get("climate_temp_annual_mean_c", 25.0))
        flw_tmax = float(cell_row.get("climate_temp_max_c", 32.0))
        harv_precip = tot_precip / 4.0

    # Nếu dữ liệu dự báo hết hạn, không truyền lượng mưa dự báo quá hạn vào phép phạt ngắn hạn
    valid_fc_7d = req.forecast_precip_7d_mm if forecast_status == "VALID" else None
    valid_fc_max = req.forecast_max_daily_precip_mm if forecast_status == "VALID" else None

    crops_to_eval = ["maize", "peanut"] if req.crop == "both" else [req.crop]
    evaluations: List[Dict[str, Any]] = []

    for c_id in crops_to_eval:
        if c_id == "maize":
            res = _score_maize(
                elev, slope, float(ph), float(sand), float(clay), float(soc),
                tot_precip, avg_temp, flw_tmax, harv_precip,
                req.irrigation_available, valid_fc_7d, valid_fc_max
            )
            ev = CropEvaluation(
                crop_id="maize",
                crop_name="Ngô lấy hạt (Zea mays L.)",
                sowing_month=sowing_month,
                gaez_potential_yield_kgha=cell_row.get("maize_potential_yield_kgha"),
                rf_surrogate_yield_kgha=cell_row.get("pred_maize_rf_kgha"),
                **res,
            )
        else:
            res = _score_peanut(
                elev, slope, float(ph), float(sand), float(clay), float(soc),
                tot_precip, avg_temp, flw_tmax, harv_precip,
                req.irrigation_available, valid_fc_7d, valid_fc_max
            )
            ev = CropEvaluation(
                crop_id="peanut",
                crop_name="Lạc / Đậu phộng (Arachis hypogaea L.)",
                sowing_month=sowing_month,
                gaez_potential_yield_kgha=cell_row.get("peanut_potential_yield_kgha"),
                rf_surrogate_yield_kgha=cell_row.get("pred_peanut_rf_kgha"),
                **res,
            )
        evaluations.append(asdict(ev))

    # Xác định tổng hợp tham khảo
    if len(evaluations) == 2:
        m_ev, p_ev = evaluations[0], evaluations[1]
        m_score = m_ev["suitability_score"] or 0.0
        p_score = p_ev["suitability_score"] or 0.0
        if m_score < 45.0 and p_score < 45.0:
            summary_action = "Mức phù hợp sinh thái thấp (Hạng N) đối với cả Ngô và Lạc — Cần kiểm tra và cải tạo đất trước khi canh tác"
            best_score = max(m_score, p_score)
            best_fao = "N"
        elif m_score >= p_score + 5.0:
            summary_action = f"Sinh thái phù hợp hơn với Ngô lấy hạt (Ngô {m_score:.1f} vs Lạc {p_score:.1f})"
            best_score = m_score
            best_fao = m_ev["fao_class"]
        elif p_score >= m_score + 5.0:
            summary_action = f"Sinh thái phù hợp hơn với Lạc / Đậu phộng (Lạc {p_score:.1f} vs Ngô {m_score:.1f})"
            best_score = p_score
            best_fao = p_ev["fao_class"]
        else:
            summary_action = f"Sinh thái phù hợp tương đương cho luân canh Ngô - Lạc (Ngô {m_score:.1f}, Lạc {p_score:.1f})"
            best_score = round((m_score + p_score) / 2.0, 1)
            best_fao = m_ev["fao_class"] if m_score >= p_score else p_ev["fao_class"]
    else:
        ev0 = evaluations[0]
        best_score = ev0["suitability_score"]
        best_fao = ev0["fao_class"]
        summary_action = f"Đánh giá sinh thái {ev0['crop_name']}: Hạng {best_fao} ({best_score}/100)"

    if req.land_use_type == "unknown":
        summary_action += " [Cần xác minh hiện trạng đất thực địa]"

    return {
        "status": "OK",
        "grid_id": grid_id,
        "district_name": cell_row.get("district_name"),
        "province_name": cell_row.get("province_name"),
        "sowing_month": sowing_month,
        "irrigation_available": req.irrigation_available,
        "recommended_action": summary_action,
        "fao_class": best_fao,
        "suitability_score": best_score,
        "land_use_verified": req.land_use_type == "agricultural",
        "land_use_disclaimer": land_use_disclaimer,
        "forecast_status": forecast_status,
        "data_reliability_note": (
            f"Chỉ số độ đầy đủ nguồn dữ liệu: {cell_row.get('data_reliability_score', 'N/A')} "
            "(KHÔNG phải xác suất dự báo chính xác)."
        ),
        "model_note": "Năng suất hiển thị từ mô hình Random Forest là giá trị xấp xỉ năng suất tiềm năng FAO GAEZ v5 (Surrogate Model), không phải năng suất thực tế tại nông hộ.",
        "profit_forecast_included": False,
        "system_warnings": system_warnings,
        "evaluations": evaluations,
    }
