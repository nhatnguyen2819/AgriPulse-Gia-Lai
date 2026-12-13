# -*- coding: utf-8 -*-
"""
AgriPulse Gia Lai - Open-Meteo Forecast Auto-Updater
Script: scripts/update_open_meteo_forecast.py

Chức năng (Nhiệm vụ 6):
- Cập nhật dữ liệu dự báo thời tiết ngắn hạn (7 ngày) từ Open-Meteo Forecast API
  cho 28 điểm lưới đại diện Gia Lai & Bình Định với cơ chế giới hạn tốc độ (rate-limit).
- Lưu phản hồi JSON gốc, mã SHA256, thời điểm cập nhật, phiên bản dữ liệu và nhật ký.
- Nguyên tắc an toàn: Nếu API lỗi hoặc mất mạng, GIỮ NGUYÊN dữ liệu hợp lệ gần nhất,
  ghi nhận trạng thái cảnh báo dữ liệu cũ (STALE) và KHÔNG tạo dữ liệu giả.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import requests

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parent
FORECAST_DIR = PROJECT_ROOT / "data" / "raw" / "open_meteo" / "forecast"
STATUS_FILE = PROJECT_ROOT / "data" / "raw" / "open_meteo" / "forecast_status.json"
LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "weather_updater.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("open_meteo_updater")

HOURLY_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "rain",
    "shortwave_radiation",
    "wind_speed_10m",
    "et0_fao_evapotranspiration",
    "soil_temperature_0_to_7cm",
]

HOME_WEATHER_URL = "https://api.open-meteo.com/v1/forecast"


def get_home_weather(latitude: float, longitude: float) -> Dict[str, Any]:
    """Fetch current weather and a seven-day forecast for the requested location."""
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code,is_day",
        "daily": "weather_code,temperature_2m_max,temperature_2m_min,precipitation_sum",
        "timezone": "Asia/Ho_Chi_Minh",
        "forecast_days": 7,
    }
    try:
        response = requests.get(HOME_WEATHER_URL, params=params, timeout=10)
        response.raise_for_status()
    except requests.RequestException:
        logger.warning("Không lấy được thời tiết hiện tại từ Open-Meteo.")
        raise RuntimeError("OPEN_METEO_UNAVAILABLE") from None

    try:
        payload = response.json()
    except ValueError:
        raise RuntimeError("OPEN_METEO_INVALID_RESPONSE") from None

    current = payload.get("current") if isinstance(payload, dict) else None
    daily = payload.get("daily") if isinstance(payload, dict) else None
    if not isinstance(current, dict) or not isinstance(daily, dict):
        raise RuntimeError("OPEN_METEO_INVALID_RESPONSE")

    dates = daily.get("time")
    codes = daily.get("weather_code")
    max_temps = daily.get("temperature_2m_max")
    min_temps = daily.get("temperature_2m_min")
    precipitation = daily.get("precipitation_sum")
    daily_values = (dates, codes, max_temps, min_temps, precipitation)
    if not all(isinstance(values, list) for values in daily_values):
        raise RuntimeError("OPEN_METEO_INVALID_RESPONSE")
    if not all(len(values) == len(dates) for values in daily_values[1:]):
        raise RuntimeError("OPEN_METEO_INVALID_RESPONSE")

    current_fields = (
        "time",
        "temperature_2m",
        "relative_humidity_2m",
        "wind_speed_10m",
        "weather_code",
        "is_day",
    )
    if any(field not in current for field in current_fields):
        raise RuntimeError("OPEN_METEO_INVALID_RESPONSE")

    return {
        "available": True,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "current": {
            "time": current["time"],
            "temperature_c": current["temperature_2m"],
            "humidity_pct": current["relative_humidity_2m"],
            "wind_kmh": current["wind_speed_10m"],
            "weather_code": current["weather_code"],
            "is_day": current["is_day"],
        },
        "daily": [
            {
                "date": dates[index],
                "weather_code": codes[index],
                "max_c": max_temps[index],
                "min_c": min_temps[index],
                "precip_mm": precipitation[index],
            }
            for index in range(len(dates))
        ],
    }


def get_home_weather_status() -> Dict[str, Any]:
    """Return whether the saved forecast update is fresh, stale, or unavailable."""
    try:
        with STATUS_FILE.open("r", encoding="utf-8") as file:
            status = json.load(file)
    except FileNotFoundError:
        return {"state": "UNAVAILABLE", "updated_at": None}
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Không đọc được trạng thái Open-Meteo (%s).", type(exc).__name__)
        return {"state": "UNAVAILABLE", "updated_at": None}

    if not isinstance(status, dict):
        return {"state": "UNAVAILABLE", "updated_at": None}

    updated_at = status.get("last_successful_update_utc")
    if not isinstance(updated_at, str):
        return {"state": "UNAVAILABLE", "updated_at": None}
    try:
        updated = datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
        if updated.tzinfo is None:
            updated = updated.replace(tzinfo=timezone.utc)
    except ValueError:
        return {"state": "UNAVAILABLE", "updated_at": None}

    try:
        expire_hours = max(0.0, float(os.getenv("FORECAST_EXPIRE_HOURS", "24.0")))
    except ValueError:
        logger.warning("FORECAST_EXPIRE_HOURS không hợp lệ; dùng ngưỡng 24 giờ.")
        expire_hours = 24.0
    age_hours = (datetime.now(timezone.utc) - updated.astimezone(timezone.utc)).total_seconds() / 3600
    if status.get("overall_status") == "FRESH" and 0 <= age_hours <= expire_hours:
        state = "FRESH"
    elif status.get("overall_status") in ("FRESH", "PARTIAL_STALE", "STALE_FALLBACK"):
        state = "STALE"
    else:
        state = "UNAVAILABLE"
    return {"state": state, "updated_at": updated_at}


def discover_stations() -> List[Dict[str, Any]]:
    """Đọc danh sách 28 trạm hiện có từ các tệp forecast_*.json chuẩn hóa."""
    stations = []
    for fp in sorted(FORECAST_DIR.glob("forecast_*.json")):
        try:
            with open(fp, "r", encoding="utf-8") as f:
                data = json.load(f)
            station_id = fp.stem.replace("forecast_", "")
            stations.append({
                "station_id": station_id,
                "file_name": fp.name,
                "latitude": data.get("latitude"),
                "longitude": data.get("longitude"),
            })
        except Exception as exc:
            logger.warning(f"Không đọc được metadata từ {fp.name}: {exc}")
    return stations


def update_forecasts(
    api_url: str = "https://api.open-meteo.com/v1/forecast",
    request_delay_sec: float = 0.25,
    timeout_sec: int = 15,
) -> Dict[str, Any]:
    """
    Thực hiện cập nhật dự báo 7 ngày cho toàn bộ 28 điểm lưới.
    Nếu một trạm lỗi, giữ lại file hợp lệ gần nhất của trạm đó và ghi log lỗi.
    """
    stations = discover_stations()
    if not stations:
        msg = "Không tìm thấy tệp trạm mẫu trong data/raw/open_meteo/forecast/."
        logger.error(msg)
        return {"status": "FAILED", "message": msg, "updated_count": 0, "failed_count": 0}

    now_utc = datetime.now(timezone.utc)
    now_iso = now_utc.isoformat()
    prev_status: Dict[str, Any] = {}
    if STATUS_FILE.exists():
        try:
            with open(STATUS_FILE, "r", encoding="utf-8") as f:
                prev_status = json.load(f)
        except Exception:
            prev_status = {}

    prev_version = int(prev_status.get("data_version", 1))
    updated_count = 0
    failed_count = 0
    station_results = []

    logger.info(f"Bắt đầu chu kỳ cập nhật Open-Meteo cho {len(stations)} trạm (Version hiện tại: v{prev_version})...")

    for idx, st in enumerate(stations, start=1):
        sid = st["station_id"]
        target_path = FORECAST_DIR / st["file_name"]
        params = {
            "latitude": st["latitude"],
            "longitude": st["longitude"],
            "hourly": ",".join(HOURLY_VARS),
            "timezone": "Asia/Bangkok",
            "forecast_days": 7,
        }
        try:
            resp = requests.get(api_url, params=params, timeout=timeout_sec)
            if resp.status_code != 200:
                raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:150]}")
            payload = resp.json()
            if "hourly" not in payload or "time" not in payload["hourly"]:
                raise ValueError("Phản hồi thiếu trường hourly/time hợp lệ")

            # Lưu tạm rồi thay thế an toàn (atomic replace) để không hỏng file cũ nếu lỗi ghi
            raw_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            sha256 = hashlib.sha256(raw_bytes).hexdigest()
            tmp_path = target_path.with_suffix(".json.tmp")
            with open(tmp_path, "wb") as f:
                f.write(raw_bytes)
            os.replace(tmp_path, target_path)

            updated_count += 1
            station_results.append({
                "station_id": sid,
                "status": "OK",
                "updated_at": now_iso,
                "sha256": sha256,
            })
        except Exception as exc:
            failed_count += 1
            logger.error(f"Trạm {sid} cập nhật thất bại ({exc}). Giữ nguyên tệp hợp lệ gần nhất.")
            station_results.append({
                "station_id": sid,
                "status": "FAILED_KEPT_CACHED",
                "error": str(exc),
                "kept_file": target_path.name,
            })

        if idx < len(stations):
            time.sleep(request_delay_sec)

    if updated_count == len(stations):
        overall_status = "FRESH"
        new_version = prev_version + 1
        last_success_iso = now_iso
    elif updated_count > 0:
        overall_status = "PARTIAL_STALE"
        new_version = prev_version + 1
        last_success_iso = now_iso
    else:
        overall_status = "STALE_FALLBACK"
        new_version = prev_version
        last_success_iso = prev_status.get("last_successful_update_utc")

    status_doc = {
        "overall_status": overall_status,
        "data_version": new_version,
        "last_attempt_utc": now_iso,
        "last_successful_update_utc": last_success_iso,
        "total_stations": len(stations),
        "updated_count": updated_count,
        "failed_count": failed_count,
        "note": (
            "Cập nhật thành công toàn bộ 28 trạm."
            if overall_status == "FRESH"
            else "Một phần hoặc toàn bộ API Open-Meteo lỗi; hệ thống giữ nguyên tệp hợp lệ gần nhất và KHÔNG sinh dữ liệu giả."
        ),
        "stations": station_results,
    }
    with open(STATUS_FILE, "w", encoding="utf-8") as f:
        json.dump(status_doc, f, ensure_ascii=False, indent=2)

    logger.info(f"Hoàn tất cập nhật: {overall_status} | Thành công: {updated_count}/{len(stations)} | Version: v{new_version}")
    return status_doc


if __name__ == "__main__":
    update_forecasts()
