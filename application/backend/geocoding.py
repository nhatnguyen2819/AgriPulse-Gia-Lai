"""Low-volume public-place geocoding; one process/worker, no database or query logs."""
import math
import os
import re
import threading
import time
import unicodedata
from collections import OrderedDict
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
from concurrent.futures import Future, TimeoutError as FutureTimeout
from functools import lru_cache

import requests
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from shapely.geometry import Point, shape

router = APIRouter(prefix="/api/geocoding", tags=["Geocoding"])
_LOCK = threading.Lock()
_UPSTREAM = threading.Lock()
_CACHE = OrderedDict()
_INFLIGHT = {}
_LAST_START = 0.0
_COOLDOWN = 0.0
TTL_SECONDS = 86400
MAX_CACHE = 256
MAX_INFLIGHT = 16


class Place(BaseModel):
    id: str
    label: str
    lat: float
    lon: float
    in_study_area: bool
    kind: str
    bbox: list[float] | None = None


class SearchResponse(BaseModel):
    results: list[Place]
    attribution: str = "© OpenStreetMap contributors, ODbL"
    provider: str = "Nominatim"
    cached: bool
    fallback_available: bool = True


def configuration():
    enabled = os.getenv("AGRIPULSE_GEOCODING_ENABLED", "false").lower() == "true"
    endpoint = os.getenv("AGRIPULSE_GEOCODING_URL", "https://nominatim.openstreetmap.org/search")
    contact = os.getenv("AGRIPULSE_GEOCODING_CONTACT", "").strip()
    parsed = urlsplit(endpoint)
    valid_contact = bool(re.fullmatch(r"[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+", contact)) or contact.startswith("https://")
    if not enabled or not valid_contact:
        raise HTTPException(503, "GEOCODING_NOT_CONFIGURED")
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise HTTPException(503, "GEOCODING_CONFIGURATION_INVALID")
    return endpoint, "AgriPulse-GiaLai-Internal/05B.1 (" + contact + ")"


def study_geometry():
    from .multicrop import get_multicrop_store
    return [shape(feature["geometry"]) for feature in get_multicrop_store().districts_geojson["features"]]


def normalized_name(value):
    value = unicodedata.normalize('NFD', str(value).lower().replace('đ', 'd'))
    value = ''.join(c for c in value if not unicodedata.combining(c))
    # Orthographic variant in GADM: "Qui Nhơn" vs common "Quy Nhơn".
    # This does not equate a new ward's geometry with the former city's boundary.
    return re.sub(r'\bquy\b', 'qui', ' '.join(re.findall(r'[a-z0-9]+', value)))


@lru_cache(maxsize=1)
def local_places():
    """Only names/aliases supplied by the project's actual boundary dataset."""
    from .multicrop import get_multicrop_store
    rows = []
    for feature in get_multicrop_store().districts_geojson['features']:
        p = feature['properties']
        name = p.get('NAME_2') or p.get('district_name')
        if not name:
            continue
        province = p.get('NAME_1') or p.get('province_name') or ''
        geometry = shape(feature['geometry'])
        center = geometry.representative_point()
        label = ', '.join(filter(None, [name, province]))
        aliases = [name, label, f"{p.get('TYPE_2', '')} {label}"]
        for field in ['VARNAME_2', 'NL_NAME_2', 'NAME_3', 'VARNAME_3']:
            aliases.extend(str(p.get(field) or '').split('|'))
        rows.append((Place(id='local:' + str(p.get('GID_2') or label), label=label,
            lat=center.y, lon=center.x, in_study_area=True, kind='administrative',
            bbox=[geometry.bounds[1], geometry.bounds[3], geometry.bounds[0], geometry.bounds[2]]),
            [normalized_name(a) for a in aliases if a], geometry))
    return rows


@router.get('/locate')
def locate_local(latitude: float = Query(..., ge=-90, le=90), longitude: float = Query(..., ge=-180, le=180)):
    # Local polygon lookup only: private device coordinates never go to a geocoder.
    hits = [place for place, _, geometry in local_places() if geometry.covers(Point(longitude, latitude))]
    return {'in_study_area': bool(hits), 'labels': [place.label for place in hits]}


def fetch_places(query, endpoint, agent):
    global _LAST_START, _COOLDOWN
    # The lock serializes upstream requests. Contenders are rejected, not queued indefinitely.
    if not _UPSTREAM.acquire(blocking=False):
        raise HTTPException(429, "GEOCODING_BUSY", headers={"Retry-After": "1"})
    try:
        now = time.monotonic()
        if _COOLDOWN > now:
            raise HTTPException(429, "GEOCODING_RATE_LIMITED", headers={"Retry-After": str(max(1, math.ceil(_COOLDOWN - now)))})
        if now - _LAST_START < 1.05:
            raise HTTPException(429, "GEOCODING_RATE_LIMITED", headers={"Retry-After": "2"})
        polygons = study_geometry()
        bounds = [polygon.bounds for polygon in polygons]
        box = [min(b[0] for b in bounds), max(b[3] for b in bounds), max(b[2] for b in bounds), min(b[1] for b in bounds)]
        _LAST_START = time.monotonic()
        try:
            # No retry, no redirects; bounded streamed response with an overall 10-second budget.
            started = time.monotonic()
            with requests.Session() as session:
                session.trust_env = False
                with session.get(endpoint, params={"q": query, "format": "jsonv2", "limit": 5,
                        "countrycodes": "vn", "viewbox": ",".join(str(x) for x in box), "bounded": 0,
                        "addressdetails": 0, "accept-language": "vi"},
                        headers={"User-Agent": agent, "Accept": "application/json"},
                        timeout=(3, 7), allow_redirects=False, stream=True) as response:
                    if response.status_code == 429:
                        raw = response.headers.get("Retry-After", "")
                        try:
                            delay = int(raw) if raw.isdigit() else math.ceil((parsedate_to_datetime(raw) - datetime.now(timezone.utc)).total_seconds())
                        except (ValueError, TypeError, OverflowError):
                            delay = 60
                        delay = max(1, min(delay, 86400))
                        _COOLDOWN = time.monotonic() + delay
                        raise HTTPException(429, "GEOCODING_RATE_LIMITED", headers={"Retry-After": str(delay)})
                    if response.status_code != 200:
                        raise HTTPException(503, "GEOCODING_UNAVAILABLE")
                    chunks, size = [], 0
                    for chunk in response.iter_content(4096):
                        if time.monotonic() - started > 10:
                            raise HTTPException(504, "GEOCODING_TIMEOUT")
                        size += len(chunk)
                        if size > 262144:
                            raise HTTPException(503, "GEOCODING_INVALID_RESPONSE")
                        chunks.append(chunk)
                    import json
                    payload = json.loads(b"".join(chunks))
        except requests.Timeout:
            raise HTTPException(504, "GEOCODING_TIMEOUT") from None
        except (requests.RequestException, ValueError):
            raise HTTPException(503, "GEOCODING_UNAVAILABLE") from None
        if not isinstance(payload, list):
            raise HTTPException(503, "GEOCODING_INVALID_RESPONSE")
        results = []
        for row in payload[:5]:
            try:
                lat, lon = float(row["lat"]), float(row["lon"])
                label = str(row["display_name"]).strip()
                if not math.isfinite(lat) or not math.isfinite(lon) or not (-90 <= lat <= 90 and -180 <= lon <= 180) or not label:
                    continue
                bbox = [float(x) for x in row.get("boundingbox", [])]
                bbox = bbox if len(bbox) == 4 and all(math.isfinite(x) for x in bbox) else None
                results.append(Place(id=str(row.get("place_id", "")), label=label[:500], lat=lat, lon=lon,
                    in_study_area=any(polygon.covers(Point(lon, lat)) for polygon in polygons),
                    kind=str(row.get("type", "place"))[:60], bbox=bbox))
            except (KeyError, ValueError, TypeError):
                continue
        if payload and not results:
            raise HTTPException(503, "GEOCODING_INVALID_RESPONSE")
        return sorted(results, key=lambda place: not place.in_study_area)
    finally:
        _UPSTREAM.release()


@router.get("/search", response_model=SearchResponse)
def search(q: str = Query(..., min_length=2, max_length=160), public_place_only: bool = Query(False)):
    # This declaration and basic rejection reduce accidental private submissions; they do not classify all PII.
    query = unicodedata.normalize("NFC", q).strip()
    if not public_place_only or len(query) < 2 or re.search(r"[@:/\\]|\d{4,}|\d+[.,]\d+|^\d+\s", query) or any(ord(c) < 32 for c in query):
        raise HTTPException(422, "PUBLIC_PLACE_NAME_ONLY")
    name_key = normalized_name(query)
    # Match all supplied tokens against the full local label, not just NAME_2.
    # Administrative prefixes are optional; province names are retained.
    tokens = [token for token in name_key.split() if token not in {'thanh', 'pho', 'thi', 'xa', 'huyen', 'tinh', 'phuong', 'tp', 'tx'}]
    local = [place for place, aliases, _ in local_places()
             if tokens and any(all(token in alias.split() for token in tokens) for alias in aliases)]
    if local:
        return SearchResponse(results=local[:10], provider='AgriPulse boundary catalogue',
            attribution='Ranh giới nghiên cứu AgriPulse · GADM', cached=True)
    try:
        endpoint, agent = configuration()
    except HTTPException as error:
        if error.detail != 'GEOCODING_NOT_CONFIGURED':
            raise
        return SearchResponse(results=[], provider='AgriPulse boundary catalogue',
            attribution='Ranh giới nghiên cứu AgriPulse · GADM', cached=True, fallback_available=False)
    key = (endpoint, query.casefold())
    now = time.monotonic()
    with _LOCK:
        for expired in [k for k, value in _CACHE.items() if value[0] <= now]:
            del _CACHE[expired]
        if key in _CACHE:
            expiry, results = _CACHE[key]
            _CACHE.move_to_end(key)
            return SearchResponse(results=results, cached=True)
        future = _INFLIGHT.get(key)
        owner = future is None
        if owner:
            if len(_INFLIGHT) >= MAX_INFLIGHT:
                raise HTTPException(429, "GEOCODING_BUSY", headers={"Retry-After": "2"})
            future = Future()
            _INFLIGHT[key] = future
    if not owner:
        try:
            return SearchResponse(results=future.result(timeout=11), cached=False)
        except FutureTimeout:
            raise HTTPException(504, "GEOCODING_TIMEOUT") from None
    try:
        results = fetch_places(query, endpoint, agent)
        with _LOCK:
            _CACHE[key] = (time.monotonic() + TTL_SECONDS, results)
            while len(_CACHE) > MAX_CACHE:
                _CACHE.popitem(last=False)
        future.set_result(results)
        return SearchResponse(results=results, cached=False)
    except BaseException as error:
        future.set_exception(error)
        raise
    finally:
        with _LOCK:
            _INFLIGHT.pop(key, None)
