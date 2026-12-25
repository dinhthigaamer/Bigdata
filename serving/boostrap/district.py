"""Gán quận (borough) cho trạm xe ở khu vực New York.

Thứ tự ưu tiên:
1. Tên trạm có tiền tố "[Bronx] ...", "[Queens] ..." (Lime) -> dùng luôn.
2. region_id của Citi Bike (lyft_nyc): 70 = Jersey City, 311 = Hoboken.
3. Tọa độ: so với các đường ranh giới gần đúng (sông Hudson, East River, Harlem River,
   Newtown Creek). Đủ dùng cho thống kê theo quận; trạm sát ranh giới có thể bị gán nhầm.
"""
from __future__ import annotations

import re
from bisect import bisect_left
from typing import Optional

from common.virtual_station import LIME_BRONX_LAT_SPLIT, VEO_SYSTEM_DISTRICT

BOROUGHS = ("Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island")
REGION_DISTRICT = {"70": "Jersey City", "311": "Hoboken"}
UNKNOWN = "Không rõ"

_PREFIX = re.compile(r"^\s*\[([^\]]+)\]")

# (lat, lon) theo lat tăng dần. Đường giữa sông Hudson: phía tây là New Jersey.
_HUDSON = [(40.68, -74.035), (40.70, -74.025), (40.73, -74.020), (40.76, -74.008),
           (40.79, -73.987), (40.82, -73.965), (40.85, -73.950), (40.92, -73.915)]
# East River + Harlem River: phía tây là Manhattan.
_EAST = [(40.698, -74.010), (40.706, -73.997), (40.710, -73.983), (40.715, -73.976),
         (40.725, -73.972), (40.740, -73.972), (40.750, -73.965), (40.760, -73.955),
         (40.770, -73.945), (40.780, -73.938), (40.795, -73.930), (40.810, -73.933),
         (40.830, -73.934), (40.850, -73.925), (40.870, -73.912), (40.880, -73.905)]
# Newtown Creek và ranh giới Brooklyn/Queens: phía đông là Queens.
_BK_QN = [(40.640, -73.858), (40.660, -73.862), (40.678, -73.868), (40.683, -73.880),
          (40.690, -73.893), (40.700, -73.900), (40.712, -73.910), (40.720, -73.925),
          (40.727, -73.940), (40.739, -73.962)]

MANHATTAN_LAT = (40.698, 40.880)
BRONX_SOUTH_LAT = 40.798
NYC_BBOX = (40.49, 40.93, -74.27, -73.68)  # lat_min, lat_max, lon_min, lon_max


def _interp(line: list[tuple[float, float]], lat: float) -> float:
    """Kinh độ của đường ranh giới tại vĩ độ `lat` (nội suy tuyến tính, ngoài khoảng thì giữ đầu mút)."""
    lats = [p[0] for p in line]
    if lat <= lats[0]:
        return line[0][1]
    if lat >= lats[-1]:
        return line[-1][1]
    i = bisect_left(lats, lat)
    (la0, lo0), (la1, lo1) = line[i - 1], line[i]
    return lo0 + (lo1 - lo0) * (lat - la0) / (la1 - la0)


def district_from_coords(lat: Optional[float], lon: Optional[float]) -> str:
    if lat is None or lon is None:
        return UNKNOWN
    lat_min, lat_max, lon_min, lon_max = NYC_BBOX
    if not (lat_min <= lat <= lat_max and lon_min <= lon <= lon_max):
        return UNKNOWN
    # New Jersey: phía tây sông Hudson, hoặc Bayonne/Jersey City phía tây vịnh Upper Bay
    if lat >= 40.69 and lon < _interp(_HUDSON, lat):
        return "New Jersey"
    if 40.645 <= lat < 40.69 and lon < -74.045:
        return "New Jersey"
    if lat < 40.65 and lon < -74.05:
        return "Staten Island"
    if MANHATTAN_LAT[0] <= lat <= MANHATTAN_LAT[1] and lon < _interp(_EAST, lat):
        return "Manhattan"
    if lat >= BRONX_SOUTH_LAT:
        return "Bronx"
    if lat > _BK_QN[-1][0]:
        return "Queens"
    return "Queens" if lon > _interp(_BK_QN, lat) else "Brooklyn"


def resolve_district(name: Optional[str], region_id: Optional[str],
                     lat: Optional[float], lon: Optional[float],
                     system_id: Optional[str] = None) -> tuple[str, str]:
    """Trả về (district, nguồn): nguồn là 'name', 'region' hoặc 'coords'."""
    if system_id in VEO_SYSTEM_DISTRICT:
        return VEO_SYSTEM_DISTRICT[system_id], "system_id"
    m = _PREFIX.match(name or "")
    if m:
        label = m.group(1).strip()
        for b in BOROUGHS:
            if label.lower() == b.lower():
                return b, "name"
    if system_id == "lime_new_york" and lat is not None:
        return ("Bronx" if lat >= LIME_BRONX_LAT_SPLIT else "Queens"), "lime_lat"
    if region_id is not None and str(region_id) in REGION_DISTRICT:
        return REGION_DISTRICT[str(region_id)], "region"
    return district_from_coords(lat, lon), "coords"
