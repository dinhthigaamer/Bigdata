"""Sinh danh sách trạm (station_information) và trạng thái ban đầu dạng mảng numpy."""
import math
from dataclasses import dataclass

import numpy as np


@dataclass
class Stations:
    ids: list
    names: list
    lat: np.ndarray
    lon: np.ndarray
    capacity: np.ndarray
    zone: np.ndarray            # chỉ số vào zone_names
    zone_names: list
    scale: np.ndarray           # hệ số nhu cầu riêng từng trạm
    bikes: np.ndarray           # xe dùng được
    bikes_disabled: np.ndarray
    renting: np.ndarray
    returning: np.ndarray
    offline: np.ndarray
    next_report: np.ndarray     # thời điểm mô phỏng (epoch) tới lượt báo cáo

    @property
    def n(self):
        return len(self.ids)

    @property
    def max_bikes(self):
        return self.capacity - self.bikes_disabled


def build_stations(cfg, rng, sim_start):
    sim = cfg["simulation"]
    zones = cfg["zones"]
    n = sim["num_stations"]
    zone_names = list(zones.keys())

    shares = np.array([zones[z]["share"] for z in zone_names], dtype=float)
    counts = np.floor(shares / shares.sum() * n).astype(int)
    counts[0] += n - counts.sum()
    zone = np.concatenate([np.full(c, i) for i, c in enumerate(counts)])
    rng.shuffle(zone)

    lat0, lon0 = cfg["city"]["center_lat"], cfg["city"]["center_lon"]
    lat = np.zeros(n)
    lon = np.zeros(n)
    capacity = rng.integers(sim["capacity_range"][0], sim["capacity_range"][1] + 1, size=n)
    bikes_disabled = rng.integers(0, sim["disabled_bikes_max"] + 1, size=n)
    bikes_disabled = np.minimum(bikes_disabled, capacity // 4)
    bikes = np.zeros(n, dtype=int)

    for i in range(n):
        z = zones[zone_names[zone[i]]]
        r = rng.uniform(*z["radius_km"])
        a = rng.uniform(0, 2 * math.pi)
        lat[i] = lat0 + r * math.sin(a) / 111.32
        lon[i] = lon0 + r * math.cos(a) / (111.32 * math.cos(math.radians(lat0)))
        fill = rng.uniform(*z["initial_fill"])
        bikes[i] = int(round(fill * (capacity[i] - bikes_disabled[i])))

    ttl = sim["ttl_seconds"]
    return Stations(
        ids=[f"st_{i:04d}" for i in range(n)],
        names=[f"Station {i:04d} ({zone_names[zone[i]]})" for i in range(n)],
        lat=lat, lon=lon, capacity=capacity, zone=zone, zone_names=zone_names,
        scale=rng.lognormal(0.0, 0.3, size=n),
        bikes=bikes, bikes_disabled=bikes_disabled,
        renting=np.ones(n, dtype=bool), returning=np.ones(n, dtype=bool),
        offline=np.zeros(n, dtype=bool),
        next_report=sim_start + rng.uniform(0, ttl, size=n),   # lệch pha để không báo cùng lúc
    )


def information_message(st, i):
    return {
        "station_id": st.ids[i],
        "name": st.names[i],
        "lat": round(float(st.lat[i]), 6),
        "lon": round(float(st.lon[i]), 6),
        "capacity": int(st.capacity[i]),
        "region_id": st.zone_names[st.zone[i]],
    }


def status_message(st, i, ts):
    cap, b, bd = int(st.capacity[i]), int(st.bikes[i]), int(st.bikes_disabled[i])
    return {
        "station_id": st.ids[i],
        "num_bikes_available": b,
        "num_bikes_disabled": bd,
        "num_docks_available": max(cap - b - bd, 0),
        "num_docks_disabled": 0,
        "is_installed": True,
        "is_renting": bool(st.renting[i]),
        "is_returning": bool(st.returning[i]),
        "last_reported": int(ts),
    }
