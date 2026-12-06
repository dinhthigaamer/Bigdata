"""Đội xe tự do (free-floating) -> vehicle.status. Xe đang chạy không có trong feed; đậu xong mới báo."""
import math

import numpy as np

from .demand import intensity


class Fleet:
    def __init__(self, cfg, rng, sim_start):
        v = cfg["vehicles"]
        self.v, self.rng = v, rng
        n = v["num_vehicles"]
        self.n = n
        lat0, lon0 = cfg["city"]["center_lat"], cfg["city"]["center_lon"]
        self.lat0 = lat0
        r = np.abs(rng.normal(0, v["radius_km"] / 2, n))
        a = rng.uniform(0, 2 * math.pi, n)
        self.lat = lat0 + r * np.sin(a) / 111.32
        self.lon = lon0 + r * np.cos(a) / (111.32 * math.cos(math.radians(lat0)))
        self.ids = [f"veh_{i:04d}" for i in range(n)]
        self.range = rng.uniform(*v["initial_range_m"], n)
        self.in_use = np.zeros(n, dtype=bool)
        self.disabled = np.zeros(n, dtype=bool)
        self.trip_end = np.zeros(n)
        self.trip_m = np.zeros(n)
        self.dest_lat = self.lat.copy()
        self.dest_lon = self.lon.copy()
        self.fix_at = np.full(n, np.inf)
        self.next_report = sim_start + rng.uniform(0, v["ttl_seconds"], n)
        self.profile = cfg["zones"][v["profile_zone"]]["rent"]

    def step(self, now, dt, hour, mult):
        v, rng = self.v, self.rng
        # 1) chuyến đi kết thúc: xe đậu ở điểm đến, trừ pin, có thể hỏng hoặc hết pin
        ended = np.flatnonzero(self.in_use & (self.trip_end <= now))
        for i in ended:
            self.in_use[i] = False
            self.lat[i], self.lon[i] = self.dest_lat[i], self.dest_lon[i]
            self.range[i] = max(0.0, self.range[i] - self.trip_m[i])
            if self.range[i] < v["low_range_m"] or rng.random() < v["breakdown_prob_per_trip"]:
                self.disabled[i] = True
                self.fix_at[i] = now + rng.uniform(*v["recharge_minutes"]) * 60
            self.next_report[i] = now
        # 2) xe được sạc/sửa xong
        fixed = np.flatnonzero(self.disabled & (self.fix_at <= now))
        for i in fixed:
            self.disabled[i] = False
            self.fix_at[i] = np.inf
            self.range[i] = rng.uniform(*v["initial_range_m"])
            self.next_report[i] = now
        # 3) chuyến mới: Poisson theo giờ, nhân hệ số kịch bản/thời tiết
        lam = intensity(hour, self.profile) * v["rent_rate_scale"] * mult
        p = 1.0 - math.exp(-lam * dt / 3600.0)
        idle = ~self.in_use & ~self.disabled
        starts = np.flatnonzero(idle & (rng.random(self.n) < p))
        if len(starts):
            lo, hi = v["trip_km"]
            dist_km = np.clip(rng.exponential(2.0, len(starts)), lo, hi)
            bearing = rng.uniform(0, 2 * math.pi, len(starts))
            self.dest_lat[starts] = self.lat[starts] + dist_km * np.cos(bearing) / 111.32
            self.dest_lon[starts] = self.lon[starts] + dist_km * np.sin(bearing) / (
                111.32 * math.cos(math.radians(self.lat0)))
            self.trip_m[starts] = dist_km * 1000
            self.trip_end[starts] = now + dist_km / v["speed_kmh"] * 3600
            self.in_use[starts] = True

    def due(self, now):
        idx = np.flatnonzero((self.next_report <= now) & ~self.in_use)
        return idx[np.argsort(self.next_report[idx])]

    def message(self, i, now):
        return {
            "vehicle_id": self.ids[i],
            "lat": round(float(self.lat[i]), 6), "lon": round(float(self.lon[i]), 6),
            "is_reserved": False, "is_disabled": bool(self.disabled[i]),
            "vehicle_type_id": self.v["vehicle_type_id"],
            "current_range_meters": int(self.range[i]),
            "last_reported": int(now),
        }
