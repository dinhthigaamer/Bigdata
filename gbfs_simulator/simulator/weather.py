"""Sinh thời tiết theo định dạng Open-Meteo `minutely_15` (mỗi message = 1 bản ghi 15 phút).

- Mưa: chuỗi Markov 4 trạng thái (dry/light/moderate/heavy) mỗi bước 15 phút.
- Nhiệt độ, độ ẩm, gió: quá trình hồi quy về mục tiêu phụ thuộc giờ trong ngày và trạng thái mưa.
- Kịch bản storm ép trạng thái heavy + gió mạnh (xem scenarios.Storm).
- demand_factor(): hệ số nhu cầu thuê/trả xe theo thời tiết hiện tại.
"""
import math
from datetime import datetime, timezone

REGIMES = ["dry", "light", "moderate", "heavy"]


class Weather:
    def __init__(self, cfg, rng, sim_start, tz):
        self.c = cfg["weather"]
        self.rng, self.tz = rng, tz
        self.lat, self.lon = cfg["city"]["center_lat"], cfg["city"]["center_lon"]
        self.key = f"{self.lat:.3f},{self.lon:.3f}"
        self.step_s = self.c["interval_minutes"] * 60
        self.next_obs = math.ceil(sim_start / self.step_s) * self.step_s
        self.regime = REGIMES.index(self.c.get("initial_regime", "dry"))
        self.forced = False
        self.snow = False
        self.temp = self._temp_target(sim_start)
        self.hum = 72.0
        self.wind = 10.0
        self.dir = float(rng.uniform(0, 360))
        self.last = {}

    def _temp_target(self, t):
        h = datetime.fromtimestamp(t, self.tz)
        hour = h.hour + h.minute / 60
        return self.c["temp_mean_c"] + self.c["temp_amp_c"] * math.cos(2 * math.pi * (hour - 14) / 24)

    def _transition(self):
        if self.forced:
            self.regime = 3
        else:
            self.regime = int(self.rng.choice(4, p=self.c["transition"][self.regime]))

    def observe(self):
        """Sinh bản ghi cho mốc next_obs rồi tiến mốc kế tiếp."""
        c, rng, t = self.c, self.rng, self.next_obs
        self.next_obs += self.step_s
        self._transition()
        reg, storm = self.regime, self.forced

        target = self._temp_target(t) - (2.0 if storm else 0.0) - (0.0, 0.3, 0.6, 1.0)[reg]
        self.temp += 0.15 * (target - self.temp) + rng.normal(0, 0.08)
        self.snow = reg > 0 and self.temp <= c["snow_threshold_c"]

        self.hum += 0.3 * ((72, 90, 95, 97)[reg] - self.hum) + rng.normal(0, 1.0)
        self.hum = min(100.0, max(30.0, self.hum))

        wind_target = 45.0 if storm else (10, 12, 15, 22)[reg]
        self.wind = max(0.0, self.wind + 0.25 * (wind_target - self.wind) + rng.normal(0, 2.5))
        gust = self.wind * rng.uniform(1.4, 2.6)
        self.dir = (self.dir + rng.normal(0, 15)) % 360

        precip = 0.0
        if reg > 0:
            lo, hi = c["precip_mm_ranges"][REGIMES[reg]]
            precip = rng.uniform(lo, hi) * (1.5 if storm else 1.0)
        precip = round(precip, 1)
        snowfall = round(precip * 0.7, 1) if self.snow else 0.0
        rain = 0.0 if self.snow else precip

        vlo, vhi = c["visibility_m_ranges"][REGIMES[reg]]
        visibility = round(rng.uniform(vlo, vhi), -2)

        if reg == 0:
            code = int(rng.choice([0, 1, 2, 3], p=[0.2, 0.2, 0.2, 0.4]))
        elif self.snow:
            code = (0, 71, 73, 75)[reg]
        elif storm and rng.random() < 0.3:
            code = 95
        else:
            code = {1: [51, 61], 2: [53, 63], 3: [55, 65]}[reg][int(rng.integers(0, 2))]

        msg = {
            "latitude": self.lat, "longitude": self.lon,
            "time": datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M"),
            "interval": self.step_s,
            "temperature_2m": round(self.temp, 1),
            "relative_humidity_2m": int(round(self.hum)),
            "precipitation": precip, "rain": rain, "snowfall": snowfall,
            "wind_speed_10m": round(self.wind, 1),
            "wind_direction_10m": int(self.dir),
            "wind_gusts_10m": round(gust, 1),
            "visibility": visibility,
            "weather_code": code,
        }
        self.last = msg
        return msg

    def demand_factor(self):
        f = self.c["demand_factor"]
        key = "snow" if (self.snow and self.regime > 0) else REGIMES[self.regime]
        v = f[key]
        if self.wind > self.c["wind_threshold_kmh"]:
            v *= self.c["wind_factor"]
        return v
