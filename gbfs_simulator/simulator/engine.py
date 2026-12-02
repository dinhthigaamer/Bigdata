"""Lõi mô phỏng: cập nhật động lực học, phát bản tin qua Token Bucket -> Publisher (schema + DLQ)."""
import logging
from collections import deque
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np

from .demand import DemandModel
from .publisher import Publisher
from .scenarios import ScenarioManager
from .stations import build_stations, information_message, status_message
from .token_bucket import TokenBucket
from .vehicles import Fleet
from .weather import Weather

log = logging.getLogger("engine")
REG = ["dry", "light", "moderate", "heavy"]


class Engine:
    def __init__(self, cfg, raw_sink, seed=None):
        self.cfg = cfg
        seed = cfg.get("seed", 42) if seed is None else seed
        self.rng = np.random.default_rng(seed)
        self.pub = Publisher(raw_sink, cfg, rng=np.random.default_rng(seed + 1))
        sim = cfg["simulation"]
        self.tz = ZoneInfo(sim["timezone"])
        midnight = datetime.now(self.tz).replace(hour=0, minute=0, second=0, microsecond=0)
        self.sim_now = midnight.timestamp() + sim["start_hour"] * 3600
        self.ttl = sim["ttl_seconds"]
        self.vttl = cfg.get("vehicles", {}).get("ttl_seconds", 300)
        self.st = build_stations(cfg, self.rng, self.sim_now)
        self.demand = DemandModel(cfg, self.st)
        tb = cfg["token_bucket"]
        self.bucket = TokenBucket(tb["capacity"], tb["refill_per_sec"])
        self.weather = Weather(cfg, self.rng, self.sim_now, self.tz) if cfg.get("weather", {}).get("enabled") else None
        self.fleet = Fleet(cfg, self.rng, self.sim_now) if cfg.get("vehicles", {}).get("enabled") else None
        self.backlog = deque()
        self.outage_of = {}
        self.stats = dict(sent=0, backlog_sent=0, throttled=0, buffered=0, duplicated=0, weather=0, vehicles=0)
        self.scn = ScenarioManager(self, cfg)

    # ---- tiện ích ----
    def local_dt(self):
        return datetime.fromtimestamp(self.sim_now, self.tz)

    def local_hour(self):
        d = self.local_dt()
        return d.hour + d.minute / 60 + d.second / 3600

    # ---- phát dữ liệu ----
    def publish_information(self):
        for i in range(self.st.n):
            self.pub.send("station_info", self.st.ids[i], information_message(self.st, i), self.sim_now)
        log.info("Đã phát station.info cho %d trạm", self.st.n)

    def _dynamics(self, dt, rent_mult, ret_mult):
        st = self.st
        lam_r, lam_t = self.demand.rates(self.local_hour())
        h = dt / 3600
        rents = self.rng.poisson(lam_r * rent_mult * h)
        rents = np.minimum(np.where(st.renting, rents, 0), st.bikes)
        after = st.bikes - rents
        rets = self.rng.poisson(lam_t * ret_mult * h)
        rets = np.minimum(np.where(st.returning, rets, 0), np.maximum(st.max_bikes - after, 0))
        st.bikes = after + rets

    def _pump(self):
        st = self.st
        # 1) trạm mất kết nối: báo cáo vào bộ đệm cục bộ (không tốn token)
        due = np.flatnonzero((st.next_report <= self.sim_now) & st.offline)
        for i in due:
            owner = self.outage_of.get(int(i))
            if owner is not None:
                owner.buffer.append((st.ids[i], status_message(st, i, self.sim_now)))
                self.stats["buffered"] += 1
            st.next_report[i] = self.sim_now + self.ttl
        # 2) bản tin gửi dồn (sau khi nối lại) đi trước; ingested_at = lúc thực sự gửi => đo được độ trễ
        while self.backlog:
            if not self.bucket.try_acquire():
                self.stats["throttled"] += 1
                return
            key, val = self.backlog.popleft()
            self.pub.send("station_status", key, val, self.sim_now)
            self.stats["backlog_sent"] += 1
        # 3) bản tin trực tiếp của trạm, trạm chờ lâu nhất đi trước
        due = np.flatnonzero((st.next_report <= self.sim_now) & ~st.offline)
        due = due[np.argsort(st.next_report[due])]
        for i in due:
            if not self.bucket.try_acquire():
                self.stats["throttled"] += 1
                break
            self.pub.send("station_status", st.ids[i], status_message(st, i, self.sim_now), self.sim_now)
            st.next_report[i] = self.sim_now + self.ttl
            self.stats["sent"] += 1
        # 4) xe tự do đang đậu
        if self.fleet:
            for i in self.fleet.due(self.sim_now):
                if not self.bucket.try_acquire():
                    self.stats["throttled"] += 1
                    break
                self.pub.send("vehicle_status", self.fleet.ids[i], self.fleet.message(i, self.sim_now), self.sim_now)
                self.fleet.next_report[i] = self.sim_now + self.vttl
                self.stats["vehicles"] += 1

    def tick(self, dt_sim):
        self.sim_now += dt_sim
        rm, tm = self.scn.tick(self.sim_now, dt_sim, self.local_hour())
        if self.weather:
            while self.weather.next_obs <= self.sim_now:
                self.pub.send("weather", self.weather.key, self.weather.observe(), self.sim_now)
                self.stats["weather"] += 1
            f = self.weather.demand_factor()
            rm, tm = rm * f, tm * f
        self._dynamics(dt_sim, rm, tm)
        if self.fleet:
            self.fleet.step(self.sim_now, dt_sim, self.local_hour(), rm)
        self._pump()
        self.pub.poll()

    def summary(self):
        s = self.stats
        veh = f" veh_parked={int((~self.fleet.in_use).sum())}" if self.fleet else ""
        return (f"sim={self.local_dt():%H:%M:%S} station={s['sent']} backlog_sent={s['backlog_sent']} "
                f"vehicle={s['vehicles']} weather={s['weather']}"
                f"({REG[self.weather.regime] if self.weather else '-'}) dlq={self.pub.stats['dlq']} "
                f"throttled_ticks={s['throttled']} bikes_total={int(self.st.bikes.sum())}{veh} "
                f"active={self.scn.active_names()}")
