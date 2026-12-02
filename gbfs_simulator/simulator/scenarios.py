"""Kịch bản sự cố: mưa bão, xe tải điều phối, mất kết nối."""
import logging
import math
import queue

import numpy as np

log = logging.getLogger("scenario")


class Scenario:
    name = "base"

    def __init__(self, engine, cfg, now):
        self.e, self.cfg, self.start, self.end = engine, cfg, now, now

    def on_start(self, now): ...
    def on_end(self, now): ...
    def step(self, now): ...
    def multipliers(self): return 1.0, 1.0
    def done(self, now): return now >= self.end


class Storm(Scenario):
    name = "storm"

    def on_start(self, now):
        c, st, rng = self.cfg, self.e.st, self.e.rng
        self.end = now + rng.uniform(*c["duration_minutes"]) * 60
        k = max(1, int(round(c["closed_station_fraction"] * st.n)))
        self.closed = rng.choice(st.n, size=k, replace=False)
        self.prev = (st.renting[self.closed].copy(), st.returning[self.closed].copy())
        st.renting[self.closed] = False
        st.returning[self.closed] = False
        st.next_report[self.closed] = now          # báo cáo ngay trạng thái đóng cửa
        if self.e.weather:
            self.e.weather.forced = True           # thời tiết chuyển sang mưa to, gió mạnh
        log.info("STORM: %d phút, %d trạm ngập/đóng cửa", (self.end - now) / 60, k)

    def on_end(self, now):
        st = self.e.st
        st.renting[self.closed], st.returning[self.closed] = self.prev
        st.next_report[self.closed] = now
        if self.e.weather:
            self.e.weather.forced = False          # mưa giảm dần theo chuỗi Markov
        log.info("STORM kết thúc, mở lại %d trạm", len(self.closed))

    def multipliers(self):
        if self.e.weather:                          # nhu cầu do weather.demand_factor quyết định
            return 1.0, 1.0
        return self.cfg["rent_multiplier"], self.cfg["return_multiplier"]


class Truck(Scenario):
    name = "truck"

    def on_start(self, now):
        c, st = self.cfg, self.e.st
        ok = ~st.offline & st.renting & st.returning
        fill = st.bikes / np.maximum(st.max_bikes, 1)
        order = np.argsort(fill)
        n = c["stops"]
        src = [i for i in order[::-1] if ok[i] and fill[i] >= c["full_threshold"]][:n]
        dst = [i for i in order if ok[i] and fill[i] <= c["empty_threshold"]][:n]
        self.route = [("pick", int(i)) for i in src] + [("drop", int(i)) for i in dst]
        self.load = 0
        self.next_stop = now
        log.info("TRUCK: %d điểm lấy xe, %d điểm đổ xe", len(src), len(dst))

    def step(self, now):
        c, st, rng = self.cfg, self.e.st, self.e.rng
        while self.route and now >= self.next_stop:
            kind, i = self.route.pop(0)
            if kind == "pick":
                take = int(min(c["bikes_per_stop"], st.bikes[i], c["truck_capacity"] - self.load))
                st.bikes[i] -= take
                self.load += take
                log.info("  truck lấy %d xe tại %s (còn %d)", take, st.ids[i], st.bikes[i])
            else:
                space = int(st.max_bikes[i] - st.bikes[i])
                give = int(min(self.load, space, 2 * c["bikes_per_stop"]))
                st.bikes[i] += give
                self.load -= give
                log.info("  truck đổ %d xe tại %s (giờ %d)", give, st.ids[i], st.bikes[i])
            st.next_report[i] = now                 # bước nhảy hiện ngay trong feed
            self.next_stop = now + rng.uniform(*c["minutes_between_stops"]) * 60

    def on_end(self, now):
        if self.load:
            log.info("TRUCK về kho, còn %d xe chưa đổ", self.load)

    def done(self, now):
        return not self.route


class Outage(Scenario):
    name = "outage"

    def on_start(self, now):
        c, st, rng = self.cfg, self.e.st, self.e.rng
        self.end = now + rng.uniform(*c["duration_minutes"]) * 60
        pool = np.flatnonzero(~st.offline)
        k = max(1, int(round(c["station_fraction"] * st.n)))
        self.idx = rng.choice(pool, size=min(k, len(pool)), replace=False)
        st.offline[self.idx] = True
        self.buffer = []
        for i in self.idx:
            self.e.outage_of[int(i)] = self
        log.info("OUTAGE: %d trạm mất kết nối trong %.0f phút", len(self.idx), (self.end - now) / 60)

    def on_end(self, now):
        c, st, rng = self.cfg, self.e.st, self.e.rng
        st.offline[self.idx] = False
        for i in self.idx:
            self.e.outage_of.pop(int(i), None)
        st.next_report[self.idx] = now
        msgs, dups = list(self.buffer), []
        if c["replay"]:
            dups = [m for m in msgs if rng.random() < c["duplicate_prob"]]
            msgs += dups
            if c["shuffle"]:
                order = rng.permutation(len(msgs))
                msgs = [msgs[j] for j in order]
            self.e.backlog.extend(msgs)
            self.e.stats["duplicated"] += len(dups)
        log.info("OUTAGE kết thúc: gửi dồn %d bản tin (%d trùng)", len(msgs), len(dups))


REGISTRY = {"storm": Storm, "truck": Truck, "outage": Outage}


class ScenarioManager:
    def __init__(self, engine, cfg):
        self.e = engine
        self.cfg = cfg["scenarios"]
        self.active = []
        self.manual = queue.Queue()
        self._last_hour = None

    def trigger(self, name):
        self.manual.put(name)

    def active_names(self):
        return [s.name for s in self.active]

    def _start(self, name, now):
        if name not in REGISTRY:
            log.warning("Kịch bản không tồn tại: %s", name)
            return
        if name in self.active_names():
            log.info("Kịch bản %s đang chạy, bỏ qua", name)
            return
        sc = REGISTRY[name](self.e, self.cfg[name], now)
        sc.on_start(now)
        self.active.append(sc)

    def _crossed(self, h, cur):
        last = self._last_hour
        if last is None:
            return False
        return last < h <= cur if cur >= last else (h > last or h <= cur)

    def tick(self, now, dt, local_hour):
        while not self.manual.empty():
            self._start(self.manual.get_nowait(), now)
        for name, c in self.cfg.items():
            auto = c.get("auto", {})
            p = auto.get("prob_per_sim_hour", 0)
            if p > 0 and self.e.rng.random() < 1 - math.exp(-p * dt / 3600):
                self._start(name, now)
            for h in auto.get("schedule_hours", []):
                if self._crossed(h, local_hour):
                    self._start(name, now)
        self._last_hour = local_hour

        rm = tm = 1.0
        for sc in list(self.active):
            sc.step(now)
            if sc.done(now):
                sc.on_end(now)
                self.active.remove(sc)
            else:
                a, b = sc.multipliers()
                rm, tm = rm * a, tm * b
        return rm, tm
