"""Poisson không thuần nhất: lambda theo giờ, hai đỉnh sáng/chiều, khác nhau theo loại khu."""
import numpy as np


def gauss(h, mu, sigma):
    return np.exp(-0.5 * ((h - mu) / sigma) ** 2)


def intensity(hour, prof):
    v = prof["base"]
    for p in prof["peaks"]:
        v += p["amp"] * gauss(hour, p["hour"], p["sigma"])
    return v


class DemandModel:
    def __init__(self, cfg, st):
        self.st = st
        self.zones = [cfg["zones"][z] for z in st.zone_names]

    def rates(self, hour):
        """Trả về (lambda_thuê, lambda_trả) theo lượt/giờ cho từng trạm."""
        rent = np.array([intensity(hour, z["rent"]) for z in self.zones])
        ret = np.array([intensity(hour, z["return"]) for z in self.zones])
        return rent[self.st.zone] * self.st.scale, ret[self.st.zone] * self.st.scale
