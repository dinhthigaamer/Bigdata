from btl_bigdata.gbfs_simulator.simulator.token_bucket import TokenBucket


class FakeClock:
    def __init__(self): self.t = 0.0
    def __call__(self): return self.t


def test_burst_then_refill():
    clk = FakeClock()
    tb = TokenBucket(capacity=10, refill_per_sec=5, clock=clk)
    assert sum(tb.try_acquire() for _ in range(15)) == 10   # burst tối đa = capacity
    clk.t += 1.0                                            # nạp 5 token
    assert sum(tb.try_acquire() for _ in range(15)) == 5
    clk.t += 100
    assert sum(tb.try_acquire() for _ in range(50)) == 10   # không vượt capacity
