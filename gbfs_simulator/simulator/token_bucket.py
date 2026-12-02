"""Token Bucket: cho phép burst tới `capacity`, tốc độ trung bình = `refill_per_sec`."""
import threading
import time


class TokenBucket:
    def __init__(self, capacity, refill_per_sec, clock=time.monotonic):
        self.capacity = float(capacity)
        self.rate = float(refill_per_sec)
        self._clock = clock
        self.tokens = float(capacity)
        self._last = clock()
        self._lock = threading.Lock()

    def _refill(self):
        now = self._clock()
        self.tokens = min(self.capacity, self.tokens + (now - self._last) * self.rate)
        self._last = now

    def try_acquire(self, n=1):
        with self._lock:
            self._refill()
            if self.tokens >= n:
                self.tokens -= n
                return True
            return False

    def acquire(self, n=1, timeout=None):
        """Chặn tới khi có đủ token (hoặc hết timeout). Trả về True nếu lấy được."""
        deadline = None if timeout is None else self._clock() + timeout
        while not self.try_acquire(n):
            if deadline is not None and self._clock() >= deadline:
                return False
            time.sleep(max(n / self.rate, 0.001))
        return True
