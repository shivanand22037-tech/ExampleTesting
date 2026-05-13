from collections import defaultdict
from datetime import datetime, timedelta
import random


class RateLimiter:
    """Token bucket rate limiter with per-key tracking."""

    def __init__(self, capacity, refill_rate):
        self.capacity = capacity
        self.refill_rate = refill_rate  # tokens per second
        self._buckets = {}

    def _get_bucket(self, key):
        now = datetime.now()
        if key not in self._buckets:
            self._buckets[key] = {"tokens": self.capacity, "last_refill": now}
            return self._buckets[key]

        bucket = self._buckets[key]
        elapsed = (now - bucket["last_refill"]).total_seconds()
        bucket["tokens"] = min(self.capacity, bucket["tokens"] + elapsed * self.refill_rate)
        bucket["last_refill"] = now
        return bucket

    def allow(self, key, cost=1):
        bucket = self._get_bucket(key)
        if bucket["tokens"] >= cost:
            bucket["tokens"] -= cost
            return True
        return False

    def retry_after(self, key, cost=1):
        bucket = self._get_bucket(key)
        if bucket["tokens"] >= cost:
            return 0
        deficit = cost - bucket["tokens"]
        return deficit / self.refill_rate


class EventBus:
    """Simple pub/sub event system with wildcard support."""

    def __init__(self):
        self._handlers = defaultdict(list)

    def on(self, event, handler):
        self._handlers[event].append(handler)
        return lambda: self._handlers[event].remove(handler)

    def emit(self, event, *args, **kwargs):
        for handler in self._handlers[event]:
            handler(*args, **kwargs)
        for pattern, handlers in self._handlers.items():
            if pattern.endswith("*") and event.startswith(pattern[:-1]):
                for handler in handlers:
                    handler(*args, **kwargs)


class RetryPolicy:
    """Exponential backoff with jitter."""

    def __init__(self, max_retries=5, base_delay=0.1, max_delay=30.0):
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay

    def delays(self):
        for attempt in range(self.max_retries):
            delay = min(self.base_delay * (2 ** attempt), self.max_delay)
            jitter = random.uniform(0, delay * 0.5)
            yield delay + jitter

    def execute(self, fn, *args, **kwargs):
        last_error = None
        for i, delay in enumerate(self.delays()):
            try:
                return fn(*args, **kwargs)
            except Exception as e:
                last_error = e
                print(f"Attempt {i + 1} failed: {e}, retrying in {delay:.2f}s")
        raise last_error


# --- Demo ---

if __name__ == "__main__":
    limiter = RateLimiter(capacity=5, refill_rate=2)
    bus = EventBus()
    retry = RetryPolicy(max_retries=3, base_delay=0.2)

    bus.on("request.*", lambda key, allowed: print(
        f"  [{key}] {'✓ allowed' if allowed else '✗ denied'}"
    ))

    print("Rate limiter burst test:")
    for i in range(8):
        key = "user:42"
        allowed = limiter.allow(key)
        bus.emit("request.check", key, allowed)

    wait = limiter.retry_after("user:42")
    print(f"\n  Retry after: {wait:.2f}s")

    print("\nRetry policy test:")
    call_count = 0

    def flaky_function():
        global call_count
        call_count += 1
        if call_count < 3:
            raise ConnectionError("server unavailable")
        return "success"

    result = retry.execute(flaky_function)
    print(f"  Result: {result}")
