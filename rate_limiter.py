"""Core algorithms for a distributed rate limiter and load balancer."""

from __future__ import annotations

import hashlib
import math
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Protocol, Tuple


class Store(Protocol):
    def get(self, key: str): ...
    def set(self, key: str, value, ttl_seconds: float): ...
    def delete(self, key: str): ...


class MemoryStore:
    """Thread-safe Redis-shaped store used by the demo and tests."""

    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._data: Dict[str, Tuple[object, float]] = {}
        self._lock = threading.RLock()

    def get(self, key):
        with self._lock:
            item = self._data.get(key)
            if item is None:
                return None
            value, expires_at = item
            if expires_at <= self._clock():
                self._data.pop(key, None)
                return None
            return value

    def set(self, key, value, ttl_seconds):
        with self._lock:
            self._data[key] = (value, self._clock() + ttl_seconds)

    def delete(self, key):
        with self._lock:
            self._data.pop(key, None)


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: int
    retry_after: float = 0.0
    reason: str = "allowed"


class TokenBucket:
    """A token bucket with fractional refill and bounded burst capacity."""

    def __init__(self, capacity: int, refill_per_second: float, clock=time.monotonic):
        if capacity <= 0 or refill_per_second <= 0:
            raise ValueError("capacity and refill_per_second must be positive")
        self.capacity = capacity
        self.refill_per_second = refill_per_second
        self.clock = clock
        self.tokens = float(capacity)
        self.updated_at = clock()

    def allow(self, cost: int = 1) -> Decision:
        now = self.clock()
        self.tokens = min(self.capacity, self.tokens + (now - self.updated_at) * self.refill_per_second)
        self.updated_at = now
        if cost <= 0:
            raise ValueError("cost must be positive")
        if self.tokens >= cost:
            self.tokens -= cost
            return Decision(True, math.floor(self.tokens), reason="allowed")
        wait = (cost - self.tokens) / self.refill_per_second
        return Decision(False, math.floor(self.tokens), wait, "token_bucket")


class SlidingWindowCounter:
    """Exact rolling-window counter; production Redis should use a Lua script."""

    def __init__(self, limit: int, window_seconds: float, clock=time.monotonic):
        if limit <= 0 or window_seconds <= 0:
            raise ValueError("limit and window_seconds must be positive")
        self.limit = limit
        self.window_seconds = window_seconds
        self.clock = clock
        self.events = deque()

    def allow(self, cost: int = 1) -> Decision:
        if cost <= 0:
            raise ValueError("cost must be positive")
        now = self.clock()
        cutoff = now - self.window_seconds
        while self.events and self.events[0] <= cutoff:
            self.events.popleft()
        if len(self.events) + cost > self.limit:
            retry = max(0.0, self.events[0] + self.window_seconds - now) if self.events else self.window_seconds
            return Decision(False, max(0, self.limit - len(self.events)), retry, "sliding_window")
        for _ in range(cost):
            self.events.append(now)
        return Decision(True, self.limit - len(self.events), reason="allowed")


@dataclass
class Shard:
    name: str
    store: Store
    healthy: bool = True


class ShardRouter:
    """Rendezvous hashing minimizes key movement when shards change."""

    def __init__(self, shards: Iterable[Shard]):
        self.shards = list(shards)
        if not self.shards:
            raise ValueError("at least one shard is required")

    def route(self, key: str) -> Shard:
        healthy = [s for s in self.shards if s.healthy]
        candidates = healthy or self.shards
        return max(candidates, key=lambda s: hashlib.sha256(f"{key}:{s.name}".encode()).digest())


class ShardedLimiter:
    def __init__(self, router: ShardRouter, bucket: Tuple[int, float], window: Tuple[int, float], clock=time.monotonic):
        self.router = router
        self.bucket_config = bucket
        self.window_config = window
        self.clock = clock
        self._local: Dict[Tuple[str, str], Tuple[TokenBucket, SlidingWindowCounter]] = {}
        self._lock = threading.Lock()

    def allow(self, client_id: str, cost: int = 1) -> Decision:
        shard = self.router.route(client_id)
        key = (shard.name, client_id)
        with self._lock:
            pair = self._local.get(key)
            if pair is None:
                pair = (TokenBucket(*self.bucket_config, clock=self.clock), SlidingWindowCounter(*self.window_config, clock=self.clock))
                self._local[key] = pair
            bucket, window = pair
            token = bucket.allow(cost)
            if not token.allowed:
                return token
            rolling = window.allow(cost)
            if not rolling.allowed:
                return rolling
            return Decision(True, min(token.remaining, rolling.remaining))


@dataclass
class Backend:
    name: str
    weight: int = 1
    healthy: bool = True
    active_connections: int = 0


class LoadBalancer:
    def __init__(self, backends: Iterable[Backend]):
        self.backends = list(backends)
        if not self.backends:
            raise ValueError("at least one backend is required")

    def choose(self) -> Backend:
        healthy = [b for b in self.backends if b.healthy and b.weight > 0]
        if not healthy:
            raise RuntimeError("no healthy backends")
        return min(healthy, key=lambda b: (b.active_connections / b.weight, b.active_connections, b.name))

    def request_started(self) -> Backend:
        backend = self.choose()
        backend.active_connections += 1
        return backend

    @staticmethod
    def request_finished(backend: Backend):
        backend.active_connections = max(0, backend.active_connections - 1)
