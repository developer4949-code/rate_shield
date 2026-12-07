import unittest

from rate_limiter import Backend, LoadBalancer, MemoryStore, Shard, ShardRouter, ShardedLimiter, SlidingWindowCounter, TokenBucket


class FakeClock:
    def __init__(self): self.now = 0.0
    def __call__(self): return self.now
    def advance(self, seconds): self.now += seconds


class RateLimiterTests(unittest.TestCase):
    def test_bucket_allows_burst_then_refills(self):
        clock = FakeClock(); bucket = TokenBucket(2, 1, clock)
        self.assertTrue(bucket.allow().allowed); self.assertTrue(bucket.allow().allowed)
        self.assertFalse(bucket.allow().allowed)
        clock.advance(1); self.assertTrue(bucket.allow().allowed)

    def test_sliding_window_expires_old_events(self):
        clock = FakeClock(); window = SlidingWindowCounter(2, 10, clock)
        self.assertTrue(window.allow().allowed); self.assertTrue(window.allow().allowed)
        self.assertFalse(window.allow().allowed)
        clock.advance(10); self.assertTrue(window.allow().allowed)

    def test_rendezvous_route_is_stable(self):
        router = ShardRouter([Shard("a", MemoryStore()), Shard("b", MemoryStore())])
        self.assertEqual(router.route("client-42").name, router.route("client-42").name)

    def test_sharded_limiter_combines_policies(self):
        clock = FakeClock(); router = ShardRouter([Shard("a", MemoryStore())])
        limiter = ShardedLimiter(router, (2, 1), (2, 60), clock)
        self.assertTrue(limiter.allow("u").allowed); self.assertTrue(limiter.allow("u").allowed)
        self.assertFalse(limiter.allow("u").allowed)

    def test_weighted_least_connections_prefers_capacity(self):
        one, two = Backend("one", 1, active_connections=1), Backend("two", 2, active_connections=1)
        self.assertEqual(LoadBalancer([one, two]).choose().name, "two")


if __name__ == "__main__": unittest.main()
