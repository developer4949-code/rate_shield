# Distributed Token Bucket Rate Limiter

A dependency-free reference project for **rate limiting + load balancing**:

- per-client token bucket enforcement for burst tolerance;
- sliding-window counters for a strict rolling-window policy;
- rendezvous-hashed Redis shard selection with graceful failover;
- weighted least-connections load balancing;
- a small HTTP demo and a standard-library test suite.

## Run

```powershell
python -m unittest discover -s tests -v
python server.py
```

Then open `http://localhost:8080/` for the dashboard, or call
`http://localhost:8080/health` and `http://localhost:8080/api/demo` directly.

The dashboard is a small vanilla-JS frontend served by the Python backend. It
provides a live request simulator and polls `/api/metrics` to show shard health,
rate-limit totals, and backend routing state.

The default server uses an in-memory Redis-compatible store, which makes the
demo runnable without infrastructure. In production, replace `MemoryStore`
with a Redis adapter that executes the same atomic operations (the shard
router and failover behavior are already modeled).

## Design

`rate_limiter.py` contains the domain primitives. `ShardedLimiter` routes a
client consistently to one shard, applies both policies, and exposes retry
metadata. `LoadBalancer` chooses a healthy backend using weighted least
connections, keeping rate limiting independent from request routing.

This is an educational implementation, not a drop-in security boundary:
production Redis operations must be atomic (Lua/MULTI-EXEC), clocks should be
monotonic where possible, and metrics/authentication should be added at the
edge.
