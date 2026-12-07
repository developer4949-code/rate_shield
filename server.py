"""Small HTTP demo for the rate limiter and load balancer."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from rate_limiter import Backend, LoadBalancer, MemoryStore, Shard, ShardRouter, ShardedLimiter


limiter = ShardedLimiter(
    ShardRouter([Shard("redis-a", MemoryStore()), Shard("redis-b", MemoryStore()), Shard("redis-c", MemoryStore())]),
    bucket=(10, 2.0), window=(20, 10.0),
)
balancer = LoadBalancer([Backend("api-1", 2), Backend("api-2", 1), Backend("api-3", 1)])


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self.reply(200, {"status": "ok", "shards": [s.name for s in limiter.router.shards]})
            return
        client_id = self.headers.get("X-Client-Id", "anonymous")
        decision = limiter.allow(client_id)
        if not decision.allowed:
            self.send_response(429)
            self.send_header("Retry-After", str(max(1, round(decision.retry_after))))
            self.end_headers()
            self.wfile.write(json.dumps({"error": "rate_limited", "reason": decision.reason}).encode())
            return
        backend = balancer.request_started()
        try:
            self.reply(200, {"message": "request accepted", "backend": backend.name, "remaining": decision.remaining})
        finally:
            balancer.request_finished(backend)

    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    print("Listening on http://localhost:8080")
    ThreadingHTTPServer(("localhost", 8080), Handler).serve_forever()
