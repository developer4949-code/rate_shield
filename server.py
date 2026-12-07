"""Full-stack HTTP demo for the rate limiter and load balancer."""

import json
import os
import threading
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from rate_limiter import Backend, LoadBalancer, MemoryStore, Shard, ShardRouter, ShardedLimiter


limiter = ShardedLimiter(
    ShardRouter([Shard("redis-a", MemoryStore()), Shard("redis-b", MemoryStore()), Shard("redis-c", MemoryStore())]),
    bucket=(10, 2.0), window=(20, 10.0),
)
balancer = LoadBalancer([Backend("api-1", 2), Backend("api-2", 1), Backend("api-3", 1)])
ROOT = Path(__file__).parent
metrics = {"total": 0, "allowed": 0, "blocked": 0}
metrics_lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path == "/api/check":
            length = int(self.headers.get("Content-Length", "0"))
            try:
                payload = json.loads(self.rfile.read(length) or b"{}")
            except json.JSONDecodeError:
                self.reply(400, {"error": "invalid_json"})
                return
            self.handle_request(str(payload.get("client_id", "anonymous")), int(payload.get("cost", 1)))
            return
        self.reply(404, {"error": "not_found"})

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            self.serve_file("frontend/index.html", "text/html; charset=utf-8")
            return
        if self.path == "/app.js":
            self.serve_file("frontend/app.js", "text/javascript; charset=utf-8")
            return
        if self.path == "/styles.css":
            self.serve_file("frontend/styles.css", "text/css; charset=utf-8")
            return
        if self.path == "/health":
            self.reply(200, {"status": "ok", "service": "shardrate-api"})
            return
        if self.path == "/api/metrics":
            with metrics_lock:
                current = dict(metrics)
            self.reply(200, {
                **current,
                "shards": [{"name": s.name, "healthy": s.healthy} for s in limiter.router.shards],
                "backends": [{"name": b.name, "weight": b.weight, "healthy": b.healthy, "active": b.active_connections} for b in balancer.backends],
                "policies": {"bucket": {"capacity": limiter.bucket_config[0], "refill_per_second": limiter.bucket_config[1]}, "window": {"limit": limiter.window_config[0], "seconds": limiter.window_config[1]}},
            })
            return
        if self.path == "/api/demo":
            self.handle_request(self.headers.get("X-Client-Id", "anonymous"), 1)
            return
        self.reply(404, {"error": "not_found"})

    def handle_request(self, client_id, cost):
        cost = max(1, min(cost, 5))
        with metrics_lock:
            metrics["total"] += 1
        decision = limiter.allow(client_id, cost)
        if not decision.allowed:
            with metrics_lock:
                metrics["blocked"] += 1
            self.reply(429, {"allowed": False, "client_id": client_id, "remaining": decision.remaining, "retry_after": round(decision.retry_after, 2), "reason": decision.reason})
            return
        with metrics_lock:
            metrics["allowed"] += 1
        backend = balancer.request_started()
        try:
            shard = limiter.router.route(client_id)
            self.reply(200, {"allowed": True, "client_id": client_id, "backend": backend.name, "shard": shard.name, "remaining": decision.remaining, "reason": decision.reason})
        finally:
            balancer.request_finished(backend)

    def serve_file(self, relative_path, content_type):
        try:
            body = (ROOT / relative_path).read_bytes()
        except FileNotFoundError:
            self.reply(404, {"error": "asset_not_found"})
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        if status == 429:
            self.send_header("Retry-After", "1")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    print(f"Listening on http://localhost:{port}")
    ThreadingHTTPServer(("localhost", port), Handler).serve_forever()
