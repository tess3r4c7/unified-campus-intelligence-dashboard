"""Benchmark: end-to-end HTTP latency of the FastAPI serving layer, cache miss vs. cache hit.

Measures what a client actually experiences (HTTP request -> FastAPI -> cache or
Postgres -> JSON response), not just the in-process dict lookup.

  * miss: POST /api/v1/cache/clear, then time one GET (forces a Postgres query)
  * hit : time repeated GETs of the same URL while the entry is cached

Requires the API to be running (docker compose up -d api, or uvicorn on the host).

Usage:
    .\\.venv\\Scripts\\python benchmarks\\api_latency.py --base-url http://localhost:8000
"""
import argparse
import json
import statistics
import time

import httpx

ENDPOINTS = {
    "footfall_hourly": "/api/v1/footfall/hourly?location=Central%20Library%20Main%20Gate",
    "mess_ratings": "/api/v1/mess/ratings?hostel=Rajendra%20Bhawan",
}


def pct(values, p):
    s = sorted(values)
    return round(s[min(len(s) - 1, int(p * (len(s) - 1) + 0.5))], 2)


def summarize(ms):
    return {"n": len(ms), "p50_ms": pct(ms, 0.50), "p95_ms": pct(ms, 0.95), "mean_ms": round(statistics.mean(ms), 2)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--miss-runs", type=int, default=50)
    parser.add_argument("--hit-runs", type=int, default=300)
    args = parser.parse_args()

    report = {"simulated": True, "base_url": args.base_url}
    with httpx.Client(base_url=args.base_url, timeout=10.0) as client:  # keep-alive connection
        client.get("/health").raise_for_status()
        for name, url in ENDPOINTS.items():
            miss, miss_server, hit, hit_server = [], [], [], []
            for _ in range(args.miss_runs):
                client.post("/api/v1/cache/clear")
                t0 = time.perf_counter()
                r = client.get(url)
                miss.append((time.perf_counter() - t0) * 1000)
                body = r.json()
                assert body["cached"] is False
                miss_server.append(body["query_ms"])
            client.get(url)  # warm
            for _ in range(args.hit_runs):
                t0 = time.perf_counter()
                r = client.get(url)
                hit.append((time.perf_counter() - t0) * 1000)
                body = r.json()
                assert body["cached"] is True
                hit_server.append(body["query_ms"])
            report[name] = {
                "rows": body["count"],
                "miss_http": summarize(miss),
                "hit_http": summarize(hit),
                "miss_server_side_p50_ms": pct(miss_server, 0.5),
                "hit_server_side_p50_ms": pct(hit_server, 0.5),
                "http_p50_speedup_x": round(pct(miss, 0.5) / max(pct(hit, 0.5), 0.01), 1),
            }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
