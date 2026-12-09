"""Concurrent end-to-end load simulator firing synthetic operational events + anomaly spikes."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import random
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import uuid

SOURCES = {
    "checkout-api": ("latency_ms", 45.0, 6.0),
    "payments-api": ("latency_ms", 62.0, 8.0),
    "auth-svc": ("latency_ms", 18.0, 3.5),
    "order-worker": ("queue_depth", 120.0, 15.0),
}
REGIONS = ["us-east-1", "eu-west-1", "ap-south-1"]


def build_event(rng: random.Random, anomaly_rate: float) -> tuple[dict, bool]:
    source = rng.choice(list(SOURCES.keys()))
    event_type, mean, stddev = SOURCES[source]
    is_anomaly = rng.random() < anomaly_rate

    if is_anomaly:
        multiplier = rng.uniform(5.5, 9.0)
        value = round(mean * multiplier, 3)
    else:
        value = round(max(1.0, rng.gauss(mean, stddev)), 3)

    payload = {
        "event_id": f"sim-{uuid.uuid4().hex[:12]}",
        "source": source,
        "event_type": event_type,
        "value": value,
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "attributes": {
            "region": rng.choice(REGIONS),
            "simulated_anomaly": str(is_anomaly).lower(),
        },
    }
    return payload, is_anomaly


def post_event(url: str, payload: dict) -> int:
    data = json.dumps(payload).encode("utf-8")
    req = Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(req, timeout=5.0) as resp:
        return resp.status


def main() -> None:
    parser = argparse.ArgumentParser(description="PulseLedger concurrent event load simulator")
    parser.add_argument("--url", default="http://localhost:8080", help="Ingestor base URL")
    parser.add_argument("--total", type=int, default=400, help="Total synthetic events to fire")
    parser.add_argument("--concurrency", type=int, default=20, help="Number of concurrent sender threads")
    parser.add_argument("--anomaly-rate", type=float, default=0.04, help="Fraction of events injected as spikes")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    args = parser.parse_args()

    endpoint = f"{args.url.rstrip('/')}/api/v1/events"
    rng = random.Random(args.seed)
    events = [build_event(rng, args.anomaly_rate) for _ in range(args.total)]

    accepted = 0
    failed = 0
    injected_anomalies = sum(1 for _, flag in events if flag)

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(post_event, endpoint, payload) for payload, _ in events]
        for fut in as_completed(futures):
            try:
                status = fut.result()
                if 200 <= status < 300:
                    accepted += 1
                else:
                    failed += 1
            except (HTTPError, URLError, TimeoutError) as exc:
                failed += 1
                if failed <= 3:
                    print(f"[warn] request failed: {exc}")

    elapsed = max(0.001, time.perf_counter() - started)
    print(
        f"Sent {args.total} events in {elapsed:.2f}s "
        f"({accepted / elapsed:.1f} req/s) | accepted={accepted} failed={failed} "
        f"injected_anomalies={injected_anomalies}"
    )

    try:
        with urlopen(f"{args.url.rstrip('/')}/metrics", timeout=3.0) as resp:
            metrics = json.loads(resp.read().decode("utf-8"))
        print(f"Live ingestor /metrics: {json.dumps(metrics)}")
    except Exception as exc:
        print(f"[warn] could not fetch /metrics: {exc}")


if __name__ == "__main__":
    main()
