from __future__ import annotations

import argparse
import asyncio
import json
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import numpy as np


@dataclass(frozen=True, slots=True)
class PhaseReport:
    phase: str
    requests: int
    succeeded: int
    failed: int
    total_events: int
    wall_seconds: float
    requests_per_sec: float
    events_per_sec: float
    avg_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


def _summarize_phase(
    *,
    phase: str,
    latencies_ms: list[float],
    failed: int,
    total_events: int,
    wall_seconds: float,
) -> PhaseReport:
    succeeded = len(latencies_ms)
    total_requests = succeeded + failed
    if latencies_ms:
        arr = np.asarray(latencies_ms, dtype=np.float64)
        p50, p95, p99 = np.percentile(arr, [50.0, 95.0, 99.0])
        avg_ms = float(np.mean(arr))
        max_ms = float(np.max(arr))
    else:
        p50 = p95 = p99 = avg_ms = max_ms = 0.0

    safe_wall = max(wall_seconds, 1e-9)
    return PhaseReport(
        phase=phase,
        requests=total_requests,
        succeeded=succeeded,
        failed=failed,
        total_events=total_events,
        wall_seconds=round(wall_seconds, 3),
        requests_per_sec=round(succeeded / safe_wall, 2),
        events_per_sec=round(total_events / safe_wall, 2),
        avg_ms=round(avg_ms, 2),
        p50_ms=round(float(p50), 2),
        p95_ms=round(float(p95), 2),
        p99_ms=round(float(p99), 2),
        max_ms=round(max_ms, 2),
    )


def _generate_batch_payload(
    *,
    run_id: str,
    batch_idx: int,
    batch_size: int,
    metric_name: str,
    source: str,
    base_time: datetime,
    anomaly_rate: float,
    rng: np.random.Generator,
) -> dict[str, Any]:
    values = rng.normal(loc=120.0, scale=12.0, size=batch_size)
    spike_mask = rng.random(batch_size) < anomaly_rate
    values[spike_mask] = rng.uniform(450.0, 800.0, size=int(np.sum(spike_mask)))

    offset_base = batch_idx * batch_size
    events = [
        {
            "event_id": f"{run_id}-{batch_idx}-{idx}",
            "source": source,
            "metric_name": metric_name,
            "value": round(float(values[idx]), 4),
            "unit": "USD",
            "recorded_at": (base_time + timedelta(seconds=offset_base + idx)).isoformat(),
        }
        for idx in range(batch_size)
    ]
    return {
        "batch_id": f"bench-{run_id}-{batch_idx}",
        "source": source,
        "events": events,
    }


async def run_ingest_phase(
    client: httpx.AsyncClient,
    *,
    run_id: str,
    concurrency: int,
    batches: int,
    batch_size: int,
    metric_name: str,
    source: str,
    anomaly_rate: float,
) -> PhaseReport:
    rng = np.random.default_rng(2026)
    base_time = datetime.now(UTC) - timedelta(seconds=batches * batch_size + 60)
    payloads = [
        _generate_batch_payload(
            run_id=run_id,
            batch_idx=idx,
            batch_size=batch_size,
            metric_name=metric_name,
            source=source,
            base_time=base_time,
            anomaly_rate=anomaly_rate,
            rng=rng,
        )
        for idx in range(batches)
    ]

    semaphore = asyncio.Semaphore(concurrency)
    latencies_ms: list[float] = []
    inserted_events = 0
    failed = 0

    async def send_one(payload: dict[str, Any]) -> None:
        nonlocal inserted_events, failed
        async with semaphore:
            started = time.perf_counter()
            try:
                resp = await client.post("/api/v1/ingest/batch", json=payload)
                elapsed_ms = (time.perf_counter() - started) * 1000.0
                if resp.status_code in (200, 201):
                    latencies_ms.append(elapsed_ms)
                    inserted_events += int(resp.json().get("inserted_count", 0))
                else:
                    failed += 1
            except httpx.HTTPError:
                failed += 1

    wall_start = time.perf_counter()
    await asyncio.gather(*(send_one(payload) for payload in payloads))
    wall_seconds = time.perf_counter() - wall_start

    return _summarize_phase(
        phase="ingest_batch",
        latencies_ms=latencies_ms,
        failed=failed,
        total_events=inserted_events,
        wall_seconds=wall_seconds,
    )


async def run_analytics_phase(
    client: httpx.AsyncClient,
    *,
    concurrency: int,
    requests: int,
    metric_name: str,
    source: str,
) -> tuple[PhaseReport, int]:
    endpoints = [
        (
            "/api/v1/analytics/summary",
            {"metric_name": metric_name, "source": source, "moving_average_window": 25},
        ),
        (
            "/api/v1/analytics/windows",
            {"metric_name": metric_name, "source": source, "bucket_seconds": 300},
        ),
        (
            "/api/v1/analytics/anomalies",
            {
                "metric_name": metric_name,
                "source": source,
                "method": "both",
                "zscore_threshold": 3.0,
                "iqr_multiplier": 1.5,
            },
        ),
    ]

    semaphore = asyncio.Semaphore(concurrency)
    latencies_ms: list[float] = []
    failed = 0
    offloaded_count = 0

    async def query_one(idx: int) -> None:
        nonlocal failed, offloaded_count
        path, params = endpoints[idx % len(endpoints)]
        async with semaphore:
            started = time.perf_counter()
            try:
                resp = await client.get(path, params=params)
                elapsed_ms = (time.perf_counter() - started) * 1000.0
                if resp.status_code == 200:
                    latencies_ms.append(elapsed_ms)
                    if resp.json().get("offloaded"):
                        offloaded_count += 1
                else:
                    failed += 1
            except httpx.HTTPError:
                failed += 1

    wall_start = time.perf_counter()
    await asyncio.gather(*(query_one(i) for i in range(requests)))
    wall_seconds = time.perf_counter() - wall_start

    report = _summarize_phase(
        phase="analytics_mixed",
        latencies_ms=latencies_ms,
        failed=failed,
        total_events=0,
        wall_seconds=wall_seconds,
    )
    return report, offloaded_count


def _print_report(
    ingest: PhaseReport,
    analytics: PhaseReport,
    offloaded_count: int,
    args: argparse.Namespace,
) -> None:
    print("MetricsPulse Load Benchmark")
    print("=" * 72)
    print(
        f"Target: {args.base_url} | Concurrency: {args.concurrency} | "
        f"Batches: {args.batches} x {args.batch_size} events"
    )
    print("-" * 72)
    header = (
        f"{'Phase':<18} {'OK/Tot':<10} {'Req/s':>9} {'Ev/s':>11} "
        f"{'p50 ms':>8} {'p95 ms':>8} {'p99 ms':>8}"
    )
    print(header)
    print("-" * 72)
    for rep in (ingest, analytics):
        ratio = f"{rep.succeeded}/{rep.requests}"
        ev_rate = f"{rep.events_per_sec:,.0f}" if rep.total_events else "-"
        print(
            f"{rep.phase:<18} {ratio:<10} {rep.requests_per_sec:>9.2f} {ev_rate:>11} "
            f"{rep.p50_ms:>8.2f} {rep.p95_ms:>8.2f} {rep.p99_ms:>8.2f}"
        )
    print("-" * 72)
    print(
        f"Ingested events: {ingest.total_events:,} in {ingest.wall_seconds:.2f}s | "
        f"Analytics offloaded: {offloaded_count}/{analytics.succeeded}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Concurrent ingestion and analytics load benchmark for metricspulse-engine."
    )
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--batches", type=int, default=80)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--analytics-requests", type=int, default=60)
    parser.add_argument("--metric-name", default="bench_order_total")
    parser.add_argument("--source", default="bench-runner")
    parser.add_argument("--anomaly-rate", type=float, default=0.01)
    parser.add_argument("--json-out", type=Path, default=None)
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    run_id = uuid.uuid4().hex[:10]
    metric_name = f"{args.metric_name}_{run_id}"

    limits = httpx.Limits(
        max_connections=max(args.concurrency * 2, 20),
        max_keepalive_connections=args.concurrency,
    )
    async with httpx.AsyncClient(
        base_url=args.base_url,
        timeout=httpx.Timeout(60.0),
        limits=limits,
    ) as client:
        health = await client.get("/api/v1/health")
        health.raise_for_status()

        ingest_report = await run_ingest_phase(
            client,
            run_id=run_id,
            concurrency=args.concurrency,
            batches=args.batches,
            batch_size=args.batch_size,
            metric_name=metric_name,
            source=args.source,
            anomaly_rate=args.anomaly_rate,
        )
        analytics_report, offloaded_count = await run_analytics_phase(
            client,
            concurrency=args.concurrency,
            requests=args.analytics_requests,
            metric_name=metric_name,
            source=args.source,
        )

    _print_report(ingest_report, analytics_report, offloaded_count, args)

    if args.json_out is not None:
        summary = {
            "config": {
                "base_url": args.base_url,
                "concurrency": args.concurrency,
                "batches": args.batches,
                "batch_size": args.batch_size,
                "analytics_requests": args.analytics_requests,
                "metric_name": metric_name,
            },
            "ingest": asdict(ingest_report),
            "analytics": asdict(analytics_report),
            "analytics_offloaded": offloaded_count,
        }
        args.json_out.write_text(json.dumps(summary, indent=2), encoding="utf-8")


if __name__ == "__main__":
    asyncio.run(main())
