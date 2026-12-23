from datetime import UTC, datetime, timedelta

import httpx
import pytest

from app.core.config import Settings, get_settings


def _build_events(
    *,
    prefix: str,
    count: int,
    metric_name: str = "checkout_revenue",
    source: str = "pos-eu-1",
    base_time: datetime | None = None,
    step_seconds: int = 30,
    base_value: float = 100.0,
) -> list[dict[str, object]]:
    start = base_time or datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)
    return [
        {
            "event_id": f"{prefix}-{idx}",
            "source": source,
            "metric_name": metric_name,
            "value": base_value + float(idx % 5),
            "unit": "USD",
            "tags": {"region": "eu-west"},
            "recorded_at": (start + timedelta(seconds=idx * step_seconds)).isoformat(),
        }
        for idx in range(count)
    ]


@pytest.mark.asyncio
async def test_health_endpoint(api_client: httpx.AsyncClient) -> None:
    response = await api_client.get("/api/v1/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["database"] == "up"


@pytest.mark.asyncio
async def test_batch_ingestion_idempotency_and_cross_batch_deduplication(
    api_client: httpx.AsyncClient,
) -> None:
    events = _build_events(prefix="idem", count=5)
    events.append(events[0])

    first = await api_client.post(
        "/api/v1/ingest/batch",
        json={"batch_id": "batch-idem-1", "source": "pos-eu-1", "events": events},
    )
    assert first.status_code == 201
    first_body = first.json()
    assert first_body["received_count"] == 6
    assert first_body["inserted_count"] == 5
    assert first_body["duplicate_count"] == 1
    assert first_body["replayed"] is False

    replay = await api_client.post(
        "/api/v1/ingest/batch",
        json={"batch_id": "batch-idem-1", "source": "pos-eu-1", "events": events},
    )
    assert replay.status_code == 200
    assert replay.json()["replayed"] is True

    overlapping = _build_events(prefix="idem", count=3) + _build_events(prefix="fresh", count=2)
    second = await api_client.post(
        "/api/v1/ingest/batch",
        json={"batch_id": "batch-idem-2", "source": "pos-eu-1", "events": overlapping},
    )
    assert second.status_code == 201
    second_body = second.json()
    assert second_body["received_count"] == 5
    assert second_body["inserted_count"] == 2
    assert second_body["duplicate_count"] == 3

    summary = await api_client.get("/api/v1/ingest/batches/batch-idem-2")
    assert summary.status_code == 200
    assert summary.json()["inserted_count"] == 2

    missing = await api_client.get("/api/v1/ingest/batches/does-not-exist")
    assert missing.status_code == 404


@pytest.mark.asyncio
async def test_batch_validation_errors(api_client: httpx.AsyncClient) -> None:
    empty_resp = await api_client.post("/api/v1/ingest/batch", json={"events": []})
    assert empty_resp.status_code == 422

    extra_field_resp = await api_client.post(
        "/api/v1/ingest/batch",
        json={
            "events": [
                {
                    "event_id": "bad-1",
                    "source": "svc",
                    "metric_name": "latency_ms",
                    "value": 12.0,
                    "recorded_at": "2026-12-22T12:00:00Z",
                    "unexpected": True,
                }
            ]
        },
    )
    assert extra_field_resp.status_code == 422


@pytest.mark.asyncio
async def test_paginated_event_listing_and_filtering(api_client: httpx.AsyncClient) -> None:
    batch_a = _build_events(prefix="pg-a", count=7, source="node-a", metric_name="cpu_pct")
    batch_b = _build_events(prefix="pg-b", count=4, source="node-b", metric_name="cpu_pct")

    await api_client.post("/api/v1/ingest/batch", json={"events": batch_a + batch_b})

    page_1 = await api_client.get(
        "/api/v1/ingest/events",
        params={"metric_name": "cpu_pct", "source": "node-a", "page": 1, "page_size": 3},
    )
    assert page_1.status_code == 200
    p1_body = page_1.json()
    assert p1_body["total"] == 7
    assert p1_body["total_pages"] == 3
    assert len(p1_body["items"]) == 3

    page_3 = await api_client.get(
        "/api/v1/ingest/events",
        params={"metric_name": "cpu_pct", "source": "node-a", "page": 3, "page_size": 3},
    )
    assert page_3.status_code == 200
    assert len(page_3.json()["items"]) == 1

    bad_range = await api_client.get(
        "/api/v1/ingest/events",
        params={
            "start_time": "2026-12-22T13:00:00Z",
            "end_time": "2026-12-22T12:00:00Z",
        },
    )
    assert bad_range.status_code == 422


@pytest.mark.asyncio
async def test_analytics_summary_windows_and_anomalies(
    api_client: httpx.AsyncClient,
) -> None:
    base_time = datetime(2026, 12, 22, 14, 0, 0, tzinfo=UTC)
    events = _build_events(
        prefix="an",
        count=40,
        metric_name="api_latency_ms",
        source="gateway-1",
        base_time=base_time,
        step_seconds=15,
        base_value=50.0,
    )
    events[25]["value"] = 850.0

    ingest_resp = await api_client.post("/api/v1/ingest/batch", json={"events": events})
    assert ingest_resp.status_code == 201

    summary_resp = await api_client.get(
        "/api/v1/analytics/summary",
        params={"metric_name": "api_latency_ms", "moving_average_window": 5},
    )
    assert summary_resp.status_code == 200
    summary = summary_resp.json()
    assert summary["count"] == 40
    assert summary["max"] == pytest.approx(850.0)
    assert summary["moving_average_window"] == 5
    assert summary["moving_average_latest"] is not None
    assert summary["offloaded"] is False

    windows_resp = await api_client.get(
        "/api/v1/analytics/windows",
        params={"metric_name": "api_latency_ms", "bucket_seconds": 300},
    )
    assert windows_resp.status_code == 200
    windows = windows_resp.json()
    assert windows["total_points"] == 40
    assert len(windows["buckets"]) == 2
    assert sum(bucket["count"] for bucket in windows["buckets"]) == 40

    anomalies_resp = await api_client.get(
        "/api/v1/analytics/anomalies",
        params={
            "metric_name": "api_latency_ms",
            "method": "both",
            "zscore_threshold": 3.0,
            "iqr_multiplier": 1.5,
        },
    )
    assert anomalies_resp.status_code == 200
    anomalies = anomalies_resp.json()
    assert anomalies["anomaly_count"] >= 1
    flagged_ids = {item["event_id"] for item in anomalies["anomalies"]}
    assert "an-25" in flagged_ids

    not_found = await api_client.get(
        "/api/v1/analytics/summary",
        params={"metric_name": "nonexistent_metric"},
    )
    assert not_found.status_code == 404


@pytest.mark.asyncio
async def test_analytics_offloads_when_exceeding_threshold(
    api_client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = _build_events(prefix="offload", count=25, metric_name="order_amount")
    await api_client.post("/api/v1/ingest/batch", json={"events": events})

    low_threshold_settings = Settings(compute_offload_threshold=10)
    monkeypatch.setattr(
        "app.services.analytics_service.get_settings",
        lambda: low_threshold_settings,
    )
    get_settings.cache_clear()

    try:
        resp = await api_client.get(
            "/api/v1/analytics/summary",
            params={"metric_name": "order_amount"},
        )
        assert resp.status_code == 200
        assert resp.json()["offloaded"] is True
    finally:
        get_settings.cache_clear()
