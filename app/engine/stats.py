from collections.abc import Sequence
from dataclasses import dataclass

import numpy as np
from numpy.typing import NDArray


@dataclass(frozen=True, slots=True)
class SummaryStats:
    count: int
    mean: float
    std: float
    min: float
    max: float
    p50: float
    p95: float
    p99: float


@dataclass(frozen=True, slots=True)
class WindowAggregate:
    bucket_start_epoch: int
    count: int
    mean: float
    min: float
    max: float
    p50: float
    p95: float
    p99: float


def _as_finite_float_array(values: NDArray[np.float64] | Sequence[float]) -> NDArray[np.float64]:
    arr = np.asarray(values, dtype=np.float64)
    if arr.ndim != 1:
        raise ValueError("values must be a 1-D sequence")
    if arr.size == 0:
        raise ValueError("values cannot be empty")
    if not np.all(np.isfinite(arr)):
        raise ValueError("values must contain only finite numbers")
    return arr


def compute_summary_stats(values: NDArray[np.float64] | Sequence[float]) -> SummaryStats:
    arr = _as_finite_float_array(values)
    p50, p95, p99 = np.percentile(arr, [50.0, 95.0, 99.0])
    return SummaryStats(
        count=int(arr.size),
        mean=float(np.mean(arr)),
        std=float(np.std(arr, ddof=0)),
        min=float(np.min(arr)),
        max=float(np.max(arr)),
        p50=float(p50),
        p95=float(p95),
        p99=float(p99),
    )


def compute_moving_average(
    values: NDArray[np.float64] | Sequence[float],
    window: int,
    *,
    full_length: bool = True,
) -> NDArray[np.float64]:
    if window < 1:
        raise ValueError("window must be at least 1")

    arr = _as_finite_float_array(values)
    if not full_length and window > arr.size:
        raise ValueError("window cannot exceed number of samples when full_length is False")

    if window == 1:
        return arr.copy()

    cumsum = np.empty(arr.size + 1, dtype=np.float64)
    cumsum[0] = 0.0
    np.cumsum(arr, out=cumsum[1:])

    if not full_length:
        return (cumsum[window:] - cumsum[:-window]) / float(window)

    result = np.empty(arr.size, dtype=np.float64)
    prefix_len = min(window, arr.size)
    prefix_divisors = np.arange(1, prefix_len + 1, dtype=np.float64)
    result[:prefix_len] = cumsum[1 : prefix_len + 1] / prefix_divisors

    if arr.size > window:
        result[window:] = (cumsum[window + 1 :] - cumsum[1 : arr.size - window + 1]) / float(window)

    return result


def compute_windowed_aggregations(
    epoch_seconds: NDArray[np.int64] | Sequence[int],
    values: NDArray[np.float64] | Sequence[float],
    bucket_seconds: int,
) -> list[WindowAggregate]:
    if bucket_seconds < 1:
        raise ValueError("bucket_seconds must be at least 1")

    ts = np.asarray(epoch_seconds, dtype=np.int64)
    arr = _as_finite_float_array(values)
    if ts.ndim != 1 or ts.size != arr.size:
        raise ValueError("epoch_seconds and values must have matching 1-D lengths")

    buckets = (ts // bucket_seconds) * bucket_seconds
    if buckets.size > 1 and np.any(buckets[1:] < buckets[:-1]):
        order = np.argsort(buckets, kind="mergesort")
        buckets = buckets[order]
        arr = arr[order]

    unique_buckets, start_indices, counts = np.unique(
        buckets,
        return_index=True,
        return_counts=True,
    )
    sums = np.add.reduceat(arr, start_indices)
    means = sums / counts
    mins = np.minimum.reduceat(arr, start_indices)
    maxs = np.maximum.reduceat(arr, start_indices)
    bucket_slices = np.split(arr, start_indices[1:])

    aggregates: list[WindowAggregate] = []
    for idx, bucket_values in enumerate(bucket_slices):
        p50, p95, p99 = np.percentile(bucket_values, [50.0, 95.0, 99.0])
        aggregates.append(
            WindowAggregate(
                bucket_start_epoch=int(unique_buckets[idx]),
                count=int(counts[idx]),
                mean=float(means[idx]),
                min=float(mins[idx]),
                max=float(maxs[idx]),
                p50=float(p50),
                p95=float(p95),
                p99=float(p99),
            )
        )
    return aggregates
