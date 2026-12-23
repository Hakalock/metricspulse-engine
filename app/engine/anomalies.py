from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

import numpy as np
from numpy.typing import NDArray

from app.engine.stats import _as_finite_float_array

AnomalyMethod = Literal["zscore", "iqr", "both"]


@dataclass(frozen=True, slots=True)
class AnomalyPoint:
    index: int
    value: float
    zscore: float | None
    iqr_distance: float | None
    detected_by: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class AnomalyReport:
    method: AnomalyMethod
    total_points: int
    anomaly_count: int
    anomaly_rate: float
    mean: float
    std: float
    q1: float
    q3: float
    iqr: float
    lower_fence: float
    upper_fence: float
    anomalies: list[AnomalyPoint]


def detect_zscore_mask(
    values: NDArray[np.float64] | Sequence[float],
    *,
    threshold: float = 3.0,
) -> tuple[NDArray[np.bool_], NDArray[np.float64], float, float]:
    if threshold <= 0:
        raise ValueError("threshold must be positive")

    arr = _as_finite_float_array(values)
    mean = float(np.mean(arr))
    std = float(np.std(arr, ddof=0))
    if std == 0.0:
        zeros = np.zeros(arr.size, dtype=np.float64)
        return np.zeros(arr.size, dtype=np.bool_), zeros, mean, std

    zscores = (arr - mean) / std
    mask = np.abs(zscores) > threshold
    return mask, zscores, mean, std


def detect_iqr_mask(
    values: NDArray[np.float64] | Sequence[float],
    *,
    multiplier: float = 1.5,
) -> tuple[NDArray[np.bool_], NDArray[np.float64], float, float, float, float, float]:
    if multiplier <= 0:
        raise ValueError("multiplier must be positive")

    arr = _as_finite_float_array(values)
    q1_raw, q3_raw = np.percentile(arr, [25.0, 75.0])
    q1 = float(q1_raw)
    q3 = float(q3_raw)
    iqr = q3 - q1
    lower_fence = q1 - multiplier * iqr
    upper_fence = q3 + multiplier * iqr

    mask = (arr < lower_fence) | (arr > upper_fence)
    distances = np.where(
        arr < lower_fence,
        lower_fence - arr,
        np.where(arr > upper_fence, arr - upper_fence, 0.0),
    )
    return mask, distances, q1, q3, iqr, lower_fence, upper_fence


def detect_anomalies(
    values: NDArray[np.float64] | Sequence[float],
    *,
    method: AnomalyMethod = "zscore",
    zscore_threshold: float = 3.0,
    iqr_multiplier: float = 1.5,
) -> AnomalyReport:
    if method not in ("zscore", "iqr", "both"):
        raise ValueError("method must be 'zscore', 'iqr', or 'both'")

    arr = _as_finite_float_array(values)
    z_mask, zscores, mean, std = detect_zscore_mask(arr, threshold=zscore_threshold)
    iqr_mask, distances, q1, q3, iqr, lower_fence, upper_fence = detect_iqr_mask(
        arr,
        multiplier=iqr_multiplier,
    )

    if method == "zscore":
        combined_mask = z_mask
    elif method == "iqr":
        combined_mask = iqr_mask
    else:
        combined_mask = z_mask | iqr_mask

    flagged_indices = np.flatnonzero(combined_mask)
    anomalies: list[AnomalyPoint] = []
    for raw_idx in flagged_indices:
        idx = int(raw_idx)
        detectors: list[str] = []
        if method in ("zscore", "both") and bool(z_mask[idx]):
            detectors.append("zscore")
        if method in ("iqr", "both") and bool(iqr_mask[idx]):
            detectors.append("iqr")

        anomalies.append(
            AnomalyPoint(
                index=idx,
                value=float(arr[idx]),
                zscore=float(zscores[idx]) if method in ("zscore", "both") else None,
                iqr_distance=float(distances[idx]) if method in ("iqr", "both") else None,
                detected_by=tuple(detectors),
            )
        )

    total_points = int(arr.size)
    anomaly_count = len(anomalies)
    return AnomalyReport(
        method=method,
        total_points=total_points,
        anomaly_count=anomaly_count,
        anomaly_rate=anomaly_count / total_points,
        mean=mean,
        std=std,
        q1=q1,
        q3=q3,
        iqr=iqr,
        lower_fence=lower_fence,
        upper_fence=upper_fence,
        anomalies=anomalies,
    )
