import numpy as np
import pytest

from app.engine.anomalies import detect_anomalies
from app.engine.stats import (
    compute_moving_average,
    compute_summary_stats,
    compute_windowed_aggregations,
)


class TestSummaryStats:
    def test_exact_percentiles_and_moments(self) -> None:
        values = np.arange(1, 101, dtype=np.float64)
        stats = compute_summary_stats(values)

        assert stats.count == 100
        assert stats.mean == pytest.approx(50.5)
        assert stats.std == pytest.approx(float(np.std(values, ddof=0)))
        assert stats.min == pytest.approx(1.0)
        assert stats.max == pytest.approx(100.0)
        assert stats.p50 == pytest.approx(50.5)
        assert stats.p95 == pytest.approx(95.05)
        assert stats.p99 == pytest.approx(99.01)

    def test_single_value(self) -> None:
        stats = compute_summary_stats([42.5])
        assert stats.count == 1
        assert stats.mean == pytest.approx(42.5)
        assert stats.std == pytest.approx(0.0)
        assert stats.p50 == pytest.approx(42.5)
        assert stats.p95 == pytest.approx(42.5)
        assert stats.p99 == pytest.approx(42.5)

    @pytest.mark.parametrize("bad_input", [[], [1.0, float("nan")], [1.0, float("inf")]])
    def test_rejects_empty_or_non_finite(self, bad_input: list[float]) -> None:
        with pytest.raises(ValueError):
            compute_summary_stats(bad_input)


class TestMovingAverage:
    def test_full_length_moving_average(self) -> None:
        values = [10.0, 20.0, 30.0, 40.0, 50.0]
        ma = compute_moving_average(values, window=3, full_length=True)
        np.testing.assert_allclose(ma, [10.0, 15.0, 20.0, 30.0, 40.0])

    def test_valid_only_moving_average(self) -> None:
        values = [2.0, 4.0, 6.0, 8.0, 10.0]
        ma = compute_moving_average(values, window=3, full_length=False)
        np.testing.assert_allclose(ma, [4.0, 6.0, 8.0])

    def test_window_larger_than_series_with_full_length(self) -> None:
        values = [4.0, 8.0]
        ma = compute_moving_average(values, window=5, full_length=True)
        np.testing.assert_allclose(ma, [4.0, 6.0])

    def test_window_one_returns_copy(self) -> None:
        values = np.array([1.0, 3.0, 5.0])
        ma = compute_moving_average(values, window=1)
        np.testing.assert_allclose(ma, values)
        assert ma is not values

    def test_invalid_window_raises(self) -> None:
        with pytest.raises(ValueError):
            compute_moving_average([1.0, 2.0], window=0)
        with pytest.raises(ValueError):
            compute_moving_average([1.0, 2.0], window=3, full_length=False)


class TestWindowedAggregations:
    def test_buckets_unsorted_timestamps(self) -> None:
        base = 1700000040
        timestamps = np.array([base + 65, base + 10, base + 50, base + 70], dtype=np.int64)
        values = np.array([100.0, 10.0, 20.0, 200.0], dtype=np.float64)

        windows = compute_windowed_aggregations(timestamps, values, bucket_seconds=60)
        assert len(windows) == 2

        first, second = windows
        assert first.bucket_start_epoch == base
        assert first.count == 2
        assert first.mean == pytest.approx(15.0)
        assert first.min == pytest.approx(10.0)
        assert first.max == pytest.approx(20.0)

        assert second.bucket_start_epoch == base + 60
        assert second.count == 2
        assert second.mean == pytest.approx(150.0)
        assert second.p50 == pytest.approx(150.0)

    def test_rejects_mismatched_lengths(self) -> None:
        with pytest.raises(ValueError):
            compute_windowed_aggregations([100, 200], [1.0], bucket_seconds=60)


class TestAnomalyDetection:
    def test_zscore_detects_extreme_spikes(self) -> None:
        baseline = np.full(50, 100.0, dtype=np.float64)
        baseline[10] = 101.0
        baseline[20] = 99.0
        baseline[35] = 450.0

        report = detect_anomalies(baseline, method="zscore", zscore_threshold=3.0)
        assert report.method == "zscore"
        assert report.total_points == 50
        assert report.anomaly_count == 1
        assert report.anomalies[0].index == 35
        assert report.anomalies[0].value == pytest.approx(450.0)
        assert report.anomalies[0].detected_by == ("zscore",)
        assert report.anomalies[0].zscore is not None and report.anomalies[0].zscore > 3.0

    def test_iqr_detects_low_and_high_outliers(self) -> None:
        values = [10.0, 11.0, 12.0, 12.0, 13.0, 13.0, 14.0, 15.0, 16.0, 95.0, -40.0]
        report = detect_anomalies(values, method="iqr", iqr_multiplier=1.5)

        indices = [item.index for item in report.anomalies]
        assert indices == [9, 10]
        assert all(item.detected_by == ("iqr",) for item in report.anomalies)
        assert all((item.iqr_distance or 0.0) > 0.0 for item in report.anomalies)

    def test_combined_mode_merges_detectors(self) -> None:
        rng = np.random.default_rng(42)
        values = rng.normal(loc=50.0, scale=2.0, size=200)
        values[15] = 120.0
        values[150] = -20.0

        report = detect_anomalies(
            values,
            method="both",
            zscore_threshold=3.5,
            iqr_multiplier=1.5,
        )
        flagged = {point.index: point for point in report.anomalies}
        assert 15 in flagged
        assert 150 in flagged
        assert set(flagged[15].detected_by) == {"zscore", "iqr"}
        assert set(flagged[150].detected_by) == {"zscore", "iqr"}

    def test_constant_series_has_no_anomalies(self) -> None:
        values = np.full(100, 25.0, dtype=np.float64)
        report = detect_anomalies(values, method="both")
        assert report.std == pytest.approx(0.0)
        assert report.iqr == pytest.approx(0.0)
        assert report.anomaly_count == 0
        assert report.anomaly_rate == pytest.approx(0.0)

    def test_large_vectorized_array(self) -> None:
        rng = np.random.default_rng(7)
        values = rng.normal(loc=100.0, scale=5.0, size=200_000)
        values[1000] = 500.0
        values[150_000] = -200.0

        report = detect_anomalies(values, method="zscore", zscore_threshold=5.0)
        flagged_indices = {point.index for point in report.anomalies}
        assert {1000, 150_000}.issubset(flagged_indices)

    def test_invalid_parameters_raise(self) -> None:
        with pytest.raises(ValueError):
            detect_anomalies([1.0, 2.0, 3.0], zscore_threshold=0.0)
        with pytest.raises(ValueError):
            detect_anomalies([1.0, 2.0, 3.0], iqr_multiplier=-1.0)
        with pytest.raises(ValueError):
            detect_anomalies([1.0, 2.0, 3.0], method="median")  # type: ignore[arg-type]
