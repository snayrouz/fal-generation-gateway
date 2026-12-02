"""Latency and throughput statistics.

Percentiles use linear interpolation between closest ranks (the same method as
numpy's default, ``method="linear"``): for sorted values ``v`` of length ``n``
and quantile ``q`` in [0, 100], the rank is ``h = (n - 1) * q / 100`` and the
result is ``v[floor(h)] + (h - floor(h)) * (v[floor(h) + 1] - v[floor(h)])``.
Empty input returns ``None`` rather than raising, so reports can show a gap.
"""
from __future__ import annotations

import math
from typing import Iterable, Sequence


def percentile(values: Iterable[float], q: float) -> float | None:
    if not 0 <= q <= 100:
        raise ValueError("q must be in [0, 100]")
    v = sorted(float(x) for x in values if x is not None)
    if not v:
        return None
    if len(v) == 1:
        return v[0]
    h = (len(v) - 1) * q / 100.0
    lo = math.floor(h)
    hi = min(lo + 1, len(v) - 1)
    return v[lo] + (h - lo) * (v[hi] - v[lo])


def summarize(values: Iterable[float]) -> dict[str, float | int | None]:
    """n, mean, min, max, p50, p95, p99 of the non-None values."""
    v: Sequence[float] = [float(x) for x in values if x is not None]
    if not v:
        return {"n": 0, "mean": None, "min": None, "max": None,
                "p50": None, "p95": None, "p99": None}
    return {
        "n": len(v),
        "mean": sum(v) / len(v),
        "min": min(v),
        "max": max(v),
        "p50": percentile(v, 50),
        "p95": percentile(v, 95),
        "p99": percentile(v, 99),
    }


def throughput(count: float, duration_s: float) -> float:
    """Items per second; 0.0 when the window is empty or non-positive."""
    if duration_s <= 0 or count <= 0:
        return 0.0
    return count / duration_s


def error_rate(n_errors: int, n_total: int) -> float | None:
    if n_total < 0 or n_errors < 0 or n_errors > n_total:
        raise ValueError("need 0 <= n_errors <= n_total")
    if n_total == 0:
        return None
    return n_errors / n_total


def goodput(latencies: Iterable[float | None], ok: Iterable[bool],
            target_s: float, duration_s: float) -> float:
    """Successful requests per second that also met the latency target."""
    good = sum(1 for lat, success in zip(latencies, ok)
               if success and lat is not None and lat <= target_s)
    return throughput(good, duration_s)
