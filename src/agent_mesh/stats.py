"""Small statistics helpers shared by the API, evaluation and agent tools."""

import math
from collections.abc import Sequence


def percentile(values: Sequence[float], q: float) -> float:
    """Nearest-rank percentile: the smallest value with at least q% of the data
    at or below it. Always an actual observation, never below the median for
    q >= 50. (An earlier int(q * (n - 1)) index rounded down: with 3 latency
    samples, "p95" picked the middle one and hid the slowest.)"""
    if not values:
        raise ValueError("percentile of no values")
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100 * len(ordered)))
    return ordered[rank - 1]
