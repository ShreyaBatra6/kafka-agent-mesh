import pytest

from agent_mesh.stats import percentile


@pytest.mark.parametrize(
    ("values", "q", "expected"),
    [
        ([1.21, 3.08, 23.0], 95, 23.0),  # small sample: p95 is the slowest, not the middle
        ([1.21, 3.08, 23.0], 50, 3.08),
        ([5.0], 95, 5.0),
        (list(range(1, 101)), 95, 95),
        (list(range(1, 101)), 90, 90),
        ([3.0, 1.0, 2.0], 100, 3.0),  # unsorted input is fine
    ],
)
def test_nearest_rank_percentile(values, q, expected):
    assert percentile(values, q) == expected


def test_p95_is_never_below_the_median():
    values = [1.0, 1.1, 1.2, 9.0]
    assert percentile(values, 95) >= percentile(values, 50)


def test_empty_input_is_an_error():
    with pytest.raises(ValueError):
        percentile([], 95)
