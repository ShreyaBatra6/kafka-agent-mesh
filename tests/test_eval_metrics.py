import pytest

from agent_mesh.evaluation.metrics import (
    POSITIVE,
    Outcome,
    combine,
    latency_summary,
    render_markdown,
    score,
)


def outcome(label, kind, verdict, n=0):
    return Outcome(f"S{n}", label, kind, verdict, alerts=0 if verdict == "no alert" else 1)


OUTCOMES = [
    outcome("fraud", "velocity_burst", "BLOCK", 1),
    outcome("fraud", "country_hopping", "BLOCK", 2),
    outcome("fraud", "unusual_amount", "REVIEW", 3),
    outcome("fraud", "unusual_amount", "ALLOW", 4),
    outcome("legit", "shopping_spree", "REVIEW", 5),
    outcome("legit", "returning_big_spender", "ALLOW", 6),
    outcome("legit", "normal", "no alert", 7),
    outcome("fraud", "velocity_burst", "failed", 8),
]


@pytest.mark.parametrize(
    ("verdicts", "undecided", "expected"),
    [
        (["ALLOW", "BLOCK"], 0, "BLOCK"),  # most severe wins
        (["REVIEW"], 1, "REVIEW"),  # one decided alert is enough
        ([], 0, "no alert"),
        ([], 2, "failed"),  # alerted, never decided
    ],
)
def test_combine(verdicts, undecided, expected):
    assert combine(verdicts, undecided) == expected


def test_auto_block_definition():
    s = score(OUTCOMES, POSITIVE["auto-block"])
    assert (s.tp, s.fp, s.fn, s.tn, s.failed) == (2, 0, 2, 3, 1)
    assert s.precision == 1.0
    assert s.recall == 0.5


def test_flagged_definition_counts_review_as_caught():
    s = score(OUTCOMES, POSITIVE["flagged"])
    assert (s.tp, s.fp, s.fn, s.tn) == (3, 1, 1, 2)
    assert s.precision == 0.75
    assert s.recall == 0.75


def test_undefined_ratios_are_none_not_zero_division():
    s = score([outcome("legit", "normal", "no alert")], POSITIVE["flagged"])
    assert s.precision is None and s.recall is None and s.f1 is None


def test_latency_summary():
    assert latency_summary([]) is None
    assert latency_summary([1.0, 2.0, 3.0, 10.0]) == {"n": 4, "mean": 4.0, "p50": 2.5, "p95": 10.0}


def test_markdown_report_has_every_section():
    text = render_markdown(
        {"model": "groq/test"}, OUTCOMES, {"end-to-end": [2.0, 3.0], "detect": [0.1]}
    )
    assert "| auto-block (BLOCK) | 100% | 50% |" in text
    assert "| flagged (BLOCK or REVIEW) | 75% | 75% |" in text
    assert "| unusual_amount | fraud | 2 | 0 | 1 | 1 | 0 | 0 | REVIEW | 1/2 |" in text
    assert "| end-to-end | 2 | 2.5 | 2.5 | 3.0 |" in text
