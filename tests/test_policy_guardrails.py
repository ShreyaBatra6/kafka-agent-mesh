import pytest

from agent_mesh.policy.guardrails import apply_guardrails, normalize_citation, permitted_verdicts
from agent_mesh.schemas import Verdict

RETRIEVED = {"POL-001 §2", "POL-002 §2", "POL-004 §1"}
BLOCK, REVIEW, ALLOW = Verdict.BLOCK, Verdict.REVIEW, Verdict.ALLOW


@pytest.mark.parametrize(
    ("risk", "permitted"),
    [
        (0.95, [BLOCK, REVIEW]),
        (0.70, [BLOCK, REVIEW]),
        (0.69, [REVIEW]),
        (0.40, [REVIEW]),
        (0.39, [REVIEW, ALLOW]),
        (0.0, [REVIEW, ALLOW]),
    ],
)
def test_risk_bands(risk, permitted):
    assert permitted_verdicts(risk) == permitted


@pytest.mark.parametrize(
    ("raw", "normalised"),
    [
        ("POL-002 §2", "POL-002 §2"),
        ("POL-002 section 2", "POL-002 §2"),
        ("[POL-002 §2]", "POL-002 §2"),
        ("POL-002", None),
        ("the card testing policy", None),
    ],
)
def test_citation_normalisation(raw, normalised):
    assert normalize_citation(raw) == normalised


def test_a_valid_decision_passes_untouched():
    g = apply_guardrails(BLOCK, ["POL-002 §2", "POL-001 §2"], RETRIEVED, risk=0.9)
    assert (g.verdict, g.cited, g.notes) == (BLOCK, ["POL-002 §2", "POL-001 §2"], [])


def test_invented_citations_are_dropped_and_noted():
    g = apply_guardrails(BLOCK, ["POL-002 §2", "POL-009 §1", "POL-002 section 2"], RETRIEVED, 0.9)

    assert g.cited == ["POL-002 §2"]  # invented one dropped, duplicate merged
    assert g.verdict is BLOCK
    assert "POL-009 §1" in g.notes[0]


def test_no_valid_citation_forces_review():
    g = apply_guardrails(BLOCK, ["POL-777 §3"], RETRIEVED, risk=0.95)
    assert g.verdict is REVIEW
    assert "no valid policy citation" in g.notes[-1]


@pytest.mark.parametrize(
    ("verdict", "risk"),
    [
        (BLOCK, 0.55),  # too weak to block a customer
        (ALLOW, 0.55),  # too risky to wave through
        (ALLOW, 0.90),
    ],
)
def test_verdicts_outside_the_risk_band_become_review(verdict, risk):
    g = apply_guardrails(verdict, ["POL-004 §1"], RETRIEVED, risk)
    assert g.verdict is REVIEW
    assert f"risk {risk:.2f}" in g.notes[-1]


def test_review_is_always_permitted():
    for risk in (0.0, 0.5, 1.0):
        assert apply_guardrails(REVIEW, ["POL-001 §2"], RETRIEVED, risk).notes == []
