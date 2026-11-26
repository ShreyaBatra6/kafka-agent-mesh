"""Evaluation metrics as pure functions (tested without Kafka).

A scenario's outcome is the most severe verdict among its decisions:
BLOCK > REVIEW > ALLOW > "no alert". An alert that never got a decision
(dead-lettered or timed out) makes the outcome "failed", reported separately
rather than silently dropped.

Two definitions of a positive prediction, reported side by side:
- auto-block: BLOCK                (the system acted on its own)
- flagged:    BLOCK or REVIEW      (it acted, or asked a human to check)
"""

import statistics
from collections import Counter
from dataclasses import dataclass

from agent_mesh.stats import percentile

SEVERITY = {"no alert": 0, "ALLOW": 1, "REVIEW": 2, "BLOCK": 3}
POSITIVE = {"auto-block": {"BLOCK"}, "flagged": {"BLOCK", "REVIEW"}}
# The intended outcome per scenario kind: what the policies say should happen.
# Amount-only cases go to REVIEW by design (they can't be told apart from a
# genuine big purchase by data alone), so REVIEW is the correct outcome there.
EXPECTED = {
    "velocity_burst": "BLOCK",
    "country_hopping": "BLOCK",
    "unusual_amount": "REVIEW",
    "shopping_spree": "REVIEW",
    "returning_big_spender": "ALLOW",
    "normal": "no alert",
}


@dataclass(frozen=True)
class Outcome:
    scenario_id: str
    label: str  # "fraud" | "legit"
    kind: str
    verdict: str  # BLOCK | REVIEW | ALLOW | no alert | failed
    alerts: int


def combine(verdicts: list[str], undecided: int) -> str:
    """Outcome of one scenario from the verdicts of its alerts."""
    if not verdicts:
        return "failed" if undecided else "no alert"
    return max(verdicts, key=SEVERITY.__getitem__)


@dataclass(frozen=True)
class Scores:
    tp: int
    fp: int
    fn: int
    tn: int
    failed: int

    @property
    def precision(self) -> float | None:
        return self.tp / (self.tp + self.fp) if self.tp + self.fp else None

    @property
    def recall(self) -> float | None:
        return self.tp / (self.tp + self.fn) if self.tp + self.fn else None

    @property
    def f1(self) -> float | None:
        p, r = self.precision, self.recall
        return 2 * p * r / (p + r) if p and r else None


def score(outcomes: list[Outcome], positive: set[str]) -> Scores:
    counts = Counter()
    for o in outcomes:
        if o.verdict == "failed":
            counts["failed"] += 1
            continue
        flagged = o.verdict in positive
        fraud = o.label == "fraud"
        counts[("tp" if fraud else "fp") if flagged else ("fn" if fraud else "tn")] += 1
    return Scores(**{k: counts[k] for k in ("tp", "fp", "fn", "tn", "failed")})


def latency_summary(values: list[float]) -> dict[str, float] | None:
    if not values:
        return None
    ordered = sorted(values)
    return {
        "n": len(ordered),
        "mean": round(statistics.fmean(ordered), 2),
        "p50": round(statistics.median(ordered), 2),
        "p95": round(percentile(ordered, 95), 2),
    }


def render_markdown(
    info: dict[str, str], outcomes: list[Outcome], latency: dict[str, list[float]]
) -> str:
    lines = ["# Evaluation results", ""]
    lines += [f"- **{k}:** {v}" for k, v in info.items()]

    lines += [
        "",
        "## Decisions",
        "",
        "| definition | precision | recall | F1 | TP | FP | FN | TN | failed |",
    ]
    lines += ["|---|---|---|---|---|---|---|---|---|"]
    for name, positive in POSITIVE.items():
        s = score(outcomes, positive)
        lines.append(
            f"| {name} ({' or '.join(sorted(positive))}) | {_pct(s.precision)} | {_pct(s.recall)} "
            f"| {_pct(s.f1)} | {s.tp} | {s.fp} | {s.fn} | {s.tn} | {s.failed} |"
        )

    lines += ["", "## By scenario kind", ""]
    lines += [
        "| kind | label | n | BLOCK | REVIEW | ALLOW | no alert | failed | intended | as intended |"
    ]
    lines += ["|---|---|---|---|---|---|---|---|---|---|"]
    for kind in EXPECTED:
        group = [o for o in outcomes if o.kind == kind]
        if not group:
            continue
        c = Counter(o.verdict for o in group)
        verdict_counts = [c[v] for v in ("BLOCK", "REVIEW", "ALLOW", "no alert", "failed")]
        intended = EXPECTED[kind]
        lines.append(
            _row(
                kind,
                group[0].label,
                len(group),
                *verdict_counts,
                intended,
                f"{c[intended]}/{len(group)}",
            )
        )

    lines += [
        "",
        "## Latency (seconds)",
        "",
        "| stage | n | mean | p50 | p95 |",
        "|---|---|---|---|---|",
    ]
    for stage, values in latency.items():
        summary = latency_summary(values)
        if summary:
            lines.append(_row(stage, *(summary[k] for k in ("n", "mean", "p50", "p95"))))
    return "\n".join(lines) + "\n"


def _row(*cells: object) -> str:
    return "| " + " | ".join(str(c) for c in cells) + " |"


def _pct(value: float | None) -> str:
    return "n/a" if value is None else f"{100 * value:.0f}%"
