"""Deterministic checks on the LLM's draft decision: the LLM decides, code bounds it.

1. Citations must be sections that were actually retrieved, which catches
   invented or misremembered policy. Formatting is normalised first
   ('POL-002 section 2' -> 'POL-002 §2').
2. No valid citation -> REVIEW (POL-001 §4).
3. The risk bands of POL-001 §2 are enforced here: BLOCK needs risk >= 0.7,
   ALLOW needs risk < 0.4. The LLM chooses within what the band permits;
   anything else becomes REVIEW.

This is also a prompt-injection defence: whatever text reaches the model, it
cannot ALLOW a high-risk case or BLOCK a low-risk one.
"""

import re
from dataclasses import dataclass, field

from agent_mesh.schemas import Verdict

BLOCK_MIN_RISK = 0.7
ALLOW_MAX_RISK = 0.4  # ALLOW needs risk strictly below this

_SECTION_REF = re.compile(r"(POL-\d{3})\D*?(\d+)")


def permitted_verdicts(risk: float) -> list[Verdict]:
    """Verdicts the risk band allows. REVIEW is always permitted."""
    permitted = [Verdict.REVIEW]
    if risk >= BLOCK_MIN_RISK:
        permitted.insert(0, Verdict.BLOCK)
    if risk < ALLOW_MAX_RISK:
        permitted.append(Verdict.ALLOW)
    return permitted


def normalize_citation(text: str) -> str | None:
    match = _SECTION_REF.search(text)
    return f"{match.group(1)} §{match.group(2)}" if match else None


@dataclass(frozen=True)
class Guarded:
    verdict: Verdict
    cited: list[str]  # valid, normalised section IDs, in the order cited
    notes: list[str] = field(default_factory=list)  # human-readable corrections


def apply_guardrails(
    verdict: Verdict, cited: list[str], retrieved: set[str], risk: float
) -> Guarded:
    notes: list[str] = []
    valid: list[str] = []
    for raw in cited:
        section = normalize_citation(raw)
        if section in retrieved:
            if section not in valid:
                valid.append(section)
        else:
            notes.append(f"dropped citation {raw!r}: not one of the retrieved policy sections")

    if not valid and verdict is not Verdict.REVIEW:
        notes.append(f"{verdict} changed to REVIEW: no valid policy citation (POL-001 §4)")
        verdict = Verdict.REVIEW
    if verdict not in permitted_verdicts(risk):
        notes.append(
            f"{verdict} changed to REVIEW: not permitted at investigator risk {risk:.2f} "
            f"(POL-001 §2: BLOCK needs >= {BLOCK_MIN_RISK}, ALLOW needs < {ALLOW_MAX_RISK})"
        )
        verdict = Verdict.REVIEW
    return Guarded(verdict=verdict, cited=valid, notes=notes)
