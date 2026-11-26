import pytest

from agent_mesh.policy.knowledge import PINNED, load_policies, parse_policy

DOC = """# POL-009: Example policy

## 1. First rule
Line one
continues here.

## 2. Second rule
Do the thing.
"""


def test_parse_splits_sections_with_citable_ids():
    first, second = parse_policy(DOC)

    assert (first.id, first.policy_id, first.title) == ("POL-009 §1", "POL-009", "Example policy")
    assert (first.heading, first.text) == ("First rule", "Line one continues here.")
    assert second.id == "POL-009 §2"
    # Embedded text carries its context (contextual chunk header).
    assert second.document == "POL-009 Example policy, Second rule: Do the thing."


def test_parse_rejects_a_document_without_a_policy_title():
    with pytest.raises(ValueError):
        parse_policy("## 1. Orphan section\ntext")


def test_repository_policies_are_well_formed():
    chunks = load_policies()
    ids = [c.id for c in chunks]

    assert len({c.policy_id for c in chunks}) == 6
    assert len(ids) == len(set(ids)), "section IDs must be unique"
    assert all(c.text for c in chunks), "no empty sections"
    assert set(PINNED) <= set(ids), "pinned sections must exist"


@pytest.mark.slow
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("burst of small online payments from a device never seen before", "POL-002 §2"),
        ("payments in three distant countries within minutes on a new device", "POL-003 §1"),
        ("one large purchase far above usual spending, usual device, home country", "POL-004 §1"),
        ("customer paid in one foreign country they visited before", "POL-003 §2"),
        # The regression that motivated parent-document retrieval: the ALLOW
        # exception ranked 5th as a chunk but must arrive with its policy.
        (
            "unusual amount. Purchase in line with the customer's own past large purchases, "
            "below their previous maximum, usual device and home country",
            "POL-004 §3",
        ),
    ],
)
def test_retrieval_returns_the_relevant_policy_whole(tmp_path, query, expected):
    """Real embeddings + Chroma (downloads the model on first run): pytest -m slow"""
    from agent_mesh.policy.knowledge import PolicyStore, ingest

    ingest(path=tmp_path)
    found = PolicyStore(path=tmp_path).search(query)
    ids = [c.id for c in found]

    assert expected in ids
    assert found[0].policy_id == expected.split()[0]  # best-matching policy comes first
    sections_of_expected_policy = [i for i in ids if i.startswith(expected.split()[0])]
    assert len(sections_of_expected_policy) >= 2  # returned whole, not one chunk
    assert set(PINNED) <= set(ids)
