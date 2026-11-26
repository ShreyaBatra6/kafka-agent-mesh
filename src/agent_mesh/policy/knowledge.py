"""Policy knowledge base: markdown policies -> section chunks -> Chroma.

- Chunking: each '## N. Heading' section becomes one chunk with ID 'POL-002 §2'.
  Sections are short and self-contained, so a citation points to one rule.
- Contextual chunk header: each chunk is embedded with its document title and
  heading prepended, so a section called just 'Exceptions' still carries what
  it is an exception *to*.
- Embeddings: all-MiniLM-L6-v2 via sentence-transformers: small (~90 MB),
  runs locally on CPU, free.
- Chroma runs embedded in this process (files under data/chroma), so there is
  no extra server to run.

chromadb and sentence-transformers (PyTorch) take seconds to import, so they
are imported inside functions. Parsing and its tests stay fast.
"""

import contextlib
import os
import re
from dataclasses import dataclass
from pathlib import Path

# Hugging Face cache on Windows: no symlinks without Developer Mode (it copies
# instead, which is fine), and an info notice about anonymous downloads.
os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")
os.environ.setdefault("HF_HUB_VERBOSITY", "error")

POLICY_DIR = Path("policies")
CHROMA_PATH = Path("data/chroma")
COLLECTION = "policies"
EMBEDDING_MODEL = "all-MiniLM-L6-v2"
# Always in context, whatever the search returns: similarity search finds
# chunks about the specifics (card testing, travel) and can miss the general
# rules every decision needs. Production RAG often pins mandatory context.
PINNED = ("POL-001 §2", "POL-001 §3")

_TITLE = re.compile(r"^# (POL-\d{3}): (.+)$", re.MULTILINE)
_SECTION = re.compile(r"^## (\d+)\. (.+)$", re.MULTILINE)


@dataclass(frozen=True)
class PolicyChunk:
    id: str  # "POL-002 §2"
    policy_id: str  # "POL-002"
    title: str  # "Card testing and velocity abuse"
    heading: str  # "Required action"
    text: str

    @property
    def document(self) -> str:
        """What gets embedded: the section text with its context prepended."""
        return f"{self.policy_id} {self.title}, {self.heading}: {self.text}"


def parse_policy(markdown: str) -> list[PolicyChunk]:
    title = _TITLE.search(markdown)
    if title is None:
        raise ValueError("a policy must start with '# POL-NNN: Title'")
    policy_id, doc_title = title.group(1), title.group(2).strip()
    sections = list(_SECTION.finditer(markdown))
    chunks = []
    for i, section in enumerate(sections):
        end = sections[i + 1].start() if i + 1 < len(sections) else len(markdown)
        chunks.append(
            PolicyChunk(
                id=f"{policy_id} §{section.group(1)}",
                policy_id=policy_id,
                title=doc_title,
                heading=section.group(2).strip(),
                text=" ".join(markdown[section.end() : end].split()),
            )
        )
    return chunks


def load_policies(directory: Path = POLICY_DIR) -> list[PolicyChunk]:
    return [
        chunk
        for path in sorted(directory.glob("POL-*.md"))
        for chunk in parse_policy(path.read_text(encoding="utf-8"))
    ]


def ingest(directory: Path = POLICY_DIR, path: Path = CHROMA_PATH) -> int:
    """(Re)build the index from scratch. The policies are tiny, and a full
    rebuild means a deleted or renamed section can never linger in it."""
    from chromadb.errors import NotFoundError

    chunks = load_policies(directory)
    client = _client(path)
    with contextlib.suppress(NotFoundError):
        client.delete_collection(COLLECTION)
    collection = client.create_collection(
        COLLECTION,
        embedding_function=_embedding_function(),
        configuration={"hnsw": {"space": "cosine"}},
    )
    collection.add(
        ids=[c.id for c in chunks],
        documents=[c.document for c in chunks],
        metadatas=[
            {"policy_id": c.policy_id, "title": c.title, "heading": c.heading, "text": c.text}
            for c in chunks
        ],
    )
    return len(chunks)


class PolicyStore:
    """Read side: semantic search over the ingested policies, plus pinned sections."""

    def __init__(self, path: Path = CHROMA_PATH, pinned: tuple[str, ...] = PINNED) -> None:
        from chromadb.errors import NotFoundError

        try:
            self._collection = _client(path).get_collection(
                COLLECTION, embedding_function=_embedding_function()
            )
        except NotFoundError as exc:
            raise SystemExit("Policy index not found. Run `make ingest` first.") from exc
        self._pinned = pinned

    def search(self, query: str, max_docs: int = 3) -> list[PolicyChunk]:
        """Parent-document retrieval ("small-to-big").

        Match on small section chunks (precise), then return every section of
        the best-matching policies (complete). A rule must never arrive
        without its exceptions: matching only POL-004 §1 ("amount alone ->
        REVIEW") once hid §3 ("within their own history -> ALLOW"), which sat
        5th in the ranking, and the agent sent a harmless purchase to review.
        Pinned sections are added last.
        """
        hits = self._collection.query(query_texts=[query], n_results=2 * max_docs)
        best_docs = list(dict.fromkeys(m["policy_id"] for m in hits["metadatas"][0]))[:max_docs]
        found = self._sections(where={"policy_id": {"$in": best_docs}})
        found.sort(key=lambda c: (best_docs.index(c.policy_id), int(c.id.split("§")[1])))
        missing = [p for p in self._pinned if p not in {c.id for c in found}]
        return found + (self._sections(ids=missing) if missing else [])

    def _sections(self, **query) -> list[PolicyChunk]:
        result = self._collection.get(**query)
        return [_chunk(i, m) for i, m in zip(result["ids"], result["metadatas"], strict=True)]


def _chunk(chunk_id: str, meta: dict) -> PolicyChunk:
    return PolicyChunk(
        id=chunk_id,
        policy_id=meta["policy_id"],
        title=meta["title"],
        heading=meta["heading"],
        text=meta["text"],
    )


def _client(path: Path):
    import chromadb
    from chromadb.config import Settings as ChromaSettings

    # Chroma sends anonymous usage telemetry by default; keep everything local.
    return chromadb.PersistentClient(
        path=str(path), settings=ChromaSettings(anonymized_telemetry=False)
    )


def _embedding_function():
    from chromadb.utils.embedding_functions import SentenceTransformerEmbeddingFunction

    return SentenceTransformerEmbeddingFunction(model_name=EMBEDDING_MODEL)
