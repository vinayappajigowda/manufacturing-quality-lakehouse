"""SOP retrieval for RAG: markdown SOPs -> section chunks -> embeddings -> Chroma vector search.

Embeddings are computed once and stored in a Delta table (governed and auditable);
the agent loads them into an in-memory Chroma collection at start-up.
"""
from __future__ import annotations

import re
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Callable, Sequence

import chromadb
import numpy as np

Embedder = Callable[[Sequence[str]], list[list[float]]]


@dataclass
class Chunk:
    chunk_id: str
    sop_id: str
    title: str
    section: str
    text: str


def parse_sop(markdown: str) -> list[Chunk]:
    """Split one SOP into chunks, one per '## ' section. First line must be '# SOP-XX-000: Title'."""
    lines = markdown.strip().splitlines()
    m = re.match(r"#\s*(SOP-[A-Z]+-\d{3})\s*:\s*(.+)", lines[0])
    if not m:
        raise ValueError(f"SOP must start with '# SOP-XX-000: Title', got: {lines[0]!r}")
    sop_id, title = m.group(1), m.group(2).strip()
    chunks, section, buf = [], None, []

    def flush():
        if section and "".join(buf).strip():
            num = section.split()[0].rstrip(".")
            chunks.append(Chunk(f"{sop_id}#{num}", sop_id, title, section, "\n".join(buf).strip()))

    for line in lines[1:]:
        if line.startswith("## "):
            flush()
            section, buf = line[3:].strip(), []
        else:
            buf.append(line)
    flush()
    return chunks


def load_sops(directory: str | Path) -> list[Chunk]:
    chunks: list[Chunk] = []
    for path in sorted(Path(directory).glob("*.md")):
        chunks.extend(parse_sop(path.read_text(encoding="utf-8")))
    return chunks


class OpenAICompatibleEmbedder:
    """Works with Databricks Foundation Model APIs (e.g. databricks-gte-large-en), OpenAI or Ollama."""

    def __init__(self, client, model: str):
        self.client, self.model = client, model

    def __call__(self, texts: Sequence[str]) -> list[list[float]]:
        resp = self.client.embeddings.create(model=self.model, input=list(texts))
        return [d.embedding for d in resp.data]


class HashingEmbedder:
    """Offline fallback (no model download, deterministic). Lexical, so weaker than a neural embedder."""

    def __init__(self, n_features: int = 2048):
        from sklearn.feature_extraction.text import HashingVectorizer

        self.vec = HashingVectorizer(n_features=n_features, ngram_range=(1, 2), stop_words="english", norm="l2")

    def __call__(self, texts: Sequence[str]) -> list[list[float]]:
        return self.vec.transform(list(texts)).toarray().astype(np.float32).tolist()


class SopStore:
    def __init__(self, chunks: list[Chunk], embedder: Embedder, embeddings: list[list[float]] | None = None):
        self.chunks = {c.chunk_id: c for c in chunks}
        self.embedder = embedder
        if embeddings is None:
            embeddings = embedder([self._doc(c) for c in chunks])
        client = chromadb.EphemeralClient()
        self.collection = client.create_collection(name=f"sops_{uuid.uuid4().hex[:8]}", metadata={"hnsw:space": "cosine"})
        self.collection.add(
            ids=[c.chunk_id for c in chunks],
            embeddings=embeddings,
            documents=[c.text for c in chunks],
            metadatas=[{"sop_id": c.sop_id, "title": c.title, "section": c.section} for c in chunks],
        )

    @staticmethod
    def _doc(c: Chunk) -> str:
        return f"{c.sop_id} {c.title}. {c.section}. {c.text}"

    @property
    def sop_ids(self) -> set[str]:
        return {c.sop_id for c in self.chunks.values()}

    def search(self, query: str, k: int = 4) -> list[dict]:
        res = self.collection.query(query_embeddings=self.embedder([query]), n_results=min(k, len(self.chunks)))
        out = []
        for cid, dist in zip(res["ids"][0], res["distances"][0], strict=True):
            c = self.chunks[cid]
            out.append({**asdict(c), "score": round(1 - float(dist), 4)})
        return out
