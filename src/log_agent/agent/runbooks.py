"""Hand-written runbooks: split into sections, embedded with Ollama, stored in pgvector.

Each Markdown file in the runbooks folder is one runbook (id = file name). The text
before the first "## " heading is the overview; every "## " heading starts a section.
Each section is embedded on its own, with the runbook title in front, so a search can
return the one part that fits (for example the log signs or the next steps).
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg import sql

from log_agent.agent.store import vector_literal

EmbedFn = Callable[[list[str]], list[list[float]]]

# Qwen3-Embedding is trained with an instruction in front of queries (documents get
# none), which improves retrieval. Other embedding models simply see a longer query.
QUERY_INSTRUCTION = (
    "Instruct: Given log templates from an HDFS incident, retrieve the runbook section "
    "that explains the failure and the next steps\nQuery: "
)

SKIP_FILES = {"README.md"}


@dataclass(frozen=True)
class Chunk:
    runbook_id: str
    chunk_no: int
    title: str
    section: str
    body: str

    @property
    def text(self) -> str:
        """The text that is embedded and shown to the model."""
        return f"{self.title}\n{self.section}\n{self.body}"

    @property
    def content_hash(self) -> str:
        return hashlib.sha256(self.text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class SearchHit:
    runbook_id: str
    title: str
    section: str
    body: str
    distance: float  # cosine distance, 0 = same direction


def parse_runbook(runbook_id: str, text: str) -> list[Chunk]:
    lines = text.strip().splitlines()
    if not lines or not lines[0].startswith("# "):
        raise ValueError(f"runbook {runbook_id}: the first line must be a '# ' title")
    title = lines[0][2:].strip()
    chunks: list[Chunk] = []
    section, body = "Overview", []

    def flush():
        content = "\n".join(body).strip()
        if content:
            chunks.append(Chunk(runbook_id, len(chunks), title, section, content))

    for line in lines[1:]:
        if line.startswith("## "):
            flush()
            section, body = line[3:].strip(), []
        else:
            body.append(line)
    flush()
    if not chunks:
        raise ValueError(f"runbook {runbook_id} has no text under its title")
    return chunks


def load_runbooks(folder: Path) -> list[Chunk]:
    files = sorted(p for p in folder.glob("*.md") if p.name not in SKIP_FILES)
    if not files:
        raise FileNotFoundError(f"no runbooks (*.md) in {folder}")
    chunks: list[Chunk] = []
    for path in files:
        chunks += parse_runbook(path.stem, path.read_text(encoding="utf-8"))
    return chunks


@dataclass
class IndexReport:
    embedded: list[str]  # runbook ids embedded in this run
    unchanged: list[str]
    removed: list[str]  # runbook ids whose file is gone
    n_chunks: int


def index_runbooks(
    conn: psycopg.Connection,
    schema: str,
    chunks: Sequence[Chunk],
    embed: EmbedFn,
    embed_model: str,
    force: bool = False,
) -> IndexReport:
    """Embed runbooks that are new or changed (or embedded with another model) and
    replace their rows; drop rows of runbooks whose file was removed."""
    s = sql.Identifier(schema)
    stored: dict[str, set[tuple[str, str]]] = {}
    for rid, chash, model in conn.execute(
        sql.SQL("SELECT runbook_id, content_hash, embed_model FROM {}.runbook_chunks").format(s)
    ).fetchall():
        stored.setdefault(rid, set()).add((chash, model))

    by_runbook: dict[str, list[Chunk]] = {}
    for c in chunks:
        by_runbook.setdefault(c.runbook_id, []).append(c)

    report = IndexReport([], [], sorted(set(stored) - set(by_runbook)), len(chunks))
    todo: list[Chunk] = []
    for rid, cs in by_runbook.items():
        wanted = {(c.content_hash, embed_model) for c in cs}
        if not force and stored.get(rid) == wanted:
            report.unchanged.append(rid)
        else:
            report.embedded.append(rid)
            todo += cs

    vectors = embed([c.text for c in todo]) if todo else []
    if len(vectors) != len(todo):
        raise RuntimeError(f"expected {len(todo)} embeddings, got {len(vectors)}")
    with conn.transaction(), conn.cursor() as cur:
        gone = report.removed + report.embedded
        if gone:
            cur.execute(
                sql.SQL("DELETE FROM {}.runbook_chunks WHERE runbook_id = ANY(%s)").format(s),
                (gone,),
            )
        cur.executemany(
            sql.SQL(
                "INSERT INTO {}.runbook_chunks (runbook_id, chunk_no, title, section, body, "
                "content_hash, embed_model, embedding) VALUES (%s, %s, %s, %s, %s, %s, %s, "
                "%s::vector)"
            ).format(s),
            [
                (c.runbook_id, c.chunk_no, c.title, c.section, c.body, c.content_hash,
                 embed_model, vector_literal(v))
                for c, v in zip(todo, vectors, strict=True)
            ],
        )  # fmt: skip
    return report


def search(
    conn: psycopg.Connection,
    schema: str,
    query: str,
    embed: EmbedFn,
    embed_model: str,
    k: int = 4,
) -> list[SearchHit]:
    """The k sections closest to the query (cosine distance), across all runbooks.

    The runbooks are a few dozen rows, so an exact scan is used; an approximate index
    (HNSW) would only pay off with thousands of sections.
    """
    if k < 1:
        raise ValueError("k must be at least 1")
    vector = embed([QUERY_INSTRUCTION + query])[0]
    try:
        rows = conn.execute(
            sql.SQL(
                "SELECT runbook_id, title, section, body, embedding <=> %s::vector AS distance "
                "FROM {}.runbook_chunks WHERE embed_model = %s "
                "ORDER BY distance, runbook_id, chunk_no LIMIT %s"
            ).format(sql.Identifier(schema)),
            (vector_literal(vector), embed_model, k),
        ).fetchall()
    except psycopg.errors.UndefinedTable as exc:
        raise RuntimeError("runbooks are not indexed yet; run: log-agent-explain index") from exc
    if not rows:
        raise RuntimeError(f"no runbooks indexed with {embed_model}; run: log-agent-explain index")
    return [SearchHit(r, t, sec, b, float(d)) for r, t, sec, b, d in rows]
