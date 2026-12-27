"""Hand-written runbooks: split into sections, embedded with Ollama, stored in pgvector.

Each Markdown file in the runbooks folder is one runbook (id = file name). The text
before the first "## " heading is the overview; every "## " heading starts a section.
Each section is embedded on its own, with the runbook title in front, so a search can
return the one part that fits (for example the log signs or the next steps).

A line "Systems: HDFS, Hadoop" under the title limits a runbook to logs of those formats, so
that its advice is not given for another system. Runbooks without it are for any log.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import psycopg
from psycopg import sql

from emberwatch.agent.store import vector_literal
from emberwatch.db import NotBuilt

EmbedFn = Callable[[list[str]], list[list[float]]]

# Qwen3-Embedding is trained with an instruction in front of queries (documents get
# none), which improves retrieval. Other embedding models simply see a longer query.
QUERY_INSTRUCTION = (
    "Instruct: Given log templates from an incident, retrieve the runbook section "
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


def runbooks_of_other_systems(system: str) -> list[str]:
    """Ids of the runbooks that are not for logs of this format."""
    folder = runbooks_dir()
    files = [p for p in folder.glob("*.md") if p.name not in SKIP_FILES] if folder.is_dir() else []
    named = {p.stem: _SYSTEMS.search(p.read_text(encoding="utf-8")) for p in files}
    return sorted(
        i for i, m in named.items() if m and system not in [s.strip() for s in m[1].split(",")]
    )


def parse_runbook(runbook_id: str, text: str) -> list[Chunk]:
    lines = _SYSTEMS.sub("", text).strip().splitlines()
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


def runbooks_dir() -> Path:
    """runbooks/ in the current folder, else the one of the project itself, so that
    Emberwatch also works from another folder."""
    here = Path("runbooks")
    return here if here.is_dir() else Path(__file__).resolve().parents[3] / "runbooks"


def next_steps(runbook_id: str) -> SearchHit | None:
    """The "Next steps" section of a runbook file. A search often finds the log signs of the
    right runbook but not its advice, which the agent needs."""
    if not runbooks_dir().is_dir():
        return None
    for c in load_runbooks(runbooks_dir()):
        if c.runbook_id == runbook_id and "next" in c.section.lower():
            return SearchHit(c.runbook_id, c.title, c.section, c.body, 0.0)
    return None


def search_files(chunks: Sequence[Chunk], query: str, k: int = 4) -> list[SearchHit]:
    """The k best sections by shared words (TF-IDF), without a database or a model. Used when
    the embedded runbooks cannot be reached. Sections that share no word are left out."""
    from sklearn.feature_extraction.text import TfidfVectorizer  # slow to import

    words = TfidfVectorizer(token_pattern=r"[A-Za-z]{2,}", stop_words="english", sublinear_tf=True)
    matrix = words.fit_transform([c.text for c in chunks])
    scores = (matrix @ words.transform([query]).T).toarray().ravel()
    best = sorted(range(len(chunks)), key=lambda i: -scores[i])[:k]
    return [
        SearchHit(c.runbook_id, c.title, c.section, c.body, 1.0 - float(scores[i]))
        for i in best
        if scores[i] > 0 and (c := chunks[i])
    ]


RetrievalMode = Literal["vector", "keyword", "hybrid"]
RRF_K = 60  # reciprocal rank fusion constant (the usual value from the RRF paper)
_WORD = re.compile(r"[A-Za-z]{2,}")
_SYSTEMS = re.compile(r"^Systems:(.*)$", re.MULTILINE)


def keyword_query(query: str, limit: int = 60) -> str:
    """An OR tsquery over the words of the query, for to_tsquery('english', ...).

    Only letters are kept, so the string is always a valid tsquery and cannot inject
    tsquery operators. Placeholders such as <BLOCK_ID> become plain words.
    """
    words = list(dict.fromkeys(w.lower() for w in _WORD.findall(query)))[:limit]
    return " | ".join(words)


def search(
    conn: psycopg.Connection,
    schema: str,
    query: str,
    embed: EmbedFn,
    embed_model: str,
    k: int = 4,
    mode: RetrievalMode = "hybrid",
    without: Sequence[str] = (),
) -> list[SearchHit]:
    """The k best runbook sections for the query, across all runbooks but those in without.

    vector   cosine distance between embeddings (pgvector)
    keyword  PostgreSQL full-text rank (english stemming) over title, section and body
    hybrid   reciprocal rank fusion of both rankings: 1/(60 + vector rank) +
             1/(60 + keyword rank). A section that shares a rare, telling word with
             the query (for example "Interrupted") moves up even when its embedding is
             close to a section about a similar-looking normal message.

    The runbooks are a few dozen rows, so exact scans are used; an approximate index
    (HNSW) would only pay off with thousands of sections. distance is always the
    cosine distance, whatever the ranking.
    """
    if k < 1:
        raise ValueError("k must be at least 1")
    if mode not in ("vector", "keyword", "hybrid"):
        raise ValueError(f"unknown retrieval mode {mode!r}")
    vector = embed([QUERY_INSTRUCTION + query])[0]
    terms = keyword_query(query)
    order = {
        "vector": sql.SQL("v_rank"),
        "keyword": sql.SQL("coalesce(k_rank, 1000000), v_rank"),
        "hybrid": sql.SQL("rrf DESC, v_rank"),
    }[mode]
    try:
        rows = conn.execute(
            sql.SQL(
                """
                WITH scored AS (
                    SELECT runbook_id, chunk_no, title, section, body,
                           embedding <=> %(vec)s::vector AS distance,
                           CASE WHEN %(terms)s = '' THEN 0
                                ELSE ts_rank_cd(search_text, to_tsquery('english', %(terms)s))
                           END AS k_score
                    FROM {s}.runbook_chunks WHERE embed_model = %(model)s
                    AND NOT runbook_id = ANY(%(without)s)
                ), ranked AS (
                    SELECT *,
                           rank() OVER (ORDER BY distance, runbook_id, chunk_no) AS v_rank,
                           CASE WHEN k_score > 0 THEN
                               rank() OVER (ORDER BY k_score DESC, runbook_id, chunk_no)
                           END AS k_rank
                    FROM scored
                )
                SELECT runbook_id, title, section, body, distance,
                       1.0 / (%(rrf)s + v_rank)
                       + coalesce(1.0 / (%(rrf)s + k_rank), 0) AS rrf
                FROM ranked
                ORDER BY {order}, runbook_id, chunk_no
                LIMIT %(k)s
                """
            ).format(s=sql.Identifier(schema), order=order),
            {"vec": vector_literal(vector), "terms": terms, "model": embed_model,
             "rrf": RRF_K, "k": k, "without": list(without)},
        ).fetchall()  # fmt: skip
    except psycopg.errors.UndefinedTable as exc:
        raise NotBuilt("runbooks are not indexed yet; run: emberwatch explain index") from exc
    if not rows:
        raise NotBuilt(f"no runbooks indexed with {embed_model}; run: emberwatch explain index")
    return [SearchHit(r, t, sec, b, float(d)) for r, t, sec, b, d, _ in rows]
