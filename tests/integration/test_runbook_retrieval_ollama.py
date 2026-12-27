"""Runbook retrieval with the real embedding model in Ollama, on the labelled queries in
evals/runbook_retrieval.csv. Throwaway schema. The threshold is a floor that catches a
broken pipeline (wrong model, empty vectors, bad prefix), not a quality target; the
measured numbers come from `emberwatch explain eval`.
"""

from pathlib import Path

import pytest
from psycopg import sql

from emberwatch.agent import runbooks
from emberwatch.agent import store as agent_store
from emberwatch.agent.cli import DEFAULT_EVAL_CASES, load_eval_cases, retrieval_scores
from emberwatch.mcp_server.server import ollama_embedder

pytestmark = [pytest.mark.integration, pytest.mark.ollama]

ROOT = Path(__file__).resolve().parents[2]


def test_real_embeddings_find_the_right_runbook(settings, ingest_schema, runbooks_dir):
    conn, base = ingest_schema
    schema = f"{base}_agent"
    embed = ollama_embedder(settings)
    try:
        agent_store.create_tables(conn, schema)
        report = runbooks.index_runbooks(
            conn, schema, runbooks.load_runbooks(runbooks_dir), embed, settings.embed_model
        )
        assert report.embedded
        cases = load_eval_cases(ROOT / DEFAULT_EVAL_CASES)
        ranked = []
        for query, _ in cases:
            hits = runbooks.search(conn, schema, query, embed, settings.embed_model, k=12)
            ranked.append(list(dict.fromkeys(h.runbook_id for h in hits)))
        scores = retrieval_scores(ranked, [e for _, e in cases])
        print(scores)
        assert scores["hit@3"] >= 0.6, scores
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
