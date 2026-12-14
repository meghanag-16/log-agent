"""End-to-end test of the local stack.

Flow: embed runbook snippets with Ollama -> store them in pgvector -> embed a query
-> retrieve the closest runbook -> ask the LLM for a JSON answer that uses it.
This is the same shape as the planned runbook retrieval flow, on toy data.
Everything is in a TEMP table and rolled back, so the database is left unchanged.
"""

import pytest

from log_agent import ollama_client

pytestmark = [pytest.mark.e2e, pytest.mark.ollama]

RUNBOOKS = {
    "datanode-timeout": "DataNode stops responding; check network and disk on the DataNode host.",
    "disk-full": "Disk usage reached 100 percent; free space or add a volume.",
    "auth-failure": "Repeated login failures; check credentials and lock the account if needed.",
}


def _vec(values):
    return "[" + ",".join(str(x) for x in values) + "]"


def test_retrieve_then_explain(settings, pg_conn):
    names = list(RUNBOOKS)
    vectors = ollama_client.embed(
        settings.ollama_host, settings.embed_model, [RUNBOOKS[n] for n in names]
    )
    dim = len(vectors[0])

    pg_conn.execute(f"CREATE TEMP TABLE t_runbooks (name text, body text, emb vector({dim}))")
    with pg_conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO t_runbooks VALUES (%s, %s, %s::vector)",
            [(n, RUNBOOKS[n], _vec(v)) for n, v in zip(names, vectors, strict=True)],
        )

    query = "Receiving block timed out waiting for DataNode response"
    q_vec = ollama_client.embed(settings.ollama_host, settings.embed_model, [query])[0]
    name, body = pg_conn.execute(
        "SELECT name, body FROM t_runbooks ORDER BY emb <=> %s::vector LIMIT 1", (_vec(q_vec),)
    ).fetchone()
    assert name == "datanode-timeout"

    answer = ollama_client.generate_json(
        settings.ollama_host,
        settings.llm_model,
        "You explain log anomalies. Use only the runbook below.\n"
        f"<runbook>{body}</runbook>\n<log>{query}</log>\n"
        'Reply as JSON with keys "summary", "likely_cause", "suggested_next_step".',
    )
    for key in ("summary", "likely_cause", "suggested_next_step"):
        assert isinstance(answer.get(key), str) and answer[key].strip(), key
