"""PostgreSQL + pgvector integration tests. Also run in CI against a service container."""

import pytest

pytestmark = pytest.mark.integration


def test_server_reachable(pg_conn):
    assert pg_conn.execute("SELECT 1").fetchone()[0] == 1


def test_pgvector_extension_installed(pg_conn):
    row = pg_conn.execute("SELECT extversion FROM pg_extension WHERE extname = 'vector'").fetchone()
    assert row is not None, "pgvector missing: was docker/postgres/init mounted on first start?"


def test_vector_nearest_neighbour(pg_conn):
    pg_conn.execute("CREATE TEMP TABLE t_vec (id int, v vector(3))")
    pg_conn.execute("INSERT INTO t_vec VALUES (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0,0,1]')")
    nearest = pg_conn.execute(
        "SELECT id FROM t_vec ORDER BY v <=> %s::vector LIMIT 1", ("[0.9,0.1,0]",)
    ).fetchone()[0]
    assert nearest == 1
