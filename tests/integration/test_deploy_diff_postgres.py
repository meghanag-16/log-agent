"""Deploy-diff against the real PostgreSQL container, on tables written directly.

The three dbt tables the diff reads are created by hand in a throwaway schema, so this
test does not depend on dbt. Saved diffs go to a second throwaway schema.

Data: two hours, 20:00 to 21:59. Template 1 (info) has 10 lines every minute. Error
template 2 stops at 21:00, error template 3 starts at 21:00, and error template 4 goes
from 1 to 6 lines a minute at 21:00.
"""

import dataclasses
from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from psycopg import sql

from log_agent.api.app import create_app
from log_agent.deploy_diff import store
from log_agent.deploy_diff.suggest import suggest
from log_agent.deploy_diff.windows import WindowSpec, data_range, run_diff

pytestmark = pytest.mark.integration

T0 = datetime(2008, 11, 10, 20, 0)
DEPLOY = datetime(2008, 11, 10, 21, 0)


@pytest.fixture
def diff_schemas(ingest_schema):
    conn, base = ingest_schema
    tables, saved = f"{base}_dd", f"{base}_saved"
    t = sql.Identifier(tables)
    conn.execute(sql.SQL("CREATE SCHEMA {}").format(t))
    conn.execute(
        sql.SQL(
            "CREATE TABLE {}.template_minute_counts (dataset text, minute timestamp, "
            "template_id int, n_lines bigint)"
        ).format(t)
    )
    conn.execute(
        sql.SQL(
            "CREATE TABLE {}.template_error_flags (dataset text, template_id int, template text, "
            "is_error boolean, first_ts timestamp)"
        ).format(t)
    )
    conn.execute(
        sql.SQL(
            "CREATE TABLE {}.minute_totals (dataset text, minute timestamp, n_lines bigint, "
            "n_error_lines bigint)"
        ).format(t)
    )
    flags = [
        ("HDFS_v1", 1, "Receiving block <*> src: <*> dest: <*>", False, T0),
        ("HDFS_v1", 2, "PendingReplicationMonitor timed out block <*>", True, T0),
        ("HDFS_v1", 3, "Exception in receiveBlock for block <*> <*>", True, DEPLOY),
        ("HDFS_v1", 4, "writeBlock <*> received exception <*>", True, T0),
    ]
    counts, totals = [], []
    for i in range(120):
        minute = T0 + timedelta(minutes=i)
        after = minute >= DEPLOY
        per = {1: 10, 2: 0 if after else 1, 3: 5 if after else 0, 4: 6 if after else 1}
        counts += [("HDFS_v1", minute, tid, n) for tid, n in per.items() if n]
        totals.append(("HDFS_v1", minute, sum(per.values()), per[2] + per[3] + per[4]))
        # Another dataset with a huge error burst in the same minutes must not show up.
        counts.append(("BGL", minute, 3, 1000))
        totals.append(("BGL", minute, 1000, 1000))
    flags.append(("BGL", 3, "a BGL template", True, T0))
    with conn.cursor() as cur:
        cur.executemany(
            sql.SQL("INSERT INTO {}.template_error_flags VALUES (%s, %s, %s, %s, %s)").format(t),
            flags,
        )
        cur.executemany(
            sql.SQL("INSERT INTO {}.template_minute_counts VALUES (%s, %s, %s, %s)").format(t),
            counts,
        )
        cur.executemany(
            sql.SQL("INSERT INTO {}.minute_totals VALUES (%s, %s, %s, %s)").format(t), totals
        )
    try:
        yield conn, tables, saved
    finally:
        for s in (tables, saved):
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(s)))


def test_diff_finds_new_vanished_and_spiking_templates(diff_schemas):
    conn, tables, saved = diff_schemas
    result = run_diff(conn, tables, WindowSpec(DEPLOY, 60, 60))
    assert (result.lines_before, result.lines_after) == (60 * 12, 60 * 21)
    assert {c.template_id: c.change for c in result.changes} == {
        2: "vanished",
        3: "new",
        4: "spike",
    }
    assert data_range(conn, tables) == (T0, T0 + timedelta(minutes=119))

    store.create_tables(conn, saved)
    diff_id = store.save_diff(conn, saved, result)
    n = conn.execute(
        sql.SQL("SELECT count(*) FROM {}.diff_templates WHERE diff_id = %s").format(
            sql.Identifier(saved)
        ),
        (diff_id,),
    ).fetchone()[0]
    assert n == 3


def test_report_shows_the_rise_with_its_saved_summary(diff_schemas, settings, tmp_path):
    """Only a diff of the same minute and the same two windows, with a summary, belongs to it."""
    conn, tables, saved = diff_schemas
    s = dataclasses.replace(
        settings, dbt_schema=tables, diff_schema=saved, readonly_database_url=None
    )
    store.create_tables(conn, saved)
    for at, before, after, summary in (
        (DEPLOY, 60, 60, "errors rose"),
        (DEPLOY, 60, 30, "other window"),
        (DEPLOY, 30, 60, "other window"),
        (DEPLOY - timedelta(minutes=1), 60, 60, "other minute"),
        (DEPLOY, 60, 60, None),
    ):
        store.save_diff(conn, saved, run_diff(conn, tables, WindowSpec(at, before, after)), summary)
    client = TestClient(create_app(s, dbt_target=tmp_path))
    rises = client.get("/report").json()["rises"]
    assert [(r["rank"], r["at"], r["jump_points"]) for r in rises] == [
        (1, "2008-11-10 21:00:00", 35.71)
    ]
    assert rises[0]["diff"]["summary"] == "errors rose"


def test_window_without_lines_is_an_error(diff_schemas):
    conn, tables, _ = diff_schemas
    with pytest.raises(ValueError, match="after window has no log lines"):
        run_diff(conn, tables, WindowSpec(T0 + timedelta(minutes=120), 30, 30))
    for before, after in ((0, 30), (30, 0)):
        with pytest.raises(ValueError, match="at least 1 minute"):
            suggest(conn, tables, before, after)
    with pytest.raises(ValueError, match="before window has no log lines"):
        run_diff(conn, tables, WindowSpec(T0, 30, 30))


def test_suggest_finds_the_deploy_minute(diff_schemas):
    conn, tables, _ = diff_schemas
    picks = suggest(conn, tables, before_minutes=30, after_minutes=30, top=3)
    assert picks[0].at == DEPLOY
    assert picks[0].share_before == pytest.approx(2 / 12)
    assert picks[0].share_after == pytest.approx(11 / 21)
    # Only one pick per incident: the rest are at least 30 minutes away.
    assert all(abs((p.at - DEPLOY).total_seconds()) >= 30 * 60 for p in picks[1:])


def test_missing_dbt_tables_give_a_clear_error(ingest_schema):
    conn, base = ingest_schema
    with pytest.raises(RuntimeError, match="run dbt build first"):
        run_diff(conn, base, WindowSpec(DEPLOY))
    with pytest.raises(RuntimeError, match="run dbt build first"):
        suggest(conn, base)
