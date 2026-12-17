"""Full deploy-diff flow on a synthetic HDFS-style log:
batch load -> labels -> dbt build (minute counts, error flags, data-quality tests) ->
suggest a deploy time -> diff the windows around it -> save it.

The log covers 20:00 to 21:59. One normal block is written every minute, and from 21:00
a second block that fails with exception lines is written every minute as well. So the suggested
deploy time must be 21:00 and the diff must report the exception templates as new.
Everything runs in throwaway schemas.
"""

from datetime import datetime
from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner
from psycopg import sql

from log_agent.deploy_diff import store
from log_agent.deploy_diff.suggest import suggest
from log_agent.deploy_diff.windows import WindowSpec, data_range, run_diff, summarize
from log_agent.ingestion.batch import run_batch
from log_agent.ingestion.labels import load_labels

pytestmark = pytest.mark.e2e

DBT_DIR = Path(__file__).resolve().parents[2] / "dbt"
NORMAL = "blk_1111111111111111111"
FAILING = "blk_-4444444444444444444"


def _bodies(sample: list[str], block: str) -> list[str]:
    """Level, component and message of the sample lines that name only this block."""
    return [ln.split(" ", 3)[3] for ln in sample if block in ln and ln.count("blk_") == 1]


@pytest.fixture
def deploy_log(tmp_path, fixtures_dir):
    sample = (fixtures_dir / "hdfs_sample.log").read_text(encoding="utf-8").splitlines()
    normal, failing = _bodies(sample, NORMAL), _bodies(sample, FAILING)
    lines, labels = [], ["BlockId,Label"]
    for minute in range(120):
        hh, mm = divmod(20 * 60 + minute, 60)
        blocks = [(NORMAL, normal, False)]
        if minute >= 60:
            blocks.append((FAILING, failing, True))
        for k, (old, bodies, fails) in enumerate(blocks):
            new = f"blk_{8_000_000_000 + 1000 * k + minute}"
            for i, body in enumerate(bodies):
                ss = (30 * k + i) % 60
                lines.append(f"081110 {hh:02d}{mm:02d}{ss:02d} 100 {body.replace(old, new)}")
            labels.append(f"{new},{'Anomaly' if fails else 'Normal'}")
    log_path, label_path = tmp_path / "deploy.log", tmp_path / "deploy_labels.csv"
    log_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    label_path.write_text("\n".join(labels) + "\n", encoding="utf-8")
    return log_path, label_path


def test_ingest_build_suggest_and_diff(ingest_schema, deploy_log, monkeypatch, tmp_path):
    conn, schema = ingest_schema
    log_path, label_path = deploy_log
    run_batch(conn, schema, log_path, log_path.name, log=lambda *_: None)
    load_labels(conn, schema, label_path)

    analytics, saved = f"{schema}_analytics", f"{schema}_diff"
    monkeypatch.setenv("RAW_SCHEMA", schema)
    monkeypatch.setenv("DBT_SCHEMA", analytics)
    try:
        res = dbtRunner().invoke(
            [
                "build",
                "--project-dir", str(DBT_DIR),
                "--profiles-dir", str(DBT_DIR),
                "--target-path", str(tmp_path / "target"),
                "--log-path", str(tmp_path / "logs"),
            ]
        )  # fmt: skip
        assert res.success, "dbt build failed; see the dbt output above"
        assert data_range(conn, analytics) == (
            datetime(2008, 11, 10, 20, 0),
            datetime(2008, 11, 10, 21, 59),
        )

        deploy = datetime(2008, 11, 10, 21, 0)
        picks = suggest(conn, analytics, before_minutes=30, after_minutes=30)
        assert picks[0].at == deploy
        assert picks[0].share_before == 0

        result = run_diff(conn, analytics, WindowSpec(deploy, 60, 60))
        new_errors = [c for c in result.changes if c.change == "new" and c.is_error]
        assert new_errors, "the exception templates should be new after 21:00"
        assert not any(c.seen_earlier for c in new_errors)
        assert not [c for c in result.changes if c.change == "vanished" and c.is_error]
        assert result.error_lines_before == 0 and result.error_lines_after > 0

        store.create_tables(conn, saved)
        diff_id = store.save_diff(conn, saved, result, summarize(result), "suggested")
        n_saved = conn.execute(
            sql.SQL("SELECT count(*) FROM {}.diff_templates WHERE diff_id = %s").format(
                sql.Identifier(saved)
            ),
            (diff_id,),
        ).fetchone()[0]
        assert n_saved == len(result.changes)
    finally:
        for s in (analytics, saved):
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(s)))
