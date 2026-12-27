"""Command line entry point:  uv run emberwatch explain <command>

Commands
  index      embed the runbooks folder with Ollama and store it in pgvector
  search     show the runbook sections closest to a text
  eval       retrieval hit rate on a labelled set of queries
  anomaly    explain one flagged block
  top        explain the N highest-scoring flagged test blocks of the newest run
  diff       explain a saved deploy-diff and store its summary
  list       saved explanations

Needs: Ollama with both models, the dbt build, detection results (anomaly, top) and
saved diffs (diff). The agent reaches the data only through the read-only MCP tools.
"""

from __future__ import annotations

import argparse
import csv
import sys
import uuid
from pathlib import Path

from psycopg import sql

from emberwatch import db
from emberwatch.agent import runbooks, service, store
from emberwatch.agent.graph import EmberwatchAgent, ToolCallError
from emberwatch.agent.schemas import ExplanationError
from emberwatch.config import Settings, load_settings
from emberwatch.mcp_server import tools
from emberwatch.mcp_server.server import ollama_embedder
from emberwatch.state import load_config_env, project_path

DEFAULT_RUNBOOKS = project_path("runbooks")
DEFAULT_EVAL_CASES = project_path("evals/runbook_retrieval.csv")


def cmd_index(args, s: Settings) -> int:
    chunks = runbooks.load_runbooks(args.dir)
    with db.connect(s.database_url) as conn:
        store.create_tables(conn, s.agent_schema)
        report = runbooks.index_runbooks(
            conn, s.agent_schema, chunks, ollama_embedder(s), s.embed_model, force=args.force
        )
    print(f"{report.n_chunks} sections in {len(set(c.runbook_id for c in chunks))} runbooks")
    print(f"embedded:  {', '.join(report.embedded) or '-'}")
    print(f"unchanged: {', '.join(report.unchanged) or '-'}")
    if report.removed:
        print(f"removed:   {', '.join(report.removed)} (file no longer exists)")
    return 0


def cmd_search(args, s: Settings) -> int:
    mode = args.mode or s.retrieval_mode
    with db.connect_readonly(s.reader_url, s.db_statement_timeout_ms) as conn:
        hits = runbooks.search(
            conn, s.agent_schema, args.query, ollama_embedder(s), s.embed_model, args.k, mode,
        )  # fmt: skip
    # Results are in rank order for the chosen mode. The vector distance is shown for
    # reference only: in keyword and hybrid mode it is not what decides the order.
    print(f"retrieval mode: {mode}")
    for rank, h in enumerate(hits, start=1):
        print(f"{rank}. {h.runbook_id}  [{h.section}]  vector distance {h.distance:.4f}")
    return 0


def load_eval_cases(path: Path) -> list[tuple[str, str]]:
    with path.open(encoding="utf-8", newline="") as f:
        return [(row["query"], row["expected_runbook"]) for row in csv.DictReader(f)]


def retrieval_scores(ranked: list[list[str]], expected: list[str]) -> dict[str, float]:
    """hit@1, hit@3 and mean reciprocal rank over runbook ids ranked per query."""
    n = len(expected)
    hit1 = sum(r[:1] == [e] for r, e in zip(ranked, expected, strict=True)) / n
    hit3 = sum(e in r[:3] for r, e in zip(ranked, expected, strict=True)) / n
    mrr = sum(
        1 / (r.index(e) + 1) if e in r else 0.0 for r, e in zip(ranked, expected, strict=True)
    )
    return {"hit@1": hit1, "hit@3": hit3, "mrr": mrr / n}


MODES = ("vector", "keyword", "hybrid")


def _memo(embed):
    """Embed each distinct text once, so comparing modes costs one model call per query."""
    seen: dict[str, list[float]] = {}

    def wrapped(texts: list[str]) -> list[list[float]]:
        missing = [t for t in texts if t not in seen]
        if missing:
            seen.update(zip(missing, embed(missing), strict=True))
        return [seen[t] for t in texts]

    return wrapped


def cmd_eval(args, s: Settings) -> int:
    cases = load_eval_cases(args.cases)
    embed = _memo(ollama_embedder(s))
    modes = MODES if args.mode == "all" else (args.mode or s.retrieval_mode,)
    results: dict[str, dict[str, float]] = {}
    with db.connect_readonly(s.reader_url, s.db_statement_timeout_ms) as conn:
        for mode in modes:
            ranked: list[list[str]] = []
            print(f"retrieval mode: {mode}")
            for query, expected in cases:
                hits = runbooks.search(
                    conn, s.agent_schema, query, embed, s.embed_model, k=12, mode=mode
                )
                ids = list(dict.fromkeys(h.runbook_id for h in hits))
                ranked.append(ids)
                mark = (
                    "ok " if ids[:1] == [expected] else ("top3" if expected in ids[:3] else "MISS")
                )
                print(f"{mark}  expected {expected:<26} got {', '.join(ids[:3])}")
            results[mode] = retrieval_scores(ranked, [e for _, e in cases])
            print()
    print(f"{len(cases)} queries, {s.embed_model}")
    for mode, sc in results.items():
        print(f"{mode:<8} hit@1 {sc['hit@1']:.2f}  hit@3 {sc['hit@3']:.2f}  MRR {sc['mrr']:.2f}")
    return 0


def _agent(args, s: Settings) -> EmberwatchAgent:
    if args.no_cache:
        return EmberwatchAgent(s, stdio=args.stdio, k=args.k, cache=None)
    return EmberwatchAgent(s, stdio=args.stdio, k=args.k)


def cmd_anomaly(args, s: Settings) -> int:
    agent = _agent(args, s)
    with db.connect(s.database_url) as conn:
        result, eid = service.explain_anomaly(
            None if args.no_save else conn, s, agent, args.block_id, args.run_id
        )
    print("\n".join(service.format_result(result, eid)))
    return 0


def cmd_top(args, s: Settings) -> int:
    with db.connect_readonly(s.reader_url, s.db_statement_timeout_ms) as ro:
        found = tools.list_anomalies(ro, s.detection_schema, None, args.model, args.n)
    if not found["blocks"]:
        print("no flagged test blocks in the newest run")
        return 0
    agent = _agent(args, s)
    with db.connect(s.database_url) as conn:
        for b in found["blocks"]:
            result, eid = service.explain_anomaly(
                None if args.no_save else conn, s, agent, b["block_id"], found["run_id"]
            )
            print("\n".join(service.format_result(result, eid)))
            print()
    return 0


def cmd_diff(args, s: Settings) -> int:
    agent = _agent(args, s)
    with db.connect(s.database_url) as conn:
        result, eid = service.explain_diff(None if args.no_save else conn, s, agent, args.diff_id)
    print("\n".join(service.format_result(result, eid)))
    if eid and result.source != "fallback":
        print(f"summary stored on diff {args.diff_id}")
    elif eid:
        print("no model answer, so the diff keeps no summary; run this command again later")
    return 0


def cmd_list(args, s: Settings) -> int:
    with db.connect(s.database_url) as conn:
        store.create_tables(conn, s.agent_schema)
        where = sql.SQL("WHERE kind = %s") if args.kind else sql.SQL("")
        params = (args.kind, args.limit) if args.kind else (args.limit,)
        rows = conn.execute(
            sql.SQL(
                "SELECT explanation_id, created_at, kind, target_id, llm_model, latency_ms, "
                "source, summary FROM {}.explanations {} ORDER BY created_at DESC LIMIT %s"
            ).format(sql.Identifier(s.agent_schema), where),
            params,
        ).fetchall()
    if not rows:
        print("no explanations yet; run: emberwatch explain top")
        return 0
    for eid, created, kind, target, model, ms, source, summary in rows:
        print(
            f"{eid}  {created:%Y-%m-%d %H:%M}  {kind:<7} {target}  {model}  "
            f"{ms / 1000:.1f} s  {source}"
        )
        print(f"    {summary}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="emberwatch explain", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)

    ix = sub.add_parser("index", help="embed and store the runbooks")
    ix.add_argument("--dir", type=Path, default=DEFAULT_RUNBOOKS)
    ix.add_argument("--force", action="store_true", help="embed every runbook again")
    ix.set_defaults(func=cmd_index)

    se = sub.add_parser("search", help="closest runbook sections to a text")
    se.add_argument("query")
    se.add_argument("--k", type=int, default=4)
    se.add_argument("--mode", choices=MODES, help="default: RETRIEVAL_MODE (hybrid)")
    se.set_defaults(func=cmd_search)

    ev = sub.add_parser("eval", help="retrieval hit rate on labelled queries")
    ev.add_argument("--cases", type=Path, default=DEFAULT_EVAL_CASES)
    ev.add_argument(
        "--mode", choices=[*MODES, "all"], help="default: RETRIEVAL_MODE; all = compare"
    )
    ev.set_defaults(func=cmd_eval)

    def add_agent_options(sp):
        sp.add_argument("--k", type=int, default=4, help="runbook sections in the prompt (4)")
        sp.add_argument(
            "--stdio", action="store_true", help="run the MCP server as a subprocess over stdio"
        )
        sp.add_argument("--no-save", action="store_true", help="print only, do not store")
        sp.add_argument(
            "--no-cache", action="store_true", help="always ask the model, ignore the cache"
        )

    an = sub.add_parser("anomaly", help="explain one flagged block")
    an.add_argument("block_id")
    an.add_argument("--run-id", help="detection run (default: newest that flagged the block)")
    add_agent_options(an)
    an.set_defaults(func=cmd_anomaly)

    tp = sub.add_parser("top", help="explain the top flagged test blocks of the newest run")
    tp.add_argument("--n", type=int, default=3)
    tp.add_argument("--model", default="random_forest")
    add_agent_options(tp)
    tp.set_defaults(func=cmd_top)

    df = sub.add_parser("diff", help="explain a saved deploy-diff")
    df.add_argument("diff_id", type=uuid.UUID)
    add_agent_options(df)
    df.set_defaults(func=cmd_diff)

    ls = sub.add_parser("list", help="saved explanations")
    ls.add_argument("--kind", choices=["anomaly", "diff"])
    ls.add_argument("--limit", type=int, default=10)
    ls.set_defaults(func=cmd_list)
    return p


def main(argv: list[str] | None = None) -> int:
    load_config_env()
    args = build_parser().parse_args(argv)
    try:
        return args.func(args, load_settings())
    except (ToolCallError, ExplanationError, tools.NotFound, FileNotFoundError) as exc:
        print(f"error: {exc}")
    except (RuntimeError, OSError) as exc:  # Ollama down, tables missing, ...
        print(f"error: {type(exc).__name__}: {exc}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
