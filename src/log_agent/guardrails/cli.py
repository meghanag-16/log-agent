"""Command line entry point:  uv run --env-file .env log-agent-guard <command>

Commands
  reader-role   create or update the SELECT-only role (READONLY_USER, READONLY_PASSWORD)
                and grant it read access to the project's schemas; run again after a new
                schema appears
  check-reader  log in as that role and show that it can read but not write, and cannot
                read unmasked log text
  scan          check every Drain3 template (and with --lines, every masked log line)
                against the injection rules and report what matches
  names         which values in template slots the name-masking rule would replace
                (one capitalised word of letters, not a template word or a known log
                word), counted over every masked log line
  cache         explanation cache size, hits and the share of explanations it served
"""

from __future__ import annotations

import argparse
import sys
import time
from collections import Counter

import psycopg
from psycopg import sql

from log_agent import db
from log_agent.agent import store as agent_store
from log_agent.config import Settings, load_settings
from log_agent.guardrails import cache, injection, roles
from log_agent.masking.name_slots import KNOWN_LOG_WORDS, NAME_SHAPE_SQL


def project_schemas(s: Settings) -> list[str]:
    return [s.raw_schema, s.dbt_schema, s.detection_schema, s.diff_schema, s.agent_schema]


def cmd_reader_role(args, s: Settings) -> int:
    import os

    password = os.getenv("READONLY_PASSWORD", "")
    with db.connect(s.database_url) as conn:
        # The agent schema is created here if needed, so the reader can see it from the
        # start (the explanation cache is read through this role).
        agent_store.create_tables(conn, s.agent_schema)
        report = roles.ensure_reader_role(
            conn, s.readonly_user, password, project_schemas(s), s.raw_schema, s.dbt_schema
        )
    print(f"role {report.role} {'created' if report.created else 'updated'}")
    print(f"read access to: {', '.join(report.schemas)}")
    if report.missing_schemas:
        print(
            f"not there yet: {', '.join(report.missing_schemas)} "
            "(run this command again after they are created)"
        )
    print(f"{s.raw_schema}.raw_logs: every column except content and params (unmasked)")
    print(f"{s.dbt_schema}.line_params: no access (unmasked values)")
    return 0


def cmd_check_reader(args, s: Settings) -> int:
    if not s.readonly_database_url:
        print("READONLY_PASSWORD is not set, so the agent still uses the main role")
        print("(inside read-only transactions). Set it in .env, then run:")
        print("  log-agent-guard reader-role")
        return 1
    probe = roles.probe_reader(s.readonly_database_url, s.agent_schema, s.raw_schema)
    for line in probe.detail:
        print(line)
    ok = probe.can_select and probe.write_blocked and probe.unmasked_blocked
    print("OK: read-only role works as intended" if ok else "PROBLEM: see the lines above")
    return 0 if ok else 1


def cmd_scan(args, s: Settings) -> int:
    with db.connect_readonly(s.reader_url, 0) as conn:
        templates = conn.execute(
            sql.SQL(
                "SELECT dataset, template_id, template FROM {}.templates "
                "ORDER BY dataset, template_id"
            ).format(sql.Identifier(s.raw_schema))
        ).fetchall()
        flagged = [(ds, tid, t, injection.scan(t)) for ds, tid, t in templates]
        flagged = [f for f in flagged if f[3]]
        print(f"templates: {len(templates)} checked, {len(flagged)} flagged")
        for ds, tid, text, rules in flagged:
            print(f"  {ds} template {tid} ({', '.join(rules)}): {text[:150]}")
        if not args.lines:
            return 0
        started = time.perf_counter()
        n, hits, by_rule, examples = 0, 0, Counter(), []
        limit = sql.SQL("")
        if args.max_lines:
            limit = sql.SQL("LIMIT {}").format(sql.Literal(args.max_lines))
        with conn.transaction(), conn.cursor(name="scan_lines") as cur:
            cur.itersize = 20_000
            cur.execute(
                sql.SQL(
                    "SELECT dataset || '/' || source, line_no, content_masked FROM {}.raw_logs "
                    "ORDER BY dataset, source, line_no {}"
                ).format(sql.Identifier(s.raw_schema), limit)
            )
            for source, line_no, text in cur:
                n += 1
                rules = injection.scan(text)
                if rules:
                    hits += 1
                    by_rule.update(rules)
                    if len(examples) < 10:
                        examples.append((source, line_no, rules, text))
        took = time.perf_counter() - started
        print(f"lines: {n:,} checked in {took:.1f} s, {hits:,} flagged")
        for rule, count in by_rule.most_common():
            print(f"  {rule}: {count:,}")
        for source, line_no, rules, text in examples:
            print(f"  {source}:{line_no} ({', '.join(rules)}): {text[:150]}")
    return 0


_NAMES_SQL = """
WITH lines AS (
    SELECT l.dataset, regexp_split_to_array(trim(l.content_masked), '\\s+') AS tokens,
           string_to_array(t.template, ' ') AS template_tokens
    FROM {raw}.raw_logs AS l
    JOIN {raw}.templates AS t ON t.dataset = l.dataset AND t.template_id = l.template_id
    {limit}
)
SELECT msg.token, count(*) AS n
FROM lines,
     unnest(template_tokens) WITH ORDINALITY AS tpl (token, pos),
     unnest(tokens) WITH ORDINALITY AS msg (token, pos)
WHERE msg.pos = tpl.pos
  AND tpl.token = '<*>'
  AND cardinality(tokens) = cardinality(template_tokens)
  AND msg.token ~ {shape}
  AND msg.token <> ALL({known})
  AND NOT EXISTS (
      SELECT 1 FROM {raw}.templates AS t2
      WHERE t2.dataset = lines.dataset
        AND msg.token = ANY(regexp_split_to_array(t2.template, '[^A-Za-z]+'))
  )
GROUP BY msg.token
ORDER BY n DESC, msg.token
"""


def cmd_names(args, s: Settings) -> int:
    """Which slot values the name rule would mask, over the masked log lines."""
    limit = sql.SQL("")
    if args.max_lines:
        limit = sql.SQL("ORDER BY l.dataset, l.source, l.line_no LIMIT {}").format(
            sql.Literal(args.max_lines)
        )
    query = sql.SQL(_NAMES_SQL).format(
        raw=sql.Identifier(s.raw_schema),
        limit=limit,
        shape=sql.Literal(NAME_SHAPE_SQL),
        known=sql.Literal(sorted(KNOWN_LOG_WORDS)),
    )
    started = time.perf_counter()
    with db.connect_readonly(s.reader_url, 0) as conn:
        rows = conn.execute(query).fetchall()
    took = time.perf_counter() - started
    total = sum(n for _, n in rows)
    print(f"name-shaped slot values: {total:,} in {len(rows):,} distinct words ({took:.1f} s)")
    for token, n in rows[: args.top]:
        print(f"  {n:>12,}  {token}")
    return 0


def cmd_cache(args, s: Settings) -> int:
    with db.connect(s.database_url) as conn:
        agent_store.create_tables(conn, s.agent_schema)
        st = cache.stats(conn, s.agent_schema)
    print(f"cache entries: {st['entries']}, hits: {st['hits']}")
    by = st["explanations_by_source"]
    print("explanations by source: " + (", ".join(f"{k} {v}" for k, v in by.items()) or "none"))
    if st["hit_rate"] is not None:
        print(f"share served from the cache: {st['hit_rate']:.1%}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="log-agent-guard", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("reader-role", help="create or update the SELECT-only role").set_defaults(
        func=cmd_reader_role
    )
    sub.add_parser("check-reader", help="prove the reader cannot write").set_defaults(
        func=cmd_check_reader
    )
    sc = sub.add_parser("scan", help="check templates (and lines) for injected instructions")
    sc.add_argument("--lines", action="store_true", help="also scan every masked log line")
    sc.add_argument("--max-lines", type=int, default=0, help="stop after N lines (0 = all)")
    sc.set_defaults(func=cmd_scan)
    nm = sub.add_parser("names", help="slot values the name-masking rule would replace")
    nm.add_argument("--max-lines", type=int, default=0, help="check only the first N lines")
    nm.add_argument("--top", type=int, default=20, help="how many words to list")
    nm.set_defaults(func=cmd_names)
    sub.add_parser("cache", help="explanation cache statistics").set_defaults(func=cmd_cache)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args, load_settings())
    except (ValueError, psycopg.Error, OSError) as exc:
        print(f"error: {type(exc).__name__}: {exc}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
