# log-agent

A privacy-first, fully local AI log analyst. It ingests system logs, detects abnormal
behaviour, explains it in plain English and answers "what changed after this deploy?",
with no data leaving the machine. It is built and evaluated on the labelled Loghub
HDFS_v1 dataset (11,175,629 lines).

## What it does

| Capability | Status |
|---|---|
| Idempotent ingestion of HDFS_v1 in batches or as a simulated stream (Redpanda) | built |
| Drain3 parsing into templates, parameters and per-block sequences in PostgreSQL | built |
| PII masking: regex at ingest, Microsoft Presidio for text sent to a model | built |
| Data-quality checks as dbt tests | built |
| Anomaly detection: Isolation Forest baseline and random forest on per-block event-count vectors, scored against the HDFS labels | built |
| Deploy-diff: new, vanished and spiking error templates between two time windows, with suggested deploy times | built |
| Local LLM explanations (Ollama) with retrieval over hand-written runbooks, read-only MCP tools | planned |
| Guardrails, FastAPI service, Streamlit dashboard, evals in CI | planned |

## What makes it different

- Nothing leaves the machine. The LLM and embeddings run in Ollama, the database is local,
  and outbound calls that libraries make by default were found and switched off
  (dbt usage tracking, Presidio's online public-suffix lookup for emails).
- Masking happens before parsing. Drain3 only ever sees masked text, so templates never
  contain IPs, emails, block IDs or UUIDs, and a dbt test fails if any masked text does.
- One pipeline serves the batch loader and the stream consumer. Every line is keyed by
  (source, line number), so re-runs, redelivered stream messages and batch-after-stream
  never create duplicates.
- Detection is evaluated the way it would be deployed: the headline split trains on the
  oldest 80% of blocks and tests on the newest 20%. Both splits are saved as a dbt table
  with tests (for example, no training block may be newer than a test block), so every
  run uses exactly the same blocks.
- Templates that never appeared in training are counted in their own feature column
  instead of being dropped, so a new kind of log line still changes a block's vector.
- Deploy-diff answers "what changed after this deploy?" from one small dbt table of
  lines per template per minute (14,769 rows for 11.2M lines), so any two windows are
  compared in about a millisecond instead of scanning the raw log.
- Spikes are measured on each template's share of all lines, not raw counts. HDFS_v1
  traffic varies more than 30x between hours, so raw counts would make every template
  "spike" whenever traffic rises.
- Error templates are found by level and by text. HDFS_v1 has no ERROR lines and logs
  most failures (for example "writeBlock ... received exception") at INFO, so a keyword
  rule in a dbt variable flags 21 of the 27 error templates that the level alone misses.
- HDFS_v1 has no deploy events, so the tool suggests candidate deploy times itself: the
  minutes where the share of error lines rises most, found with SQL window frames.
- Each batch is one transaction: rows, block links, templates, the Drain3 parser state
  and the resume checkpoint are committed together, so template IDs stay stable across
  restarts and a crash never leaves a half-written batch.

## Results

Ingestion of the full HDFS_v1 dataset:

| Metric | Value |
|---|---|
| Lines ingested | 11,175,629 of 11,175,629 |
| dbt data-quality tests | all passing |
| Masked lines still containing an IP, email or block ID | 0 |
| Lines whose stored params lag their final template | 27,776 (0.25%), see Limitations |
| Re-run of the full load | 0 new rows |

Ingest throughput benchmark (200,000-line sample built from the Loghub HDFS_2k file,
measured in a cloud Linux container, not on a laptop):

| Measure | Value |
|---|---|
| Throughput | about 24,000 lines per second |
| PostgreSQL size | about 105 MB per 200,000 lines (raw_logs + block links) |

Anomaly detection on the full HDFS_v1 dataset: 575,061 labelled blocks, 47 Drain3
templates, chronological 80/20 split (460,048 train, 115,013 test blocks, 1,680 test
anomalies). Precision, recall and F1 are on the test blocks, anomaly = positive class,
seed 42. The same metrics were measured in a cloud Linux container and on a Windows laptop
(Intel Core Ultra 7 256V, 16 GB RAM, PostgreSQL in Docker). Training times below are from
the laptop.

| Model | Labels used | Precision | Recall | F1 | Train time |
|---|---|---|---|---|---|
| Isolation Forest | none (only the anomaly share sets its cut-off) | 0.308 | 0.710 | 0.430 | 17.9 s |
| Random forest | yes | 1.000 | 0.996 | 0.998 | 28.8 s |

Ablation: chronological split against a random split (stratified by label, 80/20, fixed by
md5 of the block id), same features and seed.

| Model | Split | Precision | Recall | F1 | TP | FP | FN |
|---|---|---|---|---|---|---|---|
| Isolation Forest | chronological | 0.308 | 0.710 | 0.430 | 1,192 | 2,673 | 488 |
| Isolation Forest | random | 0.511 | 0.619 | 0.560 | 2,085 | 1,992 | 1,283 |
| Random forest | chronological | 1.000 | 0.996 | 0.998 | 1,674 | 0 | 6 |
| Random forest | random | 0.997 | 0.999 | 0.998 | 3,364 | 11 | 4 |

Full `dbt build` (all models, features, splits and deploy-diff tables) on the laptop:
77 s, with all 55 data-quality tests passing.

Deploy-diff on the full HDFS_v1 dataset (log covers 2008-11-09 20:35 to 2008-11-11 11:16,
2,322 minutes, 47 templates of which 27 count as errors). Suggested deploy times, 60
minutes before against 60 minutes after, one per incident:

| Rank | Simulated deploy | Error share before | Error share after | Lines before | Lines after |
|---|---|---|---|---|---|
| 1 | 2008-11-09 21:41 | 0.96% | 70.61% | 449,362 | 103,838 |
| 2 | 2008-11-10 12:44 | 1.10% | 70.32% | 434,252 | 96,151 |
| 3 | 2008-11-10 23:16 | 0.05% | 32.63% | 429,395 | 24,996 |
| 4 | 2008-11-10 02:10 | 0.16% | 28.70% | 430,272 | 27,898 |
| 5 | 2008-11-10 16:18 | 0.02% | 28.56% | 45,160 | 27,939 |

At the top candidate, the template "Got exception while serving <BLOCK_ID>" grows from
3,879 to 73,319 lines (share x81.8) while 16 rarer error templates vanish.

Ablation: where the two-window comparison reads its counts from (60/60 minute windows,
median of repeated queries, cloud container):

| Source of the counts | Median query time |
|---|---|
| dbt table of lines per template per minute | 0.57 ms (p95 1.45 ms over 30 windows) |
| Raw log table with the ts index | 30 ms |
| Raw log table without the ts index | 550 ms |
| Candidate search over all 2,322 minutes (suggest) | 7.7 ms |

The ts and template_id indexes on the raw log table take 80 MB and 69 MB on the full load
and build in 9.5 s on an existing load. Loading 1,000,000 lines ran at 20,500 to 25,000
lines per second with the indexes and 22,600 to 22,900 without, so the difference is
within run-to-run noise.

## Run it

Prerequisites (Windows): WSL 2, Docker Desktop, uv and Git. Run from PowerShell in the
project folder.

```
copy .env.example .env          # then set POSTGRES_PASSWORD
uv sync
docker compose --profile stream up -d
docker compose exec ollama ollama pull qwen3:1.7b
docker compose exec ollama ollama pull qwen3-embedding:0.6b
uv run --env-file .env log-agent-check
```

Load the data and build the tables:

```
uv run --env-file .env log-agent-ingest download     # HDFS_v1 from Zenodo (~1.5 GB)
uv run --env-file .env log-agent-ingest labels
uv run --env-file .env log-agent-ingest batch        # resumable; --max-lines N for a quick try
uv run --env-file .env dbt build --project-dir dbt --profiles-dir dbt
uv run --env-file .env log-agent-ingest status
```

After a partial load, add `--vars "{label_coverage_severity: warn}"` to the dbt command.

Train and evaluate the detectors (needs the dbt build above):

```
uv run --env-file .env log-agent-detect train                 # chronological split, both models
uv run --env-file .env log-agent-detect train --split random
uv run --env-file .env log-agent-detect ablation              # both models on both splits
uv run --env-file .env log-agent-detect runs                  # stored runs with test metrics
uv run --env-file .env log-agent-detect anomalies --test-only # top flagged blocks of the latest run
```

Results are stored in PostgreSQL (schema `detection`: `model_runs` and `anomalies`) and
trained models in `data/models/`.

Deploy-diff (needs the dbt build above):

```
uv run --env-file .env log-agent-diff range                     # time span of the log
uv run --env-file .env log-agent-diff suggest                   # candidate deploy times
uv run --env-file .env log-agent-diff run --suggested 1         # diff around candidate 1
uv run --env-file .env log-agent-diff run --at "2008-11-10 12:00" --before 30 --after 30
uv run --env-file .env log-agent-diff runs                      # saved diffs
uv run --env-file .env log-agent-diff show <diff_id> --all-templates
```

Options for `run`: `--spike-ratio` (default 3: share of all lines grows at least 3x),
`--min-count` (default 10 lines after), `--all-templates` (also non-error templates),
`--no-save`. Diffs are stored in schema `deploy_diff` (`diff_runs`, `diff_templates`).
The error keyword pattern is the dbt variable `error_template_pattern`.

Simulated stream, in two terminals:

```
uv run --env-file .env log-agent-ingest consume --idle-seconds 30
uv run --env-file .env log-agent-ingest produce --max-lines 100000 --rate 5000
```

Lint and tests:

```
uv run ruff check .
uv run ruff format --check .
uv run pytest                                    # unit tests, no services needed
uv run --env-file .env pytest -m integration     # Postgres, Ollama and Redpanda
uv run --env-file .env pytest -m e2e             # ingest -> dbt -> detection and deploy-diff, retrieval -> LLM
```

GitHub Actions runs lint and unit tests, then starts the same docker compose stack and
runs the integration and end-to-end tests.

## Limitations

- Stored parameters follow the template as it was when the line was parsed. Drain3 can
  make a template more general later, so 0.25% of lines hold parameters for an older
  template version. Template IDs, block sequences and detection features are not
  affected. Planned fix: derive parameters from the final template in a dbt view.
- HDFS_v1 has no time zone, so timestamps are stored as written, without a zone.
- Ingestion runs one process at a time (an advisory lock enforces it), because all
  ingestion shares one Drain3 state.
- The stream topic uses a single partition to keep lines in order, which caps stream
  throughput at one consumer.
- Ollama runs on the CPU in Docker, so model calls are slow on machines without an
  NVIDIA GPU.
- The Isolation Forest baseline is weak on raw counts (F1 0.430). Its cut-off comes from
  the training anomaly share (3.29%), but the newest 20% of blocks has fewer anomalies
  (1.46%), so it flags too many blocks there.
- The random forest's near-perfect F1 is specific to HDFS_v1, where anomalous blocks have
  very distinctive template counts. It should not be read as the expected result on
  other systems, and it needs labels, which real systems often lack.
- Labels exist per block, not per line or per time window, so detection scores whole
  blocks after they have finished, not individual lines as they arrive.
- HDFS_v1 has no deploy events, so every deploy time is simulated. Suggested times are
  picked because the error share rises there, so a diff at a suggested time shows an
  error increase by construction; it finds incidents, not the effect of real deploys.
- Deploy-diff windows use whole minutes, and a template that appears in neither window
  is not listed.
- Error templates come from log levels plus an English keyword list tuned on HDFS_v1
  (exception, error, fail, timed out, timeout, interrupt, refused, corrupt). Other
  systems may need a different list.
- Shares can be skewed by one very large template: at the top suggested time a single
  error template is about 70% of all lines, which lowers every other template's share.
