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
| Anomaly detection: Isolation Forest baseline and random forest on event-count vectors | planned |
| Deploy-diff: new, vanished and spiking error templates between two time windows | planned |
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

Anomaly detection (precision, recall, F1 against HDFS labels): planned.

| Model | Precision | Recall | F1 |
|---|---|---|---|
| Isolation Forest | pending | pending | pending |
| Random forest | pending | pending | pending |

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
uv run --env-file .env pytest -m e2e             # ingest -> dbt build, and retrieval -> LLM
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
- HDFS_v1 has no deploy events, so deploy-diff needs an externally chosen timestamp.
