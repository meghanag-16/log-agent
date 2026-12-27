# Evals

| File | What it holds | Command |
|---|---|---|
| bgl_minutes.csv.gz | for each minute of BGL the lines and error lines per message pattern, and whether an operator marked an alert | `emberwatch evals incidents` (also on GitHub; fails when F1 drops below the limit) |
| results.json | the measured detection quality, shown on the HDFS and BGL pages of the dashboard | written by hand from `detect windows` and `detect train` |
| report_cases.json, shop/ | incidents whose cause is known: faults started on purpose in the demo shop, and BGL incidents | `uv run --group evals --env-file .env emberwatch evals reports` |
| report_scores.json | the scores of the last run of the line above | |
| runbook_retrieval.csv | queries in masked form and the runbook that should come back first | `emberwatch explain eval` |

## Report scores

The agent writes a report for each case. DeepEval then asks a model of another provider for two
scores from 0 to 1: does the report name the known cause, and is every claim backed by the
evidence the agent had? With `CONFIDENT_API_KEY` in `~/.emberwatch/config.env` the run also appears
in Confident AI, next to the record of everything else that Emberwatch does.

The shop logs were recorded with `emberwatch demo` on a kind cluster. Lines of the container
runtime about a missing out-of-memory setting were taken out, because they come from the machine
the recording was made on and not from the shop.
