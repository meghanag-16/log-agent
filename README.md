# Emberwatch

**An AIOps agent that reads logs, finds what broke and explains the likely cause, with the log lines that prove it.**

A failure rarely shows up in one place. A stopped database appears as refused connections in the
application and as 502 errors in the web server, buried in thousands of normal lines. Emberwatch
joins those traces into one incident, investigates it and writes a short report.

![Emberwatch homepage](docs/homepage.png)

## What it does

- **Reads any log:** a file, a running program or a whole Kubernetes namespace, live or recorded.
- **Finds incidents:** ranks new errors, sudden spikes and fatal lines from critical to low.
- **Investigates:** an AI agent checks what changed, what came just before and what the runbooks say.
- **Reports:** likely cause, evidence, confidence and next steps.
- **Remembers:** recognises a problem it has seen before and shows what fixed it.

## What makes it different

- **No training and no labels.** The incident rules work on a new log straight away. On a real
  supercomputer log they beat a random forest that was trained on labelled data (F1 0.78 vs 0.60).
- **Every claim needs evidence.** A report that cites a check that was never run is rejected.
- **Safe by design.** Models see masked text only, instructions hidden in logs are withheld, and the
  agent can read but never change a system.
- **Works without a paid model.** It uses free cloud tiers, falls back to a local model, and still
  reports the incident by rules when no model answers.

## Architecture

```mermaid
flowchart LR
    S["Logs<br/>file, program, Kubernetes"] --> P["Parse and mask<br/>format, layer, secrets"]
    P --> G["Group<br/>lines into patterns"]
    G --> D["Detect<br/>ranked incidents"]
    D --> A["Investigate<br/>LangGraph agent"]
    A <--> C["Read-only checks (MCP)<br/>changes, history,<br/>runbooks, memory"]
    A <--> M["Models<br/>Groq, Gemini, OpenRouter,<br/>Ollama as backup"]
    A --> V["Validate<br/>evidence is real"]
    V --> O["Report<br/>dashboard, command line,<br/>editor"]
    D --> N["Alerts<br/>Slack, Discord"]
    DB[("PostgreSQL, pgvector, dbt<br/>datasets and runbooks")] --- C
```

## Tech stack

| Area | Tools |
|---|---|
| Agent | LangGraph, MCP |
| Models | Groq, Gemini, OpenRouter, Ollama |
| Data | PostgreSQL, pgvector, dbt |
| Interface | FastAPI, Streamlit |
| Quality, load tests, tracing | DeepEval, Confident AI, Locust, Langfuse |
| Infrastructure | Docker, Kubernetes, GitHub Actions |

## Results

Measured on two public datasets with known answers: BGL (4.7 million lines of a supercomputer) and
HDFS (11.2 million lines of a storage cluster). Scores are for the newest 20% of each log.

**Finding incidents (BGL)**

| Method | Needs labels | Precision | Recall | F1 |
|---|---|---|---|---|
| Search for error words | no | 0.10 | 1.00 | 0.19 |
| Random forest | yes | 0.99 | 0.43 | 0.60 |
| Any error line | no | 0.55 | 1.00 | 0.71 |
| **Emberwatch** | **no** | **0.64** | **0.98** | **0.78** |

**Other checks**

| Question | Result |
|---|---|
| Are faulty storage blocks found? (HDFS, random forest trained on labels) | F1 0.998 |
| Are lines grouped correctly? (HDFS / BGL) | 0.998 / 0.965, published Drain: 0.998 / 0.963 |
| Is the right runbook in the first three hits? (41 queries) | 98% |
| Does the report name the known cause? (9 incidents) | 0.83 of 1 |
| Is every claim backed by evidence? (9 incidents) | 0.96 of 1 |

The limits of the incident rules were chosen with the whole BGL log in view. Chosen on the oldest
80% only, they reach F1 0.82 on the rest. The 9 incidents were also used to improve the agent, so
new ones can score lower.

**Under load** (Windows 11 laptop, 8 cores, 16 GB)

| Test | Result |
|---|---|
| Read a log file of 500,000 lines | about 20,000 lines per second, 95 MB of extra memory |
| Follow a live log | keeps up with 10,000 lines per second, no line lost |
| 50 people using the API at once | median answer 50 ms, 95% within 1.0 s |
| 200 people using the API at once | median answer 1.8 s, no failed request |

Requests that ask a model were not part of the load test.

## Run it

Needs [uv](https://docs.astral.sh/uv/). One command starts everything and opens the dashboard:

```
uv sync
uv run emberwatch up
```

| Optional | What it adds |
|---|---|
| Docker | the database and a local model |
| A local Kubernetes cluster | a small demo shop that can be broken and repaired from the dashboard |
| A free Groq, Gemini or OpenRouter key | reports written by a larger cloud model; `uv run emberwatch setup` creates the file for it |

Whatever is missing is named, and the rest still runs with the recorded logs that are included.
Ctrl+C stops the dashboard, and `uv run emberwatch down` stops the rest.

## Use it with an existing project

Nothing is installed in the other system. Run these from the folder of this project:

```
# explain the worst incident of a log file
uv run emberwatch investigate path/to/app.log

# follow a live source and report new incidents: a file, a Kubernetes namespace or any program
uv run emberwatch watch --file path/to/app.log
uv run emberwatch watch --kubernetes my-namespace
uv run emberwatch watch -- docker logs -f my-container
```

Add `--baseline usual.log`, a log from a normal day, so that everyday errors are not reported as new.
Scripts can add `--json` to `investigate`, or use the API on port 8000.

<details>
<summary>Connect an editor (VS Code, <code>.vscode/mcp.json</code>)</summary>

```json
{
  "servers": {
    "emberwatch": {
      "command": "uv",
      "args": ["run", "--directory", "<path to this project>", "emberwatch", "mcp"],
      "env": {"LOG_FILES_ROOT": "${workspaceFolder}"}
    }
  }
}
```

</details>

<details>
<summary>Reproduce the results and run the tests</summary>

```
uv run emberwatch data load                        # full datasets, needs Docker
uv run --group evals emberwatch evals all          # every accuracy score above
uv run --group load --env-file .env python loadtests/run.py

uv run pytest                                     # unit tests
uv run pytest -m performance
uv run --env-file .env pytest -m "integration or e2e"
```

`evals all` skips and names the scores whose data or keys are missing.

</details>

## Limitations

- **Compute:** built and tested on a laptop with 16 GB of memory and no dedicated GPU, so the local model is small and slow.
- **Model quotas:** free cloud tiers limit the number of reports per day.
- **Scale:** runs as one process on one machine, so answers slow down beyond about 50 active users.
- **Evidence base:** incident detection was scored on one labelled system log, BGL.
- **Alert noise:** about one in three reported minutes on BGL was not marked by its operators.
- **AI answers:** a report can be wrong, so it always shows the evidence it is based on.
- **Not shown in the demo:** the MCP connection for editors and the Slack and Discord alerts are in the code, but they have not been tested with a real editor or webhook.
- **Cloud privacy:** with a cloud key, masked log text is sent to that provider.
