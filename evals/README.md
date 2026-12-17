# Evals

runbook_retrieval.csv: labelled queries for runbook retrieval. Each query is log text in
masked form (as the agent sees it) and the runbook that should come back first. Run with
`log-agent-explain eval`, which prints hit@1, hit@3 and mean reciprocal rank.
