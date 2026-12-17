# Runbooks

Hand-written runbooks for the main HDFS failure types seen in HDFS_v1. The agent embeds
every section of every file in this folder with the Ollama embedding model, stores the
vectors in PostgreSQL (pgvector) and retrieves the closest sections when it explains an
anomaly or a deploy-diff.

Format: one Markdown file per failure type. The file name is the runbook id. The first
line is the title (`# ...`), and each `## ` heading starts a section that is embedded and
retrieved on its own. Log signs are written in masked form (`<IP>`, `<BLOCK_ID>`), the
same form the agent sees, so retrieval matches on the same words.

After editing a file, run `log-agent-explain index` again; unchanged files are skipped.
This README is not indexed.

The steps below are general HDFS operations guidance written for this project. Review
them against the Hadoop version you run before using them on a real cluster.
