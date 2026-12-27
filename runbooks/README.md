# Runbooks

Hand-written runbooks: six general ones for any system (service-unreachable,
slow-or-overloaded-service, resource-exhausted, access-denied, crash-or-bad-release,
container-restarts), four
for the failures in BGL (bgl-*) and eight for those in HDFS_v1. The agent embeds every
section of every file in this folder with the Ollama embedding model, stores the
vectors in PostgreSQL (pgvector) and retrieves the closest sections when it explains an
anomaly, an incident or a deploy-diff. Without a database or an embedding model it searches
the files by shared words instead.

Format: one Markdown file per failure type. The file name is the runbook id. The first
line is the title (`# ...`), and each `## ` heading starts a section that is embedded and
retrieved on its own. Log signs are written in masked form (`<IP>`, `<BLOCK_ID>`), the
same form the agent sees, so retrieval matches on the same words. A line `Systems: HDFS, Hadoop`
under the title limits a runbook to logs of those formats; without it, it is for any log.

After editing a file, run `emberwatch explain index` again; unchanged files are skipped.
This README is not indexed.

The steps are general operations guidance written for this project. Review them against the
systems you run before using them.
