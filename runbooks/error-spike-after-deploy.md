# Error templates new, vanished or spiking after a deploy

## Log signs
- A deploy-diff lists new error templates (never seen before, or seen earlier in the log).
- An error template's share of all lines grew several times after the deploy time.
- Error templates that were present before the deploy vanished after it.

## What it means
The set of error messages changed at the deploy time. New templates that were never seen
before point most directly at the change. Templates seen earlier in the log suggest a
known failure mode came back. A spike of an existing template means the same failure got
more frequent. Vanished templates can mean a fix worked, or only that the traffic that
produced them stopped.

## Likely causes
- A configuration or code change that affects DataNode networking, disks or timeouts.
- Restarted DataNodes during the rollout (expect pipeline and replication errors for a
  few minutes, then recovery).
- A change in workload at the same time, unrelated to the deploy.

## Next steps
1. Start with the error template with the largest growth and read its runbook.
2. Check whether the errors settle within the first minutes after the deploy (a rolling
   restart) or keep growing (a real regression).
3. Compare the total line volume before and after: a large drop in traffic can make
   shares jump without any new failures.
4. If a new error template is tied to one host, roll back or drain that host first.
