# DataNode exception while serving a block to a reader
Systems: HDFS, Hadoop

## Log signs
- WARN dfs.DataNode$DataXceiver: <IP>:Got exception while serving <BLOCK_ID> to /<IP>:
- Often next to: <IP> Served block <BLOCK_ID> to /<IP>

## What it means
A DataNode was sending a block to a reader (a client or another DataNode) and the
transfer failed part way. The read side usually retries from another replica, so a single
warning rarely loses data. It is one of the most common warnings in HDFS_v1, so on its
own it is weak evidence; it matters when its share of all lines jumps, or when it appears
together with write-pipeline exceptions for the same block.

## Likely causes
- The reader closed the connection early (task killed, speculative task finished first).
- The block was deleted or moved while a read was still in progress.
- Network trouble between the DataNode and the reader.
- A slow or overloaded DataNode (disk or CPU saturation) causing reader timeouts.

## Next steps
1. Check whether the warning is concentrated on one DataNode (one <IP> before
   "Got exception") or spread across all nodes. One node points to that node; all nodes
   point to the network or to the workload.
2. Check whether the same blocks were deleted shortly before (NameSystem.delete,
   "Deleting block"). Reads racing a delete are expected and harmless.
3. Look at the DataNode's disk and network health for the incident window.
4. Run a file system check (hadoop fsck / or hdfs fsck /) to confirm that no blocks
   are missing or under-replicated.
