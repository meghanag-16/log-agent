# Block not found or not belonging to any file
Systems: HDFS, Hadoop

## Log signs
- WARN dfs.FSDataset: Unexpected error trying to delete block <BLOCK_ID>. BlockInfo not found in volumeMap.
- BLOCK* NameSystem.addStoredBlock: addStoredBlock request received for <BLOCK_ID> on <IP> size <*> But it does not belong to any file.
- WARN BLOCK* NameSystem.addStoredBlock: Redundant addStoredBlock request received for <BLOCK_ID> on <IP> size <*>
- BLOCK* Removing block <BLOCK_ID> from neededReplications as it does not belong to any file.

## What it means
The NameNode and a DataNode disagree about a block. Either the DataNode was told to
delete a block it does not have, or it reported a block whose file no longer exists, or
it reported a replica the NameNode already knew about. This usually follows a file being
deleted while its blocks were still being written or replicated.

## Likely causes
- Files deleted while their blocks were being written (for example temporary job output
  cleaned up after a task failed or was killed).
- Retries of a block report or a delete after a timeout.
- A DataNode that was restarted and re-reported old blocks.

## Next steps
1. Check whether the affected blocks belong to temporary job output (_temporary paths in
   the allocateBlock lines). Then this is cleanup noise after failed tasks.
2. If the warnings keep growing, compare with write-pipeline failures in the same window:
   the root cause is usually the failed write, not the delete.
3. Run fsck to confirm that no live file has missing blocks.
