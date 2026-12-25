# Block state conflict on a DataNode
Systems: HDFS, Hadoop

## Log signs
- writeBlock <BLOCK_ID> received exception java.io.IOException: Block <BLOCK_ID> is valid, and cannot be written to.
- WARN dfs.DataBlockScanner: Adding an already existing block <BLOCK_ID>
- dfs.FSDataset: Reopen Block <BLOCK_ID>
- Changing block file offset of block <BLOCK_ID> from <*> to <*> meta file offset to <*>

## What it means
A DataNode received a write for a block it already holds as complete, or it reopened a
block to continue or recover a write. These lines show retries and pipeline recovery:
the same block is being written again after an earlier attempt failed part way.

## Likely causes
- A writer retried a block after a pipeline failure and reached a node that had already
  finished that block.
- Pipeline recovery after a DataNode in the middle of the pipeline failed.

## Next steps
1. Look for the earlier failure of the same block (write-pipeline or network runbooks):
   that failure is the real incident, these lines are its follow-up.
2. Confirm with fsck that the file has the right replica count and no corrupt blocks.
3. If one DataNode shows this for many blocks, check its disk and its clock.
